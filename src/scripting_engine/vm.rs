//! Creation of the sandboxed Lua interpreters and the hooks that bound a
//! script's run time.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use mlua::{Function, HookTriggers, Lua, LuaOptions, MultiValue, StdLib, Table, Value, VmState};

use super::convert::{as_number, error_message, error_table, number_arg};

/// Hard memory ceiling for an interpreter (256 MB), so a script cannot
/// allocate until the host is OOM-killed.
const SCRIPT_MEMORY_LIMIT: usize = 256 * 1024 * 1024;

/// Version reported to scripts as `redis.REDIS_VERSION`.
const REDIS_VERSION: &str = "7.2.4";
const REDIS_VERSION_NUM: i64 = 0x0007_0204;
/// Valkey release whose behaviour rCache follows (`server.VALKEY_VERSION`).
const VALKEY_VERSION: &str = "9.2.1";
const VALKEY_VERSION_NUM: i64 = 0x0009_0201;
/// `server.SERVER_NAME`.
const SERVER_NAME: &str = "rcache";

/// Chunk name of the sandbox prelude; frames from it are skipped when
/// reporting where an error happened.
const PRELUDE_CHUNK: &str = "=rcache";

pub(crate) const KILLED_MSG: &str = "ERR Script killed by user with SCRIPT KILL...";

/// Limits checked by the instruction-count hook while code runs.
pub(crate) struct Limits {
    pub deadline: Option<Instant>,
    pub timeout_msg: &'static str,
    pub kill: Option<Arc<AtomicBool>>,
}

#[derive(Default)]
pub(crate) struct HookCtl {
    limits: Mutex<Option<Limits>>,
    /// Set once the hook aborted the current run; the run cannot be resumed
    /// by catching the error with pcall.
    tripped: AtomicBool,
}

impl HookCtl {
    pub(crate) fn begin(&self, limits: Limits) {
        self.tripped.store(false, Ordering::SeqCst);
        *self.limits.lock().unwrap_or_else(|e| e.into_inner()) = Some(limits);
    }

    pub(crate) fn end(&self) {
        *self.limits.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.tripped.store(false, Ordering::SeqCst);
    }

    fn check(&self) -> Option<&'static str> {
        let guard = self.limits.lock().unwrap_or_else(|e| e.into_inner());
        let limits = guard.as_ref()?;
        if limits
            .kill
            .as_ref()
            .is_some_and(|k| k.load(Ordering::SeqCst))
        {
            return Some(KILLED_MSG);
        }
        if limits.deadline.is_some_and(|d| Instant::now() >= d) {
            return Some(limits.timeout_msg);
        }
        None
    }
}

/// A sandboxed interpreter.
pub(crate) struct ScriptVm {
    pub lua: Lua,
    /// Internal table holding the per-run natives (`exec`).
    pub internal: Table,
    /// The real global table (user code only sees a read-only proxy).
    pub globals: Table,
    /// Functions interpreter: metatable of the global proxy, whose `__index`
    /// switches between `load_env` and the runtime globals.
    pub env_meta: Option<Table>,
    pub load_env: Option<Table>,
    /// `run(f, handler, a, b)`: call `f(a, b)` under `xpcall`.
    pub xpcall: Function,
    /// Message handler turning errors into Redis error tables.
    pub handler: Function,
    pub hook: Arc<HookCtl>,
}

fn allow_deprecated_api() -> bool {
    crate::runtime_config::try_get()
        .and_then(|c| c.value("lua-enable-deprecated-api"))
        .is_some_and(|v| v.eq_ignore_ascii_case("yes"))
}

impl ScriptVm {
    pub(crate) fn new(is_functions: bool) -> mlua::Result<Self> {
        let lua = Lua::new_with(
            StdLib::TABLE | StdLib::STRING | StdLib::MATH,
            LuaOptions::default(),
        )?;
        lua.set_memory_limit(SCRIPT_MEMORY_LIMIT)?;

        let globals = lua.globals();
        globals.raw_set("bit", super::bit::create(&lua)?)?;
        globals.raw_set("cjson", super::cjson::create(&lua)?)?;
        globals.raw_set("cmsgpack", super::cmsgpack::create(&lua)?)?;
        globals.raw_set("struct", super::structlib::create(&lua)?)?;

        let hook = Arc::new(HookCtl::default());
        let natives = natives(&lua, hook.clone(), is_functions)?;
        let out: Table = lua
            .load(include_str!("prelude.lua"))
            .set_name(PRELUDE_CHUNK)
            .call((natives, is_functions, allow_deprecated_api()))?;

        let proxy: Table = out.raw_get("P")?;
        lua.set_globals(proxy)?;

        let ctl = hook.clone();
        lua.set_hook(
            HookTriggers::new().every_nth_instruction(100_000),
            move |_lua, _debug| match ctl.check() {
                Some(msg) => {
                    ctl.tripped.store(true, Ordering::SeqCst);
                    Err(mlua::Error::RuntimeError(msg.to_string()))
                }
                None => Ok(VmState::Continue),
            },
        )?;

        Ok(Self {
            internal: out.raw_get("I")?,
            globals: out.raw_get("G")?,
            env_meta: out.raw_get("env_meta")?,
            load_env: out.raw_get("load_env")?,
            xpcall: out.raw_get("xpcall")?,
            handler: lua.create_function(error_handler)?,
            hook,
            lua,
        })
    }

    /// Compile a chunk with Redis's chunk name (`@user_script` or
    /// `@user_function`). Binary chunks are refused. `return redis.call(...)`
    /// is compiled as a non-tail call so its errors report the script line.
    pub(crate) fn compile(&self, code: &[u8], chunk_name: &str) -> Result<Function, String> {
        let code = super::tailcall::no_redis_tail_calls(code);
        self.lua
            .load(code.as_ref())
            .set_name(chunk_name)
            .set_mode(mlua::chunk::ChunkMode::Text)
            .into_function()
            .map_err(|e| error_message(&e))
    }
}

/// Native helpers handed to the prelude.
fn natives(lua: &Lua, hook: Arc<HookCtl>, is_functions: bool) -> mlua::Result<Table> {
    let n = lua.create_table()?;
    n.raw_set("version", REDIS_VERSION)?;
    n.raw_set("version_num", REDIS_VERSION_NUM)?;
    n.raw_set("valkey_version", VALKEY_VERSION)?;
    n.raw_set("valkey_version_num", VALKEY_VERSION_NUM)?;
    n.raw_set("server_name", SERVER_NAME)?;
    n.raw_set(
        "error_table",
        lua.create_function(|lua, s: mlua::LuaString| error_table(lua, &s.to_string_lossy()))?,
    )?;
    n.raw_set(
        "sha1hex",
        lua.create_function(|lua, args: MultiValue| {
            if args.len() != 1 {
                return Ok((
                    false,
                    Value::Table(error_table(lua, "wrong number of arguments")?),
                ));
            }
            let data = lua
                .coerce_string(args[0].clone())?
                .map(|s| s.as_bytes().to_vec())
                .unwrap_or_default();
            let hex = super::eval::sha1_hex(&data);
            Ok((true, Value::String(lua.create_string(hex)?)))
        })?,
    )?;
    n.raw_set(
        "log",
        lua.create_function(|lua, args: MultiValue| {
            let fail = |m: &str| Ok((false, Value::Table(error_table(lua, m)?)));
            if args.len() < 2 {
                return fail("redis.log() requires two arguments or more.");
            }
            let Some(level) = as_number(&args[0]) else {
                return fail("First argument must be a number (log level).");
            };
            if !(0.0..=3.0).contains(&level) {
                return fail("Invalid debug level.");
            }
            let mut parts = Vec::new();
            for v in args.iter().skip(1) {
                if let Some(s) = lua.coerce_string(v.clone())? {
                    parts.push(s.to_string_lossy());
                }
            }
            let msg = parts.join(" ");
            match level as i64 {
                0 => tracing::debug!("{}", msg),
                1 => tracing::debug!("{}", msg),
                2 => tracing::info!("{}", msg),
                _ => tracing::warn!("{}", msg),
            }
            Ok((true, Value::Nil))
        })?,
    )?;
    n.raw_set(
        "random",
        lua.create_function(|_, args: MultiValue| {
            let r = super::run::rand48_unit();
            match args.len() {
                0 => Ok(r),
                1 => {
                    let u = number_arg(args.front(), 1, "random")?.trunc();
                    if u < 1.0 {
                        return Err(mlua::Error::RuntimeError(
                            "bad argument #1 to 'random' (interval is empty)".into(),
                        ));
                    }
                    Ok((r * u).floor() + 1.0)
                }
                2 => {
                    let l = number_arg(args.front(), 1, "random")?.trunc();
                    let u = number_arg(args.get(1), 2, "random")?.trunc();
                    if l > u {
                        return Err(mlua::Error::RuntimeError(
                            "bad argument #2 to 'random' (interval is empty)".into(),
                        ));
                    }
                    Ok((r * (u - l + 1.0)).floor() + l)
                }
                _ => Err(mlua::Error::RuntimeError(
                    "wrong number of arguments".into(),
                )),
            }
        })?,
    )?;
    n.raw_set(
        "randomseed",
        lua.create_function(|_, args: MultiValue| {
            let seed = number_arg(args.front(), 1, "randomseed")?;
            super::run::rand48_seed(seed as i64 as i32);
            Ok(())
        })?,
    )?;
    let ctl = hook;
    n.raw_set(
        "killed",
        lua.create_function(move |_, ()| Ok(ctl.tripped.load(Ordering::SeqCst)))?,
    )?;
    n.raw_set(
        "errmsg",
        lua.create_function(|_, v: Value| {
            Ok(match v {
                Value::Error(e) => error_message(&e),
                other => other.to_string()?,
            })
        })?,
    )?;
    if is_functions {
        n.raw_set(
            "register_function",
            lua.create_function(super::functions::register_function)?,
        )?;
    }
    Ok(n)
}

/// xpcall message handler: normalize any error into
/// `{err = "CODE message", source = ..., line = ...}` with the position of
/// the user code that raised it.
fn error_handler(lua: &Lua, err: Value) -> mlua::Result<Table> {
    let t = lua.create_table()?;
    match err {
        Value::Table(e) => {
            let msg: Value = e.raw_get("err")?;
            t.raw_set("err", msg)?;
        }
        Value::String(s) => t.raw_set("err", format!("ERR {}", s.to_string_lossy()))?,
        Value::Error(e) => {
            let msg = error_message(&e);
            if msg.starts_with("ERR ") {
                t.raw_set("err", msg)?;
            } else {
                t.raw_set("err", format!("ERR {msg}"))?;
            }
        }
        other => t.raw_set("err", format!("ERR {}", other.to_string()?))?,
    }
    for level in 1..64 {
        let Some(frame) = lua.inspect_stack(level, |d| {
            let src = d.source();
            (
                src.what,
                src.source.map(|s| s.into_owned()),
                d.current_line(),
            )
        }) else {
            break;
        };
        let (what, source, line) = frame;
        if what == "C" || what == "tail" || source.as_deref().is_some_and(|s| s == PRELUDE_CHUNK) {
            continue;
        }
        if let Some(source) = source {
            t.raw_set("source", source)?;
        }
        if let Some(line) = line {
            t.raw_set("line", line)?;
        }
        break;
    }
    Ok(t)
}
