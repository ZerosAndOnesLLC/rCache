//! Redis Functions: FUNCTION LOAD / DELETE / LIST / DUMP / RESTORE / FLUSH /
//! KILL / STATS and FCALL / FCALL_RO.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use bytes::Bytes;
use mlua::{Function, Lua, MultiValue, Value};

use super::convert::{error_table, sanitize};
use super::rdb_string;
use super::run::{self, RunSpec};
use super::shebang::{self, FLAG_NAMES, INVALID_FUNCTION_NAME, INVALID_NAME};
use super::vm::{Limits, ScriptVm, StoredFunction};
use crate::command::CommandContext;
use crate::protocol::RespValue;

/// FUNCTION LOAD aborts library code running longer than this.
const LOAD_TIMEOUT: Duration = Duration::from_millis(500);

struct FunctionInfo<F = StoredFunction> {
    name: String,
    desc: Option<String>,
    flags: u32,
    func: F,
}

struct Library {
    name: String,
    code: Bytes,
    functions: Vec<FunctionInfo>,
}

/// A set of libraries with a case-insensitive function index.
#[derive(Default)]
struct LibSet {
    libraries: BTreeMap<String, Library>,
    /// lower-cased function name -> library name
    index: HashMap<String, String>,
}

impl LibSet {
    fn link(&mut self, lib: Library) {
        for f in &lib.functions {
            self.index
                .insert(f.name.to_ascii_lowercase(), lib.name.clone());
        }
        self.libraries.insert(lib.name.clone(), lib);
    }

    fn unlink(&mut self, name: &str) -> Option<Library> {
        let lib = self.libraries.remove(name)?;
        for f in &lib.functions {
            self.index.remove(&f.name.to_ascii_lowercase());
        }
        Some(lib)
    }

    fn function(&self, name: &str) -> Option<&FunctionInfo> {
        let lib = self.index.get(&name.to_ascii_lowercase())?;
        self.libraries
            .get(lib)?
            .functions
            .iter()
            .find(|f| f.name.eq_ignore_ascii_case(name))
    }

    fn function_count(&self) -> usize {
        self.libraries.values().map(|l| l.functions.len()).sum()
    }
}

struct FunctionsEngine {
    vm: ScriptVm,
    libs: LibSet,
}

static ENGINE: Mutex<Option<FunctionsEngine>> = Mutex::new(None);

fn with_engine<R>(f: impl FnOnce(&mut FunctionsEngine) -> R) -> Result<R, RespValue> {
    let mut guard = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    if guard.is_none() {
        let vm = ScriptVm::new(true).map_err(|e| {
            RespValue::error(format!(
                "ERR failed to initialize the Lua interpreter: {}",
                super::convert::error_message(&e)
            ))
        })?;
        *guard = Some(FunctionsEngine {
            vm,
            libs: LibSet::default(),
        });
    }
    let engine = guard.as_mut().expect("engine initialized above");
    let out = f(engine);
    VM_MEMORY.store(
        engine.vm.lua.used_memory(),
        std::sync::atomic::Ordering::Relaxed,
    );
    CACHE_MEMORY.store(
        engine
            .libs
            .libraries
            .values()
            .map(|l| {
                LIBRARY_OVERHEAD
                    + l.name.len()
                    + l.code.len()
                    + l.functions.len() * FUNCTION_OVERHEAD
            })
            .sum(),
        std::sync::atomic::Ordering::Relaxed,
    );
    LIBRARY_COUNT.store(
        engine.libs.libraries.len(),
        std::sync::atomic::Ordering::Relaxed,
    );
    FUNCTION_COUNT.store(
        engine.libs.function_count(),
        std::sync::atomic::Ordering::Relaxed,
    );
    Ok(out)
}

/// Approximate bookkeeping per library and per function, for INFO
/// used_memory_functions.
const LIBRARY_OVERHEAD: usize = 128;
const FUNCTION_OVERHEAD: usize = 96;

/// INFO used_memory_vm_functions / used_memory_functions, refreshed after
/// every use of the engine.
static VM_MEMORY: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static CACHE_MEMORY: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// (Lua VM bytes, library cache bytes) of the functions engine.
pub(crate) fn memory() -> (usize, usize) {
    (
        VM_MEMORY.load(std::sync::atomic::Ordering::Relaxed),
        CACHE_MEMORY.load(std::sync::atomic::Ordering::Relaxed),
    )
}

/// Library/function counts, kept outside the engine lock so FUNCTION STATS
/// can answer while a function is running (and holding the engine).
static LIBRARY_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static FUNCTION_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// FUNCTION STATS without taking the engine lock (used while a script is busy).
pub(crate) fn busy_stats() -> RespValue {
    let running = match run::running_function() {
        Some((name, command, ms)) => RespValue::array(vec![
            bulk("name"),
            bulk(&name),
            bulk("command"),
            RespValue::array(command.into_iter().map(RespValue::bulk_string).collect()),
            bulk("duration_ms"),
            RespValue::integer(ms as i64),
        ]),
        None => RespValue::Null,
    };
    RespValue::array(vec![
        bulk("running_script"),
        running,
        bulk("engines"),
        RespValue::array(vec![
            bulk("LUA"),
            RespValue::array(vec![
                bulk("libraries_count"),
                RespValue::integer(LIBRARY_COUNT.load(std::sync::atomic::Ordering::Relaxed) as i64),
                bulk("functions_count"),
                RespValue::integer(FUNCTION_COUNT.load(std::sync::atomic::Ordering::Relaxed) as i64),
            ]),
        ]),
    ])
}

/// Functions registered while FUNCTION LOAD runs a library's code.
struct LoadCtx {
    functions: Vec<FunctionInfo<Function>>,
}

/// Value of a named/positional argument when it is a string (or a number,
/// which Lua converts).
fn lua_string(lua: &Lua, v: &Value) -> mlua::Result<Option<String>> {
    match v {
        Value::String(_) | Value::Integer(_) | Value::Number(_) => {
            Ok(lua.coerce_string(v.clone())?.map(|s| s.to_string_lossy()))
        }
        _ => Ok(None),
    }
}

/// `server.register_function` (library load API). Returns nil on success or
/// an error table for the Lua wrapper to raise.
pub(crate) fn register_function(lua: &Lua, args: MultiValue) -> mlua::Result<Value> {
    let err = |m: &str| -> mlua::Result<Value> { Ok(Value::Table(error_table(lua, m)?)) };
    if lua.app_data_ref::<LoadCtx>().is_none() {
        return err("server.register_function can only be called on FUNCTION LOAD command");
    }
    let (name, desc, func, flags) = match args.len() {
        1 => {
            let Value::Table(t) = &args[0] else {
                return err(
                    "calling server.register_function with a single argument is only applicable to Lua table (representing named arguments).",
                );
            };
            let mut name = None;
            let mut desc = None;
            let mut func = None;
            let mut flags = 0;
            for pair in t.pairs::<Value, Value>() {
                let (k, v) = pair?;
                let Some(key) = lua_string(lua, &k)? else {
                    return err(
                        "named argument key given to server.register_function is not a string",
                    );
                };
                match key.to_ascii_lowercase().as_str() {
                    "function_name" => match lua_string(lua, &v)? {
                        Some(s) => name = Some(s),
                        None => {
                            return err(
                                "function_name argument given to server.register_function must be a string",
                            );
                        }
                    },
                    "description" => match lua_string(lua, &v)? {
                        Some(s) => desc = Some(s),
                        None => {
                            return err(
                                "description argument given to server.register_function must be a string",
                            );
                        }
                    },
                    "callback" => match v {
                        Value::Function(f) => func = Some(f),
                        _ => {
                            return err(
                                "callback argument given to server.register_function must be a function",
                            );
                        }
                    },
                    "flags" => {
                        let Value::Table(ft) = v else {
                            return err(
                                "flags argument to server.register_function must be a table representing function flags",
                            );
                        };
                        let mut i = 1;
                        loop {
                            let item: Value = ft.raw_get(i)?;
                            if item.is_nil() {
                                break;
                            }
                            let flag = lua_string(lua, &item)?.and_then(|s| {
                                FLAG_NAMES
                                    .iter()
                                    .find(|(_, n)| n.eq_ignore_ascii_case(&s))
                                    .map(|(f, _)| *f)
                            });
                            match flag {
                                Some(f) => flags |= f,
                                None => return err("unknown flag given"),
                            }
                            i += 1;
                        }
                    }
                    _ => return err("unknown argument given to server.register_function"),
                }
            }
            let Some(name) = name else {
                return err("server.register_function must get a function name argument");
            };
            let Some(func) = func else {
                return err("server.register_function must get a callback argument");
            };
            (name, desc, func, flags)
        }
        2 => {
            let Some(name) = lua_string(lua, &args[0])? else {
                return err("first argument to server.register_function must be a string");
            };
            let Value::Function(func) = &args[1] else {
                return err("second argument to server.register_function must be a function");
            };
            (name, None, func.clone(), 0)
        }
        _ => return err("wrong number of arguments to server.register_function"),
    };
    if !shebang::valid_name(name.as_bytes()) {
        return err(INVALID_FUNCTION_NAME);
    }
    let Some(mut ctx) = lua.app_data_mut::<LoadCtx>() else {
        return err("server.register_function can only be called on FUNCTION LOAD command");
    };
    if ctx
        .functions
        .iter()
        .any(|f| f.name.eq_ignore_ascii_case(&name))
    {
        return err("Function already exists in the library");
    }
    ctx.functions.push(FunctionInfo {
        name,
        desc,
        flags,
        func,
    });
    Ok(Value::Nil)
}

/// Compile a library's code and run it to collect its functions.
fn compile_library(vm: &ScriptVm, body: &[u8]) -> Result<Vec<FunctionInfo>, String> {
    let chunk = vm
        .compile(body, "@user_function")
        .map_err(|e| format!("Error compiling function: {e}"))?;
    let (Some(env_meta), Some(load_env)) = (&vm.env_meta, &vm.load_env) else {
        return Err("Error registering functions: not a functions interpreter".into());
    };
    let swap = |index: &mlua::Table| env_meta.raw_set("__index", index.clone());
    let lua = &vm.lua;
    let memory_before = lua.used_memory();
    lua.set_app_data(LoadCtx {
        functions: Vec::new(),
    });
    vm.hook.begin(Limits {
        deadline: Some(Instant::now() + LOAD_TIMEOUT),
        timeout_msg: "ERR FUNCTION LOAD timeout",
        kill: None,
    });
    let outcome: Result<(), String> = (|| {
        swap(load_env).map_err(|e| super::convert::error_message(&e))?;
        let res: mlua::Result<(bool, Value)> = vm.xpcall.call((chunk, vm.handler.clone()));
        match res {
            Ok((true, _)) => Ok(()),
            Ok((false, Value::Table(t))) => {
                let msg: Option<String> = t.raw_get("err").ok().flatten();
                Err(msg.unwrap_or_else(|| "ERR unknown error".into()))
            }
            Ok((false, other)) => Err(format!("ERR {:?}", other)),
            Err(e) => Err(format!("ERR {}", super::convert::error_message(&e))),
        }
    })();
    vm.hook.end();
    let restored = swap(&vm.globals);
    let ctx = lua.remove_app_data::<LoadCtx>();
    // Library code that built large temporary values (a long description,
    // say) leaves that much garbage: collect it now rather than leave it to
    // the incremental collector. Ordinary loads skip the full collection,
    // which would make loading many libraries quadratic.
    // Each collection also halves Lua's shared string buffer, which a long
    // concatenation grows, so collect while that keeps freeing memory.
    let grown = lua.used_memory().saturating_sub(memory_before);
    if grown > (1 << 20).max(memory_before) {
        for _ in 0..16 {
            let used = lua.used_memory();
            if lua.gc_collect().is_err() || used - lua.used_memory().min(used) < 64 * 1024 {
                break;
            }
        }
    }
    if let Err(e) = restored {
        return Err(format!(
            "Error registering functions: {}",
            super::convert::error_message(&e)
        ));
    }
    outcome.map_err(|e| format!("Error registering functions: {e}"))?;
    ctx.map(|c| c.functions)
        .unwrap_or_default()
        .into_iter()
        .map(|f| {
            Ok(FunctionInfo {
                func: vm.store_function(f.func).map_err(|e| {
                    format!(
                        "Error registering functions: {}",
                        super::convert::error_message(&e)
                    )
                })?,
                name: f.name,
                desc: f.desc,
                flags: f.flags,
            })
        })
        .collect()
}

/// `functionsCreateWithLibraryCtx`: compile `code` and link it into `set`.
fn create_library(
    vm: &ScriptVm,
    set: &mut LibSet,
    code: Bytes,
    replace: bool,
) -> Result<String, String> {
    let meta = shebang::library_meta(&code)?;
    if !shebang::valid_name(meta.name.as_bytes()) {
        return Err(INVALID_NAME.into());
    }
    if !meta.engine.eq_ignore_ascii_case("lua") {
        return Err(format!("Engine '{}' not found", meta.engine));
    }
    if set.libraries.contains_key(&meta.name) && !replace {
        return Err(format!("Library '{}' already exists", meta.name));
    }
    let functions = compile_library(vm, &code[meta.body_offset..])?;
    if functions.is_empty() {
        return Err("No functions registered".into());
    }
    let old = set.unlink(&meta.name);
    if let Some(f) = functions
        .iter()
        .find(|f| set.index.contains_key(&f.name.to_ascii_lowercase()))
    {
        let err = format!("Function {} already exists", f.name);
        if let Some(old) = old {
            set.link(old);
        }
        return Err(err);
    }
    set.link(Library {
        name: meta.name.clone(),
        code,
        functions,
    });
    Ok(meta.name)
}

/// `libraryJoin`: add the libraries of `src` to `dst`.
fn join(dst: &mut LibSet, src: LibSet, replace: bool) -> Result<(), String> {
    let mut replaced = Vec::new();
    for name in src.libraries.keys() {
        if dst.libraries.contains_key(name) {
            if !replace {
                return Err(format!("Library {name} already exists"));
            }
            replaced.extend(dst.unlink(name));
        }
    }
    let collision = src
        .libraries
        .values()
        .flat_map(|l| l.functions.iter())
        .find(|f| dst.index.contains_key(&f.name.to_ascii_lowercase()))
        .map(|f| f.name.clone());
    if let Some(name) = collision {
        for lib in replaced {
            dst.link(lib);
        }
        return Err(format!("Function {name} already exists"));
    }
    for (_, lib) in src.libraries {
        dst.link(lib);
    }
    Ok(())
}

fn dump(set: &LibSet) -> Vec<u8> {
    let mut out = Vec::new();
    for lib in set.libraries.values() {
        out.push(rdb_string::OPCODE_FUNCTION2);
        rdb_string::write_string(&mut out, &lib.code);
    }
    rdb_string::seal(out)
}

/// The code of every loaded library, in name order, for RDB snapshots
/// (`rdbSaveFunctions`). Empty when the functions engine was never used.
/// (functions, libraries) loaded (INFO number_of_functions /
/// number_of_libraries); zeros while a function is running.
pub(crate) fn counts() -> (usize, usize) {
    ENGINE
        .try_lock()
        .ok()
        .and_then(|g| {
            g.as_ref().map(|e| {
                let libs = &e.libs.libraries;
                (libs.values().map(|l| l.functions.len()).sum(), libs.len())
            })
        })
        .unwrap_or((0, 0))
}

/// Whether function `name` declares `no-writes` (CLIENT PAUSE WRITE lets
/// those run). `None` if it doesn't exist or a function is running and holds
/// the engine; callers then treat it as a write.
pub(crate) fn function_read_only(name: &str) -> Option<bool> {
    let guard = ENGINE.try_lock().ok()?;
    let f = guard.as_ref()?.libs.function(name)?;
    Some(f.flags & super::shebang::FLAG_NO_WRITES != 0)
}

pub(crate) fn library_codes() -> Vec<Bytes> {
    let guard = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    guard
        .as_ref()
        .map(|engine| {
            engine
                .libs
                .libraries
                .values()
                .map(|lib| lib.code.clone())
                .collect()
        })
        .unwrap_or_default()
}

/// Install the libraries found in an RDB file (`RDB_OPCODE_FUNCTION2`
/// payloads), as `rdbFunctionLoad` does at startup: each library is created
/// without replace semantics, so a duplicate library or function name, or
/// code that fails to compile, fails the load. The libraries replace the
/// current set only if all of them load.
pub(crate) fn load_rdb_libraries(codes: Vec<Bytes>) -> Result<(), String> {
    let result = with_engine(|engine| {
        let mut set = LibSet::default();
        for code in codes {
            create_library(&engine.vm, &mut set, code, false)?;
        }
        engine.libs = set;
        Ok(())
    });
    match result {
        Ok(r) => r,
        Err(_) => Err("failed to initialize the Lua interpreter".into()),
    }
}

/// Parse a FUNCTION DUMP payload into a new library set.
fn restore(vm: &ScriptVm, payload: &[u8]) -> Result<LibSet, String> {
    let Some(body) = rdb_string::verify(payload) else {
        return Err("DUMP payload version or checksum are wrong".into());
    };
    let mut reader = rdb_string::Reader::new(body);
    let mut set = LibSet::default();
    while !reader.at_end() {
        match reader.byte() {
            Some(rdb_string::OPCODE_FUNCTION_PRE_GA) => {
                return Err("Pre-GA function format not supported".into());
            }
            Some(rdb_string::OPCODE_FUNCTION2) => {}
            Some(_) => return Err("given type is not a function".into()),
            None => return Err("can not read data type".into()),
        }
        let Some(code) = reader.string() else {
            return Err("Failed loading library payload".into());
        };
        create_library(vm, &mut set, Bytes::from(code), false)?;
    }
    Ok(set)
}

fn bulk(s: &str) -> RespValue {
    RespValue::bulk_string(Bytes::from(s.to_string()))
}

fn list(set: &LibSet, args: &[Bytes]) -> RespValue {
    let mut with_code = false;
    let mut pattern: Option<String> = None;
    let mut i = 2;
    while i < args.len() {
        let arg = String::from_utf8_lossy(&args[i]);
        if !with_code && arg.eq_ignore_ascii_case("withcode") {
            with_code = true;
        } else if pattern.is_none() && arg.eq_ignore_ascii_case("libraryname") {
            if i >= args.len() - 1 {
                return RespValue::error("ERR library name argument was not given");
            }
            i += 1;
            pattern = Some(String::from_utf8_lossy(&args[i]).to_ascii_lowercase());
        } else {
            return RespValue::error(sanitize(&format!("ERR Unknown argument {arg}")));
        }
        i += 1;
    }
    let mut out = Vec::new();
    for lib in set.libraries.values() {
        if let Some(p) = &pattern
            && !crate::storage::db::glob_match(p, &lib.name.to_ascii_lowercase())
        {
            continue;
        }
        let functions = lib
            .functions
            .iter()
            .map(|f| {
                let flags = FLAG_NAMES
                    .iter()
                    .filter(|(flag, _)| f.flags & flag != 0)
                    .map(|(_, n)| RespValue::SimpleString((*n).to_string().into()))
                    .collect();
                RespValue::array(vec![
                    bulk("name"),
                    bulk(&f.name),
                    bulk("description"),
                    f.desc.as_deref().map(bulk).unwrap_or(RespValue::Null),
                    bulk("flags"),
                    RespValue::array(flags),
                ])
            })
            .collect();
        let mut entry = vec![
            bulk("library_name"),
            bulk(&lib.name),
            bulk("engine"),
            bulk("LUA"),
            bulk("functions"),
            RespValue::array(functions),
        ];
        if with_code {
            entry.push(bulk("library_code"));
            entry.push(RespValue::bulk_string(lib.code.clone()));
        }
        out.push(RespValue::array(entry));
    }
    RespValue::array(out)
}

fn stats(set: &LibSet) -> RespValue {
    let running = match run::running_function() {
        Some((name, command, ms)) => RespValue::array(vec![
            bulk("name"),
            bulk(&name),
            bulk("command"),
            RespValue::array(command.into_iter().map(RespValue::bulk_string).collect()),
            bulk("duration_ms"),
            RespValue::integer(ms as i64),
        ]),
        None => RespValue::Null,
    };
    RespValue::array(vec![
        bulk("running_script"),
        running,
        bulk("engines"),
        RespValue::array(vec![
            bulk("LUA"),
            RespValue::array(vec![
                bulk("libraries_count"),
                RespValue::integer(set.libraries.len() as i64),
                bulk("functions_count"),
                RespValue::integer(set.function_count() as i64),
            ]),
        ]),
    ])
}

const FUNCTION_HELP: &[&str] = &[
    "FUNCTION <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "LOAD [REPLACE] <FUNCTION CODE>",
    "    Create a new library with the given library name and code.",
    "DELETE <LIBRARY NAME>",
    "    Delete the given library.",
    "LIST [LIBRARYNAME PATTERN] [WITHCODE]",
    "    Return general information on all the libraries:",
    "    * Library name",
    "    * The engine used to run the Library",
    "    * Library description",
    "    * Functions list",
    "    * Library code (if WITHCODE is given)",
    "    It also possible to get only function that matches a pattern using LIBRARYNAME argument.",
    "FLUSH [ASYNC|SYNC]",
    "    Delete all the libraries.",
    "    When called without the optional mode argument, the behavior is determined by the",
    "    lazyfree-lazy-user-flush configuration directive. Valid modes are:",
    "    * ASYNC: Asynchronously flush the libraries.",
    "    * SYNC: Synchronously flush the libraries.",
    "DUMP",
    "    Return a serialized payload representing the current libraries, can be restored using FUNCTION RESTORE command",
    "RESTORE <PAYLOAD> [FLUSH|APPEND|REPLACE]",
    "    Restore the libraries represented by the given payload, it is possible to give a restore policy to",
    "    control how to handle existing libraries (default APPEND):",
    "    * FLUSH: delete all existing libraries.",
    "    * APPEND: appends the restored libraries to the existing libraries. On collision, abort.",
    "    * REPLACE: appends the restored libraries to the existing libraries, On collision, replace the old",
    "      libraries with the new libraries (notice that even on this option there is a chance of failure",
    "      in case of functions name collision with another library).",
    "KILL",
    "    Kill the current running function.",
    "STATS",
    "    Return information about the current running function.",
    "HELP",
    "    Print this help.",
];

fn syntax_error(sub: &[u8]) -> RespValue {
    RespValue::error(sanitize(&format!(
        "ERR unknown subcommand or wrong number of arguments for '{}'. Try FUNCTION HELP.",
        String::from_utf8_lossy(sub)
    )))
}

/// FUNCTION subcommands.
pub(crate) fn function_command(ctx: &mut CommandContext) -> RespValue {
    let args = &ctx.args;
    let sub = String::from_utf8_lossy(&args[1]).to_ascii_uppercase();
    let arity: i32 = match sub.as_str() {
        "LOAD" | "RESTORE" => -3,
        "DELETE" => 3,
        "LIST" | "FLUSH" => -2,
        "DUMP" | "KILL" | "STATS" | "HELP" => 2,
        _ => {
            return RespValue::error(format!(
                "ERR unknown subcommand '{}'. Try FUNCTION HELP.",
                sanitize(&String::from_utf8_lossy(&args[1]))
            ));
        }
    };
    if !run::arity_ok(arity, args.len()) {
        return RespValue::error(format!(
            "ERR wrong number of arguments for 'function|{}' command",
            sub.to_ascii_lowercase()
        ));
    }
    match sub.as_str() {
        "HELP" => return super::eval::help_reply(FUNCTION_HELP),
        "KILL" => return run::kill(false),
        _ => {}
    }
    let outcome = with_engine(|engine| match sub.as_str() {
        "LOAD" => {
            let mut replace = false;
            for opt in &args[2..args.len() - 1] {
                if opt.eq_ignore_ascii_case(b"replace") {
                    replace = true;
                } else {
                    return RespValue::error(sanitize(&format!(
                        "ERR Unknown option given: {}",
                        String::from_utf8_lossy(opt)
                    )));
                }
            }
            let code = args[args.len() - 1].clone();
            match create_library(&engine.vm, &mut engine.libs, code, replace) {
                Ok(name) => RespValue::bulk_string(Bytes::from(name)),
                Err(e) => RespValue::error(sanitize(&format!("ERR {e}"))),
            }
        }
        "DELETE" => {
            let name = String::from_utf8_lossy(&args[2]);
            match engine.libs.unlink(&name) {
                Some(_) => RespValue::ok(),
                None => RespValue::error("ERR Library not found"),
            }
        }
        "LIST" => list(&engine.libs, args),
        "DUMP" => RespValue::bulk_string(Bytes::from(dump(&engine.libs))),
        "STATS" => stats(&engine.libs),
        "FLUSH" => {
            if args.len() > 3 {
                return syntax_error(&args[1]);
            }
            if args.len() == 3 {
                let mode = String::from_utf8_lossy(&args[2]).to_ascii_uppercase();
                if mode != "SYNC" && mode != "ASYNC" {
                    return RespValue::error("ERR FUNCTION FLUSH only supports SYNC|ASYNC option");
                }
            }
            // Like Valkey, start over on a fresh interpreter so the memory
            // of the flushed libraries is released.
            match ScriptVm::new(true) {
                Ok(vm) => engine.vm = vm,
                Err(e) => {
                    return RespValue::error(format!(
                        "ERR failed to initialize the Lua interpreter: {}",
                        super::convert::error_message(&e)
                    ));
                }
            }
            engine.libs = LibSet::default();
            RespValue::ok()
        }
        "RESTORE" => {
            if args.len() > 4 {
                return syntax_error(&args[1]);
            }
            let policy = args
                .get(3)
                .map(|p| String::from_utf8_lossy(p).to_ascii_uppercase())
                .unwrap_or_else(|| "APPEND".into());
            if !matches!(policy.as_str(), "APPEND" | "REPLACE" | "FLUSH") {
                return RespValue::error(
                    "ERR Wrong restore policy given, value should be either FLUSH, APPEND or REPLACE.",
                );
            }
            let restored = match restore(&engine.vm, &args[2]) {
                Ok(set) => set,
                Err(e) => return RespValue::error(sanitize(&format!("ERR {e}"))),
            };
            if policy == "FLUSH" {
                engine.libs = restored;
            } else if let Err(e) = join(&mut engine.libs, restored, policy == "REPLACE") {
                return RespValue::error(sanitize(&format!("ERR {e}")));
            }
            RespValue::ok()
        }
        _ => RespValue::error("ERR unknown subcommand"),
    });
    outcome.unwrap_or_else(|e| e)
}

/// FCALL / FCALL_RO.
pub(crate) fn fcall_command(ctx: &mut CommandContext) -> RespValue {
    let ro = ctx.args[0].eq_ignore_ascii_case(b"FCALL_RO");
    let fname = String::from_utf8_lossy(&ctx.args[1]).into_owned();
    let store = &mut *ctx.store;
    let args = &ctx.args;
    let db = ctx.db_index;
    let start_time = ctx.start_time;
    let outcome = with_engine(|engine| {
        let Some(f) = engine.libs.function(&fname) else {
            return RespValue::error("ERR Function not found");
        };
        let numkeys =
            match run::parse_numkeys(&args[2], args.len(), "ERR Bad number of keys provided") {
                Ok(n) => n,
                Err(e) => return e,
            };
        let mode = match run::prepare(f.flags, ro) {
            Ok(r) => r,
            Err(e) => return e,
        };
        let func = match engine.vm.function(&f.func) {
            Ok(func) => func,
            Err(e) => {
                return RespValue::error(format!(
                    "ERR {}",
                    sanitize(&super::convert::error_message(&e))
                ));
            }
        };
        run::run(
            &engine.vm,
            store,
            RunSpec {
                is_eval: false,
                name: f.name.clone(),
                func,
                keys: &args[3..3 + numkeys],
                argv: &args[3 + numkeys..],
                mode,
                command: args,
                db,
                start_time,
            },
        )
    });
    outcome.unwrap_or_else(|e| e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::Store;

    fn run_cmd(store: &mut Store, args: Vec<Bytes>) -> RespValue {
        let mut ctx = CommandContext {
            store,
            db_index: 0,
            args,
            start_time: Instant::now(),
        };
        if ctx.args[0].eq_ignore_ascii_case(b"FUNCTION") {
            function_command(&mut ctx)
        } else {
            fcall_command(&mut ctx)
        }
    }

    fn b(s: &str) -> Bytes {
        Bytes::from(s.to_string())
    }

    fn load(store: &mut Store, code: &str) -> RespValue {
        run_cmd(store, vec![b("FUNCTION"), b("LOAD"), b(code)])
    }

    #[test]
    fn load_call_dump_restore() {
        let mut s = Store::new(16);
        let code = "#!lua name=unitlib\nserver.register_function{function_name='unit_f', \
                    callback=function(keys, args) return args[1] end, flags={'no-writes'}}";
        assert_eq!(
            run_cmd(
                &mut s,
                vec![b("FUNCTION"), b("LOAD"), b("REPLACE"), b(code)]
            ),
            RespValue::bulk_string(b("unitlib"))
        );
        assert_eq!(
            run_cmd(&mut s, vec![b("FCALL_RO"), b("UNIT_F"), b("0"), b("hi")]),
            RespValue::bulk_string(b("hi"))
        );
        let RespValue::BulkString(payload) = run_cmd(&mut s, vec![b("FUNCTION"), b("DUMP")]) else {
            panic!("dump failed");
        };
        assert_eq!(
            run_cmd(&mut s, vec![b("FUNCTION"), b("RESTORE"), payload.clone()]),
            RespValue::error("ERR Library unitlib already exists")
        );
        assert_eq!(
            run_cmd(
                &mut s,
                vec![b("FUNCTION"), b("RESTORE"), payload, b("REPLACE")]
            ),
            RespValue::ok()
        );
        assert_eq!(
            run_cmd(&mut s, vec![b("FUNCTION"), b("DELETE"), b("unitlib")]),
            RespValue::ok()
        );
        assert_eq!(
            run_cmd(&mut s, vec![b("FCALL"), b("unit_f"), b("0")]),
            RespValue::error("ERR Function not found")
        );
    }

    #[test]
    fn load_errors() {
        let mut s = Store::new(16);
        assert_eq!(
            load(&mut s, "#!lua name=unit_bad\nreturn 1"),
            RespValue::error("ERR No functions registered")
        );
        let RespValue::Error(e) = load(&mut s, "#!lua name=unit_bad\nmath.random()") else {
            panic!("expected an error");
        };
        assert!(e.contains("nonexistent global variable 'math'"), "{e}");
        let RespValue::Error(e) = load(
            &mut s,
            "#!lua name=unit_bad\nlocal a = 1 while true do a = a + 1 end",
        ) else {
            panic!("expected an error");
        };
        assert!(e.contains("FUNCTION LOAD timeout"), "{e}");
    }
}
