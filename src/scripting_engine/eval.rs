//! EVAL / EVALSHA / EVAL_RO / EVALSHA_RO and the SCRIPT command.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use bytes::Bytes;

use super::run::{self, RunSpec};
use super::shebang;
use super::vm::{ScriptVm, StoredFunction};
use crate::command::CommandContext;
use crate::protocol::RespValue;

/// Hex SHA1, the EVALSHA script identifier.
pub(crate) fn sha1_hex(data: &[u8]) -> String {
    use sha1::{Digest, Sha1};
    crate::hex::encode(&Sha1::digest(data))
}

struct Script {
    flags: u32,
    func: StoredFunction,
    /// The script source, for SCRIPT SHOW.
    body: Bytes,
    /// Position in the EVAL LRU list; `None` for scripts added (or
    /// promoted) by SCRIPT LOAD, which are never evicted.
    lru: Option<u64>,
}

/// EVAL-created scripts kept at most (Valkey's LRU_LIST_LENGTH): the
/// least recently used one is evicted to make room for a new one.
const LRU_LIST_LENGTH: usize = 500;
/// Approximate per-script bookkeeping (SHA key, entry, compiled function
/// handle), and per-LRU-entry cost, for INFO used_memory_scripts_eval.
const SCRIPT_OVERHEAD: usize = 40 + 96;
const LRU_ENTRY_OVERHEAD: usize = 40 + 32;

/// INFO evicted_scripts.
static EVICTED_SCRIPTS: AtomicU64 = AtomicU64::new(0);
/// INFO used_memory_scripts_eval / used_memory_vm_eval, refreshed after
/// every use of the engine so INFO can read them while a script runs.
static CACHE_MEMORY: AtomicUsize = AtomicUsize::new(0);
static VM_MEMORY: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn evicted_scripts() -> u64 {
    EVICTED_SCRIPTS.load(Ordering::Relaxed)
}

/// CONFIG RESETSTAT.
pub(crate) fn reset_stats() {
    EVICTED_SCRIPTS.store(0, Ordering::Relaxed);
}

/// (Lua VM bytes, script cache bytes) of the EVAL engine.
pub(crate) fn memory() -> (usize, usize) {
    (
        VM_MEMORY.load(Ordering::Relaxed),
        CACHE_MEMORY.load(Ordering::Relaxed),
    )
}

/// The maxmemory-scripts limit in bytes, if any: an absolute size, or a
/// percentage of maxmemory (ignored while maxmemory is 0). Never below 128KB,
/// so a bad setting cannot stop scripts from being cached at all.
fn scripts_memory_limit() -> Option<usize> {
    let rc = crate::runtime_config::try_get()?;
    let raw = rc.value("maxmemory-scripts")?;
    let limit = match raw.strip_suffix('%') {
        Some(pct) => {
            let pct: f64 = pct.parse().ok()?;
            let maxmemory = rc.maxmemory();
            if pct <= 0.0 || maxmemory == 0 {
                return None;
            }
            (maxmemory as f64 * pct / 100.0) as usize
        }
        None => match raw.parse::<usize>().ok()? {
            0 => return None,
            n => n,
        },
    };
    Some(limit.max(128 * 1024))
}

/// Apply maxmemory-scripts after a configuration change (called
/// periodically). Skipped while a script runs and holds the engine.
pub(crate) fn evict_over_memory_limit() {
    if scripts_memory_limit().is_none() {
        return;
    }
    let Ok(mut guard) = ENGINE.try_lock() else {
        return;
    };
    if let Some(engine) = guard.as_mut() {
        engine.evict_over_memory_limit();
        CACHE_MEMORY.store(engine.cache_memory, Ordering::Relaxed);
    }
}

fn script_memory(body: &Bytes) -> usize {
    SCRIPT_OVERHEAD + body.len()
}

/// The EVAL interpreter and its script cache.
struct EvalEngine {
    vm: ScriptVm,
    scripts: HashMap<String, Script>,
    /// `lua-enable-insecure-api` when the interpreter was created.
    insecure_api: bool,
    /// EVAL-created scripts by last use (oldest first).
    lru: BTreeMap<u64, String>,
    lru_tick: u64,
    /// Script cache memory (see `memory`).
    cache_memory: usize,
    /// The part of `cache_memory` used by EVAL-created scripts, which is
    /// what maxmemory-scripts limits.
    eval_memory: usize,
}

static ENGINE: Mutex<Option<EvalEngine>> = Mutex::new(None);

/// Lock the engine slot. Like Valkey, changing `lua-enable-insecure-api`
/// resets the EVAL interpreter and flushes its script cache; the reset
/// happens here, on the next use.
fn lock_engine() -> MutexGuard<'static, Option<EvalEngine>> {
    let mut guard = ENGINE.lock().unwrap_or_else(|e| e.into_inner());
    if guard
        .as_ref()
        .is_some_and(|e| e.insecure_api != super::vm::allow_deprecated_api())
    {
        *guard = None;
        CACHE_MEMORY.store(0, Ordering::Relaxed);
        VM_MEMORY.store(0, Ordering::Relaxed);
    }
    guard
}

/// Drop the interpreter and its script cache (SCRIPT FLUSH).
fn reset_engine() {
    *ENGINE.lock().unwrap_or_else(|e| e.into_inner()) = None;
    CACHE_MEMORY.store(0, Ordering::Relaxed);
    VM_MEMORY.store(0, Ordering::Relaxed);
}

fn with_engine<R>(f: impl FnOnce(&mut EvalEngine) -> R) -> Result<R, RespValue> {
    let mut guard = lock_engine();
    if guard.is_none() {
        let insecure_api = super::vm::allow_deprecated_api();
        let vm = ScriptVm::new(false).map_err(|e| {
            RespValue::error(format!(
                "ERR failed to initialize the Lua interpreter: {}",
                super::convert::error_message(&e)
            ))
        })?;
        *guard = Some(EvalEngine {
            vm,
            scripts: HashMap::new(),
            insecure_api,
            lru: BTreeMap::new(),
            lru_tick: 0,
            cache_memory: 0,
            eval_memory: 0,
        });
    }
    let engine = guard.as_mut().expect("engine initialized above");
    let out = f(engine);
    CACHE_MEMORY.store(engine.cache_memory, Ordering::Relaxed);
    VM_MEMORY.store(engine.vm.lua.used_memory(), Ordering::Relaxed);
    Ok(out)
}

/// Whether the cached script `sha` declares `no-writes` (CLIENT PAUSE WRITE
/// lets those run). `None` if it isn't cached or the engine is busy running
/// a script — callers then treat it as a write.
pub(crate) fn cached_script_read_only(sha: &str) -> Option<bool> {
    let guard = ENGINE.try_lock().ok()?;
    let script = guard.as_ref()?.scripts.get(&sha.to_ascii_lowercase())?;
    Some(script.flags & super::shebang::FLAG_NO_WRITES != 0)
}

/// Number of scripts in the EVAL cache (INFO number_of_cached_scripts); 0
/// while a script is running and holds the engine.
pub(crate) fn cached_script_count() -> usize {
    ENGINE
        .try_lock()
        .ok()
        .and_then(|g| g.as_ref().map(|e| e.scripts.len()))
        .unwrap_or(0)
}

const NOSCRIPT: &str = "NOSCRIPT No matching script. Please use EVAL.";

impl EvalEngine {
    /// Compile and cache a script body (`luaCreateFunction`), returning its
    /// SHA1. Scripts created by EVAL (`from_eval`) join the LRU list, evicting
    /// the least recently used one when it is full; SCRIPT LOAD of a cached
    /// EVAL script takes it off the list for good.
    fn create(&mut self, body: &[u8], from_eval: bool) -> Result<String, RespValue> {
        let sha = sha1_hex(body);
        if let Some(script) = self.scripts.get_mut(&sha) {
            if !from_eval && let Some(tick) = script.lru.take() {
                self.lru.remove(&tick);
                self.cache_memory -= LRU_ENTRY_OVERHEAD;
                self.eval_memory -= script_memory(&script.body) + LRU_ENTRY_OVERHEAD;
            }
            return Ok(sha);
        }
        let (flags, shebang_len) =
            shebang::eval_shebang(body).map_err(|e| RespValue::error(format!("ERR {e}")))?;
        let func = self
            .vm
            .compile(&body[shebang_len..], "@user_script")
            .map_err(|e| {
                RespValue::error(super::convert::sanitize(&format!(
                    "ERR Error compiling script (new function): {e}"
                )))
            })?;
        let func = self.vm.store_function(func).map_err(|e| {
            RespValue::error(format!(
                "ERR Error compiling script (new function): {}",
                super::convert::error_message(&e)
            ))
        })?;
        let body = Bytes::copy_from_slice(body);
        let lru = if from_eval {
            self.evict_over_memory_limit();
            while self.lru.len() >= LRU_LIST_LENGTH && self.evict_oldest() {}
            self.lru_tick += 1;
            self.lru.insert(self.lru_tick, sha.clone());
            self.cache_memory += LRU_ENTRY_OVERHEAD;
            self.eval_memory += script_memory(&body) + LRU_ENTRY_OVERHEAD;
            Some(self.lru_tick)
        } else {
            None
        };
        self.cache_memory += script_memory(&body);
        self.scripts.insert(
            sha.clone(),
            Script {
                flags,
                func,
                body,
                lru,
            },
        );
        Ok(sha)
    }

    /// Evict the least recently used EVAL script; false if there is none.
    fn evict_oldest(&mut self) -> bool {
        let Some((_, oldest)) = self.lru.pop_first() else {
            return false;
        };
        if let Some(old) = self.scripts.remove(&oldest) {
            let mem = script_memory(&old.body) + LRU_ENTRY_OVERHEAD;
            self.cache_memory -= mem;
            self.eval_memory -= mem;
        }
        EVICTED_SCRIPTS.fetch_add(1, Ordering::Relaxed);
        true
    }

    /// Evict EVAL scripts while they use more than maxmemory-scripts.
    fn evict_over_memory_limit(&mut self) {
        let Some(limit) = scripts_memory_limit() else {
            return;
        };
        while self.eval_memory > limit && self.evict_oldest() {}
    }

    /// Move an EVAL script to the most recently used end of the LRU list.
    fn touch(&mut self, sha: &str) {
        let Some(script) = self.scripts.get_mut(sha) else {
            return;
        };
        if let Some(tick) = script.lru {
            self.lru.remove(&tick);
            self.lru_tick += 1;
            self.lru.insert(self.lru_tick, sha.to_string());
            script.lru = Some(self.lru_tick);
        }
    }
}

/// EVAL, EVALSHA, EVAL_RO and EVALSHA_RO.
pub(crate) fn eval_command(ctx: &mut CommandContext) -> RespValue {
    let name = String::from_utf8_lossy(&ctx.args[0]).to_ascii_uppercase();
    let evalsha = name.starts_with("EVALSHA");
    let ro = name.ends_with("_RO");
    if evalsha && ctx.args[1].len() != 40 {
        return RespValue::error(NOSCRIPT);
    }
    let numkeys = match run::parse_numkeys(
        &ctx.args[2],
        ctx.args.len(),
        "ERR value is not an integer or out of range",
    ) {
        Ok(n) => n,
        Err(e) => return e,
    };

    let outcome = with_engine(|engine| {
        let sha = if evalsha {
            let sha = String::from_utf8_lossy(&ctx.args[1]).to_ascii_lowercase();
            if !engine.scripts.contains_key(&sha) {
                return RespValue::error(NOSCRIPT);
            }
            sha
        } else {
            match engine.create(&ctx.args[1], true) {
                Ok(sha) => sha,
                Err(e) => return e,
            }
        };
        let script = &engine.scripts[&sha];
        let mode = match run::prepare(script.flags, ro) {
            Ok(r) => r,
            Err(e) => return e,
        };
        let func = match engine.vm.function(&script.func) {
            Ok(f) => f,
            Err(e) => {
                return RespValue::error(format!("ERR {}", super::convert::error_message(&e)));
            }
        };
        let args = &ctx.args;
        let reply = run::run(
            &engine.vm,
            ctx.store,
            RunSpec {
                is_eval: true,
                name: format!("f_{sha}"),
                func,
                keys: &args[3..3 + numkeys],
                argv: &args[3 + numkeys..],
                mode,
                command: args,
                db: ctx.db_index,
                start_time: ctx.start_time,
            },
        );
        engine.touch(&sha);
        reply
    });
    outcome.unwrap_or_else(|e| e)
}

fn subcommand_arity_error(sub: &str) -> RespValue {
    RespValue::error(format!(
        "ERR wrong number of arguments for 'script|{}' command",
        sub.to_ascii_lowercase()
    ))
}

const SCRIPT_HELP: &[&str] = &[
    "SCRIPT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "DEBUG (YES|SYNC|NO) [<engine_name>]",
    "    Set the debug mode for subsequent scripts executed of the specified engine.",
    "    Default engine name: 'lua'",
    "EXISTS <sha1> [<sha1> ...]",
    "    Return information about the existence of the scripts in the script cache.",
    "FLUSH [ASYNC|SYNC]",
    "    Flush the Lua scripts cache. Very dangerous on replicas.",
    "    When called without the optional mode argument, the behavior is determined",
    "     by the lazyfree-lazy-user-flush configuration directive. Valid modes are:",
    "    * ASYNC: Asynchronously flush the scripts cache.",
    "    * SYNC: Synchronously flush the scripts cache.",
    "KILL",
    "    Kill the currently executing Lua script.",
    "LOAD <script>",
    "    Load a script into the scripts cache without executing it.",
    "SHOW <sha1>",
    "    Show a script from the scripts cache.",
    "HELP",
    "    Print this help.",
];

pub(crate) fn help_reply(lines: &[&str]) -> RespValue {
    RespValue::array(
        lines
            .iter()
            .map(|l| RespValue::SimpleString((*l).to_string().into()))
            .collect(),
    )
}

/// SCRIPT LOAD | EXISTS | FLUSH | KILL | DEBUG | SHOW | HELP.
pub(crate) fn script_command(ctx: &mut CommandContext) -> RespValue {
    let sub = String::from_utf8_lossy(&ctx.args[1]).to_ascii_uppercase();
    let argc = ctx.args.len();
    let arity: i32 = match sub.as_str() {
        "LOAD" | "SHOW" => 3,
        "EXISTS" => -3,
        "DEBUG" if argc == 4 => 4,
        "DEBUG" => 3,
        "FLUSH" => -2,
        "KILL" | "HELP" => 2,
        _ => {
            return RespValue::error(format!(
                "ERR unknown subcommand '{}'. Try SCRIPT HELP.",
                super::convert::sanitize(&String::from_utf8_lossy(&ctx.args[1]))
            ));
        }
    };
    if !run::arity_ok(arity, argc) {
        return subcommand_arity_error(&sub);
    }
    match sub.as_str() {
        "HELP" => help_reply(SCRIPT_HELP),
        "LOAD" => match with_engine(|engine| engine.create(&ctx.args[2], false)) {
            Ok(Ok(sha)) => RespValue::bulk_string(Bytes::from(sha)),
            Ok(Err(e)) | Err(e) => e,
        },
        "EXISTS" => {
            let guard = lock_engine();
            RespValue::array(
                ctx.args[2..]
                    .iter()
                    .map(|sha| {
                        let sha = String::from_utf8_lossy(sha).to_ascii_lowercase();
                        let found = guard.as_ref().is_some_and(|e| e.scripts.contains_key(&sha));
                        RespValue::integer(found as i64)
                    })
                    .collect(),
            )
        }
        "FLUSH" => {
            if argc == 3 {
                let mode = String::from_utf8_lossy(&ctx.args[2]).to_ascii_uppercase();
                if mode != "SYNC" && mode != "ASYNC" {
                    return RespValue::error("ERR SCRIPT FLUSH only support SYNC|ASYNC option");
                }
            } else if argc > 3 {
                return RespValue::error("ERR SCRIPT FLUSH only support SYNC|ASYNC option");
            }
            // Drop the interpreter with the cache: the next script starts on
            // a fresh one, like Redis's scriptingReset().
            reset_engine();
            RespValue::ok()
        }
        "KILL" => run::kill(true),
        "SHOW" => {
            let sha = &ctx.args[2];
            let guard = lock_engine();
            let body = (sha.len() == 40)
                .then(|| {
                    let sha = String::from_utf8_lossy(sha);
                    guard
                        .as_ref()
                        .and_then(|e| e.scripts.get(sha.as_ref()))
                        .map(|s| s.body.clone())
                })
                .flatten();
            match body {
                Some(body) => RespValue::bulk_string(body),
                None => RespValue::error(NOSCRIPT),
            }
        }
        "DEBUG" => {
            if argc == 4 && !ctx.args[3].eq_ignore_ascii_case(b"lua") {
                return RespValue::error(format!(
                    "ERR No scripting engine found with name '{}' to enable debug",
                    super::convert::sanitize(&String::from_utf8_lossy(&ctx.args[3]))
                ));
            }
            // The Lua debugger is not implemented; scripts run normally.
            let mode = String::from_utf8_lossy(&ctx.args[2]).to_ascii_uppercase();
            if matches!(mode.as_str(), "YES" | "SYNC" | "NO") {
                RespValue::ok()
            } else {
                RespValue::error("ERR Use SCRIPT DEBUG YES/SYNC/NO")
            }
        }
        _ => RespValue::error("ERR unknown subcommand. Try SCRIPT HELP."),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::Store;

    fn eval(store: &mut crate::storage::Store, args: &[&str]) -> RespValue {
        let mut ctx = CommandContext {
            store,
            db_index: 0,
            args: args.iter().map(|a| Bytes::from(a.to_string())).collect(),
            start_time: std::time::Instant::now(),
        };
        eval_command(&mut ctx)
    }

    fn bulk(s: &str) -> RespValue {
        RespValue::bulk_string(Bytes::from(s.to_string()))
    }

    fn err_text(r: RespValue) -> String {
        match r {
            RespValue::Error(e) => e,
            other => panic!("expected error, got {other:?}"),
        }
    }

    #[test]
    fn sha1() {
        assert_eq!(sha1_hex(b""), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
    }

    #[test]
    fn conversions_and_calls() {
        let mut s = Store::new(16);
        assert_eq!(
            eval(&mut s, &["EVAL", "return 100.5", "0"]),
            RespValue::integer(100)
        );
        assert_eq!(
            eval(
                &mut s,
                &["EVAL", "return {KEYS[1], ARGV[1]}", "1", "k", "v"]
            ),
            RespValue::array(vec![bulk("k"), bulk("v")])
        );
        assert_eq!(
            eval(
                &mut s,
                &[
                    "EVAL",
                    "redis.call('set', KEYS[1], 'x') return redis.call('get', KEYS[1])",
                    "1",
                    "a"
                ]
            ),
            bulk("x")
        );
        assert_eq!(
            eval(&mut s, &["EVAL", "return {ok='fine'}", "0"]),
            RespValue::SimpleString("fine".into())
        );
        assert_eq!(
            eval(&mut s, &["EVAL", "return {1, 2, nil, 4}", "0"]),
            RespValue::array(vec![RespValue::integer(1), RespValue::integer(2)])
        );
    }

    #[test]
    fn errors_and_protection() {
        let mut s = Store::new(16);
        let e = err_text(eval(&mut s, &["EVAL", "return a", "0"]));
        assert!(
            e.contains("Script attempted to access nonexistent global variable 'a'"),
            "{e}"
        );
        let e = err_text(eval(&mut s, &["EVAL", "a = 1", "0"]));
        assert!(e.contains("Attempt to modify a readonly table"), "{e}");
        let e = err_text(eval(&mut s, &["EVAL", "redis.call('nosuch')", "0"]));
        assert!(
            e.starts_with("ERR Unknown command called from script script: "),
            "{e}"
        );
        let e = err_text(eval(&mut s, &["EVAL_RO", "redis.call('del', 'x')", "0"]));
        assert!(
            e.starts_with("ERR Write commands are not allowed from read-only scripts"),
            "{e}"
        );
        let e = err_text(eval(&mut s, &["EVAL", "return 1", "-1"]));
        assert_eq!(e, "ERR Number of keys can't be negative");
        assert_eq!(
            eval(
                &mut s,
                &["EVAL", "return redis.pcall('incr', 'k', 'x').err", "0"]
            ),
            bulk("ERR Wrong number of args calling command from script")
        );
        let e = err_text(eval(&mut s, &["EVAL", "#!lua flags=bogus\nreturn 1", "0"]));
        assert_eq!(e, "ERR Unexpected flag in script shebang: bogus");
    }

    #[test]
    fn evalsha_and_script_load() {
        let mut s = Store::new(16);
        let mut ctx = CommandContext {
            store: &mut s,
            db_index: 0,
            args: vec![
                Bytes::from("SCRIPT"),
                Bytes::from("LOAD"),
                Bytes::from("return 'loaded'"),
            ],
            start_time: std::time::Instant::now(),
        };
        let sha = match script_command(&mut ctx) {
            RespValue::BulkString(b) => String::from_utf8(b.to_vec()).unwrap_or_default(),
            other => panic!("{other:?}"),
        };
        assert_eq!(sha, "b534286061d4b9e4026607613b95c06c06015ae8");
        assert_eq!(
            eval(&mut s, &["EVALSHA", &sha.to_uppercase(), "0"]),
            bulk("loaded")
        );
        assert!(err_text(eval(&mut s, &["EVALSHA", "abc", "0"])).starts_with("NOSCRIPT"));
    }

    #[test]
    fn bundled_libraries() {
        let mut s = Store::new(16);
        assert_eq!(
            eval(&mut s, &["EVAL", "return cjson.encode({1, 2, 'x'})", "0"]),
            bulk("[1,2,\"x\"]")
        );
        assert_eq!(
            eval(
                &mut s,
                &["EVAL", "return cjson.decode('{\"a\":[1,2]}').a[2]", "0"]
            ),
            RespValue::integer(2)
        );
        assert_eq!(
            eval(
                &mut s,
                &[
                    "EVAL",
                    "return cmsgpack.unpack(cmsgpack.pack({1, 'a', true}))[2]",
                    "0"
                ]
            ),
            bulk("a")
        );
        assert_eq!(
            eval(&mut s, &["EVAL", "return bit.bxor(1, 2)", "0"]),
            RespValue::integer(3)
        );
        assert_eq!(
            eval(
                &mut s,
                &[
                    "EVAL",
                    "return {struct.unpack('>I2', struct.pack('>I2', 513))}",
                    "0"
                ]
            ),
            RespValue::array(vec![RespValue::integer(513), RespValue::integer(3)])
        );
    }
}
