//! Running a script: the per-run context, `redis.call` dispatch with Redis's
//! script checks, the running-script registry used by SCRIPT KILL /
//! FUNCTION KILL / FUNCTION STATS, and the script PRNG.

use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use mlua::{Function, Lua, MultiValue, Table, Value};

use super::convert::{error_table, lua_to_resp, number_to_arg, resp_to_lua, sanitize};
use super::vm::{Limits, ScriptVm};
use crate::command::{CommandContext, CommandRegistry};
use crate::persistence::propagate;
use crate::protocol::RespValue;
use crate::storage::Store;

/// Message used if a script is stopped by its interrupt hook for any reason
/// other than SCRIPT KILL / FUNCTION KILL. Scripts have no time limit: like
/// Redis, once one runs past busy-reply-threshold other clients get BUSY
/// (see the connection layer) until it finishes or is killed.
const TIMEOUT_MSG: &str = "ERR Script was interrupted";

static REGISTRY: LazyLock<CommandRegistry> = LazyLock::new(CommandRegistry::new);

/// The script currently executing, if any.
struct Running {
    name: String,
    is_eval: bool,
    command: Vec<Bytes>,
    started: Instant,
    dirty: Arc<AtomicBool>,
    kill: Arc<AtomicBool>,
}

static RUNNING: Mutex<Option<Running>> = Mutex::new(None);

/// Whether the running script may hand its runtime worker over (see
/// `hand_off_worker`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Handoff {
    No,
    Allowed,
    Done,
}

thread_local! {
    static HANDOFF: Cell<Handoff> = const { Cell::new(Handoff::No) };
}

/// How long a long script's thread waits for another thread to take over
/// its runtime worker.
const HANDOFF_WAIT: Duration = Duration::from_millis(1);

/// Scripts (by body, SHA or function name) whose recent runs were all
/// quick, with how many such runs.
static QUICK_SCRIPTS: LazyLock<Mutex<std::collections::HashMap<u64, u32, ahash::RandomState>>> =
    LazyLock::new(Mutex::default);
/// A run shorter than this is quick.
const QUICK_RUN: Duration = Duration::from_millis(1);
/// Quick runs in a row before a script runs on its worker thread.
const QUICK_RUNS_TRUSTED: u32 = 3;
/// Bound on the remembered scripts (forgotten all at once beyond it).
const QUICK_SCRIPTS_MAX: usize = 10_000;

/// Run a script command (`f`; `id` is its script body, SHA or function
/// name) so that the clients served by the same runtime worker, including
/// the one that would send SCRIPT KILL, are not stuck behind it while it
/// runs: a running task keeps tokio from polling for I/O on its worker
/// until it yields.
///
/// A script that has been quick lately runs right here; if it does run
/// long, the instruction-count hook hands the worker to another thread
/// (`hand_off_worker`). Other scripts run under `block_in_place`, which
/// hands the worker over up front, at the cost of a thread hand-off per
/// call (what every script paid before).
pub(crate) fn run_script_command<R>(id: &[u8], f: impl FnOnce() -> R) -> R {
    let multi_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    if !multi_thread {
        return f();
    }
    let key = {
        static SEED: LazyLock<ahash::RandomState> = LazyLock::new(ahash::RandomState::new);
        SEED.hash_one(id)
    };
    let lock = || QUICK_SCRIPTS.lock().unwrap_or_else(|e| e.into_inner());
    let trusted = lock().get(&key).is_some_and(|&n| n >= QUICK_RUNS_TRUSTED);
    let started = Instant::now();
    let result = if trusted {
        let prev = HANDOFF.replace(Handoff::Allowed);
        let result = f();
        HANDOFF.set(prev);
        result
    } else {
        tokio::task::block_in_place(f)
    };
    let mut quick = lock();
    if started.elapsed() < QUICK_RUN {
        if quick.len() >= QUICK_SCRIPTS_MAX {
            quick.clear();
        }
        let n = quick.entry(key).or_insert(0);
        *n = n.saturating_add(1);
    } else {
        quick.remove(&key);
    }
    result
}

/// Called by the instruction-count hook of a script that keeps running:
/// once per run, give this thread's runtime worker to another thread and
/// carry on without it.
pub(crate) fn hand_off_worker() {
    if HANDOFF.get() != Handoff::Allowed {
        return;
    }
    HANDOFF.set(Handoff::Done);
    // block_in_place moves the worker to a new thread, which takes it over
    // while this one waits; when the closure returns, this thread takes the
    // worker back only if nobody did.
    tokio::task::block_in_place(|| std::thread::sleep(HANDOFF_WAIT));
}
/// Mirrors `RUNNING.is_some()`, so the per-command BUSY check costs one
/// atomic load instead of a global lock.
static ANY_RUNNING: AtomicBool = AtomicBool::new(false);

fn running() -> std::sync::MutexGuard<'static, Option<Running>> {
    RUNNING.lock().unwrap_or_else(|e| e.into_inner())
}

/// SCRIPT KILL (`is_eval`) / FUNCTION KILL.
pub(crate) fn kill(is_eval: bool) -> RespValue {
    let guard = running();
    let Some(r) = guard.as_ref() else {
        return RespValue::error("NOTBUSY No scripts in execution right now.");
    };
    if r.dirty.load(Ordering::SeqCst) {
        return RespValue::error(
            "UNKILLABLE Sorry the script already executed write commands against the dataset. \
             You can either wait the script termination or kill the server in a hard way using \
             the SHUTDOWN NOSAVE command.",
        );
    }
    if is_eval && !r.is_eval {
        return RespValue::error(
            "BUSY Valkey is busy running a script. You can only call FUNCTION KILL or SHUTDOWN NOSAVE.",
        );
    }
    if !is_eval && r.is_eval {
        return RespValue::error(
            "BUSY Valkey is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.",
        );
    }
    r.kill.store(true, Ordering::SeqCst);
    RespValue::ok()
}

/// If a script has been running for at least `threshold`, whether it is an
/// EVAL script (`true`) or a function (`false`).
/// Some script is executing (one atomic load).
pub(crate) fn script_running() -> bool {
    ANY_RUNNING.load(Ordering::Acquire)
}

pub(crate) fn busy_script(threshold: Duration) -> Option<bool> {
    if !ANY_RUNNING.load(Ordering::Acquire) {
        return None;
    }
    let guard = running();
    let r = guard.as_ref()?;
    (r.started.elapsed() >= threshold).then_some(r.is_eval)
}

/// The running function for FUNCTION STATS: `(name, command, duration_ms)`.
pub(crate) fn running_function() -> Option<(String, Vec<Bytes>, u64)> {
    let guard = running();
    let r = guard.as_ref().filter(|r| !r.is_eval)?;
    Some((
        r.name.clone(),
        r.command.clone(),
        r.started.elapsed().as_millis() as u64,
    ))
}

// ---------------------------------------------------------------------------
// PRNG: Redis's rand48, so math.random yields the same sequence for a seed
// on every platform.
// ---------------------------------------------------------------------------

static RAND48: Mutex<u64> = Mutex::new(0);
static RAND48_INIT: std::sync::Once = std::sync::Once::new();

const RAND48_MASK: u64 = (1 << 48) - 1;

pub(crate) fn rand48_seed(seed: i32) {
    RAND48_INIT.call_once(|| {});
    *RAND48.lock().unwrap_or_else(|e| e.into_inner()) =
        (((seed as u32 as u64) << 16) | 0x330E) & RAND48_MASK;
}

/// Next value in [0, 1), like Redis's `redisLrand48() % MAX / MAX`.
pub(crate) fn rand48_unit() -> f64 {
    RAND48_INIT.call_once(|| {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0)
            ^ (std::process::id() as u64) << 20;
        *RAND48.lock().unwrap_or_else(|e| e.into_inner()) = seed & RAND48_MASK;
    });
    let mut x = RAND48.lock().unwrap_or_else(|e| e.into_inner());
    *x = (x.wrapping_mul(0x5DEECE66D).wrapping_add(0xB)) & RAND48_MASK;
    let v = (*x >> 17) as i64; // lrand48: 31 high bits
    const MAX: i64 = (1 << 31) - 1;
    (v % MAX) as f64 / MAX as f64
}

// ---------------------------------------------------------------------------
// Commands as seen from scripts.
// ---------------------------------------------------------------------------

/// Arity of a command known to the registry.
pub(crate) fn command_arity(name: &str) -> Option<i32> {
    REGISTRY.arity(name)
}

pub(crate) fn arity_ok(arity: i32, argc: usize) -> bool {
    let argc = argc as i32;
    if arity >= 0 {
        argc == arity
    } else {
        argc >= -arity
    }
}

/// Commands and subcommands flagged `noscript` in the command table, plus
/// rCache-only commands that must not run from scripts.
static NOSCRIPT: LazyLock<std::collections::HashSet<String>> = LazyLock::new(|| {
    let mut set: std::collections::HashSet<String> = crate::command::command_info::table()
        .iter()
        .filter(|(_, def)| {
            def.get("command_flags")
                .and_then(|f| f.as_array())
                .is_some_and(|f| f.iter().any(|x| x.as_str() == Some("NOSCRIPT")))
        })
        .map(|(name, _)| name.clone())
        .collect();
    // MIGRATE runs from scripts only to report NOKEY (see cmd_migrate_stub).
    set.extend(["NAMESPACE"].map(String::from));
    set
});

/// Containers whose subcommands carry their own flags.
static CONTAINERS: LazyLock<std::collections::HashSet<String>> = LazyLock::new(|| {
    crate::command::command_info::table()
        .keys()
        .filter_map(|k| k.split_once('|').map(|(c, _)| c.to_string()))
        .collect()
});

/// Commands the server flags `noscript`.
fn denied_in_scripts(name: &str, args: &[Bytes]) -> bool {
    if CONTAINERS.contains(name) {
        let Some(sub) = args.get(1) else {
            return false;
        };
        let full = format!(
            "{}|{}",
            name,
            String::from_utf8_lossy(sub).to_ascii_uppercase()
        );
        return NOSCRIPT.contains(&full);
    }
    NOSCRIPT.contains(name)
}

/// Commands a read-only script may not run: writes and commands that may
/// replicate.
fn writes_or_replicates(name: &str) -> bool {
    propagate::is_write_command(name) || matches!(name, "PUBLISH" | "SPUBLISH" | "PFCOUNT")
}

/// Commands Redis refuses while over `maxmemory` (`denyoom`): writes that
/// may grow the dataset.
fn denies_oom(name: &str) -> bool {
    propagate::is_write_command(name)
        && !matches!(
            name,
            "DEL"
                | "UNLINK"
                | "EXPIRE"
                | "PEXPIRE"
                | "EXPIREAT"
                | "PEXPIREAT"
                | "PERSIST"
                | "LPOP"
                | "RPOP"
                | "LREM"
                | "LTRIM"
                | "SPOP"
                | "SREM"
                | "SMOVE"
                | "HDEL"
                | "ZREM"
                | "ZREMRANGEBYLEX"
                | "ZREMRANGEBYRANK"
                | "ZREMRANGEBYSCORE"
                | "ZPOPMIN"
                | "ZPOPMAX"
                | "ZMPOP"
                | "LMPOP"
                | "GETDEL"
                | "XDEL"
                | "XTRIM"
                | "XACK"
                | "FLUSHDB"
                | "FLUSHALL"
                | "RENAME"
                | "RENAMENX"
                | "MOVE"
                | "EVAL"
                | "EVALSHA"
                | "FCALL"
                | "FUNCTION"
        )
}

/// Whether the server is over `maxmemory`.
pub(crate) fn over_maxmemory() -> bool {
    // Same measure as the server's own maxmemory check (allocated bytes).
    let max = crate::runtime_config::try_get().map_or(0, |c| c.maxmemory());
    max > 0 && crate::memory::used() > max
}

/// How a script may run, decided by `prepare`.
pub(crate) struct RunMode {
    pub readonly: bool,
    pub allow_oom: bool,
    pub oom: bool,
}

/// State of one script run.
pub(crate) struct RunState {
    db: usize,
    resp3: bool,
    readonly: bool,
    allow_oom: bool,
    /// The server was over `maxmemory` when the script started.
    oom: bool,
    propagate_aof: bool,
    collect_effects: bool,
    effects: Vec<(usize, Vec<Bytes>)>,
    dirty: Arc<AtomicBool>,
    start_time: Instant,
}

/// Run one command for `redis.call` / `redis.pcall`, counting it in the
/// script's command and error statistics. `Err` is a script-level rejection
/// (the command did not run).
fn call_command(
    store: &mut Store,
    state: &mut RunState,
    args: Vec<Bytes>,
) -> Result<RespValue, String> {
    use super::stats::{self, Outcome};
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    // Counted under the full name, e.g. `xgroup|createconsumer`.
    let full_name = crate::command::command_info::full_name(&args);
    let known = command_arity(&name).is_some().then_some(full_name.as_str());
    // MONITOR shows commands scripts run as `[db lua]`, once they ran.
    let monitor_line = stats::monitoring()
        .then(|| crate::server::monitor::format_line(&name, state.db, "lua", &args))
        .flatten();
    // Kept for the command log only while its slow log is on (a clone of
    // reference-counted arguments).
    let slow_log_args =
        (crate::runtime_config::get().log_threshold(crate::runtime_config::LogType::Slow) >= 0)
            .then(|| args.clone());
    let started = Instant::now();
    let result = call_command_unrecorded(store, state, args);
    if let (Some(line), Ok(_)) = (monitor_line, &result) {
        stats::push_monitor_line(line);
    }
    let usec = started.elapsed().as_micros() as u64;
    if let Some(args) = slow_log_args
        && result.is_ok()
        && crate::command::commandlog::wanted(crate::runtime_config::LogType::Slow, usec)
    {
        stats::push_slow_call(args, usec);
    }
    match &result {
        Ok(RespValue::Error(e)) => stats::record(known, Outcome::Failed(e), usec),
        Ok(_) => stats::record(known, Outcome::Ok, usec),
        Err(msg) => stats::record(known, Outcome::Rejected(&stats::error_text(msg)), 0),
    }
    result
}

fn call_command_unrecorded(
    store: &mut Store,
    state: &mut RunState,
    args: Vec<Bytes>,
) -> Result<RespValue, String> {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let Some(arity) = command_arity(&name) else {
        return Err("Unknown command called from script".into());
    };
    if !arity_ok(arity, args.len()) {
        return Err("Wrong number of args calling command from script".into());
    }
    if denied_in_scripts(&name, &args) {
        return Err("This Valkey command is not allowed from script".into());
    }
    if let Err(msg) = crate::command::acl::check_command(
        &crate::command::acl::current_user(),
        &name,
        &args,
        state.db,
    ) {
        return Err(format!("ACL failure in script: {}", msg));
    }
    if state.readonly && writes_or_replicates(&name) {
        return Err("Write commands are not allowed from read-only scripts.".into());
    }
    if propagate::is_write_command(&name) && crate::runtime_config::too_few_replicas() {
        return Err(format!("-{}", crate::runtime_config::NOREPLICAS));
    }
    if state.oom && !state.allow_oom && !state.dirty.load(Ordering::SeqCst) && denies_oom(&name) {
        return Err("-OOM command not allowed when used memory > 'maxmemory'.".into());
    }

    let args = if matches!(name.as_str(), "SORT" | "SORT_RO") {
        sort_for_script(store, state.db, args)
    } else {
        args
    };

    let is_write = propagate::is_write_command(&name);
    if is_write {
        state.dirty.store(true, Ordering::SeqCst);
    }
    let record = state.collect_effects && state.propagate_aof && is_write;
    let args_copy = if record { args.clone() } else { Vec::new() };

    let exec_db = state.db;
    let mut ctx = CommandContext {
        store: &mut *store,
        db_index: exec_db,
        args,
        start_time: state.start_time,
    };
    let result = REGISTRY.execute(&mut ctx);
    state.db = ctx.db_index;

    if state.collect_effects {
        // Keys removed by lazy expiry during the script are logged in order.
        for (db, cmds) in store.take_removed() {
            for cmd in cmds {
                state.effects.push((db, cmd));
            }
        }
    }
    if record {
        for entry in propagate::aof_entries(&name, &args_copy, &result, store.db(exec_db)) {
            state.effects.push((exec_db, entry));
        }
    }
    Ok(result)
}

/// SORT of a set `BY` a pattern without `*` does not sort; Redis forces an
/// ALPHA sort inside scripts so the reply is deterministic.
fn sort_for_script(store: &Store, db: usize, args: Vec<Bytes>) -> Vec<Bytes> {
    let is_set = args.get(1).is_some_and(|key| {
        matches!(
            store.db(db).peek(key),
            Some(crate::storage::types::RedisObject::Set(_))
        )
    });
    let by = args
        .iter()
        .enumerate()
        .skip(2)
        .find(|(_, a)| a.eq_ignore_ascii_case(b"BY"))
        .map(|(i, _)| i);
    let Some(by) = by.filter(|&i| is_set && args.get(i + 1).is_some_and(|p| !p.contains(&b'*')))
    else {
        return args;
    };
    let mut out: Vec<Bytes> = args
        .iter()
        .enumerate()
        .filter(|(i, _)| *i != by && *i != by + 1)
        .map(|(_, a)| a.clone())
        .collect();
    if !out.iter().skip(2).any(|a| a.eq_ignore_ascii_case(b"ALPHA")) {
        out.push(Bytes::from_static(b"ALPHA"));
    }
    out
}

/// Arguments of a `redis.*` call converted to command arguments. Long
/// argument lists arrive packed as `(I, n, {...})`, `I` being the internal
/// table as a marker no user value can equal.
fn command_args(
    internal: &Table,
    args: MultiValue,
) -> mlua::Result<Result<Vec<Bytes>, &'static str>> {
    if let (Some(Value::Table(marker)), Some(n), Some(Value::Table(packed))) = (
        args.front(),
        args.get(1).and_then(super::convert::as_number),
        args.get(2),
    ) && marker.to_pointer() == internal.to_pointer()
    {
        let mut values = Vec::with_capacity(n as usize);
        for i in 1..=n as usize {
            // Convert as we go: holding thousands of Lua values at once would
            // exhaust the interpreter's reference stack.
            match arg_bytes(packed.raw_get::<Value>(i)?) {
                Some(b) => values.push(b),
                None => return Ok(Err(BAD_ARG)),
            }
        }
        return Ok(finish_args(values));
    }
    let mut values = Vec::with_capacity(args.len());
    for v in args {
        match arg_bytes(v) {
            Some(b) => values.push(b),
            None => return Ok(Err(BAD_ARG)),
        }
    }
    Ok(finish_args(values))
}

const BAD_ARG: &str = "Command arguments must be strings or integers";

fn finish_args(values: Vec<Bytes>) -> Result<Vec<Bytes>, &'static str> {
    if values.is_empty() {
        return Err("Please specify at least one argument for this redis lib call");
    }
    Ok(values)
}

fn arg_bytes(v: Value) -> Option<Bytes> {
    Some(match v {
        Value::Integer(i) => Bytes::from(i.to_string()),
        Value::Number(n) => Bytes::from(number_to_arg(n)),
        Value::String(s) => Bytes::copy_from_slice(&s.as_bytes()),
        _ => return None,
    })
}

fn fail(lua: &Lua, msg: &str) -> mlua::Result<MultiValue> {
    Ok(MultiValue::from_iter([
        Value::Boolean(false),
        Value::Table(error_table(lua, msg)?),
    ]))
}

fn success(values: impl IntoIterator<Item = Value>) -> mlua::Result<MultiValue> {
    let mut out = MultiValue::new();
    out.push_back(Value::Boolean(true));
    out.extend(values);
    Ok(out)
}

fn lua_tonumber(v: Option<&Value>) -> f64 {
    match v {
        Some(Value::Integer(i)) => *i as f64,
        Some(Value::Number(n)) => *n,
        Some(Value::String(s)) => std::str::from_utf8(&s.as_bytes())
            .ok()
            .and_then(|s| super::convert::parse_lua_number(s.trim()))
            .unwrap_or(0.0),
        _ => 0.0,
    }
}

/// `I.exec(op, ...)`: the run-dependent part of the redis API. Returns
/// `(true, results...)` or `(false, error_table)` for the Lua wrapper to
/// raise.
fn dispatch(
    lua: &Lua,
    internal: &Table,
    store: &RefCell<&mut Store>,
    state: &RefCell<RunState>,
    mut args: MultiValue,
) -> mlua::Result<MultiValue> {
    let op = args
        .pop_front()
        .as_ref()
        .and_then(super::convert::as_number)
        .unwrap_or(0.0) as i64;
    match op {
        1 | 2 => {
            let raise = op == 1;
            let argv = match command_args(internal, args)? {
                Ok(a) => a,
                Err(msg) => return fail(lua, msg),
            };
            let result = {
                let mut store = store.borrow_mut();
                let mut state = state.borrow_mut();
                call_command(&mut store, &mut state, argv)
            };
            let resp = match result {
                Ok(r) => r,
                Err(msg) => {
                    let t = Value::Table(error_table(lua, &msg)?);
                    return Ok(MultiValue::from_iter([Value::Boolean(!raise), t]));
                }
            };
            if let RespValue::Error(e) = &resp {
                let t = Value::Table(error_table(lua, &format!("-{e}"))?);
                return Ok(MultiValue::from_iter([Value::Boolean(!raise), t]));
            }
            let resp3 = state.borrow().resp3;
            success([resp_to_lua(lua, &resp, resp3)?])
        }
        3 => {
            if args.len() != 1 {
                return fail(lua, "server.setresp() requires one argument.");
            }
            let resp = lua_tonumber(args.front()) as i64;
            if resp != 2 && resp != 3 {
                return fail(lua, "RESP version must be 2 or 3.");
            }
            state.borrow_mut().resp3 = resp == 3;
            success([])
        }
        4 => {
            if args.len() != 1 {
                return fail(lua, "server.set_repl() requires one argument.");
            }
            let flags = lua_tonumber(args.front()) as i64;
            if flags & !3 != 0 {
                return fail(
                    lua,
                    "Invalid replication flags. Use REPL_AOF, REPL_REPLICA, REPL_ALL or REPL_NONE.",
                );
            }
            state.borrow_mut().propagate_aof = flags & 1 != 0;
            success([])
        }
        5 => {
            let argv = match command_args(internal, args)? {
                Ok(a) => a,
                Err(msg) => return fail(lua, msg),
            };
            let name = String::from_utf8_lossy(&argv[0]).to_ascii_uppercase();
            let Some(arity) = command_arity(&name) else {
                return fail(lua, "Invalid command passed to server.acl_check_cmd()");
            };
            if !arity_ok(arity, argv.len()) {
                return fail(lua, "Wrong number of args for server.acl_check_cmd()");
            }
            let user = crate::command::acl::current_user();
            let db = state.borrow().db;
            let allowed = crate::command::acl::allowed(&user, &name, &argv, db);
            success([Value::Boolean(allowed)])
        }
        _ => fail(lua, "Unknown redis lib operation"),
    }
}

fn array(lua: &Lua, items: &[Bytes]) -> mlua::Result<Table> {
    let t = lua.create_table_with_capacity(items.len(), 0)?;
    for (i, item) in items.iter().enumerate() {
        t.raw_set(i + 1, lua.create_string(item.as_ref())?)?;
    }
    Ok(t)
}

/// What to run.
pub(crate) struct RunSpec<'a> {
    pub is_eval: bool,
    /// `f_<sha>` for EVAL, the function name for FCALL.
    pub name: String,
    pub func: Function,
    pub keys: &'a [Bytes],
    pub argv: &'a [Bytes],
    pub mode: RunMode,
    /// The full calling command (FUNCTION STATS).
    pub command: &'a [Bytes],
    pub db: usize,
    pub start_time: Instant,
}

/// The reply for a script that raised an error.
fn error_reply(val: &Value, name: &str) -> RespValue {
    let Value::Table(t) = val else {
        return RespValue::Error(sanitize(&format!(
            "ERR Error running script {name}, execution failure"
        )));
    };
    let msg = match t.raw_get::<Value>("err") {
        Ok(Value::String(s)) => s.to_string_lossy(),
        Ok(Value::Integer(i)) => i.to_string(),
        Ok(Value::Number(n)) => n.to_string(),
        _ => "ERR unknown error".to_string(),
    };
    let source: Option<String> = t.raw_get("source").ok().flatten();
    let line: Option<i64> = t.raw_get("line").ok().flatten();
    let full = match (source, line) {
        (Some(src), Some(line)) => format!("{msg} script: {name}, on {src}:{line}."),
        _ => msg,
    };
    RespValue::Error(sanitize(&full))
}

/// Run a compiled script or function against the store.
pub(crate) fn run(vm: &ScriptVm, store: &mut Store, spec: RunSpec<'_>) -> RespValue {
    super::stats::reset();
    let kill = Arc::new(AtomicBool::new(false));
    let dirty = Arc::new(AtomicBool::new(false));
    // Effects are only logged when the calling command itself is propagated.
    let caller = String::from_utf8_lossy(&spec.command[0]).to_ascii_uppercase();
    let collect_effects = propagate::is_write_command(&caller);
    *running() = Some(Running {
        name: spec.name.clone(),
        is_eval: spec.is_eval,
        command: spec.command.to_vec(),
        started: Instant::now(),
        dirty: dirty.clone(),
        kill: kill.clone(),
    });
    ANY_RUNNING.store(true, Ordering::Release);
    vm.hook.begin(Limits {
        deadline: None,
        timeout_msg: TIMEOUT_MSG,
        kill: Some(kill),
    });

    let state = RefCell::new(RunState {
        db: spec.db,
        resp3: false,
        readonly: spec.mode.readonly,
        allow_oom: spec.mode.allow_oom,
        oom: spec.mode.oom,
        propagate_aof: true,
        collect_effects,
        effects: Vec::new(),
        dirty,
        start_time: spec.start_time,
    });
    let store_cell = RefCell::new(store);
    let lua = &vm.lua;

    let result = lua.scope(|scope| {
        let exec = scope.create_function(|lua, args: MultiValue| {
            dispatch(lua, &vm.internal, &store_cell, &state, args)
        })?;
        vm.internal.raw_set("exec", exec)?;
        let keys = array(lua, spec.keys)?;
        let argv = array(lua, spec.argv)?;
        let outcome: mlua::Result<(bool, Value)> = if spec.is_eval {
            vm.globals.raw_set("KEYS", keys)?;
            vm.globals.raw_set("ARGV", argv)?;
            vm.xpcall.call((spec.func.clone(), vm.handler.clone()))
        } else {
            vm.xpcall
                .call((spec.func.clone(), vm.handler.clone(), keys, argv))
        };
        let reply = match outcome {
            Ok((true, val)) => lua_to_resp(&val, state.borrow().resp3),
            // EVAL errors name the script by its bare SHA1, as Redis does.
            Ok((false, err)) => {
                let shown = if spec.is_eval {
                    spec.name.strip_prefix("f_").unwrap_or(&spec.name)
                } else {
                    &spec.name
                };
                error_reply(&err, shown)
            }
            Err(e) => RespValue::Error(sanitize(&format!(
                "ERR Error running script {}, {}",
                spec.name,
                super::convert::error_message(&e)
            ))),
        };
        vm.internal.raw_set("exec", Value::Nil)?;
        Ok(reply)
    });

    vm.hook.end();
    vm.gc_tick();
    *running() = None;
    ANY_RUNNING.store(false, Ordering::Release);
    let state = state.into_inner();
    if collect_effects {
        super::effects::store(spec.db, state.effects);
    } else {
        super::effects::clear();
    }
    result.unwrap_or_else(|e| {
        RespValue::Error(sanitize(&format!(
            "ERR Error running script {}, {}",
            spec.name,
            super::convert::error_message(&e)
        )))
    })
}

/// Checks Redis applies before running a script with the given flags
/// (`scriptPrepareForRun`).
pub(crate) fn prepare(flags: u32, ro: bool) -> Result<RunMode, RespValue> {
    use super::shebang::{FLAG_ALLOW_OOM, FLAG_EVAL_COMPAT, FLAG_NO_CLUSTER, FLAG_NO_WRITES};
    let compat = flags & FLAG_EVAL_COMPAT != 0;
    let oom = over_maxmemory();
    if !compat {
        let cluster = crate::runtime_config::try_get()
            .and_then(|c| c.value("cluster-enabled"))
            .is_some_and(|v| v.eq_ignore_ascii_case("yes"));
        if flags & FLAG_NO_CLUSTER != 0 && cluster {
            return Err(RespValue::error(
                "ERR Can not run script on cluster, 'no-cluster' flag is set.",
            ));
        }
        if flags & FLAG_NO_WRITES == 0 && ro {
            return Err(RespValue::error(
                "ERR Can not execute a script with write flag using *_ro command.",
            ));
        }
        if flags & FLAG_NO_WRITES == 0 && crate::runtime_config::too_few_replicas() {
            return Err(RespValue::error(crate::runtime_config::NOREPLICAS));
        }
        if oom && flags & (FLAG_ALLOW_OOM | FLAG_NO_WRITES) == 0 {
            return Err(RespValue::error(
                "OOM allow-oom flag is not set on the script, can not run it when used memory > 'maxmemory'",
            ));
        }
    }
    Ok(RunMode {
        readonly: ro || (!compat && flags & FLAG_NO_WRITES != 0),
        allow_oom: !compat && flags & FLAG_ALLOW_OOM != 0,
        oom,
    })
}

/// Number of keys argument of EVAL/FCALL: `Ok(n)` or the error reply.
pub(crate) fn parse_numkeys(raw: &[u8], argc: usize, bad_number: &str) -> Result<usize, RespValue> {
    let n: i64 = std::str::from_utf8(raw)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| RespValue::error(bad_number))?;
    if n > argc as i64 - 3 {
        return Err(RespValue::error(
            "ERR Number of keys can't be greater than number of args",
        ));
    }
    if n < 0 {
        return Err(RespValue::error("ERR Number of keys can't be negative"));
    }
    Ok(n as usize)
}
