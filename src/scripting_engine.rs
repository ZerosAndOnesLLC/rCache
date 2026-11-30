//! Lua scripting: EVAL / EVALSHA / SCRIPT and Redis Functions (FUNCTION /
//! FCALL), following Redis 7.2 semantics.
//!
//! * Scripts run on a persistent Lua 5.1 interpreter (the version Redis
//!   embeds), one for EVAL and one for functions, with Redis's globals
//!   protection: the global table and every library table are read-only and
//!   reading an undefined global raises an error.
//! * `redis.call` / `redis.pcall` dispatch through the normal command
//!   handlers; Redis's checks for scripts (unknown command, arity, commands
//!   denied in scripts, writes from read-only scripts) are applied first.
//! * The `cjson`, `cmsgpack`, `bit` and `struct` libraries are implemented in
//!   Rust.
//! * Writes performed by a script are recorded as effects so the AOF logs
//!   what the script did instead of the script itself (Redis 7 effects
//!   replication), which keeps non-deterministic scripts safe to replay.

mod bit;
mod cjson;
mod cmsgpack;
mod compat;
mod convert;
mod effects;
pub(crate) mod eval;
pub(crate) mod functions;
mod rdb_string;
pub(crate) mod run;
mod shebang;
pub(crate) mod stats;
mod structlib;
mod tailcall;
mod vm;

pub use compat::{FunctionLibrary, ScriptCache};
pub(crate) use effects::take_effects;
pub(crate) use eval::{eval_command, script_command};
pub(crate) use functions::{fcall_command, function_command};
