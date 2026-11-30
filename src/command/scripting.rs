//! Scripting commands. The implementation lives in `crate::scripting_engine`.

use super::registry::CommandContext;
use crate::protocol::RespValue;
use crate::scripting_engine;

/// EVAL / EVAL_RO script numkeys [key ...] [arg ...]
pub fn cmd_eval(ctx: &mut CommandContext) -> RespValue {
    scripting_engine::eval_command(ctx)
}

/// EVALSHA / EVALSHA_RO sha1 numkeys [key ...] [arg ...]
pub fn cmd_evalsha(ctx: &mut CommandContext) -> RespValue {
    scripting_engine::eval_command(ctx)
}

/// SCRIPT subcommand [args...]
pub fn cmd_script(ctx: &mut CommandContext) -> RespValue {
    scripting_engine::script_command(ctx)
}

/// FUNCTION subcommand [args...]
pub fn cmd_function(ctx: &mut CommandContext) -> RespValue {
    scripting_engine::function_command(ctx)
}

/// FCALL function numkeys [key ...] [arg ...]
pub fn cmd_fcall(ctx: &mut CommandContext) -> RespValue {
    scripting_engine::fcall_command(ctx)
}

/// FCALL_RO function numkeys [key ...] [arg ...]
pub fn cmd_fcall_ro(ctx: &mut CommandContext) -> RespValue {
    scripting_engine::fcall_command(ctx)
}
