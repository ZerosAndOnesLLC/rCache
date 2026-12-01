//! Access control lists with Valkey 9.2 semantics: users, roles, selectors,
//! command categories, key, channel and database permissions, ACL LOG and
//! the ACL command.

mod check;
mod command;
mod file;
mod glob;
mod log;
mod role;
mod selector;
mod store;
mod table;
mod user;

#[cfg(test)]
mod tests;

pub use check::{
    AuthOutcome, Refusal, allowed, any_password_required, authenticate, check, check_command,
    current_unrestricted_read, current_user, default_user_nopass, default_user_open,
    http_authenticate, http_check, log_auth_failure, set_current, set_current_user,
    set_default_password, user_exists,
};
pub use command::cmd_acl;
pub use file::{AclConfig, init, validate_config_role, validate_config_user};
pub use log::{Context, denied_counts, reset_counts, set_max_len as set_log_max_len};
pub use store::{
    ClientControl, UserHandle, register_client_control, set_databases, set_pubsub_default_all,
};
pub use user::split_args as split_config_args;
