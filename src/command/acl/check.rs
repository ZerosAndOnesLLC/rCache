//! Permission checks for the paths that run commands (connections, MULTI,
//! scripts, SORT patterns, the HTTP API) and the context they run in.

use std::sync::{Arc, Mutex};

use bytes::Bytes;

use super::log::{self, Context};
use super::selector::{Denied, Reason};
use super::store;
use super::table::TABLE;
use super::user::User;
use crate::server::clients::ClientHandle;

/// A refused command: why, and the command's full name (`client|kill`).
#[derive(Debug)]
pub struct Refusal {
    pub denied: Denied,
    pub fullname: String,
}

impl Refusal {
    /// The command itself is refused (`upper` is its name).
    pub fn command(upper: &str) -> Self {
        Refusal {
            denied: Denied::command(),
            fullname: upper.to_ascii_lowercase(),
        }
    }

    /// Redis's getAclErrorMessage. The non-verbose form is what clients get;
    /// the verbose one names the key or channel (ACL DRYRUN).
    pub fn message(&self, username: &str, verbose: bool) -> String {
        match self.denied.reason {
            Reason::Key if verbose => format!(
                "User {} has no permissions to access the '{}' key",
                username,
                String::from_utf8_lossy(&self.denied.object)
            ),
            Reason::Key => "No permissions to access a key".to_string(),
            Reason::Channel if verbose => format!(
                "User {} has no permissions to access the '{}' channel",
                username,
                String::from_utf8_lossy(&self.denied.object)
            ),
            Reason::Channel => "No permissions to access a channel".to_string(),
            Reason::Database if verbose => format!(
                "User {} has no permissions to access database {}",
                username,
                String::from_utf8_lossy(&self.denied.object)
            ),
            Reason::Database => "No permissions to access database".to_string(),
            Reason::Command | Reason::Auth => format!(
                "User {} has no permissions to run the '{}' command",
                username, self.fullname
            ),
        }
    }

    /// Add this refusal to the ACL log.
    pub fn log(&self, username: &str, context: Context, cinfo: String) {
        let object = match self.denied.reason {
            Reason::Command | Reason::Auth => Bytes::from(self.fullname.clone()),
            // The offending database id, or the command when the current
            // database was refused.
            Reason::Database if self.denied.pos == 0 => Bytes::from(self.fullname.clone()),
            _ => self.denied.object.clone(),
        };
        log::add(self.denied.reason, context, object, username, cinfo);
    }

    /// Reason text of the EXEC-time refusal.
    pub fn exec_reason(&self) -> &'static str {
        match self.denied.reason {
            Reason::Command | Reason::Auth => "no permission to execute the command or subcommand",
            Reason::Key => "no permission to touch the specified keys",
            Reason::Channel => "no permission to access one of the channels used as arguments",
            Reason::Database => "no permission",
        }
    }
}

/// Check `args` (`upper` is the command name in upper case) for `user`,
/// run in database `db`.
pub fn check(user: &User, upper: &str, args: &[Bytes], db: usize) -> Result<(), Refusal> {
    if user.unrestricted() {
        return Ok(());
    }
    match TABLE.resolve(upper, args) {
        Some(meta) => user.check(meta, args, db).map_err(|denied| Refusal {
            denied,
            fullname: meta.fullname.clone(),
        }),
        None => Err(Refusal::command(upper)),
    }
}

/// The command and the user running it, for code without connection
/// context (scripts, SORT). Commands run one at a time under the store
/// lock, and the caller sets this before running one.
struct Current {
    user: String,
    client: Option<Arc<ClientHandle>>,
}

static CURRENT: Mutex<Current> = Mutex::new(Current {
    user: String::new(),
    client: None,
});

/// Record the user (and client, for ACL LOG's client-info) of the command
/// about to run.
pub fn set_current(user: &str, client: Option<&Arc<ClientHandle>>) {
    if let Ok(mut c) = CURRENT.lock() {
        if c.user != user {
            user.clone_into(&mut c.user);
        }
        let same = match (&c.client, client) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if !same {
            c.client = client.cloned();
        }
    }
}

pub fn set_current_user(user: &str) {
    set_current(user, None);
}

pub fn current_user() -> String {
    match CURRENT.lock() {
        Ok(c) if !c.user.is_empty() => c.user.clone(),
        _ => "default".to_string(),
    }
}

/// CLIENT INFO line of the client running the current command.
pub fn current_client_info() -> String {
    CURRENT
        .lock()
        .ok()
        .and_then(|c| c.client.as_ref().map(|h| h.info_line()))
        .unwrap_or_default()
}

/// ACL check for a command a script runs on behalf of `user` in database
/// `db`; refusals are logged with the `lua` context. `Err` is the message
/// (no `ERR`).
pub fn check_command(user: &str, cmd: &str, args: &[Bytes], db: usize) -> Result<(), String> {
    let upper = cmd.to_ascii_uppercase();
    let refusal = match store::get_user(user) {
        Some(u) => match check(&u, &upper, args, db) {
            Ok(()) => return Ok(()),
            Err(r) => r,
        },
        None => Refusal::command(&upper),
    };
    refusal.log(user, Context::Lua, current_client_info());
    Err(refusal.message(user, false))
}

/// Whether `user` may run `args` in database `db` (server.acl_check_cmd;
/// nothing is logged).
pub fn allowed(user: &str, cmd: &str, args: &[Bytes], db: usize) -> bool {
    store::get_user(user).is_some_and(|u| check(&u, &cmd.to_ascii_uppercase(), args, db).is_ok())
}

/// ACL check for the HTTP API (`args[0]` is the command; it runs in
/// database 0). `Err` is the NOPERM message.
pub fn http_check(user: &str, args: &[Bytes]) -> Result<(), String> {
    let upper = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let refusal = match store::get_user(user) {
        Some(u) => match check(&u, &upper, args, 0) {
            Ok(()) => return Ok(()),
            Err(r) => r,
        },
        None => Refusal::command(&upper),
    };
    refusal.log(user, Context::Toplevel, String::new());
    Err(format!("NOPERM {}", refusal.message(user, false)))
}

/// Whether the current user may run `args` in database `db` with read
/// access to every key (SORT's BY and GET patterns read arbitrary keys).
pub fn current_unrestricted_read(args: &[Bytes], db: usize) -> bool {
    let Some(user) = store::get_user(&current_user()) else {
        return false;
    };
    let upper = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    match TABLE.resolve(&upper, args) {
        Some(meta) => user.unrestricted_read(meta, args, db),
        None => user.unrestricted(),
    }
}

/// Whether an ACL user with this name exists (CLIENT KILL USER).
pub fn user_exists(name: &str) -> bool {
    store::get_user(name).is_some()
}

pub enum AuthOutcome {
    Ok,
    /// Wrong password, disabled or unknown user (indistinguishable to the
    /// client).
    Denied,
}

/// Check a username/password pair (Redis's ACLCheckUserCredentials).
pub fn authenticate(username: &str, password: &[u8]) -> AuthOutcome {
    match store::get_user(username) {
        Some(u) if u.enabled && u.password_matches(password) => AuthOutcome::Ok,
        _ => AuthOutcome::Denied,
    }
}

/// Log a failed AUTH / HELLO AUTH. `object` is the command as typed.
pub fn log_auth_failure(username: &str, object: &[u8], context: Context, cinfo: String) {
    log::add(
        Reason::Auth,
        context,
        Bytes::copy_from_slice(object),
        username,
        cinfo,
    );
}

/// Whether the default user lets clients in without AUTH.
pub fn default_user_open() -> bool {
    store::get_user("default").is_some_and(|u| u.enabled && u.nopass)
}

/// Whether the default user requires a password (AUTH <password> is then
/// meaningful).
pub fn default_user_nopass() -> bool {
    store::get_user("default").is_some_and(|u| u.nopass)
}

/// Whether any enabled user requires a password (decides whether the HTTP
/// API and protected mode consider authentication configured).
pub fn any_password_required() -> bool {
    store::all_users()
        .iter()
        .any(|u| u.enabled && !u.nopass && !u.passwords.is_empty())
}

/// Resolve an HTTP bearer token to the enabled user whose password it is.
pub fn http_authenticate(token: &str) -> Option<String> {
    store::all_users()
        .into_iter()
        .filter(|u| u.enabled && !u.nopass && !u.passwords.is_empty())
        .find(|u| u.password_matches(token.as_bytes()))
        .map(|u| u.name.clone())
}

/// CONFIG SET requirepass / startup requirepass: replace the default
/// user's passwords (no value means nopass), as Redis does.
pub fn set_default_password(requirepass: Option<&str>) {
    let pubsub = store::pubsub_default_all();
    let _ = store::update_user("default", |base, _| {
        let mut u = base.clone();
        let _ = u.apply(b"resetpass", pubsub);
        match requirepass {
            Some(p) => {
                let mut op = b">".to_vec();
                op.extend_from_slice(p.as_bytes());
                let _ = u.apply(&op, pubsub);
            }
            None => {
                let _ = u.apply(b"nopass", pubsub);
            }
        }
        Ok(u)
    });
}
