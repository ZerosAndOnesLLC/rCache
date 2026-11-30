use super::registry::CommandContext;
use crate::protocol::RespValue;
use bytes::Bytes;

const ACL_CATEGORIES: &[&str] = &[
    "@read",
    "@write",
    "@admin",
    "@dangerous",
    "@slow",
    "@fast",
    "@string",
    "@list",
    "@set",
    "@hash",
    "@sortedset",
    "@pubsub",
    "@connection",
    "@server",
    "@generic",
    "@keyspace",
    "@scripting",
];

/// Commands belonging to each category (representative subset).
fn category_commands(cat: &str) -> Vec<&'static str> {
    match cat {
        "@read" => vec![
            "get",
            "mget",
            "hget",
            "lrange",
            "sismember",
            "zrange",
            "xrange",
            "xread",
        ],
        "@write" => vec![
            "set", "del", "hset", "lpush", "sadd", "zadd", "xadd", "migrate",
        ],
        "@admin" => vec!["acl", "config", "debug", "replicaof", "slaveof"],
        "@dangerous" => vec!["flushdb", "flushall", "keys", "sort", "migrate"],
        "@slow" => vec!["sort", "keys", "smembers", "hgetall", "lrange"],
        "@fast" => vec!["get", "set", "sismember", "hget", "lpush", "rpush"],
        "@string" => vec![
            "set", "get", "mset", "mget", "incr", "decr", "append", "strlen",
        ],
        "@list" => vec!["lpush", "rpush", "lpop", "rpop", "llen", "lrange", "lindex"],
        "@set" => vec![
            "sadd",
            "srem",
            "sismember",
            "smembers",
            "scard",
            "sdiff",
            "sinter",
            "sunion",
        ],
        "@hash" => vec!["hset", "hget", "hdel", "hlen", "hkeys", "hvals", "hgetall"],
        "@sortedset" => vec!["zadd", "zrem", "zscore", "zrange", "zrank", "zcard"],
        "@pubsub" => vec!["subscribe", "unsubscribe", "publish"],
        "@connection" => vec!["ping", "echo", "select", "auth", "quit"],
        "@server" => vec!["info", "dbsize", "time", "command", "config"],
        "@generic" => vec![
            "del", "exists", "expire", "ttl", "type", "rename", "keys", "scan",
        ],
        "@keyspace" => vec!["del", "exists", "expire", "ttl", "type", "rename", "unlink"],
        "@scripting" => vec![
            "eval",
            "evalsha",
            "eval_ro",
            "evalsha_ro",
            "fcall",
            "fcall_ro",
            "function",
            "script",
        ],
        _ => vec![],
    }
}

pub fn cmd_acl(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() < 2 {
        return RespValue::error("ERR wrong number of arguments for 'acl' command");
    }

    let subcmd = String::from_utf8_lossy(&ctx.args[1]).to_uppercase();

    match subcmd.as_str() {
        "WHOAMI" => cmd_acl_whoami(),
        "LIST" => cmd_acl_list(),
        "USERS" => cmd_acl_users(),
        "CAT" => cmd_acl_cat(ctx),
        "SETUSER" => cmd_acl_setuser(ctx),
        "GETUSER" => cmd_acl_getuser(ctx),
        "DELUSER" => cmd_acl_deluser(ctx),
        "GENPASS" => cmd_acl_genpass(ctx),
        "LOG" => cmd_acl_log(ctx),
        _ => RespValue::error(format!(
            "ERR unknown subcommand or wrong number of arguments for 'acl|{}' command",
            subcmd.to_lowercase()
        )),
    }
}

fn cmd_acl_whoami() -> RespValue {
    // The actual user is tracked in the connection; we return "default" from here
    // as the command handler doesn't have access to connection state.
    RespValue::bulk_string(Bytes::from("default"))
}

fn cmd_acl_list() -> RespValue {
    if let Ok(users) = ACL_USERS.lock() {
        let mut result = Vec::new();
        for (name, user) in users.iter() {
            let mut desc = format!("user {}", name);
            if user.enabled {
                desc.push_str(" on");
            } else {
                desc.push_str(" off");
            }
            if user.all_keys {
                desc.push_str(" ~*");
            } else {
                for pat in &user.key_patterns {
                    desc.push_str(&format!(" ~{}", pat));
                }
            }
            desc.push_str(" &*"); // channel patterns
            if user.all_commands {
                desc.push_str(" +@all");
            } else {
                for cmd in &user.allowed_commands {
                    desc.push_str(&format!(" +{}", cmd.to_lowercase()));
                }
                for cmd in &user.denied_commands {
                    desc.push_str(&format!(" -{}", cmd.to_lowercase()));
                }
            }
            result.push(RespValue::bulk_string(Bytes::from(desc)));
        }
        RespValue::array(result)
    } else {
        RespValue::array(vec![RespValue::bulk_string(Bytes::from(
            "user default on ~* &* +@all",
        ))])
    }
}

fn cmd_acl_users() -> RespValue {
    if let Ok(users) = ACL_USERS.lock() {
        let names: Vec<RespValue> = users
            .keys()
            .map(|n| RespValue::bulk_string(Bytes::from(n.clone())))
            .collect();
        RespValue::array(names)
    } else {
        RespValue::array(vec![RespValue::bulk_string(Bytes::from("default"))])
    }
}

fn cmd_acl_cat(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() >= 3 {
        let category = String::from_utf8_lossy(&ctx.args[2]).to_lowercase();
        let cat_with_at = if category.starts_with('@') {
            category.clone()
        } else {
            format!("@{}", category)
        };

        if !ACL_CATEGORIES.iter().any(|c| *c == cat_with_at) {
            return RespValue::error(format!("ERR Unknown ACL cat category '{}'", category));
        }

        let commands = category_commands(&cat_with_at);
        RespValue::array(
            commands
                .into_iter()
                .map(|c| RespValue::bulk_string(Bytes::from(c)))
                .collect(),
        )
    } else {
        RespValue::array(
            ACL_CATEGORIES
                .iter()
                .map(|c| RespValue::bulk_string(Bytes::from(*c)))
                .collect(),
        )
    }
}

fn cmd_acl_setuser(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() < 3 {
        return RespValue::error("ERR wrong number of arguments for 'acl|setuser' command");
    }

    let username = String::from_utf8_lossy(&ctx.args[2]).to_string();

    if let Ok(mut users) = ACL_USERS.lock() {
        let user = users.entry(username).or_insert_with(|| AclUserEntry {
            enabled: false,
            passwords: Vec::new(),
            allowed_commands: std::collections::HashSet::new(),
            denied_commands: std::collections::HashSet::new(),
            key_patterns: Vec::new(),
            channel_patterns: Vec::new(),
            all_commands: false,
            all_keys: false,
            no_pass: false,
        });

        // Parse rules
        for arg in ctx.args.iter().skip(3) {
            let rule = String::from_utf8_lossy(arg).to_string();
            match rule.as_str() {
                "on" => user.enabled = true,
                "off" => user.enabled = false,
                "allcommands" => {
                    user.all_commands = true;
                    user.denied_commands.clear();
                }
                "nocommands" => {
                    user.all_commands = false;
                    user.allowed_commands.clear();
                }
                "allkeys" => {
                    user.all_keys = true;
                    user.key_patterns = vec!["*".to_string()];
                }
                "resetkeys" => {
                    user.all_keys = false;
                    user.key_patterns.clear();
                }
                "nopass" => {
                    user.no_pass = true;
                    user.passwords.clear();
                }
                "resetpass" => {
                    user.no_pass = false;
                    user.passwords.clear();
                }
                "allchannels" => {
                    user.channel_patterns = vec!["*".to_string()];
                }
                "resetchannels" => {
                    user.channel_patterns.clear();
                }
                _ if rule.starts_with('>') => {
                    // Add password (>password)
                    let pass = &rule[1..];
                    if pass.is_empty() {
                        return RespValue::error("ERR password cannot be empty");
                    }
                    use sha2::{Digest, Sha256};
                    let hash = crate::hex::encode(&Sha256::digest(pass.as_bytes()));
                    if !user.passwords.contains(&hash) {
                        user.passwords.push(hash);
                    }
                    user.no_pass = false;
                }
                _ if rule.starts_with('<') => {
                    // Remove password (<password)
                    let pass = &rule[1..];
                    if pass.is_empty() {
                        return RespValue::error("ERR password cannot be empty");
                    }
                    use sha2::{Digest, Sha256};
                    let hash = crate::hex::encode(&Sha256::digest(pass.as_bytes()));
                    user.passwords.retain(|p| p != &hash);
                }
                _ if rule.starts_with("+@") => {
                    // Allow category (+@category)
                    let cat = &rule[1..]; // includes the @
                    let cmds = category_commands(cat);
                    for cmd in cmds {
                        user.allowed_commands.insert(cmd.to_uppercase());
                    }
                }
                _ if rule.starts_with("-@") => {
                    // Deny category (-@category)
                    let cat = &rule[1..];
                    let cmds = category_commands(cat);
                    for cmd in cmds {
                        user.denied_commands.insert(cmd.to_uppercase());
                        user.allowed_commands.remove(&cmd.to_uppercase());
                    }
                }
                _ if rule.starts_with('+') => {
                    // Allow command (+cmd)
                    let cmd = rule[1..].to_uppercase();
                    user.allowed_commands.insert(cmd.clone());
                    user.denied_commands.remove(&cmd);
                }
                _ if rule.starts_with('-') => {
                    // Deny command (-cmd)
                    let cmd = rule[1..].to_uppercase();
                    user.denied_commands.insert(cmd.clone());
                    user.allowed_commands.remove(&cmd);
                }
                _ if rule.starts_with('~') => {
                    // Key pattern (~pattern)
                    let pattern = rule[1..].to_string();
                    if pattern == "*" {
                        user.all_keys = true;
                    }
                    user.key_patterns.push(pattern);
                }
                _ if rule.starts_with('&') => {
                    // Channel pattern (&pattern)
                    let pattern = rule[1..].to_string();
                    user.channel_patterns.push(pattern);
                }
                _ => {
                    return RespValue::error(format!("ERR Unknown ACL rule '{}'", rule));
                }
            }
        }

        RespValue::ok()
    } else {
        RespValue::error("ERR internal error")
    }
}

fn cmd_acl_getuser(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() < 3 {
        return RespValue::error("ERR wrong number of arguments for 'acl|getuser' command");
    }

    let username = String::from_utf8_lossy(&ctx.args[2]).to_string();

    if let Ok(users) = ACL_USERS.lock() {
        if let Some(user) = users.get(&username) {
            let mut flags = Vec::new();
            if user.enabled {
                flags.push(RespValue::bulk_string(Bytes::from("on")));
            } else {
                flags.push(RespValue::bulk_string(Bytes::from("off")));
            }
            if user.all_keys {
                flags.push(RespValue::bulk_string(Bytes::from("allkeys")));
            }
            if user.all_commands {
                flags.push(RespValue::bulk_string(Bytes::from("allcommands")));
            }
            if user.no_pass {
                flags.push(RespValue::bulk_string(Bytes::from("nopass")));
            }

            let passwords: Vec<RespValue> = user
                .passwords
                .iter()
                .map(|p| RespValue::bulk_string(Bytes::from(p.clone())))
                .collect();

            let mut commands_str = String::new();
            if user.all_commands {
                commands_str.push_str("+@all");
            } else {
                let cmds: Vec<String> = user
                    .allowed_commands
                    .iter()
                    .map(|c| format!("+{}", c.to_lowercase()))
                    .collect();
                commands_str.push_str(&cmds.join(" "));
            }
            for cmd in &user.denied_commands {
                commands_str.push_str(&format!(" -{}", cmd.to_lowercase()));
            }

            let keys_str = if user.all_keys {
                "~*".to_string()
            } else {
                user.key_patterns
                    .iter()
                    .map(|p| format!("~{}", p))
                    .collect::<Vec<_>>()
                    .join(" ")
            };

            let channels_str = user
                .channel_patterns
                .iter()
                .map(|p| format!("&{}", p))
                .collect::<Vec<_>>()
                .join(" ");

            RespValue::array(vec![
                RespValue::bulk_string(Bytes::from("flags")),
                RespValue::array(flags),
                RespValue::bulk_string(Bytes::from("passwords")),
                RespValue::array(passwords),
                RespValue::bulk_string(Bytes::from("commands")),
                RespValue::bulk_string(Bytes::from(commands_str)),
                RespValue::bulk_string(Bytes::from("keys")),
                RespValue::bulk_string(Bytes::from(keys_str)),
                RespValue::bulk_string(Bytes::from("channels")),
                RespValue::bulk_string(Bytes::from(channels_str)),
            ])
        } else {
            RespValue::Null
        }
    } else {
        RespValue::Null
    }
}

fn cmd_acl_deluser(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() < 3 {
        return RespValue::error("ERR wrong number of arguments for 'acl|deluser' command");
    }

    let mut deleted = 0i64;
    if let Ok(mut users) = ACL_USERS.lock() {
        for arg in ctx.args.iter().skip(2) {
            let username = String::from_utf8_lossy(arg).to_string();
            if username == "default" {
                return RespValue::error("ERR The 'default' user cannot be removed");
            }
            if users.remove(&username).is_some() {
                deleted += 1;
            }
        }
    }
    RespValue::integer(deleted)
}

fn cmd_acl_genpass(ctx: &mut CommandContext) -> RespValue {
    let bits = if ctx.args.len() >= 3 {
        String::from_utf8_lossy(&ctx.args[2])
            .parse::<usize>()
            .unwrap_or(256)
    } else {
        256
    };

    let bytes_needed = bits.div_ceil(8);
    use rand::RngExt;
    let mut rng = rand::rng();
    let random_bytes: Vec<u8> = (0..bytes_needed).map(|_| rng.random()).collect();
    let hex = crate::hex::encode(&random_bytes);
    // Truncate to the requested number of hex chars (bits / 4)
    let hex_chars = bits / 4;
    let result = if hex.len() > hex_chars {
        &hex[..hex_chars]
    } else {
        &hex
    };
    RespValue::bulk_string(Bytes::from(result.to_string()))
}

fn cmd_acl_log(ctx: &mut CommandContext) -> RespValue {
    if ctx.args.len() >= 3 {
        let subcmd = String::from_utf8_lossy(&ctx.args[2]).to_uppercase();
        if subcmd == "RESET" {
            return RespValue::ok();
        }
    }
    RespValue::array(vec![])
}

// Global ACL user registry (accessible from command handlers).
// This mirrors the one in SharedState for use by commands that don't have
// access to the async SharedState.
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

#[derive(Debug, Clone)]
struct AclUserEntry {
    enabled: bool,
    passwords: Vec<String>,
    allowed_commands: HashSet<String>,
    denied_commands: HashSet<String>,
    key_patterns: Vec<String>,
    channel_patterns: Vec<String>,
    all_commands: bool,
    all_keys: bool,
    no_pass: bool,
}

impl AclUserEntry {
    /// Whether this user may run `cmd` (case-insensitive).
    fn is_command_allowed(&self, cmd: &str) -> bool {
        if !self.enabled {
            return false;
        }
        let cmd_upper = cmd.to_uppercase();
        if self.denied_commands.contains(&cmd_upper) {
            return false;
        }
        if self.all_commands {
            return true;
        }
        self.allowed_commands.contains(&cmd_upper)
    }

    /// Whether this user may access `key` under its key patterns.
    fn is_key_allowed(&self, key: &str) -> bool {
        if self.all_keys {
            return true;
        }
        self.key_patterns
            .iter()
            .any(|pat| crate::storage::db::glob_match(pat, key))
    }
}

/// Result of authenticating a username/password against the ACL registry.
pub enum AuthOutcome {
    Ok,
    WrongPass,
    Disabled,
    NoUser,
}

/// Apply the server-level `requirepass` to the default user at startup so the
/// enforcement path (which reads this same registry) requires it. This makes the
/// ACL registry the single source of truth for authentication and authorization.
/// CONFIG SET requirepass: replace the default user's passwords (empty
/// value = no password), matching Redis.
pub fn set_default_password(requirepass: Option<&str>) {
    if let Ok(mut users) = ACL_USERS.lock()
        && let Some(def) = users.get_mut("default")
    {
        def.passwords.clear();
        match requirepass {
            Some(pass) => {
                use sha2::{Digest, Sha256};
                def.passwords
                    .push(crate::hex::encode(&Sha256::digest(pass.as_bytes())));
                def.no_pass = false;
            }
            None => def.no_pass = true,
        }
    }
}

pub fn init_default_password(requirepass: Option<&str>) {
    if let (Some(pass), Ok(mut users)) = (requirepass, ACL_USERS.lock())
        && let Some(def) = users.get_mut("default")
    {
        use sha2::{Digest, Sha256};
        let hash = crate::hex::encode(&Sha256::digest(pass.as_bytes()));
        if !def.passwords.contains(&hash) {
            def.passwords.push(hash);
        }
        def.no_pass = false;
    }
}

/// Authenticate a username/password pair against the ACL registry.
pub fn check_password(username: &str, password: &str) -> AuthOutcome {
    match ACL_USERS.lock() {
        Ok(users) => match users.get(username) {
            Some(u) => {
                if !u.enabled {
                    return AuthOutcome::Disabled;
                }
                if u.no_pass {
                    return AuthOutcome::Ok;
                }
                use sha2::{Digest, Sha256};
                let hash = crate::hex::encode(&Sha256::digest(password.as_bytes()));
                if u.passwords
                    .iter()
                    .any(|p| constant_time_eq(p.as_bytes(), hash.as_bytes()))
                {
                    AuthOutcome::Ok
                } else {
                    AuthOutcome::WrongPass
                }
            }
            None => AuthOutcome::NoUser,
        },
        Err(_) => AuthOutcome::WrongPass,
    }
}

/// Constant-time byte-slice equality. The length comparison is unavoidable, but
/// content comparison does not short-circuit on the first differing byte, so it
/// leaks no per-byte timing signal.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Constant-time verification of a plaintext secret (e.g. `requirepass`) by
/// comparing fixed-length SHA-256 digests, so neither the secret's length nor a
/// matching prefix leaks through response timing.
pub fn verify_secret(provided: &str, expected: &str) -> bool {
    use sha2::{Digest, Sha256};
    let a = Sha256::digest(provided.as_bytes());
    let b = Sha256::digest(expected.as_bytes());
    constant_time_eq(&a, &b)
}

/// Whether `username` may run `cmd`. Unknown users are not blocked here (the
/// connection layer gates unauthenticated access separately); the `default`
/// user always exists.
pub fn is_command_allowed(username: &str, cmd: &str) -> bool {
    match ACL_USERS.lock() {
        Ok(users) => match users.get(username) {
            Some(u) => u.is_command_allowed(cmd),
            None => true,
        },
        Err(_) => false,
    }
}

/// Whether `username` may access `key`.
pub fn is_key_allowed(username: &str, key: &str) -> bool {
    match ACL_USERS.lock() {
        Ok(users) => match users.get(username) {
            Some(u) => u.is_key_allowed(key),
            None => true,
        },
        Err(_) => false,
    }
}

/// Return the argument values that are keys for `cmd`, for per-key ACL checks.
/// `args[0]` is the command name. This corrects the previous "always check
/// `args[1]`" behavior, which under-checked multi-key commands (MGET, MSET,
/// DEL, RENAME, ...) and mis-treated non-key arguments (PUBLISH channel,
/// SELECT index, ...) as keys.
pub fn command_keys<'a>(cmd: &str, args: &'a [Bytes]) -> Vec<&'a Bytes> {
    match cmd {
        // Commands with no key arguments.
        "PING" | "ECHO" | "SELECT" | "AUTH" | "HELLO" | "QUIT" | "INFO" | "CONFIG" | "CLIENT"
        | "COMMAND" | "DBSIZE" | "FLUSHDB" | "FLUSHALL" | "SWAPDB" | "TIME" | "DEBUG"
        | "SLOWLOG" | "ACL" | "SUBSCRIBE" | "UNSUBSCRIBE" | "PSUBSCRIBE" | "PUNSUBSCRIBE"
        | "PUBLISH" | "SPUBLISH" | "PUBSUB" | "SCRIPT" | "FUNCTION" | "FCALL" | "FCALL_RO"
        | "EVAL" | "EVALSHA" | "EVAL_RO" | "EVALSHA_RO" | "WAIT" | "RESET" | "LOLWUT"
        | "MEMORY" | "LATENCY" | "CLUSTER" | "REPLICAOF" | "SLAVEOF" | "MULTI" | "EXEC"
        | "DISCARD" | "UNWATCH" | "SCAN" | "RANDOMKEY" | "KEYS" | "LASTSAVE" | "SAVE"
        | "BGSAVE" | "BGREWRITEAOF" | "SHUTDOWN" | "REPLCONF" => Vec::new(),

        // Every argument after the command name is a key.
        "MGET" | "DEL" | "UNLINK" | "EXISTS" | "WATCH" | "TOUCH" | "SUNION" | "SINTER"
        | "SDIFF" | "PFCOUNT" | "PFMERGE" => args.iter().skip(1).collect(),

        // Alternating key/value pairs: k v k v ...
        "MSET" | "MSETNX" => args.iter().skip(1).step_by(2).collect(),

        // Source and destination keys.
        "RENAME" | "RENAMENX" | "SMOVE" | "COPY" | "LMOVE" | "BLMOVE" | "RPOPLPUSH"
        | "BRPOPLPUSH" | "GEOSEARCHSTORE" | "ZRANGESTORE" => args.iter().skip(1).take(2).collect(),

        // key|"" at args[3], or every argument after KEYS.
        "MIGRATE" => crate::server::migrate::command_keys(args),

        // Default: the first argument is the key, if present.
        _ => args.get(1).into_iter().collect(),
    }
}

/// Return the argument values that are pub/sub channels (or patterns) for `cmd`,
/// for per-channel ACL checks. Returns an empty vec for non-pub/sub commands.
pub fn command_channels<'a>(cmd: &str, args: &'a [Bytes]) -> Vec<&'a Bytes> {
    match cmd {
        // Only the first argument is a channel; the rest is the payload.
        "PUBLISH" | "SPUBLISH" => args.get(1).into_iter().collect(),
        // Every argument after the command is a channel or pattern.
        "SUBSCRIBE" | "UNSUBSCRIBE" | "SSUBSCRIBE" | "SUNSUBSCRIBE" | "PSUBSCRIBE"
        | "PUNSUBSCRIBE" => args.iter().skip(1).collect(),
        _ => Vec::new(),
    }
}

/// Whether `username`'s channel patterns cover every channel.
pub fn user_has_all_channels(username: &str) -> bool {
    match ACL_USERS.lock() {
        Ok(users) => users
            .get(username)
            .map(|u| u.channel_patterns.iter().any(|p| p == "*"))
            .unwrap_or(true),
        Err(_) => false,
    }
}

/// Whether `username` may use the pub/sub `channel`.
pub fn is_channel_allowed(username: &str, channel: &str) -> bool {
    match ACL_USERS.lock() {
        Ok(users) => match users.get(username) {
            Some(u) => u
                .channel_patterns
                .iter()
                .any(|pat| pat == "*" || crate::storage::db::glob_match(pat, channel)),
            None => true,
        },
        Err(_) => false,
    }
}

/// Whether `username`'s key patterns cover every key (no per-key check needed).
pub fn user_has_all_keys(username: &str) -> bool {
    match ACL_USERS.lock() {
        Ok(users) => users.get(username).map(|u| u.all_keys).unwrap_or(true),
        Err(_) => false,
    }
}

/// Whether any enabled user requires a password (used to decide if the HTTP
/// API is open when no `requirepass` is configured).
pub fn any_password_required() -> bool {
    match ACL_USERS.lock() {
        Ok(users) => users
            .values()
            .any(|u| u.enabled && !u.no_pass && !u.passwords.is_empty()),
        Err(_) => true,
    }
}

/// Resolve an HTTP bearer token to the enabled ACL user whose password it
/// matches, if any.
pub fn http_authenticate(token: &str) -> Option<String> {
    use sha2::{Digest, Sha256};
    let hash = crate::hex::encode(&Sha256::digest(token.as_bytes()));
    let users = ACL_USERS.lock().ok()?;
    users
        .iter()
        .find(|(_, u)| {
            u.enabled
                && !u.no_pass
                && u.passwords
                    .iter()
                    .any(|p| constant_time_eq(p.as_bytes(), hash.as_bytes()))
        })
        .map(|(name, _)| name.clone())
}

/// The user running the current command. Commands execute one at a time
/// under the store lock, and the connection sets this before running one, so
/// code without connection context (scripts) can apply that user's ACL.
static CURRENT_USER: std::sync::LazyLock<Mutex<String>> =
    std::sync::LazyLock::new(|| Mutex::new("default".to_string()));

pub fn set_current_user(username: &str) {
    if let Ok(mut u) = CURRENT_USER.lock()
        && *u != username
    {
        username.clone_into(&mut u);
    }
}

pub fn current_user() -> String {
    CURRENT_USER
        .lock()
        .map(|u| u.clone())
        .unwrap_or_else(|_| "default".to_string())
}

/// ACL check for a command run on behalf of `user` (used inside scripts).
/// `Err` is Redis's message (without the `ERR` prefix).
pub fn check_command(user: &str, cmd: &str, args: &[Bytes]) -> Result<(), String> {
    if !is_command_allowed(user, &cmd.to_ascii_lowercase()) {
        return Err(format!(
            "User {} has no permissions to run the '{}' command",
            user,
            cmd.to_ascii_lowercase()
        ));
    }
    if !user_has_all_keys(user) {
        for key in command_keys(cmd, args) {
            let k = String::from_utf8_lossy(key);
            if !is_key_allowed(user, &k) {
                return Err(format!(
                    "User {} has no permissions to access the '{}' key",
                    user, k
                ));
            }
        }
    }
    if !user_has_all_channels(user) {
        for ch in command_channels(cmd, args) {
            let c = String::from_utf8_lossy(ch);
            if !is_channel_allowed(user, &c) {
                return Err(format!(
                    "User {} has no permissions to access the '{}' channel",
                    user, c
                ));
            }
        }
    }
    Ok(())
}

/// Whether an ACL user with this name exists (CLIENT KILL USER).
pub fn user_exists(username: &str) -> bool {
    ACL_USERS
        .lock()
        .map(|u| u.contains_key(username))
        .unwrap_or(false)
}

static ACL_USERS: std::sync::LazyLock<Mutex<HashMap<String, AclUserEntry>>> =
    std::sync::LazyLock::new(|| {
        let mut users = HashMap::new();
        users.insert(
            "default".to_string(),
            AclUserEntry {
                enabled: true,
                passwords: Vec::new(),
                allowed_commands: HashSet::new(),
                denied_commands: HashSet::new(),
                key_patterns: vec!["*".to_string()],
                channel_patterns: vec!["*".to_string()],
                all_commands: true,
                all_keys: true,
                no_pass: true,
            },
        );
        Mutex::new(users)
    });

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_command_keys() {
        let mk = |parts: &[&str]| {
            parts
                .iter()
                .map(|s| Bytes::from(s.to_string()))
                .collect::<Vec<_>>()
        };

        // Every arg is a key.
        let args = mk(&["MGET", "a", "b", "c"]);
        assert_eq!(command_keys("MGET", &args).len(), 3);

        // Alternating key/value.
        let args = mk(&["MSET", "k1", "v1", "k2", "v2"]);
        let keys = command_keys("MSET", &args);
        assert_eq!(keys.len(), 2);
        assert_eq!(keys[0].as_ref(), b"k1");
        assert_eq!(keys[1].as_ref(), b"k2");

        // Source + destination.
        let args = mk(&["RENAME", "src", "dst"]);
        assert_eq!(command_keys("RENAME", &args).len(), 2);

        // No-key command: the channel is not treated as a key.
        let args = mk(&["PUBLISH", "chan", "msg"]);
        assert!(command_keys("PUBLISH", &args).is_empty());

        // Default: first argument is the key.
        let args = mk(&["GET", "mykey"]);
        let keys = command_keys("GET", &args);
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].as_ref(), b"mykey");
    }

    #[test]
    fn test_command_channels() {
        let mk = |parts: &[&str]| {
            parts
                .iter()
                .map(|s| Bytes::from(s.to_string()))
                .collect::<Vec<_>>()
        };

        // PUBLISH: only the channel, not the message payload.
        let args = mk(&["PUBLISH", "news", "hello world"]);
        let chans = command_channels("PUBLISH", &args);
        assert_eq!(chans.len(), 1);
        assert_eq!(chans[0].as_ref(), b"news");

        // SUBSCRIBE: every argument is a channel.
        let args = mk(&["SUBSCRIBE", "a", "b"]);
        assert_eq!(command_channels("SUBSCRIBE", &args).len(), 2);

        // Non-pub/sub command: no channels.
        let args = mk(&["GET", "key"]);
        assert!(command_channels("GET", &args).is_empty());
    }

    #[test]
    fn test_constant_time_eq() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn test_verify_secret() {
        assert!(verify_secret("hunter2", "hunter2"));
        assert!(!verify_secret("hunter2", "hunter3"));
        assert!(!verify_secret("", "x"));
    }
}
