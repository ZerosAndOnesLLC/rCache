//! The ACL command (Valkey's aclCommand).

use bytes::Bytes;
use sha2::{Digest, Sha256};

use super::check::{check, current_user};
use super::role::{Role, role_name_error};
use super::store;
use super::table::{CATEGORIES, TABLE, category_flag};
use super::user::{User, has_space};
use super::{file, log};
use crate::command::registry::CommandContext;
use crate::protocol::RespValue;

fn bulk(s: impl Into<Bytes>) -> RespValue {
    RespValue::bulk_string(s.into())
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

/// Arity of `ACL <sub>` from the command table, if known.
fn sub_arity(sub: &str) -> Option<i64> {
    crate::command::command_info::table()
        .get(&format!("ACL|{}", sub))
        .and_then(|d| d.get("arity"))
        .and_then(|a| a.as_i64())
}

pub fn cmd_acl(ctx: &mut CommandContext) -> RespValue {
    let args = ctx.args.clone();
    acl_command(&args, ctx.db_index)
}

/// ACL, run by a client whose current database is `db` (for DRYRUN).
pub fn acl_command(args: &[Bytes], db: usize) -> RespValue {
    let sub_raw = text(&args[1]);
    let sub = sub_raw.to_ascii_uppercase();
    let argc = args.len();
    match sub_arity(&sub) {
        None => {
            return RespValue::error(format!(
                "ERR unknown subcommand '{}'. Try ACL HELP.",
                sub_raw.chars().take(128).collect::<String>()
            ));
        }
        Some(a) if (a > 0 && argc as i64 != a) || (a < 0 && (argc as i64) < -a) => {
            return RespValue::wrong_arity(&format!("acl|{}", sub.to_ascii_lowercase()));
        }
        Some(_) => {}
    }
    match sub.as_str() {
        "SETUSER" => setuser(args),
        "DELUSER" => deluser(args),
        "GETUSER" => getuser(&text(&args[2])),
        "LIST" | "USERS" if argc == 2 => list(sub == "USERS"),
        "DIGEST" if argc == 2 => bulk(digest()),
        "SETROLE" => setrole(args),
        "DELROLE" => delrole(args),
        "GETROLE" => getrole(&text(&args[2])),
        "ROLES" if argc == 2 => RespValue::array(
            store::all_roles()
                .iter()
                .map(|r| bulk(r.name.clone()))
                .collect(),
        ),
        "WHOAMI" if argc == 2 => bulk(current_user()),
        "LOAD" | "SAVE" if store::aclfile().is_none() => RespValue::error(
            "ERR This instance is not configured to use an ACL file. You may want to specify users via the ACL SETUSER command and then issue a CONFIG REWRITE (assuming you have a configuration file set) in order to store users in the configuration.",
        ),
        "LOAD" if argc == 2 => match file::load_file() {
            Ok(()) => RespValue::ok(),
            Err(e) => RespValue::error(format!("ERR {}", e)),
        },
        "SAVE" if argc == 2 => match file::save_file() {
            Ok(()) => RespValue::ok(),
            Err(e) => {
                tracing::warn!("ACL SAVE failed: {}", e);
                RespValue::error(
                    "ERR There was an error trying to save the ACLs. Please check the server logs for more information",
                )
            }
        },
        "CAT" if argc == 2 => RespValue::array(CATEGORIES.iter().map(|c| bulk(*c)).collect()),
        "CAT" if argc == 3 => cat(&text(&args[2])),
        "GENPASS" if argc <= 3 => genpass(args.get(2)),
        "LOG" if argc <= 3 => acl_log(args.get(2)),
        "DRYRUN" => dryrun(args, db),
        "HELP" => help(),
        _ => RespValue::error(format!(
            "ERR unknown subcommand or wrong number of arguments for '{}'. Try ACL HELP.",
            sub_raw.chars().take(128).collect::<String>()
        )),
    }
}

fn setuser(args: &[Bytes]) -> RespValue {
    let name = text(&args[2]);
    if has_space(&args[2]) {
        return RespValue::error("ERR Usernames can't contain spaces or null characters");
    }
    let rules: Vec<Vec<u8>> = args[3..].iter().map(|a| a.to_vec()).collect();
    let pubsub = store::pubsub_default_all();
    match store::update_user(&name, |base, roles| {
        base.apply_all_with_roles(&rules, pubsub, roles)
    }) {
        Ok((old, new)) => {
            if let Some(old) = old {
                store::kill_pubsub_if_needed(&old, &new);
            }
            RespValue::ok()
        }
        Err(e) => RespValue::error(format!("ERR {}", e)),
    }
}

fn deluser(args: &[Bytes]) -> RespValue {
    if args[2..].iter().any(|a| a.as_ref() == b"default") {
        return RespValue::error("ERR The 'default' user cannot be removed");
    }
    let mut deleted = 0;
    for a in &args[2..] {
        let name = text(a);
        if store::remove_user(&name) {
            store::kill_user_clients(&name);
            deleted += 1;
        }
    }
    RespValue::integer(deleted)
}

fn selector_fields(s: &super::selector::Selector) -> Vec<(RespValue, RespValue)> {
    vec![
        (bulk("commands"), bulk(s.describe_commands())),
        (bulk("keys"), bulk(s.describe_keys())),
        (bulk("channels"), bulk(s.describe_channels())),
        (bulk("databases"), bulk(s.describe_databases())),
    ]
}

/// The non-root selectors, as ACL GETUSER / GETROLE show them.
fn extra_selectors(selectors: &[super::selector::Selector]) -> RespValue {
    RespValue::array(
        selectors[1..]
            .iter()
            .map(|s| RespValue::Map(selector_fields(s)))
            .collect(),
    )
}

/// ACL SETROLE rolename rule [rule ...]
fn setrole(args: &[Bytes]) -> RespValue {
    if let Some(e) = role_name_error(&args[2]) {
        return RespValue::error(format!("ERR {}", e));
    }
    let name = text(&args[2]);
    let rules: Vec<Vec<u8>> = args[3..].iter().map(|a| a.to_vec()).collect();
    let pubsub = store::pubsub_default_all();
    match store::update_role(&name, |base| base.apply_all(&rules, pubsub)) {
        Ok(changed) => {
            // Members may have lost channels the role granted.
            for (old, new) in changed {
                store::kill_pubsub_if_needed(&old, &new);
            }
            RespValue::ok()
        }
        Err(e) => RespValue::error(format!("ERR {}", e)),
    }
}

/// ACL DELROLE rolename [rolename ...]
fn delrole(args: &[Bytes]) -> RespValue {
    let names: Vec<String> = args[2..].iter().map(|a| text(a)).collect();
    match store::remove_roles(&names) {
        Ok(n) => RespValue::integer(n as i64),
        Err(held) => RespValue::error(format!(
            "ERR Role '{}' is assigned to one or more users. Remove it from them first.",
            held
        )),
    }
}

/// ACL GETROLE rolename
fn getrole(name: &str) -> RespValue {
    let Some(r) = store::get_role(name) else {
        return RespValue::Null;
    };
    let mut fields = selector_fields(&r.selectors[0]);
    fields.push((bulk("selectors"), extra_selectors(&r.selectors)));
    fields.push((
        bulk("users"),
        RespValue::array(store::role_members(name).into_iter().map(bulk).collect()),
    ));
    RespValue::Map(fields)
}

fn getuser(name: &str) -> RespValue {
    let Some(u) = store::get_user(name) else {
        return RespValue::Null;
    };
    let mut fields = vec![
        (
            bulk("flags"),
            RespValue::RespSet(u.flag_names().into_iter().map(bulk).collect()),
        ),
        (
            bulk("passwords"),
            RespValue::array(u.passwords.iter().map(|p| bulk(p.clone())).collect()),
        ),
    ];
    fields.extend(selector_fields(u.root()));
    fields.push((bulk("selectors"), extra_selectors(&u.selectors)));
    fields.push((
        bulk("roles"),
        RespValue::array(u.roles.iter().map(|r| bulk(r.name.clone())).collect()),
    ));
    RespValue::Map(fields)
}

/// `user <name> <rules>` as ACL LIST and the ACL file show a user.
pub fn user_line(u: &User) -> Vec<u8> {
    let mut line = b"user ".to_vec();
    line.extend_from_slice(u.name.as_bytes());
    line.push(b' ');
    line.extend_from_slice(&u.describe());
    line
}

/// `role <name> <rules>` as ACL LIST and the ACL file show a role.
pub fn role_line(r: &Role) -> Vec<u8> {
    let mut line = b"role ".to_vec();
    line.extend_from_slice(r.name.as_bytes());
    line.push(b' ');
    line.extend_from_slice(&r.describe());
    line
}

/// ACL LIST (roles first, then users) or ACL USERS.
fn list(names_only: bool) -> RespValue {
    let users = store::all_users();
    if names_only {
        return RespValue::array(users.iter().map(|u| bulk(u.name.clone())).collect());
    }
    let mut out: Vec<RespValue> = store::all_roles()
        .iter()
        .map(|r| bulk(role_line(r)))
        .collect();
    out.extend(users.iter().map(|u| bulk(user_line(u))));
    RespValue::array(out)
}

/// ACL DIGEST: the XOR of the SHA-256 of every line ACL LIST reports, as
/// hex (Valkey's ACLDigest), so the same rules give the same digest
/// whatever order they were defined in.
fn digest() -> String {
    let mut acc = [0u8; 32];
    let mut add = |line: &[u8]| {
        for (a, b) in acc.iter_mut().zip(Sha256::digest(line)) {
            *a ^= b;
        }
    };
    for r in store::all_roles() {
        add(&role_line(&r));
    }
    for u in store::all_users() {
        add(&user_line(&u));
    }
    crate::hex::encode(&acc)
}

fn cat(name: &str) -> RespValue {
    let flag = category_flag(name);
    if flag == 0 {
        return RespValue::error(format!(
            "ERR Unknown category '{}'",
            name.chars().take(128).collect::<String>()
        ));
    }
    RespValue::array(
        TABLE
            .all()
            .filter(|m| m.categories & flag != 0)
            .map(|m| bulk(m.fullname.clone()))
            .collect(),
    )
}

fn parse_long(arg: &Bytes) -> Option<i64> {
    std::str::from_utf8(arg).ok()?.parse().ok()
}

fn genpass(arg: Option<&Bytes>) -> RespValue {
    const MAX_BITS: i64 = 4096;
    let bits = match arg {
        None => 256,
        Some(a) => match parse_long(a) {
            Some(b) => b,
            None => return RespValue::error("ERR value is not an integer or out of range"),
        },
    };
    if bits <= 0 || bits > MAX_BITS {
        return RespValue::error(format!(
            "ERR ACL GENPASS argument must be the number of bits for the output password, a positive number up to {}",
            MAX_BITS
        ));
    }
    let chars = ((bits + 3) / 4) as usize;
    use rand::RngExt;
    let mut rng = rand::rng();
    let bytes: Vec<u8> = (0..chars.div_ceil(2)).map(|_| rng.random()).collect();
    let mut hex = crate::hex::encode(&bytes);
    hex.truncate(chars);
    bulk(hex)
}

fn acl_log(arg: Option<&Bytes>) -> RespValue {
    let count = match arg {
        None => 10,
        Some(a) if a.eq_ignore_ascii_case(b"reset") => {
            log::reset();
            return RespValue::ok();
        }
        Some(a) => match parse_long(a) {
            Some(n) => n.max(0) as usize,
            None => return RespValue::error("ERR value is not an integer or out of range"),
        },
    };
    log::reply(count)
}

fn dryrun(args: &[Bytes], db: usize) -> RespValue {
    let name = text(&args[2]);
    let Some(user) = store::get_user(&name) else {
        return RespValue::error(format!("ERR User '{}' not found", name));
    };
    let cmd_args = &args[3..];
    let upper = text(&cmd_args[0]).to_ascii_uppercase();
    let Some(meta) = TABLE.resolve_strict(&upper, cmd_args) else {
        return RespValue::error(format!("ERR Command '{}' not found", text(&cmd_args[0])));
    };
    if let Some(arity) = meta.arity {
        let argc = cmd_args.len() as i64;
        if (arity > 0 && argc != arity) || argc < -arity {
            return RespValue::wrong_arity(&meta.fullname);
        }
    }
    match check(&user, &upper, cmd_args, db) {
        Ok(()) => RespValue::ok(),
        Err(r) => bulk(r.message(&user.name, true)),
    }
}

fn help() -> RespValue {
    let lines = [
        "ACL <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
        "CAT [<category>]",
        "    List all commands that belong to <category>, or all command categories",
        "    when no category is specified.",
        "DELUSER <username> [<username> ...]",
        "    Delete a list of users.",
        "DIGEST",
        "    Return a fingerprint of the rules currently in effect.",
        "DRYRUN <username> <command> [<arg> ...]",
        "    Returns whether the user can execute the given command without executing the command.",
        "GETUSER <username>",
        "    Get the user's details.",
        "GENPASS [<bits>]",
        "    Generate a secure 256-bit user password. The optional `bits` argument can",
        "    be used to specify a different size.",
        "SETROLE <rolename> <rule> [<rule> ...]",
        "    Create or modify a role with the specified rules.",
        "DELROLE <rolename> [<rolename> ...]",
        "    Delete one or more roles (each must not be assigned to any user).",
        "GETROLE <rolename>",
        "    Get the role's details.",
        "ROLES",
        "    List all the registered role names.",
        "LIST",
        "    Show users details in config file format.",
        "LOAD",
        "    Reload users from the ACL file.",
        "LOG [<count> | RESET]",
        "    Show the ACL log entries.",
        "SAVE",
        "    Save the current config to the ACL file.",
        "SETUSER <username> <rule> [<rule> ...]",
        "    Create or modify a user with the specified attributes.",
        "USERS",
        "    List all the registered usernames.",
        "WHOAMI",
        "    Return the current connection username.",
        "HELP",
        "    Print this help.",
    ];
    RespValue::array(
        lines
            .iter()
            .map(|l| RespValue::simple_string(l.to_string()))
            .collect(),
    )
}
