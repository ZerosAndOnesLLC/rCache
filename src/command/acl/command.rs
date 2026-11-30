//! The ACL command (Redis's aclCommand).

use bytes::Bytes;

use super::check::{check, current_user};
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
    acl_command(&args)
}

pub fn acl_command(args: &[Bytes]) -> RespValue {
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
        "WHOAMI" if argc == 2 => bulk(current_user()),
        "LOAD" | "SAVE" if store::aclfile().is_none() => RespValue::error(
            "ERR This Redis instance is not configured to use an ACL file. You may want to specify users via the ACL SETUSER command and then issue a CONFIG REWRITE (assuming you have a Redis configuration file set) in order to store users in the Redis configuration.",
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
        "DRYRUN" => dryrun(args),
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
    match store::update_user(&name, |base| base.apply_all(&rules, pubsub)) {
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
    ]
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
    fields.push((
        bulk("selectors"),
        RespValue::array(
            u.selectors[1..]
                .iter()
                .map(|s| RespValue::Map(selector_fields(s)))
                .collect(),
        ),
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

fn list(names_only: bool) -> RespValue {
    RespValue::array(
        store::all_users()
            .iter()
            .map(|u| {
                if names_only {
                    bulk(u.name.clone())
                } else {
                    bulk(user_line(u))
                }
            })
            .collect(),
    )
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

fn dryrun(args: &[Bytes]) -> RespValue {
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
    match check(&user, &upper, cmd_args) {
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
        "DRYRUN <username> <command> [<arg> ...]",
        "    Returns whether the user can execute the given command without executing the command.",
        "GETUSER <username>",
        "    Get the user's details.",
        "GENPASS [<bits>]",
        "    Generate a secure 256-bit user password. The optional `bits` argument can",
        "    be used to specify a different size.",
        "LIST",
        "    Show users details in config file format.",
        "LOAD",
        "    Reload users from the ACL file.",
        "LOG [<count> | RESET]",
        "    Show the ACL log entries.",
        "SAVE",
        "    Save the current config to the ACL file.",
        "SETUSER <username> <attribute> [<attribute> ...]",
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
