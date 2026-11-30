//! ACL enforcement over the wire: categories, subcommand rules, key
//! permissions, ACL LOG / DRYRUN, and disconnecting clients of deleted users.

mod common;

use common::Server;

fn conn(s: &Server) -> redis::Connection {
    s.client().get_connection().unwrap()
}

fn acl_cmd(args: &[&str]) -> redis::Cmd {
    let mut cmd = redis::cmd("ACL");
    for a in args {
        cmd.arg(*a);
    }
    cmd
}

/// Run a command, returning the error text on failure.
fn run(c: &mut redis::Connection, parts: &[&str]) -> Result<redis::Value, String> {
    let mut cmd = redis::cmd(parts[0]);
    for p in &parts[1..] {
        cmd.arg(*p);
    }
    cmd.query::<redis::Value>(c).map_err(|e| e.to_string())
}

fn ok(c: &mut redis::Connection, parts: &[&str]) {
    if let Err(e) = run(c, parts) {
        panic!("{:?} failed: {}", parts, e);
    }
}

fn noperm(c: &mut redis::Connection, parts: &[&str]) -> String {
    match run(c, parts) {
        Ok(v) => panic!("{:?} was allowed: {:?}", parts, v),
        Err(e) => {
            assert!(e.to_lowercase().contains("noperm"), "{:?}: {}", parts, e);
            e
        }
    }
}

/// A connection authenticated as a new user with the given rules.
fn as_user(s: &Server, name: &str, rules: &[&str]) -> redis::Connection {
    let mut admin = conn(s);
    let mut setuser = vec!["ACL", "SETUSER", name, "reset", "on", "nopass"];
    setuser.extend_from_slice(rules);
    ok(&mut admin, &setuser);
    let mut c = conn(s);
    ok(&mut c, &["AUTH", name, "x"]);
    c
}

#[test]
fn plus_all_grants_every_command() {
    let s = Server::spawn();
    let mut c = as_user(&s, "u", &["+@all", "~*"]);
    ok(&mut c, &["SET", "k", "v"]);
    ok(&mut c, &["CONFIG", "GET", "maxmemory"]);
    ok(&mut c, &["JSON.SET", "j", "$", "1"]);
    ok(&mut c, &["COMMAND", "COUNT"]);
}

#[test]
fn allcommands_minus_dangerous_denies_admin_commands() {
    let s = Server::spawn();
    let mut c = as_user(&s, "u", &["allcommands", "allkeys", "-@dangerous"]);
    ok(&mut c, &["SET", "k", "v"]);
    ok(&mut c, &["GET", "k"]);
    for denied in [
        &["CONFIG", "GET", "maxmemory"][..],
        &["CONFIG", "SET", "maxmemory", "0"],
        &["DEBUG", "SLEEP", "0"],
        &["SHUTDOWN", "NOSAVE"],
        &["FLUSHALL"],
        &["KEYS", "*"],
        &["ACL", "SETUSER", "evil", "on", "nopass", "+@all"],
    ] {
        noperm(&mut c, denied);
    }
    // The server is still up and the data still there.
    let mut admin = conn(&s);
    let v: String = redis::cmd("GET").arg("k").query(&mut admin).unwrap();
    assert_eq!(v, "v");
}

#[test]
fn subcommand_can_be_excluded() {
    let s = Server::spawn();
    let mut c = as_user(&s, "clitest", &["+@all", "-command|docs", "~*"]);
    ok(&mut c, &["GET", "k"]);
    ok(&mut c, &["SELECT", "0"]);
    ok(&mut c, &["COMMAND", "INFO", "get"]);
    let e = noperm(&mut c, &["COMMAND", "DOCS", "get"]);
    assert!(e.contains("command|docs"), "{}", e);
}

#[test]
fn key_permissions_split_read_and_write() {
    let s = Server::spawn();
    let mut admin = conn(&s);
    ok(&mut admin, &["SET", "readstr", "bar"]);
    let mut r = as_user(&s, "reader", &["+@all", "%R~read*"]);
    ok(&mut r, &["GET", "readstr"]);
    noperm(&mut r, &["SET", "readstr", "x"]);
    noperm(&mut r, &["GET", "other"]);
    let mut w = as_user(&s, "writer", &["+@all", "%W~write*"]);
    ok(&mut w, &["LPUSH", "writelist", "1"]);
    noperm(&mut w, &["GET", "writestr"]);
    noperm(&mut w, &["LPUSH", "other", "1"]);
    let mut rw = as_user(&s, "both", &["+@all", "%R~read*", "%W~write*"]);
    ok(&mut rw, &["COPY", "readstr", "writestr"]);
    noperm(&mut rw, &["COPY", "writestr", "readstr"]);
}

#[test]
fn transactions_and_scripts_are_checked() {
    let s = Server::spawn();
    let mut c = as_user(
        &s,
        "u",
        &["+@all", "-flushall", "~allowed:*", "-@dangerous"],
    );
    // Queued commands are checked when queued, and EXEC aborts.
    ok(&mut c, &["MULTI"]);
    noperm(&mut c, &["SET", "denied", "1"]);
    let e = run(&mut c, &["EXEC"]).unwrap_err();
    assert!(e.to_lowercase().contains("execabort"), "{}", e);
    // Scripts can't reach keys the user can't.
    let e = run(
        &mut c,
        &[
            "EVAL",
            "return redis.call('set', KEYS[1], 1)",
            "1",
            "denied",
        ],
    )
    .unwrap_err();
    // Declared keys are checked before the script runs.
    assert!(e.to_lowercase().contains("noperm"), "{}", e);
    let e = run(
        &mut c,
        &["EVAL", "return redis.call('set', 'denied', 1)", "0"],
    )
    .unwrap_err();
    assert!(e.contains("ACL failure in script"), "{}", e);
    ok(
        &mut c,
        &[
            "EVAL",
            "return redis.call('set', KEYS[1], 1)",
            "1",
            "allowed:1",
        ],
    );
}

#[test]
fn rules_change_for_connected_clients_and_exec_rechecks() {
    let s = Server::spawn();
    let mut admin = conn(&s);
    let mut c = as_user(&s, "u", &["+@all", "~*"]);
    ok(&mut c, &["MULTI"]);
    ok(&mut c, &["INCR", "counter"]);
    ok(&mut admin, &["ACL", "SETUSER", "u", "-incr"]);
    let text = match run(&mut c, &["EXEC"]) {
        Ok(v) => format!("{:?}", v),
        Err(e) => e,
    };
    assert!(text.contains("ACLs rules changed"), "{}", text);
    noperm(&mut c, &["INCR", "counter"]);
}

#[test]
fn deleting_a_user_disconnects_its_clients() {
    let s = Server::spawn();
    let mut admin = conn(&s);
    let mut c = as_user(&s, "gone", &["+@all", "~*"]);
    ok(&mut c, &["PING"]);
    let n: i64 = redis::cmd("ACL")
        .arg("DELUSER")
        .arg("gone")
        .query(&mut admin)
        .unwrap();
    assert_eq!(n, 1);
    assert!(run(&mut c, &["PING"]).is_err());
    ok(&mut admin, &["PING"]);
}

#[test]
fn dryrun_log_and_getuser() {
    let s = Server::spawn();
    let mut admin = conn(&s);
    ok(
        &mut admin,
        &[
            "ACL", "SETUSER", "t", "on", "nopass", "+@all", "-@hash", "~k*",
        ],
    );
    let v: String = redis::cmd("ACL")
        .arg("DRYRUN")
        .arg("t")
        .arg("HSET")
        .arg("k")
        .arg("f")
        .arg("v")
        .query(&mut admin)
        .unwrap();
    assert_eq!(v, "User t has no permissions to run the 'hset' command");
    let v: String = acl_cmd(&["DRYRUN", "t", "GET", "other"])
        .query(&mut admin)
        .unwrap();
    assert_eq!(v, "User t has no permissions to access the 'other' key");
    let v: String = acl_cmd(&["DRYRUN", "t", "GET", "key"])
        .query(&mut admin)
        .unwrap();
    assert_eq!(v, "OK");

    let mut c = conn(&s);
    ok(&mut c, &["AUTH", "t", "x"]);
    noperm(&mut c, &["HGET", "k", "f"]);
    let log: Vec<std::collections::HashMap<String, redis::Value>> =
        acl_cmd(&["LOG", "1"]).query(&mut admin).unwrap();
    let entry = &log[0];
    assert_eq!(
        entry.get("object"),
        Some(&redis::Value::BulkString(b"hget".to_vec()))
    );
    assert_eq!(
        entry.get("reason"),
        Some(&redis::Value::BulkString(b"command".to_vec()))
    );

    let user: std::collections::HashMap<String, redis::Value> =
        acl_cmd(&["GETUSER", "t"]).query(&mut admin).unwrap();
    assert_eq!(
        user.get("commands"),
        Some(&redis::Value::BulkString(b"+@all -@hash".to_vec()))
    );
}

#[test]
fn default_user_off_requires_auth() {
    let s = Server::spawn();
    let mut admin = conn(&s);
    ok(
        &mut admin,
        &["ACL", "SETUSER", "admin", "on", ">pw", "+@all", "~*", "&*"],
    );
    ok(&mut admin, &["ACL", "SETUSER", "default", "off"]);
    let mut c = conn(&s);
    let e = run(&mut c, &["GET", "k"]).unwrap_err();
    assert!(e.contains("NOAUTH"), "{}", e);
    let e = run(&mut c, &["AUTH", "default", "anything"]).unwrap_err();
    assert!(e.contains("WRONGPASS"), "{}", e);
    ok(&mut c, &["AUTH", "admin", "pw"]);
    ok(&mut c, &["GET", "k"]);
}

#[test]
fn acl_file_load_and_save() {
    let dir = std::env::temp_dir().join(format!("rcache-acl-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("users.acl"),
        "user alice on >alice ~* &* +@all\nuser bob on >bob -@all +get ~b*\n",
    )
    .unwrap();
    let s = Server::spawn_in(Some(&dir), &["--aclfile", "users.acl"]);
    let mut c = conn(&s);
    ok(&mut c, &["AUTH", "bob", "bob"]);
    ok(&mut c, &["GET", "bx"]);
    noperm(&mut c, &["GET", "other"]);
    noperm(&mut c, &["SET", "bx", "1"]);
    let mut a = conn(&s);
    ok(&mut a, &["AUTH", "alice", "alice"]);
    ok(
        &mut a,
        &["ACL", "SETUSER", "carol", "on", ">c", "+@read", "~*"],
    );
    ok(&mut a, &["ACL", "SAVE"]);
    let saved = std::fs::read_to_string(dir.join("users.acl")).unwrap();
    assert!(saved.contains("user carol on"), "{}", saved);
    assert!(saved.contains("user default on nopass"), "{}", saved);
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn duplicate_config_users_are_rejected() {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_rcache"))
        .args(["--port", "0", "--user", "foo", "--user", "foo"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("Duplicate user"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}
