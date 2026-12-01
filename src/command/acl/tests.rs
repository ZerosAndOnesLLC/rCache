//! Unit tests for rule parsing, the canonical rule strings and permission
//! checks. They work on `User` values directly (not the global registry),
//! so they don't interfere with each other.

use bytes::Bytes;

use super::check::{Refusal, check};
use super::role::{Role, RoleMap, role_name_error};
use super::selector::{Reason, RuleError};
use super::table::{CATEGORIES, TABLE};
use super::user::{User, merge_selector_args, split_args};

fn user(rules: &str) -> User {
    let u = User::new("tester", false);
    let args: Vec<Vec<u8>> = rules.split(' ').map(|r| r.as_bytes().to_vec()).collect();
    u.apply_all(&args, false).expect("valid rules")
}

fn cmd(parts: &[&str]) -> Vec<Bytes> {
    parts.iter().map(|p| Bytes::from(p.to_string())).collect()
}

fn run(u: &User, parts: &[&str]) -> Result<(), Refusal> {
    let args = cmd(parts);
    let upper = parts[0].to_ascii_uppercase();
    check(u, &upper, &args, 0)
}

fn allowed(u: &User, parts: &[&str]) -> bool {
    run(u, parts).is_ok()
}

fn reason(u: &User, parts: &[&str]) -> Option<Reason> {
    run(u, parts).err().map(|r| r.denied.reason)
}

fn commands(u: &User) -> String {
    u.root().describe_commands()
}

#[test]
fn all_commands_grants_everything() {
    let u = user("+@all ~* &*");
    assert!(u.unrestricted());
    for c in [
        &["get", "k"][..],
        &["config", "set", "maxmemory", "0"],
        &["debug", "sleep", "0"],
        &["json.set", "k", "$", "1"],
        &["bf.add", "k", "x"],
        &["command", "docs"],
    ] {
        assert!(allowed(&u, c), "{:?}", c);
    }
}

#[test]
fn allcommands_minus_dangerous() {
    let u = user("allcommands allkeys -@dangerous");
    for denied in [
        &["config", "get", "maxmemory"][..],
        &["config", "set", "maxmemory", "0"],
        &["debug", "object", "k"],
        &["shutdown"],
        &["flushall"],
        &["flushdb"],
        &["keys", "*"],
        &["acl", "setuser", "x"],
    ] {
        assert_eq!(reason(&u, denied), Some(Reason::Command), "{:?}", denied);
    }
    for ok in [
        &["get", "k"][..],
        &["set", "k", "v"],
        &["ping"],
        &["hset", "h", "f", "v"],
    ] {
        assert!(allowed(&u, ok), "{:?}", ok);
    }
}

#[test]
fn subcommand_rules() {
    let u = user("+@all ~* -command|docs");
    assert!(allowed(&u, &["get", "k"]));
    assert!(allowed(&u, &["select", "0"]));
    assert!(allowed(&u, &["command", "count"]));
    assert!(allowed(&u, &["command", "info", "get"]));
    let r = run(&u, &["command", "docs", "get"]).unwrap_err();
    assert_eq!(r.denied.reason, Reason::Command);
    assert_eq!(r.fullname, "command|docs");
    assert_eq!(
        r.message("tester", false),
        "User tester has no permissions to run the 'command|docs' command"
    );
    assert_eq!(commands(&u), "+@all -command|docs");

    let u = user("-@all +acl +config -config|set");
    assert!(allowed(&u, &["config", "get", "loglevel"]));
    assert!(!allowed(&u, &["config", "set", "loglevel", "debug"]));

    let u = user("+@all -client +client|id +client|setname");
    assert!(allowed(&u, &["client", "id"]));
    assert!(!allowed(&u, &["client", "kill", "type", "master"]));
}

#[test]
fn first_arg_rules() {
    let u = user("-@all +select|0");
    assert!(allowed(&u, &["select", "0"]));
    assert!(!allowed(&u, &["select", "1"]));
    assert_eq!(commands(&u), "-@all +select|0");
}

#[test]
fn rule_errors() {
    let mut u = User::new("e", false);
    let err = |u: &mut User, op: &str| u.apply(op.as_bytes(), false).unwrap_err();
    assert_eq!(
        err(&mut u, "+config|get|appendonly"),
        RuleError::FirstArgOfSubcommand
    );
    assert_eq!(err(&mut u, "+config|asdf"), RuleError::UnknownCommand);
    assert_eq!(err(&mut u, "-config|asdf"), RuleError::UnknownCommand);
    assert_eq!(err(&mut u, "+get|key1|key2"), RuleError::UnknownCommand);
    assert_eq!(err(&mut u, "-select|0"), RuleError::UnknownCommand);
    assert_eq!(err(&mut u, "+@nosuchcategory"), RuleError::UnknownCommand);
    assert_eq!(err(&mut u, "%~"), RuleError::Syntax);
    assert_eq!(err(&mut u, "%"), RuleError::Syntax);
    assert_eq!(err(&mut u, "this-is-invalid"), RuleError::Syntax);
    assert_eq!(err(&mut u, "#abc"), RuleError::BadHash);
    assert_eq!(err(&mut u, "<nosuchpass"), RuleError::NoSuchPassword);
    u.apply(b"allkeys", false).unwrap();
    assert_eq!(err(&mut u, "~foo"), RuleError::KeyAfterAll);
    u.apply(b"allchannels", false).unwrap();
    assert_eq!(err(&mut u, "&foo"), RuleError::ChannelAfterAll);
    // A failing rule list leaves the user unchanged.
    let base = user("on nopass +get");
    let bad: Vec<Vec<u8>> = vec![b"+set".to_vec(), b"+nosuchcmd".to_vec()];
    let e = base.apply_all(&bad, false).unwrap_err();
    assert!(
        e.contains("Error in ACL SETUSER modifier '+nosuchcmd'"),
        "{}",
        e
    );
    assert_eq!(commands(&base), "-@all +get");
}

#[test]
fn canonical_command_rules() {
    // Sequences from Redis's "ACL GETUSER provides correct results" test.
    let mut u = user("+@all -@hash -@slow +hget");
    assert_eq!(commands(&u), "+@all -@hash -@slow +hget");
    let step = |u: &mut User, rules: &str, want: &str| {
        let args: Vec<Vec<u8>> = rules.split(' ').map(|r| r.as_bytes().to_vec()).collect();
        *u = u.apply_all(&args, false).unwrap();
        assert_eq!(commands(u), want, "after {}", rules);
        assert!(
            u.root().command_bits_roundtrip(),
            "bitmap mismatch after {}",
            rules
        );
    };
    step(&mut u, "-@hash", "+@all -@slow +hget -@hash");
    step(&mut u, "+@hash", "+@all -@slow +hget +@hash");
    step(&mut u, "-@all", "-@all");
    step(&mut u, "-@string -@slow +@all", "+@all");
    step(&mut u, "-@all +@HASH +@hash +@HaSh", "-@all +@hash");
    step(&mut u, "-@all +HGET +hget +hGeT", "-@all +hget");
    step(
        &mut u,
        "-@all +@hash +@slow +@set +@set +@slow +@hash",
        "-@all +@set +@slow +@hash",
    );
    step(&mut u, "-@all +hget -hset +hset -hget", "-@all +hset -hget");
    step(
        &mut u,
        "-@all +client|list +client|list +config|get +config +acl|list -acl",
        "-@all +client|list +config -acl",
    );
    step(
        &mut u,
        "-@all +select|0 +select|0 +debug|segfault +debug",
        "-@all +select|0 +debug",
    );
    step(&mut u, "-@all -@dangerous", "-@all -@dangerous");
    step(
        &mut u,
        "-@all +config +config|get -config|set +config",
        "-@all +config",
    );
}

#[test]
fn every_category_round_trips() {
    for cat in CATEGORIES {
        let u = user(&format!("+@all -@{}", cat));
        assert_eq!(commands(&u), format!("+@all -@{}", cat));
        assert!(u.root().command_bits_roundtrip(), "{}", cat);
        let u = user(&format!("-@all +@{}", cat));
        assert_eq!(commands(&u), format!("-@all +@{}", cat));
        assert!(u.root().command_bits_roundtrip(), "{}", cat);
    }
}

#[test]
fn categories_cover_subcommands_and_extras() {
    let u = user("-@all +@stream +del allkeys");
    assert!(allowed(&u, &["xinfo", "stream", "k"]));
    assert!(allowed(&u, &["xadd", "k", "*", "f", "v"]));
    assert!(!allowed(&u, &["get", "k"]));

    let u = user("+@all ~* -@write");
    assert!(allowed(&u, &["json.get", "k"]));
    assert!(!allowed(&u, &["json.set", "k", "$", "1"]));
    assert!(!allowed(&u, &["bf.add", "k", "x"]));
    assert!(!allowed(&u, &["hexpire", "h", "10", "FIELDS", "1", "f"]));
    assert!(allowed(&u, &["httl", "h", "FIELDS", "1", "f"]));

    let u = user("-@all +@read ~*");
    assert!(allowed(&u, &["get", "k"]));
    assert!(allowed(&u, &["cms.query", "k", "x"]));
    assert!(!allowed(&u, &["set", "k", "v"]));
    assert!(!allowed(&u, &["topk.add", "k", "x"]));

    let u = user("+@all ~* -@json");
    assert!(!allowed(&u, &["json.get", "k"]));
    assert!(allowed(&u, &["bf.exists", "k", "x"]));
}

#[test]
fn key_patterns_and_read_write_split() {
    let u = user("+@all ~foo:* ~bar:*");
    assert!(allowed(&u, &["set", "foo:1", "a"]));
    let r = run(&u, &["set", "zap:3", "c"]).unwrap_err();
    assert_eq!(r.denied.reason, Reason::Key);
    assert_eq!(r.message("tester", false), "No permissions to access a key");
    assert_eq!(
        r.message("tester", true),
        "User tester has no permissions to access the 'zap:3' key"
    );
    // Every key of a multi-key command is checked.
    assert!(!allowed(&u, &["mget", "foo:1", "zap:1"]));
    assert!(!allowed(&u, &["rename", "foo:1", "zap:1"]));
    assert!(!allowed(&u, &["eval", "return 1", "2", "foo:1", "zap:1"]));
    // Arguments that are not keys are not checked.
    assert!(allowed(&u, &["eval", "return 1", "0", "zap:1"]));

    let r = user("+@all %R~read*");
    assert!(allowed(&r, &["get", "readstr"]));
    assert!(!allowed(&r, &["set", "readstr", "bar"]));
    assert!(!allowed(&r, &["get", "notread"]));
    // Existence tests need some permission, but not read access.
    assert!(allowed(&r, &["exists", "read"]));
    assert!(!allowed(&r, &["exists", "nothing"]));
    assert!(allowed(&r, &["bitfield", "readstr", "get", "u4", "0"]));
    assert!(!allowed(
        &r,
        &["bitfield", "readstr", "set", "u4", "0", "1"]
    ));

    let w = user("+@all %W~write*");
    assert!(allowed(&w, &["lpush", "writelist", "10"]));
    assert!(!allowed(&w, &["get", "writestr"]));
    assert!(allowed(&w, &["set", "writestr", "bar"]));
    assert!(!allowed(&w, &["set", "writestr", "bar", "get"]));

    let rw = user("+@all %R~read* %W~write*");
    assert!(allowed(&rw, &["copy", "read", "write"]));
    assert!(!allowed(&rw, &["copy", "write", "read"]));

    // Read and write on different selectors don't combine.
    let sel = user("(%R~read* +@all) (%W~write* +@all)");
    assert!(allowed(&sel, &["get", "readstr"]));
    assert!(allowed(&sel, &["lpush", "writelist", "1"]));
    assert!(!allowed(&sel, &["copy", "read", "write"]));

    // %R + %W on one pattern is full access.
    let both = user("%R~foo %W~foo %RW~bar");
    assert_eq!(both.root().describe_keys(), b"~foo ~bar".to_vec());
}

#[test]
fn incomplete_key_specs_use_command_parsers() {
    let u = user("+@all %R~read* %W~write* %RW~rw*");
    assert!(allowed(
        &u,
        &["sort", "read", "STORE", "by", "STORE", "write2"]
    ));
    assert!(!allowed(
        &u,
        &["sort", "read", "STORE", "by", "STORE", "read2"]
    ));
    assert!(allowed(
        &u,
        &[
            "georadius",
            "read",
            "1",
            "2",
            "3",
            "M",
            "STORE",
            "read1",
            "STORE",
            "write2"
        ]
    ));
    assert!(allowed(
        &u,
        &[
            "xreadgroup",
            "NOACK",
            "GROUP",
            "g",
            "STREAMS",
            "STREAMS",
            "read2",
            ">"
        ]
    ));
    assert!(!allowed(
        &u,
        &[
            "xreadgroup",
            "NOACK",
            "GROUP",
            "g",
            "STREAMS",
            "STREAMS",
            "write2",
            ">"
        ]
    ));
    assert!(allowed(
        &u,
        &[
            "migrate", "h", "1", "", "0", "5000", "AUTH", "KEYS", "KEYS", "rw"
        ]
    ));
    assert!(!allowed(
        &u,
        &[
            "migrate", "h", "1", "", "0", "5000", "AUTH2", "KEYS", "123", "KEYS", "read"
        ]
    ));
}

#[test]
fn channels() {
    let u = user("+@all resetchannels &foo:1 &bar:*");
    assert!(allowed(&u, &["publish", "foo:1", "m"]));
    assert!(allowed(&u, &["publish", "bar:2", "m"]));
    assert_eq!(
        reason(&u, &["publish", "zap:3", "m"]),
        Some(Reason::Channel)
    );
    assert!(allowed(&u, &["subscribe", "foo:1", "bar:x"]));
    assert!(!allowed(&u, &["subscribe", "foo:1", "zap"]));
    // Patterns must be granted literally.
    assert!(allowed(&u, &["psubscribe", "bar:*"]));
    assert!(!allowed(&u, &["psubscribe", "bar:baz"]));
    // Unsubscribing is always fine.
    assert!(allowed(&u, &["unsubscribe", "zap"]));
    let none = user("+@all resetchannels");
    assert!(!allowed(&none, &["publish", "x", "m"]));
}

#[test]
fn selectors_and_error_choice() {
    let u = user("on -@all resetkeys nopass (+@write ~write::*) (+@read ~read::*)");
    assert!(allowed(&u, &["set", "write::foo", "bar"]));
    assert!(allowed(&u, &["get", "read::foo"]));
    assert_eq!(reason(&u, &["get", "write::foo"]), Some(Reason::Key));
    assert_eq!(reason(&u, &["ping"]), Some(Reason::Command));

    // The most relevant refusal across selectors: the last key no selector
    // could match.
    let u = user("+mget ~key (+mget ~key ~otherkey)");
    let r = run(&u, &["mget", "otherkey", "someotherkey"]).unwrap_err();
    assert_eq!(r.denied.object, Bytes::from("someotherkey"));
    let r = run(&u, &["get", "key"]).unwrap_err();
    assert_eq!(r.denied.reason, Reason::Command);
    assert_eq!(r.fullname, "get");

    let u = user(
        "-@all +get resetchannels &channel1 %R~foo1 %W~bar1 ~baz1 (-@all +set resetchannels &channel2 %R~foo2 %W~bar2 ~baz2)",
    );
    assert_eq!(
        String::from_utf8(u.describe()).unwrap(),
        "off %R~foo1 %W~bar1 ~baz1 resetchannels &channel1 -@all +get (%R~foo2 %W~bar2 ~baz2 resetchannels &channel2 -@all +set)"
    );
}

#[test]
fn selector_parsing() {
    let args = |s: &[&str]| s.iter().map(|a| a.as_bytes().to_vec()).collect::<Vec<_>>();
    assert_eq!(
        merge_selector_args(&args(&["(+get", "~k)", "on"])).unwrap(),
        args(&["(+get ~k)", "on"])
    );
    assert_eq!(merge_selector_args(&args(&["on", "(+get"])), Err(1));
    assert_eq!(
        split_args(b"a \"b c\" 'd e'").unwrap(),
        args(&["a", "b c", "d e"])
    );
    assert!(split_args(b"\"unterminated").is_none());
    let mut u = User::new("s", false);
    assert!(u.apply(b"( ~key2 +get )", false).is_ok());
    assert_eq!(u.selectors.len(), 2);
    assert_eq!(u.apply(b"(this-is-invalid)", false), Err(RuleError::Syntax));
    assert_eq!(
        u.apply(b"(&* &fail)", false),
        Err(RuleError::ChannelAfterAll)
    );
    assert_eq!(u.apply(b" () ", false), Err(RuleError::Syntax));
}

#[test]
fn passwords() {
    let u = user("on >secret #34344e4d60c2b6d639b7bd22e18f2b0b91bc34bf0ac5f9952744435093cfb4e6");
    assert!(u.password_matches(b"secret"));
    assert!(u.password_matches(b"passwd4"));
    assert!(!u.password_matches(b"wrong"));
    let u = user("on nopass");
    assert!(u.password_matches(b"anything"));
    let d = User::new_default();
    assert!(d.unrestricted() && d.enabled && d.nopass);
    assert_eq!(
        String::from_utf8(d.describe()).unwrap(),
        "on nopass ~* &* +@all"
    );
}

#[test]
fn no_auth_commands_always_run() {
    let u = user("-@all");
    for c in [
        &["auth", "a", "b"][..],
        &["hello", "3"],
        &["quit"],
        &["reset"],
    ] {
        assert!(allowed(&u, c), "{:?}", c);
    }
}

#[test]
fn every_registered_command_is_known() {
    let registry = crate::command::CommandRegistry::new();
    for name in registry.arities().keys() {
        assert!(
            TABLE.lookup_rule(name).is_some(),
            "{} has no ACL definition",
            name
        );
    }
}

fn run_in(u: &User, db: usize, parts: &[&str]) -> Result<(), Refusal> {
    let args = cmd(parts);
    check(u, &parts[0].to_ascii_uppercase(), &args, db)
}

#[test]
fn database_rules_parse_and_describe() {
    let u = user("+@all ~* db=2,0,2");
    assert_eq!(u.root().dbs, vec![0, 2]);
    assert!(!u.root().alldbs);
    assert!(!u.unrestricted(), "a db list is a restriction");
    assert_eq!(u.root().describe_databases(), "db=0,2");
    assert!(
        String::from_utf8(u.describe())
            .unwrap()
            .contains(" db=0,2 ")
    );
    // The default (alldbs) is not shown; resetdbs is.
    let all = user("+@all ~* &* alldbs");
    assert!(all.unrestricted());
    assert!(!String::from_utf8(all.describe()).unwrap().contains("dbs"));
    let none = user("+@all ~* resetdbs");
    assert_eq!(none.root().describe_databases(), "");
    assert!(
        String::from_utf8(none.describe())
            .unwrap()
            .contains(" resetdbs ")
    );
    // The last db= wins; alldbs clears the list.
    assert_eq!(user("db=1 db=3").root().dbs, vec![3]);
    assert!(user("db=1 alldbs").root().dbs.is_empty());

    let mut u = User::new("x", false);
    for bad in ["db=", "db=,1", "db=1,", "db=1,,2", "db=a", "db=1x"] {
        assert_eq!(
            u.apply(bad.as_bytes(), false),
            Err(RuleError::Syntax),
            "{bad}"
        );
    }
    for big in ["db=-1", "db=2147483648", "db=99999999999999999999"] {
        assert_eq!(
            u.apply(big.as_bytes(), false),
            Err(RuleError::DbOutOfRange),
            "{big}"
        );
    }
}

#[test]
fn database_permissions() {
    let u = user("+@all ~* &* db=0,1");
    assert!(run_in(&u, 0, &["get", "k"]).is_ok());
    assert!(run_in(&u, 1, &["set", "k", "v"]).is_ok());
    let denied = run_in(&u, 2, &["get", "k"]).unwrap_err();
    assert_eq!(denied.denied.reason, Reason::Database);
    assert_eq!(
        denied.message("u", false),
        "No permissions to access database"
    );
    // Commands without keys or keyspace/read/write categories run anywhere.
    assert!(run_in(&u, 2, &["ping"]).is_ok());
    assert!(run_in(&u, 2, &["client", "id"]).is_ok());
    // Keyspace commands are restricted.
    assert!(run_in(&u, 2, &["dbsize"]).is_err());
    assert!(run_in(&u, 2, &["keys", "*"]).is_err());
    // SELECT checks its argument, not the current database.
    assert!(run_in(&u, 5, &["select", "1"]).is_ok());
    let r = run_in(&u, 0, &["select", "3"]).unwrap_err();
    assert_eq!((r.denied.reason, r.denied.pos), (Reason::Database, 1));
    assert_eq!(
        r.message("u", true),
        "User u has no permissions to access database 3"
    );
    // SWAPDB needs both, MOVE / COPY the target and the current database.
    assert!(run_in(&u, 0, &["swapdb", "0", "1"]).is_ok());
    assert!(run_in(&u, 0, &["swapdb", "0", "2"]).is_err());
    assert!(run_in(&u, 0, &["move", "k", "1"]).is_ok());
    assert!(run_in(&u, 0, &["move", "k", "2"]).is_err());
    assert!(run_in(&u, 2, &["move", "k", "1"]).is_err());
    assert!(run_in(&u, 0, &["copy", "a", "b", "db", "1"]).is_ok());
    // Every DB clause counts, whatever the order.
    assert!(run_in(&u, 0, &["copy", "a", "b", "db", "1", "db", "2"]).is_err());
    assert!(run_in(&u, 0, &["copy", "a", "b", "db", "2", "replace", "db", "1"]).is_err());
    assert!(run_in(&u, 2, &["copy", "a", "b", "db", "1"]).is_err());
    // FLUSHALL needs every database.
    assert!(run_in(&u, 0, &["flushall"]).is_err());
    let every: Vec<String> = (0..super::store::databases())
        .map(|i| i.to_string())
        .collect();
    let all = user(&format!("+@all ~* &* db={}", every.join(",")));
    assert!(run_in(&all, 0, &["flushall"]).is_ok());
    // A database error ranks below the others across selectors.
    let two = user("+@all ~* db=1 (+get ~a* db=0)");
    let r = run_in(&two, 0, &["get", "b"]).unwrap_err();
    assert_eq!(r.denied.reason, Reason::Key);
    assert!(run_in(&two, 0, &["get", "a1"]).is_ok());
    // reset restores alldbs.
    assert!(user("db=1 reset").root().alldbs);
}

fn role(name: &str, rules: &str) -> std::sync::Arc<Role> {
    let args: Vec<Vec<u8>> = rules.split(' ').map(|r| r.as_bytes().to_vec()).collect();
    std::sync::Arc::new(
        Role::new(name, false)
            .apply_all(&args, false)
            .expect("valid role"),
    )
}

fn user_with_roles(rules: &str, roles: &RoleMap) -> User {
    let args: Vec<Vec<u8>> = rules.split(' ').map(|r| r.as_bytes().to_vec()).collect();
    User::new("tester", false)
        .apply_all_with_roles(&args, false, roles)
        .expect("valid rules")
}

#[test]
fn roles_grant_permissions() {
    let mut roles = RoleMap::new();
    roles.insert("reader".into(), role("reader", "+get ~a:*"));
    roles.insert("writer".into(), role("writer", "+set ~b:* (+del ~c:*)"));
    let u = user_with_roles("on nopass role=reader,writer,reader +incr ~d:*", &roles);
    assert_eq!(
        u.roles.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(),
        ["reader", "writer"]
    );
    assert!(allowed(&u, &["get", "a:1"]));
    assert!(allowed(&u, &["set", "b:1", "v"]));
    assert!(allowed(&u, &["del", "c:1"]));
    assert!(allowed(&u, &["incr", "d:1"]));
    // No single selector allows these.
    assert_eq!(reason(&u, &["get", "b:1"]), Some(Reason::Key));
    assert_eq!(reason(&u, &["set", "a:1", "v"]), Some(Reason::Key));
    assert_eq!(reason(&u, &["flushall"]), Some(Reason::Command));
    assert!(
        String::from_utf8(u.describe())
            .unwrap()
            .ends_with(" role=reader,writer")
    );

    // A role granting everything makes the user unrestricted.
    roles.insert("admin".into(), role("admin", "+@all ~* &*"));
    let a = user_with_roles("on nopass -@all role=admin", &roles);
    assert!(a.unrestricted());
    assert!(allowed(&a, &["flushall"]));

    // A changed role reaches its holders through update_role.
    let mut u = u;
    assert!(u.update_role(&role("reader", "+get ~z:*")));
    assert!(!allowed(&u, &["get", "a:1"]));
    assert!(allowed(&u, &["get", "z:1"]));

    // resetroles and reset drop every role.
    assert!(
        user_with_roles("role=reader resetroles", &roles)
            .roles
            .is_empty()
    );
    assert!(
        user_with_roles("role=reader reset", &roles)
            .roles
            .is_empty()
    );
}

#[test]
fn role_rule_errors() {
    let roles = RoleMap::new();
    let mut u = User::new("x", false);
    assert_eq!(
        u.apply_with_roles(b"role=nosuch", false, &roles),
        Err(RuleError::NoSuchRole)
    );
    for bad in ["role=", "role=,", "role=a,", "role=,a", "role=a,,b"] {
        let mut roles = RoleMap::new();
        roles.insert("a".into(), role("a", "+get"));
        roles.insert("b".into(), role("b", "+get"));
        assert_eq!(
            u.apply_with_roles(bad.as_bytes(), false, &roles),
            Err(RuleError::Syntax),
            "{bad}"
        );
    }
    // Roles refuse user-only rules.
    let r = Role::new("r", false);
    for op in [
        "on",
        "off",
        "nopass",
        "resetpass",
        "reset",
        ">pw",
        "<pw",
        "resetroles",
        "role=x",
    ] {
        let args = vec![op.as_bytes().to_vec()];
        let e = r.apply_all(&args, false).unwrap_err();
        assert!(e.starts_with("Error in ACL SETROLE modifier"), "{op}: {e}");
    }
    assert!(
        r.apply_all(&[b"(+get".to_vec()], false)
            .unwrap_err()
            .starts_with("Unmatched parenthesis in selector definition")
    );
    let ok = r
        .apply_all(
            &[b"+get".to_vec(), b"(+set ~b)".to_vec(), b"db=1".to_vec()],
            false,
        )
        .unwrap();
    assert_eq!(
        String::from_utf8(ok.describe()).unwrap(),
        "resetchannels db=1 -@all +get (~b resetchannels -@all +set)"
    );
    // Role names must survive the config parsers.
    assert_eq!(role_name_error(b"app.read-only:v2"), None);
    assert!(role_name_error(b"").unwrap().contains("empty"));
    assert!(role_name_error(b"a b").unwrap().contains("printable"));
    assert!(role_name_error(b"a,b").unwrap().contains("commas"));
    assert!(role_name_error(b"a\"b").unwrap().contains("quotes"));
    assert!(
        role_name_error("caf\u{e9}".as_bytes())
            .unwrap()
            .contains("printable")
    );
}

#[test]
fn deprecated_sanitize_payload_flags_are_ignored() {
    let u = user("on nopass skip-sanitize-payload sanitize-payload ~* +@all");
    assert_eq!(u.flag_names(), ["on", "nopass"]);
}

#[test]
fn exec_conditions_read_their_keys() {
    let u = user("+@all %W~w*");
    assert!(allowed(&u, &["exec"]));
    assert_eq!(
        reason(&u, &["exec", "ifeq", "wkey", "v"]),
        Some(Reason::Key)
    );
    assert_eq!(reason(&u, &["exec", "nx", "wkey"]), Some(Reason::Key));
    let r = user("+@all %R~r*");
    assert!(allowed(&r, &["exec", "ifeq", "rkey", "v", "xx", "r2"]));
    // A malformed condition list names no keys (EXEC then fails on its own).
    assert!(allowed(&u, &["exec", "ifeq", "wkey"]));
}

/// The global registry: role changes reach holders, and a held role can't
/// be deleted. Uses names no other test touches.
#[test]
fn registry_roles() {
    use super::store;
    let rules = |s: &str| -> Vec<Vec<u8>> { s.split(' ').map(|r| r.as_bytes().to_vec()).collect() };
    store::update_role("t-reg-role", |r| r.apply_all(&rules("+get ~k:*"), false)).unwrap();
    store::update_user("t-reg-user", |u, roles| {
        u.apply_all_with_roles(&rules("on nopass role=t-reg-role"), false, roles)
    })
    .unwrap();
    let held = store::get_user("t-reg-user").unwrap();
    assert!(check(&held, "GET", &cmd(&["get", "k:1"]), 0).is_ok());
    assert_eq!(store::role_members("t-reg-role"), ["t-reg-user"]);

    let changed = store::update_role("t-reg-role", |r| {
        r.apply_all(&rules("resetkeys ~j:*"), false)
    })
    .unwrap();
    assert_eq!(changed.len(), 1);
    let held = store::get_user("t-reg-user").unwrap();
    assert!(check(&held, "GET", &cmd(&["get", "k:1"]), 0).is_err());
    assert!(check(&held, "GET", &cmd(&["get", "j:1"]), 0).is_ok());

    assert_eq!(
        store::remove_roles(&["t-reg-role".to_string()]),
        Err("t-reg-role".to_string())
    );
    assert!(store::remove_user("t-reg-user"));
    assert_eq!(store::remove_roles(&["t-reg-role".to_string()]), Ok(1));
    assert!(store::get_role("t-reg-role").is_none());
}
