//! Unit tests for rule parsing, the canonical rule strings and permission
//! checks. They work on `User` values directly (not the global registry),
//! so they don't interfere with each other.

use bytes::Bytes;

use super::check::{Refusal, check};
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
    check(u, &upper, &args)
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
        "off sanitize-payload %R~foo1 %W~bar1 ~baz1 resetchannels &channel1 -@all +get (%R~foo2 %W~bar2 ~baz2 resetchannels &channel2 -@all +set)"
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
        "on nopass sanitize-payload ~* &* +@all"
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
