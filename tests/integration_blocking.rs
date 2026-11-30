mod common;

use common::Server;
use redis::{Commands, Value};
use std::thread;
use std::time::{Duration, Instant};

/// Run `f` on a fresh connection after `delay`, on another thread.
fn later(
    s: &Server,
    delay: Duration,
    f: impl FnOnce(&mut redis::Connection) + Send + 'static,
) -> thread::JoinHandle<()> {
    let client = s.client();
    thread::spawn(move || {
        let mut c = client.get_connection().unwrap();
        thread::sleep(delay);
        f(&mut c);
    })
}

const WAIT: Duration = Duration::from_millis(300);

#[test]
fn blpop_blocks_until_push() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let pusher = later(&s, WAIT, |c| {
        let _: () = c.rpush("q2", "hello").unwrap();
    });
    let start = Instant::now();
    let r: (String, String) = redis::cmd("BLPOP")
        .arg("q1")
        .arg("q2")
        .arg(5)
        .query(&mut c)
        .unwrap();
    assert_eq!(r, ("q2".to_string(), "hello".to_string()));
    assert!(
        start.elapsed() >= WAIT - Duration::from_millis(50),
        "did not block"
    );
    pusher.join().unwrap();
    let len: i64 = c.llen("q2").unwrap();
    assert_eq!(len, 0, "the element must be consumed exactly once");
}

#[test]
fn blpop_returns_immediately_when_data_exists_and_times_out_otherwise() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let _: () = c.rpush("q", "x").unwrap();
    let r: (String, String) = redis::cmd("BLPOP").arg("q").arg(0).query(&mut c).unwrap();
    assert_eq!(r.1, "x");

    let start = Instant::now();
    let r: Value = redis::cmd("BLPOP")
        .arg("q")
        .arg("0.3")
        .query(&mut c)
        .unwrap();
    assert_eq!(r, Value::Nil);
    let waited = start.elapsed();
    assert!(
        waited >= Duration::from_millis(280) && waited < Duration::from_secs(2),
        "{waited:?}"
    );

    let err = redis::cmd("BLPOP")
        .arg("q")
        .arg(-1)
        .query::<Value>(&mut c)
        .unwrap_err();
    assert!(err.to_string().contains("negative"), "got: {err}");
}

#[test]
fn each_pushed_element_goes_to_exactly_one_blocked_client() {
    let s = Server::spawn();
    let waiters: Vec<_> = (0..3)
        .map(|_| {
            let client = s.client();
            thread::spawn(move || {
                let mut c = client.get_connection().unwrap();
                let r: (String, String) = redis::cmd("BLPOP")
                    .arg("jobs")
                    .arg(5)
                    .query(&mut c)
                    .unwrap();
                r.1
            })
        })
        .collect();
    thread::sleep(WAIT);
    let mut c = s.client().get_connection().unwrap();
    let _: () = c.rpush("jobs", &["a", "b", "c"]).unwrap();
    let mut got: Vec<String> = waiters.into_iter().map(|h| h.join().unwrap()).collect();
    got.sort();
    assert_eq!(got, vec!["a", "b", "c"]);
}

#[test]
fn blmove_bzpopmin_blmpop_wake() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();

    let h = later(&s, WAIT, |c| {
        let _: () = c.rpush("src", "v").unwrap();
    });
    let v: String = redis::cmd("BLMOVE")
        .arg("src")
        .arg("dst")
        .arg("LEFT")
        .arg("RIGHT")
        .arg(5)
        .query(&mut c)
        .unwrap();
    assert_eq!(v, "v");
    h.join().unwrap();
    let dst: Vec<String> = c.lrange("dst", 0, -1).unwrap();
    assert_eq!(dst, vec!["v"]);

    let h = later(&s, WAIT, |c| {
        let _: () = c.zadd("z", "m", 7).unwrap();
    });
    let r: (String, String, f64) = redis::cmd("BZPOPMIN")
        .arg("z")
        .arg(5)
        .query(&mut c)
        .unwrap();
    assert_eq!((r.0.as_str(), r.1.as_str(), r.2), ("z", "m", 7.0));
    h.join().unwrap();

    let h = later(&s, WAIT, |c| {
        let _: () = c.rpush("m2", &["1", "2"]).unwrap();
    });
    let r: (String, Vec<String>) = redis::cmd("BLMPOP")
        .arg(5)
        .arg(2)
        .arg("m1")
        .arg("m2")
        .arg("LEFT")
        .arg("COUNT")
        .arg(2)
        .query(&mut c)
        .unwrap();
    assert_eq!(
        r,
        ("m2".to_string(), vec!["1".to_string(), "2".to_string()])
    );
    h.join().unwrap();
}

#[test]
fn rename_into_watched_key_wakes() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let h = later(&s, WAIT, |c| {
        let _: () = c.rpush("tmp", "moved").unwrap();
        let _: () = c.rename("tmp", "target").unwrap();
    });
    let r: (String, String) = redis::cmd("BLPOP")
        .arg("target")
        .arg(5)
        .query(&mut c)
        .unwrap();
    assert_eq!(r.1, "moved");
    h.join().unwrap();
}

#[test]
fn xread_block_dollar_only_returns_new_entries() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let _: String = redis::cmd("XADD")
        .arg("st")
        .arg("1-1")
        .arg("old")
        .arg("1")
        .query(&mut c)
        .unwrap();

    let h = later(&s, WAIT, |c| {
        let _: String = redis::cmd("XADD")
            .arg("st")
            .arg("2-1")
            .arg("new")
            .arg("1")
            .query(c)
            .unwrap();
    });
    let r: Value = redis::cmd("XREAD")
        .arg("BLOCK")
        .arg(5000)
        .arg("STREAMS")
        .arg("st")
        .arg("$")
        .query(&mut c)
        .unwrap();
    h.join().unwrap();
    let text = format!("{r:?}");
    assert!(text.contains("2-1"), "{text}");
    assert!(
        !text.contains("1-1"),
        "returned an entry older than $: {text}"
    );

    // Timeout
    let r: Value = redis::cmd("XREAD")
        .arg("BLOCK")
        .arg(200)
        .arg("STREAMS")
        .arg("st")
        .arg("$")
        .query(&mut c)
        .unwrap();
    assert_eq!(r, Value::Nil);
}

#[test]
fn xreadgroup_block_wakes_on_new_message() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let _: () = redis::cmd("XGROUP")
        .arg("CREATE")
        .arg("gs")
        .arg("g")
        .arg("$")
        .arg("MKSTREAM")
        .query(&mut c)
        .unwrap();
    let h = later(&s, WAIT, |c| {
        let _: String = redis::cmd("XADD")
            .arg("gs")
            .arg("*")
            .arg("k")
            .arg("v")
            .query(c)
            .unwrap();
    });
    let r: Value = redis::cmd("XREADGROUP")
        .arg("GROUP")
        .arg("g")
        .arg("c1")
        .arg("BLOCK")
        .arg(5000)
        .arg("STREAMS")
        .arg("gs")
        .arg(">")
        .query(&mut c)
        .unwrap();
    h.join().unwrap();
    assert!(format!("{r:?}").contains("\"k\""), "{r:?}");
}

#[test]
fn client_unblock_timeout_and_error() {
    let s = Server::spawn();
    let mut blocked = s.client().get_connection().unwrap();
    let id: i64 = redis::cmd("CLIENT").arg("ID").query(&mut blocked).unwrap();

    let h = later(&s, WAIT, move |c| {
        let n: i64 = redis::cmd("CLIENT")
            .arg("UNBLOCK")
            .arg(id)
            .query(c)
            .unwrap();
        assert_eq!(n, 1);
    });
    let r: Value = redis::cmd("BLPOP")
        .arg("never")
        .arg(0)
        .query(&mut blocked)
        .unwrap();
    assert_eq!(r, Value::Nil);
    h.join().unwrap();

    let h = later(&s, WAIT, move |c| {
        let n: i64 = redis::cmd("CLIENT")
            .arg("UNBLOCK")
            .arg(id)
            .arg("ERROR")
            .query(c)
            .unwrap();
        assert_eq!(n, 1);
    });
    let err = redis::cmd("BLPOP")
        .arg("never")
        .arg(0)
        .query::<Value>(&mut blocked)
        .unwrap_err();
    assert!(err.to_string().contains("UNBLOCKED"), "got: {err}");
    h.join().unwrap();

    let mut c = s.client().get_connection().unwrap();
    let n: i64 = redis::cmd("CLIENT")
        .arg("UNBLOCK")
        .arg(id)
        .query(&mut c)
        .unwrap();
    assert_eq!(n, 0, "client is no longer blocked");
}

#[test]
fn blocking_commands_inside_multi_do_not_block() {
    let s = Server::spawn();
    let mut c = s.client().get_connection().unwrap();
    let start = Instant::now();
    let r: Value = redis::pipe()
        .atomic()
        .cmd("BLPOP")
        .arg("empty")
        .arg(0)
        .query(&mut c)
        .unwrap();
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(r, Value::Array(vec![Value::Nil]));
}

#[test]
fn disconnect_while_blocked_does_not_consume_data() {
    let s = Server::spawn();
    {
        let client = s.client();
        let h = thread::spawn(move || {
            let mut c = client.get_connection().unwrap();
            c.set_read_timeout(Some(Duration::from_millis(200)))
                .unwrap();
            // Times out client-side and drops the connection while blocked.
            let _ = redis::cmd("BLPOP").arg("dq").arg(0).query::<Value>(&mut c);
        });
        h.join().unwrap();
    }
    thread::sleep(WAIT);
    let mut c = s.client().get_connection().unwrap();
    let _: () = c.rpush("dq", "kept").unwrap();
    thread::sleep(Duration::from_millis(100));
    let v: Vec<String> = c.lrange("dq", 0, -1).unwrap();
    assert_eq!(v, vec!["kept"], "a disconnected waiter must not pop data");
}
