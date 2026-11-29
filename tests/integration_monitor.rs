mod common;

use common::Server;
use redis::Commands;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::time::Duration;

/// Open a raw connection, send MONITOR, and return a line reader positioned
/// after the +OK reply.
fn start_monitor(port: u16) -> (TcpStream, BufReader<TcpStream>) {
    let mut sock = TcpStream::connect(("127.0.0.1", port)).unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    sock.write_all(b"*1\r\n$7\r\nMONITOR\r\n").unwrap();
    let mut reader = BufReader::new(sock.try_clone().unwrap());
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert_eq!(line, "+OK\r\n");
    (sock, reader)
}

fn next_line(reader: &mut BufReader<TcpStream>) -> String {
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    line
}

#[test]
fn monitor_streams_commands_from_other_clients() {
    let s = Server::spawn();
    let (_sock, mut mon) = start_monitor(s.port);

    let mut c = s.client().get_connection().unwrap();
    let _: () = c.set("greeting", "hi \"there\"").unwrap();
    let _: Option<String> = c.get("greeting").unwrap();

    // Skip the client library's connection handshake (CLIENT SETINFO, ...).
    let set_line = loop {
        let line = next_line(&mut mon);
        if line.contains(r#""SET""#) {
            break line;
        }
    };
    assert!(set_line.starts_with('+'), "got: {set_line}");
    assert!(set_line.contains("[0 127.0.0.1:"), "got: {set_line}");
    assert!(
        set_line
            .trim_end()
            .ends_with(r#""SET" "greeting" "hi \"there\"""#),
        "got: {set_line}"
    );
    let get_line = next_line(&mut mon);
    assert!(
        get_line.trim_end().ends_with(r#""GET" "greeting""#),
        "got: {get_line}"
    );
}

#[test]
fn monitor_redacts_auth_and_skips_admin() {
    let s = Server::spawn_with_args(&["--requirepass", "topsecret"]);

    // The monitor itself must authenticate first.
    let mut sock = TcpStream::connect(("127.0.0.1", s.port)).unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    sock.write_all(b"*2\r\n$4\r\nAUTH\r\n$9\r\ntopsecret\r\n*1\r\n$7\r\nMONITOR\r\n")
        .unwrap();
    let mut mon = BufReader::new(sock.try_clone().unwrap());
    assert_eq!(next_line(&mut mon), "+OK\r\n");
    assert_eq!(next_line(&mut mon), "+OK\r\n");

    let client = redis::Client::open(format!("redis://:topsecret@127.0.0.1:{}/", s.port)).unwrap();
    let mut c = client.get_connection().unwrap();
    let _: () = redis::cmd("CONFIG")
        .arg("GET")
        .arg("maxmemory")
        .query(&mut c)
        .map(|_: redis::Value| ())
        .unwrap();
    let _: () = c.set("k", "v").unwrap();

    // Collect lines until the SET appears; AUTH must be redacted and CONFIG absent.
    let mut seen = Vec::new();
    loop {
        let line = next_line(&mut mon);
        let done = line.contains(r#""k" "v""#);
        seen.push(line);
        if done {
            break;
        }
    }
    let all = seen.join("");
    assert!(!all.contains("topsecret"), "password leaked: {all}");
    assert!(all.contains("(redacted)"), "AUTH not shown redacted: {all}");
    assert!(
        !all.to_uppercase().contains("\"CONFIG\""),
        "admin command fed: {all}"
    );
}

#[test]
fn reset_leaves_monitor_mode() {
    let s = Server::spawn();
    let (mut sock, mut mon) = start_monitor(s.port);

    sock.write_all(b"*1\r\n$5\r\nRESET\r\n").unwrap();
    // RESET itself is fed before it executes, then the reply arrives.
    let mut line = next_line(&mut mon);
    if line.contains("\"RESET\"") {
        line = next_line(&mut mon);
    }
    assert_eq!(line, "+RESET\r\n");

    // After RESET, other clients' commands are no longer streamed: the next
    // thing we read is our own PING reply.
    let mut c = s.client().get_connection().unwrap();
    let _: () = c.set("x", "1").unwrap();
    sock.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
    assert_eq!(next_line(&mut mon), "+PONG\r\n");
}
