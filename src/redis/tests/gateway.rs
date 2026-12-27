//! The Ruby process, and what this library says to it.

use super::support::*;
use crate::redis::pool::Pool;
use crate::redis::sidecar::Sidecar;
use crate::redis::value::{command, Reply};
use crate::{Error, RedisFailure};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

fn failure(error: &Error) -> (RedisFailure, bool) {
    match error {
        Error::Redis { failure, outcome_unknown, .. } => (*failure, *outcome_unknown),
        other => panic!("{other}"),
    }
}

struct Fake {
    pool: Pool,
    directory: PathBuf,
}

impl Drop for Fake {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// Answers what it is told to, in the place of the Ruby process: `answer(connection, request number)`.
fn fake(answer: impl Fn(&mut UnixStream, usize) + Send + 'static) -> Fake {
    let sidecar = Sidecar::shared(&unique("fake"), &["false".to_string()]);
    let directory = sidecar.socket().parent().unwrap().to_path_buf();
    std::fs::create_dir(&directory).unwrap();
    let listener = UnixListener::bind(sidecar.socket()).unwrap();
    std::thread::spawn(move || {
        let mut requests = 0;
        for connection in listener.incoming() {
            let mut connection = connection.unwrap();
            let mut lines = BufReader::new(connection.try_clone().unwrap());
            while lines.read_line(&mut String::new()).is_ok_and(|length| length > 0) {
                requests += 1;
                answer(&mut connection, requests);
            }
        }
    });
    Fake { pool: Pool::new(sidecar).timeout(Duration::from_millis(300)), directory }
}

fn answers(lines: &'static [&'static str]) -> Fake {
    fake(move |connection, number| connection.write_all(lines[number - 1].as_bytes()).unwrap())
}

fn get(fake: &Fake) -> Result<Reply, Error> {
    fake.pool.call(command!("GET", "key"))
}

#[test]
fn bytes_that_are_not_text_keep_their_value_in_both_directions() {
    let setup = Setup::new();
    let pool = backend(&setup.config()).pool().clone();
    for value in [&b"\"\xff\x00\xc3\xa9\xfe"[..], "é\r\n\u{2028}😀".as_bytes(), b""] {
        pool.call(command!("SET", "clé", value)).unwrap();
        assert_eq!(call!(setup.redis, "GET", "clé"), Reply::Bytes(value.to_vec()));
        assert_eq!(pool.call(command!("GET", "clé")).unwrap(), Reply::Bytes(value.to_vec()));
    }
}

#[test]
fn a_request_that_is_too_long_is_refused_before_it_leaves_and_the_others_are_served() {
    let setup = Setup::new();
    let pool = backend(&setup.config()).pool().clone();
    let big = "x".repeat(65 * 1024 * 1024);
    assert_eq!(failure(&pool.call(command!("SET", "big", &big)).unwrap_err()), (RedisFailure::Command, false));
    assert_eq!(pool.call(command!("SET", "key", "value")).unwrap().text(), Some("OK"));
    assert!(!setup.redis.exists("big"));
}

#[test]
fn only_a_command_that_may_run_twice_is_sent_again_after_a_lost_reply() {
    let setup = Setup::new();
    let relay = Relay::new(&setup.redis);
    let pool = backend(&setup.config_at(&relay.url())).pool().clone();

    relay.lose_reply("counter", 1);
    let lost = pool.call(command!("INCR", "counter")).unwrap_err();
    assert_eq!((failure(&lost), lost.outcome_unknown()), ((RedisFailure::Connection, true), true));
    assert_eq!(call!(setup.redis, "GET", "counter").int(), Some(1));

    relay.lose_reply("member", 1);
    let added = pool.call(command!("ZADD", "set", 1i64, "member").idempotent()).unwrap();
    assert_eq!(added, Reply::Int(0), "the first one had been applied");

    relay.lose_reply("mixed", 1);
    let mixed = [command!("SET", "mixed", 1i64).idempotent(), command!("INCR", "mixed")];
    assert!(pool.pipeline(&mixed).unwrap_err().outcome_unknown());
    relay.lose_reply("safe", 1);
    let safe = [command!("SET", "safe", 1i64).idempotent(), command!("SADD", "safe-set", 1i64).idempotent()];
    assert_eq!(pool.pipeline(&safe).unwrap(), [Reply::Bytes("OK".into()), Reply::Int(0)]);
}

#[test]
fn an_error_of_redis_leaves_the_connection_usable() {
    let setup = Setup::new();
    let pool = backend(&setup.config()).pool().clone();
    call!(setup.redis, "SET", "text", "value");
    for _ in 0..3 {
        assert_eq!(failure(&pool.call(command!("LPUSH", "text", 1i64)).unwrap_err()), (RedisFailure::Command, false));
        assert_eq!(pool.call(command!("GET", "text")).unwrap().text(), Some("value"));
    }
}

#[test]
fn a_reply_that_cannot_be_read_or_that_nobody_has_asked_for_ends_the_connection() {
    let fake = answers(&[
        "not json\n{\"status\":\"OK\",\"data\":\"late\"}\n",
        "{\"status\":\"OK\",\"data\":1}\n{\"status\":\"OK\",\"data\":\"unasked\"}\n",
        "{\"status\":\"OK\",\"data\":2}\n",
        "{\"status\":\"OK\",\"data\":3}\n",
    ]);
    for _ in 0..2 {
        // Both replies came with something behind them: nobody knows whose they are.
        assert_eq!(failure(&get(&fake).unwrap_err()), (RedisFailure::Connection, true));
    }
    assert_eq!((get(&fake).unwrap(), get(&fake).unwrap()), (Reply::Int(2), Reply::Int(3)));
}

#[test]
fn a_connection_with_something_to_read_is_not_used_again() {
    let fake = fake(|connection, number| {
        connection.write_all(format!("{{\"status\":\"OK\",\"data\":{number}}}\n").as_bytes()).unwrap();
        if number == 1 {
            sleep(0.05);
            connection.write_all(b"{\"status\":\"OK\",\"data\":\"unasked\"}\n").unwrap();
        }
    });
    assert_eq!(get(&fake).unwrap(), Reply::Int(1));
    sleep(0.15);
    assert_eq!(get(&fake).unwrap(), Reply::Int(2));
}

#[test]
fn a_connection_is_not_used_again_after_a_timeout() {
    let fake = fake(|connection, number| {
        if number == 1 {
            sleep(0.4);
        }
        let _ = connection.write_all(format!("{{\"status\":\"OK\",\"data\":{number}}}\n").as_bytes());
    });
    assert_eq!(failure(&get(&fake).unwrap_err()), (RedisFailure::Connection, true));
    assert_eq!(get(&fake).unwrap(), Reply::Int(2));
}

#[test]
fn many_threads_get_their_own_replies() {
    let setup = Setup::new();
    let pool = backend(&setup.config()).pool().clone();
    std::thread::scope(|scope| {
        for thread in 0..16 {
            let pool = &pool;
            scope.spawn(move || {
                for turn in 0..100 {
                    let text = format!("{thread} {turn}");
                    assert_eq!(pool.call(command!("ECHO", &text)).unwrap().text(), Some(text.as_str()));
                }
            });
        }
    });
}

#[test]
fn a_sidecar_that_has_died_is_started_again_on_the_same_socket() {
    let setup = Setup::new();
    let pool = backend(&setup.config()).pool().clone();
    let socket = pool.sidecar().socket();
    for _ in 0..2 {
        pool.sidecar().kill();
        assert_eq!(pool.call(command!("SET", "key", "value")).unwrap().text(), Some("OK"));
    }
    std::fs::remove_dir_all(socket.parent().unwrap()).unwrap();
    pool.sidecar().kill();
    assert_eq!(pool.call(command!("SET", "key", "value")).unwrap().text(), Some("OK"));
    assert_eq!(pool.sidecar().socket(), socket);
}

#[test]
fn a_sidecar_whose_socket_was_deleted_is_replaced() {
    let setup = Setup::new();
    let pool = backend(&setup.config()).pool().clone();
    std::fs::remove_file(pool.sidecar().socket()).unwrap();
    assert_eq!(pool.call(command!("PING")).unwrap().text(), Some("PONG"), "its connection still works");
    std::thread::scope(|scope| {
        // It ends with the old process.
        scope.spawn(|| pool.call(command!("BLPOP", unique("nothing"), 2i64)));
        sleep(0.2);
        assert_eq!(pool.call(command!("PING")).unwrap().text(), Some("PONG"), "it needs another connection");
    });
    assert!(pool.sidecar().socket().exists());
}

#[test]
fn a_sidecar_that_cannot_start_says_why_and_is_tried_again() {
    let setup = Setup::new();
    let ruby = setup.config().ruby_command;
    let directory = std::env::temp_dir().join(unique("sj-ruby"));
    std::fs::create_dir(&directory).unwrap();
    let switched = directory.join("ruby");
    let install = |body: &str| {
        // Another file each time: a test that starts a process at this moment still has the old one open.
        let new = directory.join("new");
        std::fs::write(&new, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&new, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::rename(&new, &switched).unwrap();
    };
    let works = format!("exec {} \"$@\"", ruby.join(" "));
    install(&works);
    let config = setup.config().ruby_command(["/bin/sh", switched.to_str().unwrap()]);
    let pool = backend(&config).pool().clone();
    install("echo 'no Ruby for now' >&2; exit 1");
    pool.sidecar().kill();
    let refused = pool.call(command!("PING")).unwrap_err();
    assert!(refused.to_string().contains("no Ruby for now"), "{refused}");
    assert_eq!(failure(&refused), (RedisFailure::Connection, false));
    install(&works);
    wait_for("another start", || pool.call(command!("PING")).is_ok());
    std::fs::remove_dir_all(directory).unwrap();

    let error = |config| crate::RedisBackend::connect(&config, &setup.redis.url(0)).err().unwrap().to_string();
    let missing = error(setup.config().ruby_command(["/nonexistent/ruby"]));
    assert!(missing.contains("cannot start the Ruby sidecar (/nonexistent/ruby)"), "{missing}");
    assert!(error(setup.config().ruby_command([""; 0])).contains("the Ruby command is empty"));

    let config = setup.config().ruby_command(["/bin/sh", "-c", "echo \"bad address: $*\" >&2; exit 1"]);
    let quoted = crate::RedisBackend::connect(&config, "redis://user:secret@host/0").err().unwrap().to_string();
    assert!(quoted.contains("bad address") && !quoted.contains("secret"), "{quoted}");
}

#[test]
fn a_redis_that_cannot_be_reached_is_an_error_at_once() {
    let setup = Setup::new();
    let config = setup.config();
    let error = crate::Client::connect(crate::Config { url: "redis://127.0.0.1:1/0".into(), ..config }).err().unwrap();
    assert_eq!(failure(&error), (RedisFailure::Connection, false), "{error}");
}

#[test]
fn a_sidecar_is_shared_and_ends_with_its_last_client() {
    let setup = Setup::new();
    let (first, second) = (setup.client(), setup.client());
    let pools = [&first, &second].map(|client| client.routes.as_ref().unwrap().redis("redis").unwrap().pool().clone());
    assert!(std::ptr::eq(pools[0].sidecar(), pools[1].sidecar()));
    let socket = pools[0].sidecar().socket();
    let mode = |path: &std::path::Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!((mode(socket.parent().unwrap()), mode(&socket)), (0o700, 0o600));
    assert_eq!(std::fs::read_dir(socket.parent().unwrap()).unwrap().count(), 1, "Ruby has read its program");
    let mut connection = BufReader::new(UnixStream::connect(&socket).unwrap());
    connection.get_mut().write_all(b"{\"command\":\"PING\",\"args\":[]}\n").unwrap();
    assert!(connection.read_line(&mut String::new()).unwrap() > 0, "Ruby has accepted it");
    drop((first, second, pools));
    assert!(!socket.parent().unwrap().exists());
    assert_eq!(connection.read(&mut [0]).unwrap(), 0, "its process has ended");
}

#[test]
fn a_directory_of_somebody_else_is_not_used() {
    let sidecar = Sidecar::shared(&unique("open"), &["true".to_string()]);
    let directory = sidecar.socket().parent().unwrap().to_path_buf();
    std::fs::create_dir(&directory).unwrap();
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o777)).unwrap();
    let refused = sidecar.ensure().unwrap_err().to_string();
    assert!(refused.contains("File exists"), "{refused}");
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 0, "a program there could be replaced");
    std::fs::remove_dir(directory).unwrap();
}

#[test]
fn redis_is_also_reached_over_its_own_socket() {
    let directory = std::env::temp_dir().join(unique("sj"));
    std::fs::create_dir(&directory).unwrap();
    let socket = directory.join("redis.sock");
    let mut redis = std::process::Command::new("redis-server")
        .args(["--port", "0", "--save", "", "--unixsocket"])
        .arg(&socket)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    wait_for("the socket of Redis", || UnixStream::connect(&socket).is_ok());
    let config = crate::Config::new(format!("redis+unix://{}?db=3", socket.display()));
    let pool = backend(&config).pool().clone();
    pool.call(command!("SET", "key", "value")).unwrap();
    let clients = pool.call(command!("CLIENT", "INFO")).unwrap();
    redis.kill().unwrap();
    redis.wait().unwrap();
    std::fs::remove_dir_all(directory).unwrap();
    assert!(clients.text().unwrap().contains(" db=3 "), "{clients:?}");
}

#[test]
fn a_message_of_the_sidecar_does_not_quote_the_request() {
    let setup = Setup::new();
    let backend: Arc<Pool> = backend(&setup.config()).pool().clone();
    let mut connection = UnixStream::connect(backend.sidecar().socket()).unwrap();
    connection.write_all(b"{\"command\":\"SET\",\"args\":[\"k\",\"secret-of-a-customer\"\n").unwrap();
    let mut reply = String::new();
    BufReader::new(connection).read_line(&mut reply).unwrap();
    assert!(reply.contains("ERROR") && !reply.contains("secret"), "{reply}");
}
