use crate::redis::claim::{Claims, Record};
use crate::redis::engine;
use crate::redis::scheduler::Scheduler;
use crate::redis::server::Shared;
use crate::redis::value::Reply;
use crate::redis::{keyspace, RedisBackend};
use crate::routes::Routes;
use crate::{Client, Conductor, Config, Context, Envelope, Event, Notification, Registry, RetryDecision, SubmitOptions};
use crate::{Task, TaskError, TaskOptions};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

pub(super) const DEFAULT: &str = "solid_jobs:channel:default";
pub(super) const WORKER: &str = "host:1:x";

pub(super) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(super) fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timeout: {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

pub(super) fn sleep(seconds: f64) {
    std::thread::sleep(Duration::from_secs_f64(seconds));
}

// Redis, without this library

/// An argument of a command of a test.
pub(super) trait Word {
    fn word(&self) -> Vec<u8>;
}

macro_rules! words {
    ($($kind:ty: $word:expr;)*) => {
        $(impl Word for $kind {
            fn word(&self) -> Vec<u8> {
                let convert: fn(&Self) -> Vec<u8> = $word;
                convert(self)
            }
        })*
    };
}
words! {
    str: |text| text.as_bytes().to_vec();
    String: |text| text.as_bytes().to_vec();
    [u8]: |bytes| bytes.to_vec();
    Vec<u8>: |bytes| bytes.clone();
    i32: |number| number.to_string().into_bytes();
    usize: |number| number.to_string().into_bytes();
    f64: |number| number.to_string().into_bytes();
}

impl<T: Word + ?Sized> Word for &T {
    fn word(&self) -> Vec<u8> {
        (**self).word()
    }
}

/// `call!(redis, "LPUSH", key, payload)`
macro_rules! call {
    ($redis:expr, $($word:expr),+ $(,)?) => {
        $redis.call(&[$($crate::redis::tests::support::Word::word(&$word)),+])
    };
}
pub(super) use call;

/// A Redis of its own, on a free port, without a file.
pub(super) struct Redis {
    process: Child,
    port: u16,
    directory: PathBuf,
    connection: Mutex<BufReader<TcpStream>>,
}

impl Redis {
    pub(super) fn start() -> Self {
        for _ in 0..10 {
            // Another test may get the same port: this server then ends at once.
            let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap().local_addr().unwrap().port();
            let directory = std::env::temp_dir().join(format!("sj_redis_{}", &crate::redis::token()[..12]));
            std::fs::create_dir(&directory).unwrap();
            let mut process = std::process::Command::new("redis-server")
                .args(["--port", &port.to_string(), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no", "--dir"])
                .arg(&directory)
                .stdout(Stdio::null())
                .spawn()
                .expect("these tests need redis-server");
            while process.try_wait().unwrap().is_none() {
                if let Ok(connection) = TcpStream::connect((Ipv4Addr::LOCALHOST, port)) {
                    connection.set_nodelay(true).unwrap();
                    let connection = Mutex::new(BufReader::new(connection));
                    let redis = Self { process, port, directory, connection };
                    assert_eq!(call!(redis, "PING").text(), Some("PONG"));
                    return redis;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            std::fs::remove_dir_all(&directory).unwrap();
        }
        panic!("redis-server does not start");
    }

    pub(super) fn url(&self, database: u8) -> String {
        format!("redis://127.0.0.1:{}/{database}", self.port)
    }

    /// In the database 0. An error of Redis is a failure of the test.
    pub(super) fn call(&self, words: &[Vec<u8>]) -> Reply {
        let mut connection = lock(&self.connection);
        connection.get_mut().write_all(&encode(words)).unwrap();
        decode(&mut connection).unwrap_or_else(|error| {
            panic!("{}: {error}", String::from_utf8_lossy(&words.join(&b' ')));
        })
    }

    pub(super) fn count(&self, command: &str, key: &str) -> i64 {
        call!(self, command, key).int().unwrap_or(0)
    }

    pub(super) fn exists(&self, key: &str) -> bool {
        self.count("EXISTS", key) == 1
    }

    pub(super) fn keys(&self, pattern: &str) -> Vec<String> {
        let mut keys = call!(self, "KEYS", pattern).texts().unwrap();
        keys.sort();
        keys
    }

    /// The oldest one first.
    pub(super) fn list(&self, key: &str) -> Vec<Vec<u8>> {
        let entries = call!(self, "LRANGE", key, 0, -1).list().unwrap();
        entries.into_iter().rev().map(|entry| entry.bytes().unwrap()).collect()
    }

    pub(super) fn members(&self, key: &str) -> Vec<serde_json::Value> {
        let members = call!(self, "ZRANGE", key, 0, -1).list().unwrap();
        members.into_iter().map(|member| serde_json::from_slice(&member.bytes().unwrap()).unwrap()).collect()
    }

    /// The ids of the jobs of a list, in alphabetical order.
    pub(super) fn ids(&self, key: &str) -> Vec<String> {
        let mut ids: Vec<String> = self
            .list(key)
            .iter()
            .map(|raw| serde_json::from_slice::<serde_json::Value>(raw).unwrap()["id"].as_str().unwrap().to_string())
            .collect();
        ids.sort();
        ids
    }

    /// The same database for another user, whose rights are given like for ACL SETUSER.
    pub(super) fn url_for(&self, user: &str, rights: &[&str]) -> String {
        let words = [&["ACL", "SETUSER", user, "reset", "on", ">secret"], rights].concat();
        self.call(&words.iter().map(|word| word.word()).collect::<Vec<_>>());
        format!("redis://{user}:secret@127.0.0.1:{}/0", self.port)
    }
}

impl Drop for Redis {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn encode(words: &[Vec<u8>]) -> Vec<u8> {
    let mut request = format!("*{}\r\n", words.len()).into_bytes();
    for word in words {
        request.extend_from_slice(format!("${}\r\n", word.len()).as_bytes());
        request.extend_from_slice(word);
        request.extend_from_slice(b"\r\n");
    }
    request
}

fn decode(connection: &mut BufReader<TcpStream>) -> Result<Reply, String> {
    let mut line = String::new();
    connection.read_line(&mut line).map_err(|error| error.to_string())?;
    let (kind, rest) = line.trim_end().split_at_checked(1).ok_or("the connection is closed")?;
    let number = || rest.parse::<i64>().unwrap();
    match kind {
        "+" => Ok(Reply::Bytes(rest.into())),
        "-" => Err(rest.to_string()),
        ":" => Ok(Reply::Int(number())),
        "$" | "*" if number() < 0 => Ok(Reply::Nil),
        "$" => {
            let mut bytes = vec![0; number() as usize + 2];
            connection.read_exact(&mut bytes).map_err(|error| error.to_string())?;
            bytes.truncate(bytes.len() - 2);
            Ok(Reply::Bytes(bytes))
        }
        "*" => (0..number()).map(|_| decode(connection)).collect::<Result<_, _>>().map(Reply::List),
        other => panic!("{other} is not in RESP2"),
    }
}

// A broken connection to Redis

enum Trouble {
    /// Redis does not get the request...
    Request,
    /// ... or it runs it, and its reply is lost...
    Reply,
    /// ... or it does not get it, and this is answered instead...
    Error(String),
    /// ... or it gets it later, over another connection.
    Late(Duration),
}

pub(super) struct Rule {
    trouble: Trouble,
    text: Vec<u8>,
    times: usize,
    hits: AtomicUsize,
    arrived: AtomicBool,
}

impl Rule {
    pub(super) fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    pub(super) fn has_arrived(&self) -> bool {
        self.arrived.load(Ordering::SeqCst)
    }
}

struct State {
    target: Mutex<SocketAddr>,
    rules: Mutex<Vec<Arc<Rule>>>,
    links: Mutex<Vec<TcpStream>>,
    closed: AtomicBool,
}

/// A relay in front of Redis that loses requests or replies, as a broken connection does, or answers an error itself. A rule
/// concerns the next requests that contain its text.
pub(super) struct Relay {
    state: Arc<State>,
    address: SocketAddr,
    redis: SocketAddr,
}

impl Relay {
    pub(super) fn new(redis: &Redis) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let redis = SocketAddr::from((Ipv4Addr::LOCALHOST, redis.port));
        let (rules, links) = (Mutex::default(), Mutex::default());
        let state = Arc::new(State { target: Mutex::new(redis), rules, links, closed: AtomicBool::new(false) });
        let accepting = state.clone();
        std::thread::spawn(move || {
            for client in listener.incoming() {
                if accepting.closed.load(Ordering::SeqCst) {
                    return;
                }
                accepting.link(client.unwrap());
            }
        });
        Self { state, address, redis }
    }

    pub(super) fn url(&self) -> String {
        format!("redis://{}/0", self.address)
    }

    pub(super) fn lose_request(&self, text: &str, times: usize) -> Arc<Rule> {
        self.rule(Trouble::Request, text, times)
    }

    pub(super) fn lose_reply(&self, text: &str, times: usize) -> Arc<Rule> {
        self.rule(Trouble::Reply, text, times)
    }

    pub(super) fn refuse(&self, text: &str, message: &str, times: usize) -> Arc<Rule> {
        self.rule(Trouble::Error(message.into()), text, times)
    }

    pub(super) fn delay(&self, text: &str, seconds: f64) -> Arc<Rule> {
        self.rule(Trouble::Late(Duration::from_secs_f64(seconds)), text, 1)
    }

    fn rule(&self, trouble: Trouble, text: &str, times: usize) -> Arc<Rule> {
        let (hits, arrived) = (AtomicUsize::new(0), AtomicBool::new(false));
        let rule = Arc::new(Rule { trouble, text: text.into(), times, hits, arrived });
        lock(&self.state.rules).push(rule.clone());
        rule
    }

    /// Redis cannot be reached until [`Self::restore`].
    pub(super) fn break_down(&self) {
        *lock(&self.state.target) = SocketAddr::from((Ipv4Addr::LOCALHOST, 1)); // nobody listens there
        self.state.cut();
    }

    pub(super) fn restore(&self) {
        *lock(&self.state.target) = self.redis;
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.state.closed.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.address);
        self.state.cut();
    }
}

impl State {
    fn cut(&self) {
        for end in lock(&self.links).drain(..) {
            let _ = end.shutdown(Shutdown::Both);
        }
    }

    fn link(self: &Arc<Self>, client: TcpStream) {
        let target = *lock(&self.target);
        let Ok(redis) = TcpStream::connect(target) else { return };
        for end in [&client, &redis] {
            end.set_nodelay(true).unwrap();
            lock(&self.links).push(end.try_clone().unwrap());
        }
        let loses_next = Arc::new(AtomicBool::new(false));
        for is_request in [true, false] {
            let (state, loses_next) = (self.clone(), loses_next.clone());
            let (client, redis) = (client.try_clone().unwrap(), redis.try_clone().unwrap());
            std::thread::spawn(move || {
                let _ = if is_request {
                    state.requests(&client, &redis, &loses_next)
                } else {
                    replies(&client, &redis, &loses_next)
                };
                for end in [client, redis] {
                    let _ = end.shutdown(Shutdown::Both);
                }
            });
        }
    }

    fn requests(&self, mut client: &TcpStream, mut redis: &TcpStream, loses_next: &AtomicBool) -> std::io::Result<()> {
        let mut chunk = vec![0; 1 << 20];
        loop {
            let length = client.read(&mut chunk)?;
            if length == 0 {
                return Ok(());
            }
            let request = &chunk[..length];
            let Some(rule) = self.rule_for(request) else {
                redis.write_all(request)?;
                continue;
            };
            match &rule.trouble {
                Trouble::Request => return Ok(()),
                Trouble::Reply => {
                    loses_next.store(true, Ordering::SeqCst);
                    redis.write_all(request)?;
                }
                Trouble::Error(message) => client.write_all(format!("-{message}\r\n").as_bytes())?,
                Trouble::Late(time) => {
                    let (time, request, target, rule) = (*time, request.to_vec(), *lock(&self.target), rule.clone());
                    std::thread::spawn(move || {
                        std::thread::sleep(time);
                        let mut redis = TcpStream::connect(target).unwrap();
                        redis.write_all(&request).unwrap();
                        assert!(redis.read(&mut [0; 1024]).unwrap() > 0);
                        rule.arrived.store(true, Ordering::SeqCst);
                    });
                    return Ok(());
                }
            }
        }
    }

    fn rule_for(&self, request: &[u8]) -> Option<Arc<Rule>> {
        let contains = |text: &[u8]| request.windows(text.len()).any(|part| part == text);
        let rules = lock(&self.rules);
        let rule = rules.iter().find(|rule| rule.hits() < rule.times && contains(&rule.text))?;
        rule.hits.fetch_add(1, Ordering::SeqCst);
        Some(rule.clone())
    }
}

fn replies(mut client: &TcpStream, mut redis: &TcpStream, loses_next: &AtomicBool) -> std::io::Result<()> {
    let mut chunk = vec![0; 1 << 20];
    loop {
        let length = redis.read(&mut chunk)?;
        if length == 0 || loses_next.load(Ordering::SeqCst) {
            return Ok(());
        }
        client.write_all(&chunk[..length])?;
    }
}

// This library

/// A Redis, and what the configurations of [`Self::config`] tell about it.
pub(super) struct Setup {
    pub redis: Redis,
    lines: Arc<Mutex<Vec<String>>>,
    events: Arc<Mutex<Vec<Notification>>>,
}

impl Setup {
    pub(super) fn new() -> Self {
        Self { redis: Redis::start(), lines: Arc::default(), events: Arc::default() }
    }

    pub(super) fn config(&self) -> Config {
        self.config_at(&self.redis.url(0))
    }

    pub(super) fn config_at(&self, url: &str) -> Config {
        let (lines, events) = (self.lines.clone(), self.events.clone());
        Config::new(url)
            .concurrency(1)
            .poll_interval(Duration::from_millis(50))
            .shutdown_timeout(Duration::from_secs(5))
            .logger(move |level, message| lock(&lines).push(format!("{level:?} {message}")))
            .subscribe(move |event| lock(&events).push(event.clone()))
    }

    pub(super) fn client(&self) -> Client {
        Client::connect(self.config()).unwrap()
    }

    /// The messages that contain this text.
    pub(super) fn logged(&self, text: &str) -> usize {
        lock(&self.lines).iter().filter(|line| line.contains(text)).count()
    }

    pub(super) fn lines(&self) -> Vec<String> {
        lock(&self.lines).clone()
    }

    pub(super) fn events(&self, event: Event) -> Vec<Notification> {
        lock(&self.events).iter().filter(|notification| notification.event == event).cloned().collect()
    }

    pub(super) fn all_events(&self) -> Vec<(&'static str, String)> {
        lock(&self.events).iter().map(|event| (event.event.name(), event.job_id.clone())).collect()
    }

    pub(super) fn forget(&self) {
        lock(&self.events).clear();
        lock(&self.lines).clear();
    }

    /// The first one is the oldest one.
    pub(super) fn push<W: Word>(&self, entries: impl IntoIterator<Item = W>) {
        for entry in entries {
            call!(self.redis, "LPUSH", DEFAULT, entry);
        }
    }

    pub(super) fn quarantined(&self) -> Vec<(Vec<u8>, String)> {
        let entries = self.client().catalog().unwrap().quarantined().unwrap();
        let mut entries: Vec<_> = entries.iter().map(|entry| (entry.raw().to_vec(), entry.reason())).collect();
        entries.sort();
        entries
    }

    /// What this library writes while a job is taken: the claimed lists and the claims.
    pub(super) fn claims(&self) -> Vec<String> {
        self.redis.keys("*claim*")
    }
}

pub(super) fn sorted<T: Ord>(items: impl IntoIterator<Item = T>) -> Vec<T> {
    let mut items: Vec<T> = items.into_iter().collect();
    items.sort();
    items
}

pub(super) fn registry() -> Registry {
    Registry::new().register::<Counted>().register::<Odd>()
}

/// The parts of a server that no [`Conductor`] runs.
pub(super) fn shared(config: Config, change: impl FnOnce(&mut Shared)) -> Arc<Shared> {
    let (routes, channels) = (Arc::new(Routes::new(&config)), config.channels.clone());
    let mut shared = Shared::new(Arc::new(config), routes, "redis", channels, Arc::new(registry())).unwrap();
    change(&mut shared);
    Arc::new(shared)
}

/// The connection of this configuration.
pub(super) fn backend(config: &Config) -> RedisBackend {
    RedisBackend::connect(config, &config.url).unwrap()
}

pub(super) fn job(id: &str) -> String {
    format!(r#"{{"id":"{id}","task":"Counted","arguments":[{{"key":"{id}"}}],"channel":"default"}}"#)
}

/// A worker that only takes jobs.
pub(super) struct Taker {
    pub claims: Claims,
}

impl Taker {
    pub(super) fn new(config: Config) -> Self {
        Self::called(config, WORKER)
    }

    pub(super) fn called(config: Config, identity: &str) -> Self {
        Self::on(&shared(config, |shared| shared.identity = identity.into()), 0)
    }

    pub(super) fn on(shared: &Arc<Shared>, worker: usize) -> Self {
        Self { claims: Claims::new(shared.clone(), worker) }
    }

    pub(super) fn next(&mut self) -> Option<Record> {
        self.claims.next(&mut |_, _| {}).unwrap()
    }

    /// Returns false if the claim belonged to someone else.
    pub(super) fn complete(&mut self, record: Record) -> bool {
        let mut outcome = Vec::new();
        self.claims.defer_ack(record, &mut |_, acknowledged| outcome.push(acknowledged));
        self.claims.flush(&mut |_, acknowledged| outcome.push(acknowledged)).unwrap();
        assert_eq!(outcome.len(), 1);
        outcome[0]
    }

    /// The ids of the jobs that some calls give, each one completed at once.
    pub(super) fn take(&mut self, calls: usize) -> Vec<String> {
        let mut ids = Vec::new();
        for _ in 0..calls {
            if let Some(record) = self.next() {
                ids.push(record.job.id());
                assert!(self.complete(record));
            }
        }
        ids
    }

    /// Completes all jobs that can be taken.
    pub(super) fn take_all(&mut self, redis: &Redis) -> Vec<String> {
        let mut ids = Vec::new();
        loop {
            let before = redis.count("LLEN", DEFAULT);
            let taken = self.take(1);
            if taken.is_empty() && redis.count("LLEN", DEFAULT) == before {
                return ids;
            }
            ids.extend(taken);
        }
    }
}

/// Runs a server until this is true. Returns whether it has ended well.
pub(super) fn serve_until(config: Config, what: &str, done: impl FnMut() -> bool) -> bool {
    let conductor = Conductor::start(Client::connect(config).unwrap(), registry()).unwrap();
    wait_for(what, done);
    conductor.stop()
}

/// Runs one part of a server during this work.
fn with_part(shared: &Arc<Shared>, part: impl FnOnce() + Send, work: impl FnOnce()) {
    std::thread::scope(|scope| {
        scope.spawn(part);
        // Without the stop, a test that fails would wait for the part for ever.
        let done = catch_unwind(AssertUnwindSafe(work));
        shared.stop.set();
        if let Err(panic) = done {
            resume_unwind(panic);
        }
    });
}

pub(super) fn with_scheduler(shared: &Arc<Shared>, work: impl FnOnce()) {
    with_part(shared, || Scheduler::new(shared.clone()).run(), work);
}

/// Runs one worker, until this is true.
pub(super) fn run_engine(config: Config, what: &str, done: impl FnMut() -> bool) {
    let shared = shared(config, |shared| shared.identity = WORKER.into());
    shared.begin.set();
    with_part(&shared, || engine::run(&shared, 0), || wait_for(what, done));
}

// Tasks

type Hook = Box<dyn FnOnce() + Send>;

static HOOKS: Mutex<Option<HashMap<String, Hook>>> = Mutex::new(None);

/// Runs this while the task with this key runs for the first time.
pub(super) fn during(key: &str, hook: impl FnOnce() + Send + 'static) {
    lock(&HOOKS).get_or_insert_default().insert(key.into(), Box::new(hook));
}

/// Adds a rule while the task with this key runs: it concerns what comes after this job.
pub(super) fn rule_during(key: &str, rule: impl FnOnce() -> Arc<Rule> + Send + 'static) -> Arc<Mutex<Option<Arc<Rule>>>> {
    let added = Arc::new(Mutex::new(None));
    let place = added.clone();
    during(key, move || *lock(&place) = Some(rule()));
    added
}

static RUNS: Mutex<Option<HashMap<String, u32>>> = Mutex::new(None);

/// How many times the tasks with this key have run.
pub(super) fn runs(key: &str) -> u32 {
    lock(&RUNS).as_ref().and_then(|runs| runs.get(key).copied()).unwrap_or(0)
}

/// A key that no other test has.
pub(super) fn unique(name: &str) -> String {
    format!("{name}-{}", &crate::redis::token()[..12])
}

#[derive(Clone, Copy, Default, Serialize, Deserialize, PartialEq)]
pub(super) enum What {
    #[default]
    Nothing,
    Fail,
    /// Only the first time.
    FailOnce,
    Panic,
    /// For this time in milliseconds...
    Wait(u64),
    /// ... or until the stop interrupts it, which is an error then...
    WaitOrFail(u64),
    /// ... or until it interrupts it, which is none.
    WaitOrEnd(u64),
}

impl What {
    pub(super) fn act(self, key: &str, run: u32, context: &Context) -> Result<(), TaskError> {
        let begun = Instant::now();
        let wait = |milliseconds: u64| {
            while begun.elapsed() < Duration::from_millis(milliseconds) && !context.interrupted() {
                std::thread::sleep(Duration::from_millis(5));
            }
            context.interrupted()
        };
        match self {
            What::Nothing => Ok(()),
            What::Fail => Err(format!("failure of {key}").into()),
            What::FailOnce if run == 1 => Err("boom".into()),
            What::FailOnce => Ok(()),
            What::Panic => panic!("{key} has panicked"),
            What::Wait(milliseconds) => {
                std::thread::sleep(Duration::from_millis(milliseconds));
                Ok(())
            }
            What::WaitOrFail(milliseconds) if wait(milliseconds) => Err("interrupted".into()),
            What::WaitOrFail(_) => Ok(()),
            What::WaitOrEnd(milliseconds) => {
                wait(milliseconds);
                Ok(())
            }
        }
    }
}

/// Counts its runs under its key, in this process.
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Counted {
    pub key: String,
    #[serde(default)]
    pub what: What,
}

impl Counted {
    pub(super) fn new(key: &str) -> Self {
        Self { key: key.into(), what: What::Nothing }
    }

    pub(super) fn that(key: &str, what: What) -> Self {
        Self { key: key.into(), what }
    }
}

impl Task for Counted {
    const NAME: &'static str = "Counted";

    fn options() -> TaskOptions {
        TaskOptions::default().max_failures(3)
    }

    fn retry_delay(_failures: u32, _error: &TaskError, _envelope: &Envelope) -> Option<RetryDecision> {
        Some(RetryDecision::Delay(0.05))
    }

    fn execute_task(self, context: &Context) -> Result<(), TaskError> {
        let run = {
            let mut runs = lock(&RUNS);
            let run = runs.get_or_insert_default().entry(self.key.clone()).or_default();
            *run += 1;
            *run
        };
        let hook = lock(&HOOKS).as_mut().and_then(|hooks| hooks.remove(&self.key));
        if let Some(hook) = hook {
            hook();
        }
        self.what.act(&self.key, run, context)
    }
}

/// An error that says nothing, and callbacks that fail.
#[derive(Serialize, Deserialize)]
pub(super) struct Odd {
    /// What `retry_delay` does: `panic`, `nan`, `drop` or `archive`.
    pub delay: String,
}

#[derive(Debug)]
struct Unreadable;

impl std::error::Error for Unreadable {}

impl Drop for Unreadable {
    fn drop(&mut self) {
        panic!("no end for the error");
    }
}

impl std::fmt::Display for Unreadable {
    fn fmt(&self, _formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        panic!("no message")
    }
}

impl Task for Odd {
    const NAME: &'static str = "Odd";

    fn options() -> TaskOptions {
        TaskOptions::default().max_failures(1)
    }

    fn retry_delay(_failures: u32, _error: &TaskError, envelope: &Envelope) -> Option<RetryDecision> {
        match envelope.arguments[0]["delay"].as_str().unwrap() {
            "nan" => Some(RetryDecision::Delay(f64::NAN)),
            "drop" => Some(RetryDecision::Drop),
            "archive" => Some(RetryDecision::Archive),
            _ => panic!("no delay"),
        }
    }

    fn after_final_failure(envelope: &Envelope, _error: &TaskError) {
        let key = format!("final {}", envelope.id);
        *lock(&RUNS).get_or_insert_default().entry(key).or_default() += 1;
        panic!("no end");
    }

    fn execute_task(self, _context: &Context) -> Result<(), TaskError> {
        Err(Box::new(Unreadable))
    }
}

pub(super) fn publish(client: &Client, key: &str, what: What) -> String {
    Counted::that(key, what).enqueue(client).unwrap().id
}

pub(super) fn plan(redis: &Redis, raw: impl Word, at: f64) {
    call!(redis, "ZADD", keyspace::PLANNED, at, raw);
}

pub(super) fn later(seconds: u64) -> SubmitOptions {
    SubmitOptions::default().delay(Duration::from_secs(seconds))
}

/// A beat of this server from some seconds ago, by the clock of Redis. The clock of its host is late by `late` seconds.
pub(super) fn write_beat(redis: &Redis, identity: &str, silence: f64, late: f64) {
    let key = keyspace::node(identity);
    call!(redis, "HSET", key, "beat", crate::envelope::now_secs() - silence - late);
    call!(redis, "PEXPIRE", key, ((60.0 - silence) * 1000.0).round());
}

/// For a scheduler that runs without its heartbeat.
pub(super) fn write_lasting_beat(redis: &Redis, identity: &str) {
    write_beat(redis, identity, -3600.0, 0.0);
}
