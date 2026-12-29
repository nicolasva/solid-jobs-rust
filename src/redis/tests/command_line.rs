//! The server as a program: its options, the signals that it gets, and its exit status.

use super::support::*;
use crate::redis::keyspace;
use crate::{cli, Client, Config, Context, Registry, Task, TaskError};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::io::Write;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, ExitStatus, Stdio};
use std::time::{Duration, Instant};

/// Tells the program below what it is, with its arguments.
const ROLE: &str = "SOLID_JOBS_TEST_ROLE";
const ARGUMENTS: &str = "SOLID_JOBS_TEST_ARGUMENTS";

/// Writes a line to a file: the program is another process than its test.
#[derive(Serialize, Deserialize)]
struct Marked {
    file: PathBuf,
    line: String,
    what: What,
    /// It ends its process, after another job has started there. That one has a second to do it.
    #[serde(default)]
    deadly: bool,
}

impl Task for Marked {
    const NAME: &'static str = "Marked";

    fn execute_task(self, context: &Context) -> Result<(), TaskError> {
        std::fs::OpenOptions::new().append(true).open(&self.file)?.write_all(format!("{}\n", self.line).as_bytes())?;
        if self.deadly {
            let begun = Instant::now();
            let ours = || lines_of(&self.file).iter().filter(|line| **line == self.line).count();
            while lines_of(&self.file).len() < 2 * ours() && begun.elapsed() < Duration::from_secs(1) {
                sleep(0.01);
            }
            // SAFETY: no pointer is involved.
            unsafe { libc::raise(libc::SIGKILL) };
        }
        self.what.act(&self.line, 1, context)
    }
}

fn lines_of(file: &Path) -> Vec<String> {
    std::fs::read_to_string(file).unwrap().lines().map(str::to_string).collect()
}

/// Not a test: what [`Program::start`] runs, in a process of its own.
#[test]
fn program() {
    let Ok(role) = std::env::var(ROLE) else { return };
    let arguments: Vec<String> = serde_json::from_str(&std::env::var(ARGUMENTS).unwrap()).unwrap();
    if role == "fork" {
        return fork(&arguments[0]);
    }
    let status = cli::run_with(Config::default(), arguments, Registry::new().register::<Marked>());
    std::process::exit(if status == ExitCode::SUCCESS { 0 } else { 2 - i32::from(status == ExitCode::from(1)) });
}

struct Program {
    process: Child,
    directory: PathBuf,
}

impl Program {
    fn start<S: AsRef<str>>(arguments: &[S]) -> Self {
        Self::with_role("server", arguments, &[])
    }

    fn with_role<S: AsRef<str>>(role: &str, arguments: &[S], environment: &[(&str, &str)]) -> Self {
        let directory = std::env::temp_dir().join(unique("sj-program"));
        std::fs::create_dir(&directory).unwrap();
        let output = std::fs::File::create(directory.join("output")).unwrap();
        let arguments: Vec<&str> = arguments.iter().map(AsRef::as_ref).collect();
        let process = Command::new(std::env::current_exe().unwrap())
            .args(["redis::tests::command_line::program", "--exact", "--nocapture"])
            .env(ROLE, role)
            .env(ARGUMENTS, serde_json::to_string(&arguments).unwrap())
            .env("SOLID_JOBS_URL", "")
            .env("REDIS_URL", "")
            .env("SOLID_ENGINE_URL", "")
            .envs(environment.iter().copied())
            .stdin(Stdio::null())
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .process_group(0)
            .spawn()
            .unwrap();
        Self { process, directory }
    }

    fn output(&self) -> String {
        std::fs::read_to_string(self.directory.join("output")).unwrap()
    }

    fn send(&self, signal: i32) {
        // SAFETY: our own child, which has not been waited for.
        assert_eq!(unsafe { libc::kill(self.process.id() as i32, signal) }, 0);
    }

    /// Like systemd or Heroku: all its processes get the signal.
    fn send_to_all(&self, signal: i32) {
        for process in self.sidecars() {
            // SAFETY: a child of our child.
            unsafe { libc::kill(process, signal) };
        }
        self.send(signal);
    }

    fn sidecars(&self) -> Vec<i32> {
        let found = Command::new("pgrep").args(["-P", &self.process.id().to_string()]).output().unwrap();
        String::from_utf8(found.stdout).unwrap().split_whitespace().map(|process| process.parse().unwrap()).collect()
    }

    fn end(&mut self) -> ExitStatus {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = self.process.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "it does not end: {}", self.output());
            sleep(0.01);
        }
    }

    fn wait_for(&self, text: &str) {
        wait_for(text, || self.output().contains(text));
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// A Redis with the jobs of a program, and the file where they write.
struct Marks {
    setup: Setup,
    file: PathBuf,
}

impl Marks {
    fn new() -> Self {
        let file = std::env::temp_dir().join(unique("sj-marks"));
        std::fs::File::create(&file).unwrap();
        Self { setup: Setup::new(), file }
    }

    fn publish(&self, line: &str, what: What) -> String {
        Marked { file: self.file.clone(), line: line.into(), what, deadly: false }.enqueue(&self.setup.client()).unwrap().id
    }

    fn lines(&self) -> Vec<String> {
        lines_of(&self.file)
    }

    fn server(&self, options: &[&str]) -> Program {
        let url = self.setup.redis.url(0);
        Program::start(&[&["--url", &url, "--concurrency", "1", "--shutdown-timeout", "10"], options].concat())
    }

    fn processed(&self) -> i64 {
        call!(self.setup.redis, "GET", keyspace::PROCESSED).int().unwrap_or(0)
    }

    /// Its claims, its beat and what a console has sent to it.
    fn node_keys(&self) -> Vec<String> {
        self.setup.redis.keys("solid_jobs:node:*")
    }
}

impl Drop for Marks {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.file);
    }
}

#[test]
fn a_signal_ends_the_server_after_its_job() {
    for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
        let marks = Marks::new();
        marks.publish("last", What::Wait(500));
        let mut program = marks.server(&[]);
        wait_for("the job", || marks.lines() == ["last"]);
        program.send_to_all(signal);
        assert_eq!(program.end().code(), Some(0), "{}", program.output());
        assert_eq!((marks.processed(), marks.node_keys()), (1, vec![]), "the job would run again");
        assert!(program.output().contains("started: channels default (redis)"), "{}", program.output());
    }
}

#[test]
fn a_second_signal_does_not_cut_the_job_in_progress() {
    for signals in [[libc::SIGINT, libc::SIGTERM], [libc::SIGTERM, libc::SIGINT], [libc::SIGINT; 2]] {
        let marks = Marks::new();
        marks.publish("last", What::Wait(1_200));
        let mut program = marks.server(&[]);
        wait_for("the job", || marks.lines() == ["last"]);
        for signal in signals {
            program.send_to_all(signal);
            sleep(0.3);
        }
        assert_eq!(program.end().code(), Some(0), "{}", program.output());
        assert_eq!((marks.processed(), marks.node_keys()), (1, vec![]), "the job would run again");
    }
}

#[test]
fn a_signal_during_the_start_cuts_no_job() {
    let marks = Marks::new();
    marks.publish("early", What::Wait(300));
    let mut program = marks.server(&[]);
    wait_for("the start of its sidecar", || !program.sidecars().is_empty());
    program.send_to_all(libc::SIGTERM);
    assert_eq!(program.end().code(), Some(0), "{}", program.output());
    let (ran, waiting) = (marks.lines().len() as i64, marks.setup.redis.count("LLEN", DEFAULT));
    assert_eq!((ran + waiting, marks.processed(), marks.node_keys()), (1, ran, vec![]));
}

#[test]
fn the_exit_status_tells_whether_all_jobs_have_ended() {
    for (what, status, waiting) in [(What::WaitOrFail(40_000), 0, 1), (What::Wait(40_000), 1, 0)] {
        let marks = Marks::new();
        let id = marks.publish("long", what);
        let mut program = marks.server(&["--shutdown-timeout", "0.2"]);
        wait_for("the job", || marks.lines() == ["long"]);
        let begun = Instant::now();
        program.send(libc::SIGTERM);
        assert_eq!(program.end().code(), Some(status), "{}", program.output());
        assert!(begun.elapsed() < Duration::from_secs(5), "{:?}", begun.elapsed());
        assert_eq!(marks.setup.redis.count("LLEN", DEFAULT), waiting);
        if status == 1 {
            // Its claim is still in Redis: once it has missed its beats, another server gives the job back.
            let identity = marks.setup.client().catalog().unwrap().nodes().unwrap().remove(0).identity;
            write_beat(&marks.setup.redis, &identity, 16.0, 0.0);
            let mut other = marks.server(&["--channel", "other"]);
            wait_for("the job in its channel", || marks.setup.redis.ids(DEFAULT) == [id.clone()]);
            other.send(libc::SIGTERM);
            assert_eq!(other.end().code(), Some(0));
        }
    }
}

#[test]
fn a_killed_server_leaves_no_process_behind_and_its_job_runs_elsewhere() {
    let marks = Marks::new();
    marks.publish("cut", What::Wait(700));
    let mut program = marks.server(&[]);
    wait_for("the job", || marks.lines() == ["cut"]);
    let sidecars = program.sidecars();
    assert_eq!(sidecars.len(), 1);
    program.send(libc::SIGKILL);
    program.end();
    // SAFETY: signal 0 only asks whether the process exists.
    wait_for("the end of its sidecar", || unsafe { libc::kill(sidecars[0], 0) } != 0);
    let identity = marks.setup.client().catalog().unwrap().nodes().unwrap().remove(0).identity;
    write_beat(&marks.setup.redis, &identity, 16.0, 0.0);
    let mut other = marks.server(&[]);
    wait_for("its second run", || marks.processed() == 1 || marks.lines().len() == 2);
    other.send(libc::SIGTERM);
    assert_eq!(other.end().code(), Some(0), "{}", other.output());
    assert_eq!((marks.lines(), marks.processed()), (vec!["cut".to_string(), "cut".into()], 1));
}

#[test]
fn a_job_that_kills_its_server_is_abandoned_and_the_others_end() {
    let marks = Marks::new();
    let long = marks.publish("long", What::Wait(3_000));
    let deadly = Marked { file: marks.file.clone(), line: "deadly".into(), what: What::Nothing, deadly: true };
    let deadly = deadly.enqueue(&marks.setup.client()).unwrap().id;
    let redis = &marks.setup.redis;
    let is_empty = || redis.count("LLEN", DEFAULT) == 0 && marks.setup.claims().is_empty();
    let is_done = || redis.count("ZCARD", keyspace::DISCARDED) == 1 && is_empty();
    let mut deaths = 0;
    loop {
        let mut program = marks.server(&["--concurrency", "2"]);
        wait_for("its end", || is_done() || program.process.try_wait().unwrap().is_some());
        if program.process.try_wait().unwrap().is_none() {
            program.send(libc::SIGTERM);
            assert_eq!(program.end().code(), Some(0), "{}", program.output());
            break;
        }
        assert_eq!(program.end().signal(), Some(libc::SIGKILL), "{}", program.output());
        deaths += 1;
        assert!(deaths < 6, "{:?}", marks.lines());
        for node in marks.setup.client().catalog().unwrap().nodes().unwrap() {
            write_beat(redis, &node.identity, 16.0, 0.0);
        }
    }
    let abandoned = &redis.members(keyspace::DISCARDED)[0];
    assert_eq!((deaths, &abandoned["id"], &abandoned["crash_count"]), (4, &json!(deadly), &json!(4)));
    let runs = |name: &str| marks.lines().iter().filter(|line| *line == name).count();
    assert_eq!((runs("deadly"), runs("long")), (4, 4));
    assert_eq!(redis.keys("solid_jobs:node:*:*:*:*"), [""; 0], "only the last beats are there");
    assert_eq!(call!(redis, "HVALS", keyspace::crashes(&long)).texts().unwrap(), ["2", "2", "2"], "they ran together three times");
}

#[test]
fn the_server_can_be_paused_and_shows_what_it_does() {
    let marks = Marks::new();
    let id = marks.publish("slow", What::Wait(800));
    let mut program = marks.server(&[]);
    wait_for("the job", || marks.lines() == ["slow"]);
    program.send(libc::SIGTTIN);
    program.wait_for(&format!("processed 0, failed 0, runs {id} (channel default) for "));
    program.send(libc::SIGTSTP);
    program.wait_for("takes no more jobs");
    wait_for("its end", || marks.setup.claims().is_empty());
    marks.publish("waits", What::Nothing);
    sleep(0.5);
    assert_eq!(marks.lines(), ["slow"]);
    program.send(libc::SIGTTIN);
    program.wait_for("processed 1, failed 0, paused");
    program.send(libc::SIGTERM);
    assert_eq!(program.end().code(), Some(0), "{}", program.output());
}

#[test]
fn the_server_obeys_the_signals_that_a_console_sends_through_redis() {
    let marks = Marks::new();
    let mut program = marks.server(&[]);
    program.wait_for("started");
    let node = marks.setup.client().catalog().unwrap().nodes().unwrap().remove(0);
    assert_eq!(node.pid, program.process.id());
    node.pause().unwrap();
    program.wait_for("takes no more jobs");
    call!(marks.setup.redis, "LPUSH", keyspace::node_signals(&node.identity), "TTIN");
    program.wait_for("processed 0, failed 0, paused");
    node.shutdown().unwrap();
    assert_eq!(program.end().code(), Some(0), "{}", program.output());
    assert_eq!(marks.node_keys(), [""; 0]);
}

#[test]
fn a_program_that_cannot_start_says_why() {
    let setup = Setup::new();
    let (here, there) = (setup.redis.url(0), setup.redis.url(1));
    for (arguments, status, reason) in [
        (vec!["--unknown"], 2, "unknown option: --unknown"),
        (vec![], 2, "missing --url or SOLID_JOBS_URL"),
        (vec!["--url", "redis://"], 2, "has no host"),
        (vec!["--url", "redis://127.0.0.1:1/0"], 1, "solid-jobs: Redis: "),
        (vec!["--url", "tcp://127.0.0.1:1"], 1, "solid-jobs: io error"),
    ] {
        let mut program = Program::start(&arguments);
        assert_eq!(program.end().code(), Some(status), "{arguments:?}: {}", program.output());
        assert!(program.output().contains(reason), "{arguments:?}: {}", program.output());
    }
    let mut program = Program::with_role("server", &["--channel", "mail", "--channel", "default"], &[("REDIS_URL", &here)]);
    program.wait_for("started: channels mail (redis), default (redis)");
    program.send(libc::SIGTERM);
    assert_eq!(program.end().code(), Some(0));
    drop(there);
}

/// `daemonize`, or a server that forks its workers after a first publication.
#[test]
fn a_forked_process_has_its_own_connections_and_leaves_the_sidecar_to_its_parent() {
    let setup = Setup::new();
    let mut program = Program::with_role("fork", &[setup.redis.url(0)], &[]);
    let status = program.end();
    assert!(status.success(), "{}", program.output());
}

fn fork(url: &str) {
    let client = Client::connect(Config::new(url)).unwrap();
    let pool = client.routes.as_ref().unwrap().redis("redis").unwrap().pool().clone();
    // Each connection to the sidecar has its own one to Redis.
    let connection = || pool.call(crate::redis::value::command!("CLIENT", "ID")).unwrap().number().unwrap();
    let of_the_parent = connection();
    assert_eq!(connection(), of_the_parent, "a connection serves again");
    // SAFETY: the other thread of this process only waits for this one.
    let child = unsafe { libc::fork() };
    if child == 0 {
        let status = i32::from(connection() == of_the_parent);
        drop(client);
        std::process::exit(status); // with the functions that a program runs at its end
    }
    let mut status = 0;
    // SAFETY: a valid pointer to an integer, and our own child.
    assert_eq!(unsafe { libc::waitpid(child, &mut status, 0) }, child);
    assert_eq!(status, 0, "the child has used a connection of its parent");
    assert!(pool.sidecar().socket().exists(), "the child has removed the socket of its parent");
    assert_eq!(connection(), of_the_parent);
}
