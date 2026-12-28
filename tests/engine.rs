use serde::{Deserialize, Serialize};
use solid_engine_core::config::Config as EngineConfig;
use solid_engine_server::Server;
use solid_jobs::backend::JobState;
use solid_jobs::{Client, Conductor, Config, Context, Registry, RetryDecision, Task, TaskError, TaskOptions};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

fn start_engine() -> (Server, String) {
    start_engine_with(EngineConfig::default())
}

fn start_engine_with(mut cfg: EngineConfig) -> (Server, String) {
    cfg.server.tcp_addr = Some("127.0.0.1:0".into());
    let server = Server::start(cfg).unwrap();
    let url = format!("tcp://{}", server.tcp_addr().unwrap());
    (server, url)
}

fn config(url: &str) -> Config {
    Config::new(url).concurrency(2).idle_sleep(Duration::from_millis(5)).retry_delays(0.01, 0.02)
}

fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[derive(Serialize, Deserialize)]
struct Ok1 {
    n: u32,
}
static OK_RUNS: AtomicUsize = AtomicUsize::new(0);
impl Task for Ok1 {
    const NAME: &'static str = "Ok1";
    fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> {
        OK_RUNS.fetch_add(self.n as usize, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn enqueued_tasks_are_executed_and_acknowledged() {
    let (_server, url) = start_engine();
    let client = Client::connect(config(&url)).unwrap();
    let conductor = Conductor::start(client.clone(), Registry::new().register::<Ok1>()).unwrap();
    let ids: Vec<_> = (1..=5).map(|n| Ok1 { n }.enqueue(&client).unwrap().id).collect();
    wait_until("5 executions", || OK_RUNS.load(Ordering::SeqCst) == 15);
    wait_until("completion", || ids.iter().all(|id| client.get_job(id).map(|j| j.state == JobState::Completed).unwrap_or(false)));
    assert!(conductor.stop());
}

#[derive(Serialize, Deserialize)]
struct Flaky;
static FLAKY_RUNS: AtomicUsize = AtomicUsize::new(0);
static FLAKY_FINAL: AtomicUsize = AtomicUsize::new(0);
impl Task for Flaky {
    const NAME: &'static str = "Flaky";
    fn options() -> TaskOptions {
        TaskOptions::default().max_failures(2)
    }
    fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> {
        FLAKY_RUNS.fetch_add(1, Ordering::SeqCst);
        Err("boom".into())
    }
    fn after_final_failure(_e: &solid_jobs::Envelope, _err: &TaskError) {
        FLAKY_FINAL.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn failing_task_is_retried_then_dead_with_one_final_callback() {
    let (_server, url) = start_engine();
    let client = Client::connect(config(&url)).unwrap();
    let conductor = Conductor::start(client.clone(), Registry::new().register::<Flaky>()).unwrap();
    let id = Flaky.enqueue(&client).unwrap().id;
    wait_until("dead state", || client.get_job(&id).map(|j| j.state == JobState::Dead).unwrap_or(false));
    assert_eq!(FLAKY_RUNS.load(Ordering::SeqCst), 3);
    assert_eq!(FLAKY_FINAL.load(Ordering::SeqCst), 1);
    assert!(conductor.stop());
}

#[derive(Serialize, Deserialize)]
struct Panicky;
static PANIC_RUNS: AtomicUsize = AtomicUsize::new(0);
impl Task for Panicky {
    const NAME: &'static str = "Panicky";
    fn options() -> TaskOptions {
        TaskOptions::default().max_failures(0)
    }
    fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> {
        PANIC_RUNS.fetch_add(1, Ordering::SeqCst);
        panic!("kaboom")
    }
    fn retry_delay(_n: u32, _e: &TaskError, _env: &solid_jobs::Envelope) -> Option<RetryDecision> {
        Some(RetryDecision::Drop)
    }
}

#[derive(Serialize, Deserialize)]
struct AfterPanic;
static AFTER_PANIC_RUNS: AtomicUsize = AtomicUsize::new(0);
impl Task for AfterPanic {
    const NAME: &'static str = "AfterPanic";
    fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> {
        AFTER_PANIC_RUNS.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn panics_are_failures_and_worker_survives() {
    let (_server, url) = start_engine();
    let client = Client::connect(config(&url)).unwrap();
    let registry = Registry::new().register::<Panicky>().register::<AfterPanic>();
    let conductor = Conductor::start(client.clone(), registry).unwrap();
    let id = Panicky.enqueue(&client).unwrap().id;
    wait_until("dead state", || client.get_job(&id).map(|j| j.state == JobState::Dead).unwrap_or(false));
    assert_eq!(PANIC_RUNS.load(Ordering::SeqCst), 1);
    AfterPanic.enqueue(&client).unwrap();
    wait_until("worker still alive", || AFTER_PANIC_RUNS.load(Ordering::SeqCst) == 1);
    assert!(conductor.stop());
}

#[derive(Serialize, Deserialize)]
struct Later;
static LATER_RUNS: AtomicUsize = AtomicUsize::new(0);
impl Task for Later {
    const NAME: &'static str = "Later";
    fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> {
        LATER_RUNS.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn delayed_tasks_wait_for_their_time() {
    let (_server, url) = start_engine();
    let client = Client::connect(config(&url)).unwrap();
    let conductor = Conductor::start(client.clone(), Registry::new().register::<Later>()).unwrap();
    let started = Instant::now();
    Later.enqueue_after(&client, Duration::from_millis(600)).unwrap();
    std::thread::sleep(Duration::from_millis(250));
    assert_eq!(LATER_RUNS.load(Ordering::SeqCst), 0);
    wait_until("delayed run", || LATER_RUNS.load(Ordering::SeqCst) == 1);
    assert!(started.elapsed() >= Duration::from_millis(550));
    assert!(conductor.stop());
}

#[derive(Serialize, Deserialize)]
struct Slow;
static SLOW_STARTED: AtomicUsize = AtomicUsize::new(0);
static SLOW_DONE: AtomicUsize = AtomicUsize::new(0);
impl Task for Slow {
    const NAME: &'static str = "Slow";
    fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> {
        SLOW_STARTED.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(400));
        SLOW_DONE.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn graceful_stop_lets_running_tasks_finish() {
    let (_server, url) = start_engine();
    let client = Client::connect(config(&url).shutdown_timeout(Duration::from_secs(5))).unwrap();
    let conductor = Conductor::start(client.clone(), Registry::new().register::<Slow>()).unwrap();
    let id = Slow.enqueue(&client).unwrap().id;
    wait_until("task start", || SLOW_STARTED.load(Ordering::SeqCst) == 1);
    assert!(conductor.stop());
    assert_eq!(SLOW_DONE.load(Ordering::SeqCst), 1);
    assert_eq!(client.get_job(&id).unwrap().state, JobState::Completed);
}

#[derive(Serialize, Deserialize)]
struct Counted {
    n: u32,
}
static COUNTED_RUNS: AtomicUsize = AtomicUsize::new(0);
impl Task for Counted {
    const NAME: &'static str = "Counted";
    fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> {
        COUNTED_RUNS.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn prefetch_runs_each_job_once_and_acknowledges_all() {
    let (_server, url) = start_engine();
    let client = Client::connect(config(&url).concurrency(4).prefetch(50)).unwrap();
    let conductor = Conductor::start(client.clone(), Registry::new().register::<Counted>()).unwrap();
    for n in 0..300 {
        Counted { n }.enqueue(&client).unwrap();
    }
    wait_until("300 executions", || COUNTED_RUNS.load(Ordering::SeqCst) >= 300);
    wait_until("all acknowledged", || client.stats(None).map(|s| s.completed == 300).unwrap_or(false));
    assert!(conductor.stop());
    assert_eq!(COUNTED_RUNS.load(Ordering::SeqCst), 300);
}

#[derive(Serialize, Deserialize)]
struct LeaseSlow;
static LEASE_SLOW_RUNS: AtomicUsize = AtomicUsize::new(0);
impl Task for LeaseSlow {
    const NAME: &'static str = "LeaseSlow";
    fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> {
        LEASE_SLOW_RUNS.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(300));
        Ok(())
    }
}

#[test]
fn prefetched_jobs_keep_their_lease_while_waiting() {
    let (_server, url) = start_engine();
    // 6 jobs x 300 ms on one worker: the last one waits ~1.5 s, longer than the 900 ms lease. A slow machine must not take
    // a third of the lease away by itself.
    let client = Client::connect(config(&url).concurrency(1).prefetch(6).lease_ms(900)).unwrap();
    let conductor = Conductor::start(client.clone(), Registry::new().register::<LeaseSlow>()).unwrap();
    for _ in 0..6 {
        LeaseSlow.enqueue(&client).unwrap();
    }
    wait_until("6 completions", || client.stats(None).map(|s| s.completed == 6).unwrap_or(false));
    assert!(conductor.stop());
    assert_eq!(LEASE_SLOW_RUNS.load(Ordering::SeqCst), 6, "a prefetched job was redelivered");
}

#[derive(Serialize, Deserialize)]
struct Brief;
impl Task for Brief {
    const NAME: &'static str = "Brief";
    fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> {
        Ok(())
    }
}

/// Lasts until its test lets it end.
#[derive(Serialize, Deserialize)]
struct Lasting {
    test: usize,
}
static LASTING_STARTED: [AtomicBool; 2] = [const { AtomicBool::new(false) }; 2];
static LASTING_MAY_END: [AtomicBool; 2] = [const { AtomicBool::new(false) }; 2];
impl Task for Lasting {
    const NAME: &'static str = "Lasting";
    fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> {
        LASTING_STARTED[self.test].store(true, Ordering::SeqCst);
        while !LASTING_MAY_END[self.test].load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    }
}

/// One worker that has claimed a brief job and a lasting one together, has done the first and runs the second.
fn brief_then_lasting(test: usize) -> (Server, Client, String, Conductor) {
    let mut cfg = EngineConfig::default();
    cfg.engine.shards = 1; // the jobs of one shard are claimed together
    let (server, url) = start_engine_with(cfg);
    let config = config(&url).concurrency(1).prefetch(10).shutdown_timeout(Duration::from_millis(100));
    let client = Client::connect(config).unwrap();
    let brief = Brief.enqueue(&client).unwrap().id;
    Lasting { test }.enqueue(&client).unwrap();
    let conductor = Conductor::start(client.clone(), Registry::new().register::<Brief>().register::<Lasting>()).unwrap();
    wait_until("the second job", || LASTING_STARTED[test].load(Ordering::SeqCst));
    (server, client, brief, conductor)
}

/// It would run a second time if the next one lasted longer than its lease.
#[test]
fn the_acknowledgement_of_a_job_does_not_wait_for_the_end_of_the_next_one() {
    let (_server, client, brief, conductor) = brief_then_lasting(0);
    wait_until("the end of the first job", || client.get_job(&brief).is_ok_and(|job| job.state == JobState::Completed));
    LASTING_MAY_END[0].store(true, Ordering::SeqCst);
    assert!(conductor.stop());
}

#[test]
fn a_stop_acknowledges_what_is_done_although_a_job_does_not_end() {
    let (_server, client, brief, conductor) = brief_then_lasting(1);
    assert!(!conductor.stop(), "the second job has ended");
    assert_eq!(client.get_job(&brief).unwrap().state, JobState::Completed);
    LASTING_MAY_END[1].store(true, Ordering::SeqCst);
}

#[derive(Serialize, Deserialize)]
struct Bulk;
static BULK_RUNS: AtomicUsize = AtomicUsize::new(0);
impl Task for Bulk {
    const NAME: &'static str = "Bulk";
    fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> {
        BULK_RUNS.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn enqueue_many_publishes_in_batches_and_runs_each_job_once() {
    let (_server, url) = start_engine();
    let client = Client::connect(config(&url)).unwrap();
    // 600 jobs span several PushBatch requests (256 per request at most).
    let tasks: Vec<Bulk> = (0..600).map(|_| Bulk).collect();
    let enqueued = Bulk::enqueue_many(&client, &tasks).unwrap();
    assert_eq!(enqueued.len(), 600);
    assert!(enqueued.iter().all(|e| !e.duplicate));
    assert_eq!(client.stats(None).unwrap().ready, 600);
    let conductor = Conductor::start(client.clone(), Registry::new().register::<Bulk>()).unwrap();
    wait_until("600 completions", || client.stats(None).map(|s| s.completed == 600).unwrap_or(false));
    assert!(conductor.stop());
    assert_eq!(BULK_RUNS.load(Ordering::SeqCst), 600);
}
