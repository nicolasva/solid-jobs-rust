//! What an application does in one job does not end the worker of the others, and a part of the server that fails starts again.

use serde::{Deserialize, Serialize};
use solid_jobs::backend::{Backend, Capability, Claim, JobInfo, JobState, MemoryBackend, NewJob, Pushed};
use solid_jobs::{Client, Conductor, Config, Context, Envelope, ExecuteInterceptor, Execution, Registry, Result};
use solid_jobs::{RetryDecision, Task, TaskError, TaskOptions};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A backend in memory with defects: a call whose name is in the list panics once.
struct Faulty {
    memory: MemoryBackend,
    faults: Mutex<Vec<&'static str>>,
    calls: Mutex<HashMap<&'static str, usize>>,
}

impl Faulty {
    fn new(lease_ms: u32, faults: &[&'static str]) -> Arc<Self> {
        let (memory, faults) = (MemoryBackend::new(lease_ms), Mutex::new(faults.to_vec()));
        Arc::new(Self { memory, faults, calls: Mutex::default() })
    }

    fn call(&self, name: &'static str) {
        *self.calls.lock().unwrap().entry(name).or_default() += 1;
        let mut faults = self.faults.lock().unwrap();
        let fault = faults.iter().position(|fault| *fault == name).map(|index| faults.remove(index));
        drop(faults);
        if let Some(name) = fault {
            panic!("a defect of {name}");
        }
    }

    fn calls(&self, name: &str) -> usize {
        self.calls.lock().unwrap().get(name).copied().unwrap_or(0)
    }
}

impl Backend for Faulty {
    fn push(&self, job: &NewJob) -> Result<Pushed> {
        self.memory.push(job)
    }

    fn claim(&self, channel: &str) -> Result<Option<Claim>> {
        self.call("claim");
        self.memory.claim(channel)
    }

    fn ack(&self, claim: &Claim) -> Result<()> {
        self.call("ack");
        self.memory.ack(claim)
    }

    fn retry(&self, claim: &Claim, delay: Option<Duration>) -> Result<()> {
        self.call("retry");
        self.memory.retry(claim, delay)
    }

    fn fail(&self, claim: &Claim) -> Result<()> {
        self.memory.fail(claim)
    }

    fn extend_lease(&self, claim: &Claim) -> Result<u64> {
        self.call("extend_lease");
        self.memory.extend_lease(claim)
    }

    fn get_job(&self, id: &str) -> Result<JobInfo> {
        self.memory.get_job(id)
    }

    fn lease_ms(&self) -> u32 {
        self.memory.lease_ms()
    }

    fn capabilities(&self) -> &'static [Capability] {
        self.memory.capabilities()
    }
}

/// Runs `what` for `key`, and notes it.
#[derive(Clone, Serialize, Deserialize)]
struct Odd {
    key: String,
    what: String,
}

static RUNS: Mutex<Vec<String>> = Mutex::new(Vec::new());
static FREE: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn runs(key: &str) -> usize {
    RUNS.lock().unwrap().iter().filter(|run| *run == key).count()
}

/// Lets the jobs `wait` of this key end.
fn free(key: &str) {
    FREE.lock().unwrap().push(key.into());
}

/// Its message cannot be read, or its end fails.
#[derive(Debug)]
struct Unreadable;
#[derive(Debug)]
struct Unending;

impl std::fmt::Display for Unreadable {
    fn fmt(&self, _: &mut std::fmt::Formatter) -> std::fmt::Result {
        panic!("no message")
    }
}
impl std::fmt::Display for Unending {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "unending")
    }
}
impl std::error::Error for Unreadable {}
impl std::error::Error for Unending {}
impl Drop for Unending {
    fn drop(&mut self) {
        panic!("no end")
    }
}

impl Task for Odd {
    const NAME: &'static str = "Odd";

    fn options() -> TaskOptions {
        TaskOptions::default().max_failures(3)
    }

    fn execute_task(self, _: &Context) -> std::result::Result<(), TaskError> {
        RUNS.lock().unwrap().push(self.key.clone());
        match self.what.as_str() {
            "nothing" => Ok(()),
            "wait" => {
                while !FREE.lock().unwrap().contains(&self.key) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Ok(())
            }
            "message" => Err(Box::new(Unreadable)),
            "end" => Err(Box::new(Unending)),
            what => Err(format!("failure of {what}").into()),
        }
    }

    fn retry_delay(_: u32, _: &TaskError, envelope: &Envelope) -> Option<RetryDecision> {
        match envelope.arguments[0]["what"].as_str()? {
            "retry_delay" => panic!("a defect of retry_delay"),
            "nan" => Some(RetryDecision::Delay(f64::NAN)),
            "infinite" => Some(RetryDecision::Delay(f64::INFINITY)),
            "negative" => Some(RetryDecision::Delay(-1.0)),
            "too long" => Some(RetryDecision::Delay(1e300)),
            "long" => Some(RetryDecision::Delay((u64::MAX - 2047) as f64)), // the longest one that is a `Duration`
            _ => Some(RetryDecision::Archive),
        }
    }
}

/// Panics around the jobs `interceptor`.
struct Interceptor;

impl ExecuteInterceptor for Interceptor {
    fn around(
        &self,
        execution: &Execution,
        next: &mut dyn FnMut() -> std::result::Result<(), TaskError>,
    ) -> std::result::Result<(), TaskError> {
        if execution.envelope.arguments[0]["what"] == "interceptor" {
            panic!("a defect of the interceptor");
        }
        next()
    }
}

/// What a server has said: its events (name, component, id of the job, message), and its log.
#[derive(Clone, Default)]
struct Said {
    events: Arc<Mutex<Vec<(&'static str, String, String)>>>,
    log: Arc<Mutex<Vec<String>>>,
}

impl Said {
    fn events(&self, name: &str) -> Vec<(String, String)> {
        let events = self.events.lock().unwrap();
        events.iter().filter(|event| event.0 == name).map(|(_, job, details)| (job.clone(), details.clone())).collect()
    }

    fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }
}

fn config(said: &Said) -> Config {
    let (events, log) = (said.events.clone(), said.log.clone());
    Config::new("memory://")
        .concurrency(1)
        .idle_sleep(Duration::from_millis(5))
        .retry_delays(1_000.0, 1_000.0)
        .use_execute_interceptor(Interceptor)
        .subscribe(move |event| {
            events.lock().unwrap().push((event.event.name(), event.job_id.clone(), format!("{event:?}")));
        })
        .logger(move |level, message| log.lock().unwrap().push(format!("{level:?} {message}")))
}

fn start(client: &Client) -> Conductor {
    Conductor::start(client.clone(), Registry::new().register::<Odd>()).unwrap()
}

fn publish(client: &Client, key: &str, what: &str) -> String {
    Odd { key: key.into(), what: what.into() }.enqueue(client).unwrap().id
}

fn state(client: &Client, id: &str) -> JobState {
    client.get_job(id).unwrap().state
}

#[test]
fn what_the_application_does_in_one_job_does_not_end_the_worker() {
    let said = Said::default();
    let client = Client::with_backend(config(&said), Faulty::new(30_000, &[])).unwrap();
    let conductor = start(&client);
    let whats = [
        ("interceptor", JobState::Dead),
        ("message", JobState::Dead),
        ("end", JobState::Dead),
        ("retry_delay", JobState::Scheduled),
        ("nan", JobState::Scheduled),
        ("infinite", JobState::Scheduled),
        ("too long", JobState::Scheduled),
        ("long", JobState::Scheduled),
    ];
    let ids = whats.map(|(what, _)| publish(&client, &format!("odd {what}"), what));
    publish(&client, "after them", "nothing");
    wait_until("the last job", || runs("after them") == 1);
    assert_eq!(ids.each_ref().map(|id| state(&client, id)), whats.map(|(_, state)| state));
    assert_eq!(said.events("job.failed").into_iter().map(|(id, _)| id).collect::<Vec<_>>(), ids);
    assert!(conductor.stop());
    assert_eq!(said.events("worker.degraded"), []);
}

/// The faults of the backend end what calls it.
fn faulty(said: &Said, config: impl FnOnce(Config) -> Config, faults: &[&'static str]) -> (Arc<Faulty>, Client) {
    let config = config(self::config(said));
    let backend = Faulty::new(config.lease_ms, faults);
    let client = Client::with_backend(config, backend.clone()).unwrap();
    (backend, client)
}

/// `worker.degraded` for this part, with these details, and its line in the log.
fn assert_degraded(said: &Said, component: &str, job: Option<&str>, reason: &str) {
    let [(id, details)] = &said.events("worker.degraded")[..] else { panic!("{:?}", said.events("worker.degraded")) };
    assert_eq!(id, job.unwrap_or_default());
    assert!(details.contains(&format!("component: Some(\"{component}\")")), "{details}");
    assert!(details.contains(&format!("error_message: Some(\"{reason}\")")), "{details}");
    let work = job.map(|id| format!(" while it was handling job {id} (Odd)")).unwrap_or_default();
    assert_eq!(said.log(), [format!("Error {component} has ended by itself{work}, it starts again in 1 s: {reason}")]);
}

#[test]
fn a_worker_that_fails_starts_again_and_does_not_hold_the_others() {
    let said = Said::default();
    let (_, client) = faulty(&said, |config| config.concurrency(2), &["claim"]);
    let conductor = start(&client);
    publish(&client, "after a claim", "nothing");
    wait_until("the job", || runs("after a claim") == 1);
    wait_until("the event", || !said.events("worker.degraded").is_empty());
    let first = said.events("worker.degraded")[0].1.contains("worker_id: Some(0)");
    assert_degraded(&said, if first { "worker memory:0" } else { "worker memory:1" }, None, "a defect of claim");
    let begun = Instant::now();
    assert!(conductor.stop());
    assert!(begun.elapsed() < Duration::from_millis(900), "the stop has waited for the pause");
}

#[test]
fn the_job_of_a_worker_that_fails_comes_back() {
    let said = Said::default();
    let (_, client) = faulty(&said, |config| config.lease_ms(300), &["retry"]);
    let conductor = start(&client);
    let id = publish(&client, "comes back", "retry_delay");
    wait_until("the failure", || !said.events("worker.degraded").is_empty());
    let begun = Instant::now();
    wait_until("its second run", || runs("comes back") == 2);
    assert!(begun.elapsed() > Duration::from_millis(900), "there was no pause: {:?}", begun.elapsed());
    wait_until("its end", || state(&client, &id) == JobState::Scheduled);
    assert_degraded(&said, "worker memory:0", Some(&id), "a defect of retry");
    assert!(conductor.stop());
}

/// Otherwise the second worker would run the job of the first one at the same time.
#[test]
fn the_leases_are_extended_again_soon_after_a_failure() {
    let said = Said::default();
    let (backend, client) = faulty(&said, |config| config.lease_ms(4_000).concurrency(2), &["extend_lease"; 2]);
    let conductor = start(&client);
    let id = publish(&client, "lasting", "wait");
    wait_until("the first failure", || !said.events("worker.degraded").is_empty());
    assert_degraded(&said, "heartbeat memory", None, "a defect of extend_lease");
    wait_until("an extension", || backend.calls("extend_lease") == 3);
    assert_eq!((said.events("worker.degraded").len(), runs("lasting")), (2, 1));
    free("lasting");
    wait_until("its end", || state(&client, &id) == JobState::Completed);
    assert!(conductor.stop());
}

#[test]
fn late_acknowledgements_go_on_after_a_failure() {
    let said = Said::default();
    let (_, client) = faulty(&said, |config| config.prefetch(10), &["ack"]);
    let keys = ["first", "blocker", "second", "last"].map(|key| format!("late {key}"));
    let whats = ["nothing", "wait", "nothing", "wait"];
    let ids: Vec<_> = keys.iter().zip(whats).map(|(key, what)| publish(&client, key, what)).collect();
    let conductor = start(&client);
    wait_until("the failure", || !said.events("worker.degraded").is_empty());
    assert_degraded(&said, "acknowledgements memory", None, "a defect of ack");
    free(&keys[1]);
    wait_until("the last job", || runs(&keys[3]) == 1);
    // Its worker is busy: it is the other thread that acknowledges these two.
    wait_until("the acknowledgements", || state(&client, &ids[1]) == JobState::Completed && state(&client, &ids[2]) == JobState::Completed);
    free(&keys[3]);
    assert!(conductor.stop());
}
