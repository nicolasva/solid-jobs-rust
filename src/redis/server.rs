//! The parts of a server for its channels in Redis: the workers, the scheduler and the heartbeat.

use super::claim::Record;
use super::job::Job;
use super::pool::Pool;
use super::recovery::Recovery;
use super::scheduler::Scheduler;
use super::scripts::STOPPING;
use super::value::{command, Arg};
use super::{engine, heartbeat, keyspace};
use crate::config::{Channel, Config, Level};
use crate::error::Result;
use crate::instrumentation::{emit, Event, Notification};
use crate::registry::Registry;
use crate::routes::Routes;
use crate::supervision::keep;
use crate::worker::Counters;
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

pub(crate) const BEAT_INTERVAL: Duration = Duration::from_secs(5);
pub(crate) const BEAT_TTL: Duration = Duration::from_secs(60);
/// How long the scheduler and the heartbeat have to end, after the workers.
const STOP_GRACE: Duration = Duration::from_secs(5);
/// The same trouble is not logged again meanwhile.
const NOTICE_INTERVAL: Duration = Duration::from_secs(60);

/// Something that happens once, and ends the pauses of those who wait for it.
#[derive(Default)]
pub(crate) struct Signal {
    set: AtomicBool,
    lock: Mutex<()>,
    changed: Condvar,
}

impl Signal {
    pub(crate) fn set(&self) {
        self.set.store(true, Ordering::Release);
        drop(self.lock.lock());
        self.changed.notify_all();
    }

    pub(crate) fn is_set(&self) -> bool {
        self.set.load(Ordering::Acquire)
    }

    /// Waits for it at most this long, and returns whether it has happened.
    pub(crate) fn wait(&self, time: Duration) -> bool {
        let lock = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        drop(self.changed.wait_timeout_while(lock, time, |()| !self.is_set()));
        self.is_set()
    }

    /// Waits for it, false if `other` happens instead.
    pub(crate) fn wait_unless(&self, other: &Signal) -> bool {
        while !self.wait(Duration::from_millis(20)) {
            if other.is_set() {
                return false;
            }
        }
        true
    }
}

/// When a trouble was logged for the last time.
#[derive(Default)]
pub(crate) struct Notices(HashMap<String, Instant>);

impl Notices {
    /// True once per minute for the same trouble.
    pub(crate) fn are_due(&mut self, trouble: &str) -> bool {
        if self.0.get(trouble).is_some_and(|at| at.elapsed() < NOTICE_INTERVAL) {
            return false;
        }
        self.0.insert(trouble.to_string(), Instant::now());
        true
    }

    pub(crate) fn forget_old(&mut self) {
        self.0.retain(|_, at| at.elapsed() < NOTICE_INTERVAL);
    }
}

/// What all these parts know.
pub(crate) struct Shared {
    pub config: Arc<Config>,
    pub pool: Arc<Pool>,
    /// Those of this Redis.
    pub channels: Vec<Channel>,
    pub registry: Arc<Registry>,
    /// Host, process and a random part: Recovery reads them.
    pub identity: String,
    pub started_at: f64,
    pub begin: Signal,
    pub stop: Signal,
    /// After the last worker.
    pub end: Signal,
    pub paused: Arc<AtomicBool>,
    pub interrupted: Arc<AtomicBool>,
    pub counters: Arc<Counters>,
    pub beat_interval: Duration,
    pub beat_ttl: Duration,
    /// Whether this process also works for another backend.
    pub mixed: bool,
    routes: Arc<Routes>,
    /// The name of this Redis among the backends.
    backend: String,
    working: AtomicUsize,
    /// What the next beat adds to the counters of Redis.
    counts: Mutex<(u64, u64)>,
    /// The job of each worker, for the consoles.
    running: Mutex<BTreeMap<usize, String>>,
    /// The workers that have failed, until Redis knows it, with the claim of the job that they had in progress.
    left: Mutex<BTreeMap<usize, Option<String>>>,
}

impl Shared {
    pub(crate) fn new(
        config: Arc<Config>,
        routes: Arc<Routes>,
        backend: &str,
        channels: Vec<Channel>,
        registry: Arc<Registry>,
    ) -> Result<Self> {
        Ok(Self {
            pool: routes.redis(backend)?.pool().clone(),
            channels,
            registry,
            identity: format!("{}:{}:{}", super::hostname(), std::process::id(), &super::token()[..12]),
            started_at: super::now(),
            begin: Signal::default(),
            stop: Signal::default(),
            end: Signal::default(),
            paused: Arc::default(),
            interrupted: Arc::default(),
            counters: Arc::default(),
            beat_interval: BEAT_INTERVAL,
            beat_ttl: BEAT_TTL,
            mixed: false,
            backend: backend.to_string(),
            routes,
            working: AtomicUsize::new(0),
            counts: Mutex::default(),
            running: Mutex::default(),
            left: Mutex::default(),
            config,
        })
    }

    /// Three missed beats.
    pub(crate) fn patience(&self) -> Duration {
        self.beat_interval * 3
    }

    pub(crate) fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    /// Whether the due jobs of this channel stay in this Redis, so that the scheduler can move them.
    pub(crate) fn stays_here(&self, channel: &str) -> bool {
        self.routes.is_in(channel, &self.backend)
    }

    pub(crate) fn backend_of(&self, channel: &str) -> String {
        self.routes.name_for(channel).to_string()
    }

    /// `build` is only called when somebody listens.
    pub(crate) fn emit(&self, event: Event, build: impl FnOnce(Event) -> Notification) {
        if !self.config.subscribers.is_empty() {
            emit(&self.config.subscribers, build(event));
        }
    }

    pub(crate) fn emit_for(&self, event: Event, record: &Record, worker: usize, details: impl FnOnce(&mut Notification)) {
        self.emit(event, |event| {
            let mut notification = notification(event, &record.job, &record.channel);
            notification.attempt = record.attempt;
            notification.reservation_id = record.token.clone();
            notification.worker_id = Some(worker);
            details(&mut notification);
            notification
        });
    }

    pub(crate) fn job_ended(&self, succeeded: bool) {
        self.counters.processed.fetch_add(1, Ordering::Relaxed);
        if succeeded {
            self.count(1, 0);
        } else {
            self.counters.failed.fetch_add(1, Ordering::Relaxed);
            self.count(0, 1);
        }
    }

    /// Redis counts the jobs that have succeeded and those that have failed apart.
    pub(crate) fn count(&self, processed: u64, failed: u64) {
        let mut counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        *counts = (counts.0 + processed, counts.1 + failed);
    }

    pub(crate) fn take_counts(&self) -> (u64, u64) {
        std::mem::take(&mut self.counts.lock().unwrap_or_else(PoisonError::into_inner))
    }

    pub(crate) fn work_begins(&self, worker: usize, record: &Record) {
        // The document of the job is put in as it is.
        let details = json!({
            "job_id": record.job.value("id"), "channel": record.channel, "started_at": super::now(),
            "claim_token": record.token, "attempt": record.attempt,
        });
        let mut details = details.to_string();
        details.pop();
        details.push_str(&format!(",\"envelope\":{}}}", record.job.to_json()));
        self.running.lock().unwrap_or_else(PoisonError::into_inner).insert(worker, details);
    }

    pub(crate) fn work_ends(&self, worker: usize) -> Option<String> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner).remove(&worker)
    }

    /// After a failure of `worker`: the job that it had in progress. Its claim is still there.
    pub(crate) fn work_failed(&self, worker: usize) -> Option<Notification> {
        let details = self.work_ends(worker).and_then(|details| Job::object(details.as_bytes()).ok());
        let claim = details.as_ref().and_then(|details| details.text("claim_token"));
        self.left().entry(worker).or_insert(claim); // it can fail again before Redis knows it
        let details = details?;
        let job = Job::object(details.raw("envelope")?.as_bytes()).ok()?;
        Some(notification(Event::Degraded, &job, &details.text("channel")?))
    }

    /// None if this worker has not failed, see [`Self::work_failed`].
    pub(crate) fn left_by(&self, worker: usize) -> Option<Option<String>> {
        self.left().get(&worker).cloned()
    }

    pub(crate) fn forget_left_by(&self, worker: usize) {
        self.left().remove(&worker);
    }

    fn left(&self) -> MutexGuard<'_, BTreeMap<usize, Option<String>>> {
        self.left.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// If this process is killed before its jobs have ended, they are not the cause. The job of a worker that has failed is.
    pub(crate) fn announce_stop(&self) {
        let failed: Vec<Arg> = self.left().keys().map(|worker| worker.to_string().into()).collect();
        if let Err(error) = STOPPING.run_safely(&self.pool, &[&keyspace::claims(&self.identity)], failed) {
            self.config.log(Level::Warning, &format!("could not tell Redis that this server stops: {error}"));
        }
    }

    pub(crate) fn running(&self) -> BTreeMap<usize, String> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    pub(crate) fn is_working(&self) -> bool {
        self.working.load(Ordering::Acquire) > 0
    }
}

pub(crate) fn notification(event: Event, job: &Job, channel: &str) -> Notification {
    Notification::about(event, job.id(), channel.to_string(), job.text("task").unwrap_or_default())
}

pub(crate) struct Server {
    shared: Arc<Shared>,
    workers: Vec<JoinHandle<()>>,
    scheduler: Option<JoinHandle<()>>,
    heartbeat: Option<JoinHandle<()>>,
    /// Whether the last request for a remote signal has failed.
    unreachable: AtomicBool,
}

impl Server {
    /// Its workers wait for [`Self::begin`].
    pub(crate) fn start(shared: Shared) -> Result<Self> {
        let shared = Arc::new(shared);
        Recovery { shared: &shared, host_only: true, memory: None }.run(None, None)?;
        // Before the workers: from now on, Recovery does not take this server for dead.
        heartbeat::beat(&shared)?;
        let mut server = Self {
            shared: shared.clone(),
            workers: Vec::new(),
            scheduler: None,
            heartbeat: None,
            unreachable: AtomicBool::new(false),
        };
        match server.spawn_all() {
            Ok(()) => Ok(server),
            Err(error) => {
                server.ask_to_stop();
                server.finish();
                Err(error.into())
            }
        }
    }

    fn spawn_all(&mut self) -> std::io::Result<()> {
        let shared = self.shared.clone();
        self.heartbeat = Some(self.spawn("redis-heartbeat", move || {
            keep(&shared.config, "heartbeat", None, &shared.end, || heartbeat::run(&shared), || None)
        })?);
        for worker in 0..self.shared.config.concurrency {
            let shared = self.shared.clone();
            shared.working.fetch_add(1, Ordering::AcqRel);
            let run = {
                let shared = shared.clone();
                move || {
                    engine::run(&shared, worker);
                    shared.working.fetch_sub(1, Ordering::AcqRel);
                }
            };
            let thread = self.spawn(&format!("redis-{worker}"), run);
            if thread.is_err() {
                shared.working.fetch_sub(1, Ordering::AcqRel);
            }
            self.workers.push(thread?);
        }
        let shared = self.shared.clone();
        self.scheduler = Some(self.spawn("redis-scheduler", move || {
            let mut scheduler = Scheduler::new(shared.clone());
            keep(&shared.config, "scheduler", None, &shared.stop, || scheduler.run(), || None)
        })?);
        Ok(())
    }

    fn spawn(&self, name: &str, work: impl FnOnce() + Send + 'static) -> std::io::Result<JoinHandle<()>> {
        std::thread::Builder::new().name(format!("solid-jobs-{name}")).spawn(work)
    }

    /// Lets the workers take jobs: all parts of the server are ready.
    pub(crate) fn begin(&self) {
        self.shared.begin.set();
    }

    pub(crate) fn ask_to_stop(&self) {
        self.shared.stop.set();
    }

    pub(crate) fn are_workers_done(&self) -> bool {
        self.workers.iter().all(JoinHandle::is_finished)
    }

    /// The end of a stop, once the workers have had their time. Returns false if something does not end.
    ///
    /// The heartbeat comes last: without it, another server would take the jobs that still run here. If a job does, it goes on
    /// in the background until this job or this process ends.
    pub(crate) fn finish(mut self) -> bool {
        let mut clean = self.are_workers_done();
        clean &= self.scheduler.take().is_none_or(|scheduler| self.ends("the scheduler", scheduler));
        self.shared.end.set();
        if !clean {
            return false;
        }
        self.heartbeat.take().is_none_or(|heartbeat| self.ends("the heartbeat", heartbeat))
    }

    fn ends(&self, name: &str, thread: JoinHandle<()>) -> bool {
        let deadline = Instant::now() + STOP_GRACE;
        while !thread.is_finished() {
            if Instant::now() >= deadline {
                self.shared.config.log(Level::Error, &format!("{name} did not stop"));
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        thread.join().is_ok()
    }

    /// The next signal that a console has sent to this server: `TSTP`, `TERM` or `TTIN`. An outage of Redis is reported once.
    pub(crate) fn next_signal(&self) -> Option<String> {
        match self.shared.pool.call(command!("RPOP", keyspace::node_signals(&self.shared.identity))) {
            Ok(signal) => {
                self.unreachable.store(false, Ordering::Relaxed);
                signal.text().map(str::to_string)
            }
            Err(error) => {
                if !self.unreachable.swap(true, Ordering::Relaxed) {
                    let message = format!("cannot read the remote signals, trying again: {error}");
                    self.shared.config.log(Level::Warning, &message);
                }
                None
            }
        }
    }

    pub(crate) fn shared(&self) -> &Arc<Shared> {
        &self.shared
    }

    /// The id, the channel and the start of each job that runs. Not its arguments.
    pub(crate) fn running(&self) -> Vec<(String, String, f64)> {
        let jobs = self.shared.running().into_values().filter_map(|details| Job::object(details.as_bytes()).ok());
        let describe = |job: Job| {
            let id = job.text("job_id").or_else(|| job.raw("job_id").map(str::to_string));
            Some((id?, job.text("channel")?, job.number("started_at")?))
        };
        jobs.filter_map(describe).collect()
    }
}
