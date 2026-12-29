use crate::backend::Claim;
use crate::client::Client;
use crate::error::{Error, TaskError};
use crate::executor::{panic_message, Executor};
use crate::failure::{decide, message_of, Outcome};
use crate::instrumentation::{emit, Event, Notification};
use crate::redis::Signal;
use crate::registry::Registry;
use crate::supervision::keep;
use crate::task::Context;
use std::collections::VecDeque;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// Counters shared by all workers of a conductor.
#[derive(Default)]
pub struct Counters {
    pub processed: AtomicU64,
    pub failed: AtomicU64,
}

/// What a worker does next, as decided by [`Heartbeat::take`].
pub(crate) enum Take {
    Job(Arc<Claim>),
    /// The reserve is empty and this worker was chosen to refill it.
    Refill,
    /// Empty, and another worker is already refilling.
    Wait,
}

#[derive(Default)]
struct Reserve {
    /// Reserved jobs not started yet, shared by every worker of the conductor.
    buffered: VecDeque<Arc<Claim>>,
    /// Job running on each worker (indexed by worker id).
    running: Vec<Option<Arc<Claim>>>,
    /// The worker that is refilling it.
    refilling: Option<usize>,
    /// The last refill found nothing: no early top-up until the reserve has run dry.
    dry: bool,
}

/// Shared reserve of prefetched claims plus the thread that keeps all their leases alive.
/// Any idle worker takes the next job, so a slow job never holds up the ones queued behind it.
#[derive(Default)]
pub(crate) struct Heartbeat {
    reserve: Mutex<Reserve>,
    filled: Condvar,
}

impl Heartbeat {
    /// Marks the previous job of `worker` as finished and hands out the next one.
    /// `low` is the buffer level under which a worker tops the reserve up before it runs dry.
    fn take(&self, worker: usize, low: usize) -> Take {
        let mut r = self.reserve.lock().unwrap();
        if r.running.len() <= worker {
            r.running.resize(worker + 1, None);
        }
        r.running[worker] = None;
        if r.buffered.len() <= low && r.refilling.is_none() && !r.dry && !r.buffered.is_empty() {
            r.refilling = Some(worker);
            return Take::Refill;
        }
        if let Some(claim) = r.buffered.pop_front() {
            r.running[worker] = Some(claim.clone());
            return Take::Job(claim);
        }
        if r.refilling.is_some() {
            Take::Wait
        } else {
            r.refilling = Some(worker);
            Take::Refill
        }
    }

    /// Ends a refill (also when it found nothing or failed) and wakes the waiting workers.
    fn fill(&self, claims: Vec<Claim>) {
        let mut r = self.reserve.lock().unwrap();
        r.dry = claims.is_empty();
        r.buffered.extend(claims.into_iter().map(Arc::new));
        r.refilling = None;
        drop(r);
        self.filled.notify_all();
    }

    fn buffered(&self) -> usize {
        self.reserve.lock().unwrap().buffered.len()
    }

    fn wait_for_fill(&self, timeout: Duration) {
        let r = self.reserve.lock().unwrap();
        if r.buffered.is_empty() && r.refilling.is_some() {
            let _ = self.filled.wait_timeout(r, timeout).unwrap();
        }
    }

    fn clear(&self, worker: usize) {
        if let Some(slot) = self.reserve.lock().unwrap().running.get_mut(worker) {
            *slot = None;
        }
    }

    /// After a failure of `worker`: the others do not wait for its refill, and its job comes back at the end of the lease.
    fn abandon(&self, worker: usize) -> Option<Arc<Claim>> {
        let mut r = self.reserve.lock().unwrap();
        if r.refilling == Some(worker) {
            r.refilling = None;
        }
        r.running.get_mut(worker)?.take()
    }

    fn drain(&self) -> Vec<Arc<Claim>> {
        self.reserve.lock().unwrap().buffered.drain(..).collect()
    }

    pub(crate) fn run(&self, client: &Client, stop: &Signal) {
        let interval = Duration::from_millis((client.backend.lease_ms() / 3).max(50) as u64);
        let tick = (interval / 4).clamp(Duration::from_millis(5), Duration::from_millis(100));
        let mut next = Instant::now(); // soon: after a failure, the leases have waited long enough
        while !stop.is_set() {
            std::thread::sleep(tick);
            if Instant::now() < next {
                continue;
            }
            next = Instant::now() + interval;
            let claims: Vec<Arc<Claim>> = {
                let r = self.reserve.lock().unwrap();
                r.running.iter().flatten().chain(r.buffered.iter()).cloned().collect()
            };
            for claim in claims {
                match client.backend.extend_lease(&claim) {
                    Ok(_) => {}
                    // Settled or reclaimed since the snapshot: nothing left to keep alive.
                    Err(e) if e.is_stale_reservation() => {}
                    Err(e) => eprintln!("solid-jobs heartbeat: lease extension failed for {}: {e}", claim.id),
                }
            }
        }
    }
}

/// Jobs that have succeeded, until their acknowledgements go out together.
#[derive(Default)]
pub(crate) struct Done {
    claims: Vec<Arc<Claim>>,
    /// Since when the first of them waits.
    since: Option<Instant>,
}

pub(crate) struct Worker {
    pub id: usize,
    pub name: String,
    pub client: Client,
    pub registry: Arc<Registry>,
    pub stop: Arc<Signal>,
    pub paused: Arc<AtomicBool>,
    pub interrupted: Arc<AtomicBool>,
    pub counters: Arc<Counters>,
    pub heartbeat: Arc<Heartbeat>,
    pub done: Mutex<Done>,
}

impl Worker {
    pub(crate) fn run(&self) {
        let abandon = || Some(self.notification(Event::Degraded, &*self.heartbeat.abandon(self.id)?));
        keep(&self.client.config, &self.name, Some(self.id), &self.stop, || self.work(), abandon);
    }

    fn work(&self) {
        let config = self.client.config.clone();
        let weighted = config.weighted_channels();
        let mut cursor = self.id % weighted.len().max(1);
        let max_ack_delay = max_ack_delay(&self.client);
        let ack_batch = config.prefetch;
        // `prefetch` is per worker: the shared reserve holds one batch for each of them.
        let reserve_size = (config.prefetch * config.concurrency).min(1000);
        let low = if reserve_size >= 8 { reserve_size / 4 } else { 0 };
        while !self.stop.is_set() {
            if self.paused.load(Ordering::Acquire) {
                self.heartbeat.clear(self.id);
                self.flush_acks(1, max_ack_delay);
                std::thread::sleep(config.idle_sleep);
                continue;
            }
            match self.heartbeat.take(self.id, low) {
                Take::Job(claim) => {
                    if self.process(&claim) {
                        let mut done = self.done.lock().unwrap();
                        done.since.get_or_insert_with(Instant::now);
                        done.claims.push(claim);
                    }
                    self.flush_acks(ack_batch, max_ack_delay);
                }
                Take::Refill => {
                    self.flush_acks(1, max_ack_delay);
                    let order = self.channel_order(&weighted, &mut cursor);
                    let want = reserve_size.saturating_sub(self.heartbeat.buffered()).max(1);
                    match self.claim_next(&order, want) {
                        Ok(claims) if claims.is_empty() => {
                            self.heartbeat.fill(claims);
                            if self.heartbeat.buffered() == 0 {
                                std::thread::sleep(config.idle_sleep);
                            }
                        }
                        Ok(claims) => self.heartbeat.fill(claims),
                        Err(e) => {
                            self.heartbeat.fill(Vec::new());
                            eprintln!("solid-jobs worker {}: claim failed: {e}", self.id);
                            std::thread::sleep(config.idle_sleep.max(Duration::from_millis(200)));
                        }
                    }
                }
                Take::Wait => {
                    self.flush_acks(1, max_ack_delay);
                    self.heartbeat.wait_for_fill(config.idle_sleep);
                }
            }
        }
        self.heartbeat.clear(self.id);
        self.flush_acks(1, max_ack_delay);
        // Prefetched jobs that never started go back right away instead of waiting for their lease.
        for claim in self.heartbeat.drain() {
            let _ = self.client.backend.retry(&claim, Some(Duration::ZERO));
        }
    }

    /// Acknowledges the jobs that have succeeded, if there are `enough` of them or if the first one has waited for `delay`.
    fn flush_acks(&self, enough: usize, delay: Duration) {
        let claims = {
            let mut done = self.done.lock().unwrap();
            let Some(since) = done.since else { return };
            if done.claims.len() < enough && since.elapsed() < delay {
                return;
            }
            done.since = None;
            std::mem::take(&mut done.claims)
        };
        let results = self.client.backend.ack_batch(&claims);
        for (claim, result) in claims.iter().zip(results) {
            if self.settled(claim, result) {
                self.notify(Event::Acknowledged, claim, |_| {});
            }
        }
    }

    /// Acknowledges in time what the workers have done while they run their next job, which can last for hours. After a
    /// stop, all of it: each worker then only has its last job to acknowledge.
    pub(crate) fn flush_late_acks(workers: &[Arc<Worker>], client: &Client, stop: &Signal) {
        let half = max_ack_delay(client) / 2; // what is too young for one turn waits for the next one
        loop {
            std::thread::sleep(half);
            let last = stop.is_set();
            for worker in workers {
                worker.flush_acks(if last { 1 } else { usize::MAX }, half);
            }
            if last {
                return;
            }
        }
    }

    fn channel_order(&self, weighted: &[String], cursor: &mut usize) -> Vec<String> {
        use crate::config::ChannelOrder::*;
        let config = &self.client.config;
        let names: Vec<String> = config.channels.iter().map(|c| c.name.clone()).collect();
        match config.channel_order {
            Priority => names,
            Weighted | Shuffle => {
                if weighted.is_empty() {
                    return names;
                }
                let start = if config.channel_order == Shuffle { fastrand::usize(..weighted.len()) } else { *cursor };
                *cursor = (*cursor + 1) % weighted.len();
                let mut seen: Vec<String> = Vec::new();
                for i in 0..weighted.len() {
                    let name = &weighted[(start + i) % weighted.len()];
                    if !seen.contains(name) {
                        seen.push(name.clone());
                    }
                }
                seen
            }
        }
    }

    fn claim_next(&self, order: &[String], max: usize) -> crate::error::Result<Vec<Claim>> {
        for channel in order {
            let claims = self.client.backend.claim_batch(channel, max)?;
            if !claims.is_empty() {
                return Ok(claims);
            }
        }
        Ok(Vec::new())
    }

    fn notification(&self, event: Event, claim: &Claim) -> Notification {
        let mut n = Notification::new(event, &claim.envelope);
        n.attempt = Some(claim.attempt);
        n.worker_id = Some(self.id);
        n
    }

    fn notify(&self, event: Event, claim: &Claim, f: impl FnOnce(&mut Notification)) {
        let mut n = self.notification(event, claim);
        f(&mut n);
        emit(&self.client.config.subscribers, n);
    }

    /// Runs the task. Returns true when it succeeded and the claim still has to be acknowledged.
    fn process(&self, claim: &Claim) -> bool {
        self.notify(Event::Reserved, claim, |_| {});
        self.notify(Event::Started, claim, |_| {});
        let started = Instant::now();
        let ctx = Context::with_flag(claim.envelope.clone(), self.interrupted.clone());
        let executor = Executor::new(&self.client.config, &self.registry);

        // The interceptors can panic too.
        let result = catch_unwind(AssertUnwindSafe(|| executor.execute(&claim.envelope, &ctx)))
            .unwrap_or_else(|panic| Err(panic_message(panic).into()));
        let duration = started.elapsed().as_secs_f64();
        self.counters.processed.fetch_add(1, Ordering::Relaxed);

        let succeeded = match &result {
            Ok(()) => {
                self.notify(Event::Completed, claim, |n| n.duration = Some(duration));
                true
            }
            Err(error) => {
                self.counters.failed.fetch_add(1, Ordering::Relaxed);
                self.notify(Event::Failed, claim, |n| {
                    n.duration = Some(duration);
                    n.error_class = Some(error_class(error));
                    n.error_message = Some(message_of(error));
                });
                self.fail(claim, error);
                false
            }
        };
        // The end of the error belongs to the application too.
        let _ = catch_unwind(AssertUnwindSafe(|| drop(result)));
        succeeded
    }

    fn fail(&self, claim: &Claim, error: &TaskError) {
        let config = &self.client.config;
        let entry = self.registry.get(&claim.envelope.task);
        let decision = entry.and_then(|entry| {
            self.guarded(claim, "retry_delay", || (entry.retry_delay)(claim.attempt, error, &claim.envelope)).flatten()
        });
        // An unknown or invalid task can never succeed: do not burn retries on it.
        let permanent = entry.is_none() || matches!(error.downcast_ref::<Error>(), Some(Error::InvalidJob(_)));
        let outcome = if permanent {
            Outcome::Dead { run_final_callback: false }
        } else {
            decide(config, &claim.envelope, claim.attempt, decision)
        };
        match outcome {
            Outcome::Retry(delay) => {
                let settled = self.client.backend.retry(claim, Some(delay));
                if self.settled(claim, settled) {
                    self.notify(Event::RetryScheduled, claim, |n| n.duration = Some(delay.as_secs_f64()));
                }
            }
            Outcome::Dead { run_final_callback } => {
                if run_final_callback {
                    if let Some(entry) = entry {
                        self.guarded(claim, "after_final_failure", || (entry.after_final_failure)(&claim.envelope, error));
                    }
                }
                let settled = self.client.backend.fail(claim);
                if self.settled(claim, settled) {
                    self.notify(Event::Dead, claim, |n| {
                        n.error_class = Some(error_class(error));
                        n.error_message = Some(message_of(error));
                    });
                }
            }
        }
    }

    /// The code of the application cannot end the decision: the job would run again.
    fn guarded<T>(&self, claim: &Claim, name: &str, work: impl FnOnce() -> T) -> Option<T> {
        let result = catch_unwind(AssertUnwindSafe(work));
        if result.is_err() {
            eprintln!("solid-jobs worker {}: {name} panicked for {}", self.id, claim.id);
        }
        result.ok()
    }

    /// Stale reservations mean another worker owns the job; connection errors leave
    /// the job to be redelivered once its lease expires.
    fn settled(&self, claim: &Claim, result: crate::error::Result<()>) -> bool {
        match result {
            Ok(()) => true,
            Err(e) if e.is_stale_reservation() => {
                eprintln!("solid-jobs worker {}: reservation of {} is stale, ignoring: {e}", self.id, claim.id);
                false
            }
            Err(e) => {
                eprintln!("solid-jobs worker {}: could not settle {}: {e}", self.id, claim.id);
                false
            }
        }
    }
}

/// Acknowledgements go out together, but never held back long enough to threaten a lease: nothing extends it any more.
fn max_ack_delay(client: &Client) -> Duration {
    Duration::from_millis((client.backend.lease_ms() / 10).clamp(1, 100) as u64)
}

pub(crate) fn error_class(error: &TaskError) -> String {
    match error.downcast_ref::<Error>() {
        Some(Error::InvalidJob(_)) => "InvalidJob".into(),
        Some(Error::UnknownTask(_)) => "UnknownTask".into(),
        _ => "TaskError".into(),
    }
}
