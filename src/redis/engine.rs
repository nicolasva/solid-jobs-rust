//! One worker of the channels in Redis: it takes a job, runs it, and tells Redis. Nothing that Redis or the network answers to a
//! correct call ends it.

use super::claim::{withdraw_crash, Claims, Record};
use super::failure::{judge, Verdict};
use super::keyspace;
use super::recovery::Recovery;
use super::server::Shared;
use super::value::command;
use crate::config::Level;
use crate::error::{Error, Result, TaskError};
use crate::executor::{panic_message, Executor};
use crate::failure::message_of;
use crate::instrumentation::Event;
use crate::supervision::keep;
use crate::task::Context;
use crate::worker::error_class;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

const PAUSE: Duration = Duration::from_millis(100);

/// Runs until the stop. No worker takes a job before all parts of the server are ready: a start that fails has not run any.
pub(crate) fn run(shared: &Arc<Shared>, worker: usize) {
    if !shared.begin.wait_unless(&shared.stop) {
        return;
    }
    let work = || {
        if give_back_the_rest(shared, worker) {
            Engine::new(shared.clone(), worker).work();
        }
    };
    keep(&shared.config, &format!("worker {worker}"), Some(worker), &shared.stop, work, || shared.work_failed(worker));
}

/// What this worker has left when it failed goes back to its channel, and the crash of its job counts. An outage of Redis delays
/// it: without Redis, the worker would have nothing to do. Returns false if the stop comes first.
fn give_back_the_rest(shared: &Shared, worker: usize) -> bool {
    let Some(job) = shared.left_by(worker) else { return true };
    for failures in 0.. {
        let mut recovery = Recovery { shared, host_only: true, memory: None };
        let Err(error) = recovery.give_back(worker, job.as_deref()) else { break };
        if failures == 0 {
            let message = format!("worker {worker}: could not give back the job that it had, trying again: {error}");
            shared.config.log(Level::Warning, &message);
        }
        if shared.stop.wait(Duration::from_secs(1)) {
            return false;
        }
    }
    shared.forget_left_by(worker);
    true
}

struct Engine {
    shared: Arc<Shared>,
    worker: usize,
    claims: Claims,
    failures: u32,
}

impl Engine {
    fn new(shared: Arc<Shared>, worker: usize) -> Self {
        Self { claims: Claims::new(shared.clone(), worker), shared, worker, failures: 0 }
    }

    fn work(mut self) {
        while !self.shared.stop.is_set() {
            if self.shared.is_paused() {
                self.flush();
                self.shared.stop.wait(Duration::from_millis(50));
                continue;
            }
            let Some(record) = self.next() else { continue };
            if self.shared.stop.is_set() || self.shared.is_paused() {
                self.give_back(&record);
            } else {
                self.process(record);
            }
        }
        self.flush();
    }

    fn next(&mut self) -> Option<Record> {
        let (shared, worker) = (self.shared.clone(), self.worker);
        match self.claims.next(&mut |record, acknowledged| settled(&shared, worker, record, acknowledged)) {
            Ok(record) => {
                self.failures = 0;
                record
            }
            Err(error) => {
                self.failures += 1;
                if self.failures % 100 == 1 {
                    self.log(Level::Warning, format!("the claim failed, trying again: {error}"));
                }
                self.shared.stop.wait(PAUSE);
                None
            }
        }
    }

    fn process(&mut self, record: Record) {
        let shared = self.shared.clone();
        shared.work_begins(self.worker, &record);
        self.notify(Event::Started, &record, |_| {});
        let started = Instant::now();
        let (envelope, result) = match record.job.envelope(&record.channel) {
            Ok(envelope) => {
                let context = Context::with_flag(envelope.clone(), shared.interrupted.clone());
                let executor = Executor::new(&shared.config, &shared.registry);
                // The interceptors can panic too.
                let result = catch_unwind(AssertUnwindSafe(|| executor.execute(&envelope, &context)))
                    .unwrap_or_else(|panic| Err(panic_message(panic).into()));
                (Some(envelope), result)
            }
            Err(error) => (None, Err(error.into())),
        };
        let duration = started.elapsed().as_secs_f64();
        match &result {
            Ok(()) => {
                self.notify(Event::Completed, &record, |notification| notification.duration = Some(duration));
                shared.job_ended(true);
                self.complete(record);
            }
            // The stop has cut it: this is no failure, and another server runs it again.
            Err(_) if shared.interrupted.load(Ordering::Acquire) => self.give_back(&record),
            Err(error) => {
                shared.job_ended(false);
                self.notify(Event::Failed, &record, |notification| {
                    notification.duration = Some(duration);
                    describe(notification, error);
                });
                let verdict = judge(&shared, &record, envelope.as_ref(), error);
                if self.store(&record, &verdict, error) {
                    self.complete(record);
                }
            }
        }
        shared.work_ends(self.worker);
        // The end of the error belongs to the application too.
        let _ = catch_unwind(AssertUnwindSafe(|| drop(result)));
    }

    /// Returns false if the claim stays in Redis, for Recovery.
    fn store(&mut self, record: &Record, verdict: &Verdict, error: &TaskError) -> bool {
        let pool = self.shared.pool.clone();
        let config = self.shared.config.clone();
        match verdict {
            Verdict::Retry { member, at } => {
                let store = || pool.call(command!("ZADD", keyspace::RETRIES, *at, member).idempotent()).map(drop);
                if !self.settle(record, store) {
                    return false;
                }
                let delay = at - super::now();
                self.notify(Event::RetryScheduled, record, |notification| {
                    notification.duration = Some(delay.max(0.0));
                    describe(notification, error);
                });
                return true;
            }
            Verdict::Discard { member, at } => {
                let oldest = at - config.discarded_retention.as_secs_f64();
                let commands = [
                    command!("ZADD", keyspace::DISCARDED, *at, member).idempotent(),
                    command!("ZREMRANGEBYSCORE", keyspace::DISCARDED, "-inf", oldest).idempotent(),
                    command!("ZREMRANGEBYRANK", keyspace::DISCARDED, 0i64, config.last_discarded_rank()).idempotent(),
                ];
                if !self.settle(record, || pool.pipeline(&commands).map(drop)) {
                    return false;
                }
            }
            Verdict::Drop => {}
        }
        self.notify(Event::Dead, record, |notification| describe(notification, error));
        true
    }

    fn complete(&mut self, record: Record) {
        let (shared, worker) = (self.shared.clone(), self.worker);
        self.claims.defer_ack(record, &mut |record, acknowledged| settled(&shared, worker, record, acknowledged));
    }

    /// Sends the acknowledgement that waits for a next reservation.
    fn flush(&mut self) {
        let (shared, worker) = (self.shared.clone(), self.worker);
        let sent = self.claims.flush(&mut |record, acknowledged| settled(&shared, worker, record, acknowledged));
        match sent {
            Ok(()) => self.failures = 0,
            Err(error) => {
                self.failures += 1;
                if let Some(record) = self.claims.pending.as_ref().filter(|_| self.is_reported(self.failures)) {
                    self.report_unsettled(record, &error);
                }
            }
        }
    }

    fn give_back(&mut self, record: &Record) {
        let mut given = false;
        if record.token.is_some() {
            let settled = self.settle(record, || {
                given = self.claims.requeue(record)?;
                Ok(())
            });
            if settled && !given {
                self.log(Level::Warning, format!("the claim of job {} had already ended, it is not given back", record.job.id()));
                withdraw_crash(&self.shared, record);
            }
        } else if let Err(error) = self.claims.requeue(record) {
            let message = format!(
                "could not give job {} back to channel {}, it may be lost (reliable_fetch is false): {error}",
                record.job.id(),
                record.channel
            );
            self.log(Level::Error, message);
        }
    }

    /// Repeats the write that ends a claim until Redis has confirmed it. The job does not run again meanwhile, and this worker
    /// takes no other one. Only for writes that are safe to repeat. Returns false if the stop comes first.
    fn settle(&self, record: &Record, mut write: impl FnMut() -> Result<()>) -> bool {
        for failures in 1.. {
            let Err(error) = write() else { break };
            let last = self.shared.stop.is_set();
            if self.is_reported(failures) {
                self.report_unsettled(record, &error);
            }
            if last {
                return false;
            }
            self.shared.stop.wait(PAUSE);
        }
        true
    }

    fn is_reported(&self, failures: u32) -> bool {
        failures % 100 == 1 || self.shared.stop.is_set()
    }

    fn report_unsettled(&self, record: &Record, error: &Error) {
        let consequence = match (self.shared.stop.is_set(), &record.token) {
            (false, _) => "trying again, the job does not run again meanwhile",
            (true, Some(_)) => "this worker stops, and Recovery gives the job back once this server is gone",
            (true, None) => "this worker stops, and the job may be lost (reliable_fetch is false)",
        };
        self.log(Level::Warning, format!("could not settle job {}: {error}; {consequence}", record.job.id()));
    }

    fn notify(&self, event: Event, record: &Record, details: impl FnOnce(&mut crate::Notification)) {
        self.shared.emit_for(event, record, self.worker, details);
    }

    fn log(&self, level: Level, message: String) {
        self.shared.config.log(level, &format!("worker {}: {message}", self.worker));
    }
}

fn settled(shared: &Shared, worker: usize, record: &Record, acknowledged: bool) {
    if acknowledged {
        shared.emit_for(Event::Acknowledged, record, worker, |_| {});
    } else {
        let message = format!("worker {worker}: the claim of job {} had already ended: it may run twice", record.job.id());
        shared.config.log(Level::Warning, &message);
        withdraw_crash(shared, record);
    }
}

fn describe(notification: &mut crate::Notification, error: &TaskError) {
    notification.error_class = Some(error_class(error));
    notification.error_message = Some(message_of(error));
}
