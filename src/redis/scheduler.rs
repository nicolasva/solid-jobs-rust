//! Moves the due jobs from the planned and the failed ones into their channels, and gives back the jobs of the servers that are
//! gone.
//!
//! A due member leaves its set only through one script: PROMOTE moves it to its channel, QUARANTINE moves what cannot be read as
//! a job to the quarantine. Reading does not change anything, so a lost reply or a killed server never loses a job.

use super::barrier::{self, Barrier};
use super::job::Job;
use super::keyspace;
use super::publisher;
use super::quarantine;
use super::recovery::{silence, Memory, Recovery};
use super::scripts::{PROMOTE, QUARANTINE};
use super::server::{notification, Notices, Shared};
use super::value::{command, Fits, Reply};
use crate::config::Level;
use crate::error::{Error, RedisFailure, Result};
use crate::instrumentation::Event;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

const COLLECTIONS: [&str; 2] = [keyspace::RETRIES, keyspace::PLANNED];
const BATCH: usize = 100;
/// How many members that must stay one tick reads. The next one resumes there.
const SKIP_LIMIT: usize = 1_000;

/// A call whose outcome is unknown: its reply was lost, or it failed with an error reply, which can also answer the repetition
/// of a call that had already run. The next tick settles it.
struct Unconfirmed {
    source: &'static str,
    call: Call,
}

enum Call {
    Promotion { raw: Vec<u8>, job: Box<Job>, channel: String, barrier: Barrier },
    Quarantine { id: String, details: Value },
}

enum Transfer {
    Promoted,
    /// It has left its set, but not as a job of this tick.
    Gone,
    /// It stays in its set for now.
    Skipped,
}

pub(crate) struct Scheduler {
    shared: Arc<Shared>,
    unconfirmed: Vec<Unconfirmed>,
    resume: HashMap<&'static str, usize>,
    notices: Notices,
    connection_reported: bool,
    /// Since when the own beat of this server arrives.
    heard_since: Option<Instant>,
    silent_since: HashMap<String, Instant>,
}

impl Scheduler {
    pub(crate) fn new(shared: Arc<Shared>) -> Self {
        Self {
            shared,
            unconfirmed: Vec::new(),
            resume: HashMap::new(),
            notices: Notices::default(),
            connection_reported: false,
            heard_since: None,
            silent_since: HashMap::new(),
        }
    }

    /// Until the stop. The two parts of a tick fail alone: an error of Recovery does not delay the due jobs.
    pub(crate) fn run(&mut self) {
        while !self.shared.stop.is_set() {
            self.connection_reported = false;
            let recovered = self.recover();
            self.report("the recovery of jobs", recovered);
            let promoted = self.enqueue_due(super::now());
            self.report("the promotion of due jobs", promoted.map(drop));
            // Not the same interval for all the servers, which would come back together.
            self.shared.stop.wait(self.shared.config.poll_interval.mul_f64(0.5 + fastrand::f64()));
        }
        self.shared.announce_stop();
    }

    /// Moves the jobs that are due at this time, and returns their number.
    pub(crate) fn enqueue_due(&mut self, now: f64) -> Result<usize> {
        self.notices.forget_old();
        let mut count = self.settle_unconfirmed()?;
        for collection in COLLECTIONS {
            count += self.promote_due(collection, now)?;
        }
        Ok(count)
    }

    /// Other servers are only judged by one whose own beat has reached Redis for some time. After an outage, or when Redis
    /// refuses all beats, every server looks dead, and those that live need a moment to beat again.
    fn recover(&mut self) -> Result<()> {
        if silence(&self.shared, &self.shared.identity)? >= self.shared.patience() {
            self.heard_since = None;
            return Ok(());
        }
        if self.heard_since.get_or_insert_with(Instant::now).elapsed() < self.shared.patience() {
            return Ok(());
        }
        let memory = Memory { silent_since: &mut self.silent_since, notices: &mut self.notices };
        Recovery { shared: &self.shared, host_only: false, memory: Some(memory) }.run(None, Some(&self.shared.identity))?;
        Ok(())
    }

    /// An error of the connection is logged once per tick.
    fn report(&mut self, part: &str, result: Result<()>) {
        let Err(error) = result else { return };
        if matches!(error, Error::Redis { failure: RedisFailure::Connection, .. }) {
            self.heard_since = None;
            if !std::mem::replace(&mut self.connection_reported, true) {
                self.log(Level::Warning, format!("the scheduler does not reach Redis, trying again: {error}"));
            }
        } else if self.notices.are_due(part) {
            self.log(Level::Error, format!("{part} failed: {error}"));
        }
    }

    /// Reads the due members in the order of their time without removing them. Those that stay (held, or refused by Redis) are
    /// passed over.
    fn promote_due(&mut self, collection: &'static str, now: f64) -> Result<usize> {
        let mut offset = self.resume.remove(collection).unwrap_or(0);
        let (mut skipped, mut promoted) = (0, 0);
        loop {
            let page = due(&self.shared, collection, now, offset, BATCH)?;
            if page.is_empty() {
                return Ok(promoted);
            }
            for (raw, score) in page {
                if self.shared.stop.is_set() {
                    return Ok(promoted);
                }
                match self.transfer(collection, raw, score, now)? {
                    Transfer::Promoted => promoted += 1,
                    Transfer::Gone => {}
                    Transfer::Skipped => {
                        offset += 1;
                        skipped += 1;
                        if skipped >= SKIP_LIMIT {
                            self.resume.insert(collection, offset);
                            return Ok(promoted);
                        }
                    }
                }
            }
        }
    }

    fn transfer(&mut self, collection: &'static str, raw: Vec<u8>, score: f64, now: f64) -> Result<Transfer> {
        let mut job = match publisher::promotion(&raw, &self.shared.config.default_task_options) {
            Ok(job) => job,
            Err(reason) => return self.quarantine(collection, &raw, reason, now),
        };
        let channel = job.text("channel").unwrap_or_default();
        if !self.shared.stays_here(&channel) {
            return Ok(self.hold(collection, &job, &channel, score));
        }
        let barrier = publisher::queue(&mut job);
        let keys = [collection, &keyspace::channel(&channel), keyspace::CHANNELS, &barrier.key];
        let arguments = vec![
            (&raw).into(),
            job.to_json().into(),
            (&barrier.owner).into(),
            barrier::TIMEOUT_MS.into(),
            (&channel).into(),
            now.into(),
        ];
        let moved = PROMOTE.run_safely(&self.shared.pool, &keys, arguments).and_then(|moved| moved.int().fits("EVAL"));
        match moved {
            Ok(1) => {
                self.confirm(&job, &channel, barrier);
                Ok(Transfer::Promoted)
            }
            Ok(_) => Ok(Transfer::Gone),
            Err(error) => {
                let id = job.id();
                let call = Call::Promotion { raw, job: Box::new(job), channel: channel.clone(), barrier };
                self.unconfirmed.push(Unconfirmed { source: collection, call });
                let subject = format!("promotion of job {id} from {collection} to channel {channel}");
                self.failed(error, &subject, &format!("{collection} {channel}"))
            }
        }
    }

    /// Its events, then the end of its barrier.
    fn confirm(&self, job: &Job, channel: &str, barrier: Barrier) {
        for event in [Event::Enqueued, Event::Journaled] {
            self.shared.emit(event, |event| notification(event, job, channel));
        }
        if let Err(error) = barrier::release(&self.shared.pool, &[barrier]) {
            self.log(Level::Warning, format!("could not release a due job, it waits until its barrier expires: {error}"));
        }
    }

    /// Settles the calls whose outcome was unknown at the previous tick.
    ///
    /// For a promotion, the owner of the barrier proves that it moved the job, and a member still in its set shows that it did
    /// not: this tick promotes it again. Otherwise the outcome stays unknown: the job is in its channel at most once, possibly
    /// without its events, and it is never published again from here. A quarantine ran if its entry exists.
    ///
    /// An error reply to a check (for example NOPERM) drops its record and leaves the outcome unknown: the refusal can last, and
    /// a kept record would then stop the promotion of every other job. No job depends on its record, which a killed server loses
    /// too: a promoted job runs once its barrier expires, any other one is still in its set. Any other error ends the tick and
    /// keeps the records that are not settled yet.
    fn settle_unconfirmed(&mut self) -> Result<usize> {
        let mut promoted = 0;
        while let Some(record) = self.unconfirmed.first() {
            let applied = self.is_applied(record);
            if let Err(error @ Error::Redis { failure: RedisFailure::Connection | RedisFailure::Protocol, .. }) = applied {
                return Err(error);
            }
            let Unconfirmed { source, call } = self.unconfirmed.remove(0);
            match (applied, call) {
                (Ok(Some(true)), Call::Promotion { job, channel, barrier, .. }) => {
                    self.confirm(&job, &channel, barrier);
                    promoted += 1;
                }
                (Ok(Some(true)), Call::Quarantine { id, details }) => self.announce_quarantine(source, &id, &details),
                (Ok(Some(false)), _) => {}
                (Ok(None), Call::Promotion { job, .. }) => {
                    let message = format!(
                        "the outcome of the promotion of job {} from {source} is unknown: if it was promoted, it is in its \
                         channel once without its events; it is not published again",
                        job.id()
                    );
                    self.log(Level::Warning, message);
                }
                (Ok(None), Call::Quarantine { .. }) => {}
                (Err(error), call) => self.report_refused_check(source, &call, &error),
            }
        }
        Ok(promoted)
    }

    /// Whether the call has run, None if nothing tells.
    fn is_applied(&self, record: &Unconfirmed) -> Result<Option<bool>> {
        let pool = &self.shared.pool;
        match &record.call {
            Call::Quarantine { id, .. } => {
                // The script checks the types first: a key of another type shows that it did not run, and is not read as a hash.
                let kind = pool.call(command!("TYPE", keyspace::QUARANTINE_RAW))?;
                let exists = || pool.call(command!("HEXISTS", keyspace::QUARANTINE_RAW, id));
                Ok(Some(kind.text() == Some("hash") && exists()?.int() == Some(1)))
            }
            Call::Promotion { raw, barrier, .. } => {
                if pool.call(command!("GET", &barrier.key))?.text() == Some(&barrier.owner) {
                    return Ok(Some(true));
                }
                let still_there = !pool.call(command!("ZSCORE", record.source, raw))?.is_nil();
                Ok(still_there.then_some(false))
            }
        }
    }

    /// Limited per set, because a lasting refusal concerns every record.
    fn report_refused_check(&mut self, source: &str, call: &Call, error: &Error) {
        let (kind, subject, result) = match call {
            Call::Promotion { job, .. } => (
                "promotion",
                format!("the promotion of job {}", job.id()),
                "the job is in its channel once without its events and can run once its barrier expires",
            ),
            Call::Quarantine { id, .. } => {
                ("quarantine", format!("the quarantine of entry {id}"), "the entry exists without its event")
            }
        };
        if self.notices.are_due(&format!("refused check {kind} {source}")) {
            let message = format!(
                "the outcome of {subject} from {source} is unknown: Redis refused the check ({error}). If the call ran, {result}; \
                 if not, a member still in its set is tried again"
            );
            self.log(Level::Warning, message);
        }
    }

    /// The call is in `unconfirmed`. An error reply concerns this member only, any other one ends the tick.
    fn failed(&mut self, error: Error, subject: &str, place: &str) -> Result<Transfer> {
        if !matches!(error, Error::Redis { failure: RedisFailure::Command, .. }) {
            self.log(Level::Warning, format!("the {subject} was interrupted, its outcome is checked at the next tick"));
            return Err(error);
        }
        if self.notices.are_due(&format!("failed {place}")) {
            let message = format!(
                "could not confirm the {subject}: {error}; the next tick checks whether Redis applied it, and tries it again if \
                 not"
            );
            self.log(Level::Error, message);
        }
        Ok(Transfer::Skipped)
    }

    /// The jobs of this channel are no longer in this Redis: the job stays where it is, `Catalog::held` lists it.
    fn hold(&mut self, collection: &'static str, job: &Job, channel: &str, score: f64) -> Transfer {
        let (id, backend) = (job.id(), self.shared.backend_of(channel));
        if self.notices.are_due(&format!("held {collection} {id}")) {
            self.shared.emit(Event::PromotionBlocked, |event| {
                let mut blocked = notification(event, job, channel);
                blocked.backend = Some(backend.clone());
                blocked.source = Some(collection.to_string());
                blocked.due_at = Some(score).filter(|due_at| due_at.is_finite());
                blocked
            });
        }
        if self.notices.are_due(&format!("held in {collection}")) {
            let message = format!(
                "holds due jobs in {collection} whose channel is no longer in this Redis (for example job {id}, channel \
                 {channel}, backend {backend}); list and release them with Catalog::held"
            );
            self.log(Level::Warning, message);
        }
        Transfer::Skipped
    }

    fn quarantine(&mut self, collection: &'static str, raw: &[u8], reason: &str, now: f64) -> Result<Transfer> {
        let (id, details) = (uuid::Uuid::new_v4().to_string(), quarantine::describe(collection, raw, reason));
        let keys = [collection, keyspace::QUARANTINE_RAW, keyspace::QUARANTINE_META];
        let arguments = vec![raw.into(), (&id).into(), details.to_string().into(), now.into()];
        let moved = QUARANTINE.run_safely(&self.shared.pool, &keys, arguments).and_then(|moved| moved.int().fits("EVAL"));
        match moved {
            Ok(1) => self.announce_quarantine(collection, &id, &details),
            Ok(_) => {}
            Err(error) => {
                self.unconfirmed.push(Unconfirmed { source: collection, call: Call::Quarantine { id, details } });
                return self.failed(error, &format!("quarantine of a member of {collection}"), collection);
            }
        }
        Ok(Transfer::Gone)
    }

    fn announce_quarantine(&mut self, source: &str, id: &str, details: &Value) {
        quarantine::announce(&self.shared, id, details);
        if self.notices.are_due(&format!("quarantined {source}")) {
            let reason = details["reason"].as_str().unwrap_or_default();
            let message = format!("moved a member of {source} to the quarantine ({reason}); inspect it with Catalog::quarantined");
            self.log(Level::Warning, message);
        }
    }

    fn log(&self, level: Level, message: String) {
        self.shared.config.log(level, &message);
    }

    #[cfg(test)]
    pub(crate) fn unconfirmed(&self) -> usize {
        self.unconfirmed.len()
    }
}

/// The members of a set that are due at this time, with their time.
pub(crate) fn due(shared: &Shared, collection: &str, now: f64, offset: usize, count: usize) -> Result<Vec<(Vec<u8>, f64)>> {
    let page = command!("ZRANGE", collection, "-inf", now, "BYSCORE", "LIMIT", offset, count, "WITHSCORES");
    let members = shared.pool.call(page)?.pairs().fits("ZRANGE")?;
    members.into_iter().map(|(raw, score): (Vec<u8>, Reply)| Ok((raw, score.number().fits("ZRANGE")?))).collect()
}
