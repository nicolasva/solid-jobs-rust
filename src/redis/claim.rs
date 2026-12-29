//! How a worker takes a job out of its channels. Redis keeps the job in the claimed list of the worker until it is finished: if
//! the server dies, Recovery gives it back.

use super::barrier;
use super::job::Job;
use super::keyspace;
use super::quarantine::{self, Owner};
use super::scripts::{ACK, ACK_AND_RESERVE, POP_READY, REGISTER, REQUEUE, RESERVE};
use super::server::{Notices, Shared};
use super::value::{command, Arg, Fits, Reply};
use crate::config::{ChannelOrder, Level};
use crate::error::{Error, RedisFailure, Result};
use crate::instrumentation::Event;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long a worker without a job waits before it asks again.
const PAUSE: Duration = Duration::from_millis(250);
const PAUSED_CHANNELS_EVERY: Duration = Duration::from_secs(5);

/// On a server that also works for another backend, a job that is alone in Redis is not alone in the process. It takes so many
/// crashes more to abandon it.
const DOUBT: &str = "7";

/// A job that has left its channel.
#[derive(Clone, Debug)]
pub(crate) struct Record {
    pub channel: String,
    /// Its exact bytes.
    pub payload: Vec<u8>,
    pub job: Job,
    /// None without reliable fetch: Redis knows nothing of the claim.
    pub token: Option<String>,
    pub attempt: Option<u32>,
}

enum Found {
    Job(Box<Record>),
    /// What was no job is in the quarantine: the channel may have other ones.
    SetAside,
    Nothing,
}

/// Receives the outcome of an acknowledgement: false if the claim belongs to someone else by now.
pub(crate) type OnAck<'a> = &'a mut dyn FnMut(&Record, bool);

pub(crate) struct Claims {
    shared: Arc<Shared>,
    worker: usize,
    executor: String,
    /// The claimed list of this worker and the claims of its node.
    keys: Option<(String, String)>,
    /// The keys of the channels, each one as many times as it weighs.
    channels: Vec<String>,
    available: Vec<String>,
    turn: usize,
    refresh_paused_at: Instant,
    /// Whether Redis may know of a claim that this worker does not know.
    check_claimed: bool,
    /// The finished job whose acknowledgement goes out with the next reservation, in one round trip. No other job is reserved
    /// before Redis has confirmed it, and it does not run again meanwhile.
    pub(crate) pending: Option<Record>,
    notices: Notices,
}

impl Claims {
    pub(crate) fn new(shared: Arc<Shared>, worker: usize) -> Self {
        let channels: Vec<String> = shared
            .channels
            .iter()
            .flat_map(|channel| std::iter::repeat_n(keyspace::channel(&channel.name), channel.weight as usize))
            .collect();
        let executor = worker.to_string();
        let keys = shared.config.reliable_fetch.then(|| {
            (keyspace::claimed(&shared.identity, &executor), keyspace::claims(&shared.identity))
        });
        Self {
            worker,
            executor,
            check_claimed: keys.is_some(),
            keys,
            available: channels.clone(),
            channels,
            turn: worker,
            refresh_paused_at: Instant::now(),
            pending: None,
            notices: Notices::default(),
            shared,
        }
    }

    /// The next job. None if there is none for now, after a pause.
    pub(crate) fn next(&mut self, on_ack: OnAck) -> Result<Option<Record>> {
        let found = self.look(on_ack);
        // The reservation may have been made all the same.
        self.check_claimed |= found.is_err() && self.keys.is_some();
        found
    }

    /// Keeps the acknowledgement for the next reservation.
    pub(crate) fn defer_ack(&mut self, record: Record, on_ack: OnAck) {
        if self.keys.is_some() {
            self.pending = Some(record);
        } else {
            on_ack(&record, true);
        }
    }

    /// Sends the acknowledgement that waits, if there is one. It stays there until Redis has confirmed it.
    pub(crate) fn flush(&mut self, on_ack: OnAck) -> Result<()> {
        let (Some(record), Some((claimed, claims))) = (&self.pending, &self.keys) else { return Ok(()) };
        let arguments = vec![(&record.payload).into(), (&self.executor).into(), token_of(record), record.job.id().into()];
        let removed = ACK.run_safely(&self.shared.pool, &[claimed, claims, keyspace::ATTEMPTS], arguments);
        match removed.and_then(|removed| removed.int().fits("EVAL")) {
            Ok(removed) => {
                if let Some(record) = self.pending.take() {
                    on_ack(&record, removed == 1);
                }
                Ok(())
            }
            Err(error) => {
                self.check_claimed = true;
                Err(error)
            }
        }
    }

    /// Gives a job back to its channel, where it is the next one. False if the claim belongs to someone else by now. Safe to
    /// repeat with reliable fetch; without it, a second call could store the job twice.
    pub(crate) fn requeue(&self, record: &Record) -> Result<bool> {
        let channel = keyspace::channel(&record.channel);
        let Some((claimed, claims)) = &self.keys else {
            self.shared.pool.call(command!("RPUSH", channel, &record.payload))?;
            return Ok(true);
        };
        let arguments = vec![(&record.payload).into(), (&self.executor).into(), token_of(record)];
        Ok(REQUEUE.run_safely(&self.shared.pool, &[claimed, claims, &channel], arguments)?.int().fits("EVAL")? == 1)
    }

    fn look(&mut self, on_ack: OnAck) -> Result<Option<Record>> {
        if self.check_claimed {
            self.flush(on_ack)?;
            let existing = self.existing()?;
            self.check_claimed = false;
            if let Found::Job(record) = existing {
                return Ok(Some(*record));
            }
        }
        self.refresh_paused()?;
        if self.available.is_empty() {
            self.flush(on_ack)?;
            self.shared.stop.wait(Duration::from_millis(50));
            return Ok(None);
        }
        for source in self.sources() {
            match self.take_from(&source, on_ack)? {
                Found::Job(record) => return Ok(Some(*record)),
                Found::SetAside => return Ok(None),
                Found::Nothing => {}
            }
        }
        self.shared.stop.wait(PAUSE);
        Ok(None)
    }

    fn take_from(&mut self, source: &str, on_ack: OnAck) -> Result<Found> {
        let Some((claimed, claims)) = &self.keys else {
            return match POP_READY.run(&self.shared.pool, &[source], vec![keyspace::PUBLICATION_PREFIX.into()])? {
                Reply::Nil => Ok(Found::Nothing),
                Reply::Bytes(payload) => self.record(payload, Some(name_of(source)), None),
                reply => {
                    let payload = reply.list().and_then(|items| items.into_iter().next()?.bytes()).fits("EVAL")?;
                    self.set_aside(&payload, quarantine::refusal_of(&payload), false, Some(source))
                }
            };
        };
        let token = super::token();
        let keys = [source, claimed, claims, keyspace::ATTEMPTS];
        let limit = self.shared.config.max_crashes.map(|limit| limit.to_string()).unwrap_or_default();
        let mut arguments: Vec<Arg> = vec![
            (&token).into(),
            (&self.shared.identity).into(),
            (&self.executor).into(),
            super::now().into(),
            keyspace::PUBLICATION_PREFIX.into(),
            limit.into(),
        ];
        match &self.pending {
            Some(finished) => arguments.extend([(&finished.payload).into(), token_of(finished), finished.job.id().into()]),
            None if self.shared.mixed => arguments.extend(["", "", ""].map(Arg::from)),
            None => {}
        }
        if self.shared.mixed {
            arguments.push(DOUBT.into());
        }
        let reply = match &self.pending {
            Some(_) => {
                let reply = ACK_AND_RESERVE.run(&self.shared.pool, &keys, arguments)?;
                let mut parts = reply.list().fits("EVAL")?.into_iter();
                let acknowledged = parts.next().and_then(|part| part.int()).fits("EVAL")?;
                if let Some(finished) = self.pending.take() {
                    on_ack(&finished, acknowledged == 1);
                }
                parts.next().unwrap_or(Reply::Nil) // without a job for it, Redis leaves the reservation out
            }
            None => RESERVE.run(&self.shared.pool, &keys, arguments)?,
        };
        match reply {
            Reply::Nil => Ok(Found::Nothing),
            Reply::Int(0) => self.existing(),
            reply => {
                let mut parts = reply.list().fits("EVAL")?.into_iter();
                let payload = parts.next().and_then(Reply::bytes).fits("EVAL")?;
                match parts.next() {
                    Some(attempt) => {
                        let attempt = attempt.int().fits("EVAL")? as u32;
                        if let Some(crashes) = parts.next().and_then(|crashes| crashes.int()) {
                            self.report_suspect(&payload, crashes);
                        }
                        if attempt == 0 {
                            return Ok(Found::Nothing);
                        }
                        self.record(payload, Some(name_of(source)), Some((token, attempt)))
                    }
                    None => self.set_aside(&payload, quarantine::refusal_of(&payload), false, Some(source)),
                }
            }
        }
    }

    fn report_suspect(&self, payload: &[u8], crashes: i64) {
        let job = Job::read(payload).unwrap_or_default();
        let message = format!(
            "lets job {} ({}) run alone, this server takes no other one for a while: it was running each of the {crashes} times \
             that its server has ended",
            job.id(),
            job.text("task").unwrap_or_default()
        );
        self.shared.config.log(Level::Warning, &message);
    }

    /// The claim of a job that has left its channel. Redis can read documents that Rust refuses: they are set aside.
    fn record(&mut self, payload: Vec<u8>, channel: Option<&str>, claim: Option<(String, u32)>) -> Result<Found> {
        let job = Job::read(&payload);
        let named = job.as_ref().ok().and_then(|job| job.text("channel"));
        let channel = channel.map(str::to_string).or(named);
        let (mut job, channel) = match (job, channel) {
            (Ok(job), Some(channel)) => (job, channel),
            (job, channel) => {
                let source = channel.map(|name| keyspace::channel(&name));
                return self.set_aside(&payload, job.err().unwrap_or("missing_channel"), true, source.as_deref());
            }
        };
        job.remove(barrier::FIELD);
        let claim = match claim {
            Some(claim) => Some(claim),
            None => self.register(&job, &channel)?,
        };
        let (token, attempt) = claim.unzip();
        let record = Record { channel, payload, job, token, attempt };
        self.shared.emit_for(Event::Reserved, &record, self.worker, |_| {});
        Ok(Found::Job(Box::new(record)))
    }

    /// The job that this worker has in Redis without knowing it: the reply was lost, or Redis has run the call late.
    fn existing(&mut self) -> Result<Found> {
        let Some((claimed, claims)) = &self.keys else { return Ok(Found::Nothing) };
        let Some(payload) = self.shared.pool.call(command!("LINDEX", claimed, -1i64))?.bytes() else {
            return Ok(Found::Nothing);
        };
        let details = self.shared.pool.call(command!("HGET", claims, &self.executor))?.bytes().unwrap_or_default();
        let details = Job::object(&details).unwrap_or_default();
        let token = details.text("claim_token");
        let id = Job::read(&payload).ok().and_then(|job| job.value("id"));
        let claim = match (token, details.number("attempt")) {
            (Some(token), Some(attempt)) if id.is_some() && id == details.value("task_id") => Some((token, attempt as u32)),
            _ => None,
        };
        self.record(payload, None, claim)
    }

    /// Moves what is no job to the quarantine, from its channel (`source`) or from the claimed list. Without reliable fetch, a
    /// claimed one is in no list. If Redis refuses the quarantine, the entry stays in its channel, and the other ones have
    /// their turn.
    fn set_aside(&mut self, payload: &[u8], reason: &str, claimed: bool, source: Option<&str>) -> Result<Found> {
        let keys = self.keys.as_ref().filter(|_| claimed);
        let entry = if claimed { keys.map(|(claimed, _)| claimed.as_str()) } else { source };
        let owner = keys.map(|(_, claims)| Owner { claims, executor: &self.executor });
        let moved = match entry {
            Some(entry) => quarantine::from_list(&self.shared, entry, payload, reason, owner).map(drop),
            None => quarantine::store(&self.shared, source.unwrap_or_default(), payload, reason),
        };
        match (moved, entry, source) {
            (Ok(()), _, _) => {
                if self.notices.are_due("quarantined") {
                    let place = source.or(entry).unwrap_or_default();
                    let message = format!(
                        "moved an entry of {place} to the quarantine ({reason}); inspect it with Catalog::quarantined"
                    );
                    self.shared.config.log(Level::Warning, &message);
                }
                Ok(Found::SetAside)
            }
            (Err(error @ Error::Redis { failure: RedisFailure::Command, .. }), Some(entry), Some(source)) => {
                quarantine::postpone(&self.shared.pool, entry, source, payload, owner)?;
                if self.notices.are_due("refused") {
                    let message = format!(
                        "could not move an entry of {source} to the quarantine ({reason}), it stays there behind the jobs: \
                         {error}"
                    );
                    self.shared.config.log(Level::Error, &message);
                }
                Ok(Found::Nothing)
            }
            (Err(error), _, _) => Err(error),
        }
    }

    fn register(&self, job: &Job, channel: &str) -> Result<Option<(String, u32)>> {
        let Some((_, claims)) = &self.keys else { return Ok(None) };
        let token = super::token();
        let details = json!({
            "task_id": job.value("id").unwrap_or(Value::Null), "claim_token": token, "node_id": self.shared.identity,
            "executor_id": self.executor, "channel": channel, "claimed_at": super::now(),
        });
        let arguments = vec![job.id().into(), (&self.executor).into(), details.to_string().into()];
        let attempt = REGISTER.run(&self.shared.pool, &[claims, keyspace::ATTEMPTS], arguments)?.int().fits("EVAL")?;
        Ok(Some((token, attempt as u32)))
    }

    /// The order in which the channels are asked this time.
    fn sources(&mut self) -> Vec<String> {
        let mut sources = self.available.clone();
        match self.shared.config.channel_order {
            ChannelOrder::Priority => {}
            ChannelOrder::Shuffle => fastrand::shuffle(&mut sources),
            ChannelOrder::Weighted => {
                let preferred = sources[self.turn % sources.len()].clone();
                self.turn += 1;
                sources.insert(0, preferred);
            }
        }
        let mut seen = std::collections::HashSet::new();
        sources.retain(|source| seen.insert(source.clone()));
        sources
    }

    fn refresh_paused(&mut self) -> Result<()> {
        if Instant::now() < self.refresh_paused_at {
            return Ok(());
        }
        let paused = self.shared.pool.call(command!("SMEMBERS", keyspace::PAUSED_CHANNELS))?.texts().fits("SMEMBERS")?;
        self.available = self.channels.clone();
        self.available.retain(|channel| !paused.iter().any(|name| name == name_of(channel)));
        self.refresh_paused_at = Instant::now() + PAUSED_CHANNELS_EVERY;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn look_for_paused_channels_again(&mut self) {
        self.refresh_paused_at = Instant::now();
    }
}

/// Another server has taken this job back while this one was cut off from Redis, and has counted a crash that did not happen. If
/// this fails, it counts for some days.
pub(crate) fn withdraw_crash(shared: &Shared, record: &Record) {
    let withdrawal = command!("HDEL", keyspace::crashes(&record.job.id()), token_of(record)).idempotent();
    let _ = shared.pool.call(withdrawal);
}

fn token_of(record: &Record) -> Arg {
    record.token.as_deref().unwrap_or_default().into()
}

fn name_of(channel: &str) -> &str {
    channel.strip_prefix(keyspace::CHANNEL_PREFIX).unwrap_or(channel)
}
