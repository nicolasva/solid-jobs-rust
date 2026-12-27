//! A look at the jobs in Redis, whichever language has published them: counters, channels, planned, failed and discarded jobs,
//! what could not be read, and the servers.
//!
//! ```no_run
//! # fn main() -> solid_jobs::Result<()> {
//! let client = solid_jobs::Client::connect(solid_jobs::Config::new("redis://127.0.0.1:6379/0"))?;
//! let catalog = client.catalog()?;
//! println!("{:?}", catalog.counters()?);
//! for job in catalog.discarded().jobs()? {
//!     println!("{} {}: {}", job.id(), job.task(), job.error().unwrap_or_default());
//!     job.requeue()?;
//! }
//! # Ok(())
//! # }
//! ```

use super::barrier;
use super::job::Job;
use super::keyspace;
use super::pool::Pool;
use super::publisher::{promotion, publish_again};
use super::server::notification;
use super::value::{command, Fits, Reply};
use crate::backend::NewJob;
use crate::client::{Client, Enqueued};
use crate::config::Level;
use crate::error::{Error, Result};
use crate::instrumentation::{emit, Event};
use crate::interceptor::{run_chain, Publication};
use crate::routes::{Routes, Store};
use serde_json::Value;
use std::sync::Arc;

const PAGE: usize = 1_000;

/// See [`Client::catalog`]. Cheap to clone.
#[derive(Clone)]
pub struct Catalog {
    client: Client,
    routes: Arc<Routes>,
    /// The name of this Redis among the backends.
    backend: String,
    pool: Arc<Pool>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Jobs that have succeeded, since the first server.
    pub processed: u64,
    /// Executions that have failed, since the first server.
    pub failed: u64,
    pub ready: u64,
    pub planned: u64,
    /// Failed jobs that wait for their next attempt.
    pub retrying: u64,
    pub discarded: u64,
    pub quarantined: u64,
    pub nodes: u64,
}

impl Catalog {
    pub(crate) fn new(client: &Client, backend: Option<&str>) -> Result<Self> {
        let routes = client.routes.clone().ok_or(Error::NotSupported("catalog"))?;
        let backend = backend.or_else(|| routes.first_redis()).ok_or(Error::NotSupported("catalog"))?.to_string();
        let pool = routes.redis(&backend)?.pool().clone();
        Ok(Self { client: client.clone(), routes, backend, pool })
    }

    pub fn counters(&self) -> Result<Counters> {
        let count = |reply: Reply| reply.int().unwrap_or(0).max(0) as u64;
        let mut counts = self
            .pool
            .pipeline(&[
                command!("GET", keyspace::PROCESSED),
                command!("GET", keyspace::FAILED),
                command!("ZCARD", keyspace::PLANNED),
                command!("ZCARD", keyspace::RETRIES),
                command!("ZCARD", keyspace::DISCARDED),
                command!("HLEN", keyspace::QUARANTINE_RAW),
                command!("SCARD", keyspace::NODES),
            ])?
            .into_iter()
            .map(count);
        let mut next = || counts.next().unwrap_or_default();
        let (processed, failed, planned, retrying) = (next(), next(), next(), next());
        let (discarded, quarantined, nodes) = (next(), next(), next());
        let mut ready = 0;
        for channel in self.channels()? {
            ready += channel.size()?;
        }
        Ok(Counters { processed, failed, ready, planned, retrying, discarded, quarantined, nodes })
    }

    /// The channels that have ever had a job.
    pub fn channels(&self) -> Result<Vec<ChannelView>> {
        let mut names = self.pool.call(command!("SMEMBERS", keyspace::CHANNELS))?.texts().fits("SMEMBERS")?;
        names.sort();
        Ok(names.into_iter().map(|name| self.channel(name)).collect())
    }

    pub fn channel(&self, name: impl Into<String>) -> ChannelView {
        ChannelView { catalog: self.clone(), name: name.into() }
    }

    /// Jobs that have a time.
    pub fn planned(&self) -> TimedJobs {
        TimedJobs { catalog: self.clone(), key: keyspace::PLANNED }
    }

    /// Failed jobs that wait for their next attempt.
    pub fn retrying(&self) -> TimedJobs {
        TimedJobs { catalog: self.clone(), key: keyspace::RETRIES }
    }

    /// Failed jobs that are not tried again. The last 10,000 of 180 days are kept, see `Config::discarded`.
    pub fn discarded(&self) -> TimedJobs {
        TimedJobs { catalog: self.clone(), key: keyspace::DISCARDED }
    }

    /// Due jobs that the scheduler holds, because the jobs of their channel are in another backend now. `requeue` moves them
    /// there.
    pub fn held(&self) -> Result<Vec<StoredJob>> {
        let mut held = Vec::new();
        if self.routes.is_single() {
            return Ok(held);
        }
        let now = super::now();
        for key in [keyspace::RETRIES, keyspace::PLANNED] {
            for offset in (0usize..).step_by(PAGE) {
                let page = command!("ZRANGE", key, "-inf", now, "BYSCORE", "LIMIT", offset, PAGE, "WITHSCORES");
                let members = self.pool.call(page)?.pairs().fits("ZRANGE")?;
                if members.is_empty() {
                    break;
                }
                for (raw, score) in members {
                    let Ok(job) = promotion(&raw, &self.client.config.default_task_options) else { continue };
                    let channel = job.text("channel").unwrap_or_default();
                    if !self.routes.is_in(&channel, &self.backend) {
                        held.push(StoredJob { catalog: self.clone(), place: Place::Held(key), raw, job, score: score.number() });
                    }
                }
            }
        }
        Ok(held)
    }

    /// What could not be read as a job, byte for byte.
    pub fn quarantined(&self) -> Result<Vec<QuarantinedEntry>> {
        let mut entries: Vec<QuarantinedEntry> = Vec::new();
        let mut cursor = String::from("0");
        loop {
            let reply = self.pool.call(command!("HSCAN", keyspace::QUARANTINE_RAW, &cursor, "COUNT", 100i64))?;
            let mut parts = reply.list().fits("HSCAN")?.into_iter();
            cursor = parts.next().and_then(|cursor| cursor.text().map(str::to_string)).fits("HSCAN")?;
            for (id, raw) in parts.next().and_then(Reply::pairs).fits("HSCAN")? {
                let id = String::from_utf8_lossy(&id).into_owned();
                if entries.iter().all(|known| known.id != id) {
                    entries.push(self.entry(id, raw.bytes().fits("HSCAN")?)?);
                }
            }
            if cursor == "0" {
                return Ok(entries);
            }
        }
    }

    fn entry(&self, id: String, raw: Vec<u8>) -> Result<QuarantinedEntry> {
        let details = self.pool.call(command!("HGET", keyspace::QUARANTINE_META, &id))?.bytes().unwrap_or_default();
        let details = Job::object(&details).unwrap_or_default();
        Ok(QuarantinedEntry { catalog: self.clone(), id, raw, details })
    }

    /// The servers that are alive.
    pub fn nodes(&self) -> Result<Vec<Node>> {
        let mut nodes = Vec::new();
        for identity in self.pool.call(command!("SMEMBERS", keyspace::NODES))?.texts().fits("SMEMBERS")? {
            let fields = self.pool.call(command!("HGETALL", keyspace::node(&identity)))?.pairs().fits("HGETALL")?;
            let mut node = Node {
                catalog: self.clone(),
                identity,
                hostname: String::new(),
                pid: 0,
                channels: Vec::new(),
                concurrency: 0,
                busy: 0,
                quiet: false,
                seen_at: 0.0,
            };
            for (name, value) in fields {
                match name.as_slice() {
                    b"beat" => node.seen_at = value.number().unwrap_or_default(),
                    b"busy" => node.busy = value.int().unwrap_or_default().max(0) as u64,
                    b"concurrency" => node.concurrency = value.int().unwrap_or_default().max(0) as u64,
                    b"quiet" => node.quiet = value.text() == Some("true"),
                    b"info" => {
                        let info: Value = serde_json::from_slice(&value.bytes().unwrap_or_default()).unwrap_or_default();
                        node.hostname = info["hostname"].as_str().unwrap_or_default().to_string();
                        node.pid = info["pid"].as_u64().unwrap_or_default() as u32;
                        let channels = info["channels"].as_array().cloned().unwrap_or_default();
                        node.channels = channels.iter().filter_map(|name| name.as_str().map(str::to_string)).collect();
                    }
                    _ => {}
                }
            }
            if node.seen_at > 0.0 {
                nodes.push(node);
            } else {
                self.pool.call(command!("SREM", keyspace::NODES, &node.identity))?;
            }
        }
        Ok(nodes)
    }

    /// Publishes a stored job through the current routing. None if a publish interceptor has kept it back.
    fn publish(&self, raw: &[u8], intercepted: bool) -> Result<Option<String>> {
        let config = &self.client.config;
        let job = promotion(raw, &config.default_task_options)
            .map_err(|reason| Error::InvalidJob(format!("this entry cannot be published: {reason}")))?;
        let channel = job.text("channel").unwrap_or_default();
        let envelope = job.envelope(&channel)?;
        let announce = |event| emit(&config.subscribers, notification(event, &job, &channel));
        let mut published = false;
        let mut terminal = || {
            match self.routes.store(self.routes.name_for(&channel))? {
                Store::Redis(redis) => {
                    let barrier = publish_again(redis.pool(), job.clone(), &channel)?;
                    announce(Event::Enqueued);
                    announce(Event::Journaled);
                    if let Err(error) = barrier::release(redis.pool(), &[barrier]) {
                        let message = format!("could not release a published job, it waits until its barrier expires: {error}");
                        config.log(Level::Warning, &message);
                    }
                }
                Store::Other(backend) => {
                    let job = NewJob { envelope: envelope.clone(), run_at: None, priority: 0, max_attempts: 0 };
                    if !backend.push(&job)?.duplicate {
                        announce(Event::Enqueued);
                    }
                }
            }
            published = true;
            Ok(Enqueued { id: envelope.id.clone(), duplicate: false })
        };
        if intercepted {
            let publication = Publication { envelope: &envelope, run_at: None };
            let interceptors = &config.publish_interceptors;
            run_chain(interceptors, &|interceptor, next| interceptor.around(&publication, next), &mut terminal)?;
        } else {
            terminal()?;
        }
        Ok(published.then_some(envelope.id))
    }
}

/// A channel of the catalogue.
#[derive(Clone)]
pub struct ChannelView {
    catalog: Catalog,
    name: String,
}

impl ChannelView {
    pub fn name(&self) -> &str {
        &self.name
    }

    fn key(&self) -> String {
        keyspace::channel(&self.name)
    }

    pub fn size(&self) -> Result<u64> {
        Ok(self.catalog.pool.call(command!("LLEN", self.key()))?.int().fits("LLEN")? as u64)
    }

    /// All its jobs, the next one first.
    pub fn jobs(&self) -> Result<Vec<StoredJob>> {
        let entries = self.catalog.pool.call(command!("LRANGE", self.key(), 0i64, -1i64))?.list().fits("LRANGE")?;
        let jobs = entries.into_iter().rev().filter_map(Reply::bytes);
        Ok(jobs.map(|raw| StoredJob::new(&self.catalog, Place::Channel(self.key()), raw, None)).collect())
    }

    /// The servers take no job of this channel until [`Self::resume`]. They notice it within five seconds.
    pub fn pause(&self) -> Result<()> {
        self.catalog.pool.call(command!("SADD", keyspace::PAUSED_CHANNELS, &self.name)).map(drop)
    }

    pub fn resume(&self) -> Result<()> {
        self.catalog.pool.call(command!("SREM", keyspace::PAUSED_CHANNELS, &self.name)).map(drop)
    }

    pub fn is_paused(&self) -> Result<bool> {
        Ok(self.catalog.pool.call(command!("SISMEMBER", keyspace::PAUSED_CHANNELS, &self.name))?.int() == Some(1))
    }

    /// Deletes all its jobs.
    pub fn purge(&self) -> Result<()> {
        let commands = [command!("DEL", self.key()), command!("SREM", keyspace::CHANNELS, &self.name)];
        self.catalog.pool.pipeline(&commands).map(drop)
    }
}

/// The planned, the failed or the discarded jobs.
#[derive(Clone)]
pub struct TimedJobs {
    catalog: Catalog,
    key: &'static str,
}

impl TimedJobs {
    pub fn size(&self) -> Result<u64> {
        Ok(self.catalog.pool.call(command!("ZCARD", self.key))?.int().fits("ZCARD")? as u64)
    }

    /// All of them, in the order of their time.
    pub fn jobs(&self) -> Result<Vec<StoredJob>> {
        let members = self.catalog.pool.call(command!("ZRANGE", self.key, 0i64, -1i64, "WITHSCORES"))?;
        let jobs = members.pairs().fits("ZRANGE")?.into_iter();
        Ok(jobs.map(|(raw, score)| StoredJob::new(&self.catalog, Place::Set(self.key), raw, score.number())).collect())
    }

    pub fn find(&self, id: &str) -> Result<Option<StoredJob>> {
        Ok(self.jobs()?.into_iter().find(|job| job.id() == id))
    }

    /// Deletes all of them.
    pub fn purge(&self) -> Result<()> {
        self.catalog.pool.call(command!("DEL", self.key)).map(drop)
    }
}

#[derive(Clone)]
enum Place {
    Channel(String),
    Set(&'static str),
    Held(&'static str),
}

/// A job where it is stored.
#[derive(Clone)]
pub struct StoredJob {
    catalog: Catalog,
    place: Place,
    raw: Vec<u8>,
    job: Job,
    score: Option<f64>,
}

impl StoredJob {
    fn new(catalog: &Catalog, place: Place, raw: Vec<u8>, score: Option<f64>) -> Self {
        Self { catalog: catalog.clone(), place, job: Job::object(&raw).unwrap_or_default(), raw, score }
    }

    /// Its exact bytes: a JSON document, unless another program has stored something else.
    pub fn raw(&self) -> &[u8] {
        &self.raw
    }

    /// A field of its document.
    pub fn field(&self, name: &str) -> Option<Value> {
        self.job.value(name)
    }

    pub fn id(&self) -> String {
        self.job.id()
    }

    pub fn task(&self) -> String {
        self.job.text("task").unwrap_or_default()
    }

    pub fn channel(&self) -> String {
        self.job.text("channel").unwrap_or_default()
    }

    /// When it is due, or when it was discarded (Unix seconds).
    pub fn time(&self) -> Option<f64> {
        self.score
    }

    /// The message of its last failure.
    pub fn error(&self) -> Option<String> {
        self.job.text("exception_message")
    }

    /// The backend that has the jobs of its channel now.
    pub fn backend(&self) -> String {
        self.catalog.routes.name_for(&self.channel()).to_string()
    }

    /// Publishes the job, then removes it from its place: a failure in between leaves it twice, never zero times. Returns
    /// false, and leaves it there, if a publish interceptor has kept it back. A held job was already published: the
    /// interceptors do not see it again.
    pub fn requeue(&self) -> Result<bool> {
        let published = self.catalog.publish(&self.raw, !matches!(self.place, Place::Held(_)))?.is_some();
        if published {
            self.remove()?;
        }
        Ok(published)
    }

    /// Returns false if it is no longer there.
    pub fn remove(&self) -> Result<bool> {
        let command = match &self.place {
            // Not safe to repeat: a list can hold the same bytes twice.
            Place::Channel(key) => command!("LREM", key, 1i64, &self.raw),
            Place::Set(key) | Place::Held(key) => command!("ZREM", *key, &self.raw).idempotent(),
        };
        Ok(self.catalog.pool.call(command)?.int().unwrap_or_default() > 0)
    }
}

/// What could not be read as a job: a member of the planned or failed ones, or an entry of a channel.
#[derive(Clone)]
pub struct QuarantinedEntry {
    catalog: Catalog,
    id: String,
    raw: Vec<u8>,
    details: Job,
}

impl QuarantinedEntry {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn raw(&self) -> &[u8] {
        &self.raw
    }

    /// Where it was: a key of Redis.
    pub fn source(&self) -> String {
        self.details.text("source").unwrap_or_default()
    }

    /// A fixed code: `invalid_json`, `not_an_object`, `missing_id`, `missing_channel`, `invalid_task`, `invalid_arguments`,
    /// `unencodable` or `invalid_envelope`.
    pub fn reason(&self) -> String {
        self.details.text("reason").unwrap_or_default()
    }

    /// `job_id`, `channel`, `task` or `quarantined_ms`, if they could be read.
    pub fn detail(&self, name: &str) -> Option<Value> {
        self.details.value(name)
    }

    pub fn delete(&self) -> Result<bool> {
        let commands = [
            command!("HDEL", keyspace::QUARANTINE_RAW, &self.id).idempotent(),
            command!("HDEL", keyspace::QUARANTINE_META, &self.id).idempotent(),
        ];
        Ok(self.catalog.pool.pipeline(&commands)?.first().and_then(Reply::int) == Some(1))
    }

    /// Publishes a corrected document like any new job, then deletes the entry. Returns false, and keeps it, if a publish
    /// interceptor has kept the job back.
    pub fn requeue(&self, document: &Value) -> Result<bool> {
        let published = self.catalog.publish(document.to_string().as_bytes(), true)?.is_some();
        if published {
            self.delete()?;
        }
        Ok(published)
    }
}

/// A server that is alive.
#[derive(Clone)]
pub struct Node {
    catalog: Catalog,
    pub identity: String,
    pub hostname: String,
    pub pid: u32,
    pub channels: Vec<String>,
    pub concurrency: u64,
    /// The number of its workers that run a job.
    pub busy: u64,
    pub quiet: bool,
    /// Its last beat (Unix seconds, by its own clock).
    pub seen_at: f64,
}

impl Node {
    /// It takes no more jobs, and ends those that run.
    pub fn pause(&self) -> Result<()> {
        self.signal("TSTP")
    }

    /// It ends, like after SIGTERM.
    pub fn shutdown(&self) -> Result<()> {
        self.signal("TERM")
    }

    fn signal(&self, name: &str) -> Result<()> {
        self.catalog.pool.call(command!("LPUSH", keyspace::node_signals(&self.identity), name)).map(drop)
    }

    /// The jobs that it runs, as of its last beat.
    pub fn running(&self) -> Result<Vec<RunningJob>> {
        let jobs = self.catalog.pool.call(command!("HGETALL", keyspace::node_work(&self.identity)))?;
        let jobs = jobs.pairs().fits("HGETALL")?.into_iter();
        Ok(jobs
            .map(|(worker, details)| {
                let details = Job::object(&details.bytes().unwrap_or_default()).unwrap_or_default();
                RunningJob {
                    worker: String::from_utf8_lossy(&worker).into_owned(),
                    id: details.text("job_id").or_else(|| details.raw("job_id").map(str::to_string)).unwrap_or_default(),
                    channel: details.text("channel").unwrap_or_default(),
                    attempt: details.number("attempt").unwrap_or(1.0) as u32,
                    started_at: details.number("started_at").unwrap_or_default(),
                }
            })
            .collect())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct RunningJob {
    pub worker: String,
    pub id: String,
    pub channel: String,
    pub attempt: u32,
    /// Unix seconds, by the clock of its server.
    pub started_at: f64,
}
