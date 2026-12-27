//! The jobs of a Redis, behind the interface of all backends.

use super::barrier;
use super::keyspace;
use super::pool::Pool;
use super::publisher::persist;
use super::sidecar::Sidecar;
use super::value::command;
use super::RedisUrl;
use crate::backend::{Backend, Capability, Claim, NewJob, Pushed};
use crate::config::{Config, Level};
use crate::error::{Error, RedisFailure, Result};
use std::sync::Arc;
use std::time::Duration;

const READY_AT_ONCE: usize = 1_000;
const PLANNED_AT_ONCE: usize = 100;

/// Redis backend: it publishes and plans jobs. The [`Conductor`](crate::Conductor) runs them with its own workers, which keep
/// the jobs in Redis while they run; there are no leases. `claim`, `ack`, `cancel` and `stats` are not supported: see
/// [`Client::catalog`](crate::Client::catalog) to look at the jobs.
pub struct RedisBackend {
    url: RedisUrl,
    pool: Arc<Pool>,
    config: Config,
}

impl RedisBackend {
    /// Starts the Ruby process that speaks to Redis, or uses the one that this process already has for this address, and asks
    /// Redis for a first answer.
    pub fn connect(config: &Config, url: &str) -> Result<Self> {
        let url = RedisUrl::new(url)?;
        let sidecar = Sidecar::shared(&url.for_ruby(), &config.ruby_command);
        sidecar.ensure()?;
        let pool = Arc::new(Pool::new(sidecar));
        pool.call(command!("PING"))?;
        Ok(Self { url, pool, config: config.clone() })
    }

    pub(crate) fn pool(&self) -> &Arc<Pool> {
        &self.pool
    }

    pub(crate) fn url(&self) -> &RedisUrl {
        &self.url
    }

    /// Whether what is written here can be read there: they are the same database.
    pub(crate) fn shares_keys_with(&self, other: &Self) -> Result<bool> {
        let token = super::token();
        let key = format!("{}{token}", keyspace::PROBE_PREFIX);
        self.pool.call(command!("SET", &key, &token, "PX", 10_000u64))?;
        let read = other.pool.call(command!("GET", &key));
        let _ = self.pool.call(command!("DEL", &key)); // it expires
        Ok(read?.text() == Some(&token))
    }
}

impl Backend for RedisBackend {
    fn push(&self, job: &NewJob) -> Result<Pushed> {
        self.publish(job, &mut || {})
    }

    fn push_many(&self, jobs: &[NewJob]) -> Vec<Result<Pushed>> {
        self.publish_many(jobs, &mut |_| {})
    }

    fn publish(&self, job: &NewJob, announce: &mut dyn FnMut()) -> Result<Pushed> {
        let mut results = self.publish_many(std::slice::from_ref(job), &mut |_| announce());
        results.pop().unwrap_or_else(|| Err(Error::InvalidJob("nothing to publish".into())))
    }

    /// The jobs are stored, then announced, and only then the workers can take them.
    fn publish_many(&self, jobs: &[NewJob], announce: &mut dyn FnMut(&NewJob)) -> Vec<Result<Pushed>> {
        let mut results = Vec::with_capacity(jobs.len());
        let at_once = if jobs.iter().any(|job| job.run_at.is_some()) { PLANNED_AT_ONCE } else { READY_AT_ONCE };
        let mut groups = jobs.chunks(at_once);
        for group in groups.by_ref() {
            match persist(&self.pool, group) {
                Ok(barriers) => {
                    group.iter().for_each(&mut *announce);
                    if let Err(error) = barrier::release(&self.pool, &barriers) {
                        // The jobs are published: an error would make the caller publish them again.
                        let message =
                            format!("could not release published jobs, they wait until their barriers expire: {error}");
                        self.config.log(Level::Warning, &message);
                    }
                    results.extend(group.iter().map(|job| Ok(Pushed { id: job.envelope.id.clone(), duplicate: false })));
                }
                Err(error) => {
                    results.extend(group.iter().map(|_| Err(again(&error))));
                    break;
                }
            }
        }
        for _ in groups.flatten() {
            let message = "not published: an earlier part of the batch has failed";
            results.push(Err(Error::redis(RedisFailure::Command, message, false)));
        }
        results
    }

    fn claim(&self, _channel: &str) -> Result<Option<Claim>> {
        Err(Error::NotSupported("claim"))
    }

    fn ack(&self, _claim: &Claim) -> Result<()> {
        Err(Error::NotSupported("ack"))
    }

    fn retry(&self, _claim: &Claim, _delay: Option<Duration>) -> Result<()> {
        Err(Error::NotSupported("retry"))
    }

    fn fail(&self, _claim: &Claim) -> Result<()> {
        Err(Error::NotSupported("fail"))
    }

    fn extend_lease(&self, _claim: &Claim) -> Result<u64> {
        Err(Error::NotSupported("extend_lease"))
    }

    /// There are none.
    fn lease_ms(&self) -> u32 {
        0
    }

    fn capabilities(&self) -> &'static [Capability] {
        &[Capability::Scheduling, Capability::CrashRecovery]
    }
}

/// The same error for each job of a request.
fn again(error: &Error) -> Error {
    match error {
        Error::Redis { failure, message, outcome_unknown } => Error::redis(*failure, message, *outcome_unknown),
        other => Error::InvalidJob(other.to_string()),
    }
}
