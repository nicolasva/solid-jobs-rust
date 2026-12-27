//! Which backend has the jobs of which channel.

use crate::backend::{Backend, Capability, Claim, JobInfo, MemoryBackend, NewJob, Pushed, QueueStats, SolidEngineBackend};
use crate::config::{BackendOptions, Config, Level};
use crate::error::{Error, Result};
use crate::redis::{RedisBackend, RedisUrl};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// How long the answer to a comparison of two Redis is kept.
const COMPARISON_TTL: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub(crate) enum Store {
    Redis(Arc<RedisBackend>),
    Other(Arc<dyn Backend>),
}

impl Store {
    fn open(config: &Config, options: &BackendOptions) -> Result<Self> {
        let url = options.url.as_str();
        if RedisUrl::is_one(url) {
            return Ok(Store::Redis(Arc::new(RedisBackend::connect(config, url)?)));
        }
        if url.starts_with("memory://") {
            return Ok(Store::Other(Arc::new(MemoryBackend::new(config.lease_ms))));
        }
        Ok(Store::Other(Arc::new(SolidEngineBackend::connect(
            url,
            options.auth_token.clone(),
            config.channel_ids.clone(),
            config.lease_ms,
            config.request_timeout,
        )?)))
    }

    pub(crate) fn backend(self) -> Arc<dyn Backend> {
        match self {
            Store::Redis(backend) => backend,
            Store::Other(backend) => backend,
        }
    }
}

struct Place {
    options: BackendOptions,
    /// Opened when it is needed for the first time.
    store: Mutex<Option<Store>>,
}

/// Whether two addresses lead to one Redis database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Comparison {
    Same,
    Other,
    Unknown,
}

pub(crate) struct Routes {
    config: Config,
    /// The backend of the channels without another one.
    default: String,
    places: BTreeMap<String, Place>,
    comparisons: Mutex<HashMap<(String, String), (Comparison, Instant)>>,
}

impl Routes {
    pub(crate) fn new(config: &Config) -> Self {
        let default = config.default_backend().to_string();
        let first = BackendOptions { url: config.url.clone(), auth_token: config.auth_token.clone() };
        let places = config.backends.clone().into_iter().chain([(default.clone(), first)]);
        let places = places.map(|(name, options)| (name, Place { options, store: Mutex::default() })).collect();
        Self { config: config.clone(), default, places, comparisons: Mutex::default() }
    }

    /// Whether all channels are in one backend.
    pub(crate) fn is_single(&self) -> bool {
        self.config.channel_backends.values().all(|name| *name == self.default)
    }

    pub(crate) fn name_for(&self, channel: &str) -> &str {
        self.config.channel_backends.get(channel).unwrap_or(&self.default)
    }

    pub(crate) fn store(&self, name: &str) -> Result<Store> {
        let place = self.places.get(name).ok_or_else(|| Error::Config(format!("unknown backend: {name}")))?;
        let mut store = place.store.lock().unwrap_or_else(PoisonError::into_inner);
        if store.is_none() {
            *store = Some(Store::open(&self.config, &place.options)?);
        }
        store.clone().ok_or_else(|| Error::Config(format!("unknown backend: {name}")))
    }

    pub(crate) fn default_store(&self) -> Result<Store> {
        self.store(&self.default)
    }

    fn backend_for(&self, channel: &str) -> Result<Arc<dyn Backend>> {
        Ok(self.store(self.name_for(channel))?.backend())
    }

    pub(crate) fn is_redis(&self, name: &str) -> bool {
        self.places.get(name).is_some_and(|place| RedisUrl::is_one(&place.options.url))
    }

    pub(crate) fn redis(&self, name: &str) -> Result<Arc<RedisBackend>> {
        match self.store(name)? {
            Store::Redis(backend) => Ok(backend),
            Store::Other(_) => Err(Error::Config(format!("the backend {name} is no Redis"))),
        }
    }

    /// The name of the Redis that a catalogue shows if nobody chooses one.
    pub(crate) fn first_redis(&self) -> Option<&str> {
        let names = [&self.default].into_iter().chain(self.places.keys());
        names.map(String::as_str).find(|name| self.is_redis(name))
    }

    /// Whether the jobs of this channel are in the Redis of this backend. When this cannot be found out, they are held where
    /// they are.
    pub(crate) fn is_in(&self, channel: &str, redis: &str) -> bool {
        let name = self.name_for(channel);
        self.is_redis(name) && self.compare(redis, name) == Comparison::Same
    }

    /// The addresses are compared first. Two different ones for the same database (`localhost` instead of `127.0.0.1`) are
    /// recognised by a short-lived key, which is written through the first one and read through the second one.
    pub(crate) fn compare(&self, first: &str, second: &str) -> Comparison {
        if first == second {
            return Comparison::Same;
        }
        let pair = (first.to_string(), second.to_string());
        let known = self.comparisons.lock().unwrap_or_else(PoisonError::into_inner).get(&pair).copied();
        if let Some((answer, _)) = known.filter(|(_, until)| Instant::now() < *until) {
            return answer;
        }
        let answer = self.probe(first, second).unwrap_or_else(|error| {
            let message = format!(
                "could not compare the Redis of the backends {first} and {second}: {error}. The due jobs of {second} are held, \
                 and the comparison is repeated after {} s. If they are two different ones, this server does not run its jobs",
                COMPARISON_TTL.as_secs()
            );
            self.config.log(Level::Warning, &message);
            Comparison::Unknown
        });
        let until = Instant::now() + COMPARISON_TTL;
        self.comparisons.lock().unwrap_or_else(PoisonError::into_inner).insert(pair, (answer, until));
        answer
    }

    fn probe(&self, first: &str, second: &str) -> Result<Comparison> {
        let (first, second) = (self.redis(first)?, self.redis(second)?);
        if first.url().server() == second.url().server() || first.shares_keys_with(&second)? {
            return Ok(Comparison::Same);
        }
        Ok(Comparison::Other)
    }

    /// The address of a Redis, to show it.
    pub(crate) fn address(&self, name: &str) -> String {
        self.redis(name).map_or_else(|_| name.to_string(), |redis| redis.url().public())
    }

    /// The backend that can cancel a job or look for it: the SolidEngine, if there is one.
    fn engine(&self) -> Result<Arc<dyn Backend>> {
        let names = [&self.default].into_iter().chain(self.places.keys());
        let name = names.map(String::as_str).find(|name| !self.is_redis(name));
        Ok(self.store(name.unwrap_or(&self.default))?.backend())
    }

    /// Calls the backend of each job once for all its jobs, and returns the results in the order of the jobs.
    fn for_each_backend(
        &self,
        jobs: &[NewJob],
        mut publish: impl FnMut(&dyn Backend, &[NewJob]) -> Vec<Result<Pushed>>,
    ) -> Vec<Result<Pushed>> {
        let mut groups: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
        for (index, job) in jobs.iter().enumerate() {
            groups.entry(self.name_for(&job.envelope.channel)).or_default().push(index);
        }
        let mut results: Vec<_> = jobs.iter().map(|_| None).collect();
        for (name, indexes) in groups {
            let group: Vec<NewJob> = indexes.iter().map(|index| jobs[*index].clone()).collect();
            let published = match self.store(name) {
                Ok(store) => publish(store.backend().as_ref(), &group),
                Err(error) => {
                    let message = error.to_string();
                    std::iter::once(error).chain(std::iter::repeat_with(|| Error::Config(message.clone()))).map(Err).take(group.len()).collect()
                }
            };
            for (index, result) in indexes.into_iter().zip(published) {
                results[index] = Some(result);
            }
        }
        let missing = || Err(Error::Protocol("the backend gave no result for a job".into()));
        results.into_iter().map(|result| result.unwrap_or_else(missing)).collect()
    }
}

impl Backend for Routes {
    fn push(&self, job: &NewJob) -> Result<Pushed> {
        self.backend_for(&job.envelope.channel)?.push(job)
    }

    fn push_many(&self, jobs: &[NewJob]) -> Vec<Result<Pushed>> {
        self.for_each_backend(jobs, |backend, jobs| backend.push_many(jobs))
    }

    fn publish(&self, job: &NewJob, announce: &mut dyn FnMut()) -> Result<Pushed> {
        self.backend_for(&job.envelope.channel)?.publish(job, announce)
    }

    fn publish_many(&self, jobs: &[NewJob], announce: &mut dyn FnMut(&NewJob)) -> Vec<Result<Pushed>> {
        self.for_each_backend(jobs, |backend, jobs| backend.publish_many(jobs, announce))
    }

    fn claim(&self, channel: &str) -> Result<Option<Claim>> {
        self.backend_for(channel)?.claim(channel)
    }

    fn claim_batch(&self, channel: &str, max: usize) -> Result<Vec<Claim>> {
        self.backend_for(channel)?.claim_batch(channel, max)
    }

    fn ack(&self, claim: &Claim) -> Result<()> {
        self.backend_for(&claim.channel)?.ack(claim)
    }

    fn retry(&self, claim: &Claim, delay: Option<Duration>) -> Result<()> {
        self.backend_for(&claim.channel)?.retry(claim, delay)
    }

    fn fail(&self, claim: &Claim) -> Result<()> {
        self.backend_for(&claim.channel)?.fail(claim)
    }

    fn extend_lease(&self, claim: &Claim) -> Result<u64> {
        self.backend_for(&claim.channel)?.extend_lease(claim)
    }

    fn get_job(&self, id: &str) -> Result<JobInfo> {
        self.engine()?.get_job(id)
    }

    fn cancel(&self, id: &str) -> Result<()> {
        self.engine()?.cancel(id)
    }

    fn stats(&self, channel: Option<&str>) -> Result<QueueStats> {
        match channel {
            Some(name) => self.backend_for(name)?.stats(channel),
            None => self.engine()?.stats(None),
        }
    }

    fn lease_ms(&self) -> u32 {
        self.config.lease_ms
    }

    /// Those that all channels have.
    fn capabilities(&self) -> &'static [Capability] {
        &[Capability::Scheduling, Capability::CrashRecovery]
    }
}
