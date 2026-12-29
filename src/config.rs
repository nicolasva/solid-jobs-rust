use crate::error::{Error, Result};
use crate::instrumentation::{Notification, Subscriber};
use crate::interceptor::{ExecuteInterceptor, PublishInterceptor};
use crate::options::TaskOptions;
use crate::redis::RedisUrl;
use std::collections::{BTreeMap, HashMap};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChannelOrder {
    /// Bounded weighted round-robin.
    Weighted,
    /// Declaration order: the first channel with work wins.
    Priority,
    /// Random start in the weighted list.
    Shuffle,
}

impl std::str::FromStr for ChannelOrder {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "weighted" => Ok(Self::Weighted),
            "priority" => Ok(Self::Priority),
            "shuffle" => Ok(Self::Shuffle),
            other => Err(Error::Config(format!("unknown channel order: {other}"))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Channel {
    pub name: String,
    pub weight: u32,
}

/// Where a named backend is, see [`Config::backend`].
#[derive(Clone)]
pub struct BackendOptions {
    /// Like [`Config::url`].
    pub url: String,
    /// For a SolidEngine. The one of the configuration is not sent to the named backends.
    pub auth_token: Option<String>,
}

impl BackendOptions {
    pub fn new(url: impl Into<String>) -> Self {
        Self { url: url.into(), auth_token: None }
    }

    pub fn auth_token(mut self, token: impl Into<String>) -> Self {
        self.auth_token = Some(token.into());
        self
    }
}

impl<T: Into<String>> From<T> for BackendOptions {
    fn from(url: T) -> Self {
        Self::new(url)
    }
}

/// How serious a message is, see [`Config::logger`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    Warning,
    Error,
}

type Logger = Arc<dyn Fn(Level, &str) + Send + Sync>;

#[derive(Clone)]
pub struct Config {
    /// Where the jobs are: `unix:///path/to.sock` or `tcp://host:port` for a SolidEngine, `redis://host:port/database`,
    /// `rediss://` or `redis+unix:///path/to.sock` for a Redis, `memory://` for tests.
    pub url: String,
    pub auth_token: Option<String>,
    /// Other backends, by name.
    pub backends: BTreeMap<String, BackendOptions>,
    /// The channels whose jobs are in another backend than the one of `url`: channel -> name.
    pub channel_backends: BTreeMap<String, String>,
    pub channels: Vec<Channel>,
    pub channel_order: ChannelOrder,
    /// Worker threads, one engine connection each.
    pub concurrency: usize,
    pub shutdown_timeout: Duration,
    pub lease_ms: u32,
    /// Pin channel name -> engine channel id in production (default: CRC32 of the name).
    pub channel_ids: HashMap<String, u16>,
    pub default_task_options: TaskOptions,
    pub retry_base_delay: f64,
    pub retry_max_delay: f64,
    pub request_timeout: Duration,
    pub idle_sleep: Duration,
    /// Jobs reserved per round trip (and acknowledged together). 1 = one job at a time, strict
    /// channel order. Prefetched jobs keep their lease alive but wait behind earlier ones.
    pub prefetch: usize,
    /// The Ruby that has the gem `solid-redis`, for the jobs in Redis (default: `$SOLID_JOBS_RUBY`, or `ruby`).
    pub ruby_command: Vec<String>,
    /// How often a server looks for due jobs in Redis, on average.
    pub poll_interval: Duration,
    /// Redis keeps each job until it is finished, so that it is not lost with its server. Without it, a job costs less.
    pub reliable_fetch: bool,
    /// How many times a job in Redis comes back after its server has ended while it was running. After one more, it goes to the
    /// discarded jobs. None: each time.
    pub max_crashes: Option<u32>,
    /// How many discarded jobs Redis keeps, and how long.
    pub discarded_limit: usize,
    pub discarded_retention: Duration,
    pub(crate) logger: Option<Logger>,
    pub(crate) publish_interceptors: Vec<Arc<dyn PublishInterceptor>>,
    pub(crate) execute_interceptors: Vec<Arc<dyn ExecuteInterceptor>>,
    pub(crate) subscribers: Vec<Subscriber>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            url: "memory://".into(),
            auth_token: None,
            backends: BTreeMap::new(),
            channel_backends: BTreeMap::new(),
            channels: vec![Channel { name: "default".into(), weight: 1 }],
            channel_order: ChannelOrder::Weighted,
            concurrency: 5,
            shutdown_timeout: Duration::from_secs(25),
            lease_ms: 30_000,
            channel_ids: HashMap::new(),
            default_task_options: TaskOptions::default().channel("default").max_failures(25),
            retry_base_delay: 15.0,
            retry_max_delay: 3_600.0,
            request_timeout: Duration::from_secs(5),
            idle_sleep: Duration::from_millis(20),
            prefetch: 1,
            ruby_command: std::env::var("SOLID_JOBS_RUBY")
                .ok()
                .map(|command| command.split_whitespace().map(str::to_string).collect())
                .filter(|command: &Vec<String>| !command.is_empty())
                .unwrap_or_else(|| vec!["ruby".into()]),
            poll_interval: Duration::from_secs(5),
            reliable_fetch: true,
            max_crashes: Some(3),
            discarded_limit: 10_000,
            discarded_retention: Duration::from_secs(180 * 24 * 60 * 60),
            logger: None,
            publish_interceptors: Vec::new(),
            execute_interceptors: Vec::new(),
            subscribers: Vec::new(),
        }
    }
}

impl Config {
    pub fn new(url: impl Into<String>) -> Self {
        Self { url: url.into(), ..Self::default() }
    }

    pub fn auth_token(mut self, token: impl Into<String>) -> Self {
        self.auth_token = Some(token.into());
        self
    }

    /// Another place for jobs, next to the one of `url`: an address, or [`BackendOptions`].
    ///
    /// The backend of `url` also has a name: `redis`, `solid_engine` or `memory`.
    pub fn backend(mut self, name: impl Into<String>, options: impl Into<BackendOptions>) -> Self {
        self.backends.insert(name.into(), options.into());
        self
    }

    /// The jobs of this channel are in the backend with this name.
    pub fn channel_backend(mut self, channel: impl Into<String>, backend: impl Into<String>) -> Self {
        self.channel_backends.insert(channel.into(), backend.into());
        self
    }

    /// `[("critical", 3), ("default", 1)]`
    pub fn channels<S: Into<String>>(mut self, channels: impl IntoIterator<Item = (S, u32)>) -> Self {
        self.channels = channels.into_iter().map(|(name, weight)| Channel { name: name.into(), weight }).collect();
        self
    }

    pub fn channel_order(mut self, order: ChannelOrder) -> Self {
        self.channel_order = order;
        self
    }

    pub fn concurrency(mut self, n: usize) -> Self {
        self.concurrency = n;
        self
    }

    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    pub fn lease_ms(mut self, ms: u32) -> Self {
        self.lease_ms = ms;
        self
    }

    pub fn channel_id(mut self, name: impl Into<String>, id: u16) -> Self {
        self.channel_ids.insert(name.into(), id);
        self
    }

    pub fn default_task_options(mut self, options: TaskOptions) -> Self {
        self.default_task_options = options;
        self
    }

    pub fn retry_delays(mut self, base: f64, max: f64) -> Self {
        self.retry_base_delay = base;
        self.retry_max_delay = max;
        self
    }

    pub fn prefetch(mut self, n: usize) -> Self {
        self.prefetch = n;
        self
    }

    pub fn idle_sleep(mut self, sleep: Duration) -> Self {
        self.idle_sleep = sleep;
        self
    }

    /// `["bundle", "exec", "ruby"]`
    pub fn ruby_command<S: Into<String>>(mut self, command: impl IntoIterator<Item = S>) -> Self {
        self.ruby_command = command.into_iter().map(Into::into).collect();
        self
    }

    pub fn poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    pub fn reliable_fetch(mut self, reliable: bool) -> Self {
        self.reliable_fetch = reliable;
        self
    }

    /// See [`Self::max_crashes`]: a number, or `None`.
    pub fn max_crashes(mut self, limit: impl Into<Option<u32>>) -> Self {
        self.max_crashes = limit.into();
        self
    }

    pub fn discarded(mut self, limit: usize, retention: Duration) -> Self {
        self.discarded_limit = limit;
        self.discarded_retention = retention;
        self
    }

    /// Receives the messages about Redis and about a part of the server that has failed, instead of the error output.
    pub fn logger(mut self, logger: impl Fn(Level, &str) + Send + Sync + 'static) -> Self {
        self.logger = Some(Arc::new(logger));
        self
    }

    pub(crate) fn log(&self, level: Level, message: &str) {
        match &self.logger {
            // It belongs to the application, and it must not end a part of the server.
            Some(logger) => drop(catch_unwind(AssertUnwindSafe(|| logger(level, message)))),
            None => eprintln!("solid-jobs: {message}"),
        }
    }

    /// Those of the discarded jobs up to this rank are too many.
    pub(crate) fn last_discarded_rank(&self) -> i64 {
        -(self.discarded_limit.min(i64::MAX as usize - 1) as i64 + 1)
    }

    /// The name of the backend of `url`.
    pub(crate) fn default_backend(&self) -> &'static str {
        if RedisUrl::is_one(&self.url) {
            "redis"
        } else if self.url.starts_with("memory://") {
            "memory"
        } else {
            "solid_engine"
        }
    }

    pub fn use_publish_interceptor(mut self, interceptor: impl PublishInterceptor + 'static) -> Self {
        self.publish_interceptors.push(Arc::new(interceptor));
        self
    }

    pub fn use_execute_interceptor(mut self, interceptor: impl ExecuteInterceptor + 'static) -> Self {
        self.execute_interceptors.push(Arc::new(interceptor));
        self
    }

    /// Receives lifecycle notifications (`job.enqueued`, `job.started`, ...).
    pub fn subscribe(mut self, subscriber: impl Fn(&Notification) + Send + Sync + 'static) -> Self {
        self.subscribers.push(Arc::new(subscriber));
        self
    }

    pub fn validate(&self) -> Result<()> {
        if self.concurrency == 0 {
            return Err(Error::Config("concurrency must be positive".into()));
        }
        if self.channels.is_empty() || self.channels.iter().any(|c| c.name.is_empty() || c.weight == 0) {
            return Err(Error::Config("channels need a name and a positive weight".into()));
        }
        if self.prefetch == 0 || self.prefetch > 1000 {
            return Err(Error::Config("prefetch must be between 1 and 1000".into()));
        }
        if self.lease_ms == 0 {
            return Err(Error::Config("lease_ms must be positive".into()));
        }
        if self.poll_interval.is_zero() {
            return Err(Error::Config("poll_interval must be positive".into()));
        }
        for url in self.backends.values().map(|backend| &backend.url).chain([&self.url]).filter(|url| RedisUrl::is_one(url)) {
            RedisUrl::new(url)?;
        }
        let default = self.default_backend();
        if self.backends.contains_key(default) {
            return Err(Error::Config(format!("the name {default} belongs to the backend of the url")));
        }
        let unknown = |name: &&String| *name != default && !self.backends.contains_key(*name);
        if let Some(name) = self.channel_backends.values().find(unknown) {
            return Err(Error::Config(format!("a channel is in the backend {name}, which is not defined")));
        }
        Ok(())
    }

    /// Weighted list used for round-robin: `[("a", 2), ("b", 1)]` -> `a a b`.
    pub(crate) fn weighted_channels(&self) -> Vec<String> {
        self.channels.iter().flat_map(|c| std::iter::repeat(c.name.clone()).take(c.weight as usize)).collect()
    }
}
