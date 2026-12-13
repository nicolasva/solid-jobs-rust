use crate::error::{Error, Result};
use crate::instrumentation::{Notification, Subscriber};
use crate::interceptor::{ExecuteInterceptor, PublishInterceptor};
use crate::options::TaskOptions;
use std::collections::HashMap;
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

#[derive(Clone)]
pub struct Config {
    /// `unix:///path/to.sock`, `tcp://host:port` or `memory://` (tests).
    pub url: String,
    pub auth_token: Option<String>,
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
    pub(crate) publish_interceptors: Vec<Arc<dyn PublishInterceptor>>,
    pub(crate) execute_interceptors: Vec<Arc<dyn ExecuteInterceptor>>,
    pub(crate) subscribers: Vec<Subscriber>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            url: "memory://".into(),
            auth_token: None,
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
        Ok(())
    }

    /// Weighted list used for round-robin: `[("a", 2), ("b", 1)]` -> `a a b`.
    pub(crate) fn weighted_channels(&self) -> Vec<String> {
        self.channels.iter().flat_map(|c| std::iter::repeat(c.name.clone()).take(c.weight as usize)).collect()
    }
}
