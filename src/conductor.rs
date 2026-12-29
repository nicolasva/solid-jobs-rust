use crate::client::Client;
use crate::config::Channel;
use crate::envelope::now_secs;
use crate::error::{Error, Result};
use crate::redis::{Server, Shared, Signal};
use crate::registry::Registry;
use crate::routes::{Comparison, Routes};
use crate::supervision::keep;
use crate::worker::{Counters, Heartbeat, Worker};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Runs `config.concurrency` worker threads against each backend that has some of its channels.
pub struct Conductor {
    stop: Arc<Signal>,
    paused: Arc<AtomicBool>,
    interrupted: Arc<AtomicBool>,
    counters: Arc<Counters>,
    handles: Vec<JoinHandle<()>>,
    /// The workers of the channels in Redis, their scheduler and their heartbeat.
    redis: Option<Server>,
    client: Client,
}

impl Conductor {
    pub fn start(client: Client, registry: Registry) -> Result<Self> {
        client.config.validate()?;
        let registry = Arc::new(registry);
        let stop = Arc::new(Signal::default());
        let paused = Arc::new(AtomicBool::new(false));
        let interrupted = Arc::new(AtomicBool::new(false));
        let counters = Arc::new(Counters::default());
        let (engines, redis) = parts(&client)?;
        let redis = redis.map(|(name, channels)| {
            let routes = client.routes.clone().ok_or(Error::NotSupported("redis"))?;
            let mut shared = Shared::new(client.config.clone(), routes, &name, channels, registry.clone())?;
            (shared.paused, shared.interrupted) = (paused.clone(), interrupted.clone());
            shared.mixed = !engines.is_empty();
            shared.counters = counters.clone();
            Server::start(shared)
        });
        let mut conductor =
            Self { stop, paused, interrupted, counters, handles: Vec::new(), redis: redis.transpose()?, client };
        for (name, engine) in engines {
            if let Err(error) = conductor.start_workers(&name, engine, &registry) {
                conductor.stop();
                return Err(error);
            }
        }
        // No job in Redis runs before all parts of the server are ready.
        if let Some(redis) = &conductor.redis {
            redis.begin();
        }
        Ok(conductor)
    }

    /// The workers of one backend other than Redis, which has this name.
    fn start_workers(&mut self, name: &str, client: Client, registry: &Arc<Registry>) -> Result<()> {
        let Self { stop, paused, interrupted, counters, .. } = &*self;
        let heartbeat = Arc::new(Heartbeat::default());
        let workers: Vec<_> = (0..client.config.concurrency)
            .map(|id| {
                Arc::new(Worker {
                    id,
                    name: format!("worker {name}:{id}"),
                    client: client.clone(),
                    registry: registry.clone(),
                    stop: stop.clone(),
                    paused: paused.clone(),
                    interrupted: interrupted.clone(),
                    counters: counters.clone(),
                    heartbeat: heartbeat.clone(),
                    done: Default::default(),
                })
            })
            .collect();
        let handles = workers
            .iter()
            .cloned()
            .map(|worker| {
                std::thread::Builder::new().name(format!("solid-jobs-{}", worker.id)).spawn(move || worker.run())
            })
            // Without `prefetch`, no acknowledgement waits.
            .chain((client.config.prefetch > 1).then(|| {
                let (workers, client, stop) = (workers.clone(), client.clone(), stop.clone());
                let name = format!("acknowledgements {name}");
                std::thread::Builder::new().name("solid-jobs-acks".into()).spawn(move || {
                    let work = || Worker::flush_late_acks(&workers, &client, &stop);
                    keep(&client.config, &name, None, &stop, work, || None)
                })
            }))
            .chain(std::iter::once({
                let (client, stop, heartbeat) = (client.clone(), stop.clone(), heartbeat.clone());
                let name = format!("heartbeat {name}");
                std::thread::Builder::new().name("solid-jobs-heartbeat".into()).spawn(move || {
                    keep(&client.config, &name, None, &stop, || heartbeat.run(&client, &stop), || None)
                })
            }))
            .collect::<std::io::Result<Vec<_>>>()?;
        self.handles.extend(handles);
        Ok(())
    }

    /// Workers stop taking new jobs; running ones finish.
    pub fn pause(&self) {
        self.paused.store(true, Ordering::Release);
    }

    pub fn resume(&self) {
        self.paused.store(false, Ordering::Release);
    }

    pub fn processed(&self) -> u64 {
        self.counters.processed.load(Ordering::Relaxed)
    }

    pub fn failed(&self) -> u64 {
        self.counters.failed.load(Ordering::Relaxed)
    }

    /// The next signal that a console has sent to this server through Redis, see
    /// [`Node`](crate::redis::catalog::Node): `TSTP` asks for a pause, `TERM` for the end, `TTIN` for its status.
    pub fn remote_signal(&self) -> Option<String> {
        self.redis.as_ref()?.next_signal()
    }

    /// What the server does, in one line: its counters, and the jobs from Redis that run.
    pub fn status(&self) -> String {
        let paused = if self.paused.load(Ordering::Acquire) { ", paused" } else { "" };
        let mut status = format!("processed {}, failed {}{paused}", self.processed(), self.failed());
        for (id, channel, started_at) in self.redis.iter().flat_map(Server::running) {
            status.push_str(&format!(", runs {id} (channel {channel}) for {:.1} s", now_secs() - started_at));
        }
        status
    }

    /// How this server is called in Redis, if it has channels there.
    pub fn identity(&self) -> Option<&str> {
        Some(&self.redis.as_ref()?.shared().identity)
    }

    /// Graceful stop: no new claims, wait up to `shutdown_timeout`, then flag running tasks as
    /// interrupted and give them a short grace period. Returns false if some workers are still
    /// busy; their jobs are redelivered after the lease expires.
    ///
    /// Jobs in Redis have no lease. One that returns an error after it was interrupted goes back to its channel, and this is
    /// no failure. One that does not end stays with this server until its process ends: another server then gives it back.
    pub fn stop(self) -> bool {
        self.stop.set();
        if let Some(redis) = &self.redis {
            redis.ask_to_stop();
        }
        let all_done = |c: &Self| {
            c.handles.iter().all(|h| h.is_finished()) && c.redis.as_ref().is_none_or(Server::are_workers_done)
        };
        let deadline = Instant::now() + self.client.config.shutdown_timeout;
        while !all_done(&self) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        if !all_done(&self) {
            self.interrupted.store(true, Ordering::Release);
            let grace = Instant::now() + Duration::from_millis(500);
            while !all_done(&self) && Instant::now() < grace {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        let mut clean = true;
        for handle in self.handles {
            if handle.is_finished() {
                let _ = handle.join();
            } else {
                clean = false;
            }
        }
        clean & self.redis.is_none_or(Server::finish)
    }
}

/// What runs the channels of a server: a client for each backend other than Redis, with its name and its channels, and the name
/// of the Redis with its own ones.
type Parts = (Vec<(String, Client)>, Option<(String, Vec<Channel>)>);

fn parts(client: &Client) -> Result<Parts> {
    let Some(routes) = &client.routes else {
        return Ok((vec![(client.config.default_backend().into(), client.clone())], None));
    };
    let mut groups: Vec<(&str, Vec<Channel>)> = Vec::new();
    for channel in &client.config.channels {
        let name = routes.name_for(&channel.name);
        match groups.iter_mut().find(|(known, _)| *known == name) {
            Some((_, channels)) => channels.push(channel.clone()),
            None => groups.push((name, vec![channel.clone()])),
        }
    }
    let mut engines = Vec::new();
    let mut redis: Option<(String, Vec<Channel>)> = None;
    let mut elsewhere = Vec::new();
    // The Redis of the url is the one of the server, if some of its channels are there.
    groups.sort_by_key(|(name, _)| *name != client.config.default_backend());
    for (name, channels) in groups {
        if !routes.is_redis(name) {
            let mut config = (*client.config).clone();
            config.channels = channels;
            let backend = routes.store(name)?.backend();
            engines.push((name.to_string(), Client { config: Arc::new(config), backend, routes: None }));
            continue;
        }
        match &mut redis {
            None => redis = Some((name.to_string(), channels)),
            Some((first, _)) if routes.compare(first, name) == Comparison::Other => elsewhere.push((name, channels)),
            Some((_, all)) => all.extend(channels),
        }
    }
    match redis {
        Some((first, _)) if !elsewhere.is_empty() => Err(two_redis(routes, &first, &elsewhere)),
        redis => Ok((engines, redis)),
    }
}

/// The scheduler and the workers of a server only read one Redis. In another one, the jobs of its channels would wait for ever.
fn two_redis(routes: &Routes, first: &str, elsewhere: &[(&str, Vec<Channel>)]) -> Error {
    let places: Vec<String> = elsewhere
        .iter()
        .flat_map(|(name, channels)| {
            let address = routes.address(name);
            channels.iter().map(move |channel| format!("{} (backend {name}, {address})", channel.name))
        })
        .collect();
    Error::Config(format!(
        "this server only reads one Redis, {}. The jobs of some of its channels are in another one, where they would wait for \
         ever: {}. Take these channels out, and start a server for that Redis",
        routes.address(first),
        places.join(", ")
    ))
}
