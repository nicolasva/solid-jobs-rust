use crate::client::Client;
use crate::error::Result;
use crate::registry::Registry;
use crate::worker::{Counters, Heartbeat, Worker};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Runs `config.concurrency` worker threads against one backend.
pub struct Conductor {
    stop: Arc<AtomicBool>,
    paused: Arc<AtomicBool>,
    interrupted: Arc<AtomicBool>,
    counters: Arc<Counters>,
    handles: Vec<JoinHandle<()>>,
    client: Client,
}

impl Conductor {
    pub fn start(client: Client, registry: Registry) -> Result<Self> {
        client.config.validate()?;
        let registry = Arc::new(registry);
        let stop = Arc::new(AtomicBool::new(false));
        let paused = Arc::new(AtomicBool::new(false));
        let interrupted = Arc::new(AtomicBool::new(false));
        let counters = Arc::new(Counters::default());
        let heartbeat = Arc::new(Heartbeat::default());
        let handles = (0..client.config.concurrency)
            .map(|id| {
                let worker = Worker {
                    id,
                    client: client.clone(),
                    registry: registry.clone(),
                    stop: stop.clone(),
                    paused: paused.clone(),
                    interrupted: interrupted.clone(),
                    counters: counters.clone(),
                    heartbeat: heartbeat.clone(),
                };
                std::thread::Builder::new().name(format!("solid-jobs-{id}")).spawn(move || worker.run())
            })
            .chain(std::iter::once({
                let (client, stop, heartbeat) = (client.clone(), stop.clone(), heartbeat.clone());
                std::thread::Builder::new().name("solid-jobs-heartbeat".into()).spawn(move || heartbeat.run(&client, &stop))
            }))
            .collect::<std::io::Result<Vec<_>>>()?;
        Ok(Self { stop, paused, interrupted, counters, handles, client })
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

    /// Graceful stop: no new claims, wait up to `shutdown_timeout`, then flag running tasks as
    /// interrupted and give them a short grace period. Returns false if some workers are still
    /// busy; their jobs are redelivered after the lease expires.
    pub fn stop(self) -> bool {
        self.stop.store(true, Ordering::Release);
        let all_done = |c: &Self| c.handles.iter().all(|h| h.is_finished());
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
        clean
    }
}
