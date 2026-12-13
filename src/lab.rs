use crate::backend::{Backend, MemoryBackend};
use crate::client::Client;
use crate::envelope::Envelope;
use crate::error::{Result, TaskError};
use crate::executor::Executor;
use crate::registry::Registry;
use crate::task::Context;
use crate::Config;
use std::sync::Arc;

/// In-memory harness for tests: jobs are captured on publish and run synchronously.
pub struct Lab {
    client: Client,
    backend: Arc<MemoryBackend>,
    registry: Registry,
}

impl Lab {
    pub fn new(config: Config, registry: Registry) -> Result<Self> {
        let backend = Arc::new(MemoryBackend::new(config.lease_ms));
        let client = Client::with_backend(config, backend.clone() as Arc<dyn Backend>)?;
        Ok(Self { client, backend, registry })
    }

    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Envelopes published and not yet executed.
    pub fn captured(&self) -> Vec<Envelope> {
        self.backend.pending()
    }

    /// Runs the next ready job on the calling thread. `None` when nothing is ready.
    pub fn execute_next(&self) -> Option<std::result::Result<(), TaskError>> {
        let channels: Vec<String> = self.client.config.channels.iter().map(|c| c.name.clone()).collect();
        for channel in channels {
            if let Ok(Some(claim)) = self.backend.claim(&channel) {
                let ctx = Context::new(claim.envelope.clone());
                let result = Executor::new(&self.client.config, &self.registry).execute(&claim.envelope, &ctx);
                let _ = if result.is_ok() { self.backend.ack(&claim) } else { self.backend.fail(&claim) };
                return Some(result);
            }
        }
        None
    }

    /// Runs every ready job; returns how many ran and how many failed.
    pub fn drain(&self) -> (usize, usize) {
        let (mut ran, mut failed) = (0, 0);
        while let Some(result) = self.execute_next() {
            ran += 1;
            failed += result.is_err() as usize;
        }
        (ran, failed)
    }

    pub fn clear(&self) {
        self.backend.clear();
    }
}
