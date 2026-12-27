//! Storage/execution backends. Delivery is at-least-once; differences in guarantees are
//! exposed through [`Backend::capabilities`] instead of being hidden.

mod memory;
mod solid_engine;

pub use memory::MemoryBackend;
pub use crate::redis::RedisBackend;
pub use solid_engine::SolidEngineBackend;

use crate::envelope::Envelope;
use crate::error::Result;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Capability {
    Scheduling,
    FencingTokens,
    LeaseExtension,
    GetJob,
    Cancel,
    Deduplication,
    CrashRecovery,
    ServerSideRetries,
}

#[derive(Clone, Debug)]
pub struct NewJob {
    pub envelope: Envelope,
    /// Unix seconds; `None` means ready now.
    pub run_at: Option<f64>,
    pub priority: u8,
    /// 0 = engine default.
    pub max_attempts: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pushed {
    pub id: String,
    /// The id already existed: the push was a no-op.
    pub duplicate: bool,
}

/// Opaque reservation handed back by `ack`, `retry` and `fail`.
#[derive(Clone, Debug)]
pub(crate) struct Token {
    pub job_id: u128,
    pub reservation_id: u64,
    pub fencing_token: u64,
}

/// A reserved job. `ack` only after `execute_task` returned.
#[derive(Clone, Debug)]
pub struct Claim {
    pub id: String,
    pub channel: String,
    /// 1 for the first delivery.
    pub attempt: u32,
    pub envelope: Envelope,
    pub(crate) token: Token,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobState {
    Ready,
    Claimed,
    Completed,
    Scheduled,
    Dead,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobInfo {
    pub state: JobState,
    pub attempts: u32,
    pub max_attempts: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueueStats {
    pub ready: u64,
    pub claimed: u64,
    pub scheduled: u64,
    pub completed: u64,
    pub dead: u64,
    pub cancelled: u64,
}

pub trait Backend: Send + Sync {
    fn push(&self, job: &NewJob) -> Result<Pushed>;

    /// Reserves the next ready job of `channel`.
    fn claim(&self, channel: &str) -> Result<Option<Claim>>;

    /// Publishes several jobs, one result per job in order. The default publishes them one by one.
    fn push_many(&self, jobs: &[NewJob]) -> Vec<Result<Pushed>> {
        jobs.iter().map(|job| self.push(job)).collect()
    }

    /// Publishes a job, and calls `announce` once it is stored. A backend that can keep the job back meanwhile does so: its
    /// events come before a worker takes it.
    fn publish(&self, job: &NewJob, announce: &mut dyn FnMut()) -> Result<Pushed> {
        let pushed = self.push(job)?;
        if !pushed.duplicate {
            announce();
        }
        Ok(pushed)
    }

    /// Like [`Self::publish`], with one result per job in order.
    fn publish_many(&self, jobs: &[NewJob], announce: &mut dyn FnMut(&NewJob)) -> Vec<Result<Pushed>> {
        let results = self.push_many(jobs);
        for (job, _) in jobs.iter().zip(&results).filter(|(_, result)| matches!(result, Ok(pushed) if !pushed.duplicate)) {
            announce(job);
        }
        results
    }

    /// Reserves up to `max` ready jobs of `channel` (empty: none ready).
    fn claim_batch(&self, channel: &str, max: usize) -> Result<Vec<Claim>> {
        let mut claims = Vec::new();
        while claims.len() < max {
            match self.claim(channel)? {
                Some(claim) => claims.push(claim),
                None => break,
            }
        }
        Ok(claims)
    }

    fn ack(&self, claim: &Claim) -> Result<()>;

    /// Acknowledges several claims; one result per claim, each checked on its own fencing token.
    fn ack_batch(&self, claims: &[Arc<Claim>]) -> Vec<Result<()>> {
        claims.iter().map(|c| self.ack(c)).collect()
    }

    /// Requeues after `delay` (`None`: backend policy).
    fn retry(&self, claim: &Claim, delay: Option<Duration>) -> Result<()>;

    /// Moves the job to the dead state.
    fn fail(&self, claim: &Claim) -> Result<()>;

    /// Extends the lease; returns the new deadline in Unix ms.
    fn extend_lease(&self, claim: &Claim) -> Result<u64>;

    fn get_job(&self, _id: &str) -> Result<JobInfo> {
        Err(crate::Error::NotSupported("get_job"))
    }

    fn cancel(&self, _id: &str) -> Result<()> {
        Err(crate::Error::NotSupported("cancel"))
    }

    fn stats(&self, _channel: Option<&str>) -> Result<QueueStats> {
        Err(crate::Error::NotSupported("stats"))
    }

    fn lease_ms(&self) -> u32;

    fn capabilities(&self) -> &'static [Capability];

    fn supports(&self, capability: Capability) -> bool {
        self.capabilities().contains(&capability)
    }
}
