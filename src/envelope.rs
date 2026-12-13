use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::{SystemTime, UNIX_EPOCH};

/// The persisted job document, the same JSON shape as SolidJobs for Ruby.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub id: String,
    pub task: String,
    pub arguments: Vec<Value>,
    pub channel: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_failures: Option<u32>,
    /// Retry window in seconds since `created_ms`; replaces the failure count limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_within: Option<f64>,
    pub created_ms: u64,
    #[serde(default)]
    pub queued_ms: u64,
}

impl Envelope {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let envelope: Envelope =
            serde_json::from_slice(bytes).map_err(|e| Error::InvalidJob(format!("envelope: {e}")))?;
        envelope.validate()?;
        Ok(envelope)
    }

    pub fn validate(&self) -> Result<()> {
        if self.task.is_empty() {
            return Err(Error::InvalidJob("task must be present".into()));
        }
        if self.channel.is_empty() {
            return Err(Error::InvalidJob("channel must be present".into()));
        }
        Ok(())
    }
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

pub(crate) fn now_secs() -> f64 {
    now_ms() as f64 / 1000.0
}
