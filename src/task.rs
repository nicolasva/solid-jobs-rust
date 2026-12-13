use crate::client::{Client, Enqueued};
use crate::envelope::Envelope;
use crate::error::{Result, TaskError};
use crate::options::{SubmitOptions, TaskOptions};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

/// What `retry_delay` can decide after a failure.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum RetryDecision {
    /// Retry after this many seconds.
    Delay(f64),
    /// Give up without running `after_final_failure`.
    Drop,
    /// Give up and run `after_final_failure`.
    Archive,
}

/// Passed to `execute_task`.
#[derive(Clone)]
pub struct Context {
    pub task_id: String,
    pub envelope: Envelope,
    pub(crate) interrupted: Arc<AtomicBool>,
}

impl Context {
    pub fn new(envelope: Envelope) -> Self {
        Self { task_id: envelope.id.clone(), envelope, interrupted: Arc::new(AtomicBool::new(false)) }
    }

    pub(crate) fn with_flag(envelope: Envelope, interrupted: Arc<AtomicBool>) -> Self {
        Self { task_id: envelope.id.clone(), envelope, interrupted }
    }

    /// True once the worker is shutting down; long tasks should return early.
    pub fn interrupted(&self) -> bool {
        self.interrupted.load(Ordering::Relaxed)
    }
}

/// A background task: the struct holds the arguments and is serialized into the envelope.
///
/// ```
/// use serde::{Deserialize, Serialize};
/// use solid_jobs::{Context, Task, TaskError, TaskOptions};
///
/// #[derive(Serialize, Deserialize)]
/// struct RecalculateAccount { account_id: u64 }
///
/// impl Task for RecalculateAccount {
///     const NAME: &'static str = "RecalculateAccount";
///     fn options() -> TaskOptions { TaskOptions::default().channel("critical").max_failures(10) }
///     fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> { Ok(()) }
/// }
/// ```
pub trait Task: Serialize + DeserializeOwned + Send + 'static {
    /// Stable name stored in the envelope; changing it orphans queued jobs.
    const NAME: &'static str;

    fn options() -> TaskOptions {
        TaskOptions::default()
    }

    fn execute_task(self, ctx: &Context) -> std::result::Result<(), TaskError>;

    /// Delay, `Drop` or `Archive`; `None` uses capped exponential backoff with equal jitter.
    fn retry_delay(_failure_count: u32, _error: &TaskError, _envelope: &Envelope) -> Option<RetryDecision> {
        None
    }

    /// Called once when the task will not be retried again.
    fn after_final_failure(_envelope: &Envelope, _error: &TaskError) {}

    fn enqueue(&self, client: &Client) -> Result<Enqueued>
    where
        Self: Sized,
    {
        client.publish(self, &SubmitOptions::default())
    }

    fn enqueue_after(&self, client: &Client, delay: Duration) -> Result<Enqueued>
    where
        Self: Sized,
    {
        client.publish(self, &SubmitOptions::default().delay(delay))
    }

    fn schedule_at(&self, client: &Client, at: SystemTime) -> Result<Enqueued>
    where
        Self: Sized,
    {
        client.publish(self, &SubmitOptions::default().run_at(at))
    }

    fn enqueue_many(client: &Client, tasks: &[Self]) -> Result<Vec<Enqueued>>
    where
        Self: Sized,
    {
        client.publish_many(tasks, &SubmitOptions::default())
    }

    fn with_options(&self, options: SubmitOptions) -> Submission<'_, Self>
    where
        Self: Sized,
    {
        Submission { task: self, options }
    }
}

/// A task bound to one-off options.
pub struct Submission<'a, T: Task> {
    task: &'a T,
    options: SubmitOptions,
}

impl<T: Task> Submission<'_, T> {
    pub fn enqueue(&self, client: &Client) -> Result<Enqueued> {
        client.publish(self.task, &self.options)
    }
}
