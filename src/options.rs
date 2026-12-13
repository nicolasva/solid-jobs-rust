use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Per-task options. `None` fields fall back to `Config::default_task_options`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TaskOptions {
    pub channel: Option<String>,
    pub max_failures: Option<u32>,
    /// Keep retrying for this many seconds after creation instead of counting failures.
    pub retry_within: Option<f64>,
    pub priority: Option<u8>,
}

impl TaskOptions {
    pub fn channel(mut self, channel: impl Into<String>) -> Self {
        self.channel = Some(channel.into());
        self
    }

    pub fn max_failures(mut self, n: u32) -> Self {
        self.max_failures = Some(n);
        self
    }

    pub fn retry_within(mut self, seconds: f64) -> Self {
        self.retry_within = Some(seconds);
        self
    }

    pub fn priority(mut self, priority: u8) -> Self {
        self.priority = Some(priority);
        self
    }

    /// Fields set in `other` win.
    pub fn merge(&self, other: &TaskOptions) -> TaskOptions {
        TaskOptions {
            channel: other.channel.clone().or_else(|| self.channel.clone()),
            max_failures: other.max_failures.or(self.max_failures),
            retry_within: other.retry_within.or(self.retry_within),
            priority: other.priority.or(self.priority),
        }
    }
}

/// Options of a single submission (`task.with_options(..)`).
#[derive(Clone, Debug, Default)]
pub struct SubmitOptions {
    pub task: TaskOptions,
    /// Unix seconds at which the job becomes ready.
    pub run_at: Option<f64>,
}

impl SubmitOptions {
    pub fn new(task: TaskOptions) -> Self {
        Self { task, run_at: None }
    }

    pub fn delay(mut self, delay: Duration) -> Self {
        self.run_at = Some(crate::envelope::now_secs() + delay.as_secs_f64());
        self
    }

    pub fn run_at(mut self, at: SystemTime) -> Self {
        self.run_at = Some(at.duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or(0.0));
        self
    }
}
