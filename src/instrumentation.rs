use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Enqueued,
    Reserved,
    Started,
    Completed,
    Failed,
    RetryScheduled,
    Acknowledged,
    Dead,
}

impl Event {
    /// Same names as SolidJobs for Ruby.
    pub fn name(self) -> &'static str {
        match self {
            Event::Enqueued => "job.enqueued",
            Event::Reserved => "job.reserved",
            Event::Started => "job.started",
            Event::Completed => "job.completed",
            Event::Failed => "job.failed",
            Event::RetryScheduled => "job.retry_scheduled",
            Event::Acknowledged => "job.acknowledged",
            Event::Dead => "job.dead",
        }
    }
}

/// Structured lifecycle telemetry. It never contains task arguments.
#[derive(Clone, Debug)]
pub struct Notification {
    pub event: Event,
    pub job_id: String,
    pub queue: String,
    pub job_class: String,
    pub attempt: Option<u32>,
    pub worker_id: Option<usize>,
    pub duration: Option<f64>,
    pub error_class: Option<String>,
    pub error_message: Option<String>,
}

impl Notification {
    pub(crate) fn new(event: Event, envelope: &crate::Envelope) -> Self {
        Self {
            event,
            job_id: envelope.id.clone(),
            queue: envelope.channel.clone(),
            job_class: envelope.task.clone(),
            attempt: None,
            worker_id: None,
            duration: None,
            error_class: None,
            error_message: None,
        }
    }
}

pub type Subscriber = Arc<dyn Fn(&Notification) + Send + Sync>;

pub(crate) fn emit(subscribers: &[Subscriber], notification: Notification) {
    for subscriber in subscribers {
        // Telemetry must never break a job.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| subscriber(&notification)));
    }
}
