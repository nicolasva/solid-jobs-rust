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
    /// Stored in Redis. It comes with `Enqueued`, before a worker can take the job.
    Journaled,
    /// Given back to its channel: its server is gone (Redis).
    Recovered,
    /// Not readable as a job, and moved out of the way (Redis): see `quarantine_id`, `reason` and `source`.
    Quarantined,
    /// Due, but its channel is in another backend now, so it stays where it is (Redis): see `backend`, `source` and `due_at`.
    PromotionBlocked,
    /// A part of the server has failed, and starts again: see `component` and `error_message`. The fields of the job are those
    /// of the one that it had in progress, or empty.
    Degraded,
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
            Event::Journaled => "job.journaled",
            Event::Recovered => "job.recovered",
            Event::Quarantined => "job.quarantined",
            Event::PromotionBlocked => "job.promotion_blocked",
            Event::Degraded => "worker.degraded",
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
    pub quarantine_id: Option<String>,
    /// Why it is no job, as a fixed code.
    pub reason: Option<String>,
    /// The key of Redis where it was, or where it stays.
    pub source: Option<String>,
    /// The name of the backend that has its channel now.
    pub backend: Option<String>,
    /// Unix seconds.
    pub due_at: Option<f64>,
    /// The part of the server that has failed, for instance `worker 0` or `scheduler`.
    pub component: Option<String>,
}

impl Notification {
    pub(crate) fn new(event: Event, envelope: &crate::Envelope) -> Self {
        Self::about(event, envelope.id.clone(), envelope.channel.clone(), envelope.task.clone())
    }

    pub(crate) fn about(event: Event, job_id: String, queue: String, job_class: String) -> Self {
        Self {
            event,
            job_id,
            queue,
            job_class,
            attempt: None,
            worker_id: None,
            duration: None,
            error_class: None,
            error_message: None,
            quarantine_id: None,
            reason: None,
            source: None,
            backend: None,
            due_at: None,
            component: None,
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
