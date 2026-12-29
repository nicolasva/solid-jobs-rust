//! The parts of a server are its workers, its scheduler, its heartbeats... Each one has a thread, and works until the stop.

use crate::config::{Config, Level};
use crate::executor::panic_text;
use crate::instrumentation::{emit, Event, Notification};
use crate::redis::Signal;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::time::Duration;

/// What a part waits for before it starts again.
const PAUSE: Duration = Duration::from_secs(1);

/// Runs a part of the server until the stop. A panic is a defect: the log and the event `worker.degraded` say so, and the part
/// starts again. `clear` forgets what the failure has left, and returns the job that the part had in progress.
pub(crate) fn keep(
    config: &Config,
    name: &str,
    worker: Option<usize>,
    stop: &Signal,
    mut work: impl FnMut(),
    clear: impl Fn() -> Option<Notification>,
) {
    while let Err(panic) = catch_unwind(AssertUnwindSafe(&mut work)) {
        let (reason, job) = (panic_text(panic), clear());
        let handled = job.as_ref().map(|job| format!(" while it was handling job {} ({})", job.job_id, job.job_class));
        let handled = handled.unwrap_or_default();
        if stop.is_set() {
            config.log(Level::Error, &format!("{name} has failed during the stop{handled}: {reason}"));
            return;
        }
        let seconds = PAUSE.as_secs();
        config.log(Level::Error, &format!("{name} has ended by itself{handled}, it starts again in {seconds} s: {reason}"));
        let mut notification = job.unwrap_or_else(|| Notification::about(Event::Degraded, "".into(), "".into(), "".into()));
        (notification.component, notification.worker_id) = (Some(name.into()), worker);
        notification.error_message = Some(reason);
        emit(&config.subscribers, notification);
        if stop.wait(PAUSE) {
            return;
        }
    }
}
