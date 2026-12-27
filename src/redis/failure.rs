//! What becomes of a job that has failed: it is tried again later, or it is discarded. The rules and the documents are those of
//! the other languages.

use super::claim::Record;
use super::server::Shared;
use crate::config::Level;
use crate::envelope::{now_ms, Envelope};
use crate::error::TaskError;
use crate::executor::panic_message;
use crate::failure::backoff;
use crate::registry::Entry;
use crate::task::RetryDecision;
use std::panic::{catch_unwind, AssertUnwindSafe};

#[derive(Debug)]
pub(crate) enum Verdict {
    /// Among the failed jobs, until this time (Unix seconds).
    Retry { member: String, at: f64 },
    /// Kept for a while among the discarded jobs.
    Discard { member: String, at: f64 },
    /// The task has asked for it: nothing is stored.
    Drop,
}

/// Calls the task, which decides, once: what is stored afterwards can be sent again.
pub(crate) fn judge(shared: &Shared, record: &Record, envelope: Option<&Envelope>, error: &TaskError) -> Verdict {
    let mut job = record.job.clone();
    let failures = job.number("failure_count").map_or(0, |count| count as u32).saturating_add(1);
    let now = now_ms();
    job.set("exception_message", &message_of(error));
    job.set("exception_type", &crate::worker::error_class(error));
    if job.value("first_failed_ms").is_none() {
        job.set("first_failed_ms", &now);
    }
    job.set("last_failed_ms", &now);
    job.set("failure_count", &failures);
    if let Some(channel) = job.text("retry_channel").filter(|channel| !channel.is_empty()) {
        job.set("channel", &channel);
    }

    let since = job.number("first_failed_ms").unwrap_or(now as f64);
    let allowed = match job.number("retry_within") {
        Some(seconds) => (now as f64 - since) / 1000.0 < seconds,
        None => f64::from(failures) <= job.number("max_failures").unwrap_or(0.0),
    };
    let entry = shared.registry.get(&job.text("task").unwrap_or_default()).zip(envelope);
    let decision = entry.and_then(|(entry, envelope)| {
        guarded(shared, record, "retry_delay", || (entry.retry_delay)(failures, error, envelope)).flatten()
    });
    match decision {
        Some(RetryDecision::Drop) => return Verdict::Drop,
        Some(RetryDecision::Archive) => {}
        _ if allowed => {
            let delay = match decision {
                // Redis refuses a time that is not a number, and an infinite delay never ends.
                Some(RetryDecision::Delay(seconds)) if seconds.is_finite() => seconds.max(0.0),
                _ => backoff(&shared.config, failures).as_secs_f64(),
            };
            return Verdict::Retry { member: job.to_json(), at: super::now() + delay };
        }
        _ => {}
    }
    if let Some((entry, envelope)) = entry {
        final_failure(shared, record, entry, envelope, error);
    }
    Verdict::Discard { member: job.to_json(), at: super::now() }
}

fn final_failure(shared: &Shared, record: &Record, entry: &Entry, envelope: &Envelope, error: &TaskError) {
    guarded(shared, record, "after_final_failure", || (entry.after_final_failure)(envelope, error));
}

/// The code of the application cannot end the decision: the job would run again, or never be stored.
fn guarded<T>(shared: &Shared, record: &Record, name: &str, work: impl FnOnce() -> T) -> Option<T> {
    catch_unwind(AssertUnwindSafe(work))
        .map_err(|panic| {
            let message = format!("{name} failed for job {}: {}", record.job.id(), panic_message(panic));
            shared.config.log(Level::Error, &message);
        })
        .ok()
}

/// It is stored in the job, and its text belongs to the application.
pub(crate) fn message_of(error: &TaskError) -> String {
    catch_unwind(AssertUnwindSafe(|| error.to_string())).unwrap_or_else(|_| "(its message cannot be read)".into())
}
