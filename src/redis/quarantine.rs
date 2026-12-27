//! Where the scheduler, the workers and Recovery put what is not a job, byte for byte. `Catalog::quarantined` lists it.

use super::job::{text_of, Job};
use super::pool::Pool;
use super::scripts::{FROM_LIST, POSTPONE};
use super::value::{command, Arg, Fits};
use super::{keyspace, server::Shared};
use crate::envelope::now_ms;
use crate::error::Result;
use crate::instrumentation::{Event, Notification};
use serde_json::{json, Value};

/// The owner of a claimed list: the claims of its node, and its executor.
#[derive(Clone, Copy)]
pub(crate) struct Owner<'a> {
    pub claims: &'a str,
    pub executor: &'a str,
}

/// Why Redis does not take these bytes for a job. Rust may well read them.
pub(crate) fn refusal_of(payload: &[u8]) -> &'static str {
    Job::read(payload).err().unwrap_or("invalid_json")
}

/// Moves the oldest entry of a list. Returns false if another process has moved it meanwhile.
pub(crate) fn from_list(shared: &Shared, source: &str, payload: &[u8], reason: &str, owner: Option<Owner>) -> Result<bool> {
    let (id, details) = (uuid::Uuid::new_v4().to_string(), describe(source, payload, reason));
    let mut keys = vec![source, keyspace::QUARANTINE_RAW, keyspace::QUARANTINE_META];
    keys.extend(owner.map(|owner| owner.claims));
    let arguments: Vec<Arg> =
        vec![payload.into(), (&id).into(), details.to_string().into(), owner.map_or("", |owner| owner.executor).into()];
    let moved = FROM_LIST.run_safely(&shared.pool, &keys, arguments)?.int().fits("EVAL")? == 1;
    if moved {
        announce(shared, &id, &details);
    }
    Ok(moved)
}

/// For an entry that Redis refuses to put in the quarantine: this can last, and the jobs of the channel do not wait for it.
pub(crate) fn postpone(pool: &Pool, source: &str, channel: &str, payload: &[u8], owner: Option<Owner>) -> Result<()> {
    let mut keys = vec![source, channel];
    keys.extend(owner.map(|owner| owner.claims));
    let executor = owner.map_or("", |owner| owner.executor);
    POSTPONE.run_safely(pool, &keys, vec![payload.into(), executor.into()]).map(drop)
}

/// For an entry that has already left its list.
pub(crate) fn store(shared: &Shared, source: &str, payload: &[u8], reason: &str) -> Result<()> {
    let (id, details) = (uuid::Uuid::new_v4().to_string(), describe(source, payload, reason));
    shared.pool.pipeline(&[
        command!("HSET", keyspace::QUARANTINE_RAW, &id, payload).idempotent(),
        command!("HSET", keyspace::QUARANTINE_META, &id, details.to_string()).idempotent(),
    ])?;
    announce(shared, &id, &details);
    Ok(())
}

pub(crate) fn announce(shared: &Shared, id: &str, details: &Value) {
    shared.emit(Event::Quarantined, |_| {
        let field = |name: &str| match &details[name] {
            Value::Null => String::new(),
            Value::String(text) => text.clone(),
            other => other.to_string(),
        };
        let mut notification = Notification::about(Event::Quarantined, field("job_id"), field("channel"), field("task"));
        notification.quarantine_id = Some(id.to_string());
        notification.reason = Some(field("reason"));
        notification.source = Some(field("source"));
        notification
    });
}

/// Only a fixed reason code and identifiers that are texts are kept: the exact bytes are stored apart, and the messages of a
/// parser can quote them.
pub(crate) fn describe(source: &str, payload: &[u8], reason: &str) -> Value {
    let mut details = json!({"source": source, "reason": reason, "quarantined_ms": now_ms()});
    let job = Job::object(text_of(payload).as_bytes()).unwrap_or_default();
    for (name, field) in [("job_id", "id"), ("channel", "channel"), ("task", "task")] {
        match job.value(field) {
            Some(Value::String(text)) if !text.contains('\u{fffd}') => details[name] = text.into(),
            Some(Value::Number(number)) if !number.is_f64() => details[name] = number.into(),
            _ => {}
        }
    }
    details
}
