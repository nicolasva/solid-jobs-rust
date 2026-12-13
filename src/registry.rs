use crate::envelope::Envelope;
use crate::error::{Error, TaskError};
use crate::task::{Context, RetryDecision, Task};
use std::collections::HashMap;

pub(crate) type Handler = Box<dyn Fn(&Envelope, &Context) -> std::result::Result<(), TaskError> + Send + Sync>;
type RetryFn = fn(u32, &TaskError, &Envelope) -> Option<RetryDecision>;
type FinalFn = fn(&Envelope, &TaskError);

pub(crate) struct Entry {
    pub(crate) handler: Handler,
    pub(crate) retry_delay: RetryFn,
    pub(crate) after_final_failure: FinalFn,
}

/// Maps task names to their implementation; a worker only runs registered tasks.
#[derive(Default)]
pub struct Registry {
    entries: HashMap<&'static str, Entry>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register<T: Task>(mut self) -> Self {
        let handler: Handler = Box::new(|envelope, ctx| {
            let value = envelope
                .arguments
                .first()
                .ok_or_else(|| Error::InvalidJob("task arguments must hold the task value".into()))?;
            let task: T = serde_json::from_value(value.clone())
                .map_err(|e| Error::InvalidJob(format!("{}: cannot decode arguments: {e}", T::NAME)))?;
            task.execute_task(ctx)
        });
        self.entries
            .insert(T::NAME, Entry { handler, retry_delay: T::retry_delay, after_final_failure: T::after_final_failure });
        self
    }

    pub fn contains(&self, name: &str) -> bool {
        self.entries.contains_key(name)
    }

    pub(crate) fn get(&self, name: &str) -> Option<&Entry> {
        self.entries.get(name)
    }
}

