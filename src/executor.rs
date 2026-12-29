use crate::envelope::Envelope;
use crate::error::{Error, TaskError};
use crate::interceptor::{run_chain, Execution};
use crate::registry::Registry;
use crate::task::Context;
use crate::Config;
use std::panic::{catch_unwind, AssertUnwindSafe};

/// Validates an envelope, runs the execute interceptors and the task; panics become failures.
pub struct Executor<'a> {
    config: &'a Config,
    registry: &'a Registry,
}

impl<'a> Executor<'a> {
    pub fn new(config: &'a Config, registry: &'a Registry) -> Self {
        Self { config, registry }
    }

    pub fn execute(&self, envelope: &Envelope, ctx: &Context) -> std::result::Result<(), TaskError> {
        envelope.validate()?;
        let entry = self.registry.get(&envelope.task).ok_or_else(|| Error::UnknownTask(envelope.task.clone()))?;
        let execution = Execution { envelope };
        let mut terminal = || match catch_unwind(AssertUnwindSafe(|| (entry.handler)(envelope, ctx))) {
            Ok(result) => result,
            Err(panic) => Err(panic_message(panic).into()),
        };
        run_chain(
            &self.config.execute_interceptors,
            &|interceptor, next| interceptor.around(&execution, next),
            &mut terminal,
        )
    }
}

pub(crate) fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    format!("task panicked: {}", panic_text(panic))
}

pub(crate) fn panic_text(panic: Box<dyn std::any::Any + Send>) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "unknown panic".into())
}
