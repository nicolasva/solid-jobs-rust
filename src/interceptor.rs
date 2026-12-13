use crate::client::Enqueued;
use crate::envelope::Envelope;
use crate::error::{Result, TaskError};

/// What a publication interceptor sees.
pub struct Publication<'a> {
    pub envelope: &'a Envelope,
    pub run_at: Option<f64>,
}

/// What an execution interceptor sees.
pub struct Execution<'a> {
    pub envelope: &'a Envelope,
}

/// Wraps publication; call `next` to continue (or return early to veto).
pub trait PublishInterceptor: Send + Sync {
    fn around(&self, publication: &Publication, next: &mut dyn FnMut() -> Result<Enqueued>) -> Result<Enqueued>;
}

/// Wraps task execution; call `next` to continue.
pub trait ExecuteInterceptor: Send + Sync {
    fn around(
        &self,
        execution: &Execution,
        next: &mut dyn FnMut() -> std::result::Result<(), TaskError>,
    ) -> std::result::Result<(), TaskError>;
}

pub(crate) fn run_chain<I: ?Sized, O>(
    interceptors: &[std::sync::Arc<I>],
    call: &dyn Fn(&I, &mut dyn FnMut() -> O) -> O,
    terminal: &mut dyn FnMut() -> O,
) -> O {
    match interceptors.split_first() {
        None => terminal(),
        Some((first, rest)) => {
            let mut next = || run_chain(rest, call, terminal);
            call(first, &mut next)
        }
    }
}
