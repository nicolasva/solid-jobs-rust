use solid_engine_core::ErrorCode;
use std::fmt;

/// Error returned by a task's `execute_task`; any error type can be boxed.
pub type TaskError = Box<dyn std::error::Error + Send + Sync>;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug)]
pub enum Error {
    Config(String),
    /// The envelope or the task arguments are malformed.
    InvalidJob(String),
    /// No task registered under this name.
    UnknownTask(String),
    /// The engine rejected the request.
    Engine { code: ErrorCode, message: String },
    Protocol(String),
    Io(std::io::Error),
    Serialization(serde_json::Error),
    /// The backend cannot honor this operation (see `Backend::capabilities`).
    NotSupported(&'static str),
}

impl Error {
    /// A settlement (ack/retry/fail) for a claim that was reclaimed in the meantime.
    pub fn is_stale_reservation(&self) -> bool {
        matches!(self, Error::Engine { code: ErrorCode::StaleReservation, .. })
    }

    /// Transport failures: the job stays claimed and is redelivered when its lease expires.
    pub fn is_connection(&self) -> bool {
        matches!(self, Error::Io(_) | Error::Protocol(_))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Config(m) => write!(f, "configuration error: {m}"),
            Error::InvalidJob(m) => write!(f, "invalid job: {m}"),
            Error::UnknownTask(t) => write!(f, "unknown task: {t}"),
            Error::Engine { code, message } => write!(f, "{code:?}: {message}"),
            Error::Protocol(m) => write!(f, "protocol error: {m}"),
            Error::Io(e) => write!(f, "io error: {e}"),
            Error::Serialization(e) => write!(f, "serialization error: {e}"),
            Error::NotSupported(c) => write!(f, "not supported by this backend: {c}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Error::Serialization(e)
    }
}
