//! Background jobs for Rust on top of SolidEngine: typed tasks, retries with backoff,
//! lease-based delivery with fencing, interceptors and lifecycle events.

pub mod backend;
pub mod cli;
pub mod client;
pub mod conductor;
pub mod config;
pub mod envelope;
pub mod error;
pub mod executor;
pub mod failure;
pub mod instrumentation;
pub mod interceptor;
pub mod lab;
pub mod options;
pub mod registry;
pub mod task;
pub mod worker;

pub use backend::{Backend, Capability, MemoryBackend, SolidEngineBackend};
pub use client::{Client, Enqueued};
pub use conductor::Conductor;
pub use config::{Channel, ChannelOrder, Config};
pub use envelope::Envelope;
pub use error::{Error, Result, TaskError};
pub use instrumentation::{Event, Notification};
pub use interceptor::{ExecuteInterceptor, Execution, Publication, PublishInterceptor};
pub use lab::Lab;
pub use options::{SubmitOptions, TaskOptions};
pub use registry::Registry;
pub use task::{Context, RetryDecision, Task};
