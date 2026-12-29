//! Background jobs for Rust on top of SolidEngine or Redis: typed tasks, retries with backoff,
//! at-least-once delivery, interceptors and lifecycle events.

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
pub mod redis;
pub mod registry;
mod routes;
mod supervision;
pub mod task;
pub mod worker;

pub use backend::{Backend, Capability, MemoryBackend, RedisBackend, SolidEngineBackend};
pub use client::{Client, Enqueued};
pub use conductor::Conductor;
pub use config::{BackendOptions, Channel, ChannelOrder, Config, Level};
pub use envelope::Envelope;
pub use error::{Error, RedisFailure, Result, TaskError};
pub use instrumentation::{Event, Notification};
pub use interceptor::{ExecuteInterceptor, Execution, Publication, PublishInterceptor};
pub use lab::Lab;
pub use options::{SubmitOptions, TaskOptions};
pub use redis::catalog::Catalog;
pub use registry::Registry;
pub use task::{Context, RetryDecision, Task};
