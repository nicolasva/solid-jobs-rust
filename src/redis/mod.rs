//! Jobs in Redis, with the same keys, documents and scripts as SolidJobs for Ruby, Node and Python: their servers can share
//! one Redis.
//!
//! This library does not speak to Redis itself. A small Ruby process does, through the gem
//! [`solid-redis`](https://rubygems.org/gems/solid-redis): it is started and ended with the client, and is reached over a Unix
//! socket that only this user can open.

mod backend;
mod barrier;
mod base64;
mod claim;
mod engine;
mod failure;
mod heartbeat;
mod job;
mod keyspace;
mod pool;
mod publisher;
mod quarantine;
mod recovery;
mod scheduler;
mod scripts;
mod server;
mod sidecar;
#[cfg(test)]
mod tests;
mod url;
mod value;

pub mod catalog;

pub use backend::RedisBackend;
pub(crate) use server::{Server, Shared, Signal};
pub(crate) use url::RedisUrl;

use std::os::fd::RawFd;
use std::time::Duration;

/// The SHA1 of these bytes, in hexadecimal.
fn sha1(bytes: &[u8]) -> String {
    sha1_smol::Sha1::from(bytes).digest().to_string()
}

/// Unix seconds, precise enough to keep the order of two jobs that end one after the other.
fn now() -> f64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs_f64()
}

/// 32 random hexadecimal digits.
fn token() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// As Ruby, Node and Python name this host: Recovery compares them.
fn hostname() -> String {
    let mut name = [0u8; 256];
    // SAFETY: the length is the one of the buffer, less one byte so that it always ends with a zero.
    unsafe { libc::gethostname(name.as_mut_ptr().cast(), name.len() - 1) };
    let end = name.iter().position(|byte| *byte == 0).unwrap_or(name.len());
    String::from_utf8_lossy(&name[..end]).into_owned()
}

/// Whether there is something to read, its end included, within this time.
fn is_readable(descriptor: RawFd, within: Duration) -> bool {
    let mut events = libc::pollfd { fd: descriptor, events: libc::POLLIN, revents: 0 };
    let milliseconds = within.as_millis().clamp(1, i32::MAX as u128) as i32;
    // SAFETY: one valid `pollfd`.
    unsafe { libc::poll(&mut events, 1, milliseconds) > 0 }
}

/// Whether a socket has nothing to read, not even its end.
fn is_silent(descriptor: RawFd) -> bool {
    let mut byte = 0u8;
    // SAFETY: the buffer has one byte.
    let received = unsafe {
        libc::recv(descriptor, (&mut byte as *mut u8).cast(), 1, libc::MSG_PEEK | libc::MSG_DONTWAIT)
    };
    received < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::WouldBlock
}
