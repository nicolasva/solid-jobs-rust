//! The Ruby process that speaks to Redis through the gem `solid-redis`, see `solid_redis_gateway.rb`.

use crate::error::{Error, RedisFailure, Result};
use std::collections::HashMap;
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{Read, Seek, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, Once, OnceLock, PoisonError, Weak};
use std::time::{Duration, Instant};

const SCRIPT: &str = include_str!("solid_redis_gateway.rb");
const STARTUP_TIMEOUT: Duration = Duration::from_secs(15);
const STOP_TIMEOUT: Duration = Duration::from_secs(3);
/// After a start that has failed, the callers get its error for this time instead of trying it one after the other.
const START_PAUSE: Duration = Duration::from_secs(1);

type Key = (String, Vec<String>);

/// The sidecars of this process: one for each Redis, shared by all who use it, and ended with the last one.
static SIDECARS: OnceLock<Mutex<HashMap<Key, Weak<Sidecar>>>> = OnceLock::new();

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn failure(message: impl Into<String>) -> Error {
    Error::redis(RedisFailure::Connection, message, false)
}

pub(crate) struct Sidecar {
    key: Key,
    directory: PathBuf,
    process: Mutex<Process>,
}

#[derive(Default)]
struct Process {
    child: Option<Child>,
    /// The process that has started it. A fork of that process leaves it alone.
    owner: u32,
    failed: Option<(Instant, String)>,
}

impl Sidecar {
    /// The sidecar of this Redis, which may not run yet: see [`Self::ensure`].
    pub(crate) fn shared(redis_url: &str, ruby: &[String]) -> Arc<Self> {
        static AT_EXIT: Once = Once::new();
        // SAFETY: `end_all` is an `extern "C"` function without arguments that does not unwind.
        AT_EXIT.call_once(|| unsafe {
            libc::atexit(end_all);
        });
        let key = (redis_url.to_string(), ruby.to_vec());
        let mut sidecars = lock(SIDECARS.get_or_init(Mutex::default));
        sidecars.retain(|_, sidecar| sidecar.strong_count() > 0);
        if let Some(sidecar) = sidecars.get(&key).and_then(Weak::upgrade) {
            return sidecar;
        }
        // The path of a socket has at most 103 bytes on macOS.
        let directory = std::env::temp_dir().join(format!("solid_jobs_{}", &super::token()[..16]));
        let sidecar = Arc::new(Self { key: key.clone(), directory, process: Mutex::default() });
        sidecars.insert(key, Arc::downgrade(&sidecar));
        sidecar
    }

    /// It stays the same when the sidecar is started again: its clients simply connect again.
    pub(crate) fn socket(&self) -> PathBuf {
        self.directory.join("ipc.sock")
    }

    /// Starts the process if it does not run (any more).
    pub(crate) fn ensure(&self) -> Result<()> {
        let mut process = lock(&self.process);
        if let Some(child) = &mut process.child {
            // Without its socket, it is of no use: something has cleaned the temporary files.
            if matches!(child.try_wait(), Ok(None)) && self.socket().exists() {
                return Ok(());
            }
        }
        if let Some((at, message)) = &process.failed {
            if at.elapsed() < START_PAUSE {
                return Err(failure(message.clone()));
            }
        }
        end(process.child.take());
        process.owner = std::process::id();
        match self.start() {
            Ok(child) => {
                (process.child, process.failed) = (Some(child), None);
                Ok(())
            }
            Err(message) => {
                process.failed = Some((Instant::now(), message.clone()));
                Err(failure(message))
            }
        }
    }

    fn start(&self) -> Result<Child, String> {
        let (redis_url, ruby) = &self.key;
        let script = self.directory.join("solid_redis_gateway.rb");
        let refused = |error: std::io::Error| format!("cannot start the Ruby sidecar ({}): {error}", ruby.join(" "));
        let (program, options) = ruby.split_first().ok_or("cannot start the Ruby sidecar: the Ruby command is empty")?;
        if !is_private(&self.directory) {
            // This fails if somebody else has something there.
            DirBuilder::new().mode(0o700).create(&self.directory).map_err(refused)?;
        }
        create(&script).and_then(|mut file| file.write_all(SCRIPT.as_bytes())).map_err(refused)?;
        // Not a pipe, which would block the sidecar once it is full.
        let mut messages = create(&self.directory.join("messages")).map_err(refused)?;
        let mut child = std::process::Command::new(program)
            .args(options)
            .arg(&script)
            .arg("--socket")
            .arg(self.socket())
            .arg("--redis-url")
            .arg(redis_url)
            .stdin(Stdio::piped()) // the sidecar ends when this process does, whatever ends it
            .stdout(Stdio::piped())
            .stderr(messages.try_clone().map_err(refused)?)
            .process_group(0) // the signals of a terminal are for this process, which decides when Redis is no longer needed
            .spawn()
            .map_err(refused)?;
        let ready = is_ready(&mut child);
        // Ruby has read its program, and nobody else needs these files.
        for file in [&script, &self.directory.join("messages")] {
            let _ = std::fs::remove_file(file);
        }
        let problem = if !ready {
            end(Some(child));
            let mut written = Vec::new();
            let _ = messages.rewind().and_then(|()| messages.read_to_end(&mut written));
            // Ruby may quote what it was given.
            let written = String::from_utf8_lossy(&written).trim().replace(redis_url, "(the address of the Redis)");
            format!("the Ruby sidecar failed to start: {}", if written.is_empty() { "timeout".into() } else { written })
        } else if !is_private(&self.socket()) {
            end(Some(child));
            "other users have access to the socket of the Ruby sidecar".into()
        } else {
            return Ok(child);
        };
        Err(problem)
    }

    fn stop(&self) {
        let mut process = lock(&self.process);
        if process.owner == std::process::id() {
            end(process.child.take());
            let _ = std::fs::remove_dir_all(&self.directory);
        }
    }

    #[cfg(test)]
    pub(crate) fn kill(&self) {
        if let Some(child) = &mut lock(&self.process).child {
            child.kill().unwrap();
            child.wait().unwrap();
        }
    }
}

impl Drop for Sidecar {
    fn drop(&mut self) {
        self.stop();
    }
}

/// At the end of the process, for the clients that nobody has dropped (a static one).
extern "C" fn end_all() {
    let _ = std::panic::catch_unwind(|| {
        let Some(Ok(sidecars)) = SIDECARS.get().map(Mutex::try_lock) else { return };
        let sidecars: Vec<_> = sidecars.values().filter_map(Weak::upgrade).collect();
        for sidecar in sidecars {
            if sidecar.process.try_lock().is_ok() {
                sidecar.stop();
            }
        }
    });
}

fn create(path: &Path) -> std::io::Result<File> {
    let _ = std::fs::remove_file(path);
    OpenOptions::new().read(true).write(true).create_new(true).mode(0o600).open(path)
}

/// Whether this user, and nobody else, has access.
fn is_private(path: &Path) -> bool {
    // SAFETY: it has no argument and cannot fail.
    let user = unsafe { libc::geteuid() };
    std::fs::symlink_metadata(path).is_ok_and(|found| !found.is_symlink() && found.uid() == user && found.mode() & 0o077 == 0)
}

/// Waits for its line `READY`.
fn is_ready(child: &mut Child) -> bool {
    let Some(output) = &mut child.stdout else { return false };
    let deadline = Instant::now() + STARTUP_TIMEOUT;
    let mut received = Vec::new();
    while !received.contains(&b'\n') {
        let left = deadline.saturating_duration_since(Instant::now());
        let mut chunk = [0; 1024];
        if left.is_zero() {
            return false;
        }
        if !super::is_readable(output.as_raw_fd(), left) {
            continue;
        }
        match output.read(&mut chunk) {
            Ok(0) => return false,
            Ok(length) => received.extend_from_slice(&chunk[..length]),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return false,
        }
    }
    received.trim_ascii() == b"READY"
}

/// It ends by itself once its input is closed.
fn end(child: Option<Child>) {
    let Some(mut child) = child else { return };
    drop(child.stdin.take());
    let deadline = Instant::now() + STOP_TIMEOUT;
    while matches!(child.try_wait(), Ok(None)) {
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}
