//! The connections to the sidecar. Each one has its own connection to Redis there, and serves one request at a time.

use super::sidecar::Sidecar;
use super::value::{pipeline_request, request, Command, Fits, Reply};
use crate::error::{Error, RedisFailure, Result};
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(30);
/// The limit of the sidecar.
const MAX_LINE_BYTES: usize = 64 * 1024 * 1024;
/// More are opened when they are needed at the same time, and closed afterwards.
const MAX_IDLE: usize = 64;

pub(crate) struct Pool {
    sidecar: Arc<Sidecar>,
    timeout: Duration,
    idle: Mutex<Idle>,
    #[cfg(test)]
    faults: Mutex<Vec<&'static str>>,
}

#[derive(Default)]
struct Idle {
    /// The process that has opened them.
    process: u32,
    connections: Vec<UnixStream>,
}

impl Pool {
    pub(crate) fn new(sidecar: Arc<Sidecar>) -> Self {
        Self {
            sidecar,
            timeout: TIMEOUT,
            idle: Mutex::default(),
            #[cfg(test)]
            faults: Mutex::default(),
        }
    }

    fn idle(&self) -> MutexGuard<'_, Idle> {
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        if idle.process != std::process::id() {
            // After a fork, both processes would read the replies from the same connections.
            *idle = Idle { process: std::process::id(), connections: Vec::new() };
        }
        idle
    }

    pub(crate) fn call(&self, command: Command) -> Result<Reply> {
        self.send(request(&command))
    }

    /// The replies, one for each command. An error reply to one of them is the error of all.
    pub(crate) fn pipeline(&self, commands: &[Command]) -> Result<Vec<Reply>> {
        self.send(pipeline_request(commands))?.list().filter(|replies| replies.len() == commands.len()).fits("pipeline")
    }

    fn send(&self, line: String) -> Result<Reply> {
        #[cfg(test)]
        self.fail_now(&line);
        if line.len() > MAX_LINE_BYTES {
            let message = format!("the request is larger than {MAX_LINE_BYTES} bytes");
            return Err(Error::redis(RedisFailure::Command, message, false));
        }
        let mut connection = self.connection()?;
        let failed = |error: std::io::Error, sent| {
            Error::redis(RedisFailure::Connection, format!("the request to the Ruby sidecar failed: {error}"), sent)
        };
        // The sidecar ignores a line that it did not receive completely.
        connection.write_all(line.as_bytes()).map_err(|error| failed(error, false))?;
        let reply = read_line(&mut connection).map_err(|error| failed(error, true))?;
        // Its request has got its complete reply: only now it can serve another one.
        let mut idle = self.idle();
        if idle.connections.len() < MAX_IDLE {
            idle.connections.push(connection);
        }
        drop(idle);
        Reply::read(&reply)
    }

    fn connection(&self) -> Result<UnixStream> {
        loop {
            let connection = self.idle().connections.pop();
            match connection {
                Some(connection) if super::is_silent(connection.as_raw_fd()) => return Ok(connection),
                Some(_) => {} // the sidecar has closed it, or it has said something that nobody has asked for
                None => break,
            }
        }
        let open = || {
            let connection = UnixStream::connect(self.sidecar.socket())?;
            connection.set_read_timeout(Some(self.timeout))?;
            connection.set_write_timeout(Some(self.timeout))?;
            Ok(connection)
        };
        open().or_else(|_: std::io::Error| {
            self.sidecar.ensure()?;
            open().map_err(|error| {
                Error::redis(RedisFailure::Connection, format!("cannot reach the Ruby sidecar: {error}"), false)
            })
        })
    }

    #[cfg(test)]
    pub(crate) fn sidecar(&self) -> &Sidecar {
        &self.sidecar
    }

    #[cfg(test)]
    pub(crate) fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// The next request with this text panics, as a defect would.
    #[cfg(test)]
    pub(crate) fn fail_at(&self, text: &'static str) {
        self.faults.lock().unwrap().push(text);
    }

    #[cfg(test)]
    fn fail_now(&self, line: &str) {
        let mut faults = self.faults.lock().unwrap();
        let fault = faults.iter().position(|text| line.contains(text)).map(|index| faults.remove(index));
        drop(faults);
        if let Some(text) = fault {
            panic!("a defect at {text}");
        }
    }
}

fn read_line(connection: &mut UnixStream) -> std::io::Result<Vec<u8>> {
    let (mut line, mut chunk) = (Vec::new(), [0; 16_384]);
    loop {
        match connection.read(&mut chunk) {
            Ok(0) => return Err(std::io::Error::other("the sidecar has closed the connection")),
            Ok(length) => {
                line.extend_from_slice(&chunk[..length]);
                match chunk[..length].iter().position(|byte| *byte == b'\n') {
                    Some(end) if end + 1 == length => return Ok(line),
                    Some(_) => return Err(std::io::Error::other("the sidecar has sent more than one reply")),
                    None => {}
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
}
