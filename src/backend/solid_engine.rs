use super::*;
use crate::error::Error;
use solid_engine_core::{ErrorCode, NackKind, PushRequest, Reservation};
use std::sync::Arc;
use solid_engine_protocol::client::Client;
use solid_engine_protocol::{ProtocolError, Request, Response};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

enum Stream {
    Tcp(TcpStream),
    Unix(UnixStream),
}

impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Stream::Tcp(s) => s.read(buf),
            Stream::Unix(s) => s.read(buf),
        }
    }
}

impl Write for Stream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Stream::Tcp(s) => s.write(buf),
            Stream::Unix(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Stream::Tcp(s) => s.flush(),
            Stream::Unix(s) => s.flush(),
        }
    }
}

#[derive(Clone, Debug)]
enum Address {
    Tcp(String),
    Unix(String),
}

/// SolidEngine backend: binary protocol v1 over a Unix socket or TCP, with a small
/// connection pool so concurrent workers never share a socket.
pub struct SolidEngineBackend {
    address: Address,
    auth_token: Option<String>,
    channel_ids: HashMap<String, u16>,
    lease_ms: u32,
    timeout: Duration,
    pool: Mutex<Vec<Client<Stream>>>,
    /// Set once an older engine rejected a batch request: fall back to one request per job.
    no_batch: AtomicBool,
}

impl SolidEngineBackend {
    pub fn connect(
        url: &str,
        auth_token: Option<String>,
        channel_ids: HashMap<String, u16>,
        lease_ms: u32,
        timeout: Duration,
    ) -> Result<Self> {
        let address = if let Some(path) = url.strip_prefix("unix://") {
            Address::Unix(path.to_string())
        } else if let Some(addr) = url.strip_prefix("tcp://") {
            Address::Tcp(addr.to_string())
        } else {
            return Err(Error::Config(format!("unsupported SolidEngine url (use unix:// or tcp://): {url}")));
        };
        let backend = Self { address, auth_token, channel_ids, lease_ms, timeout, pool: Mutex::new(Vec::new()), no_batch: AtomicBool::new(false) };
        backend.ping()?;
        Ok(backend)
    }

    pub fn ping(&self) -> Result<()> {
        match self.call(&Request::Ping, true)? {
            Response::Pong => Ok(()),
            other => Err(unexpected(other)),
        }
    }

    /// Engine channel id: pinned in `channel_ids`, else `crc32(name) % 65535 + 1`.
    pub fn channel_id(&self, name: &str) -> u16 {
        self.channel_ids.get(name).copied().unwrap_or_else(|| (crc32fast::hash(name.as_bytes()) % 65_535) as u16 + 1)
    }

    fn open(&self) -> Result<Client<Stream>> {
        let stream = match &self.address {
            Address::Tcp(addr) => {
                let s = TcpStream::connect(addr)?;
                s.set_nodelay(true)?;
                s.set_read_timeout(Some(self.timeout))?;
                s.set_write_timeout(Some(self.timeout))?;
                Stream::Tcp(s)
            }
            Address::Unix(path) => {
                let s = UnixStream::connect(path)?;
                s.set_read_timeout(Some(self.timeout))?;
                s.set_write_timeout(Some(self.timeout))?;
                Stream::Unix(s)
            }
        };
        let mut client = Client::new(stream);
        if let (Address::Tcp(_), Some(token)) = (&self.address, &self.auth_token) {
            match client.authenticate(token.as_bytes()).map_err(protocol)? {
                Response::Authed => {}
                Response::Error(e) => return Err(Error::Engine { code: e.code, message: e.message }),
                other => return Err(unexpected(other)),
            }
        }
        Ok(client)
    }

    /// One request on a pooled connection. Transport errors drop the connection; only
    /// idempotent reads are replayed once on a fresh one.
    fn push_request(&self, job: &NewJob) -> Result<PushRequest> {
        let delay_ms = job.run_at.map_or(0, |t| ((t - crate::envelope::now_secs()) * 1000.0).ceil().max(0.0) as u64);
        Ok(PushRequest {
            job_id: parse_id(&job.envelope.id)?,
            channel_id: self.channel_id(&job.envelope.channel),
            priority: job.priority,
            max_attempts: job.max_attempts,
            delay_ms,
            partition_key: Vec::new(),
            payload: serde_json::to_vec(&job.envelope)?,
        })
    }

    fn call(&self, request: &Request, idempotent: bool) -> Result<Response> {
        let mut attempts = 0;
        loop {
            let pooled = self.pool.lock().unwrap().pop();
            let mut client = match pooled {
                Some(c) => c,
                None => self.open()?,
            };
            match client.call(request) {
                Ok(Response::Error(e)) => {
                    self.pool.lock().unwrap().push(client);
                    return Err(Error::Engine { code: e.code, message: e.message });
                }
                Ok(response) => {
                    self.pool.lock().unwrap().push(client);
                    return Ok(response);
                }
                Err(e) => {
                    attempts += 1;
                    if idempotent && attempts < 2 {
                        continue;
                    }
                    return Err(protocol(e));
                }
            }
        }
    }

    fn reservation(claim: &Claim) -> Reservation {
        Reservation {
            job_id: claim.token.job_id,
            reservation_id: claim.token.reservation_id,
            fencing_token: claim.token.fencing_token,
        }
    }
}

fn to_claim(channel: &str, job: solid_engine_core::ClaimedJob) -> Result<Claim> {
    let envelope = Envelope::parse(&job.payload)?;
    Ok(Claim {
        id: envelope.id.clone(),
        channel: channel.to_string(),
        attempt: job.attempts,
        envelope,
        token: Token { job_id: job.job_id, reservation_id: job.reservation_id, fencing_token: job.fencing_token },
    })
}

fn protocol(e: ProtocolError) -> Error {
    match e {
        ProtocolError::Io(e) => Error::Io(e),
        other => Error::Protocol(other.to_string()),
    }
}

fn unexpected(response: Response) -> Error {
    Error::Protocol(format!("unexpected response: {response:?}"))
}

/// Limits of one `PushBatch` (the engine accepts 256 jobs and 4 MiB per frame).
const PUSH_BATCH_JOBS: usize = 256;
const PUSH_BATCH_BYTES: usize = 3 << 20;

fn parse_id(id: &str) -> Result<u128> {
    uuid::Uuid::parse_str(id).map(|u| u.as_u128()).map_err(|_| Error::InvalidJob(format!("job id must be a UUID: {id}")))
}

impl Backend for SolidEngineBackend {
    fn push(&self, job: &NewJob) -> Result<Pushed> {
        let request = Request::PushJob(self.push_request(job)?);
        // A push is idempotent by job id, so a lost response can safely be replayed.
        match self.call(&request, true)? {
            Response::Push(out) => Ok(Pushed { id: job.envelope.id.clone(), duplicate: out.duplicate }),
            other => Err(unexpected(other)),
        }
    }

    fn push_many(&self, jobs: &[NewJob]) -> Vec<Result<Pushed>> {
        if jobs.len() <= 1 || self.no_batch.load(Ordering::Relaxed) {
            return jobs.iter().map(|job| self.push(job)).collect();
        }
        let mut results: Vec<Option<Result<Pushed>>> = (0..jobs.len()).map(|_| None).collect();
        let mut requests: Vec<(usize, PushRequest)> = Vec::with_capacity(jobs.len());
        for (i, job) in jobs.iter().enumerate() {
            match self.push_request(job) {
                Ok(r) => requests.push((i, r)),
                Err(e) => results[i] = Some(Err(e)),
            }
        }
        // Chunks stay under the engine's job count and frame size limits.
        let mut start = 0;
        while start < requests.len() {
            let (mut end, mut bytes) = (start, 0usize);
            while end < requests.len() && end - start < PUSH_BATCH_JOBS && (end == start || bytes + requests[end].1.payload.len() <= PUSH_BATCH_BYTES) {
                bytes += requests[end].1.payload.len();
                end += 1;
            }
            let chunk = &requests[start..end];
            let request = Request::PushBatch(chunk.iter().map(|(_, r)| r.clone()).collect());
            // Publishing is idempotent by job id, so a lost response can safely be replayed.
            match self.call(&request, true) {
                Ok(Response::PushBatch(per_job)) if per_job.len() == chunk.len() => {
                    for ((i, _), r) in chunk.iter().zip(per_job) {
                        results[*i] = Some(match r {
                            Ok(out) => Ok(Pushed { id: jobs[*i].envelope.id.clone(), duplicate: out.duplicate }),
                            Err(e) => Err(Error::Engine { code: e.code, message: e.message }),
                        });
                    }
                }
                Err(Error::Engine { code: ErrorCode::BadRequest, .. }) => {
                    self.no_batch.store(true, Ordering::Relaxed);
                    for (i, _) in chunk {
                        results[*i] = Some(self.push(&jobs[*i]));
                    }
                }
                other => {
                    let message = match other {
                        Ok(r) => unexpected(r).to_string(),
                        Err(e) => e.to_string(),
                    };
                    for (i, _) in chunk {
                        results[*i] = Some(Err(Error::Protocol(message.clone())));
                    }
                }
            }
            start = end;
        }
        results.into_iter().map(|r| r.expect("every job has a result")).collect()
    }

    fn claim(&self, channel: &str) -> Result<Option<Claim>> {
        let request = Request::ClaimNextJob { channel_id: self.channel_id(channel), lease_ms: self.lease_ms, wait_ms: 0 };
        match self.call(&request, false)? {
            Response::Claim(None) => Ok(None),
            Response::Claim(Some(job)) => Ok(Some(to_claim(channel, job)?)),
            other => Err(unexpected(other)),
        }
    }

    fn claim_batch(&self, channel: &str, max: usize) -> Result<Vec<Claim>> {
        if max <= 1 || self.no_batch.load(Ordering::Relaxed) {
            return Ok(self.claim(channel)?.into_iter().collect());
        }
        let request = Request::ClaimBatch {
            channel_id: self.channel_id(channel),
            lease_ms: self.lease_ms,
            max: max as u32,
            wait_ms: 0,
        };
        match self.call(&request, false) {
            Ok(Response::ClaimBatch(jobs)) => jobs.into_iter().map(|job| to_claim(channel, job)).collect(),
            Ok(other) => Err(unexpected(other)),
            Err(Error::Engine { code: ErrorCode::BadRequest, .. }) => {
                self.no_batch.store(true, Ordering::Relaxed);
                Ok(self.claim(channel)?.into_iter().collect())
            }
            Err(e) => Err(e),
        }
    }

    fn ack_batch(&self, claims: &[Arc<Claim>]) -> Vec<Result<()>> {
        if claims.len() <= 1 || self.no_batch.load(Ordering::Relaxed) {
            return claims.iter().map(|c| self.ack(c)).collect();
        }
        let request = Request::AckBatch(claims.iter().map(|c| Self::reservation(c)).collect());
        match self.call(&request, false) {
            Ok(Response::AckBatch(results)) if results.len() == claims.len() => results
                .into_iter()
                .map(|r| match r {
                    None => Ok(()),
                    Some(e) => Err(Error::Engine { code: e.code, message: e.message }),
                })
                .collect(),
            Ok(other) => {
                let e = unexpected(other).to_string();
                claims.iter().map(|_| Err(Error::Protocol(e.clone()))).collect()
            }
            Err(Error::Engine { code: ErrorCode::BadRequest, .. }) => {
                self.no_batch.store(true, Ordering::Relaxed);
                claims.iter().map(|c| self.ack(c)).collect()
            }
            Err(e) => {
                // Connection lost: whether the engine applied the batch is unknown, so the
                // outcome is reported as an error and the leases decide (at-least-once).
                let message = e.to_string();
                claims.iter().map(|_| Err(Error::Protocol(message.clone()))).collect()
            }
        }
    }

    fn ack(&self, claim: &Claim) -> Result<()> {
        match self.call(&Request::AckJob(Self::reservation(claim)), false)? {
            Response::Ack => Ok(()),
            other => Err(unexpected(other)),
        }
    }

    fn retry(&self, claim: &Claim, delay: Option<Duration>) -> Result<()> {
        let kind = NackKind::Retry { delay_ms: delay.map(|d| (d.as_secs_f64() * 1000.0).ceil() as u64) };
        match self.call(&Request::NackJob { reservation: Self::reservation(claim), kind }, false)? {
            Response::Nack => Ok(()),
            other => Err(unexpected(other)),
        }
    }

    fn fail(&self, claim: &Claim) -> Result<()> {
        match self.call(&Request::NackJob { reservation: Self::reservation(claim), kind: NackKind::Fail }, false)? {
            Response::Nack => Ok(()),
            other => Err(unexpected(other)),
        }
    }

    fn extend_lease(&self, claim: &Claim) -> Result<u64> {
        let request = Request::ExtendLease { reservation: Self::reservation(claim), lease_ms: self.lease_ms };
        match self.call(&request, false)? {
            Response::ExtendLease { lease_deadline } => Ok(lease_deadline),
            other => Err(unexpected(other)),
        }
    }

    fn get_job(&self, id: &str) -> Result<JobInfo> {
        match self.call(&Request::GetJob { job_id: parse_id(id)? }, true)? {
            Response::Job(view) => Ok(JobInfo {
                state: match view.state {
                    solid_engine_core::JobState::Ready => JobState::Ready,
                    solid_engine_core::JobState::Claimed => JobState::Claimed,
                    solid_engine_core::JobState::Completed => JobState::Completed,
                    solid_engine_core::JobState::Scheduled => JobState::Scheduled,
                    solid_engine_core::JobState::Dead => JobState::Dead,
                    solid_engine_core::JobState::Cancelled => JobState::Cancelled,
                },
                attempts: view.attempts,
                max_attempts: view.max_attempts,
            }),
            other => Err(unexpected(other)),
        }
    }

    fn cancel(&self, id: &str) -> Result<()> {
        match self.call(&Request::CancelJob { job_id: parse_id(id)? }, false)? {
            Response::Cancel => Ok(()),
            other => Err(unexpected(other)),
        }
    }

    fn stats(&self, channel: Option<&str>) -> Result<QueueStats> {
        let request = Request::GetQueueStats { channel_id: channel.map(|c| self.channel_id(c)) };
        match self.call(&request, true)? {
            Response::Stats(s) => Ok(QueueStats {
                ready: s.ready,
                claimed: s.claimed,
                scheduled: s.scheduled,
                completed: s.completed,
                dead: s.dead,
                cancelled: s.cancelled,
            }),
            other => Err(unexpected(other)),
        }
    }

    fn lease_ms(&self) -> u32 {
        self.lease_ms
    }

    fn capabilities(&self) -> &'static [Capability] {
        &[
            Capability::Scheduling,
            Capability::FencingTokens,
            Capability::LeaseExtension,
            Capability::GetJob,
            Capability::Cancel,
            Capability::Deduplication,
            Capability::CrashRecovery,
            Capability::ServerSideRetries,
        ]
    }
}
