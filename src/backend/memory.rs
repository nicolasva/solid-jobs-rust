use super::*;
use crate::envelope::now_ms;
use crate::error::Error;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Mutex;
use solid_engine_core::ErrorCode;

struct Stored {
    envelope: Envelope,
    priority: u8,
    max_attempts: u32,
    attempts: u32,
    state: JobState,
    /// Unix ms: when a scheduled job becomes ready, or when a claimed lease expires.
    deadline_ms: u64,
    reservation_id: u64,
    fencing_token: u64,
}

#[derive(Default)]
struct State {
    jobs: HashMap<u128, Stored>,
    ready: HashMap<String, VecDeque<u128>>,
    next_token: u64,
}

/// In-process backend for tests and development (`memory://`). Same contract as the engine:
/// at-least-once, leases with fencing, deduplication by id, scheduling.
pub struct MemoryBackend {
    state: Mutex<State>,
    lease_ms: u32,
}

impl MemoryBackend {
    pub fn new(lease_ms: u32) -> Self {
        Self { state: Mutex::new(State::default()), lease_ms }
    }

    /// Envelopes not yet claimed (ready or scheduled), oldest first.
    pub fn pending(&self) -> Vec<Envelope> {
        let s = self.state.lock().unwrap();
        let mut jobs: Vec<&Stored> =
            s.jobs.values().filter(|j| matches!(j.state, JobState::Ready | JobState::Scheduled)).collect();
        jobs.sort_by_key(|j| (j.envelope.queued_ms, j.envelope.id.clone()));
        jobs.into_iter().map(|j| j.envelope.clone()).collect()
    }

    pub fn clear(&self) {
        *self.state.lock().unwrap() = State::default();
    }

    fn promote(s: &mut State, now: u64) {
        let mut due: Vec<(u64, u128)> = s
            .jobs
            .iter()
            .filter(|(_, j)| match j.state {
                JobState::Scheduled => j.deadline_ms <= now,
                JobState::Claimed => j.deadline_ms <= now,
                _ => false,
            })
            .map(|(id, j)| (j.deadline_ms, *id))
            .collect();
        due.sort();
        for (_, id) in due {
            let j = s.jobs.get_mut(&id).unwrap();
            if j.state == JobState::Claimed && j.max_attempts > 0 && j.attempts >= j.max_attempts {
                j.state = JobState::Dead;
                continue;
            }
            j.state = JobState::Ready;
            s.ready.entry(j.envelope.channel.clone()).or_default().push_back(id);
        }
    }

    fn settle<T>(&self, claim: &Claim, f: impl FnOnce(&mut Stored) -> T) -> Result<T> {
        let mut s = self.state.lock().unwrap();
        let job = s.jobs.get_mut(&claim.token.job_id).filter(|j| {
            j.state == JobState::Claimed
                && j.reservation_id == claim.token.reservation_id
                && j.fencing_token == claim.token.fencing_token
        });
        match job {
            Some(job) => Ok(f(job)),
            None => Err(Error::Engine { code: ErrorCode::StaleReservation, message: "stale reservation".into() }),
        }
    }
}

impl Backend for MemoryBackend {
    fn push(&self, job: &NewJob) -> Result<Pushed> {
        let id = uuid::Uuid::parse_str(&job.envelope.id)
            .map_err(|_| Error::InvalidJob(format!("job id must be a UUID: {}", job.envelope.id)))?
            .as_u128();
        let mut s = self.state.lock().unwrap();
        if s.jobs.contains_key(&id) {
            return Ok(Pushed { id: job.envelope.id.clone(), duplicate: true });
        }
        let now = now_ms();
        let delay_until = job.run_at.map(|t| (t * 1000.0).ceil() as u64).filter(|t| *t > now);
        let state = if delay_until.is_some() { JobState::Scheduled } else { JobState::Ready };
        s.jobs.insert(
            id,
            Stored {
                envelope: job.envelope.clone(),
                priority: job.priority,
                max_attempts: job.max_attempts,
                attempts: 0,
                state,
                deadline_ms: delay_until.unwrap_or(0),
                reservation_id: 0,
                fencing_token: 0,
            },
        );
        if state == JobState::Ready {
            s.ready.entry(job.envelope.channel.clone()).or_default().push_back(id);
        }
        Ok(Pushed { id: job.envelope.id.clone(), duplicate: false })
    }

    fn claim(&self, channel: &str) -> Result<Option<Claim>> {
        let mut s = self.state.lock().unwrap();
        let now = now_ms();
        Self::promote(&mut s, now);
        // Higher priority first, then FIFO.
        let candidate = s.ready.get(channel).and_then(|q| {
            q.iter().enumerate().max_by_key(|(i, id)| (s.jobs[id].priority, std::cmp::Reverse(*i))).map(|(i, _)| i)
        });
        let Some(index) = candidate else { return Ok(None) };
        let id = s.ready.get_mut(channel).unwrap().remove(index).unwrap();
        s.next_token += 1;
        let token = s.next_token;
        let lease_ms = self.lease_ms as u64;
        let job = s.jobs.get_mut(&id).unwrap();
        job.state = JobState::Claimed;
        job.attempts += 1;
        job.deadline_ms = now + lease_ms;
        job.reservation_id = token;
        job.fencing_token = token;
        Ok(Some(Claim {
            id: job.envelope.id.clone(),
            channel: channel.to_string(),
            attempt: job.attempts,
            envelope: job.envelope.clone(),
            token: Token { job_id: id, reservation_id: token, fencing_token: token },
        }))
    }

    fn ack(&self, claim: &Claim) -> Result<()> {
        self.settle(claim, |j| j.state = JobState::Completed)
    }

    fn retry(&self, claim: &Claim, delay: Option<Duration>) -> Result<()> {
        let delay = delay.unwrap_or(Duration::ZERO);
        let channel = claim.channel.clone();
        let id = claim.token.job_id;
        let ready_now = self.settle(claim, |j| {
            if j.max_attempts > 0 && j.attempts >= j.max_attempts {
                j.state = JobState::Dead;
                return false;
            }
            if delay.is_zero() {
                j.state = JobState::Ready;
                true
            } else {
                j.state = JobState::Scheduled;
                j.deadline_ms = now_ms().saturating_add(delay.as_millis().try_into().unwrap_or(u64::MAX));
                false
            }
        })?;
        if ready_now {
            self.state.lock().unwrap().ready.entry(channel).or_default().push_back(id);
        }
        Ok(())
    }

    fn fail(&self, claim: &Claim) -> Result<()> {
        self.settle(claim, |j| j.state = JobState::Dead)
    }

    fn extend_lease(&self, claim: &Claim) -> Result<u64> {
        let lease = self.lease_ms as u64;
        self.settle(claim, |j| {
            j.deadline_ms = now_ms() + lease;
            j.deadline_ms
        })
    }

    fn get_job(&self, id: &str) -> Result<JobInfo> {
        let key = uuid::Uuid::parse_str(id).map_err(|_| Error::InvalidJob(format!("not a UUID: {id}")))?.as_u128();
        let s = self.state.lock().unwrap();
        s.jobs
            .get(&key)
            .map(|j| JobInfo { state: j.state, attempts: j.attempts, max_attempts: j.max_attempts })
            .ok_or(Error::Engine { code: ErrorCode::NotFound, message: "job not found".into() })
    }

    fn cancel(&self, id: &str) -> Result<()> {
        let key = uuid::Uuid::parse_str(id).map_err(|_| Error::InvalidJob(format!("not a UUID: {id}")))?.as_u128();
        let mut s = self.state.lock().unwrap();
        let Some(job) = s.jobs.get_mut(&key) else {
            return Err(Error::Engine { code: ErrorCode::NotFound, message: "job not found".into() });
        };
        if matches!(job.state, JobState::Completed | JobState::Dead | JobState::Cancelled) {
            return Err(Error::Engine { code: ErrorCode::InvalidState, message: "job already finished".into() });
        }
        job.state = JobState::Cancelled;
        let channel = job.envelope.channel.clone();
        if let Some(q) = s.ready.get_mut(&channel) {
            q.retain(|x| *x != key);
        }
        Ok(())
    }

    fn stats(&self, channel: Option<&str>) -> Result<QueueStats> {
        let s = self.state.lock().unwrap();
        let mut out = QueueStats::default();
        let channels: HashSet<&str> = channel.into_iter().collect();
        for j in s.jobs.values().filter(|j| channel.is_none() || channels.contains(j.envelope.channel.as_str())) {
            match j.state {
                JobState::Ready => out.ready += 1,
                JobState::Claimed => out.claimed += 1,
                JobState::Scheduled => out.scheduled += 1,
                JobState::Completed => out.completed += 1,
                JobState::Dead => out.dead += 1,
                JobState::Cancelled => out.cancelled += 1,
            }
        }
        Ok(out)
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
        ]
    }
}
