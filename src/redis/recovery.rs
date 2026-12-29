//! Gives back the jobs that the servers that are gone had taken, and abandons those that end their server each time.

use super::barrier::{self, Barrier};
use super::job::Job;
use super::keyspace;
use super::quarantine::{self, Owner};
use super::scripts::RESTORE_ONE;
use super::server::{notification, Notices, Shared};
use super::value::{command, Fits, Reply};
use crate::config::Level;
use crate::envelope::now_ms;
use crate::error::{Error, RedisFailure, Result};
use crate::instrumentation::{Event, Notification};
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

const CLAIMED: &str = ":claimed:";

/// How long a crash counts after the last one.
const MEMORY_MS: u64 = 72 * 60 * 60 * 1_000;

/// What the discarded jobs and the events say of a job that is abandoned: the same in all languages.
const ABANDONED: &str = "SolidJobs::TooManyCrashes";

/// Why a claim is given back.
#[derive(Clone, Copy)]
enum End<'a> {
    /// Its server has ended: the script finds out how many jobs may be the cause.
    OfServer,
    /// Only its worker has, and the job in progress with this claim is the only cause.
    OfWorker(Option<&'a str>),
}

/// The time since the last beat of a server, without a limit if there is none.
///
/// Redis measures it, because the clocks of two hosts can differ. Only a beat that was cut before its EXPIRE has no time limit.
pub(crate) fn silence(shared: &Shared, identity: &str) -> Result<Duration> {
    let key = keyspace::node(identity);
    let left = shared.pool.call(command!("PTTL", &key))?.int().fits("PTTL")?;
    if left >= 0 {
        return Ok(shared.beat_ttl.saturating_sub(Duration::from_millis(left as u64)));
    }
    let beat = shared.pool.call(command!("HGET", key, "beat"))?;
    let seconds = beat.number().map_or(f64::INFINITY, |beat| super::now() - beat);
    Ok(Duration::try_from_secs_f64(seconds.max(0.0)).unwrap_or(Duration::MAX))
}

/// What the scheduler of a server remembers between two calls.
pub(crate) struct Memory<'a> {
    /// Since when it finds a server silent.
    pub silent_since: &'a mut HashMap<String, Instant>,
    /// It reports the same trouble now and then only.
    pub notices: &'a mut Notices,
}

pub(crate) struct Recovery<'a> {
    pub shared: &'a Shared,
    /// Leaves the other hosts to the scheduler, which first makes sure that beats arrive.
    pub host_only: bool,
    pub memory: Option<Memory<'a>>,
}

impl Recovery<'_> {
    /// Takes back the jobs claimed by the servers that are gone, and returns their number. `gone` is one that the caller knows
    /// to be gone, `spare` one that it knows to be alive, whatever its last beat says.
    pub(crate) fn run(&mut self, gone: Option<&str>, spare: Option<&str>) -> Result<usize> {
        let nodes = self.claimed_lists()?;
        if let Some(memory) = &mut self.memory {
            memory.silent_since.retain(|identity, _| nodes.contains_key(identity));
        }
        let mut recovered = 0;
        for (identity, lists) in &nodes {
            if spare == Some(identity) {
                continue;
            }
            match if gone == Some(identity) { Ok(true) } else { self.is_gone(identity) } {
                Ok(false) => {}
                Ok(true) => {
                    for (source, executor) in lists {
                        recovered += self.restore(source, identity, executor)?;
                    }
                }
                Err(error) => self.refused(&keyspace::node(identity), error)?,
            }
        }
        Ok(recovered)
    }

    /// Takes back what a worker of this server has left when it failed, before it starts again. `job` is the claim of the job
    /// that it had in progress.
    pub(crate) fn give_back(&mut self, worker: usize, job: Option<&str>) -> Result<()> {
        let (identity, executor) = (self.shared.identity.clone(), worker.to_string());
        let source = keyspace::claimed(&identity, &executor);
        self.restore_oldest(&source, &identity, &executor, End::OfWorker(job)).map(drop).or_else(|error| self.refused(&source, error))
    }

    /// The claimed lists of each server, with their worker.
    fn claimed_lists(&self) -> Result<BTreeMap<String, Vec<(String, String)>>> {
        let mut nodes: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
        let prefix = keyspace::node("");
        for source in scan(self.shared, &format!("{prefix}*{CLAIMED}*"))? {
            let Some((identity, executor)) = source.strip_prefix(&prefix).and_then(|rest| rest.split_once(CLAIMED)) else {
                continue;
            };
            let (identity, executor) = (identity.to_string(), executor.to_string());
            nodes.entry(identity).or_default().push((source, executor));
        }
        Ok(nodes)
    }

    /// Its beat has expired. Or its process is no longer on this host, and it has missed three beats: two containers can have
    /// the same host name, and each one only sees its own processes.
    fn is_gone(&mut self, identity: &str) -> Result<bool> {
        let silent = silence(self.shared, identity)?;
        let lasting = self.is_lasting(identity, silent >= self.shared.beat_ttl / 2);
        if silent < self.shared.beat_ttl || self.host_only {
            return Ok(silent >= self.shared.patience() && process_is_gone(identity));
        }
        Ok(lasting)
    }

    /// Whether the scheduler has found this server silent for three beats. All beats vanish at once when the clock of Redis
    /// jumps or when Redis starts again on an old copy, and the servers that live need a moment to beat again.
    fn is_lasting(&mut self, identity: &str, silent: bool) -> bool {
        let Some(memory) = &mut self.memory else { return true };
        if !silent {
            memory.silent_since.remove(identity);
            return false;
        }
        memory.silent_since.entry(identity.to_string()).or_insert_with(Instant::now).elapsed() >= self.shared.patience()
    }

    /// A list that Redis refuses to move does not stop the others.
    fn restore(&mut self, source: &str, identity: &str, executor: &str) -> Result<usize> {
        let mut restored = 0;
        let mut work = || -> Result<()> {
            // Only as many jobs as the list has now: a server that is judged dead by mistake goes on taking some.
            for _ in 0..self.shared.pool.call(command!("LLEN", source))?.int().fits("LLEN")? {
                restored += usize::from(self.restore_oldest(source, identity, executor, End::OfServer)?);
            }
            Ok(())
        };
        if let Err(error) = work() {
            self.refused(source, error)?;
        }
        Ok(restored)
    }

    /// Returns false if the job does not come back: something else than a job was there, it is abandoned, or another server has
    /// been faster.
    fn restore_oldest(&mut self, source: &str, identity: &str, executor: &str, end: End) -> Result<bool> {
        let (shared, claims) = (self.shared, keyspace::claims(identity));
        let Some(payload) = shared.pool.call(command!("LINDEX", source, -1i64))?.bytes() else { return Ok(false) };
        let job = Job::read(&payload).and_then(|job| match job.text("channel") {
            Some(channel) => Ok((job, channel)),
            None => Err("missing_channel"),
        });
        let (job, channel) = match job {
            Ok(found) => found,
            Err(reason) => {
                quarantine::from_list(shared, source, &payload, reason, Some(Owner { claims: &claims, executor }))?;
                let message =
                    format!("moved an entry of {source} to the quarantine ({reason}); inspect it with Catalog::quarantined");
                self.report(&format!("quarantined {source}"), Level::Warning, message);
                return Ok(false);
            }
        };
        // As the claims name it: without a publication field (another program), the bytes of the job do.
        let barrier = Barrier::of(job.text(barrier::FIELD).unwrap_or_else(|| super::sha1(&payload)));
        let claim = shared.pool.call(command!("HGET", &claims, executor))?.bytes().unwrap_or_default();
        let claim = Job::object(&claim).unwrap_or_default();
        let token = claim.text("claim_token").unwrap_or_default();
        let jobs = match end {
            End::OfServer => "",
            End::OfWorker(cause) if cause == Some(&token) => "1",
            End::OfWorker(_) => "0",
        };
        let (now, config) = (super::now(), &shared.config);
        let keys = [source, &keyspace::channel(&channel), &barrier.key, &claims, keyspace::ATTEMPTS];
        let arguments = vec![
            (&payload).into(),
            (&barrier.owner).into(),
            barrier::TIMEOUT_MS.into(),
            executor.into(),
            (&token).into(),
            keyspace::crashes(&job.id()).into(),
            MEMORY_MS.into(),
            jobs.into(),
            keyspace::DISCARDED.into(),
            now.into(),
            (now - config.discarded_retention.as_secs_f64()).into(),
            config.last_discarded_rank().into(),
            now_ms().into(),
            job.id().into(),
        ];
        let reply = RESTORE_ONE.run_safely(&shared.pool, &keys, arguments)?;
        if reply == Reply::Int(0) {
            return Ok(false);
        }
        let numbers = reply.list().and_then(|items| items.iter().map(Reply::int).collect::<Option<Vec<_>>>());
        let [outcome, crashes, jobs] = numbers.and_then(|numbers| numbers.try_into().ok()).fits("EVAL")?;

        let mut about = notification(Event::Dead, &job, &channel);
        about.node_id = Some(identity.into());
        about.reservation_id = Some(token);
        about.attempt = claim.number("attempt").map(|attempt| attempt as u32);
        about.worker_id = executor.split(|character: char| !character.is_ascii_digit()).next().and_then(|id| id.parse().ok());
        if jobs < 0 {
            let message = format!(
                "cannot count the crashes of its jobs, because Redis refuses the keys {}*: a job that ends its server each time \
                 comes back without a limit",
                keyspace::CRASHES_PREFIX
            );
            self.report("uncounted", Level::Warning, message);
        } else if jobs > 0 {
            shared.emit(Event::Crashed, |event| Notification {
                event,
                crashes: Some(crashes as u32),
                max_crashes: claim.number("max_crashes").map(|limit| limit as u32),
                jobs_in_progress: Some(jobs as u32),
                abandoned: Some(outcome == 2),
                ..about.clone()
            });
        }
        if outcome == 2 {
            self.abandoned(about, crashes);
            return Ok(false);
        }
        shared.emit(Event::Recovered, |event| notification(event, &job, &channel));
        if let Err(error) = barrier::release(&shared.pool, &[barrier]) {
            let message = format!("could not release a job that is given back, it waits until its barrier expires: {error}");
            shared.config.log(Level::Warning, &message);
        }
        Ok(true)
    }

    /// The code of the application does not run here: it may be what ends the servers.
    fn abandoned(&self, about: Notification, crashes: i64) {
        let reason = format!("its server has ended {crashes} times while it was running");
        let (id, task) = (&about.job_id, &about.job_class);
        let message = format!("has abandoned job {id} ({task}): {reason}; inspect it with Catalog::discarded");
        self.shared.config.log(Level::Error, &message);
        self.shared.emit(Event::Dead, |event| Notification {
            event,
            error_class: Some(ABANDONED.into()),
            error_message: Some(reason),
            ..about
        });
    }

    /// An error that Redis answers concerns this key only, any other one all of them.
    fn refused(&mut self, key: &str, error: Error) -> Result<()> {
        if !matches!(error, Error::Redis { failure: RedisFailure::Command, .. }) {
            return Err(error);
        }
        let message = format!("could not give back the jobs of {key}, they stay there: {error}");
        self.report(&format!("refused {key}"), Level::Error, message);
        Ok(())
    }

    fn report(&mut self, key: &str, level: Level, message: String) {
        if self.memory.as_mut().is_none_or(|memory| memory.notices.are_due(key)) {
            self.shared.config.log(level, &message);
        }
    }
}

fn scan(shared: &Shared, pattern: &str) -> Result<Vec<String>> {
    let (mut cursor, mut found) = (String::from("0"), Vec::new());
    loop {
        let reply = shared.pool.call(command!("SCAN", &cursor, "MATCH", pattern, "COUNT", 100i64))?;
        let mut parts = reply.list().fits("SCAN")?.into_iter();
        cursor = parts.next().and_then(Reply::bytes).and_then(|cursor| String::from_utf8(cursor).ok()).fits("SCAN")?;
        found.extend(parts.next().and_then(Reply::texts).fits("SCAN")?);
        if cursor == "0" {
            return Ok(found);
        }
    }
}

/// Whether the process of a server of this host has ended. False for another host.
fn process_is_gone(identity: &str) -> bool {
    let mut parts = identity.split(':');
    let (host, process) = (parts.next(), parts.next().and_then(|process| process.parse::<i32>().ok()));
    let Some(process) = process.filter(|process| *process > 0 && host == Some(&super::hostname())) else { return false };
    // SAFETY: signal 0 is not sent, the call only says whether the process exists.
    unsafe { libc::kill(process, 0) != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) }
}
