//! Gives back the jobs that the servers that are gone had taken.

use super::barrier::{self, Barrier};
use super::job::Job;
use super::keyspace;
use super::quarantine::{self, Owner};
use super::scripts::RESTORE_ONE;
use super::server::{Notices, Shared};
use super::value::{command, Fits, Reply};
use crate::config::Level;
use crate::error::{Error, RedisFailure, Result};
use crate::instrumentation::Event;
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

const CLAIMED: &str = ":claimed:";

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
                        recovered += self.restore(source, Owner { claims: &keyspace::claims(identity), executor })?;
                    }
                }
                Err(error) => self.refused(&keyspace::node(identity), error)?,
            }
        }
        Ok(recovered)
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
    fn restore(&mut self, source: &str, owner: Owner) -> Result<usize> {
        let mut restored = 0;
        let mut work = || -> Result<()> {
            // Only as many jobs as the list has now: a server that is judged dead by mistake goes on taking some.
            for _ in 0..self.shared.pool.call(command!("LLEN", source))?.int().fits("LLEN")? {
                restored += usize::from(self.restore_oldest(source, owner)?);
            }
            Ok(())
        };
        if let Err(error) = work() {
            self.refused(source, error)?;
        }
        Ok(restored)
    }

    fn restore_oldest(&mut self, source: &str, owner: Owner) -> Result<bool> {
        let shared = self.shared;
        let Some(payload) = shared.pool.call(command!("LINDEX", source, -1i64))?.bytes() else { return Ok(false) };
        let job = Job::read(&payload).and_then(|job| match job.text("channel") {
            Some(channel) => Ok((job, channel)),
            None => Err("missing_channel"),
        });
        let (job, channel) = match job {
            Ok(found) => found,
            Err(reason) => {
                quarantine::from_list(shared, source, &payload, reason, Some(owner))?;
                let message =
                    format!("moved an entry of {source} to the quarantine ({reason}); inspect it with Catalog::quarantined");
                self.report(&format!("quarantined {source}"), Level::Warning, message);
                return Ok(false);
            }
        };
        // As the claims name it: without a publication field (another program), the bytes of the job do.
        let barrier = Barrier::of(job.text(barrier::FIELD).unwrap_or_else(|| super::sha1(&payload)));
        let keys = [source, &keyspace::channel(&channel), &barrier.key, owner.claims];
        let arguments =
            vec![(&payload).into(), (&barrier.owner).into(), barrier::TIMEOUT_MS.into(), owner.executor.into()];
        if RESTORE_ONE.run_safely(&shared.pool, &keys, arguments)?.int().fits("EVAL")? != 1 {
            return Ok(false);
        }
        shared.emit(Event::Recovered, |event| super::server::notification(event, &job, &channel));
        if let Err(error) = barrier::release(&shared.pool, &[barrier]) {
            let message = format!("could not release a job that is given back, it waits until its barrier expires: {error}");
            shared.config.log(Level::Warning, &message);
        }
        Ok(true)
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
