//! Tells Redis every five seconds that this server lives, what it runs and what it has done. Recovery and the consoles of all
//! languages read it.

use super::keyspace;
use super::server::Shared;
use super::value::{command, Command};
use crate::config::Level;
use crate::error::Result;
use serde_json::json;
use std::time::{Duration, Instant};

/// Beats until the end, and after it as long as a job still runs: the claims of this server are only safe meanwhile.
pub(crate) fn run(shared: &Shared) {
    let mut next = Instant::now() + shared.beat_interval;
    loop {
        if shared.end.wait(next.saturating_duration_since(Instant::now())) {
            if !shared.is_working() {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        if Instant::now() >= next {
            next = Instant::now() + shared.beat_interval;
            if let Err(error) = beat(shared) {
                shared.config.log(Level::Warning, &format!("the heartbeat failed, trying again: {error}"));
            }
        }
    }
    if let Err(error) = beat(shared).and_then(|()| forget(shared)) {
        shared.config.log(Level::Warning, &format!("the end of the heartbeat failed: {error}"));
    }
}

pub(crate) fn beat(shared: &Shared) -> Result<()> {
    let (processed, failed) = shared.take_counts();
    let sent = send(shared, processed, failed);
    if let Err(error) = &sent {
        if !error.outcome_unknown() {
            shared.count(processed, failed); // otherwise Redis may have counted them already
        }
    }
    sent
}

fn send(shared: &Shared, processed: u64, failed: u64) -> Result<()> {
    let (node, work) = (keyspace::node(&shared.identity), keyspace::node_work(&shared.identity));
    let details = json!({
        "hostname": super::hostname(), "pid": std::process::id(), "started_at": shared.started_at,
        "channels": shared.channels.iter().map(|channel| &channel.name).collect::<Vec<_>>(), "labels": [],
        "identity": shared.identity,
    });
    let running = shared.running();
    let ttl = shared.beat_ttl.as_secs();
    let mut commands = Vec::new();
    // Only a beat without these two is safe to repeat.
    for (key, count) in [(keyspace::PROCESSED, processed), (keyspace::FAILED, failed)] {
        if count > 0 {
            commands.push(command!("INCRBY", key, count));
        }
    }
    let quiet = if shared.is_paused() { "true" } else { "false" };
    commands.extend([
        command!("SADD", keyspace::NODES, &shared.identity).idempotent(),
        command!("HSET", &node, "info", details.to_string(), "beat", super::now(), "busy", running.len(), "quiet", quiet)
            .args(["concurrency".to_string(), shared.config.concurrency.to_string()])
            .idempotent(),
        command!("EXPIRE", &node, ttl).idempotent(),
        command!("DEL", &work).idempotent(),
    ]);
    if !running.is_empty() {
        let fields = running.into_iter().flat_map(|(worker, job)| [worker.to_string(), job]);
        commands.push(Command::new("HSET").arg(&work).args(fields).idempotent());
    }
    commands.push(command!("EXPIRE", &work, ttl).idempotent());
    shared.pool.pipeline(&commands).map(drop)
}

fn forget(shared: &Shared) -> Result<()> {
    let commands = [
        command!("SREM", keyspace::NODES, &shared.identity).idempotent(),
        command!("DEL", keyspace::node(&shared.identity)).idempotent(),
        command!("DEL", keyspace::node_work(&shared.identity)).idempotent(),
    ];
    shared.pool.pipeline(&commands).map(drop)
}
