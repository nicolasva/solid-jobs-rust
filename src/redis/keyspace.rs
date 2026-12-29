//! The keys of SolidJobs in Redis, which the servers of all languages share.

pub(crate) const PREFIX: &str = "solid_jobs";
pub(crate) const CHANNELS: &str = "solid_jobs:channels";
pub(crate) const PAUSED_CHANNELS: &str = "solid_jobs:paused_channels";
pub(crate) const PLANNED: &str = "solid_jobs:planned";
pub(crate) const RETRIES: &str = "solid_jobs:retries";
pub(crate) const DISCARDED: &str = "solid_jobs:discarded";
pub(crate) const NODES: &str = "solid_jobs:nodes";
pub(crate) const ATTEMPTS: &str = "solid_jobs:attempts";
pub(crate) const PUBLICATION_PREFIX: &str = "solid_jobs:publication:";
pub(crate) const CRASHES_PREFIX: &str = "solid_jobs:crashes:";
pub(crate) const PROCESSED: &str = "solid_jobs:metrics:processed";
pub(crate) const FAILED: &str = "solid_jobs:metrics:failed";
pub(crate) const CHANNEL_PREFIX: &str = "solid_jobs:channel:";
pub(crate) const QUARANTINE_RAW: &str = "solid_jobs:quarantine:raw";
pub(crate) const QUARANTINE_META: &str = "solid_jobs:quarantine:meta";
pub(crate) const PROBE_PREFIX: &str = "solid_jobs:probe:";

pub(crate) fn channel(name: &str) -> String {
    format!("{CHANNEL_PREFIX}{name}")
}

pub(crate) fn publication(digest: &str) -> String {
    format!("{PUBLICATION_PREFIX}{digest}")
}

pub(crate) fn node(identity: &str) -> String {
    format!("{PREFIX}:node:{identity}")
}

pub(crate) fn node_work(identity: &str) -> String {
    format!("{PREFIX}:node:{identity}:work")
}

pub(crate) fn node_signals(identity: &str) -> String {
    format!("{PREFIX}:node:{identity}:signals")
}

/// The servers that have ended while this job was running, see [`super::scripts::RESTORE_ONE`].
pub(crate) fn crashes(job: &str) -> String {
    format!("{CRASHES_PREFIX}{job}")
}

pub(crate) fn claims(identity: &str) -> String {
    format!("{PREFIX}:node:{identity}:claims")
}

pub(crate) fn claimed(identity: &str, executor: &str) -> String {
    format!("{PREFIX}:node:{identity}:claimed:{executor}")
}
