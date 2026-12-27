//! A job is stored before its publisher has announced it. Until then a short-lived key, its barrier, keeps the workers away.

use super::pool::Pool;
use super::scripts::RELEASE;
use super::value::{command, Arg, Command};
use super::{keyspace, token};
use crate::error::Result;

pub(crate) const FIELD: &str = "_solid_jobs_publication";
pub(crate) const TIMEOUT_MS: u64 = 30_000;

#[derive(Clone, Debug)]
pub(crate) struct Barrier {
    pub key: String,
    pub publication: String,
    pub owner: String,
}

impl Barrier {
    pub(crate) fn new() -> Self {
        Self::of(token())
    }

    pub(crate) fn of(publication: String) -> Self {
        Self { key: keyspace::publication(&publication), publication, owner: token() }
    }

    pub(crate) fn mark(&self) -> Command {
        command!("SET", &self.key, &self.owner, "PX", TIMEOUT_MS)
    }
}

/// Until it is done, the jobs wait for the end of their barriers.
pub(crate) fn release(pool: &Pool, barriers: &[Barrier]) -> Result<()> {
    if barriers.is_empty() {
        return Ok(());
    }
    let keys: Vec<&str> = barriers.iter().map(|barrier| barrier.key.as_str()).collect();
    RELEASE.run_safely(pool, &keys, barriers.iter().map(|barrier| Arg::from(&barrier.owner)).collect()).map(drop)
}
