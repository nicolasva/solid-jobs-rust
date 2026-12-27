//! The scripts that Redis runs. Ruby, Node, Python and Rust servers share one Redis: they are the same ones, byte for byte.
//!
//! Lua has no rollback: each script checks what it can first, and takes a job out of its place last.

use super::pool::Pool;
use super::value::{Arg, Command, Reply};
use crate::error::{Error, Result};
use std::sync::OnceLock;

pub(crate) struct Script {
    pub text: &'static str,
    sha: OnceLock<String>,
}

impl Script {
    const fn new(text: &'static str) -> Self {
        Self { text, sha: OnceLock::new() }
    }

    fn sha(&self) -> &str {
        self.sha.get_or_init(|| super::sha1(self.text.as_bytes()))
    }

    /// By its name, or by its text when Redis does not know it yet.
    fn call(&self, pool: &Pool, keys: &[&str], arguments: Vec<Arg>, idempotent: bool) -> Result<Reply> {
        let command = |name: &str, script: &str| {
            let command = Command::new(name).arg(script).arg(keys.len()).args(keys.iter().copied()).args(arguments.clone());
            if idempotent { command.idempotent() } else { command }
        };
        match pool.call(command("EVALSHA", self.sha())) {
            Err(Error::Redis { message, .. }) if message.contains("NOSCRIPT") => pool.call(command("EVAL", self.text)),
            result => result,
        }
    }

    pub(crate) fn run(&self, pool: &Pool, keys: &[&str], arguments: Vec<Arg>) -> Result<Reply> {
        self.call(pool, keys, arguments, false)
    }

    /// For a script that recognises its own first run: it is sent again when its reply is lost.
    pub(crate) fn run_safely(&self, pool: &Pool, keys: &[&str], arguments: Vec<Arg>) -> Result<Reply> {
        self.call(pool, keys, arguments, true)
    }
}

/// Finds the oldest job of the channel whose publication is finished. A job that still has its barrier keeps its place: its
/// publisher is at work, or it has gone and the barrier will expire. Only a row of 20 such jobs could stop the channel until
/// then: abandoned for 5 seconds, it goes behind the others. Recovery names the barrier of a job without a publication field
/// after the bytes of the job.
///
/// An entry that is not a job also keeps its place. Once it is the oldest one, it is returned without a job, and the claim
/// sets it aside.
macro_rules! find {
    () => {
        r#"local function read(payload)
  local readable, job = pcall(cjson.decode, payload)
  if readable and type(job) == "table" then
    local kind = type(job["id"])
    if kind == "string" or kind == "number" then
      return job
    end
  end
end

local function find(prefix)
  local barrier
  local function published(payload, job)
    local publication = job["_solid_jobs_publication"]
    if type(publication) ~= "string" then
      publication = redis.sha1hex(payload)
    end
    barrier = prefix .. publication
    return redis.call("exists", barrier) == 0
  end

  local payload = redis.call("lindex", KEYS[1], -1)
  if not payload then
    return nil
  end
  local job = read(payload)
  if not job then
    return payload
  end
  if published(payload, job) then
    return payload, job
  end

  for index = 2, 20 do
    payload = redis.call("lindex", KEYS[1], -index)
    if not payload then
      return nil
    end
    job = read(payload)
    if job and published(payload, job) then
      return payload, job
    end
  end

  if redis.call("pttl", barrier) < 25000 then
    for _ = 1, 20 do
      redis.call("lpush", KEYS[1], redis.call("rpop", KEYS[1]))
    end
  end
  return nil
end
"#
    };
}

macro_rules! reserve {
    () => {
        concat!(find!(), r#"if redis.call("exists", KEYS[2]) == 1 then
  return 0
end
local payload, job = find(ARGV[5])
if not job then
  return payload and {payload}
end

local attempt = redis.call("hincrby", KEYS[4], job["id"], 1)
local metadata = {
  task_id = job["id"],
  claim_token = ARGV[1],
  node_id = ARGV[2],
  executor_id = ARGV[3],
  channel = job["channel"],
  claimed_at = tonumber(ARGV[4]),
  attempt = attempt
}
redis.call("hset", KEYS[3], ARGV[3], cjson.encode(metadata))
redis.call("lpush", KEYS[2], payload)
redis.call("lrem", KEYS[1], -1, payload)
return {payload, attempt}
"#)
    };
}

/// KEYS: channel, claimed list, claims of the node, attempts. ARGV: claim token, node, executor, time, barrier prefix.
///
/// Replies nil without a job, {payload} for an entry that is not a job, and 0 if this worker already has a claim. It only
/// asks for a job when it has none, so Redis has run an earlier call too late, after the worker had given up waiting for its
/// reply. A second claim would hide the first one.
pub(crate) static RESERVE: Script = Script::new(reserve!());

/// KEYS: channel. ARGV: barrier prefix. Without reliable fetch.
pub(crate) static POP_READY: Script = Script::new(concat!(find!(), r#"local payload, job = find(ARGV[1])
if not job then
  return payload and {payload}
end
redis.call("lrem", KEYS[1], -1, payload)
return payload
"#));

/// KEYS: claims of the node, attempts. ARGV: job, executor, metadata.
pub(crate) static REGISTER: Script = Script::new(r#"local attempt = redis.call("hincrby", KEYS[2], ARGV[1], 1)
local metadata = cjson.decode(ARGV[3])
metadata["attempt"] = attempt
redis.call("hset", KEYS[1], ARGV[2], cjson.encode(metadata))
return attempt
"#);

/// KEYS: claimed list, claims of the node, attempts. ARGV: payload, executor, claim token, job.
pub(crate) static ACK: Script = Script::new(r#"local metadata = redis.call("hget", KEYS[2], ARGV[2])
if not metadata then
  return 0
end
if cjson.decode(metadata)["claim_token"] ~= ARGV[3] then
  return 0
end
local removed = redis.call("lrem", KEYS[1], 1, ARGV[1])
redis.call("hdel", KEYS[2], ARGV[2])
if removed > 0 then
  redis.call("hdel", KEYS[3], ARGV[4])
end
return removed
"#);

/// KEYS: claimed list, claims of the node, channel. ARGV: payload, executor, claim token.
pub(crate) static REQUEUE: Script = Script::new(r#"local metadata = redis.call("hget", KEYS[2], ARGV[2])
if not metadata then
  return 0
end
if cjson.decode(metadata)["claim_token"] ~= ARGV[3] then
  return 0
end
local removed = redis.call("lrem", KEYS[1], 1, ARGV[1])
if removed > 0 then
  redis.call("rpush", KEYS[3], ARGV[1])
end
redis.call("hdel", KEYS[2], ARGV[2])
return removed
"#);

/// ACK, then RESERVE with its own keys and arguments. In one script, both run or none does: as two commands, a Redis that has
/// restarted could know only the second script, and the finished job would run again.
///
/// ARGV: those of RESERVE, then payload, claim token and id of the finished job.
pub(crate) static ACK_AND_RESERVE: Script = Script::new(concat!(r#"local acknowledged = 0
local held = redis.call("hget", KEYS[3], ARGV[3])
if held and cjson.decode(held)["claim_token"] == ARGV[7] then
  acknowledged = redis.call("lrem", KEYS[2], 1, ARGV[6])
  redis.call("hdel", KEYS[3], ARGV[3])
  if acknowledged > 0 then
    redis.call("hdel", KEYS[4], ARGV[8])
  end
end
local function reserve()
"#, reserve!(), r#"end
return {acknowledged, reserve()}
"#));

/// KEYS: source set, channel, channels set, publication barrier.
/// ARGV: member, payload, owner of the barrier, its time to live (ms), channel, due cutoff.
///
/// Key types are checked before the first write. The score check keeps a late call from moving an identical member that was
/// scheduled again. A call that finds the member gone but its own barrier owner in place is a replay of a call that succeeded.
pub(crate) static PROMOTE: Script = Script::new(r#"local expected = {"zset", "list", "set", "string"}
for index, key in ipairs(KEYS) do
  local kind = redis.call("type", key)["ok"]
  if kind ~= "none" and kind ~= expected[index] then
    return redis.error_reply("WRONGTYPE SolidJobs promotion: " .. key .. " is a " .. kind)
  end
end
local score = redis.call("zscore", KEYS[1], ARGV[1])
if score and tonumber(score) <= tonumber(ARGV[6]) then
  redis.call("zrem", KEYS[1], ARGV[1])
  redis.call("set", KEYS[4], ARGV[3], "PX", ARGV[4])
  redis.call("sadd", KEYS[3], ARGV[5])
  redis.call("lpush", KEYS[2], ARGV[2])
  return 1
end
if redis.call("get", KEYS[4]) == ARGV[3] then
  return 1
end
return 0
"#);

/// KEYS: source set, quarantine raw hash, quarantine metadata hash. ARGV: member, quarantine id, metadata, due cutoff.
pub(crate) static QUARANTINE: Script = Script::new(r#"local expected = {"zset", "hash", "hash"}
for index, key in ipairs(KEYS) do
  local kind = redis.call("type", key)["ok"]
  if kind ~= "none" and kind ~= expected[index] then
    return redis.error_reply("WRONGTYPE SolidJobs quarantine: " .. key .. " is a " .. kind)
  end
end
local score = redis.call("zscore", KEYS[1], ARGV[1])
if score and tonumber(score) <= tonumber(ARGV[4]) then
  redis.call("hset", KEYS[2], ARGV[2], ARGV[1])
  redis.call("hset", KEYS[3], ARGV[2], ARGV[3])
  redis.call("zrem", KEYS[1], ARGV[1])
  return 1
end
if redis.call("hexists", KEYS[2], ARGV[2]) == 1 then
  return 1
end
return 0
"#);

/// Moves the oldest entry of a list to the quarantine. KEYS: list, quarantine raw hash, quarantine metadata hash, and for a
/// claimed list the claims of its node. ARGV: entry, quarantine id, metadata, executor.
pub(crate) static FROM_LIST: Script = Script::new(r#"local expected = {"list", "hash", "hash", "hash"}
for index, key in ipairs(KEYS) do
  local kind = redis.call("type", key)["ok"]
  if kind ~= "none" and kind ~= expected[index] then
    return redis.error_reply("WRONGTYPE SolidJobs quarantine: " .. key .. " is a " .. kind)
  end
end
if redis.call("lindex", KEYS[1], -1) == ARGV[1] then
  redis.call("hset", KEYS[2], ARGV[2], ARGV[1])
  redis.call("hset", KEYS[3], ARGV[2], ARGV[3])
  redis.call("rpop", KEYS[1])
  if KEYS[4] and redis.call("exists", KEYS[1]) == 0 then
    redis.call("hdel", KEYS[4], ARGV[4])
  end
  return 1
end
return redis.call("hexists", KEYS[2], ARGV[2])
"#);

/// Puts the oldest entry of a list behind the jobs of its channel. KEYS: list, channel, and for a claimed list the claims of
/// its node. ARGV: entry, executor.
pub(crate) static POSTPONE: Script = Script::new(r#"if redis.call("lindex", KEYS[1], -1) == ARGV[1] then
  redis.call("lpush", KEYS[2], ARGV[1])
  redis.call("rpop", KEYS[1])
  if KEYS[3] and redis.call("exists", KEYS[1]) == 0 then
    redis.call("hdel", KEYS[3], ARGV[2])
  end
end
"#);

/// KEYS: claimed list, channel, publication barrier, claims of the node. ARGV: payload, owner of the barrier, its time to live
/// (ms), executor.
///
/// The payload is moved as it is: cjson would change its numbers and its empty lists. Sent again after a lost reply, the call
/// finds its own barrier.
pub(crate) static RESTORE_ONE: Script = Script::new(r#"if redis.call("lindex", KEYS[1], -1) == ARGV[1] then
  redis.call("set", KEYS[3], ARGV[2], "PX", ARGV[3])
  redis.call("rpush", KEYS[2], ARGV[1])
  redis.call("rpop", KEYS[1])
  if redis.call("exists", KEYS[1]) == 0 then
    redis.call("hdel", KEYS[4], ARGV[4])
  end
  return 1
end
if redis.call("get", KEYS[3]) == ARGV[2] then
  return 1
end
return 0
"#);

/// KEYS: publication barriers. ARGV: their owners.
pub(crate) static RELEASE: Script = Script::new(r#"local released = 0
for index, key in ipairs(KEYS) do
  if redis.call("get", key) == ARGV[index] then
    released = released + redis.call("del", key)
  end
end
return released
"#);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_scripts_are_those_of_the_other_languages() {
        for (script, sha) in [
            (&RESERVE, "9140596c51d534aa79271f2a958cf69e5fbd55bf"),
            (&POP_READY, "9039d286eb3ff1ee80a4949823a24922f0a4d42a"),
            (&REGISTER, "8471ae104cf054a911b2140229322a5df9410d1c"),
            (&ACK, "647596b6683a3f6556626eab555efd34cad2ee28"),
            (&REQUEUE, "17f923edcb14eda0993c03123482e6e749a3e44c"),
            (&ACK_AND_RESERVE, "d502f383984d0fbe6b173ab6e4b54c875fa63efe"),
            (&PROMOTE, "a54fe6e055fea05f381ef36811620559a4596fff"),
            (&QUARANTINE, "86ab61335cf147fdf5b9c6e8444b6fe0fae0c90c"),
            (&FROM_LIST, "504988cb7c4d1f9e900c9f031c97c2433e905c08"),
            (&POSTPONE, "b7f7feea0431fcf5591edc9433840f925a6b7449"),
            (&RESTORE_ONE, "2b46f0e8718442d32a4d55ab63d77076c589365f"),
            (&RELEASE, "ea299fcab1c5af6db813be73b0ece3c373c87ddf"),
        ] {
            assert_eq!(script.sha(), sha, "{}", script.text);
        }
    }
}
