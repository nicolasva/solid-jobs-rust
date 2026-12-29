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
        concat!(find!(), r#"local gate = KEYS[3] .. ":gate"
local waited
if redis.call("exists", KEYS[2], gate) > 0 then
  if redis.call("exists", KEYS[2]) == 1 then
    return 0
  end
  if redis.call("get", gate) ~= KEYS[1]
    or (redis.call("hlen", KEYS[3]) > 0 and redis.call("pttl", gate) > 5000) then
    return nil
  end
  redis.call("del", gate)
  waited = true
end
local payload, job = find(ARGV[5])
if not job then
  return payload and {payload}
end

local attempt = redis.call("hincrby", KEYS[4], job["id"], 1)
local limit = tonumber(ARGV[6])
local crashes, suspect
if limit and attempt > 1 then
  local id, doubt = job["id"]
  if type(id) == "number" then
    id = string.format("%.17g", id)
  end
  local counted = redis.pcall("hvals", "solid_jobs:crashes:" .. id)
  for _, running in ipairs(counted) do
    doubt = doubt or running ~= "1"
  end
  if doubt and #counted >= limit then
    local alone = tonumber(ARGV[12]) or 60000
    crashes = #counted
    local running = redis.call("hvals", KEYS[3])
    for _, metadata in ipairs(running) do
      local readable, claim = pcall(cjson.decode, metadata)
      if readable and claim["suspect"] then
        redis.call("hincrby", KEYS[4], job["id"], -1)
        redis.call("lpush", KEYS[1], payload)
        redis.call("lrem", KEYS[1], -1, payload)
        return nil
      end
    end
    if #running > 0 and not waited then
      redis.call("hincrby", KEYS[4], job["id"], -1)
      redis.call("set", gate, KEYS[1], "PX", alone + 5000)
      return {payload, 0, crashes}
    end
    suspect = true
    if #running == 0 then
      redis.call("set", gate, ARGV[1], "PX", alone * 2 ^ math.min(crashes - limit, 12))
    end
  end
end
local metadata = {
  task_id = job["id"],
  claim_token = ARGV[1],
  node_id = ARGV[2],
  executor_id = ARGV[3],
  channel = job["channel"],
  claimed_at = tonumber(ARGV[4]),
  attempt = attempt,
  max_crashes = limit,
  doubt = tonumber(ARGV[10]),
  behind = ARGV[11] ~= "" and ARGV[11] or nil,
  suspect = suspect
}
redis.call("hset", KEYS[3], ARGV[3], cjson.encode(metadata))
redis.call("lpush", KEYS[2], payload)
redis.call("lrem", KEYS[1], -1, payload)
return {payload, attempt, not waited and crashes or nil}
"#)
    };
}

/// KEYS: channel, claimed list, claims of the node, attempts.
/// ARGV: claim token, node, executor, time, barrier prefix, limit of the crashes (or empty). Then, only where they are needed,
/// because each argument costs time: the job that [`ACK_AND_RESERVE`] ends (three places), how many crashes more a server needs
/// that also works for another backend, the claim that the job waits for (Node.js), and another time alone (for the tests of the
/// Ruby version).
///
/// Replies nil without a job, {payload} for an entry that is not a job, and 0 if this worker already has a claim. It only
/// asks for a job when it has none, so Redis has run an earlier call too late, after the worker had given up waiting for its
/// reply. A second claim would hide the first one.
///
/// A server that ends takes all its jobs with it, and one of them can be the cause (see [`RESTORE_ONE`]). A job that was there as
/// many times as `Config::max_crashes` says, and never alone, therefore runs alone the next time: either it ends well, or nothing
/// else has ended the server. Two such jobs never run together on a server, the second one goes behind the others of its channel.
/// The gate keeps the other workers of the server from taking a job. It holds
/// - the channel of this job while the jobs that already run have time to end. Then it runs, with those that still do;
/// - its claim token while it runs alone.
///
/// It runs alone for 60 seconds the first time, then for twice as long after each crash, up to 68 hours. The jobs that already
/// run have 60 seconds as well. The reply is {payload, 0, crashes} when it has to wait, and has the number of its crashes in third
/// place when it starts alone at once.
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

/// Whether this is the claim with this token. It looks at the text first, because decoding each claim costs time.
macro_rules! owns {
    () => {
        r#"local function owns(metadata, token)
  return string.find(metadata, '"claim_token":"' .. token .. '"', 1, true)
    or cjson.decode(metadata)["claim_token"] == token
end
"#
    };
}

/// KEYS: claimed list, claims of the node, attempts. ARGV: payload, executor, claim token, job.
pub(crate) static ACK: Script = Script::new(concat!(owns!(), r#"local metadata = redis.call("hget", KEYS[2], ARGV[2])
if not metadata or not owns(metadata, ARGV[3]) then
  return 0
end
local removed = redis.call("lrem", KEYS[1], 1, ARGV[1])
redis.call("hdel", KEYS[2], ARGV[2])
if string.find(metadata, '"suspect":true', 1, true) then
  redis.call("del", KEYS[2] .. ":gate")
end
if removed > 0 then
  redis.call("hdel", KEYS[3], ARGV[4])
end
return removed
"#));

/// KEYS: claimed list, claims of the node, channel. ARGV: payload, executor, claim token.
pub(crate) static REQUEUE: Script = Script::new(concat!(owns!(), r#"local metadata = redis.call("hget", KEYS[2], ARGV[2])
if not metadata or not owns(metadata, ARGV[3]) then
  return 0
end
local removed = redis.call("lrem", KEYS[1], 1, ARGV[1])
if removed > 0 then
  redis.call("rpush", KEYS[3], ARGV[1])
end
redis.call("hdel", KEYS[2], ARGV[2])
if string.find(metadata, '"suspect":true', 1, true) then
  redis.call("del", KEYS[2] .. ":gate")
end
return removed
"#));

/// Marks the jobs that a server still runs when it is told to stop: if its process is killed before they end, they are not the
/// cause. But the job of a worker that has ended by itself is.
///
/// KEYS: claims of the node. ARGV: the workers that have ended by themselves.
pub(crate) static STOPPING: Script = Script::new(r#"local ended = {}
for _, executor in ipairs(ARGV) do
  ended[executor] = true
end
local claims = redis.call("hgetall", KEYS[1])
for index = 1, #claims, 2 do
  local readable, claim = pcall(cjson.decode, claims[index + 1])
  if readable and type(claim) == "table" and not ended[claims[index]] then
    claim["stopping"] = true
    redis.call("hset", KEYS[1], claims[index], cjson.encode(claim))
  end
end
"#);

/// ACK, then RESERVE with its own keys and arguments. In one script, both run or none does: as two commands, a Redis that has
/// restarted could know only the second script, and the finished job would run again.
///
/// ARGV: those of RESERVE. The finished job is in the places 7 to 9: payload, claim token and id.
pub(crate) static ACK_AND_RESERVE: Script = Script::new(concat!(owns!(), r#"local acknowledged = 0
local held = redis.call("hget", KEYS[3], ARGV[3])
if held and owns(held, ARGV[8]) then
  acknowledged = redis.call("lrem", KEYS[2], 1, ARGV[7])
  redis.call("hdel", KEYS[3], ARGV[3])
  if string.find(held, '"suspect":true', 1, true) then
    redis.call("del", KEYS[3] .. ":gate")
  end
  if acknowledged > 0 then
    redis.call("hdel", KEYS[4], ARGV[9])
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

/// Gives one job back to its channel, or abandons it.
///
/// KEYS: claimed list, channel, publication barrier, claims of the node, attempts.
/// ARGV: payload, owner of the barrier, its time to live (ms), executor, claim token, key of the crashes of the job, time that a
/// crash counts (ms), how many jobs can have caused the end of this claim (empty: the script finds out), then for a job that is
/// abandoned: key of the discarded jobs, time, oldest time and last rank that they keep, time in milliseconds, id of the job.
/// The two keys among them are new here. Redis refuses a whole call for one of its KEYS, and the permissions of an older version
/// do not name them.
///
/// The jobs that can have ended a server are those that it was running. Not those that it had reserved ahead (`behind` names the
/// claim that they wait for), nor those that a stop had to interrupt (`stopping`). The first call for a node writes their number
/// into all its claims (`ended_with`), because each call takes one away. If one has no number, the node was judged by mistake
/// and has taken this job since: they are counted again. A crash is a field of the job named after the claim, so it counts once,
/// whatever is sent again or interrupted.
///
/// The job is only abandoned if it was alone. So another job cannot be the cause, see [`RESERVE`].
///
/// The payload is moved as it is: cjson would change its numbers and its empty lists. Sent again after a lost reply, the call
/// finds its own barrier.
///
/// Replies 0 if there is nothing to do, {1, crashes, jobs} for a job given back and {2, crashes, 1} for an abandoned one. The number
/// of jobs is 0 if this is no crash of the job, and -1 if Redis refuses the key of its crashes: it comes back all the same.
pub(crate) static RESTORE_ONE: Script = Script::new(r#"local function read(metadata)
  local readable, claim = pcall(cjson.decode, metadata or "")
  if readable and type(claim) == "table" and type(claim["claim_token"]) == "string" then
    return claim
  end
  return {claim_token = ""}
end

local function given_back(limit)
  local jobs = limit and redis.pcall("hget", ARGV[6], ARGV[5])
  if type(jobs) == "table" then
    return {1, 0, -1}
  end
  return {1, jobs and redis.call("hlen", ARGV[6]) or 0, tonumber(jobs or 0)}
end

-- The job with the reason of its end. Its other fields stay as they are
-- written. To find the commas between them, the rest is hidden in a copy.
local function abandoned_job(crashes)
  local function hide(text)
    return string.rep("_", #text)
  end
  local fields = string.match(ARGV[1], "{(.*)}")
  local commas = string.gsub(fields, string.char(92) .. ".", "__")
  commas = string.gsub(commas, '"[^"]*"', hide)
  commas = string.gsub(commas, "%b[]", hide)
  commas = string.gsub(commas, "%b{}", hide)

  local replaced = {
    ["_solid_jobs_publication"] = true,
    exception_type = true,
    exception_message = true,
    last_failed_ms = true,
    crash_count = true
  }
  local job, names, from = {}, {}, 1
  for comma in string.gmatch(commas .. ",", "(),") do
    local field = string.sub(fields, from, comma - 1)
    local name = string.match(field, '"([^"]*)"') or ""
    names[name] = true
    if not replaced[name] then
      table.insert(job, field)
    end
    from = comma + 1
  end
  if not names["first_failed_ms"] then
    table.insert(job, '"first_failed_ms":' .. ARGV[13])
  end
  if not names["failure_count"] then
    table.insert(job, '"failure_count":0')
  end
  table.insert(job, '"exception_type":"SolidJobs::TooManyCrashes"')
  table.insert(job, '"exception_message":"its server has ended ' .. crashes .. ' times while it was running"')
  table.insert(job, '"last_failed_ms":' .. ARGV[13])
  table.insert(job, '"crash_count":' .. crashes)
  return "{" .. table.concat(job, ",") .. "}"
end

local claim = read(redis.call("hget", KEYS[4], ARGV[4]))
if redis.call("lindex", KEYS[1], -1) ~= ARGV[1] or claim["claim_token"] ~= ARGV[5] then
  local owner = redis.call("get", KEYS[3]) or ""
  if owner == ARGV[2] then
    return given_back(true)
  elseif string.sub(owner, 1, #ARGV[2] + 1) == ARGV[2] .. ":" then
    return {2, tonumber(string.sub(owner, #ARGV[2] + 2)), 1}
  end
  return 0
end

local limit = claim["max_crashes"]
local jobs = tonumber(ARGV[8])
if limit and not jobs then
  local entries, counted = redis.call("hgetall", KEYS[4]), true
  for index = 2, #entries, 2 do
    counted = counted and (string.find(entries[index], '"ended_with":', 1, true)
      or read(entries[index])["claim_token"] == "")
  end
  if not counted then
    local claims, tokens, running = {}, {}, 0
    for index = 1, #entries, 2 do
      local other = read(entries[index + 1])
      if other["claim_token"] ~= "" then
        claims[entries[index]] = other
        tokens[other["claim_token"]] = true
      end
    end
    for _, other in pairs(claims) do
      if other["stopping"] or (other["behind"] and tokens[other["behind"]]) then
        other["ended_with"] = 0
      else
        other["ended_with"] = nil
        running = running + 1
      end
    end
    for executor, other in pairs(claims) do
      other["ended_with"] = other["ended_with"] or running
      redis.call("hset", KEYS[4], executor, cjson.encode(other))
    end
    claim = claims[ARGV[4]]
  end
  jobs = claim["ended_with"]
end

local crashes, job
if limit and jobs > 0 then
  local counted = redis.pcall("hlen", ARGV[6])
  if type(counted) == "number" then
    crashes = counted + 1 - redis.call("hexists", ARGV[6], ARGV[5])
    if jobs == 1 and crashes > limit + (claim["doubt"] or 0) then
      job = abandoned_job(crashes)
    else
      redis.pcall("hset", ARGV[6], ARGV[5], jobs)
      redis.pcall("pexpire", ARGV[6], ARGV[7])
    end
  end
end

if job then
  redis.call("zadd", ARGV[9], ARGV[10], job)
  redis.call("zremrangebyscore", ARGV[9], "-inf", ARGV[11])
  redis.call("zremrangebyrank", ARGV[9], 0, ARGV[12])
  redis.call("set", KEYS[3], ARGV[2] .. ":" .. crashes, "PX", ARGV[3])
  redis.call("hdel", KEYS[5], ARGV[14])
  redis.call("del", ARGV[6])
else
  redis.call("set", KEYS[3], ARGV[2], "PX", ARGV[3])
  redis.call("rpush", KEYS[2], ARGV[1])
end
redis.call("rpop", KEYS[1])
if redis.call("exists", KEYS[1]) == 0 then
  redis.call("hdel", KEYS[4], ARGV[4])
end
if claim["suspect"] then
  redis.call("del", KEYS[4] .. ":gate")
end
if job then
  return {2, crashes, 1}
end
return given_back(limit)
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
            (&RESERVE, "84e4c8578de230716dde2d81c5c17c7f3d7b345e"),
            (&POP_READY, "9039d286eb3ff1ee80a4949823a24922f0a4d42a"),
            (&REGISTER, "8471ae104cf054a911b2140229322a5df9410d1c"),
            (&ACK, "f9feeee06162630743dacd8375d93c462c9f0376"),
            (&REQUEUE, "7c4cd2668dd8525962d2692e8752a4f14be9dfb4"),
            (&STOPPING, "cbf1076a3baf87ebeb03ed5e06c3a2d8f5fa9445"),
            (&ACK_AND_RESERVE, "3ec8b9443b14bdb16dc6297b3a6a03eab920caeb"),
            (&PROMOTE, "a54fe6e055fea05f381ef36811620559a4596fff"),
            (&QUARANTINE, "86ab61335cf147fdf5b9c6e8444b6fe0fae0c90c"),
            (&FROM_LIST, "504988cb7c4d1f9e900c9f031c97c2433e905c08"),
            (&POSTPONE, "b7f7feea0431fcf5591edc9433840f925a6b7449"),
            (&RESTORE_ONE, "84ad4d25d8359ee37cd1afe2e7f660d815d126b3"),
            (&RELEASE, "ea299fcab1c5af6db813be73b0ece3c373c87ddf"),
        ] {
            assert_eq!(script.sha(), sha, "{}", script.text);
        }
    }
}
