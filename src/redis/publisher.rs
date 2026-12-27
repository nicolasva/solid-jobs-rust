//! How a job gets into Redis: into its channel, or into the planned ones, which the scheduler of a server moves when they are
//! due.

use super::barrier::{self, Barrier};
use super::job::{depth, has_half_of_a_character, text_of, Job, MAX_DEPTH};
use super::keyspace;
use super::pool::Pool;
use super::value::{command, Command, Reply};
use crate::backend::NewJob;
use crate::envelope::now_ms;
use crate::error::{Error, RedisFailure, Result};
use crate::options::TaskOptions;
use std::collections::BTreeMap;

/// What the reply to a command of a publication must be.
enum Expected {
    Ok,
    AtLeast(i64),
}

/// Stores the jobs in one request, and returns their barriers.
pub(crate) fn persist(pool: &Pool, jobs: &[NewJob]) -> Result<Vec<Barrier>> {
    let (mut commands, mut expected, mut barriers) = (Vec::new(), Vec::new(), Vec::new());
    let mut ready: BTreeMap<&str, Vec<Job>> = BTreeMap::new();
    for new in jobs {
        let mut job = Job::of(&new.envelope)?;
        if job.raw("arguments").map_or(0, depth) >= MAX_DEPTH {
            return Err(Error::InvalidJob("the arguments are nested too deeply".into()));
        }
        match new.run_at {
            Some(at) if at.is_finite() => {
                job.remove("queued_ms");
                commands.push(command!("ZADD", keyspace::PLANNED, at, job.to_json()));
                expected.push(Expected::AtLeast(0));
            }
            Some(_) => return Err(Error::InvalidJob("the time of the job is not a number".into())),
            None => ready.entry(&new.envelope.channel).or_default().push(job),
        }
    }
    for (channel, mut group) in ready {
        commands.push(command!("SADD", keyspace::CHANNELS, channel));
        expected.push(Expected::AtLeast(0));
        for job in &mut group {
            let barrier = Barrier::new();
            job.set("queued_ms", &now_ms());
            job.set(barrier::FIELD, &barrier.publication);
            commands.push(barrier.mark());
            expected.push(Expected::Ok);
            barriers.push(barrier);
        }
        expected.push(Expected::AtLeast(group.len() as i64));
        commands.push(Command::new("LPUSH").arg(keyspace::channel(channel)).args(group.iter().map(Job::to_json)));
    }
    confirm(&pool.pipeline(&commands)?, &expected)?;
    Ok(barriers)
}

/// A publication is only acknowledged by replies that fit its commands. Any other one would belong to another request, and says
/// nothing about this one. The replies are not quoted: they may be the data of someone else.
fn confirm(replies: &[Reply], expected: &[Expected]) -> Result<()> {
    let fits = |(reply, expected): (&Reply, &Expected)| match (expected, reply) {
        (Expected::Ok, reply) => reply.text() == Some("OK"),
        (Expected::AtLeast(least), Reply::Int(count)) => count >= least,
        _ => false,
    };
    if replies.len() == expected.len() && replies.iter().zip(expected).all(fits) {
        return Ok(());
    }
    let message = "Redis did not confirm the publication: its replies do not fit the commands";
    Err(Error::redis(RedisFailure::Protocol, message, true))
}

/// The job of a member of the planned or failed ones, as it goes into its channel, or why it cannot, as a fixed code.
pub(crate) fn promotion(raw: &[u8], defaults: &TaskOptions) -> std::result::Result<Job, &'static str> {
    let mut job = Job::object(raw)?;
    if job.text("task").is_none_or(|task| task.is_empty()) {
        return Err("invalid_task");
    }
    if !job.raw("arguments").is_some_and(|arguments| arguments.starts_with('[')) {
        return Err("invalid_arguments");
    }
    if matches!(text_of(raw), std::borrow::Cow::Owned(_)) || has_half_of_a_character(&text_of(raw)) {
        return Err("unencodable");
    }
    let channel = match job.raw("channel") {
        None => defaults.channel.clone().unwrap_or_else(|| "default".into()),
        Some(raw) => match job.text("channel") {
            Some(name) => name,
            None if job.number("channel").is_some() => raw.to_string(),
            None => return Err("invalid_envelope"),
        },
    };
    job.set("channel", &channel);
    if job.raw("max_failures").is_none() {
        job.set("max_failures", &defaults.max_failures.unwrap_or(25));
    }
    if let (None, Some(seconds)) = (job.raw("retry_within"), defaults.retry_within) {
        job.set("retry_within", &seconds);
    }
    if matches!(job.raw("id"), None | Some("null" | "false" | "\"\"")) {
        job.set("id", &uuid::Uuid::new_v4().to_string());
    }
    if job.raw("created_ms").is_none() {
        job.set("created_ms", &now_ms());
    }
    job.remove("run_at");
    Ok(job)
}

/// Prepares a stored job for its channel: when it got there, and its barrier.
pub(crate) fn queue(job: &mut Job) -> Barrier {
    let barrier = Barrier::new();
    job.set("queued_ms", &now_ms());
    job.set(barrier::FIELD, &barrier.publication);
    barrier
}

/// Puts a stored job into its channel, or among the planned ones.
pub(crate) fn publish_again(pool: &Pool, mut job: Job, channel: &str) -> Result<Barrier> {
    let barrier = queue(&mut job);
    let commands = [
        command!("SADD", keyspace::CHANNELS, channel),
        barrier.mark(),
        command!("LPUSH", keyspace::channel(channel), job.to_json()),
    ];
    confirm(&pool.pipeline(&commands)?, &[Expected::AtLeast(0), Expected::Ok, Expected::AtLeast(1)])?;
    Ok(barrier)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn promoted(raw: &str) -> std::result::Result<String, &'static str> {
        promotion(raw.as_bytes(), &TaskOptions::default().channel("default").max_failures(25)).map(|job| job.to_json())
    }

    #[test]
    fn a_member_that_is_not_a_job_has_a_reason() {
        let deep = format!(r#"{{"id":"d","task":"T","arguments":{}{}}}"#, "[".repeat(1_000), "]".repeat(1_000));
        for (raw, reason) in [
            (r#"{"id":"cut","task":"Rec"#, "invalid_json"),
            (deep.as_str(), "invalid_json"),
            ("[1,2]", "not_an_object"),
            (r#"{"id":"t","arguments":[]}"#, "invalid_task"),
            (r#"{"id":"a","task":"T","arguments":{}}"#, "invalid_arguments"),
            (r#"{"id":"h","task":"T","arguments":["half of an emoji \ud83d"]}"#, "unencodable"),
            (r#"{"id":"c","task":"T","arguments":[],"channel":["default"]}"#, "invalid_envelope"),
        ] {
            assert_eq!(promoted(raw), Err(reason), "{}", &raw[..raw.len().min(40)]);
        }
        let binary = b"{\"id\":\"b\",\"task\":\"T\",\"arguments\":[\"\xff\xfe\"],\"channel\":\"default\"}";
        assert_eq!(promotion(binary, &TaskOptions::default()).err(), Some("unencodable"));
    }

    #[test]
    fn a_promoted_job_keeps_its_big_numbers_and_gets_the_defaults() {
        let raw = r#"{"id":"n","task":"X","arguments":[12345678901234567890, 1.0],"created_ms":1,"run_at":5}"#;
        assert_eq!(
            promoted(raw).unwrap(),
            r#"{"id":"n","task":"X","arguments":[12345678901234567890, 1.0],"created_ms":1,"channel":"default","max_failures":25}"#
        );
    }

    #[test]
    fn a_publication_is_only_confirmed_by_the_replies_that_fit_it() {
        let expected = [Expected::AtLeast(0), Expected::Ok, Expected::AtLeast(2)];
        let ok = || Reply::Bytes("OK".into());
        assert!(confirm(&[Reply::Int(0), ok(), Reply::Int(2)], &expected).is_ok());
        for replies in [
            vec![Reply::Int(0), ok(), Reply::Int(1)],
            vec![Reply::Int(0), Reply::Int(1), Reply::Int(2)],
            vec![Reply::Int(0), ok()],
            vec![ok(), ok(), Reply::Int(2)],
        ] {
            assert!(confirm(&replies, &expected).unwrap_err().outcome_unknown());
        }
    }
}
