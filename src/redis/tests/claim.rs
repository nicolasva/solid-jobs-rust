//! How a worker takes a job: from a channel that also holds something else than jobs, after a call that Redis has run too late,
//! and while its channels are paused.

use super::support::*;
use crate::redis::keyspace;
use crate::redis::scripts::RESERVE;
use crate::redis::value::Reply;
use crate::{Event, RedisFailure};

fn claimed() -> String {
    keyspace::claimed(WORKER, "0")
}

fn nested(depth: usize) -> Vec<u8> {
    format!(r#"{{"id":"deep","task":"Counted","arguments":{}1{}}}"#, "[".repeat(depth), "]".repeat(depth)).into()
}

/// What a channel can hold instead of a job, with the reason given in the quarantine. Redis and Rust do not refuse the same
/// JSON: Rust does not read a line break within a text, and Redis neither half of a surrogate pair nor 1001 levels.
fn unreadable() -> Vec<(Vec<u8>, String)> {
    let entry = |raw: &str, reason: &str| (raw.as_bytes().to_vec(), reason.to_string());
    vec![
        entry("{broken", "invalid_json"),
        entry("", "invalid_json"),
        (b"\xff\xfe".to_vec(), "invalid_json".into()),
        entry("{\"id\":\"line\",\"task\":\"Counted\",\"arguments\":[\"a\nb\"]}", "invalid_json"),
        entry(r#"{"id":"half","task":"Counted","arguments":["\ud800"]}"#, "invalid_json"),
        (nested(1_000), "invalid_json".into()),
        (nested(100_000), "invalid_json".into()),
        entry("[]", "not_an_object"),
        entry("null", "not_an_object"),
        entry("\"text\"", "not_an_object"),
        entry(r#"{"task":"Counted","arguments":[]}"#, "missing_id"),
        entry(r#"{"id":null,"task":"Counted","arguments":[]}"#, "missing_id"),
        entry(r#"{"id":["list"],"task":"Counted","arguments":[]}"#, "missing_id"),
        entry(r#"{"id":true,"task":"Counted","arguments":[]}"#, "missing_id"),
    ]
}

/// Only Rust refuses it: Redis has taken it out of its channel by then.
fn line() -> Vec<u8> {
    unreadable().swap_remove(3).0
}

#[test]
fn an_entry_that_is_not_a_job_goes_to_the_quarantine() {
    for reliable in [true, false] {
        let setup = Setup::new();
        for (index, (raw, _)) in unreadable().into_iter().enumerate() {
            setup.push([raw, job(&format!("good-{index}")).into_bytes()]);
        }
        let taken = Taker::new(setup.config().reliable_fetch(reliable)).take_all(&setup.redis);
        assert_eq!(taken, (0..unreadable().len()).map(|index| format!("good-{index}")).collect::<Vec<_>>());
        assert_eq!(setup.quarantined(), sorted(unreadable()));
        assert_eq!(setup.claims(), [""; 0]);

        let announced = setup.events(Event::Quarantined);
        assert_eq!(announced.len(), unreadable().len());
        assert!(announced.iter().all(|event| event.quarantine_id.is_some() && event.reason.is_some()));
        // Redis has already taken the ones that only Rust refuses out of their channel.
        let sources = sorted(announced.into_iter().filter_map(|event| event.source));
        let elsewhere = sources.into_iter().filter(|source| source != DEFAULT).collect::<Vec<_>>();
        assert_eq!(elsewhere, if reliable { vec![claimed()] } else { vec![] });
        assert_eq!(setup.logged("to the quarantine"), 1, "one warning per minute is enough");
    }
}

/// An ACL that lists the keys of an older version refuses the quarantine until somebody corrects it.
fn refused_quarantine(entries: [Vec<u8>; 2], reliable: bool) {
    let setup = Setup::new();
    let [first, second] = entries.clone();
    setup.push([first, job("first").into(), second, job("second").into()]);
    call!(setup.redis, "LPUSH", keyspace::channel("urgent"), "{broken");
    let url = setup.redis.url_for("engine", &["+@all", "~solid_jobs:[^q]*"]);
    let config = setup.config_at(&url).channels([("urgent", 1), ("default", 1)]);
    let config = config.channel_order(crate::ChannelOrder::Priority).reliable_fetch(reliable);
    let mut taker = Taker::new(config);

    assert_eq!(taker.take(6), ["first", "second"]);
    assert_eq!(sorted(setup.redis.list(DEFAULT)), sorted(entries.clone()), "the entries stay in their channel");
    assert_eq!(setup.redis.list(&keyspace::channel("urgent")), [b"{broken"]);
    assert_eq!(setup.claims(), [""; 0]);
    assert_eq!(setup.logged("could not move an entry"), 1, "one error per minute is enough: {:?}", setup.lines());
    assert_eq!(setup.logged("NOPERM"), 1);

    call!(setup.redis, "ACL", "SETUSER", "engine", "~*");
    assert_eq!(taker.take(6), [""; 0]);
    let [first, second] = entries;
    assert_eq!(setup.quarantined().into_iter().map(|(raw, _)| raw).collect::<Vec<_>>(), sorted([first, second, b"{broken".to_vec()]));
    assert_eq!(setup.redis.count("LLEN", DEFAULT), 0);
}

#[test]
fn a_refused_quarantine_stops_neither_the_jobs_of_its_channel_nor_the_other_channels() {
    refused_quarantine([b"{broken".to_vec(), line()], true);
}

#[test]
fn a_refused_quarantine_stops_no_job_without_reliable_fetch() {
    refused_quarantine([b"{broken".to_vec(), b"[]".to_vec()], false);
}

#[test]
fn a_server_goes_on_after_entries_that_it_cannot_read() {
    let setup = Setup::new();
    let key = unique("good");
    setup.push([br#"{"task":"X","channel":"default","arguments":[]}"#.to_vec(), line(), b"{broken".to_vec()]);
    publish(&setup.client(), &key, What::Nothing);
    assert!(serve_until(setup.config(), "the job", || runs(&key) == 1));
    assert_eq!(setup.quarantined().len(), 3);
}

#[test]
fn an_entry_that_is_not_a_job_waits_behind_the_jobs_of_a_publication() {
    let setup = Setup::new();
    let waiting = r#"{"id":"waiting","_solid_jobs_publication":"unfinished"}"#;
    setup.push([waiting, "{broken", &job("next")]);
    let barrier = keyspace::publication("unfinished");
    call!(setup.redis, "SET", &barrier, "owner", "PX", 30_000);
    let mut taker = Taker::new(setup.config());
    assert_eq!((taker.take_all(&setup.redis), setup.quarantined().len()), (vec!["next".to_string()], 0));
    call!(setup.redis, "DEL", &barrier);
    assert_eq!((taker.take_all(&setup.redis), setup.quarantined().len()), (vec!["waiting".to_string()], 1));
}

#[test]
fn an_acknowledgement_that_meets_an_entry_that_is_not_a_job_counts_and_the_next_job_is_taken() {
    let setup = Setup::new();
    setup.push([&job("first"), "{broken", &job("second")]);
    let mut taker = Taker::new(setup.config());
    let (first, mut outcome) = (taker.next().unwrap(), Vec::new());
    taker.claims.defer_ack(first, &mut |_, _| panic!("too early"));
    let next = taker.claims.next(&mut |record, acknowledged| outcome.push((record.job.id(), acknowledged))).unwrap();
    assert!(next.is_none());
    assert_eq!(outcome, [("first".to_string(), true)]);
    assert_eq!(taker.next().unwrap().job.id(), "second");
}

// An acknowledgement, a requeue

#[test]
fn a_claim_ends_once() {
    let setup = Setup::new();
    setup.push([job("a")]);
    let (mut first, mut second) = (Taker::new(setup.config()), Taker::called(setup.config(), "host:2:x"));
    let record = first.next().unwrap();
    assert_eq!((record.job.id().as_str(), record.attempt), ("a", Some(1)));
    assert!(second.next().is_none());
    assert!(first.claims.requeue(&record).unwrap());
    assert!(!first.claims.requeue(&record).unwrap());
    let again = second.next().unwrap();
    assert_eq!(again.attempt, Some(2));
    assert!(!first.complete(record), "the claim belongs to someone else");
    assert!(second.complete(again));
    assert_eq!((setup.redis.count("LLEN", DEFAULT), setup.claims()), (0, vec![]));
}

#[test]
fn an_acknowledgement_goes_out_with_the_next_reservation() {
    let setup = Setup::new();
    setup.push([job("a"), job("b")]);
    let mut taker = Taker::new(setup.config());
    let (first, mut outcomes) = (taker.next().unwrap(), Vec::new());
    taker.claims.defer_ack(first, &mut |_, _| panic!("too early"));
    let second = taker.claims.next(&mut |_, acknowledged| outcomes.push(acknowledged)).unwrap().unwrap();
    assert_eq!((second.job.id().as_str(), &outcomes), ("b", &vec![true]));
    taker.claims.defer_ack(second, &mut |_, _| panic!("too early"));
    assert!(taker.claims.next(&mut |_, acknowledged| outcomes.push(acknowledged)).unwrap().is_none());
    assert_eq!((outcomes, setup.claims()), (vec![true, true], vec![]));
}

#[test]
fn a_worker_that_starts_again_takes_the_job_that_it_has_left_behind() {
    let setup = Setup::new();
    setup.push([job("a")]);
    let before = Taker::new(setup.config()).next().unwrap();
    let mut taker = Taker::new(setup.config());
    let again = taker.next().unwrap();
    assert_eq!((again.job.id(), &again.token, again.attempt), ("a".into(), &before.token, before.attempt));
    assert!(taker.complete(again));
}

#[test]
fn a_job_without_a_claim_gets_one() {
    let setup = Setup::new();
    call!(setup.redis, "LPUSH", claimed(), job("bare"));
    let mut taker = Taker::new(setup.config());
    let record = taker.next().unwrap();
    assert_eq!((record.job.id().as_str(), record.attempt), ("bare", Some(1)));
    assert!(taker.complete(record));
    assert_eq!(setup.claims(), [""; 0]);
}

// A reservation that Redis runs late

/// The call of a worker that Redis has received long after it was sent.
fn late_reservation(setup: &Setup) -> Reply {
    let keys = [DEFAULT, &claimed(), &keyspace::claims(WORKER), keyspace::ATTEMPTS];
    let prefix = keyspace::PUBLICATION_PREFIX.into();
    let arguments = vec!["late-token".into(), WORKER.into(), "0".into(), 1.0.into(), prefix, "3".into()];
    RESERVE.run(backend(&setup.config()).pool(), &keys, arguments).unwrap()
}

#[test]
fn a_late_reservation_takes_nothing_while_the_worker_has_a_job() {
    let setup = Setup::new();
    setup.push([job("first"), job("second")]);
    let mut taker = Taker::new(setup.config());
    let first = taker.next().unwrap();
    assert_eq!(late_reservation(&setup), Reply::Int(0));
    assert!(taker.complete(first), "the first reservation was replaced");
    assert_eq!((taker.take_all(&setup.redis), setup.claims()), (vec!["second".to_string()], vec![]));
}

#[test]
fn a_late_reservation_is_taken_over_by_its_worker() {
    for deferred in [false, true] {
        let setup = Setup::new();
        setup.push([job("first"), job("second"), job("third")]);
        let mut taker = Taker::new(setup.config());
        let first = taker.next().unwrap();
        if deferred {
            // Redis has run the acknowledgement, and its reply is late too.
            assert!(Taker::new(setup.config()).complete(first.clone()));
            taker.claims.defer_ack(first, &mut |_, _| {});
        } else {
            assert!(taker.complete(first));
        }
        late_reservation(&setup);
        let second = taker.next().unwrap();
        assert_eq!((second.job.id().as_str(), second.token.as_deref(), second.attempt), ("second", Some("late-token"), Some(1)));
        let reserved = setup.events(Event::Reserved);
        assert_eq!(reserved.iter().map(|event| event.job_id.as_str()).collect::<Vec<_>>(), ["first", "second"]);
        assert!(reserved.iter().all(|event| event.attempt == Some(1)));
        assert!(taker.complete(second));
        assert_eq!((taker.take_all(&setup.redis), setup.claims()), (vec!["third".to_string()], vec![]));
    }
}

// Redis cannot store the reservation, or the channels are paused

#[test]
fn a_job_stays_in_its_channel_when_redis_cannot_store_its_reservation() {
    for key in [claimed(), keyspace::claims(WORKER), keyspace::ATTEMPTS.into()] {
        let setup = Setup::new();
        setup.push([job("kept")]);
        call!(setup.redis, "SET", &key, "neither a list nor a hash");
        let refused = Taker::new(setup.config()).claims.next(&mut |_, _| {}).unwrap_err();
        assert!(matches!(refused, crate::Error::Redis { failure: RedisFailure::Command, .. }), "{refused}");
        assert_eq!(setup.redis.list(DEFAULT), [job("kept").into_bytes()]);
        assert_eq!(setup.redis.exists(&claimed()), key == claimed());
    }
}

#[test]
fn a_worker_whose_channels_are_all_paused_takes_nothing_until_one_is_resumed() {
    let setup = Setup::new();
    let channel = setup.client().catalog().unwrap().channel("default");
    channel.pause().unwrap();
    setup.push([job("waiting")]);
    let mut taker = Taker::new(setup.config());
    assert!(taker.next().is_none());
    assert!(channel.is_paused().unwrap());
    channel.resume().unwrap();
    taker.claims.look_for_paused_channels_again();
    assert_eq!(taker.take_all(&setup.redis), ["waiting"]);
}

#[test]
fn a_paused_channel_does_not_stop_the_other_ones() {
    let setup = Setup::new();
    setup.client().catalog().unwrap().channel("default").pause().unwrap();
    setup.push([job("waiting")]);
    call!(setup.redis, "LPUSH", keyspace::channel("other"), job("free"));
    let mut taker = Taker::new(setup.config().channels([("default", 3), ("other", 1)]));
    assert_eq!(taker.take(3), ["free"]);
}

#[test]
fn the_channels_are_asked_as_often_as_they_weigh() {
    let setup = Setup::new();
    for index in 0..8 {
        for channel in ["a", "b"] {
            call!(setup.redis, "LPUSH", keyspace::channel(channel), job(&format!("{channel}{index}")));
        }
    }
    let config = setup.config().channels([("a", 3), ("b", 1)]);
    let taken = Taker::new(config.clone()).take(8);
    assert_eq!(taken.iter().filter(|id| id.starts_with('a')).count(), 6, "{taken:?}");
    let taken = Taker::new(config.channel_order(crate::ChannelOrder::Priority)).take(3);
    assert_eq!(taken, ["a6", "a7", "b2"], "the first channel that has a job comes first");
}

#[test]
fn a_job_whose_publisher_has_gone_does_not_stop_the_jobs_behind_it() {
    let setup = Setup::new();
    call!(setup.redis, "SET", keyspace::publication("p1"), "owner", "PX", 30_000);
    setup.push([r#"{"id":"unfinished","_solid_jobs_publication":"p1"}"#, &job("next")]);
    let mut taker = Taker::new(setup.config());
    assert_eq!(taker.take(1), ["next"]);
    assert_eq!(setup.redis.ids(DEFAULT), ["unfinished"], "it keeps its place");
}
