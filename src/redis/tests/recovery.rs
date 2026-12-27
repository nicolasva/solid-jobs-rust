//! Recovery gives back the jobs of the servers that are gone, not those of a server that Redis has not heard for a moment.

use super::support::*;
use crate::envelope::now_secs;
use crate::redis::keyspace;
use crate::redis::recovery::{Memory, Recovery};
use crate::redis::server::{Notices, Shared};
use crate::{Client, Conductor, Config, Event};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const FAR: &str = "other-host:1:dead";

/// A server of this host whose process has ended.
fn dead() -> String {
    format!("{}:999999:dead", crate::redis::hostname())
}

/// What a claimed list can hold instead of a job, with the reason given in the quarantine.
fn unreadable() -> Vec<(Vec<u8>, String)> {
    let deep = format!(r#"{{"id":"deep","channel":"default","arguments":{}1{}}}"#, "[".repeat(1_000_000), "]".repeat(1_000_000));
    let entry = |raw: &[u8], reason: &str| (raw.to_vec(), reason.to_string());
    vec![
        entry(b"{broken", "invalid_json"),
        entry(b"", "invalid_json"),
        entry(b"\xff\xfe", "invalid_json"),
        entry(b"{\"id\":\"line\",\"channel\":\"default\",\"arguments\":[\"a\nb\"]}", "invalid_json"),
        entry(deep.as_bytes(), "invalid_json"),
        entry(b"[1]", "not_an_object"),
        entry(br#"{"channel":"default"}"#, "missing_id"),
        entry(br#"{"id":"lost"}"#, "missing_channel"),
        entry(br#"{"id":"list","channel":["default"]}"#, "missing_channel"),
    ]
}

/// A job that this server has taken and not finished.
fn claim_of(setup: &Setup, identity: &str, key: &str) {
    claim_in(setup, identity, 0, key, "default");
}

fn claim_in(setup: &Setup, identity: &str, worker: usize, key: &str, channel: &str) {
    let job = format!(r#"{{"id":"{key}","task":"Counted","arguments":[{{"key":"{key}"}}],"channel":"{channel}"}}"#);
    call!(setup.redis, "LPUSH", keyspace::claimed(identity, &worker.to_string()), job);
}

fn recover(shared: &Shared) -> usize {
    Recovery { shared, host_only: false, memory: None }.run(None, None).unwrap()
}

fn claimed(setup: &Setup) -> Vec<String> {
    setup.redis.keys("solid_jobs:node:*:claimed:*")
}

fn beating_every(config: Config, seconds: f64) -> Arc<Shared> {
    shared(config, |shared| shared.beat_interval = Duration::from_secs_f64(seconds))
}

// Who is gone

#[test]
fn a_server_whose_process_is_not_visible_is_gone_after_three_beats() {
    let setup = Setup::new();
    let (shared, dead) = (shared(setup.config(), |_| {}), dead());
    claim_of(&setup, &dead, "job");
    for (silence, recovered) in [(0.0, 0), (14.0, 0), (16.0, 1)] {
        write_beat(&setup.redis, &dead, silence, 0.0);
        assert_eq!(recover(&shared), recovered, "silent for {silence} s");
    }
    assert_eq!(setup.redis.ids(DEFAULT), ["job"]);
    let events: Vec<_> = setup.events(Event::Recovered).into_iter().map(|event| (event.job_id, event.queue)).collect();
    assert_eq!(events, [("job".to_string(), "default".to_string())]);
}

#[test]
fn a_server_of_this_host_whose_process_runs_is_only_gone_with_its_beat() {
    let setup = Setup::new();
    let shared = shared(setup.config(), |_| {});
    let running = format!("{}:{}:running", crate::redis::hostname(), std::process::id());
    claim_of(&setup, &running, "job");
    write_beat(&setup.redis, &running, 59.0, 0.0);
    assert_eq!(recover(&shared), 0);
    call!(setup.redis, "DEL", keyspace::node(&running));
    assert_eq!(recover(&shared), 1);
}

#[test]
fn the_clocks_of_the_hosts_do_not_matter() {
    let setup = Setup::new();
    let (late, early, dead) = ("other-host:1:late", "other-host:1:early", dead());
    for identity in [late, early, &dead] {
        claim_of(&setup, identity, identity);
    }
    write_beat(&setup.redis, late, 0.0, 120.0);
    write_beat(&setup.redis, early, 0.0, -120.0);
    write_beat(&setup.redis, &dead, 16.0, -120.0);
    assert_eq!((recover(&shared(setup.config(), |_| {})), setup.redis.ids(DEFAULT)), (1, vec![dead]));
}

#[test]
fn a_beat_without_an_expiry_does_not_last_for_ever() {
    // The connection was cut within the first beat.
    let setup = Setup::new();
    for (identity, silence) in [("other-host:1:recent", 0.0), ("other-host:1:old", 61.0)] {
        claim_of(&setup, identity, identity);
        call!(setup.redis, "HSET", keyspace::node(identity), "beat", now_secs() - silence);
    }
    assert_eq!((recover(&shared(setup.config(), |_| {})), setup.redis.ids(DEFAULT)), (1, vec!["other-host:1:old".to_string()]));
}

#[test]
fn servers_that_were_cut_from_redis_keep_their_jobs() {
    let setup = Setup::new();
    let relay = Relay::new(&setup.redis);
    let client = setup.client();
    let keys = [unique("a"), unique("b")];
    let servers: Vec<_> = keys
        .iter()
        .map(|key| {
            publish(&client, key, What::Wait(4_000));
            let config = setup.config_at(&relay.url());
            let mut shared = Arc::into_inner(shared(config, |shared| shared.beat_interval = Duration::from_millis(500))).unwrap();
            shared.started_at = now_secs();
            let server = crate::redis::Server::start(shared).unwrap();
            server.begin();
            server
        })
        .collect();
    wait_for("both jobs", || keys.iter().all(|key| runs(key) == 1));
    relay.break_down();
    sleep(0.3);
    for server in &servers {
        call!(setup.redis, "DEL", keyspace::node(&server.shared().identity));
    }
    relay.restore();
    wait_for("the end of both", || claimed(&setup).is_empty() && setup.redis.count("LLEN", DEFAULT) == 0);
    assert_eq!(keys.map(|key| runs(&key)), [1, 1], "a job ran twice: {:?}", setup.lines());
    for server in servers {
        server.ask_to_stop();
        wait_for("the workers", || server.are_workers_done());
        assert!(server.finish());
    }
}

#[test]
fn a_scheduler_waits_for_three_beats_before_it_judges_the_others_also_after_an_outage() {
    let setup = Setup::new();
    let relay = Relay::new(&setup.redis);
    let shared = beating_every(setup.config_at(&relay.url()), 0.3);
    write_lasting_beat(&setup.redis, &shared.identity);
    claim_of(&setup, FAR, "first");
    let started = Instant::now();
    with_scheduler(&shared, || {
        wait_for("the first one", || setup.redis.ids(DEFAULT) == ["first"]);
        assert!(started.elapsed() >= Duration::from_millis(900), "{:?}", started.elapsed());
        relay.break_down();
        wait_for("the outage", || setup.logged("the scheduler does not reach Redis") > 0);
        claim_of(&setup, FAR, "second");
        let restored = Instant::now();
        relay.restore();
        wait_for("the second one", || setup.redis.ids(DEFAULT) == ["first", "second"]);
        assert!(restored.elapsed() >= Duration::from_millis(900), "{:?}", restored.elapsed());
    });
}

/// The clock of Redis has jumped, or it has started again on an old copy.
#[test]
fn a_scheduler_gives_a_beat_that_has_vanished_the_time_to_come_back() {
    let setup = Setup::new();
    let shared = beating_every(setup.config(), 0.3);
    write_lasting_beat(&setup.redis, &shared.identity);
    write_beat(&setup.redis, FAR, 0.0, 0.0);
    claim_of(&setup, FAR, "running");
    claim_of(&setup, &dead(), "abandoned");
    with_scheduler(&shared, || {
        wait_for("its first judgement", || !setup.redis.ids(DEFAULT).is_empty());
        call!(setup.redis, "DEL", keyspace::node(FAR));
        sleep(0.5);
        write_beat(&setup.redis, FAR, 0.0, 0.0);
        sleep(0.7);
        assert_eq!(setup.redis.ids(DEFAULT), ["abandoned"]);
        call!(setup.redis, "DEL", keyspace::node(FAR));
        let vanished = Instant::now();
        wait_for("the end of its patience", || setup.redis.ids(DEFAULT) == ["abandoned", "running"]);
        assert!(vanished.elapsed() >= Duration::from_millis(900), "{:?}", vanished.elapsed());
    });
}

#[test]
fn a_server_that_dies_while_a_scheduler_looks_on_is_gone_as_soon_as_its_beat_has_expired() {
    let setup = Setup::new();
    let shared = beating_every(setup.config(), 0.1);
    let (mut silent_since, mut notices) = (HashMap::new(), Notices::default());
    let mut look = |silence: f64| {
        write_beat(&setup.redis, FAR, silence, 0.0);
        if silence >= 60.0 {
            call!(setup.redis, "DEL", keyspace::node(FAR));
        }
        let memory = Memory { silent_since: &mut silent_since, notices: &mut notices };
        Recovery { shared: &shared, host_only: false, memory: Some(memory) }.run(None, None).unwrap()
    };
    claim_of(&setup, FAR, "job");
    assert_eq!([look(31.0), look(4.0), look(60.0)], [0, 0, 0], "it has beaten in between");
    look(4.0);
    look(31.0);
    sleep(0.35);
    assert_eq!([look(59.0), look(60.0)], [0, 1]);
    look(60.0);
    assert_eq!(setup.redis.ids(DEFAULT), ["job"]);
    assert!(silent_since.is_empty(), "it is forgotten");
}

#[test]
fn a_scheduler_whose_own_beat_does_not_arrive_judges_nobody() {
    let setup = Setup::new();
    let shared = beating_every(setup.config(), 0.1);
    claim_of(&setup, FAR, "abandoned");
    with_scheduler(&shared, || {
        sleep(1.0);
        assert_eq!(setup.redis.ids(DEFAULT), [""; 0]);
        write_lasting_beat(&setup.redis, &shared.identity);
        wait_for("its judgement", || setup.redis.ids(DEFAULT) == ["abandoned"]);
    });
}

#[test]
fn a_scheduler_never_takes_back_the_jobs_of_its_own_server() {
    let setup = Setup::new();
    let shared = beating_every(setup.config(), 0.01);
    claim_of(&setup, &shared.identity, "mine");
    claim_of(&setup, FAR, "abandoned");
    write_lasting_beat(&setup.redis, &shared.identity);
    with_scheduler(&shared, || {
        wait_for("its judgement", || setup.redis.ids(DEFAULT) == ["abandoned"]);
        call!(setup.redis, "DEL", keyspace::node(&shared.identity)); // a suspended process
        sleep(0.3);
    });
    assert_eq!(setup.redis.ids(DEFAULT), ["abandoned"]);
    assert_eq!(claimed(&setup), [keyspace::claimed(&shared.identity, "0")]);
    let mut recovery = Recovery { shared: &shared, host_only: false, memory: None };
    assert_eq!(recovery.run(None, Some(&shared.identity)).unwrap(), 0);
    assert_eq!(recovery.run(Some(&shared.identity), None).unwrap(), 1);
}

#[test]
fn a_start_leaves_the_servers_of_the_other_hosts_to_its_scheduler() {
    // They have no beat after an outage.
    let setup = Setup::new();
    let near = unique("near");
    claim_of(&setup, FAR, "far");
    claim_of(&setup, &dead(), &near);
    let config = setup.config().poll_interval(Duration::from_secs(3_600));
    assert!(serve_until(config, "the job of this host", || runs(&near) == 1));
    assert_eq!(claimed(&setup), [keyspace::claimed(FAR, "0")]);
    assert_eq!(recover(&shared(setup.config(), |_| {})), 1);
}

// What it moves

#[test]
fn an_unreadable_claim_goes_to_the_quarantine_and_the_others_come_back() {
    let (setup, dead) = (Setup::new(), dead());
    let count = unreadable().len();
    for (index, (raw, _)) in unreadable().into_iter().enumerate() {
        claim_in(&setup, &dead, index, &format!("first-{index}"), "default");
        call!(setup.redis, "LPUSH", keyspace::claimed(&dead, &index.to_string()), raw);
        claim_in(&setup, &dead, index, &format!("last-{index}"), "default");
    }
    assert_eq!(recover(&shared(setup.config(), |_| {})), 2 * count);
    let expected = ["first", "last"].iter().flat_map(|name| (0..count).map(move |index| format!("{name}-{index}")));
    assert_eq!(setup.redis.ids(DEFAULT), sorted(expected));
    assert_eq!(claimed(&setup), [""; 0]);
    assert_eq!(setup.quarantined(), sorted(unreadable()));
    assert_eq!(setup.events(Event::Quarantined).len(), count);
    assert_eq!(setup.logged("to the quarantine"), count, "one for each list");
}

#[test]
fn a_job_that_redis_refuses_stays_claimed_and_the_others_come_back() {
    let (setup, dead, free) = (Setup::new(), dead(), unique("free"));
    call!(setup.redis, "SET", keyspace::channel("odd"), "not a list");
    claim_in(&setup, &dead, 0, "refused", "odd");
    claim_in(&setup, &dead, 1, &free, "default");
    assert!(serve_until(setup.config(), "the other job", || runs(&free) == 1));
    assert_eq!(claimed(&setup), [keyspace::claimed(&dead, "0")]);
    assert!(setup.logged("could not give back the jobs of solid_jobs:node:") > 0, "{:?}", setup.lines());
}

#[test]
fn a_server_starts_when_redis_refuses_to_judge_the_other_nodes() {
    let (setup, runs_key) = (Setup::new(), unique("runs"));
    claim_of(&setup, &dead(), "left");
    publish(&setup.client(), &runs_key, What::Nothing);
    let url = setup.redis.url_for("server", &["~*", "&*", "+@all", "-pttl"]);
    assert!(serve_until(setup.config_at(&url), "the job", || runs(&runs_key) == 1));
    assert_eq!(claimed(&setup), [keyspace::claimed(&dead(), "0")]);
    assert_eq!(setup.logged(":dead, they stay there: Redis: "), 1, "{:?}", setup.lines());
    assert!(setup.logged("NOPERM") > 0);
}

#[test]
fn a_reservation_made_during_the_recovery_is_kept() {
    // By a server that was only slow.
    let setup = Setup::new();
    setup.push([job("first")]);
    let mut slow = Taker::called(setup.config(), "other-host:1:slow");
    let first = slow.next().unwrap();
    setup.push([job("second")]);
    let slow = Arc::new(Mutex::new((slow, None)));
    let taken = slow.clone();
    let config = setup.config().subscribe(move |event| {
        if event.event == Event::Recovered {
            let mut taken = lock(&taken);
            if taken.1.is_none() {
                taken.1 = taken.0.next();
            }
        }
    });
    assert_eq!(recover(&shared(config, |_| {})), 1);
    let (mut slow, second) = Arc::into_inner(slow).unwrap().into_inner().unwrap();
    let second = second.unwrap();
    assert_eq!(second.job.id(), "second");
    assert!(!slow.complete(first));
    assert!(slow.complete(second), "the reservation was erased");
    assert_eq!((setup.redis.ids(DEFAULT), claimed(&setup)), (vec!["first".to_string()], vec![]));
}

#[test]
fn a_lost_reply_to_a_restoration_gives_each_job_back_once() {
    let setup = Setup::new();
    let relay = Relay::new(&setup.redis);
    let shared = shared(setup.config_at(&relay.url()), |_| {});
    for id in ["a", "b"] {
        claim_of(&setup, &dead(), id);
    }
    let lost = relay.lose_reply("redis.call(\"rpush\", ", 1);
    assert_eq!((recover(&shared), lost.hits()), (2, 1));
    let events = [("job.recovered", "a".to_string()), ("job.recovered", "b".to_string())];
    assert_eq!(setup.all_events(), events);
    assert_eq!((setup.redis.ids(DEFAULT), claimed(&setup)), (vec!["a".to_string(), "b".into()], vec![]));
    assert_eq!(setup.redis.keys("solid_jobs:publication:*"), [""; 0], "a barrier would hold the job back");
}

#[test]
fn a_job_comes_back_byte_for_byte() {
    let (setup, dead) = (Setup::new(), dead());
    let payloads: Vec<Vec<u8>> = vec![
        br#"{"task":"X","id":"numbers","channel":"default","arguments":[12345678901234567,0.30000000000000004,1.0,1e3]}"#.to_vec(),
        br#"{"channel":"default","arguments":[[],{"list":[]},{},null],"task":"X","id":"empty"}"#.to_vec(),
        "{ \"id\": \"text\", \"channel\": \"default\", \"task\": \"X\", \"arguments\": [\"\\u00e9/\\/ é\"] }".into(),
        br#"{"id":"current","channel":"default","task":"X","arguments":[],"_solid_jobs_publication":"0123456789abcdef"}"#.to_vec(),
        br#"{"id":"odd","channel":"default","task":"X","arguments":[],"_solid_jobs_publication":[1]}"#.to_vec(),
        b"{\"id\":\"bytes\",\"channel\":\"default\",\"task\":\"X\",\"arguments\":[\"\xff\"]}".to_vec(),
    ];
    for (index, payload) in payloads.iter().enumerate() {
        call!(setup.redis, "LPUSH", keyspace::claimed(&dead, &index.to_string()), payload);
    }
    assert_eq!(recover(&shared(setup.config(), |_| {})), payloads.len());
    assert_eq!(sorted(setup.redis.list(DEFAULT)), sorted(payloads.clone()));
    assert_eq!(setup.redis.keys("solid_jobs:publication:*"), [""; 0]);
    let taken = Taker::new(setup.config()).take(payloads.len());
    assert_eq!(sorted(taken), ["bytes", "current", "empty", "numbers", "odd", "text"]);
}

/// The jobs of a server that was killed are run by another one, once.
#[test]
fn the_jobs_of_a_killed_server_run_elsewhere() {
    let (setup, key) = (Setup::new(), unique("left"));
    claim_of(&setup, &dead(), &key);
    let conductor = Conductor::start(Client::connect(setup.config()).unwrap(), registry()).unwrap();
    wait_for("the job", || runs(&key) == 1 && claimed(&setup).is_empty());
    assert!(conductor.stop());
    assert_eq!((runs(&key), setup.redis.count("LLEN", DEFAULT)), (1, 0));
}
