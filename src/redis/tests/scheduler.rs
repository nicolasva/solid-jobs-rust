//! The scheduler moves the due jobs of all languages, and keeps what it cannot move.

use super::support::*;
use crate::envelope::now_secs;
use crate::redis::keyspace;
use crate::redis::scheduler::Scheduler;
use crate::{Client, Config, Enqueued, Event, Publication, PublishInterceptor, Result, SubmitOptions, Task};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

fn scheduler(config: Config) -> Scheduler {
    Scheduler::new(shared(config, |_| {}))
}

fn tick(scheduler: &mut Scheduler) -> usize {
    scheduler.enqueue_due(now_secs()).unwrap()
}

#[test]
fn a_planned_job_waits_for_its_time() {
    let setup = Setup::new();
    let client = setup.client();
    let id = Counted::new("due").with_options(later(60)).enqueue(&client).unwrap().id;
    let mut scheduler = scheduler(setup.config());
    assert_eq!((tick(&mut scheduler), setup.redis.count("ZCARD", keyspace::PLANNED)), (0, 1));
    assert!(setup.redis.members(keyspace::PLANNED)[0].get("run_at").is_none());
    assert_eq!(scheduler.enqueue_due(now_secs() + 61.0).unwrap(), 1);
    assert_eq!((setup.redis.ids(DEFAULT), setup.redis.count("ZCARD", keyspace::PLANNED)), (vec![id.clone()], 0));
    assert_eq!(setup.redis.keys("solid_jobs:publication:*"), [""; 0], "a barrier would hold the job back");
    let events = ["job.enqueued", "job.journaled", "job.enqueued", "job.journaled"].map(|name| (name, id.clone()));
    assert_eq!(setup.all_events(), events, "once when it was planned, once when it became ready");
}

#[test]
fn a_promoted_job_keeps_its_big_numbers() {
    let setup = Setup::new();
    let arguments = r#""arguments":[12345678901234567890, 9007199254740993,1.0]"#;
    plan(&setup.redis, format!(r#"{{"id":"n","task":"X","channel":"default",{arguments}}}"#), 1.0);
    assert_eq!(tick(&mut scheduler(setup.config())), 1);
    let ready = || String::from_utf8(setup.redis.list(DEFAULT).remove(0)).unwrap();
    assert!(ready().contains(arguments) && ready().contains(r#""max_failures":25"#), "{}", ready());
    let jobs = setup.client().catalog().unwrap().channel("default").jobs().unwrap();
    assert!(jobs[0].requeue().unwrap());
    assert_eq!(setup.redis.count("LLEN", DEFAULT), 1);
    assert!(ready().contains(arguments), "{}", ready());
}

#[test]
fn publish_interceptors_do_not_run_again_for_a_job_that_becomes_due() {
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    struct Counting;
    impl PublishInterceptor for Counting {
        fn around(&self, _: &Publication, next: &mut dyn FnMut() -> Result<Enqueued>) -> Result<Enqueued> {
            CALLS.fetch_add(1, Ordering::SeqCst);
            next()
        }
    }
    let setup = Setup::new();
    let config = setup.config().use_publish_interceptor(Counting);
    let past = SubmitOptions { run_at: Some(now_secs() - 1.0), ..SubmitOptions::default() };
    Counted::new("a").with_options(past).enqueue(&Client::connect(config.clone()).unwrap()).unwrap();
    assert_eq!(tick(&mut scheduler(config)), 1);
    assert_eq!((CALLS.load(Ordering::SeqCst), setup.redis.count("LLEN", DEFAULT)), (1, 1));
}

#[test]
fn a_member_that_is_not_a_job_goes_to_the_quarantine_byte_for_byte_and_the_others_are_promoted() {
    let setup = Setup::new();
    let malformed: Vec<(Vec<u8>, String)> = vec![
        (br#"{"id":"cut","task":"Rec"#.to_vec(), "invalid_json".into()),
        ("[".repeat(100_000).into(), "invalid_json".into()),
        (b"[1,2]".to_vec(), "not_an_object".into()),
        (br#"{"id":"t","arguments":[]}"#.to_vec(), "invalid_task".into()),
        (br#"{"id":"a","task":"Counted","arguments":{}}"#.to_vec(), "invalid_arguments".into()),
        (br#"{"id":"h","task":"Counted","arguments":["half of an emoji \ud83d"]}"#.to_vec(), "unencodable".into()),
        (b"{\"id\":\"b\",\"task\":\"Counted\",\"arguments\":[\"\xff\xfe\"],\"channel\":\"default\"}".to_vec(), "unencodable".into()),
        (br#"{"id":"c","task":"Counted","arguments":[],"channel":["default"]}"#.to_vec(), "invalid_envelope".into()),
    ];
    for (raw, _) in &malformed {
        plan(&setup.redis, raw, 1.0);
    }
    plan(&setup.redis, job("good"), 2.0);
    assert_eq!(tick(&mut scheduler(setup.config())), 1);
    assert_eq!((setup.redis.count("ZCARD", keyspace::PLANNED), setup.redis.ids(DEFAULT)), (0, vec!["good".to_string()]));
    assert_eq!(setup.quarantined(), sorted(malformed));
    assert_eq!(setup.events(Event::Quarantined).len(), 8);
    assert_eq!(setup.logged("quarantine"), 1, "one message per minute");

    let catalog = setup.client().catalog().unwrap();
    assert_eq!(catalog.counters().unwrap().quarantined, 8);
    let entries = catalog.quarantined().unwrap();
    assert!(entries.iter().all(|entry| entry.source() == keyspace::PLANNED));
    let entry = entries.iter().find(|entry| entry.detail("job_id") == Some("a".into())).unwrap();
    assert!(entry.requeue(&serde_json::json!({"id": "a", "task": "Counted", "arguments": [{"key": "a"}]})).unwrap());
    assert_eq!((setup.quarantined().len(), setup.redis.ids(DEFAULT)), (7, vec!["a".to_string(), "good".into()]));
}

/// A user without rights on the keys of the quarantine: an ACL that was written for an older version.
#[test]
fn a_quarantine_that_redis_refuses_for_ever_stops_no_job_and_remembers_nothing() {
    let setup = Setup::new();
    for (key, id) in [(keyspace::PLANNED, "p"), (keyspace::RETRIES, "r")] {
        for index in 0..3 {
            call!(setup.redis, "ZADD", key, 1, format!("{{broken {id}{index}"));
        }
    }
    let url = setup.redis.url_for("old", &["+@all", "~solid_jobs:[^q]*"]);
    let mut scheduler = scheduler(setup.config_at(&url));
    for index in 0..5 {
        plan(&setup.redis, job(&format!("good-{index}")), 2.0);
        assert_eq!(tick(&mut scheduler), 1, "tick {index}");
        assert_eq!(scheduler.unconfirmed(), 6, "only those of this tick");
    }
    assert_eq!(setup.redis.count("LLEN", DEFAULT), 5);
    let remaining = [keyspace::PLANNED, keyspace::RETRIES].map(|key| setup.redis.count("ZCARD", key));
    assert_eq!(remaining, [3, 3], "they stay where they are");
    assert_eq!(setup.events(Event::Enqueued).len(), 5, "one for each job");
    assert_eq!((setup.events(Event::Quarantined).len(), setup.logged("NOPERM")), (0, 4), "{:?}", setup.lines());

    call!(setup.redis, "ACL", "SETUSER", "old", "~*");
    assert_eq!(tick(&mut scheduler), 0);
    assert_eq!((setup.quarantined().len(), scheduler.unconfirmed()), (6, 0));
}

#[test]
fn a_job_whose_channel_has_left_this_redis_is_held_reported_and_released_by_hand() {
    let setup = Setup::new();
    let id = "00000000-0000-4000-8000-000000000001";
    let moved = &format!(r#"{{"id":"{id}","task":"Counted","arguments":[{{"key":"stays"}}],"channel":"moved"}}"#);
    call!(setup.redis, "ZADD", keyspace::RETRIES, 1, moved);
    plan(&setup.redis, job("goes"), 1.0);
    let config = setup.config().backend("elsewhere", "memory://").channel_backend("moved", "elsewhere");
    let mut scheduler = scheduler(config.clone());
    assert_eq!((tick(&mut scheduler), tick(&mut scheduler)), (1, 0));
    assert_eq!((setup.redis.count("ZCARD", keyspace::RETRIES), setup.redis.count("LLEN", DEFAULT)), (1, 1));
    let blocked = setup.events(Event::PromotionBlocked);
    let blocked: Vec<_> = blocked.iter().map(|event| (event.job_id.as_str(), event.backend.as_deref(), event.due_at)).collect();
    assert_eq!(blocked, [(id, Some("elsewhere"), Some(1.0))]);
    assert_eq!(setup.logged("holds due jobs"), 1);

    let client = Client::connect(config).unwrap();
    let held = client.catalog().unwrap().held().unwrap();
    assert_eq!(held.len(), 1);
    assert_eq!((held[0].id().as_str(), held[0].backend().as_str(), held[0].time()), (id, "elsewhere", Some(1.0)));
    assert!(held[0].requeue().unwrap());
    assert_eq!((setup.redis.count("ZCARD", keyspace::RETRIES), client.stats(Some("moved")).unwrap().ready), (0, 1));

    call!(setup.redis, "ZADD", keyspace::RETRIES, 1, moved);
    let single = setup.config();
    assert!(Client::connect(single.clone()).unwrap().catalog().unwrap().held().unwrap().is_empty());
    let mut scheduler = Scheduler::new(shared(single, |_| {}));
    assert_eq!((tick(&mut scheduler), setup.redis.count("LLEN", &keyspace::channel("moved"))), (1, 1));
}

#[test]
fn more_held_jobs_than_one_tick_reads_do_not_stop_the_others() {
    let setup = Setup::new();
    let mut words = vec![b"ZADD".to_vec(), keyspace::PLANNED.into()];
    for index in 0..1_500 {
        words.push(b"1".to_vec());
        words.push(format!(r#"{{"id":"held-{index}","task":"Counted","arguments":[],"channel":"moved"}}"#).into());
    }
    setup.redis.call(&words);
    plan(&setup.redis, job("behind"), 2.0);
    let mut scheduler = scheduler(setup.config().backend("elsewhere", "memory://").channel_backend("moved", "elsewhere"));
    assert_eq!((tick(&mut scheduler), tick(&mut scheduler)), (0, 1));
    assert_eq!(setup.redis.count("ZCARD", keyspace::PLANNED), 1_500);
}

#[test]
fn a_redis_that_refuses_one_channel_does_not_stop_the_others_and_the_job_stays() {
    let setup = Setup::new();
    let broken = keyspace::channel("broken");
    call!(setup.redis, "SET", &broken, "not a list");
    plan(&setup.redis, r#"{"id":"blocked","task":"Counted","arguments":[],"channel":"broken"}"#, 1.0);
    plan(&setup.redis, job("good"), 2.0);
    let mut scheduler = scheduler(setup.config());
    assert_eq!((tick(&mut scheduler), setup.redis.count("ZCARD", keyspace::PLANNED)), (1, 1));
    call!(setup.redis, "DEL", &broken);
    assert_eq!((tick(&mut scheduler), setup.redis.count("LLEN", &broken)), (1, 1));
    assert_eq!(setup.events(Event::Enqueued).len(), 2);
}

#[test]
fn an_error_in_recovery_does_not_stop_the_promotion() {
    let setup = Setup::new();
    call!(setup.redis, "SET", keyspace::claimed("gone:1:x", "0"), "not a list");
    plan(&setup.redis, job("due"), 1.0);
    let shared = shared(setup.config(), |shared| shared.beat_interval = Duration::from_millis(10));
    write_lasting_beat(&setup.redis, &shared.identity);
    with_scheduler(&shared, || {
        wait_for("both", || setup.redis.count("LLEN", DEFAULT) == 1 && setup.logged("could not give back the jobs of") == 1);
        sleep(0.3);
    });
    assert_eq!(setup.logged("could not give back the jobs of"), 1, "one error per minute: {:?}", setup.lines());
}

#[test]
fn a_scheduler_that_is_asked_to_stop_does_not_wait_for_its_next_tick() {
    let setup = Setup::new();
    let shared = shared(setup.config().poll_interval(Duration::from_secs(3_600)), |_| {});
    let begun = Instant::now();
    with_scheduler(&shared, || sleep(0.3));
    assert!(begun.elapsed() < Duration::from_secs(2), "{:?}", begun.elapsed());
}
