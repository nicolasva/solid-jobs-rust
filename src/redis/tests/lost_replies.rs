//! What a broken connection to Redis, or an error that Redis answers, does to a job: it is neither lost nor run twice, and no
//! worker ends.

use super::support::*;
use crate::envelope::now_secs;
use crate::redis::{heartbeat, keyspace};
use crate::redis::scheduler::Scheduler;
use crate::redis::scripts::RESERVE;
use crate::{Client, Conductor, Config, Error, Event, RedisFailure, SubmitOptions, Task, TaskOptions};
use std::sync::Arc;

/// `redis` reaches Redis without the relay, and `config` through it.
struct Broken {
    setup: Arc<Setup>,
    relay: Arc<Relay>,
}

impl Broken {
    fn new() -> Self {
        let setup = Arc::new(Setup::new());
        let relay = Arc::new(Relay::new(&setup.redis));
        Self { setup, relay }
    }

    fn config(&self) -> Config {
        self.setup.config_at(&self.relay.url())
    }

    fn client(&self) -> Client {
        Client::connect(self.config()).unwrap()
    }

    fn is_claimed(&self) -> bool {
        self.setup.redis.exists(&keyspace::claimed(WORKER, "0"))
    }

    fn ready(&self) -> i64 {
        self.setup.redis.count("LLEN", DEFAULT)
    }

    fn count(&self, key: &str) -> i64 {
        self.setup.redis.count("ZCARD", key)
    }
}

/// Part of the text of the scripts that reserve a job.
const RESERVATION: &str = "claim_token = ARGV[1]";

#[test]
fn a_publication_whose_reply_is_lost_says_that_its_outcome_is_unknown_and_stores_the_job_once() {
    let broken = Broken::new();
    let client = broken.client();
    broken.relay.lose_reply("LPUSH", 1);
    let lost = Counted::new("a").enqueue(&client).unwrap_err();
    assert!(lost.outcome_unknown() && lost.is_connection(), "{lost}");
    assert_eq!(broken.ready(), 1);
    assert_eq!(broken.setup.all_events(), [], "nobody knows whether it is published");
}

#[test]
fn a_publication_that_never_arrives_is_reported_and_can_be_repeated() {
    let broken = Broken::new();
    let client = broken.client();
    broken.relay.lose_request("ZADD", 1);
    let job = Counted::new("a");
    assert!(job.with_options(later(60)).enqueue(&client).unwrap_err().is_connection());
    job.with_options(later(60)).enqueue(&client).unwrap();
    assert_eq!(broken.count(keyspace::PLANNED), 1);
}

#[test]
fn a_batch_that_redis_refuses_publishes_nothing_and_a_batch_of_any_size_is_published() {
    let setup = Setup::new();
    let url = setup.redis.url_for("reader", &["~*", "+@all", "-lpush"]);
    let client = Client::connect(setup.config_at(&url)).unwrap();
    let jobs: Vec<_> = (0..2_500).map(|index| Counted::new(&index.to_string())).collect();
    let refused = Counted::enqueue_many(&client, &jobs).unwrap_err();
    assert!(matches!(refused, Error::Redis { failure: RedisFailure::Command, outcome_unknown: false, .. }), "{refused:?}");
    assert_eq!((setup.redis.count("LLEN", DEFAULT), setup.all_events().len()), (0, 0));
    let results = client.backend().push_many(&new_jobs(2_500));
    let unsent = results.iter().filter(|result| matches!(result, Err(error) if error.to_string().contains("not published")));
    assert_eq!((results.len(), unsent.count()), (2_500, 1_500), "it stops after the first part");

    call!(setup.redis, "ACL", "SETUSER", "reader", "+lpush");
    assert_eq!(Counted::enqueue_many(&client, &jobs).unwrap().len(), 2_500);
    assert_eq!((setup.redis.count("LLEN", DEFAULT), setup.events(Event::Enqueued).len()), (2_500, 2_500));
    let first = String::from_utf8(setup.redis.list(DEFAULT).remove(0)).unwrap();
    assert!(first.contains(r#""arguments":[{"key":"0","#), "in their order: {first}");
}

fn new_jobs(count: usize) -> Vec<crate::backend::NewJob> {
    let envelope = |index: usize| crate::Envelope {
        id: uuid::Uuid::from_u128(index as u128).to_string(),
        task: "Counted".into(),
        arguments: Vec::new(),
        channel: "default".into(),
        max_failures: None,
        retry_within: None,
        created_ms: 1,
        queued_ms: 1,
    };
    let job = |index| crate::backend::NewJob { envelope: envelope(index), run_at: None, priority: 0, max_attempts: 0 };
    (0..count).map(job).collect()
}

#[test]
fn a_job_whose_reservation_got_no_reply_runs_once() {
    let (broken, key) = (Broken::new(), unique("a"));
    publish(&broken.setup.client(), &key, What::Nothing);
    let lost = broken.relay.lose_reply(RESERVATION, 1);
    run_engine(broken.config(), "the job", || broken.ready() == 0 && runs(&key) == 1);
    assert_eq!((lost.hits(), runs(&key), broken.is_claimed()), (1, 1, false));
}

#[test]
fn a_job_whose_reservation_got_no_reply_does_not_wait_for_its_channel_that_is_paused_meanwhile() {
    let broken = Broken::new();
    let id = publish(&broken.setup.client(), "a", What::Nothing);
    broken.relay.lose_reply(RESERVATION, 1);
    let mut taker = Taker::new(broken.config());
    assert!(taker.claims.next(&mut |_, _| {}).is_err());
    call!(broken.setup.redis, "SADD", keyspace::PAUSED_CHANNELS, "default");
    taker.claims.look_for_paused_channels_again();
    assert_eq!(taker.take(1), [id]);
}

/// The worker has asked again meanwhile.
#[test]
fn a_reservation_that_redis_runs_late_leaves_no_job_behind() {
    let (broken, client) = (Broken::new(), Setup::client);
    let client = client(&broken.setup);
    let keys: Vec<String> = (0..10).map(|index| unique(&format!("late-{index}"))).collect();
    for key in &keys {
        publish(&client, key, What::Wait(150));
    }
    let late = broken.relay.delay(RESERVATION, 0.6);
    let total = || keys.iter().map(|key| runs(key)).sum::<u32>();
    run_engine(broken.config(), "all of them", || late.has_arrived() && total() >= 10 && !broken.is_claimed());
    assert_eq!((total(), broken.ready()), (10, 0));
    assert_eq!(broken.setup.logged("had already ended"), 0, "{:?}", broken.setup.lines());
}

/// The acknowledgement of a job goes out with the next reservation, then alone, twice.
fn cut_acknowledgement(lose: fn(&Relay, &str, usize) -> Arc<Rule>) {
    let (broken, a, b) = (Broken::new(), unique("a"), unique("b"));
    let client = broken.setup.client();
    publish(&client, &a, What::Nothing);
    publish(&client, &b, What::Nothing);
    let relay = broken.relay.clone();
    let cut = rule_during(&a, move || lose(&relay, "EVALSHA", 3));
    run_engine(broken.config(), "the second job", || runs(&b) == 1);
    let hits = lock(&cut).as_ref().unwrap().hits();
    assert_eq!((runs(&a), runs(&b), hits, broken.is_claimed()), (1, 1, 3, false));
}

#[test]
fn a_finished_job_does_not_run_again_after_an_acknowledgement_that_never_arrives() {
    cut_acknowledgement(Relay::lose_request);
}

#[test]
fn a_finished_job_does_not_run_again_after_an_acknowledgement_whose_reply_is_lost() {
    cut_acknowledgement(Relay::lose_reply);
}

#[test]
fn a_finished_job_does_not_run_again_when_redis_has_forgotten_a_part_of_the_scripts() {
    let broken = Broken::new();
    let keys = ["before", "a", "b"].map(unique);
    let client = broken.setup.client();
    for key in &keys {
        publish(&client, key, What::Nothing);
    }
    let setup = broken.setup.clone();
    during(&keys[1], move || {
        call!(setup.redis, "SCRIPT", "FLUSH");
        call!(setup.redis, "SCRIPT", "LOAD", RESERVE.text); // by another worker, which had no job
    });
    run_engine(broken.config(), "the last job", || runs(&keys[2]) == 1);
    assert_eq!((runs(&keys[1]), runs(&keys[2]), broken.is_claimed()), (1, 1, false));
}

#[test]
fn an_acknowledgement_that_redis_refuses_for_a_while_is_repeated_and_its_job_does_not_run_again() {
    let (broken, key) = (Broken::new(), unique("a"));
    publish(&broken.setup.client(), &key, What::Nothing);
    let relay = broken.relay.clone();
    let refused = rule_during(&key, move || relay.refuse("EVAL", "LOADING Redis is loading", 6));
    run_engine(broken.config(), "the acknowledgement", || {
        lock(&refused).as_ref().is_some_and(|rule| rule.hits() == 6) && !broken.is_claimed()
    });
    assert_eq!(runs(&key), 1);
}

#[test]
fn a_retry_whose_reply_is_lost_is_stored_once_and_the_job_does_not_run_again_meanwhile() {
    let (broken, key) = (Broken::new(), unique("x"));
    publish(&broken.setup.client(), &key, What::Fail);
    let lost = broken.relay.lose_reply("ZADD", 2);
    run_engine(broken.config(), "the retry", || broken.count(keyspace::RETRIES) == 1 && !broken.is_claimed());
    assert_eq!((lost.hits(), runs(&key), broken.count(keyspace::RETRIES)), (2, 1, 1));
    let events = broken.setup.all_events().into_iter().map(|(name, _)| name).collect::<Vec<_>>();
    let expected = ["enqueued", "journaled", "reserved", "started", "failed", "retry_scheduled", "acknowledged"];
    assert_eq!(events, expected.map(|name| format!("job.{name}")));
}

#[test]
fn a_discarded_job_whose_reply_is_lost_is_stored_once() {
    let (broken, key) = (Broken::new(), unique("x"));
    let last = SubmitOptions { task: TaskOptions::default().max_failures(0), ..SubmitOptions::default() };
    Counted::that(&key, What::Fail).with_options(last).enqueue(&broken.setup.client()).unwrap();
    broken.relay.lose_reply("ZREMRANGEBYRANK", 2);
    run_engine(broken.config(), "the end", || broken.count(keyspace::DISCARDED) == 1 && !broken.is_claimed());
    assert_eq!((runs(&key), broken.count(keyspace::DISCARDED)), (1, 1));
}

#[test]
fn an_error_of_redis_ends_no_worker_and_each_job_runs_once() {
    for answer in [
        "LOADING Redis is loading the dataset in memory",
        "READONLY You can't write against a read only replica.",
        "NOPERM this user has no permissions",
        "OOM command not allowed",
    ] {
        let (broken, a, x) = (Broken::new(), unique("a"), unique("x"));
        let client = broken.setup.client();
        publish(&client, &a, What::Nothing);
        publish(&client, &x, What::Fail);
        broken.relay.refuse("EVALSHA", answer, 3);
        broken.relay.refuse("ZADD", answer, 2);
        run_engine(broken.config(), answer, || runs(&a) == 1 && broken.count(keyspace::RETRIES) == 1);
        assert_eq!((runs(&a), runs(&x), broken.is_claimed()), (1, 1, false), "{answer}");
    }
}

#[test]
fn a_planned_job_survives_a_promotion_whose_request_or_reply_is_lost() {
    for lose in [Relay::lose_request, Relay::lose_reply] {
        let broken = Broken::new();
        plan(&broken.setup.redis, job("due-job"), 1.0);
        let lost = lose(&broken.relay, "due-job", 2);
        let mut scheduler = Scheduler::new(shared(broken.config(), |_| {}));
        assert!(scheduler.enqueue_due(now_secs()).unwrap_err().is_connection());
        assert_eq!((scheduler.unconfirmed(), scheduler.enqueue_due(now_secs()).unwrap()), (1, 1));
        assert_eq!((broken.setup.redis.ids(DEFAULT), broken.count(keyspace::PLANNED)), (vec!["due-job".to_string()], 0));
        let events = [("job.enqueued", "due-job".to_string()), ("job.journaled", "due-job".to_string())];
        assert_eq!((broken.setup.all_events(), lost.hits()), (events.to_vec(), 2));
        assert_eq!(broken.setup.redis.keys("solid_jobs:publication:*"), [""; 0]);
    }
}

#[test]
fn the_calls_that_are_not_settled_yet_are_kept_during_an_outage() {
    let broken = Broken::new();
    plan(&broken.setup.redis, job("due-job"), 1.0);
    broken.relay.lose_reply("due-job", 2);
    let mut scheduler = Scheduler::new(shared(broken.config(), |_| {}));
    assert!(scheduler.enqueue_due(now_secs()).unwrap_err().is_connection());
    broken.relay.break_down();
    for _ in 0..3 {
        assert!(scheduler.enqueue_due(now_secs()).unwrap_err().is_connection());
        assert_eq!(scheduler.unconfirmed(), 1);
    }
    broken.relay.restore();
    assert_eq!((scheduler.enqueue_due(now_secs()).unwrap(), scheduler.unconfirmed()), (1, 0));
    assert_eq!(broken.setup.all_events().len(), 2, "enqueued and journaled, once");
}

#[test]
fn a_server_lives_through_an_outage_of_redis() {
    let (broken, key) = (Broken::new(), unique("after"));
    let conductor = Conductor::start(broken.client(), registry()).unwrap();
    broken.relay.break_down();
    sleep(1.5);
    assert_eq!((conductor.remote_signal(), conductor.remote_signal()), (None, None));
    assert_eq!(broken.setup.logged("cannot read the remote signals"), 1);
    broken.relay.restore();
    let planned = format!(r#"{{"id":"after","task":"Counted","arguments":[{{"key":"{key}"}}],"channel":"default"}}"#);
    plan(&broken.setup.redis, planned, 1.0);
    wait_for("the job", || runs(&key) == 1);
    assert!(conductor.stop(), "{:?}", broken.setup.lines());
}

#[test]
fn a_server_that_stops_during_an_outage_leaves_its_job_to_recovery() {
    let (broken, key) = (Broken::new(), unique("last"));
    publish(&broken.setup.client(), &key, What::Wait(300));
    let conductor = Conductor::start(broken.client(), registry()).unwrap();
    let identity = conductor.identity().unwrap().to_string();
    wait_for("the job", || runs(&key) == 1);
    broken.relay.break_down();
    conductor.stop();
    let claimed = keyspace::claimed(&identity, "0");
    assert_eq!((runs(&key), broken.setup.redis.list(&claimed).len()), (1, 1));
    let shared = shared(broken.setup.config(), |_| {});
    let mut recovery = crate::redis::recovery::Recovery { shared: &shared, host_only: false, memory: None };
    assert_eq!(recovery.run(Some(&identity), None).unwrap(), 1);
}

#[test]
fn a_job_that_panics_is_a_failed_job_and_does_not_end_its_worker() {
    let (setup, a, b) = (Setup::new(), unique("a"), unique("b"));
    publish(&setup.client(), &a, What::Panic);
    publish(&setup.client(), &b, What::Nothing);
    run_engine(setup.config(), "the second job", || runs(&b) == 1);
    let [failed] = &setup.redis.members(keyspace::RETRIES)[..] else { panic!() };
    assert_eq!((failed["failure_count"].as_i64(), failed["exception_type"].as_str()), (Some(1), Some("TaskError")));
    assert!(failed["exception_message"].as_str().unwrap().contains("has panicked"), "{failed}");
}

#[test]
fn a_beat_that_fails_neither_forgets_a_job_nor_counts_it_twice() {
    let broken = Broken::new();
    let processed = || call!(broken.setup.redis, "GET", keyspace::PROCESSED).number();
    let server = shared(broken.config(), |_| {});
    broken.relay.lose_reply("INCRBY", 1);
    server.count(3, 0);
    assert!(heartbeat::beat(&server).unwrap_err().outcome_unknown());
    heartbeat::beat(&server).unwrap();
    assert_eq!(processed(), Some(3.0), "Redis had counted them");

    let url = broken.setup.redis.url_for("server", &["~*", "+@all", "-incrby"]);
    let server = shared(broken.setup.config_at(&url), |_| {});
    server.count(4, 0);
    assert!(!heartbeat::beat(&server).unwrap_err().outcome_unknown());
    call!(broken.setup.redis, "ACL", "SETUSER", "server", "+incrby");
    heartbeat::beat(&server).unwrap();
    assert_eq!(processed(), Some(7.0), "Redis had refused them");
}
