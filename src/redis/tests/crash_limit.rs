//! A job that ends its server each time comes back `max_crashes` times, and the jobs that ran next to it never pay for it. The
//! rules are in the scripts, which are those of the Ruby version, and its `crash_limit_test.rb` checks them there. Here is what
//! Rust does with them. The test with real servers is in `command_line.rs`.

use super::routes::engine;
use super::support::*;
use crate::envelope::now_ms;
use crate::redis::recovery::Recovery;
use crate::redis::server::Shared;
use crate::redis::{keyspace, Server};
use crate::{Client, Conductor, Config, Event, Notification};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const LAST: &str = "elsewhere:1:next";

/// Servers without a beat, on another host: Recovery takes them for dead.
struct Crashes {
    setup: Setup,
    servers: usize,
}

impl Crashes {
    fn new() -> Self {
        Self { setup: Setup::new(), servers: 0 }
    }

    /// Another server, whose workers have taken the first jobs.
    fn server_with(&mut self, jobs: usize, config: Config) -> Vec<String> {
        self.server_that(jobs, config, |_| {})
    }

    fn server_that(&mut self, jobs: usize, config: Config, change: impl FnOnce(&mut Shared)) -> Vec<String> {
        self.servers += 1;
        let identity = format!("elsewhere:1:server{}", self.servers);
        let shared = shared(config, |shared| {
            shared.identity = identity;
            change(shared);
        });
        (0..jobs).filter_map(|worker| Taker::on(&shared, worker).next()).map(|record| record.job.id()).collect()
    }

    fn crash(&mut self, jobs: usize) -> Vec<String> {
        let ids = self.server_with(jobs, self.setup.config());
        self.recover();
        ids
    }

    fn recover(&self) -> usize {
        recover(self.setup.config())
    }

    fn push(&self, ids: &[&str]) {
        self.setup.push(ids.iter().map(|id| job(id)));
    }

    fn ready(&self) -> Vec<String> {
        self.setup.redis.ids(DEFAULT)
    }

    fn abandoned(&self) -> Vec<(Value, Value)> {
        abandoned(&self.setup)
    }

    fn crashes(&self, id: &str) -> Vec<String> {
        call!(self.setup.redis, "HVALS", keyspace::crashes(id)).texts().unwrap()
    }
}

fn recover(config: Config) -> usize {
    Recovery { shared: &shared(config, |_| {}), host_only: false, memory: None }.run(None, None).unwrap()
}

fn abandoned(setup: &Setup) -> Vec<(Value, Value)> {
    setup.redis.members(keyspace::DISCARDED).iter().map(|job| (job["id"].clone(), job["crash_count"].clone())).collect()
}

fn counted(setup: &Setup) -> Vec<String> {
    setup.redis.keys("solid_jobs:crashes:*")
}

fn held(setup: &Setup, identity: &str) -> Vec<Value> {
    let claims = call!(setup.redis, "HVALS", keyspace::claims(identity)).texts().unwrap();
    claims.iter().map(|claim| serde_json::from_str(claim).unwrap()).collect()
}

/// The numbers of the events of the crashes.
fn told(setup: &Setup) -> Vec<(String, u32, u32)> {
    let told = |event: Notification| (event.job_id, event.crashes.unwrap(), event.jobs_in_progress.unwrap());
    setup.events(Event::Crashed).into_iter().map(told).collect()
}

fn start(shared: Arc<Shared>) -> Server {
    let server = Server::start(Arc::into_inner(shared).unwrap()).unwrap();
    server.begin();
    server
}

fn stop(server: Server) {
    server.ask_to_stop();
    wait_for("the workers", || server.are_workers_done());
    assert!(server.finish());
}

#[test]
fn a_job_that_ends_its_server_each_time_is_abandoned_after_three_returns_with_its_data() {
    let mut crashes = Crashes::new();
    let fields = r#""id":"poison","task":"Counted","channel":"default","arguments":[1.0,12345678901234567890,[],{}]"#;
    crashes.setup.push([format!("{{{fields}}}")]);
    for _ in 0..3 {
        assert_eq!(crashes.crash(1), ["poison"]);
        assert_eq!(crashes.setup.redis.list(DEFAULT), [format!("{{{fields}}}").into_bytes()]);
    }
    crashes.server_with(1, crashes.setup.config());
    let token = held(&crashes.setup, "elsewhere:1:server4").remove(0)["claim_token"].as_str().unwrap().to_string();
    let before = now_ms();
    assert_eq!((crashes.recover(), crashes.ready()), (0, vec![]));

    let redis = &crashes.setup.redis;
    let raw = call!(redis, "ZRANGE", keyspace::DISCARDED, 0, -1).texts().unwrap().remove(0);
    let now = serde_json::from_str::<Value>(&raw).unwrap()["last_failed_ms"].as_u64().unwrap();
    assert!(now >= before);
    let reason = "its server has ended 4 times while it was running";
    let error = format!(r#""exception_type":"SolidJobs::TooManyCrashes","exception_message":"{reason}""#);
    let added = format!(r#""first_failed_ms":{now},"failure_count":0,{error},"last_failed_ms":{now},"crash_count":4"#);
    assert_eq!(raw, format!("{{{fields},{added}}}"));
    let mut left = redis.keys("solid_jobs:*");
    left.retain(|key| !key.starts_with(keyspace::PUBLICATION_PREFIX));
    assert_eq!(left, [keyspace::DISCARDED]);

    let about = |event: &Notification| {
        assert_eq!((&event.queue[..], &event.job_class[..]), ("default", "Counted"));
        assert_eq!((event.attempt, event.worker_id), (Some(4), Some(0)));
        assert_eq!((event.node_id.as_deref(), event.reservation_id.as_ref()), (Some("elsewhere:1:server4"), Some(&token)));
    };
    let events = crashes.setup.events(Event::Crashed);
    let numbers: Vec<_> = events.iter().map(|event| (event.crashes.unwrap(), event.abandoned.unwrap())).collect();
    assert_eq!(numbers, [(1, false), (2, false), (3, false), (4, true)]);
    assert_eq!((events[3].event.name(), events[3].max_crashes, events[3].jobs_in_progress), ("job.crashed", Some(3), Some(1)));
    about(&events[3]);
    let [dead] = &crashes.setup.events(Event::Dead)[..] else { panic!("{:?}", crashes.setup.all_events()) };
    assert_eq!((dead.error_class.as_deref(), dead.error_message.as_deref()), (Some("SolidJobs::TooManyCrashes"), Some(reason)));
    about(dead);
    assert_eq!(crashes.setup.events(Event::Recovered).len(), 3);
    let line = "Error has abandoned job poison (Counted): its server has ended 4 times while it was running; inspect it with ";
    assert_eq!(crashes.setup.logged(line), 1, "{:?}", crashes.setup.lines());

    // Published again, it has all its attempts again.
    let discarded = crashes.setup.client().catalog().unwrap().discarded();
    assert!(discarded.find("poison").unwrap().unwrap().requeue().unwrap());
    for _ in 0..3 {
        assert_eq!(crashes.crash(1), ["poison"]);
    }
    assert_eq!(crashes.ready(), ["poison"]);
}

#[test]
fn the_discarded_jobs_keep_their_limits_and_a_crash_counts_for_three_days() {
    let mut crashes = Crashes::new();
    crashes.push(&["job", "first", "second"]);
    crashes.crash(1);
    let left = call!(crashes.setup.redis, "PTTL", keyspace::crashes("job")).int().unwrap() / 60_000;
    assert!((71 * 60..=72 * 60).contains(&left), "{left}");
    call!(crashes.setup.redis, "RPOP", DEFAULT);

    for (id, age) in [("old", 61.0), ("recent", 30.0)] {
        call!(crashes.setup.redis, "ZADD", keyspace::DISCARDED, crate::redis::now() - age, json!({"id": id}).to_string());
    }
    let ids = |crashes: &Crashes| crashes.abandoned().into_iter().map(|(id, _)| id).collect::<Vec<_>>();
    for (limit, left) in [(10, &["recent", "first"][..]), (1, &["second"])] {
        crashes.server_with(1, crashes.setup.config().max_crashes(0));
        assert_eq!(recover(crashes.setup.config().discarded(limit, Duration::from_secs(60))), 0);
        assert_eq!(ids(&crashes), left);
    }
}

#[test]
fn the_number_of_returns_is_a_setting() {
    assert_eq!(Config::default().max_crashes, Some(3));
    for (limit, returns) in [(Some(0), 0), (Some(1), 1), (None, 6)] {
        let mut crashes = Crashes::new();
        crashes.push(&["poison"]);
        for count in 0..=returns {
            assert_eq!(crashes.ready(), ["poison"], "{limit:?} after {count}");
            crashes.server_with(1, crashes.setup.config().max_crashes(limit));
            crashes.recover();
        }
        let expected = limit.map(|limit| (json!("poison"), json!(limit + 1)));
        assert_eq!(crashes.abandoned(), Vec::from_iter(expected), "{limit:?}");
    }
}

#[test]
fn a_recovery_whose_reply_is_lost_counts_the_crash_once() {
    let mut crashes = Crashes::new();
    let relay = Relay::new(&crashes.setup.redis);
    crashes.push(&["poison"]);
    for count in 1..=4 {
        crashes.server_with(1, crashes.setup.config());
        let lost = relay.lose_reply("ended_with", 1);
        call!(crashes.setup.redis, "SCRIPT", "FLUSH"); // the call has its text then
        recover(crashes.setup.config_at(&relay.url()));
        assert_eq!(lost.hits(), 1);
        if count < 4 {
            assert_eq!((crashes.crashes("poison").len(), crashes.ready()), (count, vec!["poison".to_string()]));
        }
    }
    assert_eq!((crashes.abandoned(), crashes.ready()), (vec![(json!("poison"), json!(4))], vec![]));
    assert_eq!(told(&crashes.setup), [1, 2, 3, 4].map(|count| ("poison".to_string(), count, 1)));
}

#[test]
fn recoveries_at_the_same_time_count_each_crash_once() {
    let mut crashes = Crashes::new();
    let ids: Vec<String> = (0..12).map(|index| format!("job{index}")).collect();
    crashes.setup.push(ids.iter().map(|id| job(id)));
    for _ in &ids {
        crashes.server_with(1, crashes.setup.config());
    }
    let recovered: usize = std::thread::scope(|scope| {
        let recoveries: Vec<_> = (0..4).map(|_| scope.spawn(|| crashes.recover())).collect();
        recoveries.into_iter().map(|recovery| recovery.join().unwrap()).sum()
    });
    assert_eq!((recovered, crashes.ready()), (12, sorted(ids.clone())));
    assert!(ids.iter().all(|id| crashes.crashes(id) == ["1"]));
    assert_eq!(sorted(told(&crashes.setup)), sorted(ids.into_iter().map(|id| (id, 1, 1))));
}

#[test]
fn jobs_that_were_running_together_are_not_abandoned_they_run_alone() {
    let mut crashes = Crashes::new();
    crashes.push(&["a", "b", "c"]);
    for _ in 0..3 {
        assert_eq!(crashes.crash(3).len(), 3);
    }
    assert_eq!((crashes.ready(), crashes.abandoned()), (["a", "b", "c"].map(String::from).to_vec(), vec![]));

    let shared = shared(crashes.setup.config(), |shared| shared.identity = LAST.into());
    let mut workers = [Taker::on(&shared, 0), Taker::on(&shared, 1)];
    let first = workers[0].next().unwrap();
    let line = format!("Warning lets job {} (Counted) run alone, this server takes no other one for a while: ", first.job.id());
    assert_eq!(crashes.setup.logged(&line), 1, "{:?}", crashes.setup.lines());
    assert!(workers[1].next().is_none());
    // The acknowledgement leaves with the next reservation.
    workers[0].claims.defer_ack(first, &mut |_, _| panic!("it leaves with the next one"));
    let mut acknowledged = Vec::new();
    let second = workers[0].claims.next(&mut |_, done| acknowledged.push(done)).unwrap().unwrap();
    assert_eq!(acknowledged, [true]);
    assert!(workers[1].next().is_none());
    assert!(workers[0].claims.requeue(&second).unwrap());
    assert_eq!(workers[1].next().unwrap().job.id(), second.job.id());
}

#[test]
fn a_job_that_waits_to_run_alone_lets_the_others_end() {
    let mut crashes = Crashes::new();
    crashes.push(&["a", "b"]);
    for _ in 0..3 {
        crashes.crash(2);
    }
    call!(crashes.setup.redis, "RPUSH", DEFAULT, job("fresh")); // it is the next one
    let shared = shared(crashes.setup.config(), |shared| shared.identity = LAST.into());
    let mut workers = [Taker::on(&shared, 0), Taker::on(&shared, 1)];
    let fresh = workers[0].next().unwrap();
    assert_eq!(fresh.job.id(), "fresh");
    assert!(workers[1].next().is_none() && workers[1].next().is_none());
    assert_eq!(crashes.setup.logged("run alone"), 1);
    assert!(workers[0].complete(fresh));
    assert!(["a", "b"].contains(&workers[1].next().unwrap().job.id().as_str()));
    assert!(workers[0].next().is_none());
}

#[test]
fn a_server_that_also_works_for_solid_engine_needs_seven_crashes_more() {
    let (mut crashes, (_engine, url), key) = (Crashes::new(), engine(), unique("mixed"));
    let config = crashes.setup.config().channels([("default", 1), ("bulk", 1)]).idle_sleep(Duration::from_millis(5));
    let config = config.backend("engine", url.as_str()).channel_backend("bulk", "engine");
    let conductor = Conductor::start(Client::connect(config).unwrap(), registry()).unwrap();
    publish(&crashes.setup.client(), &key, What::Wait(500));
    wait_for("the job", || runs(&key) == 1);
    let doubts: Vec<_> = held(&crashes.setup, conductor.identity().unwrap()).iter().map(|claim| claim["doubt"].clone()).collect();
    assert_eq!(doubts, [json!(7)]);
    assert!(conductor.stop());

    crashes.push(&["poison"]);
    for _ in 0..11 {
        assert_eq!(crashes.abandoned(), []);
        crashes.server_that(1, crashes.setup.config(), |shared| shared.mixed = true);
        crashes.recover();
    }
    assert_eq!(crashes.abandoned(), [(json!("poison"), json!(11))]);
}

#[test]
fn a_server_that_was_cut_off_from_redis_withdraws_the_crash_that_has_not_happened() {
    let (setup, key) = (Setup::new(), unique("slow"));
    let id = publish(&setup.client(), &key, What::Wait(400));
    run_engine(setup.config(), "the withdrawal", || {
        if runs(&key) == 0 {
            return false;
        }
        if setup.events(Event::Crashed).is_empty() {
            recover(setup.config());
            assert_eq!(counted(&setup), [keyspace::crashes(&id)]);
        }
        setup.logged("had already ended: it may run twice") == 1 && counted(&setup).is_empty()
    });
}

#[test]
fn a_server_that_stops_after_it_was_cut_off_withdraws_the_crash_too() {
    let (setup, key) = (Setup::new(), unique("slow"));
    let server = start(shared(setup.config(), |_| {}));
    let id = publish(&setup.client(), &key, What::WaitOrFail(60_000));
    wait_for("the job", || runs(&key) == 1);
    call!(setup.redis, "DEL", keyspace::node(&server.shared().identity));
    assert_eq!((recover(setup.config()), counted(&setup)), (1, vec![keyspace::crashes(&id)]));
    server.ask_to_stop();
    server.shared().interrupted.store(true, Ordering::Release);
    wait_for("the workers", || server.are_workers_done());
    assert!(server.finish());
    assert_eq!((setup.redis.ids(DEFAULT), counted(&setup)), (vec![id], vec![]));
    assert_eq!(setup.logged("had already ended, it is not given back"), 1, "{:?}", setup.lines());
}

#[test]
fn redis_may_refuse_to_count_the_crashes() {
    let mut crashes = Crashes::new();
    let url = crashes.setup.redis.url_for("server", &["+@all", "~solid_jobs:[^c]*", "~solid_jobs:ch*"]);
    crashes.push(&["poison"]);
    for _ in 0..6 {
        crashes.server_with(1, crashes.setup.config_at(&url));
        assert_eq!(recover(crashes.setup.config_at(&url)), 1);
    }
    assert_eq!((crashes.ready(), told(&crashes.setup)), (vec!["poison".to_string()], vec![]));
    let line = "Warning cannot count the crashes of its jobs, because Redis refuses the keys solid_jobs:crashes:*";
    assert_eq!(crashes.setup.logged(line), 6, "{:?}", crashes.setup.lines());
}

#[test]
fn the_scheduler_abandons_the_jobs_of_the_other_servers() {
    let mut crashes = Crashes::new();
    crashes.push(&["poison"]);
    for _ in 0..3 {
        crashes.crash(1);
    }
    crashes.server_with(1, crashes.setup.config());
    let shared = shared(crashes.setup.config(), |shared| shared.beat_interval = Duration::from_millis(50));
    write_lasting_beat(&crashes.setup.redis, &shared.identity);
    with_scheduler(&shared, || wait_for("its judgement", || !crashes.setup.events(Event::Dead).is_empty()));
    assert_eq!(crashes.abandoned(), [(json!("poison"), json!(4))]);
    let node = crashes.setup.events(Event::Dead)[0].node_id.clone();
    assert_eq!((node.as_deref(), crashes.setup.logged("has abandoned job poison")), (Some("elsewhere:1:server4"), 1));
}

// A worker that ends by itself. A job cannot do that in Rust, but a defect of this library can, each time that it handles the job.

#[test]
fn a_job_with_which_its_worker_fails_each_time_is_abandoned_and_the_server_goes_on() {
    let (setup, long, poison, after) = (Setup::new(), unique("long"), unique("poison"), unique("after"));
    let client = setup.client();
    let server = start(shared(setup.config().concurrency(2), |_| {}));
    publish(&client, &long, What::Wait(3_000));
    wait_for("the long job", || runs(&long) == 1);
    for _ in 0..4 {
        server.shared().pool.fail_at("failure of poison"); // while it stores the retry
    }
    let id = publish(&client, &poison, What::Fail);
    wait_for("the end of its attempts", || !abandoned(&setup).is_empty());
    assert_eq!((abandoned(&setup), runs(&poison)), (vec![(json!(id), json!(4))], 4));
    assert_eq!(told(&setup), [1, 2, 3, 4].map(|count| (id.clone(), count, 1)));
    let [dead] = &setup.events(Event::Dead)[..] else { panic!("{:?}", setup.all_events()) };
    assert_eq!((&dead.job_id, dead.node_id.as_ref()), (&id, Some(&server.shared().identity)));

    publish(&client, &after, What::Nothing);
    wait_for("the next job", || runs(&after) == 1);
    wait_for("the end of all", || setup.claims().is_empty());
    assert_eq!((runs(&long), counted(&setup)), (1, vec![]));
    stop(server);
}

#[test]
fn a_worker_that_fails_again_before_redis_knows_it_still_names_its_job() {
    let (setup, key) = (Setup::new(), unique("poison"));
    let server = start(shared(setup.config(), |_| {}));
    let pool = server.shared().pool.clone();
    during(&key, move || {
        pool.fail_at("failure of poison");
        pool.fail_at("solid_jobs:crashes:"); // while it gives the job back
    });
    let id = publish(&setup.client(), &key, What::Fail);
    wait_for("its second run", || runs(&key) >= 2);
    assert_eq!((setup.events(Event::Degraded).len(), told(&setup)), (2, vec![(id, 1, 1)]));
    stop(server);
}

#[test]
fn a_job_that_had_ended_when_its_worker_failed_is_not_counted() {
    let (setup, key) = (Setup::new(), unique("ended"));
    let server = start(shared(setup.config(), |_| {}));
    let pool = server.shared().pool.clone();
    let text: &'static str = Box::leak(key.clone().into_boxed_str());
    during(&key, move || pool.fail_at(text)); // while it acknowledges the job
    publish(&setup.client(), &key, What::Nothing);
    wait_for("its second run", || runs(&key) == 2);
    assert_eq!((setup.events(Event::Degraded).len(), told(&setup), counted(&setup)), (1, vec![], vec![]));
    stop(server);
}

#[test]
fn a_worker_works_again_once_redis_answers_again() {
    let (setup, key) = (Setup::new(), unique("poison"));
    let relay = Arc::new(Relay::new(&setup.redis));
    let broken = relay.clone();
    let config = setup.config_at(&relay.url()).subscribe(move |event| {
        if event.event == Event::Degraded {
            broken.break_down();
        }
    });
    let server = start(shared(config, |_| {}));
    server.shared().pool.fail_at("failure of poison");
    let id = publish(&setup.client(), &key, What::Fail);
    wait_for("the outage", || setup.logged("worker 0: could not give back the job that it had, trying again") == 1);
    std::thread::sleep(Duration::from_millis(1_200)); // it tries again each second
    assert_eq!((runs(&key), setup.logged("could not give back the job")), (1, 1));
    relay.restore();
    wait_for("its second run", || runs(&key) == 2);
    assert_eq!(told(&setup), [(id, 1, 1)]);
    stop(server);
}

// What a stop does

#[test]
fn a_stop_goes_on_when_redis_refuses_its_marks() {
    let setup = Setup::new();
    let url = setup.redis.url_for("server", &["+@all", "~*", "-hgetall"]);
    stop(start(shared(setup.config_at(&url), |_| {})));
    assert_eq!(setup.logged("Warning could not tell Redis that this server stops"), 1, "{:?}", setup.lines());
}

#[test]
fn the_jobs_that_a_stop_has_to_interrupt_are_not_counted_the_one_of_a_failed_worker_is() {
    let (setup, long, poison) = (Setup::new(), unique("long"), unique("poison"));
    let client = setup.client();
    let server = Arc::new(Mutex::new(None::<Arc<Shared>>));
    let degraded = server.clone();
    let config = setup.config().concurrency(2).subscribe(move |event| {
        if event.event == Event::Degraded {
            lock(&degraded).as_ref().unwrap().stop.set(); // before this worker starts again
        }
    });
    let running = start(shared(config, |_| {}));
    *lock(&server) = Some(running.shared().clone());
    let of_long = publish(&client, &long, What::Wait(2_500));
    wait_for("the long job", || runs(&long) == 1);
    running.shared().pool.fail_at("failure of poison");
    let of_poison = publish(&client, &poison, What::Fail);
    let identity = running.shared().identity.clone();
    let stopping = || held(&setup, &identity).into_iter().filter(|claim| claim["stopping"] == true).collect::<Vec<_>>();
    wait_for("the marks", || !stopping().is_empty());
    assert_eq!(stopping().iter().map(|claim| &claim["task_id"]).collect::<Vec<_>>(), [&json!(of_long)]);
    // Its process could end now.
    call!(setup.redis, "DEL", keyspace::node(&identity));
    assert_eq!(recover(setup.config()), 2);
    assert_eq!((told(&setup), counted(&setup)), (vec![(of_poison.clone(), 1, 1)], vec![keyspace::crashes(&of_poison)]));
    assert_eq!(setup.redis.ids(DEFAULT), sorted([of_long, of_poison]));
    lock(&server).take();
    wait_for("the workers", || running.are_workers_done());
    running.finish();
}
