//! A whole server: its jobs, its failures and its end.

use super::support::*;
use crate::envelope::now_secs;
use crate::redis::{keyspace, Server};
use crate::{Client, Conductor, Config, Event, SubmitOptions, Task, TaskOptions};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn start(config: Config) -> Conductor {
    Conductor::start(Client::connect(config).unwrap(), registry()).unwrap()
}

fn node_keys(setup: &Setup) -> Vec<String> {
    setup.redis.keys("solid_jobs:node:*")
}

fn with_task(options: TaskOptions) -> SubmitOptions {
    SubmitOptions { task: options, ..SubmitOptions::default() }
}

#[test]
fn each_job_runs_once_and_is_counted() {
    let (setup, key) = (Setup::new(), unique("many"));
    let jobs = vec![Counted::new(&key); 300];
    Counted::enqueue_many(&setup.client(), &jobs).unwrap();
    let conductor = start(setup.config().concurrency(4));
    wait_for("the jobs", || conductor.processed() == 300);
    sleep(0.3);
    assert_eq!((runs(&key), conductor.failed()), (300, 0));
    assert!(conductor.stop());
    let counters = setup.client().catalog().unwrap().counters().unwrap();
    let expected = crate::redis::catalog::Counters { processed: 300, ..Default::default() };
    assert_eq!((counters, node_keys(&setup)), (expected, vec![]));
    assert_eq!(setup.lines(), [""; 0]);
}

/// If another part cannot start, the server ends, and it has cut no job.
#[test]
fn no_job_runs_before_all_parts_of_the_server_have_started() {
    let (setup, key) = (Setup::new(), unique("early"));
    publish(&setup.client(), &key, What::Nothing);
    let shared = Arc::into_inner(shared(setup.config(), |_| {})).unwrap();
    let server = Server::start(shared).unwrap();
    wait_for("its first beat", || !node_keys(&setup).is_empty());
    sleep(0.6); // a worker without a job asks again after 0.25 s
    assert_eq!(runs(&key), 0);
    server.begin();
    wait_for("the job", || runs(&key) == 1);
    server.ask_to_stop();
    wait_for("its workers", || server.are_workers_done());
    assert!(server.finish());
}

#[test]
fn a_failed_job_is_tried_again() {
    let (setup, key) = (Setup::new(), unique("flaky"));
    let id = publish(&setup.client(), &key, What::FailOnce);
    let conductor = start(setup.config());
    wait_for("its second run", || conductor.processed() == 2);
    assert_eq!((runs(&key), conductor.failed()), (2, 1));
    assert!(conductor.stop());
    let names = setup.all_events().into_iter().map(|(name, job)| {
        assert_eq!(job, id);
        name.strip_prefix("job.").unwrap()
    });
    let first = ["enqueued", "journaled", "reserved", "started", "failed", "retry_scheduled", "acknowledged"];
    let second = ["enqueued", "journaled", "reserved", "started", "completed", "acknowledged"];
    // The second run can only begin after the acknowledgement of the first one, but the scheduler is another thread.
    assert_eq!(sorted(names), sorted(first.into_iter().chain(second)));
    let counters = setup.client().catalog().unwrap().counters().unwrap();
    assert_eq!((counters.processed, counters.failed, counters.retrying), (1, 1, 0));
}

#[test]
fn a_failed_job_carries_the_fields_of_the_other_languages() {
    let (setup, key) = (Setup::new(), unique("x"));
    let options = TaskOptions::default().max_failures(2).channel("default");
    let id = Counted::that(&key, What::Fail).with_options(with_task(options)).enqueue(&setup.client()).unwrap().id;
    let before = now_secs();
    run_engine(setup.config(), "the retry", || setup.redis.count("ZCARD", keyspace::RETRIES) == 1);
    let failed = setup.redis.members(keyspace::RETRIES).remove(0);
    assert_eq!((&failed["id"], &failed["task"], &failed["channel"]), (&id.into(), &"Counted".into(), &"default".into()));
    assert_eq!((&failed["failure_count"], &failed["max_failures"]), (&1.into(), &2.into()));
    assert_eq!(failed["exception_message"], format!("failure of {key}"));
    assert_eq!(failed["first_failed_ms"], failed["last_failed_ms"]);
    assert!(failed["first_failed_ms"].as_f64().unwrap() / 1_000.0 >= before - 1.0);
    assert!(failed.get("_solid_jobs_publication").is_none(), "{failed}");

    // The channel of its next attempts, and the last failure.
    let mut again = failed.clone();
    (again["retry_channel"], again["failure_count"]) = ("slow".into(), 1.into());
    setup.push([again.to_string()]);
    call!(setup.redis, "DEL", keyspace::RETRIES);
    run_engine(setup.config(), "the retry", || setup.redis.count("ZCARD", keyspace::RETRIES) == 1);
    let failed = setup.redis.members(keyspace::RETRIES).remove(0);
    assert_eq!((&failed["channel"], &failed["failure_count"]), (&"slow".into(), &2.into()));
    setup.push([failed.to_string()]);
    run_engine(setup.config(), "its end", || setup.redis.count("ZCARD", keyspace::DISCARDED) == 1);
    let discarded = setup.redis.members(keyspace::DISCARDED).remove(0);
    assert_eq!((&discarded["failure_count"], &discarded["first_failed_ms"]), (&3.into(), &failed["first_failed_ms"]));
    let stored = setup.client().catalog().unwrap().discarded().jobs().unwrap().remove(0);
    assert_eq!(stored.error().unwrap(), format!("failure of {key}"));
}

#[test]
fn a_window_replaces_the_number_of_failures() {
    let setup = Setup::new();
    let long_ago = (now_secs() * 1_000.0) as i64 - 60_000;
    for (id, window, failed) in [("inside", 3_600, long_ago), ("outside", 30, long_ago)] {
        let job = serde_json::json!({
            "id": id, "task": "Counted", "arguments": [{"key": unique(id), "what": "Fail"}], "channel": "default",
            "retry_within": window, "first_failed_ms": failed, "failure_count": 50,
        });
        setup.push([job.to_string()]);
    }
    let count = |key| setup.redis.count("ZCARD", key);
    run_engine(setup.config(), "both", || count(keyspace::RETRIES) + count(keyspace::DISCARDED) == 2);
    assert_eq!(setup.redis.members(keyspace::RETRIES)[0]["id"], "inside");
    assert_eq!(setup.redis.members(keyspace::DISCARDED)[0]["id"], "outside");
}

#[test]
fn a_job_that_this_program_does_not_know_waits_for_another_one() {
    // A server of a newer version, or of another language, may run it.
    let setup = Setup::new();
    setup.push([r#"{"id":"u","task":"Unknown","arguments":[],"channel":"default","max_failures":3}"#]);
    setup.push([r#"{"id":"w","task":"Counted","arguments":["wrong"],"channel":"default","max_failures":3}"#]);
    run_engine(setup.config().retry_delays(60.0, 60.0), "both", || setup.redis.count("ZCARD", keyspace::RETRIES) == 2);
    let messages = sorted(setup.redis.members(keyspace::RETRIES).iter().map(|job| job["exception_message"].to_string()));
    assert!(messages[0].contains("Counted: cannot decode arguments") && messages[1].contains("unknown task: Unknown"), "{messages:?}");
}

#[test]
fn callbacks_that_fail_and_a_message_that_cannot_be_read_end_neither_the_worker_nor_the_job() {
    let (setup, key) = (Setup::new(), unique("next"));
    let client = setup.client();
    let ids = ["panic", "nan", "drop", "archive"].map(|delay| Odd { delay: delay.into() }.enqueue(&client).unwrap().id);
    publish(&client, &key, What::Nothing);
    let discarded = || setup.redis.count("ZCARD", keyspace::DISCARDED);
    assert!(serve_until(setup.config().retry_delays(0.0, 0.0), "all of them", || discarded() == 3 && runs(&key) == 1));
    let mut failures: Vec<_> = setup.redis.members(keyspace::DISCARDED).iter().map(|job| job["failure_count"].as_i64()).collect();
    failures.sort();
    assert_eq!(failures, [Some(1), Some(2), Some(2)], "`archive` ends it at once");
    let ended = ids.map(|id| runs(&format!("final {id}")));
    assert_eq!(ended, [1, 1, 0, 1], "`drop` neither calls it nor keeps the job");
    assert!(setup.redis.members(keyspace::DISCARDED)[0]["exception_message"].as_str().unwrap().contains("cannot be read"));
    assert_eq!((setup.logged("retry_delay failed for job"), setup.logged("after_final_failure failed for job")), (2, 3));
    assert_eq!(setup.events(Event::Dead).len(), 4);
}

#[test]
fn a_logger_that_fails_does_not_end_the_server() {
    let (setup, key) = (Setup::new(), unique("next"));
    let client = setup.client();
    Odd { delay: "panic".into() }.enqueue(&client).unwrap();
    publish(&client, &key, What::Nothing);
    let conductor = start(setup.config().logger(|_, _| panic!("no log")));
    wait_for("both", || setup.redis.count("ZCARD", keyspace::RETRIES) == 1 && runs(&key) == 1);
    wait_for("their acknowledgements", || setup.claims().is_empty());
    assert_eq!((conductor.processed(), conductor.stop()), (2, true));
    assert_eq!(node_keys(&setup), [""; 0]);
}

/// What a part of the server says when it fails, once: its line in the log, and its event with the job in progress.
fn assert_degraded(setup: &Setup, component: &str, worker: Option<usize>, job: Option<&str>, at: &str) {
    let handled = job.map(|id| format!(" while it was handling job {id} (Counted)")).unwrap_or_default();
    let line = format!("Error {component} has ended by itself{handled}, it starts again in 1 s: a defect at {at}");
    assert_eq!(setup.lines(), [line]);
    let [event] = &setup.events(Event::Degraded)[..] else { panic!("{:?}", setup.events(Event::Degraded)) };
    assert_eq!((event.component.as_deref(), event.worker_id), (Some(component), worker));
    assert_eq!(event.error_message, Some(format!("a defect at {at}")));
    let about = job.map(|id| [id, "default", "Counted"]).unwrap_or_default();
    assert_eq!([&event.job_id, &event.queue, &event.job_class], about);
}

fn start_server(setup: &Setup) -> Server {
    let shared = shared(setup.config(), |shared| shared.beat_interval = Duration::from_millis(100));
    let server = Server::start(Arc::into_inner(shared).unwrap()).unwrap();
    server.begin();
    server
}

fn stop_server(server: Server) {
    server.ask_to_stop();
    wait_for("the workers", || server.are_workers_done());
    assert!(server.finish());
}

#[test]
fn a_heartbeat_that_fails_starts_again() {
    let setup = Setup::new();
    let server = start_server(&setup);
    let node = keyspace::node(&server.shared().identity);
    server.shared().pool.fail_at("EXPIRE");
    wait_for("the failure", || !setup.events(Event::Degraded).is_empty());
    assert_degraded(&setup, "heartbeat", None, None, "EXPIRE");
    call!(setup.redis, "DEL", &node);
    wait_for("another beat", || setup.redis.exists(&node));
    stop_server(server);
    assert_eq!((setup.lines().len(), node_keys(&setup)), (1, vec![]));
}

#[test]
fn a_scheduler_that_fails_starts_again() {
    let (setup, key) = (Setup::new(), unique("planned"));
    let server = start_server(&setup);
    server.shared().pool.fail_at(keyspace::RETRIES);
    wait_for("the failure", || !setup.events(Event::Degraded).is_empty());
    assert_degraded(&setup, "scheduler", None, None, keyspace::RETRIES);
    Counted::new(&key).enqueue_after(&setup.client(), Duration::from_millis(1)).unwrap();
    wait_for("a planned job", || runs(&key) == 1);
    stop_server(server);
}

#[test]
fn a_worker_that_fails_starts_again_and_its_job_too() {
    let (setup, key) = (Setup::new(), unique("retried"));
    let server = start_server(&setup);
    server.shared().pool.fail_at("ZADD");
    let id = publish(&setup.client(), &key, What::FailOnce);
    wait_for("the failure", || !setup.events(Event::Degraded).is_empty());
    assert_degraded(&setup, "worker 0", Some(0), Some(&id), "ZADD");
    assert!(server.running().is_empty(), "the job waits for its worker");
    wait_for("its second run", || runs(&key) == 2);
    wait_for("its end", || setup.claims().is_empty());
    stop_server(server);
}

#[test]
fn a_part_that_fails_during_the_stop_does_not_start_again() {
    let setup = Setup::new();
    let server = start_server(&setup);
    server.ask_to_stop();
    wait_for("the workers", || server.are_workers_done());
    server.shared().pool.fail_at("SREM"); // the last request of the heartbeat
    let begun = Instant::now();
    assert!(server.finish());
    assert!(begun.elapsed() < Duration::from_millis(900), "{:?}", begun.elapsed());
    assert_eq!(setup.lines(), ["Error heartbeat has failed during the stop: a defect at SREM"]);
    assert!(setup.events(Event::Degraded).is_empty());
}

#[test]
fn the_oldest_discarded_jobs_make_room() {
    let setup = Setup::new();
    let last = with_task(TaskOptions::default().max_failures(0));
    call!(setup.redis, "ZADD", keyspace::DISCARDED, 1, r#"{"id":"old"}"#);
    let client = setup.client();
    let ids: Vec<_> = (0..4)
        .map(|index| Counted::that(&unique(&index.to_string()), What::Fail).with_options(last.clone()).enqueue(&client).unwrap().id)
        .collect();
    let conductor = start(setup.config().discarded(3, Duration::from_secs(3_600)));
    wait_for("their end", || conductor.failed() == 4 && setup.claims().is_empty());
    let kept: Vec<_> = setup.redis.members(keyspace::DISCARDED).iter().map(|job| job["id"].as_str().unwrap().to_string()).collect();
    assert_eq!(sorted(kept), sorted(ids[1..].to_vec()));
    assert!(conductor.stop());
}

#[test]
fn a_paused_server_takes_no_job_and_ends_those_that_run() {
    let (setup, a, b) = (Setup::new(), unique("a"), unique("b"));
    let client = setup.client();
    publish(&client, &a, What::Wait(200));
    publish(&client, &b, What::Nothing);
    let conductor = start(setup.config());
    wait_for("the first job", || runs(&a) == 1);
    conductor.pause();
    wait_for("its acknowledgement", || setup.claims().is_empty());
    sleep(0.4);
    assert_eq!((conductor.processed(), runs(&b)), (1, 0));
    assert_eq!(conductor.status(), "processed 1, failed 0, paused");
    conductor.resume();
    wait_for("the second job", || runs(&b) == 1);
    assert!(conductor.stop());
}

#[test]
fn a_server_shows_what_it_runs_and_obeys_the_consoles() {
    let (setup, key) = (Setup::new(), unique("slow"));
    let client = setup.client();
    let id = publish(&client, &key, What::Wait(900));
    let channels = [("default", 2), ("other", 1)];
    let config = setup.config().concurrency(3).channels(channels);
    let shared = shared(config, |shared| shared.beat_interval = Duration::from_millis(100));
    let server = Server::start(Arc::into_inner(shared).unwrap()).unwrap();
    server.begin();
    let catalog = client.catalog().unwrap();
    wait_for("a beat with the job", || catalog.nodes().unwrap()[0].busy == 1);
    let node = catalog.nodes().unwrap().remove(0);
    assert_eq!((node.identity.as_str(), node.pid), (server.shared().identity.as_str(), std::process::id()));
    assert_eq!((node.concurrency, node.quiet, &node.channels), (3, false, &vec!["default".to_string(), "other".into()]));
    let running = node.running().unwrap().remove(0);
    assert_eq!((running.id.as_str(), running.channel.as_str(), running.attempt), (id.as_str(), "default", 1));
    assert_eq!(server.running()[0].0, id);
    wait_for("a beat with its end", || catalog.counters().unwrap().processed == 1);
    assert!(node.running().unwrap().is_empty());
    node.pause().unwrap();
    node.shutdown().unwrap();
    let signals = [server.next_signal(), server.next_signal(), server.next_signal()];
    assert_eq!(signals, [Some("TSTP".to_string()), Some("TERM".into()), None]);
    server.ask_to_stop();
    wait_for("the workers", || server.are_workers_done());
    assert!(server.finish());
    assert!(catalog.nodes().unwrap().is_empty());
}

// The end

#[test]
fn a_job_that_outlives_the_stop_is_interrupted_and_goes_back_to_its_channel_at_once() {
    for reliable in [true, false] {
        let (setup, endless, short) = (Setup::new(), unique("endless"), unique("short"));
        let client = setup.client();
        let id = publish(&client, &endless, What::WaitOrFail(60_000));
        publish(&client, &short, What::Wait(300));
        let config = setup.config().concurrency(2).shutdown_timeout(Duration::from_millis(500));
        let conductor = start(config.reliable_fetch(reliable));
        wait_for("both jobs", || runs(&endless) == 1 && runs(&short) == 1);
        let begun = Instant::now();
        assert!(conductor.stop());
        assert!(begun.elapsed() < Duration::from_secs(2), "{:?}", begun.elapsed());
        assert_eq!((setup.redis.ids(DEFAULT), node_keys(&setup)), (vec![id.clone()], vec![]));
        let counters = setup.client().catalog().unwrap().counters().unwrap();
        assert_eq!((counters.processed, counters.failed, counters.retrying), (1, 0, 0), "an interruption is no failure");
        // It is the next one, and its attempts go on.
        let mut taker = Taker::new(setup.config());
        let again = taker.next().unwrap();
        assert_eq!((again.job.id(), again.attempt), (id, reliable.then_some(2).or(Some(1))));
    }
}

#[test]
fn an_interrupted_job_that_returns_is_done() {
    let (setup, key) = (Setup::new(), unique("polite"));
    publish(&setup.client(), &key, What::WaitOrEnd(60_000));
    let conductor = start(setup.config().shutdown_timeout(Duration::from_millis(100)));
    wait_for("the job", || runs(&key) == 1);
    assert!(conductor.stop());
    assert_eq!((setup.redis.count("LLEN", DEFAULT), node_keys(&setup)), (0, vec![]));
    assert_eq!(setup.client().catalog().unwrap().counters().unwrap().processed, 1);
}

#[test]
fn a_job_that_does_not_end_keeps_its_claim_as_long_as_its_process_lives() {
    let (setup, key) = (Setup::new(), unique("blocked"));
    publish(&setup.client(), &key, What::Wait(2_500));
    let conductor = start(setup.config().shutdown_timeout(Duration::from_millis(100)));
    let identity = conductor.identity().unwrap().to_string();
    wait_for("the job", || runs(&key) == 1);
    let begun = Instant::now();
    assert!(!conductor.stop());
    assert!(begun.elapsed() < Duration::from_secs(2), "{:?}", begun.elapsed());
    assert_eq!(setup.redis.count("LLEN", DEFAULT), 0, "another server would run it at the same time");
    assert_eq!(setup.redis.list(&keyspace::claimed(&identity, "0")).len(), 1);
    assert!(setup.redis.exists(&keyspace::node(&identity)), "its server still beats");
    wait_for("its end", || node_keys(&setup).is_empty());
    assert_eq!((runs(&key), setup.client().catalog().unwrap().counters().unwrap().processed), (1, 1));
}

#[test]
fn a_start_that_fails_has_run_no_job() {
    let (setup, key) = (Setup::new(), unique("early"));
    publish(&setup.client(), &key, What::Nothing);
    let config = setup.config().channels([("default", 1), ("bulk", 1)]);
    let config = config.backend("engine", "tcp://127.0.0.1:1").channel_backend("bulk", "engine");
    let refused = Conductor::start(Client::connect(config).unwrap(), registry()).err().unwrap();
    assert!(matches!(refused, crate::Error::Io(_)), "{refused}");
    sleep(0.3);
    assert_eq!((runs(&key), setup.redis.count("LLEN", DEFAULT), node_keys(&setup)), (0, 1, vec![]));
}
