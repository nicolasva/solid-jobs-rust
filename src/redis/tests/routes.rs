//! Several backends: the jobs go where the configuration says, and a server only starts if it can run all its channels.

use super::support::*;
use crate::envelope::now_secs;
use crate::redis::keyspace;
use crate::redis::scheduler::Scheduler;
use crate::{BackendOptions, Client, Conductor, Config, Error, Event, SubmitOptions, Task, TaskOptions};
use solid_engine_server::Server as Engine;
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(super) fn engine() -> (Engine, String) {
    let mut config = solid_engine_core::config::Config::default();
    config.server.tcp_addr = Some("127.0.0.1:0".into());
    let engine = Engine::start(config).unwrap();
    let url = format!("tcp://{}", engine.tcp_addr().unwrap());
    (engine, url)
}

fn on(channel: &str) -> SubmitOptions {
    SubmitOptions { task: TaskOptions::default().channel(channel), ..SubmitOptions::default() }
}

fn refusal(config: Config) -> String {
    match Conductor::start(Client::connect(config).unwrap(), registry()) {
        Err(Error::Config(message)) => message,
        Err(other) => panic!("{other}"),
        Ok(_) => panic!("it has started"),
    }
}

#[test]
fn jobs_go_to_the_backend_of_their_channel_and_one_server_runs_them_all() {
    let (setup, (_engine, url)) = (Setup::new(), engine());
    let config = setup.config().channels([("default", 1), ("bulk", 1)]).idle_sleep(Duration::from_millis(5));
    let config = config.backend("engine", url.as_str()).channel_backend("bulk", "engine");
    let client = Client::connect(config.clone()).unwrap();
    let (here, there, late) = (unique("here"), unique("there"), unique("late"));
    publish(&client, &here, What::Nothing);
    let id = Counted::new(&there).with_options(on("bulk")).enqueue(&client).unwrap().id;
    Counted::new(&late).with_options(SubmitOptions { run_at: Some(now_secs() + 0.5), ..on("bulk") }).enqueue(&client).unwrap();
    assert_eq!((setup.redis.count("LLEN", DEFAULT), setup.redis.count("LLEN", &keyspace::channel("bulk"))), (1, 0));
    assert_eq!(client.stats(Some("bulk")).unwrap().ready, 1);
    let events: Vec<_> = setup.events(Event::Journaled).into_iter().map(|event| event.queue).collect();
    assert_eq!((setup.events(Event::Enqueued).len(), events), (3, vec!["default".to_string()]), "only Redis has a journal");

    let conductor = Conductor::start(client.clone(), registry()).unwrap();
    wait_for("all of them", || conductor.processed() == 3);
    assert_eq!([&here, &there, &late].map(|key| runs(key)), [1, 1, 1]);
    wait_for("its end", || client.get_job(&id).is_ok_and(|job| job.state == crate::backend::JobState::Completed));
    assert!(conductor.stop());
    let counters = client.catalog().unwrap().counters().unwrap();
    assert_eq!((counters.processed, counters.ready), (1, 0), "those of Redis");
}

#[test]
fn with_solid_engine_only_neither_redis_nor_ruby_is_needed() {
    let (_engine, url) = engine();
    let config = Config::new(url).ruby_command(["/nonexistent"]).idle_sleep(Duration::from_millis(5));
    let client = Client::connect(config).unwrap();
    let key = unique("engine");
    publish(&client, &key, What::Nothing);
    let conductor = Conductor::start(client.clone(), registry()).unwrap();
    wait_for("the job", || runs(&key) == 1);
    assert!(conductor.stop());
    assert!(matches!(client.catalog(), Err(Error::NotSupported("catalog"))));
}

#[test]
fn a_redis_that_no_channel_needs_is_not_opened() {
    let (_engine, url) = engine();
    let config = Config::new(url).ruby_command(["/nonexistent"]).backend("redis", "redis://127.0.0.1:1/0");
    let client = Client::connect(config.channel_backend("elsewhere", "redis")).unwrap();
    publish(&client, &unique("a"), What::Nothing);
    let refused = Counted::new("b").with_options(on("elsewhere")).enqueue(&client).unwrap_err();
    assert!(refused.to_string().contains("cannot start the Ruby sidecar"), "{refused}");
}

#[test]
fn a_batch_for_several_backends_gives_its_results_in_order() {
    let setup = Setup::new();
    let config = setup.config().backend("elsewhere", "memory://").channel_backend("b", "elsewhere");
    let client = Client::connect(config.backend("down", "tcp://127.0.0.1:1").channel_backend("c", "down")).unwrap();
    let job = |index: usize| crate::backend::NewJob {
        envelope: crate::Envelope {
            id: uuid::Uuid::from_u128(index as u128).to_string(),
            task: "Counted".into(),
            arguments: Vec::new(),
            channel: ["a", "b", "c"][index % 3].into(),
            max_failures: None,
            retry_within: None,
            created_ms: 1,
            queued_ms: 1,
        },
        run_at: None,
        priority: 0,
        max_attempts: 0,
    };
    let jobs: Vec<_> = (0..9).map(job).collect();
    let results = client.backend().push_many(&jobs);
    assert_eq!(results.len(), 9);
    for (index, result) in results.iter().enumerate() {
        match index % 3 {
            2 => assert!(result.is_err()),
            _ => assert_eq!(result.as_ref().unwrap().id, jobs[index].envelope.id),
        }
    }
}

// Two Redis

#[test]
fn a_server_refuses_a_channel_that_it_would_never_run() {
    let setup = Setup::new();
    let config = setup.config().channels([("default", 1), ("mail", 1), ("other", 1)]);
    let config = config.backend("main", setup.redis.url(1)).channel_backend("mail", "main");
    let message = refusal(config.clone());
    assert!(message.contains(&format!("mail (backend main, {})", setup.redis.url(1))), "{message}");
    assert!(message.contains(&format!("one Redis, {}.", setup.redis.url(0))) && !message.contains("other ("), "{message}");
    assert_eq!(setup.redis.keys("*"), [""; 0], "it must leave nothing behind");

    let key = unique("here");
    publish(&setup.client(), &key, What::Nothing);
    assert!(serve_until(config.channels([("default", 1), ("other", 1)]), "the job", || runs(&key) == 1));
    assert_eq!(setup.lines(), [""; 0], "the channels of other servers do not matter");
}

#[test]
fn a_server_whose_channels_are_all_in_a_named_redis_reads_that_one() {
    let (setup, key) = (Setup::new(), unique("there"));
    let config = setup.config_at(&setup.redis.url(1)).backend("main", setup.redis.url(0)).channel_backend("default", "main");
    publish(&Client::connect(config.clone()).unwrap(), &key, What::Nothing);
    assert_eq!(setup.redis.count("LLEN", DEFAULT), 1);
    assert!(serve_until(config, "the job", || runs(&key) == 1));
}

#[test]
fn a_server_runs_the_jobs_of_its_redis_under_another_address() {
    let (setup, key) = (Setup::new(), unique("same"));
    let other_name = setup.redis.url(0).replace("127.0.0.1", "127.1");
    let config = setup.config().channels([("default", 1), ("mail", 1)]);
    let config = config.backend("main", other_name).channel_backend("mail", "main");
    let client = Client::connect(config.clone()).unwrap();
    Counted::new(&key).with_options(on("mail")).enqueue(&client).unwrap();
    assert!(serve_until(config, "the job", || runs(&key) == 1));
    assert_eq!((setup.lines(), setup.redis.keys("solid_jobs:probe:*")), (vec![], vec![]));
}

#[test]
fn a_server_starts_when_the_two_redis_cannot_be_compared() {
    let (setup, key) = (Setup::new(), unique("here"));
    publish(&setup.client(), &key, What::Nothing);
    let reader = setup.redis.url_for("reader", &["+@all", "~solid_jobs:[^p]*"]).replace("127.0.0.1", "127.1");
    for (reason, url) in [("NOPERM", reader.as_str()), ("Redis: ", "redis://127.0.0.1:1/0")] {
        setup.forget();
        let config = setup.config().channels([("default", 1), ("mail", 1)]);
        let config = config.backend("main", url).channel_backend("mail", "main");
        assert!(serve_until(config, "the job", || runs(&key) == 1));
        let line = setup.lines().into_iter().find(|line| line.contains("could not compare the Redis")).unwrap();
        assert!(line.contains("main") && line.contains(reason) && line.contains("does not run its jobs"), "{line}");
        assert!(!line.contains("secret"), "{line}");
    }
}

#[test]
fn the_refusal_does_not_show_a_password() {
    let setup = Setup::new();
    let url = setup.redis.url_for("reader", &["~*", "+@all"]);
    let config = setup.config_at(&url).channels([("default", 1), ("mail", 1)]);
    let config = config.backend("main", url.replace("/0", "/1")).channel_backend("mail", "main");
    let message = refusal(config);
    assert!(!message.contains("secret") && !message.contains("reader") && message.contains("127.0.0.1"), "{message}");
}

#[test]
fn the_due_jobs_of_another_redis_are_held_and_those_of_the_same_one_go_on() {
    let setup = Setup::new();
    let config = setup.config();
    let config = config.backend("other", setup.redis.url(1)).channel_backend("elsewhere", "other");
    let config = config.backend("same", setup.redis.url(0).replace("127.0.0.1", "127.1")).channel_backend("here", "same");
    for channel in ["elsewhere", "here"] {
        plan(&setup.redis, format!(r#"{{"id":"{channel}","task":"Counted","arguments":[],"channel":"{channel}"}}"#), 1.0);
    }
    let mut scheduler = Scheduler::new(shared(config.clone(), |_| {}));
    assert_eq!(scheduler.enqueue_due(now_secs()).unwrap(), 1);
    assert_eq!((setup.redis.count("LLEN", &keyspace::channel("here")), setup.redis.count("ZCARD", keyspace::PLANNED)), (1, 1));
    let client = Client::connect(config).unwrap();
    let held = client.catalog().unwrap().held().unwrap();
    assert_eq!((held.len(), held[0].id().as_str()), (1, "elsewhere"));
    assert!(held[0].requeue().unwrap());
    assert_eq!(client.catalog_of("other").unwrap().channel("elsewhere").size().unwrap(), 1);
    assert_eq!(setup.redis.count("ZCARD", keyspace::PLANNED), 0);
}

// A publication

#[test]
fn a_job_does_not_start_before_its_events_are_out() {
    let setup = Setup::new();
    let taker = Arc::new(Mutex::new(Taker::new(setup.config())));
    let early = Arc::new(Mutex::new(Vec::new()));
    let (during, taken) = (taker.clone(), early.clone());
    let config = setup.config().subscribe(move |event| {
        if event.event == Event::Journaled {
            lock(&taken).push(lock(&during).next().is_some());
        }
    });
    let client = Client::connect(config).unwrap();
    let id = publish(&client, "a", What::Nothing);
    assert_eq!(*lock(&early), [false], "taken before its events");
    assert_eq!(lock(&taker).next().unwrap().job.id(), id);
}

/// The job is stored by then: an error would make the caller publish it again.
#[test]
fn a_publication_is_a_success_whatever_happens_to_the_release_of_its_barrier() {
    let setup = Setup::new();
    let url = setup.redis.url_for("publisher", &["~*", "+@all", "-del"]);
    let id = publish(&Client::connect(setup.config_at(&url)).unwrap(), "a", What::Nothing);
    assert_eq!((setup.redis.ids(DEFAULT), setup.events(Event::Enqueued).len()), (vec![id], 1));
    assert_eq!(setup.logged("could not release published jobs"), 1);
}

#[test]
fn wrong_choices_are_refused_at_once() {
    for (config, message) in [
        (Config::new("redis://a").channel_backend("mail", "nowhere"), "which is not defined"),
        (Config::new("redis://a").backend("redis", "redis://b"), "belongs to the backend of the url"),
        (Config::new("http://example.org"), "unsupported SolidEngine url"),
        (Config::new("redis://"), "the address of the Redis has no host"),
        (Config::new("memory://").backend("main", "redis://").channel_backend("mail", "main"), "has no host"),
        (Config::new("redis://a").poll_interval(Duration::ZERO), "poll_interval must be positive"),
    ] {
        match Client::connect(config) {
            Err(Error::Config(text)) => assert!(text.contains(message), "{text}"),
            Err(other) => panic!("{message}: {other}"),
            Ok(_) => panic!("{message}: accepted"),
        }
    }
}

#[test]
fn a_named_solid_engine_gets_its_own_token() {
    let mut config = solid_engine_core::config::Config::default();
    config.server.tcp_addr = Some("127.0.0.1:0".into());
    config.server.auth_token = Some("the token".into());
    let engine = Engine::start(config).unwrap();
    let url = format!("tcp://{}", engine.tcp_addr().unwrap());
    let with = |options: BackendOptions| {
        let config = Config::new("memory://").auth_token("of the default backend");
        let client = Client::connect(config.backend("engine", options).channel_backend("bulk", "engine")).unwrap();
        Counted::new("a").with_options(on("bulk")).enqueue(&client)
    };
    assert!(with(BackendOptions::new(url.as_str()).auth_token("the token")).is_ok());
    assert!(with(BackendOptions::new(url.as_str())).is_err());
}
