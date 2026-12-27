//! What the catalogue shows and changes.

use super::support::*;
use crate::redis::catalog::Counters;
use crate::redis::keyspace;
use crate::{Client, Enqueued, Error, Publication, PublishInterceptor, Result, Task};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

#[test]
fn the_counters_and_the_channels_show_what_redis_has() {
    let setup = Setup::new();
    let client = setup.client();
    let catalog = client.catalog().unwrap();
    assert_eq!(catalog.counters().unwrap(), Counters::default());
    let ids = ["a", "b"].map(|key| publish(&client, key, What::Nothing));
    Counted::new("c").with_options(later(60)).enqueue(&client).unwrap();
    call!(setup.redis, "ZADD", keyspace::RETRIES, 7, r#"{"id":"r","task":"T","channel":"mail","exception_message":"boom"}"#);
    call!(setup.redis, "ZADD", keyspace::DISCARDED, 5, "not a job");
    call!(setup.redis, "INCRBY", keyspace::PROCESSED, 12);
    let expected = Counters { processed: 12, ready: 2, planned: 1, retrying: 1, discarded: 1, ..Counters::default() };
    assert_eq!(catalog.counters().unwrap(), expected);

    let channels = catalog.channels().unwrap();
    assert_eq!(channels.iter().map(|channel| channel.name()).collect::<Vec<_>>(), ["default"]);
    let jobs = channels[0].jobs().unwrap();
    assert_eq!(jobs.iter().map(|job| job.id()).collect::<Vec<_>>(), ids, "the next one first");
    assert_eq!((jobs[0].task().as_str(), jobs[0].channel().as_str(), jobs[0].time()), ("Counted", "default", None));
    assert!(jobs[0].remove().unwrap() && !jobs[0].remove().unwrap());
    channels[0].purge().unwrap();
    assert_eq!((catalog.counters().unwrap().ready, catalog.channels().unwrap().len()), (0, 0));

    let failed = catalog.retrying().find("r").unwrap().unwrap();
    assert_eq!((failed.error().as_deref(), failed.time(), failed.channel().as_str()), (Some("boom"), Some(7.0), "mail"));
    assert_eq!((failed.field("id"), failed.field("nothing")), (Some("r".into()), None));
    let odd = catalog.discarded().jobs().unwrap().remove(0);
    assert_eq!((odd.raw(), odd.id().as_str()), (&b"not a job"[..], ""));
    assert!(matches!(odd.requeue(), Err(Error::InvalidJob(_))) && odd.remove().unwrap());
    assert!(catalog.planned().find("nobody").unwrap().is_none());
    catalog.planned().purge().unwrap();
    assert_eq!(catalog.planned().size().unwrap(), 0);
}

#[test]
fn a_job_is_published_again_before_it_leaves_its_place() {
    const ACCEPT: u8 = 0;
    const REFUSE: u8 = 1;
    const DROP: u8 = 2;
    struct Obeying(Arc<AtomicU8>);
    impl PublishInterceptor for Obeying {
        fn around(&self, publication: &Publication, next: &mut dyn FnMut() -> Result<Enqueued>) -> Result<Enqueued> {
            match self.0.load(Ordering::SeqCst) {
                REFUSE => Err(Error::InvalidJob("refused".into())),
                DROP => Ok(Enqueued { id: publication.envelope.id.clone(), duplicate: false }),
                _ => next(),
            }
        }
    }
    let (setup, order) = (Setup::new(), Arc::new(AtomicU8::new(ACCEPT)));
    let client = Client::connect(setup.config().use_publish_interceptor(Obeying(order.clone()))).unwrap();
    let id = Counted::new("a").with_options(later(60)).enqueue(&client).unwrap().id;
    let planned = client.catalog().unwrap().planned();
    let job = planned.find(&id).unwrap().unwrap();

    order.store(REFUSE, Ordering::SeqCst);
    assert!(job.requeue().unwrap_err().to_string().contains("refused"));
    order.store(DROP, Ordering::SeqCst);
    assert!(!job.requeue().unwrap());
    assert_eq!((planned.size().unwrap(), setup.redis.count("LLEN", DEFAULT)), (1, 0), "both keep the job");
    order.store(ACCEPT, Ordering::SeqCst);
    assert!(job.requeue().unwrap());
    assert_eq!((planned.size().unwrap(), setup.redis.ids(DEFAULT)), (0, vec![id]));
}

#[test]
fn an_entry_of_the_quarantine_can_be_deleted() {
    let setup = Setup::new();
    setup.push(["{broken", "[]"]);
    Taker::new(setup.config()).take_all(&setup.redis);
    let catalog = setup.client().catalog().unwrap();
    let entry = catalog.quarantined().unwrap().into_iter().find(|entry| entry.raw() == b"[]").unwrap();
    assert_eq!((entry.source().as_str(), entry.reason().as_str()), (DEFAULT, "not_an_object"));
    assert!(entry.detail("quarantined_ms").is_some() && entry.detail("job_id").is_none());
    assert!(entry.delete().unwrap() && !entry.delete().unwrap());
    assert_eq!(setup.quarantined(), [(b"{broken".to_vec(), "invalid_json".to_string())]);
    assert_eq!(setup.redis.count("HLEN", keyspace::QUARANTINE_META), 1);
}

#[test]
fn a_node_without_a_beat_is_forgotten() {
    let setup = Setup::new();
    call!(setup.redis, "SADD", keyspace::NODES, "gone:1:x", "alive:1:x");
    write_beat(&setup.redis, "alive:1:x", 1.0, 0.0);
    let nodes = setup.client().catalog().unwrap().nodes().unwrap();
    assert_eq!(nodes.iter().map(|node| node.identity.as_str()).collect::<Vec<_>>(), ["alive:1:x"]);
    assert_eq!(setup.redis.count("SCARD", keyspace::NODES), 1);
}
