use serde::{Deserialize, Serialize};
use solid_jobs::backend::{Backend, MemoryBackend, NewJob};
use solid_jobs::{Config, Context, Envelope, Lab, Registry, Task, TaskError};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Serialize, Deserialize)]
struct Hello {
    who: String,
}
static HELLOS: AtomicUsize = AtomicUsize::new(0);
impl Task for Hello {
    const NAME: &'static str = "Hello";
    fn execute_task(self, _ctx: &Context) -> Result<(), TaskError> {
        if self.who == "bad" {
            return Err("nope".into());
        }
        HELLOS.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn lab_captures_then_runs() {
    let lab = Lab::new(Config::new("memory://"), Registry::new().register::<Hello>()).unwrap();
    Hello { who: "a".into() }.enqueue(lab.client()).unwrap();
    Hello { who: "bad".into() }.enqueue(lab.client()).unwrap();
    assert_eq!(lab.captured().len(), 2);
    assert_eq!(lab.drain(), (2, 1));
    assert_eq!(HELLOS.load(Ordering::SeqCst), 1);
    assert!(lab.captured().is_empty());
}

fn envelope(id: &str) -> Envelope {
    Envelope {
        id: id.into(),
        task: "Hello".into(),
        arguments: vec![],
        channel: "default".into(),
        max_failures: None,
        retry_within: None,
        created_ms: 0,
        queued_ms: 0,
    }
}

fn job(id: &str) -> NewJob {
    NewJob { envelope: envelope(id), run_at: None, priority: 0, max_attempts: 0 }
}

#[test]
fn memory_backend_deduplicates_and_fences() {
    let backend = MemoryBackend::new(30_000);
    assert!(!backend.push(&job("00000000-0000-0000-0000-000000000001")).unwrap().duplicate);
    assert!(backend.push(&job("00000000-0000-0000-0000-000000000001")).unwrap().duplicate);
    let claim = backend.claim("default").unwrap().unwrap();
    backend.ack(&claim).unwrap();
    let err = backend.ack(&claim).unwrap_err();
    assert!(err.is_stale_reservation());
}

#[test]
fn memory_backend_redelivers_after_lease_expiry() {
    let backend = MemoryBackend::new(50);
    backend.push(&job("00000000-0000-0000-0000-000000000002")).unwrap();
    let first = backend.claim("default").unwrap().unwrap();
    assert!(backend.claim("default").unwrap().is_none());
    std::thread::sleep(Duration::from_millis(120));
    let second = backend.claim("default").unwrap().expect("redelivered");
    assert_eq!(second.attempt, first.attempt + 1);
    assert!(backend.ack(&first).unwrap_err().is_stale_reservation());
    backend.ack(&second).unwrap();
}
