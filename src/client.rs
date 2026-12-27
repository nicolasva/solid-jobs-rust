use crate::backend::{Backend, NewJob};
use crate::envelope::{now_ms, Envelope};
use crate::error::Result;
use crate::instrumentation::{emit, Event, Notification};
use crate::interceptor::{run_chain, Publication};
use crate::options::SubmitOptions;
use crate::redis::catalog::Catalog;
use crate::routes::Routes;
use crate::task::Task;
use crate::Config;
use std::sync::Arc;

/// Result of a publication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Enqueued {
    pub id: String,
    /// The id already existed on the backend: nothing was queued.
    pub duplicate: bool,
}

/// Publishes tasks. Cheap to clone; share one per process.
#[derive(Clone)]
pub struct Client {
    pub(crate) config: Arc<Config>,
    pub(crate) backend: Arc<dyn Backend>,
    /// None with a backend that the application has made.
    pub(crate) routes: Option<Arc<Routes>>,
}

impl Client {
    /// Connects to the backend of `config.url`. The other ones (`config.backends`) are opened when they are first needed.
    pub fn connect(config: Config) -> Result<Self> {
        config.validate()?;
        let routes = Arc::new(Routes::new(&config));
        let default = routes.default_store()?;
        let backend = if routes.is_single() { default.backend() } else { routes.clone() };
        Ok(Self { config: Arc::new(config), backend, routes: Some(routes) })
    }

    pub fn with_backend(config: Config, backend: Arc<dyn Backend>) -> Result<Self> {
        config.validate()?;
        Ok(Self { config: Arc::new(config), backend, routes: None })
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn backend(&self) -> &Arc<dyn Backend> {
        &self.backend
    }

    pub fn publish<T: Task>(&self, task: &T, options: &SubmitOptions) -> Result<Enqueued> {
        let (job, run_at) = self.build(task, options)?;
        self.dispatch(job, run_at)
    }

    pub fn publish_many<T: Task>(&self, tasks: &[T], options: &SubmitOptions) -> Result<Vec<Enqueued>> {
        // Interceptors wrap each publication, so they keep the one-by-one path.
        if !self.config.publish_interceptors.is_empty() || tasks.len() <= 1 {
            return tasks.iter().map(|t| self.publish(t, options)).collect();
        }
        let jobs = tasks.iter().map(|t| self.build(t, options).map(|(job, _)| job)).collect::<Result<Vec<_>>>()?;
        self.backend
            .publish_many(&jobs, &mut |job| self.announce(job))
            .into_iter()
            .map(|pushed| pushed.map(|pushed| Enqueued { id: pushed.id, duplicate: pushed.duplicate }))
            .collect()
    }

    fn build<T: Task>(&self, task: &T, options: &SubmitOptions) -> Result<(NewJob, Option<f64>)> {
        let resolved = self.config.default_task_options.merge(&T::options()).merge(&options.task);
        let now = now_ms();
        let envelope = Envelope {
            id: uuid::Uuid::new_v4().to_string(),
            task: T::NAME.to_string(),
            arguments: vec![serde_json::to_value(task)?],
            channel: resolved.channel.clone().unwrap_or_else(|| "default".into()),
            max_failures: resolved.max_failures,
            retry_within: resolved.retry_within,
            created_ms: now,
            queued_ms: now,
        };
        envelope.validate()?;
        // Bounded retries are also capped engine-side; a retry window is unbounded in attempts.
        let max_attempts = match (resolved.max_failures, resolved.retry_within) {
            (Some(n), None) => n.saturating_add(1),
            _ => 0,
        };
        Ok((NewJob { envelope, run_at: options.run_at, priority: resolved.priority.unwrap_or(0), max_attempts }, options.run_at))
    }

    fn dispatch(&self, job: NewJob, run_at: Option<f64>) -> Result<Enqueued> {
        let publication = Publication { envelope: &job.envelope, run_at };
        let mut terminal = || -> Result<Enqueued> {
            let pushed = self.backend.publish(&job, &mut || self.announce(&job))?;
            Ok(Enqueued { id: pushed.id, duplicate: pushed.duplicate })
        };
        run_chain(
            &self.config.publish_interceptors,
            &|interceptor, next| interceptor.around(&publication, next),
            &mut terminal,
        )
    }

    fn announce(&self, job: &NewJob) {
        if self.config.subscribers.is_empty() {
            return;
        }
        emit(&self.config.subscribers, Notification::new(Event::Enqueued, &job.envelope));
        if self.routes.as_ref().is_some_and(|routes| routes.is_redis(routes.name_for(&job.envelope.channel))) {
            emit(&self.config.subscribers, Notification::new(Event::Journaled, &job.envelope));
        }
    }

    /// A look at the jobs in Redis: those of the default backend, or of the first other one that is a Redis.
    pub fn catalog(&self) -> Result<Catalog> {
        Catalog::new(self, None)
    }

    /// A look at the jobs in the Redis of a named backend.
    pub fn catalog_of(&self, backend: &str) -> Result<Catalog> {
        Catalog::new(self, Some(backend))
    }

    /// Cancels a job that has not finished (`Capability::Cancel`).
    pub fn cancel(&self, id: &str) -> Result<()> {
        self.backend.cancel(id)
    }

    pub fn stats(&self, channel: Option<&str>) -> Result<crate::backend::QueueStats> {
        self.backend.stats(channel)
    }

    pub fn get_job(&self, id: &str) -> Result<crate::backend::JobInfo> {
        self.backend.get_job(id)
    }
}
