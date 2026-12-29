# Changelog

## 0.3.0

### Changed

- **Every part of a server starts again after a failure.** Until now, only the workers and the scheduler for Redis did. A worker for
  SolidEngine, a heartbeat, or the thread that acknowledges with `prefetch`, ended for good, and the server went on without it.
  Without a worker, fewer jobs ran, or none. Without a heartbeat, jobs that were still running ran a second time.
- The log then says `has ended by itself`, with the name of this part, the reason and the job in progress. See "When a part of the
  server fails" in the README.
- A program that lists all variants of `Event`, or that builds a `Notification` itself, has to add the new ones: `Event::Degraded`
  and `component`.

### Added

- The event `worker.degraded`, when a part of the server has failed.

### Fixed

With SolidEngine, each of these ended a worker for good. Now only the job fails:

- **A panic in `retry_delay`** or in an execute interceptor.
- An error whose message panics, or its `Drop`.
- A `retry_delay` that is infinite, or too long for a `Duration`. The default delay takes its place, also for one that is not a number.

And:

- A worker that failed while it claimed jobs from SolidEngine blocked all the others.

### Known limit

- With Redis, a task that ends its process each time, for instance with `std::process::exit`, ends each server that takes its job.

## 0.2.1

0.2.0 has no crate: its checks found the defect below, which 0.1.0 has too.

### Fixed

- **With `prefetch(n)`, a job no longer runs a second time because the next one lasts.** Its acknowledgement waited for
  the end of the next job of the same worker. If that job lasted longer than the lease, 30 seconds by default,
  SolidEngine delivered the first one again. An acknowledgement now waits for at most 100 ms, as the README says, and a
  server that stops does not leave any behind.

## 0.2.0

### Added

- **Jobs in Redis, instead of SolidEngine**: `Config::new("redis://…")`. The keys, the documents and the scripts are those of SolidJobs for Ruby, Node.js and Python: their servers can share one Redis. A small Ruby process speaks to Redis, through the gem `solid-redis` 2.0. With SolidEngine alone, nothing changes and no Ruby is needed.
- **Both at once, channel by channel**: `Config::backend` and `Config::channel_backend`, and on the command line `--backend`, `--redis-url`, `--engine-url` and `--channel-backend`. A server whose channels are in two different Redis does not start, and says why: it would never read the jobs of one of them.
- `Client::catalog()`: the jobs in Redis (ready, planned, failed, discarded, held, quarantined), the counters and the servers, which can be paused and ended from there.
- `Error::outcome_unknown()`: whether a request that failed may have been executed. A publication with this error may have stored its job.
- `cli::run_with` and `cli::apply_args`, for a program with a configuration of its own.
- `SIGTTIN`, and Ctrl-T on macOS, print what the server does.
- For Redis: `Config::ruby_command`, `poll_interval`, `reliable_fetch`, `discarded`, `logger`, and the events `job.journaled`, `job.recovered`, `job.quarantined` and `job.promotion_blocked`.

### Changed

- A program that lists all variants of `Error` or `Event`, or that builds a `Notification` itself, has to add the new ones.
- Ctrl-Z (`SIGTSTP`) pauses the server instead of suspending its process: it takes no more jobs, and ends those that run.
- Without another address, the command line takes `REDIS_URL`, then `SOLID_ENGINE_URL`. It was an error.

### Fixed

- A signal while the server starts ends it properly. It killed the process.

## 0.1.0

- First release: Rust port of `solid-jobs` for the SolidEngine backend (unix/tcp) and an in-memory backend.
- Typed tasks (`Task`), `Client`, `Registry`, `Conductor` (threads), `Lab`, CLI (`cli::run`).
- Retries with capped backoff + jitter, `retry_delay` (Delay/Drop/Archive), `after_final_failure`.
- Lease extension, fencing, graceful shutdown, interceptors and `job.*` events.
- `enqueue_many` publishes in batches (`PublishBatch`, 256 jobs / 3 MiB per request, per-job result, job-by-job fallback on an older server); requires solid-engine ≥ 1.2. No effect when publish interceptors are configured (job-by-job path).
- Early refill of the shared reserve (when ≤ 25% of the jobs remain), only one refill at a time, no looping on an empty queue.
- `Config::prefetch(n)`: batched claiming (`ClaimBatch`) and grouped ACKs (`AckBatch`), requires solid-engine ≥ 1.2 (automatic fallback otherwise).
- Reserve shared between workers (no head-of-line blocking); the heartbeat also extends prefetched jobs; on shutdown, jobs that have not started are returned.
