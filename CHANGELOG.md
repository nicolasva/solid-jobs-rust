# Changelog

## 0.4.0

Before you upgrade, if the Redis user of your servers is restricted: allow it the new keys `solid_jobs:crashes:*`. If its commands are
allowed one by one, it also needs `HGETALL`, `HLEN`, `HVALS`, `HEXISTS` and `PEXPIRE`: without them, the jobs of crashed servers do not
come back.

### Added

- **A task that ends its server each time no longer comes back for ever.** In Redis, its job now comes back `max_crashes` times, 3 by
  default, then goes to the discarded jobs, with the reason and the number of its crashes. `Config::max_crashes(None)` keeps the former
  behavior.
  - The crashes are counted in Redis, once each, in the script that gives the job back. A restart of all the servers does not reset them.
  - The other jobs do not pay for it. A job is only discarded if it was running alone at its last crash: from its third one on, if others
    were running too, the server runs it alone.
  - A stop is no crash, even if the process is killed before its jobs have ended. A server that was only cut off from Redis withdraws
    the crash.
  - See "When a task ends its server each time" in the README, also for what cannot be told from a crash, and for SolidEngine, which
    counts by itself.
- The event `job.crashed`, for each crash of a job in Redis. `job.dead` also comes for a job that is discarded because of them.
  `after_final_failure` is not called in this case.

### Changed

- The next job of a server can wait: while a job that may have ended several servers has to run alone, for 60 seconds or, after more
  crashes, longer. A warning in the log names it.
- A program that lists all variants of `Event`, or that builds a `Notification` itself, has to add the new ones: `Event::Crashed`,
  `reservation_id`, `node_id`, `crashes`, `max_crashes`, `jobs_in_progress` and `abandoned`.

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
