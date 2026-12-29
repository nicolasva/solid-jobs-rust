# solid-jobs (Rust)

Background jobs in Rust on top of Redis or of [SolidEngine](https://github.com/nicolasva/solid-engine), as you choose: typed
tasks, retries with backoff, at-least-once delivery, interceptors and lifecycle events.
It is the Rust version of the Ruby gem [`solid-jobs`](https://github.com/nicolasva/solid-jobs), with the same documents in Redis
as the Ruby, [Node.js](https://github.com/nicolasva/solid-jobs-node) and
[Python](https://github.com/nicolasva/solid-jobs-py) ones: their servers can share one Redis.

**This crate does not speak to Redis itself.** A small Ruby process does (a *sidecar*, started and ended with your program),
through the gem [`solid-redis`](https://rubygems.org/gems/solid-redis). SolidEngine is called directly, without Ruby.

```
[ Rust process ]
   |-- worker threads --+--> Unix socket (0600) --> Ruby sidecar (solid-redis) --> Redis
   |                    |        JSON lines
   |                    |
   |                    \--> Unix socket or TCP --> SolidEngine
```

## Scope

| | Ruby `solid-jobs` | `solid-jobs` Rust |
|---|---|---|
| Redis | yes | yes |
| SolidEngine (unix / tcp) | yes | yes |
| Both at once, channel by channel | yes | yes |
| In-memory backend (tests) | yes (`Lab`) | yes (`memory://`, `Lab`) |
| `Catalog`, remote control of the servers | yes (Redis) | yes (Redis) |
| Observations, Console, `IntegrityCheck`, Rails | yes | **no** |
| Execution | Ractors | threads |

## Installation

```toml
[dependencies]
solid-jobs = "0.4"
serde = { version = "1", features = ["derive"] }
```

- For Redis: a Redis server, Ruby 3.2 or later, and `gem install solid-redis` (**2.0** or later).
- For SolidEngine: a SolidEngine server. Neither Redis nor Ruby is needed then.

## Defining a task

```rust
use serde::{Deserialize, Serialize};
use solid_jobs::{Context, RetryDecision, Task, TaskError, TaskOptions};

#[derive(Serialize, Deserialize)]
struct SendEmail { to: String }

impl Task for SendEmail {
    const NAME: &'static str = "SendEmail"; // stable: renaming it orphans queued jobs

    fn options() -> TaskOptions {
        TaskOptions::default().channel("critical").max_failures(10).priority(5)
    }

    fn execute_task(self, ctx: &Context) -> Result<(), TaskError> {
        if ctx.interrupted() { return Err("shutdown requested".into()); }
        Ok(())
    }

    fn retry_delay(failure_count: u32, _e: &TaskError, _env: &solid_jobs::Envelope) -> Option<RetryDecision> {
        (failure_count == 1).then_some(RetryDecision::Delay(5.0)) // Drop / Archive also possible
    }

    fn after_final_failure(_env: &solid_jobs::Envelope, _e: &TaskError) { /* alert */ }
}
```

## Publishing

```rust
let client = solid_jobs::Client::connect(solid_jobs::Config::new("redis://127.0.0.1:6379/0"))?;
SendEmail { to: "a@b.c".into() }.enqueue(&client)?;
SendEmail { to: "a@b.c".into() }.enqueue_after(&client, std::time::Duration::from_secs(60))?;
```

Resolved options: `Config` defaults < `Task::options()` < `SubmitOptions` (via `with_options`).

With Redis, a program in another language can publish the job or run it, if its task has the same name: `NAME` is the name of the
class for Ruby and Node.js, and `module.Class` for Python. There, `execute_task` gets one argument, with the fields of the struct.

## Running

```rust
let registry = solid_jobs::Registry::new().register::<SendEmail>();
let conductor = solid_jobs::Conductor::start(client, registry)?;
// ...
conductor.stop(); // graceful shutdown, waits up to `shutdown_timeout`
```

Or via the CLI, with your tasks compiled into your binary (see `examples/worker.rs`):

```
SOLID_JOBS_URL=redis://127.0.0.1:6379/0 cargo run --example worker -- \
  --concurrency 8 --channel critical,5 --channel default --channel-order weighted
```

Options: `--url`, `--concurrency`, `--channel name[,weight]`, `--channel-order weighted|priority|shuffle`,
`--lease-ms`, `--shutdown-timeout`, `--auth-token` (env `SOLID_JOBS_URL`, `SOLID_JOBS_AUTH_TOKEN`), and for two backends
`--backend redis|solid_engine`, `--redis-url`, `--engine-url`, `--channel-backend channel=name` (env `REDIS_URL`,
`SOLID_ENGINE_URL`).

| Signal | |
|---|---|
| `SIGTERM`, `SIGINT`, `SIGHUP` | graceful shutdown. A second one changes nothing: `foreman`, for instance, sends two for one Ctrl-C |
| `SIGTSTP` | takes no more jobs, and ends those that run |
| `SIGTTIN` (on macOS also Ctrl-T) | prints the counters, and the jobs from Redis that run |

Exit status: 0, or 1 if a job did not end in time or if the server could not start, or 2 for a wrong option.
`cli::run_with(config, arguments, registry)` starts from a configuration of your own: interceptors, subscribers, backends.

## Redis or SolidEngine

Your tasks do not change: the address says where the jobs are.

| `Config::new(…)` | |
|---|---|
| `redis://[user:password@]host[:port][/database]`, `rediss://…`, `redis+unix:///path.sock[?db=1]` | Redis |
| `unix:///path.sock`, `tcp://host:port` (with `auth_token`) | SolidEngine |
| `memory://` | this process, for tests |

Both can work side by side, **channel by channel**, for instance to move from one to the other:

```rust
let config = Config::new("redis://127.0.0.1:6379/0")
    .channels([("critical", 3), ("default", 1), ("bulk", 1)])
    .backend("engine", "unix:///var/run/solidengine.sock")
    .channel_backend("default", "engine")
    .channel_backend("bulk", "engine"); // `critical` stays in Redis
```

```
worker --redis-url redis://127.0.0.1:6379/0 --engine-url unix:///var/run/solidengine.sock \
  --channel critical,3 --channel default --channel bulk \
  --channel-backend default=solid_engine --channel-backend bulk=solid_engine
```

The server then starts `concurrency` workers for Redis and `concurrency` workers for SolidEngine.

A program can also publish to another Redis (`.backend("reports", "redis://…")`), but a server only reads one. If its channels are
in two of them, it does not start, and says why, instead of letting the jobs of the other one wait for ever.

| | Redis | SolidEngine |
|---|---|---|
| At least once, retries, planned jobs | yes | yes |
| Recovery after a crash | 10 to 25 s on the same host, about a minute otherwise | at the end of the lease, 30 s by default |
| Limit of the crashes | `max_crashes`, only for the job that ends its server | `max_failures + 1` attempts, crashes and failures together |
| A job id that exists already is not queued again | no | yes |
| `get_job`, `cancel`, `stats` | no, see `Catalog` | yes |
| `Catalog`: discarded jobs, counters, servers | yes | no: the engine keeps its dead jobs itself |
| `priority`, `lease_ms`, `prefetch`, `idle_sleep` | no effect | yes |
| Durability | as Redis is configured | as the engine is started: `memory`, `balanced` or `strict` |

**Another backend for a channel does not move its jobs.** Let a server empty the old one, then change the programs that publish,
then the servers. Planned and failed jobs stay in Redis: when one of them is due and its channel has moved away, the scheduler holds
it (event `job.promotion_blocked`, and a warning once per minute). `requeue` publishes it in the new place:

```rust
for job in client.catalog()?.held()? {
    job.requeue()?;
}
```

## Configuration

`Config::new(url)`: `concurrency` (5), `shutdown_timeout` (25 s), `channels`, `channel_order`, `retry_delays(base, max)`
(15 s / 3600 s), `backend(name, address)`, `channel_backend(channel, name)`, `use_publish_interceptor`,
`use_execute_interceptor`, `subscribe`, `logger` (receives the messages about Redis and about a part of the server that has failed,
instead of the error output).

Only for Redis: `ruby_command` (the Ruby that has the gem, for instance `["bundle", "exec", "ruby"]`; by default the environment
variable `SOLID_JOBS_RUBY`, or `ruby`), `poll_interval` (5 s: how often a server looks for due jobs), `reliable_fetch` (true),
`max_crashes` (3, or `None`: see [When a task ends its server each time](#when-a-task-ends-its-server-each-time)),
`discarded(limit, retention)` (10,000 jobs, 180 days).

Only for SolidEngine: `auth_token`, `lease_ms` (30,000), `request_timeout`, `idle_sleep`, `channel_id(name, id)`,
`prefetch(n)` (1 by default: one job per round trip, strict channel order; 100 recommended for throughput).

With `prefetch(n)`, the conductor keeps a **shared reserve** of `n × concurrency` jobs claimed at once
(`ClaimBatch`); the first free worker takes the next one, so a slow job does not hold back those behind it. ACKs
are grouped per worker (`AckBatch`). Trade-off: a higher-priority job that arrives in the meantime runs after those in
the reserve. The heartbeat extends all jobs in the reserve and those in progress; on shutdown, those that have not started
are returned immediately. A grouped ACK never waits more than 100 ms or more than `lease_ms / 10`. With an older engine without batch requests, the client automatically
falls back to one job per request.

## Delivery semantics

- **At least once**, never exactly once. Tasks must be idempotent.
- Failures: at most `max_failures` retries (or a `retry_within` window in seconds), capped exponential backoff
  with jitter.
- A panic in a task, or in an interceptor around it, is an ordinary failure; the worker keeps going. After one in `retry_delay`,
  the job gets the default delay. This needs `panic = "unwind"`, the default: with `panic = "abort"`, any panic ends the process.

With SolidEngine:

- A claimed job whose worker disappears is redelivered when the lease expires. The lease is extended every `lease_ms / 3` while the
  task is running.
- **Fencing**: an ack/nack for a stale claim is rejected by the engine and ignored (logged) by the worker.
- An unknown task, or one with invalid arguments, goes straight to `dead`.
- The engine channel is `crc32(name) % 65535 + 1`, unless set with `channel_id`.

With Redis:

- The keys (`solid_jobs:*`) and the scripts are those of the other languages. A job stays in the list of its worker until it is
  finished, and only the worker that holds it can finish it.
- An unknown task, or one with invalid arguments, is tried again like any failure: a server of another version or of another
  language may know it.
- A finished job does not run again because Redis is away: its worker repeats the acknowledgement until Redis accepts it, and takes
  no other job meanwhile.
- **What is no job** (truncated JSON, no `id`...) is set aside byte for byte, and does not hold up the others. See
  `Catalog::quarantined`.

### When a server disappears (Redis)

Each server beats every 5 seconds, and Redis forgets a beat after 60. The scheduler of each server watches how long the others have
been silent. It gives the jobs of a server back to their channels when this server

- has been silent for 60 seconds,
- or for 15 seconds, and its process is no longer on this host.

After a crash, the jobs thus come back within 10 to 25 seconds if another server runs on the same host, and within about a minute
otherwise. A normal stop does not wait: the server gives its jobs back itself. Only Redis measures the silence: the clocks of the
hosts do not matter. And no server judges the others before its own beats have reached Redis for 15 seconds.

Silence is no proof. A server that still lives is taken for dead, and its jobs run twice, if it alone cannot reach Redis for more
than a minute, if its machine sleeps that long, or if it is silent for 15 seconds and shares its host name with another container.
Give each container its own host name, as Docker and Kubernetes do.

### When the reply of Redis is lost

A write whose reply never came is not sent again behind your back: Redis may have run it. `enqueue` then returns an error with
`outcome_unknown()`: **the job may be stored**, and it may run twice if you publish it again. If `outcome_unknown()` is false, it is
not stored.

```rust
if let Err(error) = task.enqueue(&client) {
    if error.outcome_unknown() { /* check, or publish again if the job may run twice */ }
}
```

`enqueue_many` publishes in batches: an error concerns the jobs of its batch.

### Stop

All workers stop at once and share `shutdown_timeout`. The jobs that still run then see `ctx.interrupted()`, and have half a second
to return. With Redis, one that returns an error goes back to its channel, and this counts as no failure. Rust cannot end a thread:
if a job goes on, `stop()` returns false, and another server gives the job back once this process has ended.

The sidecar ignores the signals and ends with its program: systemd, Heroku and Ctrl-C send them to all processes at once, and the
last jobs could not be acknowledged otherwise.

### When a part of the server fails

A server has workers, a heartbeat for each backend, a scheduler for Redis, and with `prefetch` a thread that acknowledges. Each one
works until the stop. If one ends before, it has met a defect. It starts again after a second, and the others go on meanwhile:

- An error `has ended by itself` in the log names this part, the reason and the job in progress. It goes to `Config::logger`, or to
  the error output.
- The event `worker.degraded` says the same: `component` (for instance `worker 0`, `worker solid_engine:0` or `scheduler`),
  `error_message` and the job.
- The job in progress runs again: with Redis it goes back to its channel before its worker starts again, with SolidEngine at the end of
  its lease.

### When a task ends its server each time

A task can call `std::process::exit`, overflow its stack or take all the memory. With `panic = "abort"`, any panic does the same. Its
server ends, another one takes the job back, and it happens again. Up to 0.3.0, nothing limited this in Redis, and a long job that
ran next to it could never end. Since 0.4.0, a job comes back `max_crashes` times, 3 by default. After one crash more, it goes to the
discarded jobs:

```rust
let config = Config::new("redis://127.0.0.1:6379/0").max_crashes(3); // None: it comes back each time, as up to 0.3.0

if let Some(job) = client.catalog()?.discarded().find("7ec33ed5-1b77-4bde-8960-bd77231f10ef")? {
    println!("{}", job.error().unwrap_or_default()); // its server has ended 4 times while it was running
    job.requeue()?; // its crashes are forgotten
}
```

**A crash is the end of a server, or of one of its workers, while it was running the job.** The one that takes the job back counts it,
in the same script that moves the job:

- The crashes of a job are in `solid_jobs:crashes:<id>`, one field for each claim. A call that is sent again, or two servers that take
  back the same job, count one crash. A restart of all the servers changes nothing.
- Redis forgets them 72 hours after the last one, and when the job is discarded.
- The limit is the one of the server that ran the job.

**A job is only discarded if it was running alone at its last crash.** Redis does not know which of the jobs in progress has ended the
server. Once a job has reached the limit, and others were running at one of its crashes, it runs alone the next time:

- The server that finds it takes no other job, gives those that it already runs 60 seconds to end, then runs it. The log says
  `lets job … run alone`.
- If it ends well, that was all. If its server ends, it is discarded.
- After 60 seconds, the other workers go on. If the server ends later than that, next to other jobs, nothing is decided, and the job is
  alone for twice as long the next time, up to 68 hours.
- Two such jobs never run together on a server: the second one goes behind the others of its channel. The other servers go on as usual.

So the jobs that ran next to the guilty one are not discarded with it. They run alone once, and end.

**What is not counted**

| What has happened | What becomes of the job |
|---|---|
| The server was told to stop, then its process was killed before the job had ended | It comes back. The server had marked its claims (`stopping`) |
| A worker has failed by itself, and the server goes on | Only its own job counts, as if it had been alone |
| The server was cut off from Redis or suspended, and goes on | The crash counts when another server takes the job back. Once this server ends its run, it withdraws the crash |
| The job was only reserved, behind another one (`--prefetch` of Node.js) | It comes back |

**What Redis cannot tell from a crash of the job.** These count for the jobs in progress. A job of which this is the last crash, and
which was alone, is discarded by mistake. Its data are kept: publish it again.

| What has happened | Remark |
|---|---|
| The host is lost, somebody sends `SIGKILL`, or the system ends the server because another process takes the memory | A long job needs four of them within 72 hours of each other |
| A server ends again and again for a reason of its own, for example a faulty release | Repair it, then publish the jobs again. `max_crashes(None)` avoids it, but then nothing is counted at all |
| An earlier job has left a thread or memory behind, and this ends the server | The jobs in progress pay for it |
| The job had just ended: its acknowledgement goes with the next reservation | It counts as running, and runs a second time |
| The server was told to stop while Redis did not answer | It cannot mark its claims. The log says `could not tell Redis that this server stops` |
| The server has taken the job in the very moment of the stop | The mark can come too early |
| The server is cut off from Redis for more than 60 seconds while it runs, alone, a job that has already reached the limit | The job is discarded although it goes on. Its acknowledgement is then refused, and logged |
| Redis starts again on an old copy | The crashes since then are forgotten, like everything else |

**What is kept.** The job is in `Catalog::discarded` as it was published, with `exception_type` (`SolidJobs::TooManyCrashes`),
`exception_message` and `crash_count`. `requeue` publishes it again, and its count starts at zero. An error in the log names it.
`after_final_failure` is not called: the code of the application may be what ends the servers.

**The events.** `job.crashed` comes for each crash, with `crashes`, `max_crashes`, `jobs_in_progress` (how many jobs may have been the
cause) and `abandoned`. `node_id` is the server that has ended, `reservation_id` and `attempt` are those of the claim. Then comes
`job.recovered`, or `job.dead` with `error_class` and `error_message`.

**With SolidEngine**, the engine counts, and differently. Each claim is an attempt, whether it ends with a failure or with a crash, and a
job is dead after `max_failures + 1` attempts, 26 by default. The engine does not know which job was the cause: a crash costs an attempt
to all the jobs that the server had claimed, with `prefetch(n)` also to those in its reserve. With `max_failures = 0`, the first crash
ends them all. It emits no `job.dead` in these cases. On a server that also runs jobs of SolidEngine, one of these may have ended it: a
job in Redis needs seven crashes more to be discarded.

**Several versions at the same time.** They understand each other, also from one language to the other. Older servers count nothing and
let no job run alone, so the limit only has its full effect once all servers are up to date. And when an old server takes back a part of
the jobs of a new one that has crashed, the others look as if they had been alone.

**Permissions in Redis.** If the Redis user of the server is restricted (ACL), allow it the keys `solid_jobs:crashes:*`. Without them, the
jobs come back without a limit, and the log says so. If its commands are allowed one by one, it also needs `HGETALL`, `HLEN`, `HVALS`,
`HEXISTS` and `PEXPIRE`: without them, the jobs of crashed servers do not come back.

## Catalog

`client.catalog()` shows the jobs in Redis, whichever language has published them:

```rust
let catalog = client.catalog()?;
println!("{:?}", catalog.counters()?);
for job in catalog.discarded().jobs()? {
    println!("{} {}: {}", job.id(), job.task(), job.error().unwrap_or_default());
    job.requeue()?;
}
for entry in catalog.quarantined()? {
    println!("{}: {:?}", entry.reason(), entry.raw()); // then `entry.requeue(&corrected)` or `entry.delete()`
}
catalog.channel("bulk").pause()?;
for node in catalog.nodes()? {
    node.shutdown()?; // or `pause`; `running` lists its jobs
}
```

## Events

`job.enqueued`, `job.reserved`, `job.started`, `job.completed`, `job.failed`, `job.retry_scheduled`,
`job.acknowledged`, `job.dead` via `Config::subscribe`. Task arguments never appear in them.
With Redis also `job.journaled`, `job.crashed`, `job.recovered`, `job.quarantined` and `job.promotion_blocked`.
`job.crashed`: see [When a task ends its server each time](#when-a-task-ends-its-server-each-time).
`worker.degraded`: see [When a part of the server fails](#when-a-part-of-the-server-fails).

## Tests

`Lab::new(Config::new("memory://"), registry)` captures publications and runs jobs synchronously
(`captured`, `execute_next`, `drain`).

The tests of this crate need `redis-server`, and a Ruby with the gem `solid-redis`. Each one starts a Redis of its own:

```
gem install solid-redis && cargo test
```

## Benchmark: solid-jobs (SolidEngine) vs apalis-redis

Bench: `../benchmark_solid_jobs_rust_solid_engine_vs_apalis-redis` (same methodology as
`../benchmark_sidekiq_solid-jobs`). Queue pre-filled with 1,000 jobs, fresh worker process per measurement,
median of 6 repetitions (system order alternated), concurrency 1/2/4/8, latencies sampled on 1 job
in 4, CPU and peak RSS of the worker process (`getrusage`). Workloads: `cpu` (loop of 100,000 iterations),
`io` (5 ms), `mixed`, `noop`. macOS (re-run on 2026-12-09 on SolidEngine `fa2f6a0`), 12 logical CPUs, servers on loopback. **64 measurements, 0 errors.**

```
cd ../benchmark_solid_jobs_rust_solid_engine_vs_apalis-redis && cargo build --release
./target/release/benchmark_solid_jobs_rust_solid_engine_vs_apalis-redis \
  --engine-bin ../solid-engine/target/release/solid-engine-server --redis-bin $(which redis-server)
```

Systems: `apalis-redis` (default settings: batches of 10, results and events written), `apalis-redis-tuned`
(batches of 100, no results or events), `solid-jobs` on SolidEngine with `memory` and `balanced` durability.
Throughput in jobs/s (ratio to default `apalis-redis`):

| Workload | Workers | apalis-redis | apalis tuned | solid-jobs memory | solid-jobs balanced |
|---|---:|---:|---:|---:|---:|
| noop | 1 | 23,293 | 46,089 (1.98x) | 15,237 (0.65x) | 422 (0.02x) |
| noop | 4 | 27,622 | 67,771 (2.45x) | 35,815 (1.30x) | 1,554 (0.06x) |
| noop | 8 | 27,777 | 70,716 (2.55x) | 53,565 (1.93x) | 3,099 (0.11x) |
| cpu | 1 | 7,535 | 8,437 (1.12x) | 6,262 (0.83x) | 421 (0.06x) |
| cpu | 4 | 16,304 | 24,281 (1.49x) | 18,807 (1.15x) | 1,540 (0.09x) |
| cpu | 8 | 19,953 | 34,956 (1.75x) | 36,641 (1.84x) | 3,172 (0.16x) |
| io | 1 | 150 | 149 (0.99x) | 158 (1.05x) | 118 (0.79x) |
| io | 8 | 1,203 | 1,185 (0.98x) | 1,281 (1.06x) | 1,081 (0.90x) |
| mixed | 1 | 289 | 293 (1.01x) | 291 (1.01x) | 158 (0.55x) |
| mixed | 8 | 2,392 | 2,373 (0.99x) | 2,477 (1.04x) | 1,676 (0.70x) |

On macOS, `balanced` collapses with the current SolidEngine (durable claims before the response, AD-4): the wait for
durability dominates, which is not representative of Linux (next table).

### Linux (Docker, arm64, 12 CPUs, same parameters)

Same bench compiled and run in a `rust:latest` container (Redis from the Debian package), on 2026-12-09. Docker Desktop
goes through a VM: this is not native Linux. Full report: `results/linux/report-docker.md.{md,csv}`.

| Workload | Workers | apalis-redis | apalis tuned | solid-jobs memory | solid-jobs balanced |
|---|---:|---:|---:|---:|---:|
| noop | 1 | 11,299 | 20,990 (1.86x) | 7,385 (0.65x) | 2,174 (0.19x) |
| noop | 4 | 15,967 | 42,962 (2.69x) | 19,240 (1.20x) | 7,255 (0.45x) |
| noop | 8 | 17,133 | 53,868 (3.14x) | 34,340 (2.00x) | 10,382 (0.61x) |
| cpu | 1 | 5,876 | 6,960 (1.18x) | 4,336 (0.74x) | 1,958 (0.33x) |
| cpu | 4 | 11,896 | 20,972 (1.76x) | 13,556 (1.14x) | 6,620 (0.56x) |
| cpu | 8 | 13,956 | 31,569 (2.26x) | 28,912 (2.07x) | 11,302 (0.81x) |
| io | 1 | 139 | 138 (0.99x) | 155 (1.12x) | 131 (0.94x) |
| io | 8 | 1,134 | 1,099 (0.97x) | 1,369 (1.21x) | 1,397 (1.23x) |
| mixed | 1 | 272 | 276 (1.01x) | 289 (1.06x) | 239 (0.88x) |
| mixed | 8 | 2,345 | 2,264 (0.97x) | 2,763 (1.18x) | 2,718 (1.16x) |

Linux reading: `balanced` is 3 to 4 times faster than on macOS (cpu at 8 workers: 11,302 vs 3,172 jobs/s) and
overtakes default apalis in io and mixed, but remains behind in cpu and noop. `memory` is ahead of default apalis
from 4 workers (≈ 2x at 8 workers in cpu and noop) and ahead in io/mixed (+6% to +21%), but behind tuned apalis in noop
(34k vs 54k at 8 workers) and at 1 worker.

Sequential publishing (jobs/s): solid-jobs 29,000–32,000 (noop/cpu) vs ≈ 19,500 for apalis-redis, i.e. ≈ 1.5x.
Worker process memory: 7 MiB (solid-jobs) vs 8 MiB (apalis), with no measurable marginal RSS per worker.

Reading:
- **Against default apalis-redis** (`memory`), solid-jobs is behind at 1 worker (−17% to −35% in noop/cpu), then ahead from
  4 workers: +30% to +93% in noop, +15% to +84% in cpu. In `io` and `mixed` (jobs dominated by waiting), the gap
  is 1% to 6% in favor of solid-jobs. `balanced` is not competitive on macOS.
- **Against tuned apalis-redis, without prefetch** (`prefetch` = 1, one job per round trip), solid-jobs stays behind as soon as there is work to push through: 1.9x to 2.5x in noop at 4 and 8 workers; at 8 workers in cpu, parity (36,641 vs 34,956). In `io` and `mixed`, a tie (within 1–2%). The table above is measured with `prefetch(1)`.
- solid-jobs throughput rises with workers (noop: 15 → 54k jobs/s) while default apalis stagnates
  around 23–28k (scaling efficiency 15% at 8 workers vs 34% for solid-jobs).
- **CPU cost**: at 8 workers in noop, solid-jobs consumes 0.05 CPU-s/1,000 jobs (≈ 2 cores) vs 0.019 for apalis;
  workers are threads that poll the engine (`idle_sleep` 1 ms in this bench), whereas apalis is asynchronous.
  In cpu, the per-job cost is comparable (0.12–0.16 vs 0.12–0.13).
- Identical execution latency in cpu (≈ 0.10 ms). In io, it is 6.26 ms vs 6.8 ms (`sleep` granularity on macOS,
  `std::thread::sleep` vs `tokio::time::sleep`).

### With `prefetch` (SolidEngine ≥ 1.2, `memory`, 8 workers, `BENCH_PREFETCH=n`)

The bottleneck in the previous table was the client: 2 round trips per job. Isolated with a local in-memory queue (no
engine, noop: 59k jobs/s, cpu: 49k) then with SolidEngine (noop: 37k, cpu: 27k). With batched claiming and ACKs:

| Workload (8 workers) | prefetch 1 | p10, private reserve | p100, private reserve | p10, shared reserve | **p100, shared reserve** | apalis tuned |
|---|---:|---:|---:|---:|---:|---:|
| noop | 40,673 | 143,963 | 279,496 | 75,608 | **235,329** | 69,743 |
| cpu | 27,236 | 50,818 | 47,077 | 42,011 | **63,037** | 35,190 |
| io | 1,272 | 1,257 | 922 | 1,292 | **1,303** | 1,202 |
| mixed | 2,462 | 2,460 | 1,695 | 2,531 | **2,555** | 2,417 |

- **Private reserves (one per worker)**: prefetch 100 degraded io and mixed (−27% and −31%): a worker kept its
  100 jobs while the others were idle (head-of-line blocking, only 1,000 jobs).
- **Shared reserve, `prefetch(100)`**: io and mixed are fixed (tie with apalis, ±8%), cpu rises to 63k
  (×1.8 tuned apalis), noop to 235k (×3.4), at the cost of −16% in noop compared to the private reserve (lock contention).
- **Shared reserve, `prefetch(10)`**: too small for 8 workers (80 jobs, all wait for the refill); prefer 100.
- Guarantees unchanged: each ACK in the batch is verified by its fencing token, the heartbeat also extends prefetched jobs.
- Not measured with the shared reserve: 1, 2 and 4 workers. Reports: `results/prefetch/` and `results/shared/` in the bench folder.

### 100,000 jobs, concurrent producer with bounded backlog (SolidEngine ≥ 1.2, `prefetch(100)`)

The producer (4 tasks, batches of 100) runs during consumption; the backlog is bounded by `BENCH_STREAM`.
Command: `BENCH_STREAM=<backlog> BENCH_PRODUCERS=4 BENCH_BATCH=100 BENCH_PREFETCH=100 ./target/release/benchmark_solid_jobs_rust_solid_engine_vs_apalis-redis --targets apalis-redis-tuned,solid-jobs-memory --workloads noop,cpu --concurrency 1,4,8 --jobs 100000 --repeats 3`.

Publishing only (`--produce-only`, batches of 200, jobs/s): apalis 188k / 227k / 220k vs solid-jobs 391k / 1.17M / 1.42M (1 / 4 / 8 producers; solid-jobs without `PublishBatch`: 88k at 8 producers).

noop, jobs/s by backlog (4 workers): apalis 50,773 (500), 26,571 (2,000), 10,887 (7,000); beyond about 8,000, `worker.run()` stops with `too many results to unpack`. The cost of apalis-redis 1.0.0's Lua polling therefore grows with the backlog (a limit of this version, not of Redis). Comparison at low backlog:

| noop | Workers | apalis tuned | solid-jobs | Gap |
|---|---|---|---|---|
| backlog 200 | 1 / 4 / 8 | 46,478 / 61,261 / 62,154 | 143,499 / 155,443 / 155,692 | ×2.5 to ×3.1 |
| backlog 500 | 1 / 4 / 8 | 37,698 / 48,904 / 49,644 | 264,214 / 315,514 / 301,606 | ×6.1 to ×7.0 |

cpu, backlog 5,000, 8 workers: apalis 12,033 vs solid-jobs 74,200 (×6.2); at 1 and 4 workers: ×1.7 and ×3.7. This backlog disadvantages apalis; the gap depends on the backlog, do not quote it as a general multiplier. At backlog 200, solid-jobs is limited by feeding (≈ 155k).

Caveats:
- The bench measures the worker process alone; the server's CPU and memory (Redis or SolidEngine) are **not** included.
- Redis without persistence, against SolidEngine `memory` and `balanced` (deferred fsync): neither is durable.
  `strict` is not measured.
- 1,000 jobs per measurement (100,000 for the concurrent producer section), one machine; macOS and Linux under Docker (VM) give very different results in `balanced`: do not extrapolate between the two, or to native Linux.
- The `cpu` workload of 100,000 iterations lasts ≈ 0.1 ms in Rust (7 ms in Ruby): it mainly measures the cost of the queue, not computation.
- Different execution models (blocking threads vs async tasks); default apalis has more guarantees
  (persisted results, events) than its tuned variant.
- Full reports (p50/p95/p99 latencies, CPU, RSS): `../benchmark_solid_jobs_rust_solid_engine_vs_apalis-redis/results/report.{md,csv}`.

## License

LGPL-3.0-or-later.
