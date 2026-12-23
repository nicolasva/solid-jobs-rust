# solid-jobs (Rust)

Background jobs in Rust on top of [SolidEngine](../solid-engine): typed tasks, retries with backoff,
lease-based delivery with fencing, interceptors and lifecycle events.
It is the Rust equivalent of the Ruby gem [`solid-jobs`](../solid-jobs), with the same envelope format.

## Scope

| | Ruby `solid-jobs` | `solid-jobs` Rust |
|---|---|---|
| SolidEngine backend (unix / tcp) | yes | yes |
| In-memory backend (tests) | yes (`Lab`) | yes (`memory://`, `Lab`) |
| Redis backend | yes | **no** (out of scope) |
| Node control, Catalog, Observations, Console | yes (Redis) | **no** |
| Execution | Ractors | threads (one per worker) |

## Installation

```toml
[dependencies]
solid-jobs = "0.1"
serde = { version = "1", features = ["derive"] }
```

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
let client = solid_jobs::Client::connect(solid_jobs::Config::new("unix:///tmp/solid.sock"))?;
SendEmail { to: "a@b.c".into() }.enqueue(&client)?;
SendEmail { to: "a@b.c".into() }.enqueue_after(&client, std::time::Duration::from_secs(60))?;
```

Resolved options: `Config` defaults < `Task::options()` < `SubmitOptions` (via `with_options`).

## Running

```rust
let registry = solid_jobs::Registry::new().register::<SendEmail>();
let conductor = solid_jobs::Conductor::start(client, registry)?;
// ...
conductor.stop(); // graceful shutdown, waits up to `shutdown_timeout`
```

Or via the CLI, with your tasks compiled into your binary (see `examples/worker.rs`):

```
SOLID_JOBS_URL=unix:///tmp/solid.sock cargo run --example worker -- \
  --concurrency 8 --channel critical,5 --channel default --channel-order weighted
```

Options: `--url`, `--concurrency`, `--channel name[,weight]`, `--channel-order weighted|priority|shuffle`,
`--lease-ms`, `--shutdown-timeout`, `--auth-token` (env `SOLID_JOBS_URL`, `SOLID_JOBS_AUTH_TOKEN`).

## Configuration

`Config::new(url)`: `concurrency` (5), `shutdown_timeout` (25 s), `lease_ms` (30,000), `channels`,
`channel_order`, `retry_delays(base, max)` (15 s / 3600 s), `request_timeout`, `idle_sleep`,
`channel_id(name, id)`, `use_publish_interceptor`, `use_execute_interceptor`, `subscribe`,
`prefetch(n)` (1 by default: one job per round trip, strict channel order; 100 recommended for throughput).

With `prefetch(n)`, the conductor keeps a **shared reserve** of `n × concurrency` jobs claimed at once
(`ClaimBatch`); the first free worker takes the next one, so a slow job does not hold back those behind it. ACKs
are grouped per worker (`AckBatch`). Trade-off: a higher-priority job that arrives in the meantime runs after those in
the reserve. The heartbeat extends all jobs in the reserve and those in progress; on shutdown, those that have not started
are returned immediately. A grouped ACK never waits more than 100 ms or more than `lease_ms / 10`. With an older engine without batch requests, the client automatically
falls back to one job per request.

URL: `unix:///path.sock`, `tcp://host:port` (with `auth_token`) or `memory://`.

## Delivery semantics

- **At least once**: a claimed job whose worker disappears is redelivered when the lease expires.
  Tasks must be idempotent.
- The lease is extended every `lease_ms / 3` while the task is running.
- **Fencing**: an ack/nack for a stale claim is rejected by the engine and ignored (logged) by the worker.
- Failures: at most `max_failures` retries (or a `retry_within` window in seconds), capped exponential backoff
  with jitter. An unknown task, or one with invalid arguments, goes straight to `dead`.
- A panic in a task is an ordinary failure; the worker keeps going.
- The engine channel is `crc32(name) % 65535 + 1`, unless set with `channel_id`.

## Events

`job.enqueued`, `job.reserved`, `job.started`, `job.completed`, `job.failed`, `job.retry_scheduled`,
`job.acknowledged`, `job.dead` via `Config::subscribe`. Task arguments never appear in them.

## Tests

`Lab::new(Config::new("memory://"), registry)` captures publications and runs jobs synchronously
(`captured`, `execute_next`, `drain`).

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
