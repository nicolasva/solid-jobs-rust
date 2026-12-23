# Changelog

## Unreleased

- `enqueue_many` publishes in batches (`PublishBatch`, 256 jobs / 3 MiB per request, per-job result, job-by-job fallback on an older server); requires solid-engine ≥ 1.2. No effect when publish interceptors are configured (job-by-job path).
- Early refill of the shared reserve (when ≤ 25% of the jobs remain), only one refill at a time, no looping on an empty queue.
- `Config::prefetch(n)`: batched claiming (`ClaimBatch`) and grouped ACKs (`AckBatch`), requires solid-engine ≥ 1.2 (automatic fallback otherwise).
- Reserve shared between workers (no head-of-line blocking); the heartbeat also extends prefetched jobs; on shutdown, jobs that have not started are returned.

## 0.1.0

- First release: Rust port of `solid-jobs` for the SolidEngine backend (unix/tcp) and an in-memory backend.
- Typed tasks (`Task`), `Client`, `Registry`, `Conductor` (threads), `Lab`, CLI (`cli::run`).
- Retries with capped backoff + jitter, `retry_delay` (Delay/Drop/Archive), `after_final_failure`.
- Lease extension, fencing, graceful shutdown, interceptors and `job.*` events.
