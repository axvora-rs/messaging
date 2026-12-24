# Messaging architecture overview

This document describes the `messaging` capability as it exists in this
workspace: two library crates that provide messaging contracts, in-memory and
SQL-backed stores, a Redis Streams transport, durable job queues with a worker
and scheduler, and saga orchestration. Every statement here is derived from the
manifests, module documentation, and source in this repository; defaults and
limits are collected in [../reference/configuration.md](../reference/configuration.md).

## Workspace and crates

One Cargo workspace with two members (see [../../Cargo.toml](../../Cargo.toml)):

| Crate | Role (manifest description) | Provider features |
|---|---|---|
| `axvora-jobs` | Background job contracts, durable queues, retry policy, and cron scheduling | `sqlite`, `postgres`, `mysql` |
| `axvora-messaging` | Transactional outbox and idempotent inbox contracts, plus saga and the Redis Streams adapter | `sqlite`, `postgres`, `mysql`, `redis` |

Workspace facts:

- Edition 2024, `rust-version` 1.94, license Apache-2.0, workspace package
  version `0.2.1`.
- `unsafe_code = "forbid"` and clippy `unwrap_used`/`expect_used`/`dbg_macro`
  warnings at workspace level.
- No default features. Every provider backend is opt-in and is compiled
  independently and in combination (see `AGENTS.md` and the CI feature matrix).

## Dependency and feature model

- `axvora-tenancy` supplies `TenantId`; it is a git dependency on the
  `identity` repository pinned by revision in the workspace manifest.
- `sqlx` is optional and enabled by the `sqlite`, `postgres`, or `mysql`
  features (each enables the corresponding `sqlx` driver). `mysql` also enables
  `sqlx/mysql-rsa`.
- `redis` (0.27, `tokio-comp`, `connection-manager`, `streams`) is optional and
  enabled by `axvora-messaging`'s `redis` feature.
- Other shared dependencies include `async-trait`, `jiff` (timestamps and
  durations), `serde`/`serde_json`, `sha2`, `thiserror`, `tracing`, `uuid`,
  `cronexpr` (jobs), `tokio`, `tokio-util`, and `futures-util`.

## Module map

`axvora-jobs` ([src/lib.rs](../../crates/axvora-jobs/src/lib.rs)):

| Module | Provides |
|---|---|
| `model` | `Job`, `JobState`, `JobBatchStatus`, `RetryPolicy`, `CronSchedule`, `JobError`, `should_retry` |
| `queue` | `JobQueue`, `TenantJobQueue`, `MemoryJobQueue` |
| `worker` | `JobHandler`, `JobMiddleware`, `NextJob`, `HandlerRegistry`, `ProgressReporter`, `WorkerConfig`, `WorkerStats`, `process_once`, `run_worker` |
| `scheduler` | `RecurringJob`, `Scheduler`, `run_scheduler`, `run_scheduler_with_now` |
| `failure` | `JobFailure`, `JobFailureObserver`, `ThrottledFailureObserver` |
| `sql` (feature-gated) | SQL-backed `JobQueue`/`TenantJobQueue` per dialect |

`axvora-messaging` ([src/lib.rs](../../crates/axvora-messaging/src/lib.rs)):

| Module | Provides |
|---|---|
| crate root | Outbox, inbox, dead-letter, publisher, and relay contracts and in-memory stores |
| `saga` | Saga definitions, execution, persistence model, memory store |
| `sql` (feature-gated) | SQL-backed outbox, inbox, and dead-letter `Store` per dialect |
| `redis_streams` (feature-gated) | `RedisStreams` broker adapter |

## Core contracts

Job side:

- `JobQueue` is the privileged queue contract for trusted platform workers and
  composition code. `TenantJobQueue` is the tenant-scoped contract for
  application work.
- Both traits cover enqueue, atomic claim with a lease, completion, failure,
  cancellation, progress, batch/chain enqueue, aggregate batch status, failed
  job listing, and replay. Methods a backend cannot support return
  `JobError::Unsupported` from their default implementation.
- `JobHandler` handles one job kind; `HandlerRegistry` maps kind to handler;
  `JobMiddleware` wraps every handler invocation; `ProgressReporter` is the
  progress and cancellation sink handed to a running handler.

Messaging side:

- `Outbox`/`TenantOutbox` record events for later publication; `Inbox`/
  `TenantInbox` deduplicate consumed messages; `DeadLetterQueue` parks
  exhausted messages; `Publisher` is the broker seam (`publish` plus `ack`).
- `OutboxMessage`, `InboundMessage`, and `DeadLetter` are the serialized record
  types. `PublishContext` is the envelope passed to a publisher.
- Free functions implement the flows: `flush_outbox`, `consume_once`,
  `consume_tenant_once`, and `relay_once`.

## Execution and transport model

### Job execution

1. A worker calls `JobQueue::claim(worker_id, limit, lease)`. A claim selects due
   jobs, marks them `Running`, increments `attempts`, and sets `lease_until`.
   Selection is priority-ordered (higher `priority` first), then creation time.
2. SQL-backed queues claim inside a transaction; PostgreSQL and MySQL use
   `FOR UPDATE SKIP LOCKED`, while SQLite serializes writers for the same
   guarantee. Expired leases are reclaimable, so a crashed worker does not
   strand a job.
3. `process_once` runs the claimed batch concurrently with bounded
   `WorkerConfig::concurrency`, driving every claimed job to completion even if
   one path returns a queue error.
4. Each job runs through the middleware chain to its handler. An unregistered
   kind is failed through the queue, never dropped.
5. Completion and failure use fenced operations (`complete_claim`,
   `fail_claim`) that verify the lease token; the trait default rejects an
   ID-only fallback as unsafe.
6. Cancellation is cooperative: the worker races the handler against a poll of
   `is_cancelled`, cancels a token when observed, and treats a cancellation
   during the run as a non-error outcome.
7. On failure the queue applies the retry policy. When attempts are exhausted
   the job becomes terminally `Failed`, and pending dependents of a terminally
   failed or cancelled parent are cancelled transitively (batch chains).

The scheduler is a cursor over cron schedules: each `tick` enqueues at most one
job per schedule for the latest occurrence in `(cursor, now]`, collapsing runs
missed during downtime. Each occurrence gets a deterministic unique key so
overlapping scheduler instances deduplicate through the queue's active-unique
enforcement.

### Outbox relay

`relay_once` is the durable delivery loop:

1. Read one due batch of pending messages.
2. Publish inside a traced span carrying message id, topic, tenant, attempt,
   and trace context.
3. On success: publisher `ack`, then mark published.
4. On failure: compute the next attempt from bounded exponential backoff with
   full jitter. If the attempt budget is exhausted, bury the message in the
   dead-letter queue and mark it dead-lettered; otherwise record the next
   attempt time and a redacted failure summary.

A broker outage therefore leaves messages pending rather than losing them.
`flush_outbox` is the simpler one-pass variant that marks a failed message
failed without scheduling.

### Redis Streams transport

`RedisStreams` maps one AXVORA message to one stream entry:

- Producers `XADD` to the topic stream; the `Publisher` implementation appends
  and treats `ack` as a no-op because `XADD` is already durable and consumer
  groups acknowledge deliveries.
- Consumers create a group (`XGROUP CREATE ... MKSTREAM`), read new entries with
  `XREADGROUP`, process, then `XACK`.
- Entries abandoned by a crashed consumer are reclaimed with `XAUTOCLAIM`
  after a minimum idle time, with a persisted cursor across pages.
- Entries that cannot be decoded are moved to `<topic>.dlq` and acknowledged.
- `replay_dead_letters` re-appends dead letters to their origin stream and
  deletes the replayed entries.

Message fields are `message_id`, `topic`, `payload`, and optional `tenant` and
`headers`. No Redis server is needed at compile time; runtime behavior needs a
real server, and only the encoding helpers are unit-tested without one.

### Saga execution

A saga is an ordered list of steps, each with a forward action and a
compensating action. `run_saga` runs the forward pass; the first failure
switches to compensation, which runs completed steps' compensating actions in
reverse. Progress is persisted after every transition so a restart resumes from
the last recorded step. Steps execute at least once (an action may repeat after
a crash between its side effect and the progress write), so actions must be
idempotent keyed by saga and step identifiers. `SagaStore::save` is a
compare-and-swap on the instance revision, so concurrent writers cannot both
persist. Saga APIs return `SagaError` (unknown saga, definition/payload
mismatch, conflict, or wrapped `MessagingError`); `MessagingError` itself
keeps the 0.2.0 variant set.

## Persistence model

- SQL schemas are portable across SQLite, PostgreSQL, and MySQL: identifiers are
  `VARCHAR(36)` UUIDs, timestamps are Unix milliseconds in `BIGINT`, and JSON
  payloads are `TEXT`.
- `axvora-jobs` SQL schema version is 6; `axvora-messaging` SQL schema is version
  2 on MySQL and version 1 on SQLite/PostgreSQL. MySQL uses `utf8mb4_0900_bin`
  for identity-sensitive columns, preserving case, trailing spaces, and
  distinct Unicode sequences.
- Installation is versioned: callers invoke `install()` before starting
  workers or relays. Interrupted MySQL upgrades can be resumed by calling
  `install` again.
- The SQL modules do not open connections. Callers hand a provider pool to the
  store so connection budgets stay owned by the application host.
- In-memory stores (`MemoryOutbox`, `MemoryInbox`, `MemoryDeadLetterQueue`,
  `MemoryJobQueue`, `MemorySagaStore`) serve tests and single-process hosts.
  Saga persistence in this workspace is in-memory only; `SagaStore` is the
  trait an application implements for durable saga storage.

Wire/protocol versions are separate from schema versions:
`JOBS_PROTOCOL_VERSION` (5), `MESSAGING_PROTOCOL_VERSION` (1), and
`SAGA_PROTOCOL_VERSION` (2).

## Tenant isolation

Tenancy is a first-class contract, not an optional wrapper:

- `TenantJobQueue`, `TenantOutbox`, and `TenantInbox` take an authenticated
  `TenantId` for every operation.
- Enqueue rejects a message or job whose preset owner differs from the
  authorized tenant (`TenantMismatch`).
- A missing tenant is `None` (SQL `NULL`), never an empty-string or default
  tenant. Tenant-less and tenant-scoped records are distinct scopes for
  uniqueness and reads.
- Inbox deduplication, unique keys, batch status, failed listing, replay, and
  claim/complete/fail are all tenant-scoped; other tenants' records are
  reported as invisible or unknown.

## Invariants

- Tenant isolation holds across queues, messages, jobs, retries, and
  persistence.
- Outbox/inbox operations are idempotent and transactional where the backend
  supports transaction-scoped writes; retries and queues are bounded.
- Delivery is at-least-once: handlers, saga actions, and consumers must be
  idempotent. The inbox and unique keys reduce duplicates but do not make a
  handler's side effects idempotent.
- Provider features stay opt-in and each backend compiles independently and in
  combination.
- No `unsafe` code. Credentials and message payload secrets are not logged.
- Errors keep the original cause as `#[source]` behind a bounded `operation`
  label; `Display` stays redacted.

## Boundaries and non-goals

- This repository ships libraries only: no server binary, no deployment
  responsibility, no operations documentation in this wave.
- Redis Streams is the only broker adapter present. `Publisher` is the
  extension seam, but no other broker implementation exists in this workspace.
- The SQL backends are storage for outbox, inbox, dead letters, and jobs; they
  are not a broker.
- Handlers, publishers, and saga actions are application code. The framework
  does not make their side effects idempotent.

## Sources

- [../../Cargo.toml](../../Cargo.toml) and the two crate manifests.
- [../../crates/axvora-jobs/src/lib.rs](../../crates/axvora-jobs/src/lib.rs),
  [../../crates/axvora-jobs/src/sql/mod.rs](../../crates/axvora-jobs/src/sql/mod.rs),
  [../../crates/axvora-jobs/src/queue.rs](../../crates/axvora-jobs/src/queue.rs),
  [../../crates/axvora-jobs/src/worker.rs](../../crates/axvora-jobs/src/worker.rs).
- [../../crates/axvora-messaging/src/lib.rs](../../crates/axvora-messaging/src/lib.rs),
  [../../crates/axvora-messaging/src/sql/mod.rs](../../crates/axvora-messaging/src/sql/mod.rs),
  [../../crates/axvora-messaging/src/redis_streams.rs](../../crates/axvora-messaging/src/redis_streams.rs),
  [../../crates/axvora-messaging/src/saga/mod.rs](../../crates/axvora-messaging/src/saga/mod.rs).
