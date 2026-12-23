# Configuration reference

Configuration exposed by the `messaging` workspace: compile-time Cargo
features, runtime Rust configuration types with their defaults and validation,
provider operational requirements, and test-only environment variables. The
libraries read no environment variables of their own; application hosts
construct the types below.

All values here are taken from the manifests and source in this repository.

## Compile-time features

No crate enables default features (`default = []`). Provider backends are
opt-in and compile independently and in combination.

`axvora-jobs` ([../../crates/axvora-jobs/Cargo.toml](../../crates/axvora-jobs/Cargo.toml)):

| Feature | Effect |
|---|---|
| `sqlite` | Enables `sqlx` with the SQLite driver and the SQLite job queue |
| `postgres` | Enables `sqlx` with the PostgreSQL driver and the PostgreSQL job queue |
| `mysql` | Enables `sqlx` with the MySQL driver plus `sqlx/mysql-rsa`, and the MySQL job queue |

`axvora-messaging` ([../../crates/axvora-messaging/Cargo.toml](../../crates/axvora-messaging/Cargo.toml)):

| Feature | Effect |
|---|---|
| `sqlite` | Enables `sqlx` with the SQLite driver and the SQLite outbox/inbox/dead-letter store |
| `postgres` | Enables `sqlx` with the PostgreSQL driver and the PostgreSQL store |
| `mysql` | Enables `sqlx` with the MySQL driver plus `sqlx/mysql-rsa`, and the MySQL store |
| `redis` | Enables the `redis` dependency and the `redis_streams` module |

`axvora-tenancy` (`TenantId`) is a git dependency on the `identity` repository,
pinned by revision in [../../Cargo.toml](../../Cargo.toml).

## Runtime configuration types

### `WorkerConfig` (worker identity and bounds)

Defaults from `WorkerConfig::default` in
[../../crates/axvora-jobs/src/worker.rs](../../crates/axvora-jobs/src/worker.rs):

| Field | Default | Meaning |
|---|---|---|
| `worker_id` | `worker-<random UUID>` | Identity recorded on claims |
| `concurrency` | `4` | Maximum jobs claimed per batch, bounding concurrent handler work |
| `lease` | 60 seconds | Claim lease; expired leases are reclaimable |
| `poll_interval` | 1 second | Idle wait between passes |
| `failure_observer` | `None` | Optional `JobFailureObserver`, notified after a failure is recorded |
| `middleware` | empty | Ordered `JobMiddleware` chain around every handler |

`lease` must be non-zero; a zero lease is rejected with `JobError::InvalidLease`.

### `RelayConfig` (outbox retry and dead-letter policy)

Defaults from `RelayConfig::default` in
[../../crates/axvora-messaging/src/lib.rs](../../crates/axvora-messaging/src/lib.rs):

| Field | Default | Meaning |
|---|---|---|
| `batch` | `32` | Pending messages read per relay pass |
| `max_attempts` | `8` | Attempts after which a message is dead-lettered |
| `base_backoff` | 2 seconds | Base delay for exponential backoff |
| `max_backoff` | 300 seconds | Backoff ceiling |

Retries use exponential backoff with full jitter, so the actual delay is a
random duration up to the computed ceiling.

### `RetryPolicy` (queue retry backoff)

Defaults from `RetryPolicy::default` in
[../../crates/axvora-jobs/src/model.rs](../../crates/axvora-jobs/src/model.rs):

| Field | Default |
|---|---|
| `base` | 5 seconds |
| `max` | 1 hour |

`delay(attempt)` returns zero for attempt `0`, otherwise `base * 2^(attempt-1)`
capped at `max`.

### `Job` defaults

From `Job::new`:

| Field | Default | Notes |
|---|---|---|
| `max_attempts` | `5` | `with_max_attempts` clamps to at least 1 |
| `priority` | `0` | `u8` range `0..=255`; higher values are claimed first |
| `state` | `Pending` | Lifecycle: `Pending`, `Running`, `Succeeded`, `Failed`, `Cancelled` |
| `unique_key` | `None` | See validation below |

### `CronSchedule`

`CronSchedule::parse` accepts the five-field cron form, or six fields whose
seconds field is `0`. Expressions are evaluated in UTC. `next_after` returns the
next occurrence strictly after a timestamp.

### `ThrottledFailureObserver`

`ThrottledFailureObserver::new(inner, max_reports, window, max_keys)` throttles
failure notifications per `(kind, error)` key in a fixed window. `max_reports`,
`window`, and `max_keys` are clamped to at least 1, 1 millisecond, and 1
respectively. The limiter is in-memory and per process; a shared limiter needs
an application-provided distributed implementation.

### `RedisStreams`

`RedisStreams::connect(url)` accepts a `redis://` or `rediss://` URL and keeps a
managed connection alive. The dead-letter stream suffix defaults to `.dlq`
(`DEAD_LETTER_SUFFIX`).

## Provider operational requirements

- MySQL/MariaDB (SQL backends): identity-sensitive columns use
  `utf8mb4_0900_bin`, a binary, NO PAD collation. The server must provide it;
  installation fails if the collation is unavailable or fails the semantic
  probe. MySQL 8.4.13 and MariaDB 11.4.14 are the verified servers named in the
  module documentation. SQLx connections should use `utf8mb4` (the SQLx
  default).
- MySQL session lock timeout: set a bounded `lock_wait_timeout` on the
  application-owned pool, for example through SQLx's `after_connect` hook. DDL
  may wait on metadata locks, and cancelling the caller does not guarantee the
  server stops an already-submitted statement.
- Connection ownership: the SQL modules do not open connections. The
  application host passes a provider pool (`SqlitePool`, `PgPool`,
  `MySqlPool`) to the store or queue.
- Schema installation: call `install()` before starting workers or relays.
  Upgrade with maintenance time and disk space available; older application
  instances should be upgraded before they call `install` against a new MySQL
  schema.

## Test and conformance environment variables

Used only by the live-provider tests and the provider conformance workflow
([../../.github/workflows/provider-conformance.yml](../../.github/workflows/provider-conformance.yml)):

| Variable | Provider |
|---|---|
| `AXVORA_TEST_POSTGRES_URL` | PostgreSQL |
| `AXVORA_TEST_MYSQL_URL` | MySQL / MariaDB |
| `AXVORA_TEST_MARIADB_URL` | MariaDB-specific checks |
| `AXVORA_TEST_REDIS_URL` | Redis Streams |

These are test inputs, not library configuration. Live tests are `#[ignore]`d
and require disposable services on dynamic ports.

## Bounded limits

Enforced by source code:

| Limit | Value | Location |
|---|---|---|
| Unique key length | 1 to 128 characters, no control characters | `validate_unique_key` |
| `traceparent` | 55 characters, version `00`, non-zero trace and parent IDs, flags `00`-`03` | trace context validation |
| `tracestate` | At most 512 bytes, at most 32 members, key/value at most 256 bytes | trace context validation |
| Redis read count | Clamped to 1 to 1000 (0 returns empty) | `RedisStreams::read_new` |
| Redis reclaim count | At most 1000, at most 16 `XAUTOCLAIM` pages per call | `RedisStreams::reclaim` |
| Redis reclaim cursor TTL | 15 minutes | `redis_streams` |
| Redis dead-letter replay | Limit clamped to 1 to 1000 | `RedisStreams::replay_dead_letters` |
| Failed-job listing | Truncated to at most 10,000 | in-memory queue `failed_listing` |
| Cancellation poll | Every 100 milliseconds | worker cancellation wait |

## Validation summary

- Job and message trace context is validated on construction and on enqueue;
  invalid values yield `InvalidTraceContext`.
- Unique keys are validated on enqueue; invalid values yield
  `InvalidUniqueKey`.
- A tenant mismatch yields `TenantMismatch`; a stale claim yields `LeaseLost`.
- A stored schema version the adapter does not understand yields
  `SchemaMismatch`.
