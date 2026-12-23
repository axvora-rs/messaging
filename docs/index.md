# Messaging documentation

Discovery entry point for the `messaging` capability: transactional outbox and
idempotent inbox contracts, durable job queues, scheduling, saga orchestration,
and the Redis Streams transport. Repository entry point is
[../README.md](../README.md).

## Profile

**Standard** (messaging contracts and brokers), assigned in the AXVORA
documentation migration plan from demonstrated capabilities rather than
repository size (DA-P1).

Evidenced capability triggers:

- Network communication: Redis Streams producer/consumer transport.
- Persistent state: SQL-backed outbox, inbox, jobs, and dead letters.
- Security boundary: tenant isolation across queues and messages.
- Configuration surface: Cargo features plus runtime Rust configuration types.

No other profile capability (CLI, public HTTP API, extension mechanism beyond
the Rust traits, AI behavior) is evidenced in this workspace.

## Authority

- This repository's documentation is authoritative for the `messaging`
  capability's architecture, contracts, configuration, and security
  considerations.
- The AXVORA documentation architecture standard (coordinator layer) governs
  structure, ownership, and classification. This repository follows it.
- [../README.md](../README.md), [../Cargo.toml](../Cargo.toml), source, and
  tests remain authoritative over prose for implementation behavior (DA-K3).
- The ecosystem-wide threat model at
  [../../THREAT_MODEL.md](../../THREAT_MODEL.md) is the parent of the
  repository threat model.

## Documents

### Understand the design

- [architecture/overview.md](architecture/overview.md) - crates, contracts,
  execution and transport model, persistence, tenant isolation, invariants.

### Security

- [security/index.md](security/index.md) - section entry point.
- [security/threat-model.md](security/threat-model.md) - assets, trust
  boundaries, STRIDE threats and controls, residual risks.

### Configure

- [reference/configuration.md](reference/configuration.md) - compile-time
  features, runtime configuration types and defaults, provider requirements,
  test environment variables, bounded limits.

### Status

- [implementation-status.md](implementation-status.md) - per-capability
  implementation and verification status with supporting tests and sources
  (snapshot 2026-12-23).

## Recommended reading order

1. [../README.md](../README.md) for what the crates provide and how to build.
2. [architecture/overview.md](architecture/overview.md) for the execution model.
3. [reference/configuration.md](reference/configuration.md) before deploying
   against a provider.
4. [security/index.md](security/index.md) when assessing a tenant boundary.

## Related repositories

Unreleased content, linked on the `master` branch (DA-N4):

- [axvora](https://github.com/axvora-rs/axvora/blob/master/docs/index.md)
  (unreleased) - framework facade, CLI, and cross-capability contracts.
- [foundation](https://github.com/axvora-rs/foundation)
  (unreleased) - core primitives and shared contracts.
- [identity](https://github.com/axvora-rs/identity/blob/master/README.md)
  (unreleased) - provides `axvora-tenancy` (`TenantId`) consumed by this
  workspace.
- [integration](https://github.com/axvora-rs/integration/blob/master/README.md)
  (unreleased) - examples and cross-repository evidence.

## Implementation sources

- [../Cargo.toml](../Cargo.toml) - workspace members, shared dependencies,
  lint policy.
- [../crates/axvora-jobs/Cargo.toml](../crates/axvora-jobs/Cargo.toml) and
  [../crates/axvora-jobs/src/lib.rs](../crates/axvora-jobs/src/lib.rs) - job
  contracts, queues, worker, scheduler.
- [../crates/axvora-messaging/Cargo.toml](../crates/axvora-messaging/Cargo.toml)
  and [../crates/axvora-messaging/src/lib.rs](../crates/axvora-messaging/src/lib.rs)
  - outbox, inbox, dead letters, relay, saga, SQL store, Redis Streams.

## Verification sources

- [../.github/workflows/ci.yml](../.github/workflows/ci.yml) - workspace
  verification and the per-provider feature matrix.
- [../.github/workflows/provider-conformance.yml](../.github/workflows/provider-conformance.yml)
  - disposable PostgreSQL, MySQL, MariaDB, and Redis conformance runs.
- [../crates/axvora-jobs/tests/tenant_isolation.rs](../crates/axvora-jobs/tests/tenant_isolation.rs)
  and [../crates/axvora-messaging/tests/tenant_isolation.rs](../crates/axvora-messaging/tests/tenant_isolation.rs)
  - tenant boundary behavior.
- [../crates/axvora-messaging/tests/redis_live.rs](../crates/axvora-messaging/tests/redis_live.rs)
  - live Redis Streams behavior.
- [../README.md](../README.md) - documented local verification commands.

## Known limitations and open items

- [implementation-status.md](implementation-status.md) is a dated snapshot
  (2026-12-23). No test suite was executed to produce it, so its rows are at
  most `partially verified`; live provider paths remain unverified. It is
  recommended, not mandatory, for a Standard-profile repository (DA-I2).
- No `operations/`, `validation/`, or `guides/` documents exist in this wave.
  The migration plan for this repository (section 4.9) creates only the files
  listed above.
- The documentation checker validates relative links, Markdown heading
  anchors, and reachability; HTML `id`/`name` anchors are not validated, and
  cross-repository links are not checked (DA-V2).

## Release

- [Version policy](version-policy.md) - authoritative release line (`0.2.1`, maintainer decision 2026-12-23) and pinning guidance.
