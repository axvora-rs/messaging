# Messaging security

Entry point for the security documentation of the `messaging` capability. This
index routes; the threat model is authoritative for threats, controls, and
residual risks.

## Scope and authority

- The repository threat model,
  [threat-model.md](threat-model.md), is authoritative for this capability's
  assets, trust boundaries, STRIDE threats and controls, and residual risks.
- The parent ecosystem model at
  [../../../THREAT_MODEL.md](../../../THREAT_MODEL.md) covers the whole
  `axvora-rs` workspace (descriptive, dated 2026-12-09).
- The AXVORA documentation architecture standard (coordinator layer) owns
  cross-repository security policy; this repository owns implementation
  threats and controls.
- Vulnerability reporting is governed by [../../SECURITY.md](../../SECURITY.md),
  including the dependency exception register.

## Documents

| Document | Read it for |
|---|---|
| [threat-model.md](threat-model.md) | Assets, trust boundaries, STRIDE threats and implemented controls with test evidence, residual risks |
| [../../SECURITY.md](../../SECURITY.md) | Supported versions, private vulnerability reporting, dependency exceptions |

## Related architecture and configuration

- [../architecture/overview.md](../architecture/overview.md) - tenant
  isolation, at-least-once delivery, saga persistence, and transport model.
- [../reference/configuration.md](../reference/configuration.md) - provider
  requirements, bounded limits, and redaction-relevant settings.

## Verification sources

Executable evidence for the controls named in the threat model:

- Tenant isolation:
  [../../crates/axvora-jobs/tests/tenant_isolation.rs](../../crates/axvora-jobs/tests/tenant_isolation.rs),
  [../../crates/axvora-messaging/tests/tenant_isolation.rs](../../crates/axvora-messaging/tests/tenant_isolation.rs).
- Live provider behavior:
  [../../crates/axvora-jobs/tests/tenant_providers.rs](../../crates/axvora-jobs/tests/tenant_providers.rs),
  [../../crates/axvora-messaging/tests/tenant_providers.rs](../../crates/axvora-messaging/tests/tenant_providers.rs),
  [../../crates/axvora-messaging/tests/redis_live.rs](../../crates/axvora-messaging/tests/redis_live.rs).
- Debug/error redaction:
  [../../crates/axvora-jobs/tests/debug_privacy.rs](../../crates/axvora-jobs/tests/debug_privacy.rs),
  [../../crates/axvora-messaging/tests/debug_privacy.rs](../../crates/axvora-messaging/tests/debug_privacy.rs).
- Disposable provider conformance (PostgreSQL, MySQL, MariaDB, Redis):
  [../../.github/workflows/provider-conformance.yml](../../.github/workflows/provider-conformance.yml).

The named tests are the evidence the threat model cites. Live-provider tests
are `#[ignore]`d and are not covered by a plain `cargo test`; they run only with
a disposable service.
