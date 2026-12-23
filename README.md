<div align="center">

# AXVORA Messaging

**Transactional messaging, durable job queues, scheduling, and outbox/inbox contracts.**

[![crates.io](https://img.shields.io/crates/v/axvora-jobs?style=flat-square)](https://crates.io/crates/axvora-jobs)
[![docs.rs](https://img.shields.io/docsrs/axvora-jobs?style=flat-square)](https://docs.rs/axvora-jobs)
[![License](https://img.shields.io/badge/License-Apache%202.0-2563eb?style=flat-square)](LICENSE)
[![MSRV](https://img.shields.io/badge/MSRV-1.94-d97706?style=flat-square)](Cargo.toml)

[Framework](https://github.com/axvora-rs/axvora) · [Examples](https://github.com/axvora-rs/integration) · [Implementation status](https://github.com/axvora-rs/axvora/blob/master/docs/implementation-status.md)

</div>

---

Transactional messaging, durable job queues, scheduling, and outbox/inbox contracts for AXVORA.

## Install (pin 0.2.1 explicitly)

```toml
[dependencies]
axvora-jobs = "0.2.1"       # features: sqlite, postgres, mysql
axvora-messaging = "0.2.1"  # features: sqlite, postgres, mysql, redis
```

Requires Rust 1.94 or newer. Pre-1.0: APIs may change between minor releases.
The authoritative ecosystem line is `0.2.1`; pin it explicitly — a bare
`cargo add` resolves the historical `0.2.0` artifact, a premature release kept
only for transparency. Until `0.2.1` is published (publication requires
separate authorization), pin the Git revision. This checkout's history carries
the local `v0.0.1` tag; see [CHANGELOG.md](CHANGELOG.md) and the
[version policy](https://github.com/axvora-rs/axvora/blob/master/docs/version-policy.md)
(branch `master`, unreleased).

Durable job queues support retries, leasing, cancellation, progress reporting,
tenant isolation, and priority ordering. `Job::with_priority` accepts
`0..=255`; higher values are claimed first.

## Local ecosystem build

From the ecosystem root, Cargo patches the git-pinned tenancy package to the local `identity` repository for cross-repository development. Database provider features remain opt-in.

## Verification

```sh
cargo fmt --all -- --check
cargo check --workspace --all-targets --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
cargo doc --workspace --no-deps
```

## Support & community

- Questions and ideas: [GitHub Discussions on axvora](https://github.com/axvora-rs/axvora/discussions)
- Bugs and docs fixes: reporting guidance in the [axvora repository](https://github.com/axvora-rs/axvora/blob/master/CONTRIBUTING.md#reporting-bugs); please check the repository-local `AGENTS.md` and the [contribution guide](https://github.com/axvora-rs/axvora/blob/master/CONTRIBUTING.md) first.
- Security issues: follow the [security policy](https://github.com/axvora-rs/axvora/blob/master/SECURITY.md); do not open a public issue with exploit details.

## License

Apache-2.0. See [LICENSE](LICENSE).

## Release notes

See [CHANGELOG.md](CHANGELOG.md) for version changes.
