# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.2.3] - 2026-12-26

Engineering quality & release checkpoint. Patch-line candidate on top of published `0.2.2`.

### Added

- Lease-fenced claim cancellation (`cancel_claim` / `cancel_claim_for_tenant`)
  on memory and SQL job queues; stale, forged or expired claims return
  `LeaseLost`. Configured job attempts are bounded by `MAX_JOB_ATTEMPTS`.

### Fixed

- Outbox flush and Redis dead-letter replay now document at-least-once
  semantics explicitly.

### SemVer

- `cargo semver-checks` vs published `0.2.2`: pass (additive trait methods
  only).

## [0.2.2] - 2026-12-24

Foundation Consolidation & Developer Adoption. Packages remain `axvora-jobs`, `axvora-messaging`.

### Changed

- Coordinated workspace version bump to `0.2.2`.
- Scheduler tests use deterministic `run_scheduler_with_now` (test-only).

## [0.0.1] - 2026-12-19

### Added

- Initial `0.0.1` release.
- Packages: `axvora-jobs`, `axvora-messaging`.
- Initial commit (`e92179a`).

### Changed

- Pin first-party dependencies to 0.0.1 commits (`bb21a0d`).
- Rename default branch from main to master (`6f3ccf0`).
- Record first-party git sources in lockfiles (`04c6394`).

## Published crates.io artifacts (no matching tag)

- `0.1.0` - published 2026-12-06.
- `0.2.0` - published 2026-12-16.

These artifacts predate the corrected version policy. No `v0.1.0` or `v0.2.0` tag exists in this repository, and they are preserved for transparency - never yanked or deleted without explicit maintainer authorization. Their archive `.cargo_vcs_info.json` commits do not exist in this history (see `release/historical-archives.json`).

[Unreleased]: https://github.com/axvora-rs/messaging/compare/v0.2.2...HEAD
[0.2.2]: https://github.com/axvora-rs/messaging/releases/tag/v0.2.2
[0.0.1]: https://github.com/axvora-rs/messaging/releases/tag/v0.0.1
