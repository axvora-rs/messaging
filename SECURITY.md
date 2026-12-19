# Security Policy

## Supported versions

The `0.0.x` line is under active development. Security fixes are applied to the latest `main`/default branch and released as patch versions when applicable.

## Reporting a vulnerability

Please do not open a public issue for security vulnerabilities.

Report vulnerabilities privately to the AXVORA maintainers through GitHub Security Advisories for this repository (Security tab -> "Report a vulnerability"). If private reporting is unavailable, contact the repository owners via the GitHub organization.

Include:

- affected crate/package and version/commit
- reproduction steps or proof of concept
- impact assessment (confidentiality/integrity/availability, tenant boundary, authz)
- any suggested mitigation

We will acknowledge receipt, assess impact, and coordinate a fix and disclosure timeline.

## Dependency exception register

### RUSTSEC-2026-0543

- Scope: Inactive. Chrono is absent from Cargo.lock. Do not ignore this advisory.
- Owner: AXVORA maintainers.
- Expires: 2027-01-05 (UTC).
- Reason: Chrono is unmaintained and has no patched release. The advisory is informational.
- Remediation: Reassess the transitive A2A and serialization dependencies and remove the exception when a maintained replacement is available.
- Advisory: https://rustsec.org/advisories/RUSTSEC-2026-0543.html
