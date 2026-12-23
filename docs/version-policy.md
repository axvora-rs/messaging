# Version policy

The authoritative AXVORA release line is **0.2.1** (Stabilization & Hardening),
superseding the previously planned 0.0.2. The crates.io releases 0.1.0 and 0.2.0
were premature and are preserved for transparency; they are not authoritative
and are never yanked without explicit maintainer authorization.

Always pin the version explicitly (`axvora = "0.2.1"`,
`cargo install axvora-cli --version 0.2.1`). Until 0.2.1 is published, pin the
workspace git revision; never fall back to the historical 0.2.0 artifacts.

Canonical policy: `docs/release/version-policy.md` in the AXVORA coordinator
checkout.
