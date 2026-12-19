# Messaging repository instructions

- Preserve tenant isolation across queues, messages, jobs, retries, and persistence.
- Keep outbox/inbox operations idempotent and transactional; retries and queues must be bounded.
- Keep provider features opt-in and compile each backend independently and in combination.
- Never introduce unsafe code or log credentials and message payload secrets.

## Graph-first discovery

- Query `graphify-out/graph.json` (`graphify explain|path` from the ecosystem root) and `.harness/context/` before broad grep/read scans; verify every hit against source.
- Before trusting a graph, check freshness at the ecosystem root: `just graph-status`; rebuild stale graphs with `just graph-sync` (code-only, no LLM).
- Use `rtk <cmd>` (e.g. `rtk cargo test`, `rtk git status`) for verbose command output; check savings with `rtk gain`.
- If the same command fails twice with the same error, stop retrying it unchanged: diagnose, change approach, or report the blocker.
