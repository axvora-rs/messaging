# Messaging threat model

**Component:** `messaging` (`axvora-messaging`, `axvora-jobs`)
**Parent model:** [../../../THREAT_MODEL.md](../../../THREAT_MODEL.md)

## Assets

- Job payloads and their tenant ownership.
- Outbox/inbox events, dead letters and saga state.
- Trace context propagated across producers and consumers.
- Queue records in SQL-backed or Redis-backed stores.

## Trust boundaries

- Producer -> queue -> consumer. A consumer must not trust an event's tenant.
- Trace headers arrive from callers and are untrusted text.
- Job handlers are application code with side effects; retries are a boundary.
- The backing store is shared across tenants.

## Threats and controls

| STRIDE | Threat | Implemented control | Evidence |
|---|---|---|---|
| Information disclosure | Cross-tenant job read/claim/mutation | Tenant queue isolates reads, claims and mutations; SQL tenant batches invisible to other tenants; enqueue rejects foreign tenant job; unique keys isolated | `tenant_queue_isolates_reads_claims_and_mutations`, `sql_tenant_batch_status_is_invisible_to_other_tenants`, `sql_enqueue_in_for_tenant_rejects_foreign_tenant_job`, `tenant_unique_keys_are_isolated` |
| Spoofing / Tampering | Forged event tenant or duplicate delivery | Inbox deduplicates within a tenant only; consumer rejects mismatched event ownership; outbox assigns and validates ownership | `tenant_inbox_deduplicates_within_tenant_only`, `tenant_consumer_rejects_mismatched_event_and_deduplicates_per_tenant`, `tenant_outbox_assigns_and_validates_event_ownership` |
| Tampering | Injected trace context | Valid W3C trace context accepted and preserved; malformed values rejected | `outbox_accepts_valid_w3c_trace_context_and_rejects_malformed_values` |
| Repudiation / Tampering | Replayed or cross-tenant saga | Resume fails closed on tenant or definition mismatch; finished saga replays nothing; replay respects active unique key and tenant scope | `resume_fails_closed_on_tenant_or_definition_mismatch`, `running_a_finished_saga_again_replays_nothing`, `sql_replay_respects_active_unique_key_and_tenant_scope` |
| Denial of service | Runaway concurrency or retry | Worker concurrency bounded by config; retry schedule; failed handler stays retryable | `claimed_jobs_run_concurrently_within_the_configured_limit`, `sql_outbox_round_trips_and_respects_retry_schedule`, `failed_handler_remains_retryable` |

## Residual risks / gaps

- Tenant isolation of the SQL-backed provider depends on the schema and on
  every query carrying the tenant column.
- Live Redis/MinIO-backed integration tests are `#[ignore]`d and not covered by
  a plain `cargo test`.
- A handler's side effects are not made idempotent by the framework; replay
  protection depends on unique keys and handler design.

**Reviewed:** 2026-12-22
