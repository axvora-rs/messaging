use super::sqlite::Store;
use crate::{Job, JobError, JobQueue, JobState, TenantJobQueue};
use axvora_tenancy::TenantId;
use std::time::Duration;

async fn store() -> Store {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let store = Store::new(pool);
    store
        .install()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
}

#[tokio::test]
async fn sql_job_preserves_trace_context() {
    let store = store().await;
    let job = Job::new("trace", serde_json::json!({}))
        .with_trace_context(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            Some("vendor=opaque"),
        )
        .unwrap_or_else(|error| panic!("{error}"));
    let id = job.id;
    store
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = store
        .claim("worker", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, id);
    assert_eq!(
        claimed[0].traceparent.as_deref(),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    );
    assert_eq!(claimed[0].tracestate.as_deref(), Some("vendor=opaque"));
}

#[tokio::test]
async fn claim_lease_and_complete_round_trip() {
    let store = store().await;
    let job = Job::new("send-receipt", serde_json::json!({"order": 7}));
    let id = job.id;
    store
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let claimed = store
        .claim("worker-1", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].state, JobState::Running);
    assert_eq!(claimed[0].attempts, 1);

    assert!(
        store
            .claim("worker-2", 10, Duration::from_secs(60))
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .is_empty(),
        "a live lease must hide the job from other workers"
    );

    store
        .progress(id, 42, Some("halfway"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .complete_claim(&claimed[0])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        store.state_of(id).await.unwrap_or_default(),
        Some(JobState::Succeeded)
    );
}

#[tokio::test]
async fn sql_jobs_claim_in_priority_order() {
    let store = store().await;
    store
        .enqueue(Job::new("normal", serde_json::json!({})).with_priority(20))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .enqueue(Job::new("urgent", serde_json::json!({})).with_priority(250))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = store
        .claim("worker", 2, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed[0].kind, "urgent");
    assert_eq!(claimed[0].priority, 250);
    assert_eq!(claimed[1].kind, "normal");
}

#[tokio::test]
async fn install_upgrades_version_one_to_current() {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    sqlx::query(
        "CREATE TABLE axvora_jobs (
            id VARCHAR(36) PRIMARY KEY,
            kind VARCHAR(255) NOT NULL,
            payload TEXT NOT NULL,
            state VARCHAR(16) NOT NULL,
            attempts BIGINT NOT NULL,
            max_attempts BIGINT NOT NULL,
            created_at BIGINT NOT NULL,
            scheduled_for BIGINT,
            lease_until BIGINT,
            last_error TEXT,
            worker VARCHAR(255),
            progress BIGINT NOT NULL DEFAULT 0,
            progress_message TEXT,
            tenant_id VARCHAR(64)
        )",
    )
    .execute(&pool)
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    sqlx::query("CREATE TABLE axvora_jobs_schema (version BIGINT PRIMARY KEY CHECK (version = 1))")
        .execute(&pool)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    sqlx::query("INSERT INTO axvora_jobs_schema (version) VALUES (1)")
        .execute(&pool)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let store = Store::new(pool);
    store
        .install()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let version: i64 = sqlx::query_scalar("SELECT version FROM axvora_jobs_schema")
        .fetch_one(store.pool())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(version, 6);
}

#[tokio::test]
async fn sql_unique_jobs_reject_active_duplicates() {
    let store = store().await;
    store
        .enqueue(Job::new("send", serde_json::json!({})).with_unique_key("send-42"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(
        store
            .enqueue(
                Job::new("send", serde_json::json!({"again": true})).with_unique_key("send-42")
            )
            .await,
        Err(JobError::DuplicateUniqueJob)
    ));
}

#[tokio::test]
async fn sql_unique_index_enforces_active_uniqueness_below_enqueue_check() {
    // Bypass Store::enqueue's pre-check with a raw insert: the generated
    // unique_scope index must still reject the second active row, while a
    // terminal row frees the key.
    let store = store().await;
    store
        .enqueue(Job::new("send", serde_json::json!({})).with_unique_key("raw-1"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let duplicate = sqlx::query(
        "INSERT INTO axvora_jobs (id, kind, payload, state, attempts, max_attempts, created_at, unique_key) VALUES (?, 'send', '{}', 'pending', 0, 1, 0, 'raw-1')",
    )
    .bind(uuid::Uuid::new_v4().to_string())
    .execute(store.pool())
    .await;
    assert!(
        duplicate.is_err(),
        "database must reject a second active row with the same unique key"
    );
    sqlx::query("UPDATE axvora_jobs SET state = 'succeeded' WHERE unique_key = 'raw-1'")
        .execute(store.pool())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .enqueue(Job::new("send", serde_json::json!({})).with_unique_key("raw-1"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[tokio::test]
async fn sql_concurrent_unique_enqueue_admits_exactly_one() {
    let directory = std::env::temp_dir().join(format!("axvora-jobs-race-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap_or_else(|error| panic!("{error}"));
    let path = directory.join("jobs.db");
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .busy_timeout(Duration::from_secs(10));
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(4)
        .connect_with(options)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let store = std::sync::Arc::new(Store::new(pool));
    store
        .install()
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let mut handles = Vec::new();
    for _ in 0..8 {
        let store = std::sync::Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            store
                .enqueue(Job::new("send", serde_json::json!({})).with_unique_key("race-1"))
                .await
        }));
    }
    let mut admitted = 0usize;
    let mut duplicates = 0usize;
    for handle in handles {
        match handle.await.unwrap_or_else(|error| panic!("{error}")) {
            Ok(()) => admitted += 1,
            Err(JobError::DuplicateUniqueJob) => duplicates += 1,
            Err(error) => panic!("unexpected enqueue outcome: {error}"),
        }
    }
    assert_eq!(admitted, 1);
    assert_eq!(duplicates, 7);
    std::fs::remove_dir_all(&directory).unwrap_or_else(|error| panic!("{error}"));
}

#[tokio::test]
async fn expired_leases_are_reclaimed_and_retried() {
    let store = store().await;
    let job = Job::new("flaky", serde_json::json!({})).with_max_attempts(2);
    let id = job.id;
    store
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let first = store
        .claim("worker-1", 1, Duration::from_millis(1))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(first.len(), 1);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let second = store
        .claim("worker-2", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        second.len(),
        1,
        "an expired lease is reclaimable before the final attempt"
    );
    assert_eq!(second[0].attempts, 2);

    store
        .fail_claim(&second[0], "boom")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        store.state_of(id).await.unwrap_or_default(),
        Some(JobState::Failed)
    );
}

#[tokio::test]
async fn stale_attempt_cannot_complete_or_fail_reclaimed_job() {
    let store = store().await;
    let job = Job::new("flaky", serde_json::json!({})).with_max_attempts(2);
    let id = job.id;
    store
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let first = store
        .claim("worker-1", 1, Duration::from_millis(1))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    tokio::time::sleep(Duration::from_millis(5)).await;
    let second = store
        .claim("worker-2", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].attempts, first[0].attempts + 1);

    assert!(
        matches!(store.complete_claim(&first[0]).await, Err(JobError::LeaseLost(found)) if found == id)
    );
    assert!(
        matches!(store.fail_claim(&first[0], "late failure").await, Err(JobError::LeaseLost(found)) if found == id)
    );
    assert_eq!(
        store.state_of(id).await.unwrap_or_default(),
        Some(JobState::Running)
    );
    store
        .complete_claim(&second[0])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[tokio::test]
async fn crashed_final_attempt_is_not_reclaimed() {
    let store = store().await;
    let job = Job::new("crash", serde_json::json!({})).with_max_attempts(1);
    let id = job.id;
    store
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let first = store
        .claim("worker", 1, Duration::from_millis(1))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(first.len(), 1);

    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(
        store
            .claim("recovery", 1, Duration::from_secs(60))
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .is_empty()
    );
    assert_eq!(
        store.state_of(id).await.unwrap_or_default(),
        Some(JobState::Failed)
    );
}

#[tokio::test]
async fn scheduled_jobs_wait_until_due() {
    let store = store().await;
    let later = jiff::Timestamp::now()
        .saturating_add(jiff::SignedDuration::from_secs(60))
        .unwrap_or(jiff::Timestamp::MAX);
    store
        .enqueue(Job::new("later", serde_json::json!({})).scheduled_at(later))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        store
            .claim("worker", 10, Duration::from_secs(60))
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .is_empty()
    );
}

#[tokio::test]
async fn cancellation_is_terminal_and_progress_requires_running() {
    let store = store().await;
    let job = Job::new("manual", serde_json::json!({}));
    let id = job.id;
    store
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(
        store.progress(id, 10, None).await,
        Err(JobError::NotRunning(_))
    ));
    store
        .cancel(id)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(
        store.cancel(id).await,
        Err(JobError::AlreadyFinished(_))
    ));
    assert_eq!(
        store.state_of(id).await.unwrap_or_default(),
        Some(JobState::Cancelled)
    );
}

#[tokio::test]
async fn tenant_scoped_sql_jobs_survive_reopen_and_reject_cross_tenant_access() {
    let dir = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
    let path = dir.path().join("jobs.sqlite3");
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&path)
                .create_if_missing(true),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let store = Store::new(pool);
    store
        .install()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let acme = TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
    let acme_job = Job::new("report", serde_json::json!({"value": "acme"}));
    let globex_job = Job::new("report", serde_json::json!({"value": "globex"}));
    let acme_id = acme_job.id;
    let globex_id = globex_job.id;
    store
        .enqueue_for_tenant(&acme, acme_job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .enqueue_for_tenant(&globex, globex_job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(
        store
            .enqueue_for_tenant(
                &globex,
                Job {
                    tenant_id: Some(acme.clone()),
                    ..Job::new("mismatched", serde_json::json!({}))
                }
            )
            .await,
        Err(JobError::TenantMismatch)
    ));

    assert!(
        store
            .get_for_tenant(&acme, globex_id)
            .await
            .unwrap_or_default()
            .is_none()
    );
    assert!(matches!(
        store
            .complete_claim_for_tenant(
                &acme,
                &Job {
                    id: globex_id,
                    tenant_id: Some(globex.clone()),
                    ..Job::new("report", serde_json::json!({}))
                },
            )
            .await,
        Err(JobError::UnknownJob(_))
    ));
    assert!(matches!(
        store
            .fail_claim_for_tenant(
                &acme,
                &Job {
                    id: globex_id,
                    tenant_id: Some(globex.clone()),
                    ..Job::new("report", serde_json::json!({}))
                },
                "forbidden".to_owned(),
            )
            .await,
        Err(JobError::UnknownJob(_))
    ));
    assert!(matches!(
        store.progress_for_tenant(&acme, globex_id, 50, None).await,
        Err(JobError::UnknownJob(_))
    ));
    let claimed = store
        .claim_for_tenant(&acme, "worker", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, acme_id);
    assert!(matches!(
        store.cancel_for_tenant(&acme, globex_id).await,
        Err(JobError::UnknownJob(_))
    ));
    store
        .complete_claim_for_tenant(&acme, &claimed[0])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .cancel_for_tenant(&globex, globex_id)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let retry_job = Job::new("retry", serde_json::json!({})).with_max_attempts(1);
    let retry_id = retry_job.id;
    store
        .enqueue_for_tenant(&acme, retry_job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let retry_claim = store
        .claim_for_tenant(&acme, "worker", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(retry_claim.len(), 1);
    store
        .progress_for_tenant(&acme, retry_id, 42, Some("working"))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .fail_claim_for_tenant(&acme, &retry_claim[0], "expected failure".to_owned())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store.pool().close().await;

    let reopened_pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&path)
                .create_if_missing(false),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let reopened = Store::new(reopened_pool);
    reopened
        .install()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        reopened
            .get_for_tenant(&acme, acme_id)
            .await
            .unwrap_or_default()
            .map(|job| job.state),
        Some(JobState::Succeeded)
    );
    assert_eq!(
        reopened
            .get_for_tenant(&globex, globex_id)
            .await
            .unwrap_or_default()
            .map(|job| job.state),
        Some(JobState::Cancelled)
    );
    assert_eq!(
        reopened
            .get_for_tenant(&acme, retry_id)
            .await
            .unwrap_or_default()
            .map(|job| job.state),
        Some(JobState::Failed)
    );
}

#[tokio::test]
async fn install_adds_nullable_tenant_column_to_existing_job_tables() {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    sqlx::query(
            "CREATE TABLE axvora_jobs (id VARCHAR(36) PRIMARY KEY, kind VARCHAR(255) NOT NULL, payload TEXT NOT NULL, state VARCHAR(16) NOT NULL, attempts BIGINT NOT NULL, max_attempts BIGINT NOT NULL, created_at BIGINT NOT NULL, scheduled_for BIGINT, lease_until BIGINT, last_error TEXT, worker VARCHAR(255), progress BIGINT NOT NULL DEFAULT 0, progress_message TEXT)",
        )
        .execute(&pool)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let store = Store::new(pool);
    store
        .install()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let priority_columns: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pragma_table_info('axvora_jobs') WHERE name = 'priority'",
    )
    .fetch_one(store.pool())
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(priority_columns, 1);
    let tenant = TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let job = Job::new("report", serde_json::json!({}));
    let id = job.id;
    store
        .enqueue_for_tenant(&tenant, job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        store
            .get_for_tenant(&tenant, id)
            .await
            .unwrap_or_default()
            .map(|job| job.tenant_id),
        Some(Some(tenant))
    );
}

#[tokio::test]
async fn install_refuses_unknown_schema_version() {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    sqlx::query("CREATE TABLE axvora_jobs_schema (version BIGINT PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    sqlx::query("INSERT INTO axvora_jobs_schema (version) VALUES (99)")
        .execute(&pool)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let store = Store::new(pool);
    assert!(matches!(
        store.install().await,
        Err(crate::JobError::SchemaMismatch)
    ));
}

#[tokio::test]
async fn install_recovers_an_empty_legacy_version_table() {
    let store = store().await;
    for statement in [
        "DROP TABLE axvora_jobs_schema",
        "CREATE TABLE axvora_jobs_schema (version BIGINT PRIMARY KEY CHECK (version = 5))",
    ] {
        sqlx::query(statement)
            .execute(store.pool())
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    store
        .install()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let version: i64 = sqlx::query_scalar("SELECT version FROM axvora_jobs_schema")
        .fetch_one(store.pool())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(version, 6);
}

#[tokio::test]
async fn install_refuses_multiple_version_records() {
    let store = store().await;
    for statement in [
        "DROP TABLE axvora_jobs_schema",
        "CREATE TABLE axvora_jobs_schema (version BIGINT PRIMARY KEY)",
        "INSERT INTO axvora_jobs_schema (version) VALUES (5), (6)",
    ] {
        sqlx::query(statement)
            .execute(store.pool())
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }
    assert!(matches!(
        store.install().await,
        Err(crate::JobError::SchemaMismatch)
    ));
}

#[tokio::test]
async fn sql_chain_claims_steps_in_order_only_after_predecessor_succeeds() {
    let store = store().await;
    let batch = store
        .enqueue_chain(vec![
            Job::new("step-a", serde_json::json!({})),
            Job::new("step-b", serde_json::json!({})),
        ])
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let claimed = store
        .claim("worker", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].kind, "step-a");
    assert_eq!(claimed[0].batch_id, Some(batch));
    assert_eq!(claimed[0].depends_on, None);
    let first_id = claimed[0].id;

    store
        .complete_claim(&claimed[0])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = store
        .claim("worker", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].kind, "step-b");
    assert_eq!(claimed[0].depends_on, Some(first_id));

    let status = store
        .batch_status(batch)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .unwrap_or_else(|| panic!("batch must exist"));
    assert_eq!(status.succeeded, 1);
    assert_eq!(status.running, 1);
}

#[tokio::test]
async fn sql_terminal_failure_cancels_chain_dependents() {
    let store = store().await;
    let batch = store
        .enqueue_chain(vec![
            Job::new("step-a", serde_json::json!({})).with_max_attempts(1),
            Job::new("step-b", serde_json::json!({})),
            Job::new("step-c", serde_json::json!({})),
        ])
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let claimed = store
        .claim("worker", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .fail_claim(&claimed[0], "boom")
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let status = store
        .batch_status(batch)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .unwrap_or_else(|| panic!("batch must exist"));
    assert_eq!(status.failed, 1);
    assert_eq!(status.cancelled, 2);
    assert!(
        store
            .claim("worker", 10, Duration::from_secs(60))
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .is_empty()
    );
}

#[tokio::test]
async fn sql_tenant_batch_status_is_invisible_to_other_tenants() {
    let store = store().await;
    let acme = TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
    let batch = store
        .enqueue_batch_for_tenant(
            &acme,
            vec![
                Job::new("a", serde_json::json!({})),
                Job::new("b", serde_json::json!({})),
            ],
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let own = store
        .batch_status_for_tenant(&acme, batch)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(own.map(|status| status.total()), Some(2));
    let foreign = store
        .batch_status_for_tenant(&globex, batch)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(foreign.is_none());
}

#[tokio::test]
async fn sql_enqueue_rejects_invalid_dependency_links() {
    let store = store().await;

    let mut self_dep = Job::new("self", serde_json::json!({}));
    self_dep.depends_on = Some(self_dep.id);
    assert!(matches!(
        store.enqueue(self_dep).await,
        Err(JobError::InvalidJobGroup("job must not depend on itself"))
    ));

    let mut missing = Job::new("orphan", serde_json::json!({}));
    missing.depends_on = Some(uuid::Uuid::new_v4());
    assert!(matches!(
        store.enqueue(missing).await,
        Err(JobError::InvalidJobGroup("dependency parent is unknown"))
    ));

    let acme = TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let parent = Job::new("parent", serde_json::json!({}));
    let parent_id = parent.id;
    store
        .enqueue_for_tenant(&acme, parent)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let mut cross_tenant = Job::new("child", serde_json::json!({}));
    cross_tenant.depends_on = Some(parent_id);
    assert!(matches!(
        store.enqueue(cross_tenant).await,
        Err(JobError::InvalidJobGroup(
            "dependency parent belongs to a different tenant scope"
        ))
    ));

    // Manufacture a cycle below the enqueue API; the walk must refuse to
    // extend it instead of looping forever.
    let a = Job::new("a", serde_json::json!({}));
    let b = Job::new("b", serde_json::json!({}));
    let (a_id, b_id) = (a.id, b.id);
    store
        .enqueue(a)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let mut b = b;
    b.depends_on = Some(a_id);
    store
        .enqueue(b)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    sqlx::query("UPDATE axvora_jobs SET depends_on = ? WHERE id = ?")
        .bind(b_id.to_string())
        .bind(a_id.to_string())
        .execute(store.pool())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let mut child = Job::new("child", serde_json::json!({}));
    child.depends_on = Some(a_id);
    assert!(matches!(
        store.enqueue(child).await,
        Err(JobError::InvalidJobGroup("dependency cycle detected"))
    ));
}

#[tokio::test]
async fn sql_enqueue_in_commits_and_rolls_back_with_business_transaction() {
    let store = store().await;
    sqlx::query("CREATE TABLE orders (id INTEGER PRIMARY KEY)")
        .execute(store.pool())
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let rolled_back = Job::new("receipt", serde_json::json!({"id": 1}));
    let rolled_back_id = rolled_back.id;
    let mut transaction = store
        .pool()
        .begin()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    sqlx::query("INSERT INTO orders (id) VALUES (1)")
        .execute(&mut *transaction)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .enqueue_in(&mut transaction, rolled_back)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    transaction
        .rollback()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        store.state_of(rolled_back_id).await.unwrap_or_default(),
        None
    );

    let committed = Job::new("receipt", serde_json::json!({"id": 2}));
    let committed_id = committed.id;
    let mut transaction = store
        .pool()
        .begin()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    sqlx::query("INSERT INTO orders (id) VALUES (2)")
        .execute(&mut *transaction)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .enqueue_in(&mut transaction, committed)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    transaction
        .commit()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        store.state_of(committed_id).await.unwrap_or_default(),
        Some(JobState::Pending)
    );
    let claimed = store
        .claim("worker", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, committed_id);
}

#[tokio::test]
async fn sql_enqueue_in_for_tenant_rejects_foreign_tenant_job() {
    let store = store().await;
    let acme = TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
    let mut transaction = store
        .pool()
        .begin()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let mut foreign = Job::new("x", serde_json::json!({}));
    foreign.tenant_id = Some(globex.clone());
    assert!(matches!(
        store
            .enqueue_in_for_tenant(&mut transaction, &acme, foreign)
            .await,
        Err(JobError::TenantMismatch)
    ));
}

#[tokio::test]
async fn sql_failed_jobs_can_be_listed_and_replayed() {
    let store = store().await;
    let job = Job::new("flaky", serde_json::json!({})).with_max_attempts(1);
    let id = job.id;
    store
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = store
        .claim("worker", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .fail_claim(&claimed[0], "boom")
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let failed = store
        .failed_jobs(10)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].id, id);

    assert!(
        store
            .replay_failed(id)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
    );
    assert_eq!(
        store.state_of(id).await.unwrap_or_default(),
        Some(JobState::Pending)
    );
    let reclaimed = store
        .claim("worker", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(reclaimed.len(), 1);
    assert_eq!(reclaimed[0].attempts, 1);
    store
        .complete_claim(&reclaimed[0])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        !store
            .replay_failed(id)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
    );
}

#[tokio::test]
async fn sql_replay_respects_active_unique_key_and_tenant_scope() {
    let store = store().await;
    let acme = TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));

    let first = Job::new("send", serde_json::json!({}))
        .with_unique_key("send-1")
        .with_max_attempts(1);
    let first_id = first.id;
    store
        .enqueue_for_tenant(&acme, first)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = store
        .claim_for_tenant(&acme, "worker", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .fail_claim_for_tenant(&acme, &claimed[0], "boom".to_owned())
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    // Another active job now holds the key in the same tenant scope.
    store
        .enqueue_for_tenant(
            &acme,
            Job::new("send", serde_json::json!({})).with_unique_key("send-1"),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(
        store.replay_failed_for_tenant(&acme, first_id).await,
        Err(JobError::DuplicateUniqueJob)
    ));
    // Foreign tenant cannot see or replay the job at all.
    assert!(matches!(
        store.replay_failed_for_tenant(&globex, first_id).await,
        Err(JobError::UnknownJob(_))
    ));
    assert!(
        store
            .failed_jobs_for_tenant(&globex, 10)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .is_empty()
    );
    assert_eq!(
        store
            .failed_jobs_for_tenant(&acme, 10)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .len(),
        1
    );
}

#[tokio::test]
async fn live_sql_claim_can_cancel_and_stale_claim_cannot() {
    let store = store().await;
    let job = Job::new("cancellable", serde_json::json!({})).with_max_attempts(2);
    let id = job.id;
    store
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let first = store
        .claim("worker-1", 1, Duration::from_millis(1))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(first.len(), 1);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let second = store
        .claim("worker-2", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].attempts, first[0].attempts + 1);
    assert!(
        matches!(store.cancel_claim(&first[0]).await, Err(JobError::LeaseLost(found)) if found == id),
        "a stale claim must not cancel the reclaimed job"
    );
    assert_eq!(
        store.state_of(id).await.unwrap_or_default(),
        Some(JobState::Running)
    );
    store
        .cancel_claim(&second[0])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        store.state_of(id).await.unwrap_or_default(),
        Some(JobState::Cancelled)
    );
    assert!(
        matches!(store.cancel_claim(&second[0]).await, Err(JobError::AlreadyFinished(found)) if found == id),
        "a finished job reports AlreadyFinished, not a lease failure"
    );
    let mut missing = Job::new("missing", serde_json::json!({}));
    missing.state = JobState::Running;
    missing.attempts = 1;
    missing.lease_until = Some(
        jiff::Timestamp::now()
            .saturating_add(jiff::SignedDuration::from_secs(60))
            .unwrap_or(jiff::Timestamp::MAX),
    );
    assert!(
        matches!(store.cancel_claim(&missing).await, Err(JobError::UnknownJob(found)) if found == missing.id),
        "a well-formed claim for a missing job is unknown"
    );
}

#[tokio::test]
async fn expired_sql_claim_cannot_cancel() {
    let store = store().await;
    let job = Job::new("expiring", serde_json::json!({}));
    let id = job.id;
    store
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = store
        .claim("worker", 1, Duration::from_millis(1))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(
        matches!(store.cancel_claim(&claimed[0]).await, Err(JobError::LeaseLost(found)) if found == id),
        "an expired lease must not cancel through the fenced path"
    );
    assert_eq!(
        store.state_of(id).await.unwrap_or_default(),
        Some(JobState::Running)
    );
    // The ID-based privileged path still cancels the expired lease.
    store
        .cancel(id)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        store.state_of(id).await.unwrap_or_default(),
        Some(JobState::Cancelled)
    );
}

#[tokio::test]
async fn sql_cancel_claim_cancels_chain_dependents() {
    let store = store().await;
    let batch = store
        .enqueue_chain(vec![
            Job::new("step-a", serde_json::json!({})),
            Job::new("step-b", serde_json::json!({})),
            Job::new("step-c", serde_json::json!({})),
        ])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = store
        .claim("worker", 10, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    store
        .cancel_claim(&claimed[0])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let status = store
        .batch_status(batch)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .unwrap_or_else(|| panic!("batch must exist"));
    assert_eq!(status.cancelled, 3);
    assert!(status.is_finished());
}

#[tokio::test]
async fn sql_tenant_cancel_claim_rejects_wrong_tenant_and_stale_claim() {
    let store = store().await;
    let acme = TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
    let job = Job::new("tenant-cancellable", serde_json::json!({})).with_max_attempts(2);
    let id = job.id;
    store
        .enqueue_for_tenant(&acme, job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let first = store
        .claim_for_tenant(&acme, "one", 1, Duration::from_millis(1))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(first.len(), 1);
    tokio::time::sleep(Duration::from_millis(5)).await;
    let current = store
        .claim_for_tenant(&acme, "two", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(current.len(), 1);
    assert!(
        matches!(
            store.cancel_claim_for_tenant(&globex, &current[0]).await,
            Err(JobError::UnknownJob(found)) if found == id
        ),
        "a claim presented under another tenant is unknown"
    );
    assert!(
        matches!(
            store.cancel_claim_for_tenant(&acme, &first[0]).await,
            Err(JobError::LeaseLost(found)) if found == id
        ),
        "a stale tenant claim must not cancel the reclaimed job"
    );
    assert_eq!(
        store
            .get_for_tenant(&acme, id)
            .await
            .unwrap_or_default()
            .map(|job| job.state),
        Some(JobState::Running)
    );
    store
        .cancel_claim_for_tenant(&acme, &current[0])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        store
            .get_for_tenant(&acme, id)
            .await
            .unwrap_or_default()
            .map(|job| job.state),
        Some(JobState::Cancelled)
    );
}

#[tokio::test]
async fn sql_id_cancel_still_cancels_a_live_lease() {
    let store = store().await;
    let job = Job::new("live-lease", serde_json::json!({}));
    let id = job.id;
    store
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let _claimed = store
        .claim("worker", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .cancel(id)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        store.state_of(id).await.unwrap_or_default(),
        Some(JobState::Cancelled)
    );
}

#[tokio::test]
async fn sql_forged_attempt_cannot_cancel_another_workers_claim() {
    let store = store().await;
    let job = Job::new("live-lease", serde_json::json!({}));
    let id = job.id;
    store
        .enqueue(job)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let claimed = store
        .claim("worker-1", 1, Duration::from_secs(60))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(claimed.len(), 1);
    let mut forged = claimed[0].clone();
    forged.attempts = forged.attempts.saturating_add(1);
    assert!(
        matches!(store.cancel_claim(&forged).await, Err(JobError::LeaseLost(found)) if found == id),
        "a claim with a different attempt number must not cancel"
    );
    assert_eq!(
        store.state_of(id).await.unwrap_or_default(),
        Some(JobState::Running)
    );
    store
        .cancel_claim(&claimed[0])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        store.state_of(id).await.unwrap_or_default(),
        Some(JobState::Cancelled)
    );
}
