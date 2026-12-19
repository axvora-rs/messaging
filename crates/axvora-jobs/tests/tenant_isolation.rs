#![cfg(feature = "sqlite")]

use axvora_jobs::{Job, JobError, JobState, TenantJobQueue, sql::sqlite::Store};
use axvora_tenancy::TenantId;

#[tokio::test]
async fn sqlite_jobs_tenant_isolation_claim_cancel_and_reopen()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("jobs_tenant.sqlite3");
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&path)
                .create_if_missing(true),
        )
        .await?;
    let store = Store::new(pool);
    store.install().await?;

    let tenant_a = TenantId::new("tenant-a")?;
    let tenant_b = TenantId::new("tenant-b")?;

    let job_a = Job::new("export_data", serde_json::json!({"report": "sales"}));
    let job_b = Job::new("export_data", serde_json::json!({"report": "audit"}));
    let id_a = job_a.id;
    let id_b = job_b.id;

    // Enqueue for separate tenants
    store.enqueue_for_tenant(&tenant_a, job_a).await?;
    store.enqueue_for_tenant(&tenant_b, job_b).await?;

    // Cross-tenant get returns None
    assert!(store.get_for_tenant(&tenant_a, id_b).await?.is_none());
    assert!(store.get_for_tenant(&tenant_b, id_a).await?.is_none());

    // Own tenant get succeeds
    let fetched_a = store
        .get_for_tenant(&tenant_a, id_a)
        .await?
        .ok_or_else(|| std::io::Error::other("job a exists"))?;
    assert_eq!(fetched_a.id, id_a);
    assert_eq!(fetched_a.tenant_id.as_ref(), Some(&tenant_a));

    // Cross-tenant completion / cancellation rejected
    assert!(matches!(
        store
            .complete_claim_for_tenant(
                &tenant_a,
                &Job {
                    id: id_b,
                    tenant_id: Some(tenant_b.clone()),
                    ..Job::new("export_data", serde_json::json!({}))
                },
            )
            .await,
        Err(JobError::UnknownJob(_))
    ));
    assert!(matches!(
        store.cancel_for_tenant(&tenant_a, id_b).await,
        Err(JobError::UnknownJob(_))
    ));

    // Claim tenant A's job
    let claimed = store
        .claim_for_tenant(
            &tenant_a,
            "worker-1",
            10,
            std::time::Duration::from_secs(60),
        )
        .await?;
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, id_a);

    // Own tenant progress and completion
    store
        .progress_for_tenant(&tenant_a, id_a, 50, Some("halfway"))
        .await?;
    let in_progress = store
        .get_for_tenant(&tenant_a, id_a)
        .await?
        .ok_or_else(|| std::io::Error::other("job a exists"))?;
    assert_eq!(in_progress.progress, 50);

    store
        .complete_claim_for_tenant(&tenant_a, &claimed[0])
        .await?;
    let completed_a = store
        .get_for_tenant(&tenant_a, id_a)
        .await?
        .ok_or_else(|| std::io::Error::other("job a exists"))?;
    assert_eq!(completed_a.state, JobState::Succeeded);

    // Cancel tenant B's job
    store.cancel_for_tenant(&tenant_b, id_b).await?;
    let cancelled_b = store
        .get_for_tenant(&tenant_b, id_b)
        .await?
        .ok_or_else(|| std::io::Error::other("job b exists"))?;
    assert_eq!(cancelled_b.state, JobState::Cancelled);

    Ok(())
}
