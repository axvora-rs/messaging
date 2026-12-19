//! Shared tenant isolation checks for SQL job queues.
#![cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]

use std::time::Duration;

use axvora_jobs::{Job, JobError, JobQueue, TenantJobQueue};
use axvora_tenancy::TenantId;
use uuid::Uuid;

macro_rules! check_store {
    ($store:expr) => {{
        let queue = $store;
        queue.install().await?;
        let run = Uuid::new_v4().simple().to_string();
        let a = TenantId::new(format!("a-{run}"))?;
        let b = TenantId::new(format!("b-{run}"))?;
        let key = format!("key-{run}");
        let job_a = Job::new("probe", serde_json::json!({})).with_unique_key(&key);
        let job_b = Job::new("probe", serde_json::json!({})).with_unique_key(&key);
        let unscoped = Job::new("probe", serde_json::json!({})).with_unique_key(&key);
        let (a_id, b_id, unscoped_id) = (job_a.id, job_b.id, unscoped.id);
        queue.enqueue_for_tenant(&a, job_a).await?;
        queue.enqueue_for_tenant(&b, job_b).await?;
        queue.enqueue(unscoped).await?;
        assert!(queue.get_for_tenant(&a, b_id).await?.is_none());
        assert!(queue.get_for_tenant(&b, a_id).await?.is_none());
        assert!(queue.get_for_tenant(&a, unscoped_id).await?.is_none());
        assert!(queue.get_for_tenant(&a, a_id).await?.is_some());
        assert!(matches!(
            queue.cancel_for_tenant(&a, b_id).await,
            Err(JobError::UnknownJob(_))
        ));
        assert!(matches!(
            queue.cancel_for_tenant(&a, unscoped_id).await,
            Err(JobError::UnknownJob(_))
        ));
        for parent in [b_id, unscoped_id] {
            let mut child = Job::new("child", serde_json::json!({}));
            child.depends_on = Some(parent);
            assert!(matches!(
                queue.enqueue_for_tenant(&a, child).await,
                Err(JobError::InvalidJobGroup(_))
            ));
        }
        let claimed = queue
            .claim_for_tenant(&a, "probe", 10, Duration::from_secs(60))
            .await?;
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, a_id);
        assert!(matches!(
            queue.complete_claim_for_tenant(&b, &claimed[0]).await,
            Err(JobError::UnknownJob(_)) | Err(JobError::TenantMismatch)
        ));
        queue.complete_claim_for_tenant(&a, &claimed[0]).await?;
        assert!(queue.get_for_tenant(&b, b_id).await?.is_some());
        Ok::<(), Box<dyn std::error::Error>>(())
    }};
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_tenant_isolation() -> Result<(), Box<dyn std::error::Error>> {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    check_store!(axvora_jobs::sql::sqlite::Store::new(pool))
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires AXVORA_TEST_POSTGRES_URL pointing to a disposable database"]
async fn postgres_tenant_isolation() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("AXVORA_TEST_POSTGRES_URL")?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    check_store!(axvora_jobs::sql::postgres::Store::new(pool))
}

#[cfg(feature = "mysql")]
#[tokio::test]
#[ignore = "requires AXVORA_TEST_MYSQL_URL pointing to a disposable database"]
async fn mysql_tenant_isolation() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("AXVORA_TEST_MYSQL_URL")?;
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    check_store!(axvora_jobs::sql::mysql::Store::new(pool))
}
