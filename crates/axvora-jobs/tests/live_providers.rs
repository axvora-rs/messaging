//! Live-provider verification for the versioned jobs schema (entry 12):
//! the generated `unique_scope` column and active-unique index must behave
//! identically on real PostgreSQL/MySQL, and `install()` must be idempotent
//! at the current schema version.
//!
//! Run with explicitly ignored tests and provider URLs, for example:
//! `AXVORA_TEST_POSTGRES_URL=postgres://axvora:pw@127.0.0.1:55432/axvora`
//! `cargo test -p axvora-jobs --features postgres,mysql --test live_providers -- --ignored`
#![cfg(any(feature = "postgres", feature = "mysql"))]

use std::time::Duration;

use axvora_jobs::{Job, JobError, JobQueue};

async fn unique_keys_are_exact<Q: JobQueue>(queue: &Q) -> Result<(), Box<dyn std::error::Error>> {
    let keys = ["Case", "case", "case ", "é", "e\u{301}", "😀", "😁"];
    for key in keys {
        queue
            .enqueue(Job::new("exact_key", serde_json::json!({})).with_unique_key(key))
            .await?;
        assert!(matches!(
            queue
                .enqueue(Job::new("exact_key", serde_json::json!({})).with_unique_key(key))
                .await,
            Err(JobError::DuplicateUniqueJob)
        ));
    }
    let claimed = queue
        .claim("exact-worker", keys.len(), Duration::from_secs(60))
        .await?;
    let mut actual: Vec<_> = claimed
        .iter()
        .filter_map(|job| job.unique_key.as_deref())
        .collect();
    actual.sort_unstable();
    let mut expected = keys.to_vec();
    expected.sort_unstable();
    assert_eq!(actual, expected);
    for job in claimed {
        queue.complete(job.id).await?;
    }
    Ok(())
}

async fn unique_key_lifecycle<Q: Install + JobQueue>(
    queue: &Q,
) -> Result<(), Box<dyn std::error::Error>> {
    queue.install().await?;
    // Idempotent at the current recorded version.
    queue.install().await?;

    let job = Job::new("live_probe", serde_json::json!({"n": 1})).with_unique_key("live-key");
    let first_id = job.id;
    queue.enqueue(job).await?;
    let duplicate = Job::new("live_probe", serde_json::json!({"n": 2})).with_unique_key("live-key");
    assert!(
        matches!(
            queue.enqueue(duplicate).await,
            Err(JobError::DuplicateUniqueJob)
        ),
        "second active job with the same unique key must be refused"
    );

    let claimed = queue
        .claim("live-worker", 4, Duration::from_secs(60))
        .await?;
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, first_id);
    queue.complete(first_id).await?;

    // Terminal state frees the key through the generated unique_scope.
    let reused = Job::new("live_probe", serde_json::json!({"n": 3})).with_unique_key("live-key");
    queue.enqueue(reused).await?;
    Ok(())
}

trait Install: JobQueue {
    async fn install(&self) -> Result<(), JobError>;
}

#[cfg(feature = "postgres")]
impl Install for axvora_jobs::sql::postgres::Store {
    async fn install(&self) -> Result<(), JobError> {
        axvora_jobs::sql::postgres::Store::install(self).await
    }
}

#[cfg(feature = "mysql")]
impl Install for axvora_jobs::sql::mysql::Store {
    async fn install(&self) -> Result<(), JobError> {
        axvora_jobs::sql::mysql::Store::install(self).await
    }
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires AXVORA_TEST_POSTGRES_URL pointing at a disposable database"]
async fn postgres_unique_key_lifecycle_on_live_provider() -> Result<(), Box<dyn std::error::Error>>
{
    use axvora_jobs::sql::postgres::Store;
    let url = std::env::var("AXVORA_TEST_POSTGRES_URL")?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    sqlx::query("DROP TABLE IF EXISTS axvora_jobs, axvora_jobs_schema")
        .execute(&pool)
        .await?;
    let store = Store::new(pool);
    store.install().await?;
    // PostgreSQL upgrades the constrained version table transactionally.
    sqlx::query("DROP TABLE axvora_jobs_schema")
        .execute(store.pool())
        .await?;
    sqlx::query("CREATE TABLE axvora_jobs_schema (version BIGINT PRIMARY KEY CHECK (version = 5))")
        .execute(store.pool())
        .await?;
    sqlx::query("INSERT INTO axvora_jobs_schema (version) VALUES (5)")
        .execute(store.pool())
        .await?;
    store.install().await?;
    let version: i64 = sqlx::query_scalar("SELECT version FROM axvora_jobs_schema")
        .fetch_one(store.pool())
        .await?;
    assert_eq!(version, 6);
    sqlx::query("DROP TABLE axvora_jobs_schema")
        .execute(store.pool())
        .await?;
    sqlx::query("CREATE TABLE axvora_jobs_schema (version BIGINT PRIMARY KEY CHECK (version = 5))")
        .execute(store.pool())
        .await?;
    store.install().await?;
    unique_keys_are_exact(&store).await?;
    unique_key_lifecycle(&store).await
}

#[cfg(feature = "mysql")]
#[tokio::test]
#[ignore = "requires AXVORA_TEST_MYSQL_URL pointing at a disposable database"]
async fn mysql_unique_key_lifecycle_on_live_provider() -> Result<(), Box<dyn std::error::Error>> {
    use axvora_jobs::sql::mysql::Store;
    let url = std::env::var("AXVORA_TEST_MYSQL_URL")?;
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    sqlx::query("DROP TABLE IF EXISTS axvora_jobs, axvora_jobs_schema")
        .execute(&pool)
        .await?;
    let store = Store::new(pool);
    store.install().await?;
    // A competing installer must fail before it changes the schema.
    let mut lock_owner = store.pool().acquire().await?;
    let locked: Option<i64> = sqlx::query_scalar(
        "SELECT GET_LOCK(SHA2(CONCAT(DATABASE(), ':axvora_jobs_schema'), 256), 0)",
    )
    .fetch_one(&mut *lock_owner)
    .await?;
    assert_eq!(locked, Some(1));
    assert!(matches!(
        store.install().await,
        Err(JobError::Storage { .. })
    ));
    let released: Option<i64> = sqlx::query_scalar(
        "SELECT RELEASE_LOCK(SHA2(CONCAT(DATABASE(), ':axvora_jobs_schema'), 256))",
    )
    .fetch_one(&mut *lock_owner)
    .await?;
    assert_eq!(released, Some(1));
    drop(lock_owner);
    // The entire migration uses one connection, even with a small pool.
    let single_pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await?;
    Store::new(single_pool.clone()).install().await?;
    single_pool.close().await;
    // An older installer can leave an empty table with its old CHECK.
    sqlx::query("DROP TABLE axvora_jobs_schema")
        .execute(store.pool())
        .await?;
    sqlx::query("CREATE TABLE axvora_jobs_schema (version BIGINT PRIMARY KEY CHECK (version = 5))")
        .execute(store.pool())
        .await?;
    store.install().await?;
    // Reconstruct the version-5 schema with a legacy character set, including
    // a non-ASCII row. DDL conversion must preserve the value and index.
    sqlx::query("ALTER TABLE axvora_jobs MODIFY COLUMN unique_key VARCHAR(128) CHARACTER SET latin1 COLLATE latin1_swedish_ci")
        .execute(store.pool()).await?;
    sqlx::query("DROP TABLE axvora_jobs_schema")
        .execute(store.pool())
        .await?;
    sqlx::query("CREATE TABLE axvora_jobs_schema (version BIGINT PRIMARY KEY CHECK (version = 5))")
        .execute(store.pool())
        .await?;
    sqlx::query("INSERT INTO axvora_jobs_schema (version) VALUES (5)")
        .execute(store.pool())
        .await?;
    let legacy_id = Job::new("legacy", serde_json::json!({})).id;
    sqlx::query("INSERT INTO axvora_jobs (id, kind, payload, state, attempts, max_attempts, created_at, unique_key) VALUES (?, 'legacy', '{}', 'pending', 0, 1, 0, CONVERT(0x68E96C6C6F USING latin1))")
        .bind(legacy_id.to_string()).execute(store.pool()).await?;
    // A conflicting backup must leave the live version untouched.
    sqlx::query("CREATE TABLE axvora_jobs_schema_previous (version BIGINT PRIMARY KEY)")
        .execute(store.pool())
        .await?;
    assert!(matches!(
        store.install().await,
        Err(JobError::SchemaMismatch)
    ));
    let version: i64 = sqlx::query_scalar("SELECT version FROM axvora_jobs_schema")
        .fetch_one(store.pool())
        .await?;
    assert_eq!(version, 5);
    sqlx::query("DROP TABLE axvora_jobs_schema_previous")
        .execute(store.pool())
        .await?;
    // Resume after staging the new version but before the atomic rename.
    sqlx::query(
        "CREATE TABLE axvora_jobs_schema_next (version BIGINT PRIMARY KEY CHECK (version = 6))",
    )
    .execute(store.pool())
    .await?;
    sqlx::query("INSERT INTO axvora_jobs_schema_next (version) VALUES (6)")
        .execute(store.pool())
        .await?;
    store.install().await?;
    let version: i64 = sqlx::query_scalar("SELECT version FROM axvora_jobs_schema")
        .fetch_one(store.pool())
        .await?;
    assert_eq!(version, 6);
    let key: String = sqlx::query_scalar("SELECT unique_key FROM axvora_jobs WHERE id = ?")
        .bind(legacy_id.to_string())
        .fetch_one(store.pool())
        .await?;
    assert_eq!(key, "héllo");
    // The migrated index must enforce duplicates even for writers that bypass
    // the queue's duplicate check.
    let duplicate = sqlx::query("INSERT INTO axvora_jobs (id, kind, payload, state, attempts, max_attempts, created_at, unique_key) VALUES (?, 'legacy', '{}', 'pending', 0, 1, 0, ?)")
        .bind(Job::new("legacy", serde_json::json!({})).id.to_string())
        .bind("héllo")
        .execute(store.pool())
        .await;
    assert!(
        duplicate.as_ref().is_err_and(|error| error
            .as_database_error()
            .is_some_and(|error| error.is_unique_violation())),
        "the active unique index must reject the duplicate"
    );
    // Simulate interruption after the ALTER but before recording version 6.
    sqlx::query("DROP TABLE axvora_jobs_schema")
        .execute(store.pool())
        .await?;
    sqlx::query("CREATE TABLE axvora_jobs_schema (version BIGINT PRIMARY KEY CHECK (version = 5))")
        .execute(store.pool())
        .await?;
    sqlx::query("INSERT INTO axvora_jobs_schema (version) VALUES (5)")
        .execute(store.pool())
        .await?;
    store.install().await?;
    // Resume cleanup if interrupted after the atomic rename.
    sqlx::query(
        "CREATE TABLE axvora_jobs_schema_previous (version BIGINT PRIMARY KEY CHECK (version = 5))",
    )
    .execute(store.pool())
    .await?;
    sqlx::query("INSERT INTO axvora_jobs_schema_previous (version) VALUES (5)")
        .execute(store.pool())
        .await?;
    store.install().await?;
    let backup_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'axvora_jobs_schema_previous'",
    )
    .fetch_one(store.pool())
    .await?;
    assert_eq!(backup_count, 0);
    let claimed = store
        .claim("legacy-worker", 1, Duration::from_secs(60))
        .await?;
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].unique_key.as_deref(), Some("héllo"));
    store.complete(legacy_id).await?;
    unique_keys_are_exact(&store).await?;

    let mut transaction = store.pool().begin().await?;
    store
        .enqueue_in(
            &mut transaction,
            Job::new("tx", serde_json::json!({})).with_unique_key("Tx"),
        )
        .await?;
    store
        .enqueue_in(
            &mut transaction,
            Job::new("tx", serde_json::json!({})).with_unique_key("tx "),
        )
        .await?;
    assert!(matches!(
        store
            .enqueue_in(
                &mut transaction,
                Job::new("tx", serde_json::json!({})).with_unique_key("Tx")
            )
            .await,
        Err(JobError::DuplicateUniqueJob)
    ));
    transaction.rollback().await?;
    unique_key_lifecycle(&store).await
}
