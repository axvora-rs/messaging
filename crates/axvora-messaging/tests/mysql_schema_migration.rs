//! Exercises MySQL's implicit DDL commits against test-owned databases.
#![cfg(feature = "mysql")]

use axvora_messaging::{Inbox, MessagingError, TenantInbox, sql::mysql::Store};
use axvora_tenancy::TenantId;
use sqlx::{AssertSqlSafe, MySqlPool, mysql::MySqlConnectOptions};
use std::{error::Error, str::FromStr};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn Error + Send + Sync>>;

async fn reject_tampered_column(
    pool: &MySqlPool,
    store: &Store,
    tamper: &'static str,
    restore: &'static str,
    expected_version: i64,
) -> TestResult {
    sqlx::query(tamper).execute(pool).await?;
    assert!(matches!(
        store.install().await,
        Err(MessagingError::SchemaMismatch)
    ));
    let version: i64 = sqlx::query_scalar("SELECT MAX(version) FROM axvora_messaging_schema")
        .fetch_one(pool)
        .await?;
    assert_eq!(version, expected_version);
    sqlx::query(restore).execute(pool).await?;
    Ok(())
}

async fn run_upgrade(pool: &MySqlPool, partial: bool) -> TestResult {
    let store = Store::new(pool.clone());
    store.install().await?;
    // Reconstruct the original version-1 tables, using a non-UTF-8
    // character set to verify that ALTER converts stored characters.
    for sql in [
        "ALTER TABLE axvora_inbox MODIFY COLUMN topic VARCHAR(255) CHARACTER SET latin1 COLLATE latin1_swedish_ci NOT NULL",
        "ALTER TABLE axvora_inbox_tenant MODIFY COLUMN topic VARCHAR(255) CHARACTER SET latin1 COLLATE latin1_swedish_ci NOT NULL",
        "DROP TABLE axvora_messaging_schema",
        "CREATE TABLE axvora_messaging_schema (version BIGINT PRIMARY KEY CHECK (version = 1))",
        "INSERT INTO axvora_messaging_schema (version) VALUES (1)",
    ] {
        sqlx::query(sql).execute(pool).await?;
    }
    // An unexpected legacy shape must fail before any column is converted.
    reject_tampered_column(
        pool,
        &store,
        "ALTER TABLE axvora_inbox_tenant MODIFY COLUMN topic VARCHAR(100) CHARACTER SET latin1 NOT NULL",
        "ALTER TABLE axvora_inbox_tenant MODIFY COLUMN topic VARCHAR(255) CHARACTER SET latin1 NOT NULL",
        1,
    )
    .await?;
    let tenant = TenantId::new("acme")?;
    let id = Uuid::new_v4();
    assert!(store.record(id, "café").await?);
    assert!(store.record_for_tenant(&tenant, id, "café").await?);

    if partial {
        // Simulate interruption after the first column and after staging
        // the version table, before the atomic rename.
        sqlx::query("ALTER TABLE axvora_inbox MODIFY COLUMN topic VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL")
            .execute(pool)
            .await?;
        sqlx::query("CREATE TABLE axvora_messaging_schema_v2 (version BIGINT PRIMARY KEY CHECK (version = 2))")
            .execute(pool)
            .await?;
        sqlx::query("INSERT INTO axvora_messaging_schema_v2 (version) VALUES (2)")
            .execute(pool)
            .await?;
    }
    store.install().await?;
    store.install().await?;
    let version: i64 = sqlx::query_scalar("SELECT MAX(version) FROM axvora_messaging_schema")
        .fetch_one(pool)
        .await?;
    assert_eq!(version, 2);
    assert!(store.is_recorded(id, "café").await?);
    assert!(store.is_recorded_for_tenant(&tenant, id, "café").await?);
    // A version marker alone must not make an incompatible schema acceptable.
    for (tamper, restore) in [
        (
            "ALTER TABLE axvora_inbox MODIFY COLUMN topic VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL",
            "ALTER TABLE axvora_inbox MODIFY COLUMN topic VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL",
        ),
        (
            "ALTER TABLE axvora_inbox MODIFY COLUMN topic VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL",
            "ALTER TABLE axvora_inbox MODIFY COLUMN topic VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL",
        ),
        (
            "ALTER TABLE axvora_inbox MODIFY COLUMN topic CHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL",
            "ALTER TABLE axvora_inbox MODIFY COLUMN topic VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL",
        ),
        (
            "ALTER TABLE axvora_inbox MODIFY COLUMN topic VARCHAR(255) CHARACTER SET latin1 COLLATE latin1_bin NOT NULL",
            "ALTER TABLE axvora_inbox MODIFY COLUMN topic VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL",
        ),
        (
            "ALTER TABLE axvora_inbox DROP PRIMARY KEY, MODIFY COLUMN topic VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL",
            "ALTER TABLE axvora_inbox MODIFY COLUMN topic VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL, ADD PRIMARY KEY (topic, message_id)",
        ),
    ] {
        reject_tampered_column(pool, &store, tamper, restore, 2).await?;
    }
    assert!(!store.record(id, "café").await?);
    assert!(!store.record_for_tenant(&tenant, id, "café").await?);
    for topic in ["Café", "café ", "cafe\u{301}", "📦"] {
        assert!(!store.is_recorded(id, topic).await?);
        assert!(!store.is_recorded_for_tenant(&tenant, id, topic).await?);
        assert!(store.record(id, topic).await?);
        assert!(store.record_for_tenant(&tenant, id, topic).await?);
        assert!(!store.record(id, topic).await?);
        assert!(!store.record_for_tenant(&tenant, id, topic).await?);
    }
    // A crash after the rename may leave the old version table behind.
    sqlx::query(
        "CREATE TABLE axvora_messaging_schema_v1 (version BIGINT PRIMARY KEY CHECK (version = 1))",
    )
    .execute(pool)
    .await?;
    sqlx::query("INSERT INTO axvora_messaging_schema_v1 (version) VALUES (1)")
        .execute(pool)
        .await?;
    store.install().await?;
    let backups: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'axvora_messaging_schema_v1'",
    )
    .fetch_one(pool)
    .await?;
    assert_eq!(backups, 0);
    Ok(())
}

async fn run_empty_legacy_upgrade(pool: &MySqlPool) -> TestResult {
    let store = Store::new(pool.clone());
    store.install().await?;
    // A v1 installer can stop after creating the ledger, before inserting 1.
    for sql in [
        "ALTER TABLE axvora_inbox MODIFY COLUMN topic VARCHAR(255) CHARACTER SET latin1 NOT NULL",
        "ALTER TABLE axvora_inbox_tenant MODIFY COLUMN topic VARCHAR(255) CHARACTER SET latin1 NOT NULL",
        "DROP TABLE axvora_messaging_schema",
        "CREATE TABLE axvora_messaging_schema (version BIGINT PRIMARY KEY CHECK (version = 1))",
    ] {
        sqlx::query(sql).execute(pool).await?;
    }
    let tenant = TenantId::new("acme")?;
    let id = Uuid::new_v4();
    assert!(store.record(id, "café").await?);
    assert!(store.record_for_tenant(&tenant, id, "café").await?);
    // A corrupted staged ledger must never replace the active ledger.
    sqlx::query("CREATE TABLE axvora_messaging_schema_v2 (version BIGINT PRIMARY KEY)")
        .execute(pool)
        .await?;
    sqlx::query("INSERT INTO axvora_messaging_schema_v2 VALUES (1), (2)")
        .execute(pool)
        .await?;
    assert!(matches!(
        store.install().await,
        Err(MessagingError::SchemaMismatch)
    ));
    let active_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM axvora_messaging_schema")
        .fetch_one(pool)
        .await?;
    assert_eq!(active_rows, 0);
    sqlx::query("DROP TABLE axvora_messaging_schema_v2")
        .execute(pool)
        .await?;
    store.install().await?;
    store.install().await?;
    let version: i64 = sqlx::query_scalar("SELECT MAX(version) FROM axvora_messaging_schema")
        .fetch_one(pool)
        .await?;
    assert_eq!(version, 2);
    assert!(store.is_recorded(id, "café").await?);
    assert!(store.is_recorded_for_tenant(&tenant, id, "café").await?);
    assert!(store.record(id, "Café").await?);
    assert!(store.record_for_tenant(&tenant, id, "Café").await?);
    // Multiple live or backup versions must not be accepted or dropped.
    sqlx::query("DROP TABLE axvora_messaging_schema")
        .execute(pool)
        .await?;
    sqlx::query("CREATE TABLE axvora_messaging_schema (version BIGINT PRIMARY KEY)")
        .execute(pool)
        .await?;
    sqlx::query("INSERT INTO axvora_messaging_schema VALUES (1), (2)")
        .execute(pool)
        .await?;
    assert!(matches!(
        store.install().await,
        Err(MessagingError::SchemaMismatch)
    ));
    sqlx::query("DELETE FROM axvora_messaging_schema WHERE version = 1")
        .execute(pool)
        .await?;
    sqlx::query("CREATE TABLE axvora_messaging_schema_v1 (version BIGINT PRIMARY KEY)")
        .execute(pool)
        .await?;
    sqlx::query("INSERT INTO axvora_messaging_schema_v1 VALUES (0), (1)")
        .execute(pool)
        .await?;
    assert!(matches!(
        store.install().await,
        Err(MessagingError::SchemaMismatch)
    ));
    let backup_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM axvora_messaging_schema_v1")
        .fetch_one(pool)
        .await?;
    assert_eq!(backup_rows, 2);
    sqlx::query("DROP TABLE axvora_messaging_schema_v1")
        .execute(pool)
        .await?;
    store.install().await?;
    Ok(())
}

/// Requires a disposable server and permission to create and drop databases.
#[tokio::test]
#[ignore = "requires AXVORA_TEST_MYSQL_URL pointing to a disposable server"]
async fn mysql_version_one_upgrade_and_interrupted_ddl() -> TestResult {
    let url = std::env::var("AXVORA_TEST_MYSQL_URL")?;
    let options = MySqlConnectOptions::from_str(&url)?;
    let admin = MySqlPool::connect_with(options.clone()).await?;
    for scenario in [None, Some(false), Some(true)] {
        let database = format!("axvora_test_{}", Uuid::new_v4().simple());
        sqlx::query(AssertSqlSafe(format!(
            "CREATE DATABASE `{database}` CHARACTER SET latin1 COLLATE latin1_swedish_ci"
        )))
        .execute(&admin)
        .await?;
        let result: TestResult = async {
            let pool = MySqlPool::connect_with(options.clone().database(&database)).await?;
            let test_pool = pool.clone();
            let result = tokio::spawn(async move {
                match scenario {
                    Some(partial) => run_upgrade(&test_pool, partial).await,
                    None => run_empty_legacy_upgrade(&test_pool).await,
                }
            })
            .await;
            pool.close().await;
            result?
        }
        .await;
        // Only the uniquely named database created by this test is removed.
        let cleanup = sqlx::query(AssertSqlSafe(format!("DROP DATABASE `{database}`")))
            .execute(&admin)
            .await;
        result?;
        cleanup?;
    }
    admin.close().await;
    Ok(())
}
