//! Live-provider verification of the versioned messaging schema:
//! `install()` must succeed on real PostgreSQL/MySQL (including the
//! MySQL index existence check) and stay idempotent.
//!
//! Run with explicitly ignored tests and provider URLs, for example:
//! `AXVORA_TEST_POSTGRES_URL=postgres://axvora:pw@127.0.0.1:55432/axvora`
//! `cargo test -p axvora-messaging --features postgres,mysql --test live_providers -- --ignored`
#![cfg(any(
    all(feature = "postgres", feature = "mysql"),
    feature = "postgres",
    feature = "mysql"
))]

use axvora_messaging::{Outbox, OutboxMessage};

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires AXVORA_TEST_POSTGRES_URL pointing at a disposable database"]
async fn postgres_messaging_install_on_live_provider() -> Result<(), Box<dyn std::error::Error>> {
    use axvora_messaging::sql::postgres::Store;
    let Ok(url) = std::env::var("AXVORA_TEST_POSTGRES_URL") else {
        return Ok(());
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    for table in [
        "axvora_outbox",
        "axvora_inbox",
        "axvora_dead_letters",
        "axvora_messaging_schema",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
            .execute(&pool)
            .await?;
    }
    let store = Store::new(pool.clone());
    store.install().await?;
    store.install().await?;
    // Reinstall after dropping the index and version record recreates both.
    sqlx::query("DROP INDEX IF EXISTS axvora_outbox_due")
        .execute(&pool)
        .await?;
    sqlx::query("DELETE FROM axvora_messaging_schema")
        .execute(&pool)
        .await?;
    store.install().await?;
    store
        .enqueue(OutboxMessage::new(
            "live.probe",
            serde_json::json!({"ok": true}),
        ))
        .await?;
    assert_eq!(store.pending(10).await?.len(), 1);
    Ok(())
}

#[cfg(feature = "mysql")]
#[tokio::test]
#[ignore = "requires AXVORA_TEST_MYSQL_URL pointing at a disposable database"]
async fn mysql_messaging_install_on_live_provider() -> Result<(), Box<dyn std::error::Error>> {
    use axvora_messaging::sql::mysql::Store;
    let Ok(url) = std::env::var("AXVORA_TEST_MYSQL_URL") else {
        return Ok(());
    };
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    for table in [
        "axvora_outbox",
        "axvora_inbox",
        "axvora_dead_letters",
        "axvora_messaging_schema",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
            .execute(&pool)
            .await?;
    }
    let store = Store::new(pool.clone());
    store.install().await?;
    store.install().await?;
    sqlx::query("DROP INDEX axvora_outbox_due ON axvora_outbox")
        .execute(&pool)
        .await?;
    sqlx::query("DELETE FROM axvora_messaging_schema")
        .execute(&pool)
        .await?;
    store.install().await?;
    store
        .enqueue(OutboxMessage::new(
            "live.probe",
            serde_json::json!({"ok": true}),
        ))
        .await?;
    assert_eq!(store.pending(10).await?.len(), 1);
    Ok(())
}
