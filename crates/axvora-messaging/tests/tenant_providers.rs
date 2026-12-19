//! Shared tenant isolation checks for SQL messaging stores.
#![cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]

use axvora_messaging::{Inbox, MessagingError, OutboxMessage, TenantInbox, TenantOutbox};
use axvora_tenancy::TenantId;
use uuid::Uuid;

macro_rules! check_store {
    ($store:expr) => {{
        let store = $store;
        store.install().await?;
        let a = TenantId::new(format!("a-{}", Uuid::new_v4().simple()))?;
        let b = TenantId::new(format!("b-{}", Uuid::new_v4().simple()))?;
        let id = Uuid::new_v4();
        assert!(store.record(id, "orders.created").await?);
        assert!(
            !store
                .is_recorded_for_tenant(&a, id, "orders.created")
                .await?
        );
        assert!(store.record_for_tenant(&a, id, "orders.created").await?);
        assert!(
            !store
                .is_recorded_for_tenant(&b, id, "orders.created")
                .await?
        );
        assert!(store.record_for_tenant(&b, id, "orders.created").await?);
        assert!(!store.record_for_tenant(&a, id, "orders.created").await?);
        assert!(!store.record(id, "orders.created").await?);
        assert!(store.record_for_tenant(&a, id, "orders.cancelled").await?);

        // Topic identity is byte-exact, including case, trailing spaces and
        // distinct Unicode representations. A duplicate remains suppressed.
        let topic_id = Uuid::new_v4();
        for topic in ["Orders", "orders", "orders ", "café", "cafe\u{301}", "📦"] {
            assert!(!store.is_recorded(topic_id, topic).await?);
            assert!(!store.is_recorded_for_tenant(&a, topic_id, topic).await?);
            assert!(store.record(topic_id, topic).await?);
            assert!(store.record_for_tenant(&a, topic_id, topic).await?);
            assert!(store.is_recorded(topic_id, topic).await?);
            assert!(store.is_recorded_for_tenant(&a, topic_id, topic).await?);
            assert!(!store.record(topic_id, topic).await?);
            assert!(!store.record_for_tenant(&a, topic_id, topic).await?);
        }
        let mismatch = OutboxMessage::new("probe", serde_json::json!({})).with_tenant(b.as_str());
        assert!(matches!(
            store.enqueue_for_tenant(&a, mismatch).await,
            Err(MessagingError::TenantMismatch)
        ));
        store
            .enqueue_for_tenant(&a, OutboxMessage::new("probe", serde_json::json!({})))
            .await?;

        let mut transaction = store.pool().begin().await?;
        let tx_id = Uuid::new_v4();
        assert!(
            store
                .record_in_for_tenant(&mut transaction, &a, tx_id, "probe")
                .await?
        );
        assert!(
            !store
                .record_in_for_tenant(&mut transaction, &a, tx_id, "probe")
                .await?
        );
        assert!(
            store
                .record_in_for_tenant(&mut transaction, &b, tx_id, "probe")
                .await?
        );
        transaction.rollback().await?;
        assert!(!store.is_recorded_for_tenant(&a, tx_id, "probe").await?);
        assert!(!store.is_recorded_for_tenant(&b, tx_id, "probe").await?);

        let mut transaction = store.pool().begin().await?;
        let mismatch = OutboxMessage::new("probe", serde_json::json!({})).with_tenant(b.as_str());
        assert!(matches!(
            store
                .enqueue_in_for_tenant(&mut transaction, &a, mismatch)
                .await,
            Err(MessagingError::TenantMismatch)
        ));
        store
            .enqueue_in_for_tenant(
                &mut transaction,
                &a,
                OutboxMessage::new("probe", serde_json::json!({})),
            )
            .await?;
        transaction.rollback().await?;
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
    check_store!(axvora_messaging::sql::sqlite::Store::new(pool))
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
    check_store!(axvora_messaging::sql::postgres::Store::new(pool))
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
    check_store!(axvora_messaging::sql::mysql::Store::new(pool))
}
