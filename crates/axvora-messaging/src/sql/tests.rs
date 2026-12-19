use super::sqlite::Store;
use crate::{
    DeadLetterQueue, Inbox, Outbox, OutboxMessage, PublishContext, Publisher, RelayConfig,
    TenantInbox, TenantOutbox, relay_once,
};
use async_trait::async_trait;
use axvora_tenancy::TenantId;
use jiff::Timestamp;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use uuid::Uuid;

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

struct TogglePublisher {
    fail: AtomicBool,
    calls: AtomicUsize,
}

#[async_trait]
impl Publisher for TogglePublisher {
    async fn publish(
        &self,
        _context: &PublishContext,
        _payload: &serde_json::Value,
    ) -> Result<(), crate::MessagingError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail.load(Ordering::SeqCst) {
            Err(crate::MessagingError::Publish("broker down".to_owned()))
        } else {
            Ok(())
        }
    }

    async fn ack(&self, _message_id: Uuid) -> Result<(), crate::MessagingError> {
        Ok(())
    }
}

#[tokio::test]
async fn sql_outbox_round_trips_and_respects_retry_schedule() {
    let store = store().await;
    let message = OutboxMessage::new("orders.created", serde_json::json!({"id": 1}))
        .with_tenant("acme")
        .with_header("trace", "abc");
    let id = message.id;
    store
        .enqueue(message)
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let pending = store
        .pending(10)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, id);
    assert_eq!(pending[0].tenant.as_deref(), Some("acme"));
    assert_eq!(
        pending[0].headers.get("trace").map(String::as_str),
        Some("abc")
    );

    let future = Timestamp::now()
        .saturating_add(jiff::SignedDuration::from_secs(60))
        .unwrap_or(Timestamp::MAX);
    store
        .mark_failed_with(id, Some(future), "broker down")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        store
            .pending(10)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .is_empty(),
        "not-yet-due retries must not be delivered"
    );

    store
        .mark_published(id)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        store
            .pending(10)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .is_empty()
    );
}

#[tokio::test]
async fn tenant_outbox_enqueues_verified_tenant_in_business_transaction() {
    let store = store().await;
    let tenant = TenantId::new("a".repeat(40)).unwrap_or_else(|error| panic!("{error}"));
    let mut transaction = store
        .pool()
        .begin()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let message = OutboxMessage::new("orders.created", serde_json::json!({"id": 7}));
    store
        .enqueue_in_for_tenant(&mut transaction, &tenant, message)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    transaction
        .commit()
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let pending = store.pending(10).await.unwrap_or_default();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].tenant.as_deref(), Some(tenant.as_str()));
    store
        .enqueue_for_tenant(
            &tenant,
            OutboxMessage::new("orders.created", serde_json::json!({"id": 8})),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(matches!(
        store
            .enqueue_for_tenant(
                &tenant,
                OutboxMessage::new("orders.created", serde_json::json!({})).with_tenant("globex"),
            )
            .await,
        Err(crate::MessagingError::TenantMismatch)
    ));
    assert_eq!(store.pending(10).await.unwrap_or_default().len(), 2);
}

#[tokio::test]
async fn tenant_inbox_deduplicates_per_tenant_and_topic() {
    let store = store().await;
    let acme = TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
    let id = Uuid::new_v4();
    assert!(
        store
            .record_for_tenant(&acme, id, "orders.created")
            .await
            .unwrap_or(false)
    );
    assert!(
        store
            .record_for_tenant(&globex, id, "orders.created")
            .await
            .unwrap_or(false)
    );
    assert!(
        !store
            .record_for_tenant(&acme, id, "orders.created")
            .await
            .unwrap_or(true)
    );
    assert!(
        store
            .is_recorded_for_tenant(&acme, id, "orders.created")
            .await
            .unwrap_or(false)
    );
    assert!(
        !store
            .is_recorded_for_tenant(&acme, id, "orders.cancelled")
            .await
            .unwrap_or(true)
    );

    let rolled_back_id = Uuid::new_v4();
    let mut transaction = store
        .pool()
        .begin()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        store
            .record_in_for_tenant(&mut transaction, &acme, rolled_back_id, "orders.created")
            .await
            .unwrap_or(false)
    );
    transaction
        .rollback()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        !store
            .is_recorded_for_tenant(&acme, rolled_back_id, "orders.created")
            .await
            .unwrap_or(true)
    );
}

#[tokio::test]
async fn outbox_message_commits_or_rolls_back_with_business_transaction() {
    let store = store().await;
    sqlx::query("CREATE TABLE orders (id INTEGER PRIMARY KEY)")
        .execute(store.pool())
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let rolled_back = OutboxMessage::new("orders.created", serde_json::json!({"id": 1}));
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

    let order_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM orders")
        .fetch_one(store.pool())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(order_count, 0);
    assert!(
        store
            .pending(10)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .is_empty()
    );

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
        .enqueue_in(
            &mut transaction,
            OutboxMessage::new("orders.created", serde_json::json!({"id": 2})),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    transaction
        .commit()
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let order_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM orders")
        .fetch_one(store.pool())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(order_count, 1);
    assert_eq!(
        store
            .pending(10)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .len(),
        1
    );
}

#[tokio::test]
async fn sql_inbox_suppresses_duplicates() {
    let store = store().await;
    let id = Uuid::new_v4();
    assert!(
        store
            .record(id, "orders.created")
            .await
            .unwrap_or_else(|error| panic!("{error}"))
    );
    assert!(
        !store
            .record(id, "orders.created")
            .await
            .unwrap_or_else(|error| panic!("{error}"))
    );
    assert!(
        store
            .record(id, "orders.updated")
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        "the same message id on another topic is a distinct delivery"
    );
}

#[tokio::test]
async fn inbox_deduplication_commits_or_rolls_back_with_business_transaction() {
    let store = store().await;
    let id = Uuid::new_v4();
    let mut transaction = store
        .pool()
        .begin()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        store
            .record_in(&mut transaction, id, "orders.created")
            .await
            .unwrap_or_else(|error| panic!("{error}"))
    );
    transaction
        .rollback()
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let mut transaction = store
        .pool()
        .begin()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        store
            .record_in(&mut transaction, id, "orders.created")
            .await
            .unwrap_or_else(|error| panic!("{error}"))
    );
    transaction
        .commit()
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let mut transaction = store
        .pool()
        .begin()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        !store
            .record_in(&mut transaction, id, "orders.created")
            .await
            .unwrap_or_else(|error| panic!("{error}"))
    );
    transaction
        .rollback()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[tokio::test]
async fn sql_dead_letters_can_be_listed_and_requeued() {
    let store = store().await;
    let message = OutboxMessage::new("orders.created", serde_json::json!({"id": 2}));
    let id = message.id;
    store
        .enqueue(message.clone())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .bury(&message, "poison")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .mark_dead_lettered(id, "poison")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let letters = store
        .list(10)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(letters.len(), 1);
    assert_eq!(letters[0].failure, "poison");
    assert!(
        store
            .requeue(id)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
    );
    assert!(
        store
            .list(10)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .is_empty()
    );
    let pending = store
        .pending(10)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].attempts, 0);
}

#[tokio::test]
async fn relay_retries_outages_then_buries_exhausted_messages() {
    let store = store().await;
    let dead = crate::MemoryDeadLetterQueue::new();
    let publisher = TogglePublisher {
        fail: AtomicBool::new(true),
        calls: AtomicUsize::new(0),
    };
    let config = RelayConfig {
        batch: 10,
        max_attempts: 2,
        base_backoff: std::time::Duration::from_millis(1),
        max_backoff: std::time::Duration::from_millis(1),
    };
    store
        .enqueue(OutboxMessage::new("orders.created", serde_json::json!({})))
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let first = relay_once(&store, &dead, &publisher, &config)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(first.retried, 1);
    assert_eq!(dead.len(), 0);

    // The retry delay is fully jittered within 1ms, so wait it out.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let second = relay_once(&store, &dead, &publisher, &config)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(second.dead_lettered, 1);
    assert_eq!(dead.len(), 1);

    publisher.fail.store(false, Ordering::SeqCst);
    let parked = dead
        .list(1)
        .await
        .unwrap_or_default()
        .first()
        .map(|entry| entry.message.id)
        .unwrap_or_default();
    assert!(
        dead.requeue_with_outbox(parked, &store)
            .await
            .unwrap_or_default()
    );
    let third = relay_once(&store, &dead, &publisher, &config)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(third.published, 1);
}

#[tokio::test]
async fn install_records_version_and_is_idempotent() {
    let store = store().await;
    // A second install must succeed and keep exactly one version record.
    store
        .install()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let version: Option<i64> =
        sqlx::query_scalar("SELECT MAX(version) FROM axvora_messaging_schema")
            .fetch_one(store.pool())
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(version, Some(1));
}

#[tokio::test]
async fn install_upgrades_legacy_tables_without_version_record() {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    // Pre-version shape: outbox table exists, no schema record, no index.
    sqlx::query(
        "CREATE TABLE axvora_outbox (
            id VARCHAR(36) PRIMARY KEY,
            topic VARCHAR(255) NOT NULL,
            payload TEXT NOT NULL,
            tenant TEXT,
            headers TEXT NOT NULL,
            state VARCHAR(16) NOT NULL,
            attempts BIGINT NOT NULL,
            created_at BIGINT NOT NULL,
            published_at BIGINT,
            next_attempt_at BIGINT,
            last_error TEXT
        )",
    )
    .execute(&pool)
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    let store = Store::new(pool);
    store
        .install()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    store
        .enqueue(OutboxMessage::new(
            "orders.created",
            serde_json::json!({"id": 3}),
        ))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(store.pending(10).await.unwrap_or_default().len(), 1);
}

#[tokio::test]
async fn install_refuses_unknown_schema_version() {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    sqlx::query("CREATE TABLE axvora_messaging_schema (version BIGINT PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    sqlx::query("INSERT INTO axvora_messaging_schema (version) VALUES (2)")
        .execute(&pool)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let store = Store::new(pool);
    assert!(matches!(
        store.install().await,
        Err(crate::MessagingError::SchemaMismatch)
    ));
}
