#![cfg(feature = "sqlite")]

use uuid::Uuid;

use axvora_messaging::{
    MessagingError, Outbox, OutboxMessage, TenantInbox, TenantOutbox, sql::sqlite::Store,
};
use axvora_tenancy::TenantId;

#[tokio::test]
async fn sqlite_messaging_tenant_isolation_outbox_and_inbox()
-> Result<(), Box<dyn std::error::Error>> {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await?;
    let store = Store::new(pool);
    store.install().await?;

    let acme = TenantId::new("acme")?;
    let globex = TenantId::new("globex")?;

    // 1. Tenant outbox enqueues verified tenant
    let message_acme = OutboxMessage::new("orders.created", serde_json::json!({"item": "anvil"}));
    store.enqueue_for_tenant(&acme, message_acme).await?;

    // 2. Outbox rejects tenant mismatch
    let mismatched = OutboxMessage::new("orders.created", serde_json::json!({"item": "bomb"}))
        .with_tenant("globex");
    assert!(matches!(
        store.enqueue_for_tenant(&acme, mismatched).await,
        Err(MessagingError::TenantMismatch)
    ));

    // 3. Verify pending outbox records
    let pending = store.pending(10).await?;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].tenant.as_deref(), Some("acme"));

    // 4. Tenant inbox deduplicates per tenant and topic
    let shared_id = Uuid::new_v4();
    let topic = "notifications.sent";

    // Acme consumes first time -> true (not duplicate)
    assert!(store.record_for_tenant(&acme, shared_id, topic).await?);
    // Acme consumes second time -> false (duplicate suppressed)
    assert!(!store.record_for_tenant(&acme, shared_id, topic).await?);

    // Globex consumes same message ID -> true (isolated from acme)
    assert!(store.record_for_tenant(&globex, shared_id, topic).await?);
    // Globex second time -> false (duplicate suppressed)
    assert!(!store.record_for_tenant(&globex, shared_id, topic).await?);

    Ok(())
}
