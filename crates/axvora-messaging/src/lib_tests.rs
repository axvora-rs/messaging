use super::*;

use async_trait::async_trait;
use uuid::Uuid;

#[test]
fn messaging_protocol_version_is_public_and_current() {
    assert_eq!(MESSAGING_PROTOCOL_VERSION, 1);
}

#[test]
fn outbox_accepts_valid_w3c_trace_context_and_rejects_malformed_values() {
    let message = OutboxMessage::new("orders.created", serde_json::json!({}))
        .with_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        .unwrap_or_else(|error| panic!("{error}"))
        .with_tracestate("vendor=opaque")
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        message.headers.get("traceparent").map(String::as_str),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    );
    assert_eq!(
        message.headers.get("tracestate").map(String::as_str),
        Some("vendor=opaque")
    );
    assert!(matches!(
        OutboxMessage::new("orders.created", serde_json::json!({})).with_traceparent("bad"),
        Err(MessagingError::InvalidTraceContext)
    ));
    assert!(matches!(
        OutboxMessage::new("orders.created", serde_json::json!({})).with_tracestate("bad\x01value"),
        Err(MessagingError::InvalidTraceContext)
    ));
}
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn tenant_inbox_deduplicates_within_tenant_only() {
    let inbox = MemoryInbox::new();
    let acme = axvora_tenancy::TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = axvora_tenancy::TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
    let id = Uuid::new_v4();
    assert!(
        inbox
            .record_for_tenant(&acme, id, "orders.created")
            .await
            .unwrap_or(false)
    );
    assert!(
        inbox
            .record_for_tenant(&globex, id, "orders.created")
            .await
            .unwrap_or(false)
    );
    assert!(
        !inbox
            .record_for_tenant(&acme, id, "orders.created")
            .await
            .unwrap_or(true)
    );
    assert!(
        inbox
            .is_recorded_for_tenant(&acme, id, "orders.created")
            .await
            .unwrap_or(false)
    );
    assert!(
        !inbox
            .is_recorded_for_tenant(&acme, id, "orders.cancelled")
            .await
            .unwrap_or(true)
    );
}

#[tokio::test]
async fn tenant_consumer_rejects_mismatched_event_and_deduplicates_per_tenant() {
    let inbox = MemoryInbox::new();
    let acme = TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
    let id = Uuid::new_v4();
    let handler = CountingHandler {
        calls: Mutex::new(0),
    };
    let acme_event = InboundMessage {
        id,
        tenant: Some(acme.to_string()),
        ..InboundMessage::new("orders.created", serde_json::json!({}))
    };
    assert!(matches!(
        consume_tenant_once(&globex, &inbox, &handler, &acme_event).await,
        Err(MessagingError::TenantMismatch)
    ));
    assert_eq!(
        consume_tenant_once(&acme, &inbox, &handler, &acme_event)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        ConsumeOutcome::Handled
    );
    assert_eq!(
        consume_tenant_once(&acme, &inbox, &handler, &acme_event)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        ConsumeOutcome::Duplicate
    );
    let globex_event = InboundMessage {
        id,
        tenant: Some(globex.to_string()),
        ..InboundMessage::new("orders.created", serde_json::json!({}))
    };
    assert_eq!(
        consume_tenant_once(&globex, &inbox, &handler, &globex_event)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        ConsumeOutcome::Handled
    );
    assert_eq!(
        *handler
            .calls
            .lock()
            .unwrap_or_else(|error| panic!("{error}")),
        2
    );
}

#[tokio::test]
async fn tenant_outbox_assigns_and_validates_event_ownership() {
    let outbox = MemoryOutbox::new();
    let acme = axvora_tenancy::TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
    let globex = axvora_tenancy::TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
    let acme_message = OutboxMessage::new("orders.created", serde_json::json!({"id": 1}));
    let globex_message = OutboxMessage::new("orders.created", serde_json::json!({"id": 1}));
    let acme_id = acme_message.id;
    outbox
        .enqueue_for_tenant(&acme, acme_message)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    outbox
        .enqueue_for_tenant(&globex, globex_message)
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    assert!(matches!(
        outbox
            .enqueue_for_tenant(
                &acme,
                OutboxMessage::new("orders.created", serde_json::json!({})).with_tenant("globex"),
            )
            .await,
        Err(MessagingError::TenantMismatch)
    ));
    let pending = outbox.pending(10).await.unwrap_or_default();
    assert_eq!(pending.len(), 2);
    assert_eq!(
        pending
            .iter()
            .find(|message| message.id == acme_id)
            .and_then(|message| message.tenant.as_deref()),
        Some("acme")
    );
    assert_eq!(outbox.len(), 2);
}

struct CountingPublisher {
    calls: AtomicUsize,
    fail: bool,
}

#[async_trait]
impl Publisher for CountingPublisher {
    async fn publish(
        &self,
        _context: &PublishContext,
        _payload: &serde_json::Value,
    ) -> Result<(), MessagingError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            Err(MessagingError::Publish("down".to_owned()))
        } else {
            Ok(())
        }
    }

    async fn ack(&self, _message_id: Uuid) -> Result<(), MessagingError> {
        Ok(())
    }
}

struct CountingHandler {
    calls: Mutex<usize>,
}

struct FailOnceHandler {
    calls: AtomicUsize,
}

#[async_trait]
impl EventHandler for FailOnceHandler {
    async fn handle(&self, _message: &InboundMessage) -> Result<(), MessagingError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(MessagingError::Publish("temporary failure".to_owned()))
        } else {
            Ok(())
        }
    }
}

#[async_trait]
impl EventHandler for CountingHandler {
    async fn handle(&self, _message: &InboundMessage) -> Result<(), MessagingError> {
        let mut guard = self.calls.lock().map_err(|_| {
            MessagingError::storage_message("lock handler counter", "counter lock poisoned")
        })?;
        *guard += 1;
        Ok(())
    }
}

#[tokio::test]
async fn outbox_publishes_and_marks_messages() {
    let outbox = MemoryOutbox::new();
    outbox
        .enqueue(OutboxMessage::new(
            "orders.created",
            serde_json::json!({"id": 1}),
        ))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let publisher = CountingPublisher {
        calls: AtomicUsize::new(0),
        fail: false,
    };
    let published = flush_outbox(&outbox, &publisher, 10)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(published, 1);
    assert_eq!(publisher.calls.load(Ordering::SeqCst), 1);
    assert!(outbox.pending(10).await.unwrap_or_default().is_empty());
}

#[tokio::test]
async fn failed_publish_keeps_message_pending_with_attempt_count() {
    let outbox = MemoryOutbox::new();
    let message = OutboxMessage::new("orders.created", serde_json::json!({}));
    let id = message.id;
    outbox
        .enqueue(message)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let publisher = CountingPublisher {
        calls: AtomicUsize::new(0),
        fail: true,
    };
    assert_eq!(
        flush_outbox(&outbox, &publisher, 10)
            .await
            .unwrap_or_default(),
        0
    );
    let pending = outbox.pending(10).await.unwrap_or_default();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].attempts, 1);
    assert_eq!(pending[0].id, id);
    assert_eq!(pending[0].state, DeliveryState::Failed);
    assert_eq!(
        pending[0].last_error.as_deref(),
        Some("publish failed"),
        "flush_outbox must record a redacted failure summary for operators"
    );
}

#[tokio::test]
async fn pending_rejects_unbounded_batch_limits() {
    let outbox = MemoryOutbox::new();
    assert!(matches!(
        outbox.pending(0).await,
        Err(MessagingError::UnsupportedOperation(
            "pending batch limit out of range"
        ))
    ));
    assert!(matches!(
        outbox.pending(MAX_PENDING_BATCH.saturating_add(1)).await,
        Err(MessagingError::UnsupportedOperation(
            "pending batch limit out of range"
        ))
    ));
}

#[test]
fn outbox_message_blank_tenant_clears_to_none() {
    assert!(
        OutboxMessage::new("orders.created", serde_json::json!({}))
            .with_tenant("")
            .tenant
            .is_none()
    );
    assert_eq!(
        OutboxMessage::new("orders.created", serde_json::json!({}))
            .with_tenant("acme")
            .tenant
            .as_deref(),
        Some("acme")
    );
}

#[tokio::test]
async fn inbox_suppresses_duplicate_delivery() {
    let inbox = MemoryInbox::new();
    let handler = CountingHandler {
        calls: Mutex::new(0),
    };
    let message = InboundMessage::new("orders.created", serde_json::json!({}));
    assert_eq!(
        consume_once(&inbox, &handler, &message)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        ConsumeOutcome::Handled
    );
    assert_eq!(
        consume_once(&inbox, &handler, &message)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        ConsumeOutcome::Duplicate
    );
    assert_eq!(*handler.calls.lock().unwrap_or_else(|e| e.into_inner()), 1);
}

#[tokio::test]
async fn failed_handler_remains_retryable() {
    let inbox = MemoryInbox::new();
    let handler = FailOnceHandler {
        calls: AtomicUsize::new(0),
    };
    let message = InboundMessage::new("orders.created", serde_json::json!({}));

    assert!(consume_once(&inbox, &handler, &message).await.is_err());
    assert_eq!(
        consume_once(&inbox, &handler, &message)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        ConsumeOutcome::Handled
    );
    assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        consume_once(&inbox, &handler, &message)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        ConsumeOutcome::Duplicate
    );
    assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
#[ignore = "informational timing"]
async fn timing_outbox_pending_batch() {
    use std::time::Instant;
    let iterations = 200usize;
    let started = Instant::now();
    for _ in 0..iterations {
        let outbox = MemoryOutbox::new();
        for i in 0..32 {
            outbox
                .enqueue(OutboxMessage::new("timing", serde_json::json!({ "i": i })))
                .await
                .unwrap_or_else(|error| panic!("{error}"));
        }
        let pending = outbox
            .pending(8)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(pending.len(), 8);
    }
    let elapsed = started.elapsed();
    let per = elapsed / iterations as u32;
    eprintln!(
        "timing_outbox_pending_batch: iterations={iterations} total={elapsed:?} per_iter={per:?}"
    );
}
