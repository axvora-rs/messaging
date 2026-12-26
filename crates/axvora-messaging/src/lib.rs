//! Transactional outbox and idempotent inbox primitives.
//!
//! Reliable messaging requires two halves. The outbox records an event in the
//! same transaction as the business write and publishes it afterwards. The
//! inbox records consumed message identifiers so a redelivered message is
//! processed at most once. This crate provides the contracts plus in-memory
//! implementations suitable for tests and single-process hosts. Optional SQL
//! stores add transaction-scoped outbox writes; the Redis Streams adapter adds
//! broker consumer groups, pending-message recovery, dead-lettering, and replay.

/// Wire compatibility version for outbox, inbox, and dead-letter records.
/// SQL stores track their provider-specific schema versions separately.
pub const MESSAGING_PROTOCOL_VERSION: u32 = 1;

mod diagnostics;
mod memory;
#[cfg(feature = "redis")]
pub mod redis_streams;
mod relay;
pub mod saga;
#[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
pub mod sql;
mod trace_context;
mod types;

pub use memory::{MemoryDeadLetterQueue, MemoryInbox, MemoryOutbox};
pub use relay::{RelayConfig, RelayOutcome, relay_once};
pub use types::{
    ConsumeOutcome, DeadLetter, DeadLetterQueue, DeliveryState, EventHandler, InboundMessage,
    Inbox, MAX_PENDING_BATCH, MessagingError, Outbox, OutboxMessage, PublishContext, Publisher,
    TenantInbox, TenantOutbox,
};

use axvora_tenancy::TenantId;

/// Attempts to publish pending outbox messages (at-least-once).
///
/// A failed publish leaves the message pending and increments its attempt
/// counter so operators can observe retries. A successful publish is followed
/// by publisher ack and outbox mark-published; a crash between those steps may
/// redeliver the same message, so consumers must be idempotent.
pub async fn flush_outbox(
    outbox: &dyn Outbox,
    publisher: &dyn Publisher,
    limit: usize,
) -> Result<usize, MessagingError> {
    let mut published = 0;
    for message in outbox.pending(limit).await? {
        let context = PublishContext::from(&message);
        match publisher.publish(&context, &message.payload).await {
            Ok(()) => {
                publisher.ack(message.id).await?;
                outbox.mark_published(message.id).await?;
                published += 1;
            }
            Err(error) => {
                // Preserve a redacted operator summary (same path as relay_once).
                outbox
                    .mark_failed_with(message.id, None, &error.redacted_summary())
                    .await?;
            }
        }
    }
    Ok(published)
}

/// Consumes one inbound message and records deduplication after handler success.
///
/// Handler failures remain retryable. Concurrent duplicate invocations are
/// possible, so handlers must be idempotent; durable handlers should use the
/// SQL store's `record_in` in the same transaction as their business effects.
pub async fn consume_once(
    inbox: &dyn Inbox,
    handler: &dyn EventHandler,
    message: &InboundMessage,
) -> Result<ConsumeOutcome, MessagingError> {
    if inbox.is_recorded(message.id, &message.topic).await? {
        return Ok(ConsumeOutcome::Duplicate);
    }
    handler.handle(message).await?;
    if !inbox.record(message.id, &message.topic).await? {
        return Ok(ConsumeOutcome::Duplicate);
    }
    Ok(ConsumeOutcome::Handled)
}

/// Consumes one event only when its envelope belongs to the authenticated tenant.
///
/// Tenant-specific deduplication is isolated by tenant and topic. As with
/// [`consume_once`], durable handlers should record through
/// `record_in_for_tenant` in the same transaction as their business effects.
pub async fn consume_tenant_once(
    tenant: &TenantId,
    inbox: &dyn TenantInbox,
    handler: &dyn EventHandler,
    message: &InboundMessage,
) -> Result<ConsumeOutcome, MessagingError> {
    if message.tenant.as_deref() != Some(tenant.as_str()) {
        return Err(MessagingError::TenantMismatch);
    }
    if inbox
        .is_recorded_for_tenant(tenant, message.id, &message.topic)
        .await?
    {
        return Ok(ConsumeOutcome::Duplicate);
    }
    handler.handle(message).await?;
    if !inbox
        .record_for_tenant(tenant, message.id, &message.topic)
        .await?
    {
        return Ok(ConsumeOutcome::Duplicate);
    }
    Ok(ConsumeOutcome::Handled)
}

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;
