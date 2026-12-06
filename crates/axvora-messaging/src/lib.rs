//! Transactional outbox and idempotent inbox primitives.
//!
//! Reliable messaging requires two halves. The outbox records an event in the
//! same transaction as the business write and publishes it afterwards. The
//! inbox records consumed message identifiers so a redelivered message is
//! processed at most once. This crate provides the contracts plus in-memory
//! implementations suitable for tests and single-process hosts. Optional SQL
//! stores add transaction-scoped outbox writes; the Redis Streams adapter adds
//! broker consumer groups, pending-message recovery, dead-lettering, and replay.

#[cfg(feature = "redis")]
pub mod redis_streams;
#[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
pub mod sql;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::RwLock;

use async_trait::async_trait;
use axvora_tenancy::TenantId;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

/// Delivery state of an outbox message.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryState {
    Pending,
    Published,
    Failed,
}

/// One event awaiting publication.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OutboxMessage {
    pub id: Uuid,
    pub topic: String,
    pub payload: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    pub state: DeliveryState,
    pub attempts: u32,
    pub created_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<Timestamp>,
    /// Earliest time the relay may retry this message after a failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_attempt_at: Option<Timestamp>,
    /// Last redacted failure description, kept for operators.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

impl OutboxMessage {
    pub fn new(topic: impl Into<String>, payload: impl Into<serde_json::Value>) -> Self {
        Self {
            id: Uuid::new_v4(),
            topic: topic.into(),
            payload: payload.into(),
            tenant: None,
            headers: BTreeMap::new(),
            state: DeliveryState::Pending,
            attempts: 0,
            created_at: Timestamp::now(),
            published_at: None,
            next_attempt_at: None,
            last_error: None,
        }
    }

    pub fn with_tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }
}

/// Optional envelope supplied to a publisher so it can set idempotency keys.
#[derive(Clone, Debug, PartialEq)]
pub struct PublishContext {
    pub message_id: Uuid,
    pub topic: String,
    pub tenant: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub attempt: u32,
}

impl From<&OutboxMessage> for PublishContext {
    fn from(message: &OutboxMessage) -> Self {
        Self {
            message_id: message.id,
            topic: message.topic.clone(),
            tenant: message.tenant.clone(),
            headers: message.headers.clone(),
            attempt: message.attempts.saturating_add(1),
        }
    }
}

/// Publishes messages to a broker or transport.
#[async_trait]
pub trait Publisher: Send + Sync {
    async fn publish(
        &self,
        context: &PublishContext,
        payload: &serde_json::Value,
    ) -> Result<(), MessagingError>;
    async fn ack(&self, message_id: Uuid) -> Result<(), MessagingError>;
}

/// The outbox write side. Persist an event in the same database transaction as
/// its business change whenever the implementation supports a transaction-
/// scoped write. For SQL stores, use `enqueue_in`; `enqueue` is an independent
/// write and cannot join the caller's transaction.
#[async_trait]
pub trait Outbox: Send + Sync {
    async fn enqueue(&self, message: OutboxMessage) -> Result<(), MessagingError>;
    async fn pending(&self, limit: usize) -> Result<Vec<OutboxMessage>, MessagingError>;
    async fn mark_published(&self, id: Uuid) -> Result<(), MessagingError>;
    async fn mark_failed(&self, id: Uuid) -> Result<(), MessagingError>;
    /// Records a failure together with its retry schedule and redacted error.
    ///
    /// Backends without scheduling support keep the plain failure behavior.
    async fn mark_failed_with(
        &self,
        id: Uuid,
        _next_attempt_at: Option<Timestamp>,
        _error: &str,
    ) -> Result<(), MessagingError> {
        self.mark_failed(id).await
    }
}

/// Tenant-scoped event enqueue contract for application use cases.
///
/// The supplied tenant must come from an authenticated [`axvora_tenancy::TenantContext`].
/// Platform relays may use the unscoped [`Outbox`] contract to process pending
/// events across tenants.
#[async_trait]
pub trait TenantOutbox: Send + Sync {
    async fn enqueue_for_tenant(
        &self,
        tenant: &TenantId,
        message: OutboxMessage,
    ) -> Result<(), MessagingError>;
}

/// In-memory outbox used by tests and single-process deployments.
#[derive(Debug, Default)]
pub struct MemoryOutbox {
    messages: RwLock<BTreeMap<Uuid, OutboxMessage>>,
}

impl MemoryOutbox {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.messages
            .read()
            .map(|messages| messages.len())
            .unwrap_or_default()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get(&self, id: Uuid) -> Option<OutboxMessage> {
        self.messages.read().ok()?.get(&id).cloned()
    }
}

#[async_trait]
impl Outbox for MemoryOutbox {
    async fn enqueue(&self, message: OutboxMessage) -> Result<(), MessagingError> {
        // Enqueue is only append-only, so a poisoned mutex is surfaced rather
        // than silently dropping the event.
        let mut guard = self
            .messages
            .write()
            .map_err(|_| MessagingError::Storage("outbox poisoned".to_owned()))?;
        if guard.contains_key(&message.id) {
            return Err(MessagingError::DuplicateMessage(message.id));
        }
        guard.insert(message.id, message);
        Ok(())
    }

    async fn pending(&self, limit: usize) -> Result<Vec<OutboxMessage>, MessagingError> {
        let guard = self
            .messages
            .read()
            .map_err(|_| MessagingError::Storage("outbox poisoned".to_owned()))?;
        let now = Timestamp::now();
        let mut pending: Vec<_> = guard
            .values()
            .filter(|message| message.state != DeliveryState::Published)
            .filter(|message| message.next_attempt_at.is_none_or(|next| next <= now))
            .cloned()
            .collect();
        pending.sort_by_key(|message| message.created_at);
        pending.truncate(limit);
        Ok(pending)
    }

    async fn mark_published(&self, id: Uuid) -> Result<(), MessagingError> {
        let mut guard = self
            .messages
            .write()
            .map_err(|_| MessagingError::Storage("outbox poisoned".to_owned()))?;
        let message = guard
            .get_mut(&id)
            .ok_or(MessagingError::UnknownMessage(id))?;
        message.state = DeliveryState::Published;
        message.published_at = Some(Timestamp::now());
        Ok(())
    }

    async fn mark_failed(&self, id: Uuid) -> Result<(), MessagingError> {
        let mut guard = self
            .messages
            .write()
            .map_err(|_| MessagingError::Storage("outbox poisoned".to_owned()))?;
        let message = guard
            .get_mut(&id)
            .ok_or(MessagingError::UnknownMessage(id))?;
        message.state = DeliveryState::Failed;
        message.attempts = message.attempts.saturating_add(1);
        Ok(())
    }

    async fn mark_failed_with(
        &self,
        id: Uuid,
        next_attempt_at: Option<Timestamp>,
        error: &str,
    ) -> Result<(), MessagingError> {
        let mut guard = self
            .messages
            .write()
            .map_err(|_| MessagingError::Storage("outbox poisoned".to_owned()))?;
        let message = guard
            .get_mut(&id)
            .ok_or(MessagingError::UnknownMessage(id))?;
        message.state = DeliveryState::Failed;
        message.attempts = message.attempts.saturating_add(1);
        message.next_attempt_at = next_attempt_at;
        message.last_error = Some(error.to_owned());
        Ok(())
    }
}

#[async_trait]
impl TenantOutbox for MemoryOutbox {
    async fn enqueue_for_tenant(
        &self,
        tenant: &TenantId,
        mut message: OutboxMessage,
    ) -> Result<(), MessagingError> {
        if message
            .tenant
            .as_deref()
            .is_some_and(|owner| owner != tenant.as_str())
        {
            return Err(MessagingError::TenantMismatch);
        }
        message.tenant = Some(tenant.to_string());
        Outbox::enqueue(self, message).await
    }
}

/// A handler for one topic. Handlers must be idempotent; the inbox guards
/// against duplicates but at-least-once delivery is still assumed.
#[async_trait]
pub trait EventHandler: Send + Sync {
    async fn handle(&self, message: &InboundMessage) -> Result<(), MessagingError>;
}

/// One consumed message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InboundMessage {
    pub id: Uuid,
    pub topic: String,
    pub payload: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
}

impl InboundMessage {
    pub fn new(topic: impl Into<String>, payload: impl Into<serde_json::Value>) -> Self {
        Self {
            id: Uuid::new_v4(),
            topic: topic.into(),
            payload: payload.into(),
            tenant: None,
            headers: BTreeMap::new(),
        }
    }
}

/// The inbox write side.
#[async_trait]
pub trait Inbox: Send + Sync {
    /// Returns `true` when the message is new, `false` when it was already seen.
    async fn record(&self, message_id: Uuid, topic: &str) -> Result<bool, MessagingError>;

    /// Checks whether a committed handler success has already been recorded.
    async fn is_recorded(&self, message_id: Uuid, topic: &str) -> Result<bool, MessagingError>;
}

/// Tenant-scoped consumer deduplication contract.
#[async_trait]
pub trait TenantInbox: Send + Sync {
    /// Returns true only for the first delivery within this tenant and topic.
    async fn record_for_tenant(
        &self,
        tenant: &TenantId,
        message_id: Uuid,
        topic: &str,
    ) -> Result<bool, MessagingError>;

    async fn is_recorded_for_tenant(
        &self,
        tenant: &TenantId,
        message_id: Uuid,
        topic: &str,
    ) -> Result<bool, MessagingError>;
}

/// In-memory inbox.
#[derive(Debug, Default)]
pub struct MemoryInbox {
    seen: RwLock<BTreeSet<(Option<TenantId>, String, Uuid)>>,
}

impl MemoryInbox {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.seen.read().map(|seen| seen.len()).unwrap_or_default()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[async_trait]
impl Inbox for MemoryInbox {
    async fn record(&self, message_id: Uuid, topic: &str) -> Result<bool, MessagingError> {
        let mut guard = self
            .seen
            .write()
            .map_err(|_| MessagingError::Storage("inbox poisoned".to_owned()))?;
        Ok(guard.insert((None, topic.to_owned(), message_id)))
    }

    async fn is_recorded(&self, message_id: Uuid, topic: &str) -> Result<bool, MessagingError> {
        let guard = self
            .seen
            .read()
            .map_err(|_| MessagingError::Storage("inbox poisoned".to_owned()))?;
        Ok(guard.contains(&(None, topic.to_owned(), message_id)))
    }
}

#[async_trait]
impl TenantInbox for MemoryInbox {
    async fn record_for_tenant(
        &self,
        tenant: &TenantId,
        message_id: Uuid,
        topic: &str,
    ) -> Result<bool, MessagingError> {
        let mut guard = self
            .seen
            .write()
            .map_err(|_| MessagingError::Storage("inbox poisoned".to_owned()))?;
        Ok(guard.insert((Some(tenant.clone()), topic.to_owned(), message_id)))
    }

    async fn is_recorded_for_tenant(
        &self,
        tenant: &TenantId,
        message_id: Uuid,
        topic: &str,
    ) -> Result<bool, MessagingError> {
        let guard = self
            .seen
            .read()
            .map_err(|_| MessagingError::Storage("inbox poisoned".to_owned()))?;
        Ok(guard.contains(&(Some(tenant.clone()), topic.to_owned(), message_id)))
    }
}

/// Delivers every pending outbox message once.
///
/// A failed publish leaves the message pending and increments its attempt
/// counter so operators can observe retries. Published messages are marked.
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
            Err(_) => {
                outbox.mark_failed(message.id).await?;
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

/// A message parked after exhausting its retry budget.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DeadLetter {
    pub message: OutboxMessage,
    pub failure: String,
    pub dead_at: Timestamp,
}

/// Storage for messages that can no longer be retried. Operators inspect,
/// repair, and requeue them explicitly; nothing is deleted implicitly.
#[async_trait]
pub trait DeadLetterQueue: Send + Sync {
    async fn bury(&self, message: &OutboxMessage, error: &str) -> Result<(), MessagingError>;
    async fn list(&self, limit: usize) -> Result<Vec<DeadLetter>, MessagingError>;
    /// Returns `true` when a parked message was moved back to the outbox.
    async fn requeue(&self, id: Uuid) -> Result<bool, MessagingError>;
}

/// In-memory dead-letter queue for tests and single-process hosts.
#[derive(Debug, Default)]
pub struct MemoryDeadLetterQueue {
    entries: RwLock<BTreeMap<Uuid, DeadLetter>>,
}

impl MemoryDeadLetterQueue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.entries
            .read()
            .map(|entries| entries.len())
            .unwrap_or_default()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[async_trait]
impl DeadLetterQueue for MemoryDeadLetterQueue {
    async fn bury(&self, message: &OutboxMessage, error: &str) -> Result<(), MessagingError> {
        let mut guard = self
            .entries
            .write()
            .map_err(|_| MessagingError::Storage("dead letters poisoned".to_owned()))?;
        guard.insert(
            message.id,
            DeadLetter {
                message: message.clone(),
                failure: error.to_owned(),
                dead_at: Timestamp::now(),
            },
        );
        Ok(())
    }

    async fn list(&self, limit: usize) -> Result<Vec<DeadLetter>, MessagingError> {
        let guard = self
            .entries
            .read()
            .map_err(|_| MessagingError::Storage("dead letters poisoned".to_owned()))?;
        let mut entries: Vec<_> = guard.values().cloned().collect();
        entries.sort_by_key(|entry| entry.dead_at);
        entries.truncate(limit);
        Ok(entries)
    }

    async fn requeue(&self, id: Uuid) -> Result<bool, MessagingError> {
        let mut guard = self
            .entries
            .write()
            .map_err(|_| MessagingError::Storage("dead letters poisoned".to_owned()))?;
        Ok(guard.remove(&id).is_some())
    }
}

/// Retry and dead-letter policy for [`relay_once`].
#[derive(Clone, Debug)]
pub struct RelayConfig {
    pub batch: usize,
    /// Attempts after which a message is moved to the dead-letter queue.
    pub max_attempts: u32,
    pub base_backoff: std::time::Duration,
    pub max_backoff: std::time::Duration,
}

impl Default for RelayConfig {
    fn default() -> Self {
        Self {
            batch: 32,
            max_attempts: 8,
            base_backoff: std::time::Duration::from_secs(2),
            max_backoff: std::time::Duration::from_secs(300),
        }
    }
}

/// Outcome of one relay pass.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RelayOutcome {
    pub published: usize,
    pub retried: usize,
    pub dead_lettered: usize,
}

/// Publishes one due batch of outbox messages.
///
/// Successful messages are acknowledged and marked published. Failures are
/// rescheduled with exponential backoff and full jitter, or buried in the
/// dead-letter queue once the attempt budget is exhausted. A broker outage
/// therefore never loses a message.
pub async fn relay_once(
    outbox: &dyn Outbox,
    dead_letters: &dyn DeadLetterQueue,
    publisher: &dyn Publisher,
    config: &RelayConfig,
) -> Result<RelayOutcome, MessagingError> {
    let mut outcome = RelayOutcome::default();
    for message in outbox.pending(config.batch).await? {
        let context = PublishContext::from(&message);
        match publisher.publish(&context, &message.payload).await {
            Ok(()) => {
                publisher.ack(message.id).await?;
                outbox.mark_published(message.id).await?;
                outcome.published += 1;
            }
            Err(error) => {
                let attempts = message.attempts.saturating_add(1);
                let failure = error.to_string();
                if attempts >= config.max_attempts {
                    dead_letters.bury(&message, &failure).await?;
                    outbox.mark_failed_with(message.id, None, &failure).await?;
                    outcome.dead_lettered += 1;
                } else {
                    let delay = retry_delay(attempts, config);
                    let next = Timestamp::now()
                        .saturating_add(jiff::SignedDuration::from_millis(
                            i64::try_from(delay.as_millis()).unwrap_or(i64::MAX),
                        ))
                        .unwrap_or(Timestamp::MAX);
                    outbox
                        .mark_failed_with(message.id, Some(next), &failure)
                        .await?;
                    outcome.retried += 1;
                }
            }
        }
    }
    Ok(outcome)
}

fn retry_delay(attempt: u32, config: &RelayConfig) -> std::time::Duration {
    let exponent = attempt.saturating_sub(1).min(31);
    let ceiling = config
        .base_backoff
        .saturating_mul(1u32 << exponent)
        .min(config.max_backoff);
    let ceiling_millis = u64::try_from(ceiling.as_millis())
        .unwrap_or(u64::MAX)
        .max(1);
    // Full jitter from a UUID: avoids another RNG dependency while spreading
    // retries of messages that failed in the same relay pass.
    let jitter = (Uuid::new_v4().as_u128() & u128::from(u64::MAX)) as u64;
    std::time::Duration::from_millis(jitter % ceiling_millis)
}

/// Result of consuming a message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConsumeOutcome {
    Handled,
    Duplicate,
}

/// Messaging failures.
#[derive(Clone, Debug, Eq, PartialEq, Error)]
pub enum MessagingError {
    #[error("publish failed: {0}")]
    Publish(String),
    #[error("message `{0}` is unknown")]
    UnknownMessage(Uuid),
    #[error("message `{0}` already exists")]
    DuplicateMessage(Uuid),
    #[error("message tenant does not match the authorized tenant")]
    TenantMismatch,
    #[error("messaging storage failed: {0}")]
    Storage(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn tenant_inbox_deduplicates_within_tenant_only() {
        let inbox = MemoryInbox::new();
        let acme = axvora_tenancy::TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
        let globex =
            axvora_tenancy::TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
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
        assert_eq!(
            consume_tenant_once(&globex, &inbox, &handler, &acme_event).await,
            Err(MessagingError::TenantMismatch)
        );
        assert_eq!(
            consume_tenant_once(&acme, &inbox, &handler, &acme_event).await,
            Ok(ConsumeOutcome::Handled)
        );
        assert_eq!(
            consume_tenant_once(&acme, &inbox, &handler, &acme_event).await,
            Ok(ConsumeOutcome::Duplicate)
        );
        let globex_event = InboundMessage {
            id,
            tenant: Some(globex.to_string()),
            ..InboundMessage::new("orders.created", serde_json::json!({}))
        };
        assert_eq!(
            consume_tenant_once(&globex, &inbox, &handler, &globex_event).await,
            Ok(ConsumeOutcome::Handled)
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
        let globex =
            axvora_tenancy::TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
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

        assert_eq!(
            outbox
                .enqueue_for_tenant(
                    &acme,
                    OutboxMessage::new("orders.created", serde_json::json!({}))
                        .with_tenant("globex"),
                )
                .await,
            Err(MessagingError::TenantMismatch)
        );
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
            let mut guard = self
                .calls
                .lock()
                .map_err(|_| MessagingError::Storage("poisoned".to_owned()))?;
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
}
