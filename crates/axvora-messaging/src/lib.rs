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
#[cfg(feature = "redis")]
pub mod redis_streams;
pub mod saga;
#[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
pub mod sql;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::RwLock;

use async_trait::async_trait;
use axvora_tenancy::TenantId;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::Instrument;
use uuid::Uuid;

/// Delivery state of an outbox message.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryState {
    Pending,
    Published,
    Failed,
    DeadLettered,
}

/// One event awaiting publication.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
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

    /// Adds a W3C `traceparent` header after validating its 32-character trace
    /// ID, 16-character parent span ID, version `00`, and flags fields.
    pub fn with_traceparent(
        mut self,
        traceparent: impl Into<String>,
    ) -> Result<Self, MessagingError> {
        let traceparent = traceparent.into();
        if !valid_traceparent(&traceparent) {
            return Err(MessagingError::InvalidTraceContext);
        }
        self.headers.insert("traceparent".to_owned(), traceparent);
        Ok(self)
    }

    /// Adds a W3C `tracestate` header with valid member syntax and a 512-byte
    /// size limit.
    pub fn with_tracestate(
        mut self,
        tracestate: impl Into<String>,
    ) -> Result<Self, MessagingError> {
        let tracestate = tracestate.into();
        if !valid_tracestate(&tracestate) {
            return Err(MessagingError::InvalidTraceContext);
        }
        self.headers.insert("tracestate".to_owned(), tracestate);
        Ok(self)
    }
}

fn valid_traceparent(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 55
        || &bytes[..2] != b"00"
        || bytes[2] != b'-'
        || bytes[35] != b'-'
        || bytes[52] != b'-'
    {
        return false;
    }
    let trace_id = &bytes[3..35];
    let parent_id = &bytes[36..52];
    let flags = &bytes[53..55];
    trace_id.iter().all(is_lower_hex)
        && trace_id.iter().any(|byte| *byte != b'0')
        && parent_id.iter().all(is_lower_hex)
        && parent_id.iter().any(|byte| *byte != b'0')
        && flags.iter().all(is_lower_hex)
        && flags[0] == b'0'
        // W3C Trace Context Level 2 defines sampled (bit 0) and random
        // trace ID (bit 1); the remaining bits are reserved and must be 0.
        && matches!(flags[1], b'0'..=b'3')
}

fn is_lower_hex(byte: &u8) -> bool {
    matches!(*byte, b'0'..=b'9' | b'a'..=b'f')
}

fn valid_tracestate(value: &str) -> bool {
    if value.len() > 512 || !value.is_ascii() {
        return false;
    }
    if value.is_empty() {
        return true;
    }

    let mut keys = std::collections::BTreeSet::new();
    for (index, member) in value.split(',').enumerate() {
        if index >= 32 {
            return false;
        }
        let member = member.trim_matches([' ', '\t']);
        if member.is_empty() {
            continue;
        }
        let Some((key, item_value)) = member.split_once('=') else {
            return false;
        };
        if !valid_tracestate_key(key) || !valid_tracestate_value(item_value) || !keys.insert(key) {
            return false;
        }
    }
    true
}

fn valid_tracestate_key(key: &str) -> bool {
    let bytes = key.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 256
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes[1..].iter().all(|byte| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(*byte, b'_' | b'-' | b'*' | b'/' | b'@')
        })
}

fn valid_tracestate_value(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 256
        && bytes.last().is_some_and(|byte| *byte != b' ')
        && bytes
            .iter()
            .all(|byte| matches!(*byte, b' ' | 0x21..=0x2b | 0x2d..=0x3c | 0x3e..=0x7e))
}

/// Optional envelope supplied to a publisher so it can set idempotency keys.
#[derive(Clone, PartialEq)]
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
    /// Marks a message as terminally failed after it has been stored in the
    /// dead-letter queue. Backends must exclude this state from `pending`.
    async fn mark_dead_lettered(&self, id: Uuid, error: &str) -> Result<(), MessagingError> {
        let _ = (id, error);
        Err(MessagingError::UnsupportedOperation(
            "mark outbox message dead-lettered",
        ))
    }
    /// Resets a dead-lettered message for an operator-requested retry.
    async fn requeue_dead_letter(&self, id: Uuid) -> Result<(), MessagingError> {
        let _ = id;
        Err(MessagingError::UnsupportedOperation(
            "requeue dead-lettered outbox message",
        ))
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
#[derive(Default)]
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
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get(&self, id: Uuid) -> Option<OutboxMessage> {
        self.messages
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&id)
            .cloned()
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
            .map_err(|_| MessagingError::storage_message("lock outbox", "outbox lock poisoned"))?;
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
            .map_err(|_| MessagingError::storage_message("lock outbox", "outbox lock poisoned"))?;
        let now = Timestamp::now();
        let mut pending: Vec<_> = guard
            .values()
            .filter(|message| {
                !matches!(
                    message.state,
                    DeliveryState::Published | DeliveryState::DeadLettered
                )
            })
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
            .map_err(|_| MessagingError::storage_message("lock outbox", "outbox lock poisoned"))?;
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
            .map_err(|_| MessagingError::storage_message("lock outbox", "outbox lock poisoned"))?;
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
            .map_err(|_| MessagingError::storage_message("lock outbox", "outbox lock poisoned"))?;
        let message = guard
            .get_mut(&id)
            .ok_or(MessagingError::UnknownMessage(id))?;
        message.state = DeliveryState::Failed;
        message.attempts = message.attempts.saturating_add(1);
        message.next_attempt_at = next_attempt_at;
        message.last_error = Some(error.to_owned());
        Ok(())
    }

    async fn mark_dead_lettered(&self, id: Uuid, error: &str) -> Result<(), MessagingError> {
        let mut guard = self
            .messages
            .write()
            .map_err(|_| MessagingError::storage_message("lock outbox", "outbox lock poisoned"))?;
        let message = guard
            .get_mut(&id)
            .ok_or(MessagingError::UnknownMessage(id))?;
        message.state = DeliveryState::DeadLettered;
        message.attempts = message.attempts.saturating_add(1);
        message.next_attempt_at = None;
        message.last_error = Some(error.to_owned());
        Ok(())
    }

    async fn requeue_dead_letter(&self, id: Uuid) -> Result<(), MessagingError> {
        let mut guard = self
            .messages
            .write()
            .map_err(|_| MessagingError::storage_message("lock outbox", "outbox lock poisoned"))?;
        let message = guard
            .get_mut(&id)
            .ok_or(MessagingError::UnknownMessage(id))?;
        if message.state != DeliveryState::DeadLettered {
            return Err(MessagingError::UnknownMessage(id));
        }
        message.state = DeliveryState::Pending;
        message.attempts = 0;
        message.next_attempt_at = None;
        message.last_error = None;
        message.published_at = None;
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
#[derive(Clone, PartialEq, Serialize, Deserialize)]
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
#[derive(Default)]
pub struct MemoryInbox {
    seen: RwLock<BTreeSet<(Option<TenantId>, String, Uuid)>>,
}

impl MemoryInbox {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.seen
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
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
            .map_err(|_| MessagingError::storage_message("lock inbox", "inbox lock poisoned"))?;
        Ok(guard.insert((None, topic.to_owned(), message_id)))
    }

    async fn is_recorded(&self, message_id: Uuid, topic: &str) -> Result<bool, MessagingError> {
        let guard = self
            .seen
            .read()
            .map_err(|_| MessagingError::storage_message("lock inbox", "inbox lock poisoned"))?;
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
            .map_err(|_| MessagingError::storage_message("lock inbox", "inbox lock poisoned"))?;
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
            .map_err(|_| MessagingError::storage_message("lock inbox", "inbox lock poisoned"))?;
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
#[derive(Clone, PartialEq, Serialize, Deserialize)]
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
    /// Implementations that store dead letters separately must override
    /// `requeue_with_outbox` and coordinate both stores.
    async fn requeue(&self, id: Uuid) -> Result<bool, MessagingError>;
    /// Requeues a parked message for a backend that stores dead letters
    /// separately from the outbox. SQL implementations can keep using their
    /// transactional `requeue` implementation.
    async fn requeue_with_outbox(
        &self,
        id: Uuid,
        _outbox: &dyn Outbox,
    ) -> Result<bool, MessagingError> {
        self.requeue(id).await
    }
}

/// In-memory dead-letter queue for tests and single-process hosts.
#[derive(Default)]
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
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[async_trait]
impl DeadLetterQueue for MemoryDeadLetterQueue {
    async fn bury(&self, message: &OutboxMessage, error: &str) -> Result<(), MessagingError> {
        let mut guard = self.entries.write().map_err(|_| {
            MessagingError::storage_message("lock dead letters", "dead letters lock poisoned")
        })?;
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
        let guard = self.entries.read().map_err(|_| {
            MessagingError::storage_message("lock dead letters", "dead letters lock poisoned")
        })?;
        let mut entries: Vec<_> = guard.values().cloned().collect();
        entries.sort_by_key(|entry| entry.dead_at);
        entries.truncate(limit);
        Ok(entries)
    }

    async fn requeue(&self, id: Uuid) -> Result<bool, MessagingError> {
        let _ = id;
        Err(MessagingError::UnsupportedOperation(
            "requeue memory dead letter without its outbox",
        ))
    }

    async fn requeue_with_outbox(
        &self,
        id: Uuid,
        outbox: &dyn Outbox,
    ) -> Result<bool, MessagingError> {
        let exists = self
            .entries
            .read()
            .map_err(|_| {
                MessagingError::storage_message("lock dead letters", "dead letters lock poisoned")
            })?
            .contains_key(&id);
        if !exists {
            return Ok(false);
        }
        outbox.requeue_dead_letter(id).await?;
        let removed = self
            .entries
            .write()
            .map_err(|_| {
                MessagingError::storage_message("lock dead letters", "dead letters lock poisoned")
            })?
            .remove(&id)
            .is_some();
        Ok(removed)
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
        let traceparent = context.headers.get("traceparent").map(String::as_str);
        let tracestate = context.headers.get("tracestate").map(String::as_str);
        let publish =
            publisher
                .publish(&context, &message.payload)
                .instrument(tracing::info_span!(
                    "outbox.publish",
                    message_id = %message.id,
                    topic = %message.topic,
                    tenant = message.tenant.as_deref(),
                    attempt = context.attempt,
                    traceparent = traceparent,
                    tracestate = tracestate,
                ));
        match publish.await {
            Ok(()) => {
                publisher.ack(message.id).await?;
                outbox.mark_published(message.id).await?;
                outcome.published += 1;
            }
            Err(error) => {
                let attempts = message.attempts.saturating_add(1);
                let failure = error.redacted_summary();
                if attempts >= config.max_attempts {
                    let mut dead_letter = message.clone();
                    dead_letter.state = DeliveryState::DeadLettered;
                    dead_letter.attempts = attempts;
                    dead_letter.next_attempt_at = None;
                    dead_letter.last_error = Some(failure.clone());
                    dead_letters.bury(&dead_letter, &failure).await?;
                    outbox.mark_dead_lettered(message.id, &failure).await?;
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
#[derive(Debug, Error)]
pub enum MessagingError {
    #[error("publish failed: {0}")]
    Publish(String),
    #[error("message `{0}` is unknown")]
    UnknownMessage(Uuid),
    #[error("message `{0}` already exists")]
    DuplicateMessage(Uuid),
    #[error("invalid W3C trace context")]
    InvalidTraceContext,
    #[error("message tenant does not match the authorized tenant")]
    TenantMismatch,
    #[error("saga `{0}` is unknown")]
    UnknownSaga(Uuid),
    #[error("saga instance does not match the provided definition")]
    SagaDefinitionMismatch,
    #[error("saga `{0}` was modified concurrently")]
    SagaConflict(Uuid),
    #[error("saga payload does not match the instance payload")]
    SagaPayloadMismatch,
    /// The persisted messaging schema version is not understood by this adapter.
    #[error("stored messaging schema version is not supported")]
    SchemaMismatch,
    #[error("messaging operation is not supported: {0}")]
    UnsupportedOperation(&'static str),
    /// Storage, transport, or codec failure. `operation` is a bounded label,
    /// never a payload, URL, or query; the original error stays reachable via
    /// `Error::source` for classification, retry decisions, and tracing.
    #[error("messaging storage failed during {operation}")]
    Storage {
        /// Stable bounded operation label for diagnostics and metrics.
        operation: &'static str,
        /// Original failure, preserved without rewriting its message.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl MessagingError {
    fn redacted_summary(&self) -> String {
        match self {
            Self::Publish(_) => "publish failed".to_owned(),
            Self::Storage { operation, .. } => format!("{operation} failed"),
            Self::UnknownMessage(_) => "message is unknown".to_owned(),
            Self::DuplicateMessage(_) => "message already exists".to_owned(),
            Self::InvalidTraceContext => "trace context is invalid".to_owned(),
            Self::TenantMismatch => "message tenant does not match".to_owned(),
            Self::UnknownSaga(_) => "saga is unknown".to_owned(),
            Self::SagaDefinitionMismatch => "saga definition does not match".to_owned(),
            Self::SagaConflict(_) => "saga was modified concurrently".to_owned(),
            Self::SagaPayloadMismatch => "saga payload does not match".to_owned(),
            Self::SchemaMismatch => "stored messaging schema is unsupported".to_owned(),
            Self::UnsupportedOperation(operation) => format!("{operation} is unsupported"),
        }
    }

    /// Storage failure without a cause error (for example a locally poisoned
    /// in-memory lock, whose payload is not itself a meaningful cause).
    pub(crate) fn storage_message(operation: &'static str, message: &'static str) -> Self {
        Self::Storage {
            operation,
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                message,
            )),
        }
    }
}

#[cfg(test)]
#[path = "lib_tests.rs"]
mod tests;
