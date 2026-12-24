//! Core messaging types, contracts, and errors.

use std::collections::BTreeMap;

use async_trait::async_trait;
use axvora_tenancy::TenantId;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use crate::trace_context::{valid_traceparent, valid_tracestate};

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
        self.tenant = Some(tenant.into()).filter(|tenant| !tenant.trim().is_empty());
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

/// Upper bound for outbox/inbox batch reads. Larger values fail closed.
pub const MAX_PENDING_BATCH: usize = 10_000;

impl MessagingError {
    /// Validates a batch `limit` for pending/list APIs (non-zero, ≤ [`MAX_PENDING_BATCH`]).
    pub(crate) fn validated_batch_limit(limit: usize) -> Result<usize, Self> {
        if limit == 0 || limit > MAX_PENDING_BATCH {
            return Err(Self::UnsupportedOperation(
                "pending batch limit out of range",
            ));
        }
        Ok(limit)
    }

    /// SQL `LIMIT` binding for a validated batch size.
    ///
    /// Only used by the feature-gated SQL store impls, so the helper is
    /// compiled only when one of the SQL provider features is enabled.
    #[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
    pub(crate) fn bindable_batch_limit(limit: usize) -> Result<i64, Self> {
        let limit = Self::validated_batch_limit(limit)?;
        i64::try_from(limit)
            .map_err(|_| Self::UnsupportedOperation("pending batch limit out of range"))
    }

    pub(crate) fn redacted_summary(&self) -> String {
        match self {
            Self::Publish(_) => "publish failed".to_owned(),
            Self::Storage { operation, .. } => format!("{operation} failed"),
            Self::UnknownMessage(_) => "message is unknown".to_owned(),
            Self::DuplicateMessage(_) => "message already exists".to_owned(),
            Self::InvalidTraceContext => "trace context is invalid".to_owned(),
            Self::TenantMismatch => "message tenant does not match".to_owned(),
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
