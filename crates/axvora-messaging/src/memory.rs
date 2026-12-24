//! In-memory outbox, inbox, and dead-letter stores for tests and single-process hosts.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::RwLock;

use async_trait::async_trait;
use axvora_tenancy::TenantId;
use jiff::Timestamp;
use uuid::Uuid;

use crate::{
    DeadLetter, DeadLetterQueue, DeliveryState, Inbox, MessagingError, Outbox, OutboxMessage,
    TenantInbox, TenantOutbox,
};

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
        let limit = MessagingError::validated_batch_limit(limit)?;
        let guard = self
            .messages
            .read()
            .map_err(|_| MessagingError::storage_message("lock outbox", "outbox lock poisoned"))?;
        let now = Timestamp::now();
        let mut pending: Vec<&OutboxMessage> = guard
            .values()
            .filter(|message| {
                !matches!(
                    message.state,
                    DeliveryState::Published | DeliveryState::DeadLettered
                )
            })
            .filter(|message| message.next_attempt_at.is_none_or(|next| next <= now))
            .collect();
        pending.sort_by_key(|message| message.created_at);
        Ok(pending.into_iter().take(limit).cloned().collect())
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
        let limit = MessagingError::validated_batch_limit(limit)?;
        let guard = self.entries.read().map_err(|_| {
            MessagingError::storage_message("lock dead letters", "dead letters lock poisoned")
        })?;
        let mut entries: Vec<&DeadLetter> = guard.values().collect();
        entries.sort_by_key(|entry| entry.dead_at);
        Ok(entries.into_iter().take(limit).cloned().collect())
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
