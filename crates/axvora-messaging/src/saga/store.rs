use std::collections::BTreeMap;
use std::sync::RwLock;

use async_trait::async_trait;
use uuid::Uuid;

use crate::MessagingError;

use super::SagaInstance;

/// Durable storage for saga progress.
///
/// Implementations must make [`SagaStore::save`] atomic per instance so a
/// reader never observes a partially updated step list. Writes are small and
/// bounded; callers persist after every transition.
#[async_trait]
pub trait SagaStore: Send + Sync {
    /// Inserts a new instance. Returns [`MessagingError::DuplicateMessage`]
    /// when the id already exists.
    async fn create(&self, instance: SagaInstance) -> Result<(), MessagingError>;

    async fn load(&self, id: Uuid) -> Result<Option<SagaInstance>, MessagingError>;

    /// Replaces an existing instance. Returns [`MessagingError::UnknownSaga`]
    /// when the id is missing.
    ///
    /// The write is compare-and-swap on [`SagaInstance::revision`]: it succeeds
    /// only when `instance.revision` is exactly one past the stored revision,
    /// so two writers that loaded the same revision cannot both persist. The
    /// loser gets [`MessagingError::SagaConflict`] and must reload before
    /// retrying.
    async fn save(&self, instance: &SagaInstance) -> Result<(), MessagingError>;

    /// Non-terminal instances ordered by `updated_at`, bounded by `limit`.
    /// Intended for a resumer or operator dashboard.
    async fn incomplete(&self, limit: usize) -> Result<Vec<SagaInstance>, MessagingError>;
}

/// In-memory saga store for tests and single-process hosts.
#[derive(Default)]
pub struct MemorySagaStore {
    instances: RwLock<BTreeMap<Uuid, SagaInstance>>,
}

impl MemorySagaStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.instances
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get(&self, id: Uuid) -> Option<SagaInstance> {
        self.instances
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&id)
            .cloned()
    }

    fn write(
        &self,
    ) -> Result<std::sync::RwLockWriteGuard<'_, BTreeMap<Uuid, SagaInstance>>, MessagingError> {
        self.instances
            .write()
            .map_err(|_| MessagingError::storage_message("lock sagas", "sagas lock poisoned"))
    }

    fn read(
        &self,
    ) -> Result<std::sync::RwLockReadGuard<'_, BTreeMap<Uuid, SagaInstance>>, MessagingError> {
        self.instances
            .read()
            .map_err(|_| MessagingError::storage_message("lock sagas", "sagas lock poisoned"))
    }
}

#[async_trait]
impl SagaStore for MemorySagaStore {
    async fn create(&self, instance: SagaInstance) -> Result<(), MessagingError> {
        let mut guard = self.write()?;
        if guard.contains_key(&instance.id) {
            return Err(MessagingError::DuplicateMessage(instance.id));
        }
        guard.insert(instance.id, instance);
        Ok(())
    }

    async fn load(&self, id: Uuid) -> Result<Option<SagaInstance>, MessagingError> {
        Ok(self.read()?.get(&id).cloned())
    }

    async fn save(&self, instance: &SagaInstance) -> Result<(), MessagingError> {
        let mut guard = self.write()?;
        let stored = guard
            .get_mut(&instance.id)
            .ok_or(MessagingError::UnknownSaga(instance.id))?;
        if stored.revision.checked_add(1) != Some(instance.revision) {
            return Err(MessagingError::SagaConflict(instance.id));
        }
        *stored = instance.clone();
        Ok(())
    }

    async fn incomplete(&self, limit: usize) -> Result<Vec<SagaInstance>, MessagingError> {
        let guard = self.read()?;
        let mut instances: Vec<_> = guard
            .values()
            .filter(|instance| !instance.state.is_terminal())
            .cloned()
            .collect();
        instances.sort_by_key(|instance| instance.updated_at);
        instances.truncate(limit);
        Ok(instances)
    }
}
