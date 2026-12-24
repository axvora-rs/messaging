use thiserror::Error;
use uuid::Uuid;

use crate::MessagingError;

/// Failures from the saga orchestration API.
///
/// Saga-specific variants live here so [`MessagingError`] stays SemVer-compatible
/// with 0.2.0. Underlying messaging failures (publish, tenant mismatch, storage,
/// duplicates) are carried via [`SagaError::Messaging`].
#[derive(Debug, Error)]
pub enum SagaError {
    #[error("saga `{0}` is unknown")]
    UnknownSaga(Uuid),
    #[error("saga instance does not match the provided definition")]
    SagaDefinitionMismatch,
    #[error("saga `{0}` was modified concurrently")]
    SagaConflict(Uuid),
    #[error("saga payload does not match the instance payload")]
    SagaPayloadMismatch,
    #[error(transparent)]
    Messaging(#[from] MessagingError),
}
