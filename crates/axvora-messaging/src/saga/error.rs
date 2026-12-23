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

impl SagaError {
    /// Stable, redacted operator-facing summary (no payloads or tenant values).
    #[allow(dead_code)] // available for resume/operator paths that persist last_error
    pub(crate) fn redacted_summary(&self) -> String {
        match self {
            Self::UnknownSaga(_) => "saga is unknown".to_owned(),
            Self::SagaDefinitionMismatch => "saga definition does not match".to_owned(),
            Self::SagaConflict(_) => "saga was modified concurrently".to_owned(),
            Self::SagaPayloadMismatch => "saga payload does not match".to_owned(),
            Self::Messaging(error) => error.redacted_summary(),
        }
    }
}
