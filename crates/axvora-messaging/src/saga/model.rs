use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

/// Overall lifecycle state of a saga instance.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SagaState {
    /// The forward pass is running or waiting to be resumed.
    Running,
    /// Every step succeeded.
    Completed,
    /// A step failed and compensating actions are being run.
    Compensating,
    /// Every completed step was compensated successfully.
    Compensated,
    /// Compensation itself failed. The instance is resumable, not terminal.
    Failed,
}

impl SagaState {
    /// Terminal states never do more work when resumed.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Compensated)
    }

    /// True when the saga still needs attention from an operator or a retry.
    pub fn needs_attention(self) -> bool {
        matches!(self, Self::Compensating | Self::Failed)
    }
}

/// Per-step lifecycle state.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SagaStepState {
    Pending,
    Running,
    Completed,
    Compensating,
    Compensated,
    Failed,
}

/// Persisted progress for one step.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SagaStepRecord {
    pub name: String,
    pub state: SagaStepState,
    pub attempts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

impl SagaStepRecord {
    fn pending(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            state: SagaStepState::Pending,
            attempts: 0,
            last_error: None,
        }
    }
}

/// Durable state for one saga execution.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct SagaInstance {
    pub id: Uuid,
    pub definition: String,
    /// Tenant that owns the instance. `None` is a platform-level saga.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    pub payload: serde_json::Value,
    /// SHA-256 of the canonical request payload, bound when the instance is
    /// created. A resume with a different payload is rejected.
    #[serde(default)]
    pub payload_digest: String,
    pub state: SagaState,
    pub steps: Vec<SagaStepRecord>,
    /// Last redacted failure, kept for operators.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// Monotonic revision used for optimistic concurrency. Every persisted
    /// write advances it by one, and [`SagaStore::save`](crate::saga::SagaStore::save)
    /// rejects a write whose revision is not exactly one past the stored one.
    #[serde(default)]
    pub revision: u64,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

impl SagaInstance {
    pub(crate) fn new(
        id: Uuid,
        definition: &str,
        tenant: Option<String>,
        payload: serde_json::Value,
        step_names: Vec<String>,
    ) -> Self {
        let now = Timestamp::now();
        let payload_digest = payload_digest(&payload);
        Self {
            id,
            definition: definition.to_owned(),
            tenant,
            payload,
            payload_digest,
            state: SagaState::Running,
            steps: step_names
                .into_iter()
                .map(SagaStepRecord::pending)
                .collect(),
            last_error: None,
            revision: 0,
            created_at: now,
            updated_at: now,
        }
    }

    /// Name of the first step that failed or whose compensation failed.
    pub fn failed_step(&self) -> Option<&str> {
        self.steps
            .iter()
            .find(|step| {
                matches!(
                    step.state,
                    SagaStepState::Failed | SagaStepState::Compensating
                ) && step.last_error.is_some()
            })
            .map(|step| step.name.as_str())
    }
}

/// Parameters for starting or resuming one saga instance.
#[derive(Clone, PartialEq)]
pub struct SagaRequest {
    pub id: Uuid,
    /// Must match the tenant stored on an existing instance when resuming.
    pub tenant: Option<String>,
    pub payload: serde_json::Value,
}

impl SagaRequest {
    pub fn new(payload: impl Into<serde_json::Value>) -> Self {
        Self {
            id: Uuid::new_v4(),
            tenant: None,
            payload: payload.into(),
        }
    }

    pub fn with_id(mut self, id: Uuid) -> Self {
        self.id = id;
        self
    }

    pub fn with_tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }
}

/// Read-only view passed to a step action.
pub struct SagaStepContext<'a> {
    pub saga_id: Uuid,
    pub step: &'a str,
    pub payload: &'a serde_json::Value,
}

/// Result of running a saga to a stopping point.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SagaOutcome {
    /// All forward steps succeeded.
    Completed,
    /// A step failed and every completed step was compensated.
    Compensated,
    /// A step failed and at least one compensating action also failed.
    /// The persisted instance records which step and is resumable.
    CompensationFailed,
}

// Diagnostics never expose payloads, routing metadata, or tenant values.
impl std::fmt::Debug for SagaInstance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SagaInstance")
            .field("id", &self.id)
            .field("definition", &self.definition)
            .field("state", &self.state)
            .field("steps", &self.steps)
            .field("last_error", &self.last_error)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for SagaRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SagaRequest")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// Stable digest of a saga payload.
///
/// `serde_json::Value` objects are ordered maps, so the serialized form is
/// canonical for equal values. The digest is never logged; it only binds an
/// instance to the payload it was created with.
pub(crate) fn payload_digest(payload: &serde_json::Value) -> String {
    let encoded = serde_json::to_vec(payload).unwrap_or_default();
    format!("{:x}", Sha256::digest(encoded))
}
