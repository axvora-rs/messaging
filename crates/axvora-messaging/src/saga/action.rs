use std::sync::Arc;

use async_trait::async_trait;

use crate::MessagingError;

use super::SagaStepContext;

/// One saga participant. Implementations must be idempotent: the executor
/// guarantees ordering and persistence, not exactly-once side effects.
#[async_trait]
pub trait SagaAction: Send + Sync {
    /// Forward action. Re-running it after a crash must be safe.
    async fn execute(&self, context: &SagaStepContext<'_>) -> Result<(), MessagingError>;

    /// Undo of [`SagaAction::execute`]. It runs only for steps whose forward
    /// action completed, and must itself be idempotent.
    async fn compensate(&self, context: &SagaStepContext<'_>) -> Result<(), MessagingError>;
}

/// A named step binding an action into a [`SagaDefinition`].
#[derive(Clone)]
pub struct SagaStep {
    pub(crate) name: String,
    pub(crate) action: Arc<dyn SagaAction>,
}

impl SagaStep {
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// Ordered steps that make up one saga.
#[derive(Clone)]
pub struct SagaDefinition {
    name: String,
    steps: Vec<SagaStep>,
}

impl SagaDefinition {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            steps: Vec::new(),
        }
    }

    /// Appends a step. Steps run in insertion order; compensation runs in the
    /// reverse order.
    pub fn step(mut self, name: impl Into<String>, action: impl SagaAction + 'static) -> Self {
        self.steps.push(SagaStep {
            name: name.into(),
            action: Arc::new(action),
        });
        self
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn steps(&self) -> &[SagaStep] {
        &self.steps
    }

    pub(crate) fn step_names(&self) -> Vec<String> {
        self.steps.iter().map(|step| step.name.clone()).collect()
    }
}
