//! Saga orchestration for multi-step operations that span services.
//!
//! A saga is an ordered list of steps. Every step has a forward action and a
//! compensating action. The forward pass runs steps in order; the first
//! failure switches the saga to compensation, which runs the compensating
//! actions of completed steps in reverse order.
//!
//! Progress is persisted after every transition, so a process restart resumes
//! from the last recorded step instead of replaying completed work. Steps are
//! executed at least once: an action may run again after a crash between its
//! side effect and the progress write, so actions must be idempotent keyed by
//! the saga and step identifiers.
//!
//! `SagaInstance` records the step states, attempt counts, and redacted failure
//! summaries so operators can observe and retry a stuck compensation.

mod action;
mod error;
mod executor;
mod model;
mod store;

pub use action::{SagaAction, SagaDefinition, SagaStep};
pub use error::SagaError;
pub use executor::run_saga;
pub use model::{
    SagaInstance, SagaOutcome, SagaRequest, SagaState, SagaStepContext, SagaStepRecord,
    SagaStepState,
};
pub use store::{MAX_INCOMPLETE_BATCH, MemorySagaStore, SagaStore};

/// Wire compatibility version for persisted saga records.
///
/// Version 2 added the payload digest and the optimistic-concurrency revision.
pub const SAGA_PROTOCOL_VERSION: u32 = 2;

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
