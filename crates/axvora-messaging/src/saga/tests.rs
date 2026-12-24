use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tokio::sync::Barrier;
use uuid::Uuid;

use super::*;
use crate::MessagingError;

#[derive(Clone, Default)]
struct Journal {
    entries: Arc<Mutex<Vec<String>>>,
}

impl Journal {
    fn record(&self, entry: impl Into<String>) {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(entry.into());
    }

    fn entries(&self) -> Vec<String> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

struct RecordingAction {
    label: &'static str,
    journal: Journal,
    execute_fails: Arc<AtomicBool>,
    compensate_fails: Arc<AtomicBool>,
}

impl RecordingAction {
    fn new(
        label: &'static str,
        journal: &Journal,
        execute_fails: &Arc<AtomicBool>,
        compensate_fails: &Arc<AtomicBool>,
    ) -> Self {
        Self {
            label,
            journal: journal.clone(),
            execute_fails: Arc::clone(execute_fails),
            compensate_fails: Arc::clone(compensate_fails),
        }
    }
}

#[async_trait]
impl SagaAction for RecordingAction {
    async fn execute(&self, context: &SagaStepContext<'_>) -> Result<(), MessagingError> {
        self.journal
            .record(format!("execute:{}:{}", self.label, context.step));
        if self.execute_fails.load(Ordering::SeqCst) {
            return Err(MessagingError::Publish("forward failure".to_owned()));
        }
        Ok(())
    }

    async fn compensate(&self, context: &SagaStepContext<'_>) -> Result<(), MessagingError> {
        self.journal
            .record(format!("compensate:{}:{}", self.label, context.step));
        if self.compensate_fails.load(Ordering::SeqCst) {
            return Err(MessagingError::Publish("compensation failure".to_owned()));
        }
        Ok(())
    }
}

fn flags() -> (Arc<AtomicBool>, Arc<AtomicBool>) {
    (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    )
}

fn definition(
    name: &str,
    labels: &[&'static str],
    journal: &Journal,
    execute_fails: &[Arc<AtomicBool>],
    compensate_fails: &[Arc<AtomicBool>],
) -> SagaDefinition {
    let mut definition = SagaDefinition::new(name);
    for (index, label) in labels.iter().enumerate() {
        definition = definition.step(
            *label,
            RecordingAction::new(
                label,
                journal,
                &execute_fails[index],
                &compensate_fails[index],
            ),
        );
    }
    definition
}

#[tokio::test]
async fn saga_runs_steps_in_order_and_completes() {
    let store = MemorySagaStore::new();
    let journal = Journal::default();
    let (execute_fails, compensate_fails) = flags();
    let saga = definition(
        "checkout",
        &["reserve", "charge", "ship"],
        &journal,
        &[
            Arc::clone(&execute_fails),
            Arc::clone(&execute_fails),
            Arc::clone(&execute_fails),
        ],
        &[
            Arc::clone(&compensate_fails),
            Arc::clone(&compensate_fails),
            Arc::clone(&compensate_fails),
        ],
    );
    let request = SagaRequest::new(serde_json::json!({ "order": 7 }));

    let outcome = run_saga(&saga, &store, request.clone())
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(outcome, SagaOutcome::Completed);
    assert_eq!(
        journal.entries(),
        [
            "execute:reserve:reserve",
            "execute:charge:charge",
            "execute:ship:ship"
        ]
    );
    let instance = store
        .get(request.id)
        .unwrap_or_else(|| panic!("instance was not persisted"));
    assert_eq!(instance.state, SagaState::Completed);
    assert!(
        instance
            .steps
            .iter()
            .all(|step| step.state == SagaStepState::Completed)
    );
}

#[tokio::test]
async fn failure_compensates_completed_steps_in_reverse() {
    let store = MemorySagaStore::new();
    let journal = Journal::default();
    let (execute_fails, compensate_fails) = flags();
    let charge_fails = Arc::new(AtomicBool::new(true));
    let saga = definition(
        "checkout",
        &["reserve", "charge", "ship"],
        &journal,
        &[
            Arc::clone(&execute_fails),
            charge_fails,
            Arc::clone(&execute_fails),
        ],
        &[
            Arc::clone(&compensate_fails),
            Arc::clone(&compensate_fails),
            Arc::clone(&compensate_fails),
        ],
    );
    let request = SagaRequest::new(serde_json::json!({}));

    let outcome = run_saga(&saga, &store, request.clone())
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(outcome, SagaOutcome::Compensated);
    assert_eq!(
        journal.entries(),
        [
            "execute:reserve:reserve",
            "execute:charge:charge",
            "compensate:reserve:reserve"
        ]
    );
    let instance = store
        .get(request.id)
        .unwrap_or_else(|| panic!("instance was not persisted"));
    assert_eq!(instance.state, SagaState::Compensated);
    assert_eq!(instance.failed_step(), Some("charge"));
    assert_eq!(instance.steps[1].state, SagaStepState::Failed);
    assert!(instance.steps[1].last_error.is_some());
    assert!(instance.last_error.is_some());
    // The step after the failure never ran.
    assert_eq!(instance.steps[2].attempts, 0);
}

#[tokio::test]
async fn running_a_finished_saga_again_replays_nothing() {
    let store = MemorySagaStore::new();
    let journal = Journal::default();
    let (execute_fails, compensate_fails) = flags();
    let saga = definition(
        "checkout",
        &["reserve", "charge"],
        &journal,
        &[Arc::clone(&execute_fails), Arc::clone(&execute_fails)],
        &[Arc::clone(&compensate_fails), Arc::clone(&compensate_fails)],
    );
    let request = SagaRequest::new(serde_json::json!({}));
    run_saga(&saga, &store, request.clone())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let after_first = journal.entries();

    let outcome = run_saga(&saga, &store, request)
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(outcome, SagaOutcome::Completed);
    assert_eq!(journal.entries(), after_first);
}

#[tokio::test]
async fn compensation_failure_is_observable_and_resumable() {
    let store = MemorySagaStore::new();
    let journal = Journal::default();
    let (execute_fails, compensate_fails) = flags();
    let charge_fails = Arc::new(AtomicBool::new(true));
    let reserve_compensation_fails = Arc::new(AtomicBool::new(true));
    let saga = definition(
        "checkout",
        &["reserve", "charge"],
        &journal,
        &[Arc::clone(&execute_fails), charge_fails],
        &[
            reserve_compensation_fails.clone(),
            Arc::clone(&compensate_fails),
        ],
    );
    let request = SagaRequest::new(serde_json::json!({}));

    let outcome = run_saga(&saga, &store, request.clone())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(outcome, SagaOutcome::CompensationFailed);
    let failed = store
        .get(request.id)
        .unwrap_or_else(|| panic!("instance was not persisted"));
    assert_eq!(failed.state, SagaState::Failed);
    assert_eq!(failed.failed_step(), Some("reserve"));
    assert_eq!(failed.steps[0].state, SagaStepState::Compensating);
    assert_eq!(
        store
            .incomplete(10)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .len(),
        1
    );
    assert!(matches!(
        store.incomplete(0).await,
        Err(SagaError::Messaging(MessagingError::UnsupportedOperation(
            "incomplete saga batch limit out of range"
        )))
    ));
    assert!(matches!(
        store
            .incomplete(MAX_INCOMPLETE_BATCH.saturating_add(1))
            .await,
        Err(SagaError::Messaging(MessagingError::UnsupportedOperation(
            "incomplete saga batch limit out of range"
        )))
    ));

    reserve_compensation_fails.store(false, Ordering::SeqCst);
    let outcome = run_saga(&saga, &store, request.clone())
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(outcome, SagaOutcome::Compensated);
    let resumed = store
        .get(request.id)
        .unwrap_or_else(|| panic!("instance was not persisted"));
    assert_eq!(resumed.state, SagaState::Compensated);
    assert_eq!(
        journal.entries(),
        [
            "execute:reserve:reserve",
            "execute:charge:charge",
            "compensate:reserve:reserve",
            "compensate:reserve:reserve"
        ]
    );
    // Forward steps were not replayed during resume.
    assert_eq!(
        journal
            .entries()
            .iter()
            .filter(|entry| entry.starts_with("execute:"))
            .count(),
        2
    );
}

#[tokio::test]
async fn resume_with_a_different_payload_is_rejected() {
    let store = MemorySagaStore::new();
    let journal = Journal::default();
    let (execute_fails, compensate_fails) = flags();
    let saga = definition(
        "checkout",
        &["reserve"],
        &journal,
        &[Arc::clone(&execute_fails)],
        &[Arc::clone(&compensate_fails)],
    );
    let request = SagaRequest::new(serde_json::json!({ "order": 1 }));
    run_saga(&saga, &store, request.clone())
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let mismatched = SagaRequest::new(serde_json::json!({ "order": 2 })).with_id(request.id);
    assert!(matches!(
        run_saga(&saga, &store, mismatched).await,
        Err(SagaError::SagaPayloadMismatch)
    ));
}

#[tokio::test]
async fn stale_save_is_rejected_by_the_store() {
    let store = MemorySagaStore::new();
    let journal = Journal::default();
    let (execute_fails, compensate_fails) = flags();
    let saga = definition(
        "checkout",
        &["reserve"],
        &journal,
        &[Arc::clone(&execute_fails)],
        &[Arc::clone(&compensate_fails)],
    );
    let request = SagaRequest::new(serde_json::json!({}));
    run_saga(&saga, &store, request.clone())
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    // Two writers load the same revision; only the first save may win.
    let mut first = store
        .get(request.id)
        .unwrap_or_else(|| panic!("instance was not persisted"));
    let mut second = first.clone();
    first.revision += 1;
    store
        .save(&first)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    second.revision += 1;
    assert!(matches!(
        store.save(&second).await,
        Err(SagaError::SagaConflict(id)) if id == request.id
    ));
}

/// Store wrapper that forces two concurrent runs to load the same revision
/// before either can save.
struct RacingStore {
    inner: MemorySagaStore,
    barrier: Barrier,
}

#[async_trait]
impl SagaStore for RacingStore {
    async fn create(&self, instance: SagaInstance) -> Result<(), SagaError> {
        self.inner.create(instance).await
    }

    async fn load(&self, id: Uuid) -> Result<Option<SagaInstance>, SagaError> {
        let loaded = self.inner.load(id).await?;
        self.barrier.wait().await;
        Ok(loaded)
    }

    async fn save(&self, instance: &SagaInstance) -> Result<(), SagaError> {
        self.inner.save(instance).await
    }

    async fn incomplete(&self, limit: usize) -> Result<Vec<SagaInstance>, SagaError> {
        self.inner.incomplete(limit).await
    }
}

#[tokio::test]
async fn concurrent_runs_of_one_saga_execute_each_step_once() {
    let store = RacingStore {
        inner: MemorySagaStore::new(),
        barrier: Barrier::new(2),
    };
    let journal = Journal::default();
    let (execute_fails, compensate_fails) = flags();
    let saga = definition(
        "checkout",
        &["reserve"],
        &journal,
        &[Arc::clone(&execute_fails)],
        &[Arc::clone(&compensate_fails)],
    );
    let request = SagaRequest::new(serde_json::json!({}));
    store
        .inner
        .create(SagaInstance::new(
            request.id,
            saga.name(),
            request.tenant.clone(),
            request.payload.clone(),
            saga.step_names(),
        ))
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let (left, right) = tokio::join!(
        run_saga(&saga, &store, request.clone()),
        run_saga(&saga, &store, request.clone()),
    );
    let results = [left, right];
    assert_eq!(
        results
            .iter()
            .filter(|result| matches!(result, Ok(SagaOutcome::Completed)))
            .count(),
        1
    );
    assert_eq!(
        results
            .iter()
            .filter(|result| matches!(result, Err(SagaError::SagaConflict(_))))
            .count(),
        1
    );
    assert_eq!(
        journal
            .entries()
            .iter()
            .filter(|entry| entry.starts_with("execute:"))
            .count(),
        1
    );
    assert_eq!(
        store.inner.get(request.id).map(|instance| instance.state),
        Some(SagaState::Completed)
    );
}

#[tokio::test]
async fn resume_fails_closed_on_tenant_or_definition_mismatch() {
    let store = MemorySagaStore::new();
    let journal = Journal::default();
    let (execute_fails, compensate_fails) = flags();
    let saga = definition(
        "checkout",
        &["reserve"],
        &journal,
        &[Arc::clone(&execute_fails)],
        &[Arc::clone(&compensate_fails)],
    );
    let other = definition(
        "refund",
        &["reserve"],
        &journal,
        &[Arc::clone(&execute_fails)],
        &[Arc::clone(&compensate_fails)],
    );
    let id = Uuid::new_v4();
    let request = SagaRequest::new(serde_json::json!({}))
        .with_id(id)
        .with_tenant("acme");
    run_saga(&saga, &store, request)
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let mismatched_tenant = SagaRequest::new(serde_json::json!({}))
        .with_id(id)
        .with_tenant("globex");
    assert!(matches!(
        run_saga(&saga, &store, mismatched_tenant).await,
        Err(SagaError::Messaging(MessagingError::TenantMismatch))
    ));

    let mismatched_definition = SagaRequest::new(serde_json::json!({}))
        .with_id(id)
        .with_tenant("acme");
    assert!(matches!(
        run_saga(&other, &store, mismatched_definition).await,
        Err(SagaError::SagaDefinitionMismatch)
    ));
}

#[tokio::test]
async fn saga_instance_round_trips_through_storage_encoding() {
    let store = MemorySagaStore::new();
    let journal = Journal::default();
    let (execute_fails, compensate_fails) = flags();
    let saga = definition(
        "checkout",
        &["reserve"],
        &journal,
        &[Arc::clone(&execute_fails)],
        &[Arc::clone(&compensate_fails)],
    );
    let request = SagaRequest::new(serde_json::json!({ "order": 1 }));
    run_saga(&saga, &store, request.clone())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let instance = store
        .get(request.id)
        .unwrap_or_else(|| panic!("instance was not persisted"));

    let encoded = serde_json::to_string(&instance).unwrap_or_else(|error| panic!("{error}"));
    let decoded: SagaInstance =
        serde_json::from_str(&encoded).unwrap_or_else(|error| panic!("{error}"));

    assert_eq!(decoded, instance);
    assert_eq!(decoded.id, request.id);
}
