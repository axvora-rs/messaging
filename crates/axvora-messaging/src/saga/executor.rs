use jiff::Timestamp;

use crate::MessagingError;

use super::{
    SagaDefinition, SagaInstance, SagaOutcome, SagaRequest, SagaState, SagaStepContext,
    SagaStepState, SagaStore,
};

/// Runs a saga forward, or resumes it from its persisted state.
///
/// - A new instance is created when the id is unknown.
/// - A terminal instance returns immediately without touching its steps.
/// - An instance awaiting compensation retries only unfinished compensation.
/// - Completed forward steps are never executed again.
///
/// The first forward failure starts compensation and returns
/// [`SagaOutcome::Compensated`] or [`SagaOutcome::CompensationFailed`]. A failed
/// compensation is persisted with state [`SagaState::Failed`] and can be
/// resumed by calling this function again with the same request.
pub async fn run_saga(
    definition: &SagaDefinition,
    store: &dyn SagaStore,
    request: SagaRequest,
) -> Result<SagaOutcome, MessagingError> {
    let mut instance = match store.load(request.id).await? {
        Some(instance) => {
            validate_instance(definition, &instance, &request)?;
            instance
        }
        None => {
            let instance = SagaInstance::new(
                request.id,
                definition.name(),
                request.tenant,
                request.payload,
                definition.step_names(),
            );
            store.create(instance.clone()).await?;
            instance
        }
    };

    if instance.state.is_terminal() {
        return Ok(match instance.state {
            SagaState::Compensated => SagaOutcome::Compensated,
            _ => SagaOutcome::Completed,
        });
    }
    if instance.state.needs_attention() {
        return compensate(definition, store, &mut instance).await;
    }

    let steps = definition.steps();
    for (index, step) in steps.iter().enumerate() {
        if instance.steps[index].state == SagaStepState::Completed {
            continue;
        }
        {
            let record = &mut instance.steps[index];
            record.state = SagaStepState::Running;
            record.attempts = record.attempts.saturating_add(1);
            instance.updated_at = Timestamp::now();
        }
        persist(store, &mut instance).await?;

        let context = SagaStepContext {
            saga_id: instance.id,
            step: &step.name,
            payload: &instance.payload,
        };
        match step.action.execute(&context).await {
            Ok(()) => {
                let record = &mut instance.steps[index];
                record.state = SagaStepState::Completed;
                record.last_error = None;
                instance.updated_at = Timestamp::now();
                persist(store, &mut instance).await?;
            }
            Err(error) => {
                let summary = error.redacted_summary();
                {
                    let record = &mut instance.steps[index];
                    record.state = SagaStepState::Failed;
                    record.last_error = Some(summary.clone());
                }
                instance.state = SagaState::Compensating;
                instance.last_error = Some(summary);
                instance.updated_at = Timestamp::now();
                persist(store, &mut instance).await?;
                tracing::warn!(
                    saga_id = %instance.id,
                    step = %step.name,
                    "saga step failed; starting compensation"
                );
                return compensate(definition, store, &mut instance).await;
            }
        }
    }

    instance.state = SagaState::Completed;
    instance.updated_at = Timestamp::now();
    persist(store, &mut instance).await?;
    Ok(SagaOutcome::Completed)
}

async fn persist(store: &dyn SagaStore, instance: &mut SagaInstance) -> Result<(), MessagingError> {
    instance.revision = instance
        .revision
        .checked_add(1)
        .ok_or(MessagingError::SagaConflict(instance.id))?;
    store.save(instance).await
}

async fn compensate(
    definition: &SagaDefinition,
    store: &dyn SagaStore,
    instance: &mut SagaInstance,
) -> Result<SagaOutcome, MessagingError> {
    if instance.state != SagaState::Compensating {
        instance.state = SagaState::Compensating;
        instance.updated_at = Timestamp::now();
        persist(store, instance).await?;
    }

    let steps = definition.steps();
    for (index, step) in steps.iter().enumerate().rev() {
        if !matches!(
            instance.steps[index].state,
            SagaStepState::Completed | SagaStepState::Compensating
        ) {
            continue;
        }
        {
            let record = &mut instance.steps[index];
            record.state = SagaStepState::Compensating;
            record.attempts = record.attempts.saturating_add(1);
            instance.updated_at = Timestamp::now();
        }
        persist(store, instance).await?;

        let context = SagaStepContext {
            saga_id: instance.id,
            step: &step.name,
            payload: &instance.payload,
        };
        match step.action.compensate(&context).await {
            Ok(()) => {
                let record = &mut instance.steps[index];
                record.state = SagaStepState::Compensated;
                record.last_error = None;
                instance.updated_at = Timestamp::now();
                persist(store, instance).await?;
            }
            Err(error) => {
                let summary = error.redacted_summary();
                instance.steps[index].last_error = Some(summary.clone());
                instance.state = SagaState::Failed;
                instance.last_error = Some(summary);
                instance.updated_at = Timestamp::now();
                persist(store, instance).await?;
                tracing::error!(
                    saga_id = %instance.id,
                    step = %step.name,
                    "saga compensation failed; instance needs a retry"
                );
                return Ok(SagaOutcome::CompensationFailed);
            }
        }
    }

    instance.state = SagaState::Compensated;
    instance.updated_at = Timestamp::now();
    persist(store, instance).await?;
    Ok(SagaOutcome::Compensated)
}

fn validate_instance(
    definition: &SagaDefinition,
    instance: &SagaInstance,
    request: &SagaRequest,
) -> Result<(), MessagingError> {
    if instance.definition != definition.name() || instance.tenant != request.tenant {
        return Err(if instance.tenant != request.tenant {
            MessagingError::TenantMismatch
        } else {
            MessagingError::SagaDefinitionMismatch
        });
    }
    let expected = definition.step_names();
    if instance.steps.len() != expected.len()
        || instance
            .steps
            .iter()
            .zip(expected)
            .any(|(record, name)| record.name != name)
    {
        return Err(MessagingError::SagaDefinitionMismatch);
    }
    if instance.payload_digest != super::model::payload_digest(&request.payload) {
        return Err(MessagingError::SagaPayloadMismatch);
    }
    Ok(())
}
