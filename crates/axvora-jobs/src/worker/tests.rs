use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use tokio::sync::{Barrier, Notify};
use uuid::Uuid;

use super::{HandlerRegistry, JobHandler, ProgressReporter, WorkerConfig, process_once};
use crate::{Job, JobError, JobQueue, MemoryJobQueue};

struct RendezvousHandler(Arc<Barrier>);

#[async_trait]
impl JobHandler for RendezvousHandler {
    async fn handle(&self, _job: &Job, _progress: &dyn ProgressReporter) -> Result<(), String> {
        self.0.wait().await;
        Ok(())
    }
}

#[tokio::test]
async fn claimed_jobs_run_concurrently_within_the_configured_limit() -> Result<(), JobError> {
    let queue = MemoryJobQueue::new();
    for _ in 0..3 {
        queue
            .enqueue(Job::new("rendezvous", serde_json::json!({})))
            .await?;
    }
    let mut registry = HandlerRegistry::new();
    registry.register("rendezvous", RendezvousHandler(Arc::new(Barrier::new(2))));
    let config = WorkerConfig {
        concurrency: 2,
        ..WorkerConfig::default()
    };
    let stats = tokio::time::timeout(
        Duration::from_secs(2),
        process_once(&queue, &registry, &config),
    )
    .await
    .unwrap_or_else(|_| panic!("both handlers must start before either completes"))?;
    assert_eq!(stats.claimed, 2);
    assert_eq!(stats.succeeded, 2);
    Ok(())
}

struct FailingCompletionQueue {
    inner: MemoryJobQueue,
    failure: Arc<Notify>,
    completed: AtomicBool,
}

#[async_trait]
impl JobQueue for FailingCompletionQueue {
    async fn enqueue(&self, job: Job) -> Result<(), JobError> {
        self.inner.enqueue(job).await
    }

    async fn claim(
        &self,
        worker: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<Job>, JobError> {
        self.inner.claim(worker, limit, lease).await
    }

    async fn complete(&self, id: Uuid) -> Result<(), JobError> {
        self.inner.complete(id).await
    }

    async fn fail(&self, id: Uuid, error: impl Into<String> + Send) -> Result<(), JobError> {
        self.inner.fail(id, error).await
    }

    async fn complete_claim(&self, job: &Job) -> Result<(), JobError> {
        if job.kind == "fail" {
            self.failure.notify_one();
            return Err(JobError::Unsupported("simulated completion failure"));
        }
        self.inner.complete_claim(job).await?;
        self.completed.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn cancel(&self, id: Uuid) -> Result<(), JobError> {
        self.inner.cancel(id).await
    }

    async fn is_cancelled(&self, id: Uuid) -> Result<bool, JobError> {
        self.inner.is_cancelled(id).await
    }
}

struct WaitForFailure(Arc<Notify>);

#[async_trait]
impl JobHandler for WaitForFailure {
    async fn handle(&self, job: &Job, _progress: &dyn ProgressReporter) -> Result<(), String> {
        if job.kind == "wait" {
            self.0.notified().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn queue_error_does_not_drop_other_claimed_jobs() -> Result<(), JobError> {
    let failure = Arc::new(Notify::new());
    let queue = FailingCompletionQueue {
        inner: MemoryJobQueue::new(),
        failure: Arc::clone(&failure),
        completed: AtomicBool::new(false),
    };
    let mut registry = HandlerRegistry::new();
    for kind in ["fail", "wait"] {
        queue.enqueue(Job::new(kind, serde_json::json!({}))).await?;
        registry.register(kind, WaitForFailure(Arc::clone(&failure)));
    }
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        process_once(&queue, &registry, &WorkerConfig::default()),
    )
    .await
    .unwrap_or_else(|_| panic!("the remaining claim must finish"));
    assert!(matches!(result, Err(JobError::Unsupported(_))));
    assert!(queue.completed.load(Ordering::SeqCst));
    Ok(())
}
