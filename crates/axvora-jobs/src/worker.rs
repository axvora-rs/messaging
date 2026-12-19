use std::{collections::BTreeMap, time::Duration};

use async_trait::async_trait;
use futures_util::{StreamExt, stream::FuturesUnordered};
use tracing::Instrument;
use uuid::Uuid;

use crate::failure::{JobFailure, JobFailureObserver};
use crate::model::{Job, JobError};
use crate::queue::JobQueue;

#[cfg(test)]
mod tests;

/// Handles one job kind. Returning an error records a failure and lets the
/// queue schedule a bounded retry.
#[async_trait]
pub trait JobHandler: Send + Sync {
    async fn handle(&self, job: &Job, progress: &dyn ProgressReporter) -> Result<(), String>;
}

/// Continuation handed to [`JobMiddleware`]: running it invokes the next
/// middleware or, at the end of the chain, the job handler itself.
pub struct NextJob<'a> {
    handler: std::sync::Arc<dyn JobHandler>,
    rest: &'a [std::sync::Arc<dyn JobMiddleware>],
}

impl NextJob<'_> {
    /// Runs the remainder of the pipeline for this job.
    pub async fn run(&self, job: &Job, progress: &dyn ProgressReporter) -> Result<(), String> {
        match self.rest.split_first() {
            Some((middleware, tail)) => {
                middleware
                    .process(
                        job,
                        progress,
                        &NextJob {
                            handler: std::sync::Arc::clone(&self.handler),
                            rest: tail,
                        },
                    )
                    .await
            }
            None => self.handler.handle(job, progress).await,
        }
    }
}

/// Execution-policy hook around every handler invocation (Laravel job
/// middleware / Nest interceptor shape, as a typed Rust chain).
///
/// The default implementation simply continues the pipeline. Overrides may
/// observe or transform the outcome, short-circuit by returning without
/// calling `next.run` (the job then counts as succeeded without running its
/// handler), or fail the job by returning `Err`, which is recorded and
/// classified exactly like a handler failure.
#[async_trait]
pub trait JobMiddleware: Send + Sync {
    async fn process(
        &self,
        job: &Job,
        progress: &dyn ProgressReporter,
        next: &NextJob<'_>,
    ) -> Result<(), String> {
        next.run(job, progress).await
    }
}

async fn run_pipeline(
    middlewares: &[std::sync::Arc<dyn JobMiddleware>],
    handler: std::sync::Arc<dyn JobHandler>,
    job: &Job,
    progress: &dyn ProgressReporter,
) -> Result<(), String> {
    match middlewares.split_first() {
        Some((middleware, rest)) => {
            middleware
                .process(job, progress, &NextJob { handler, rest })
                .await
        }
        None => handler.handle(job, progress).await,
    }
}

/// Progress sink handed to a running handler.
#[async_trait]
pub trait ProgressReporter: Send + Sync {
    async fn report(&self, percent: u8, message: Option<&str>) -> Result<(), JobError>;
    /// Cooperative cancellation signal for the current job execution.
    fn cancellation_token(&self) -> tokio_util::sync::CancellationToken;
}

struct QueueProgress<'a, Q: JobQueue + ?Sized> {
    queue: &'a Q,
    claimed: &'a Job,
    cancellation: tokio_util::sync::CancellationToken,
}

#[async_trait]
impl<Q: JobQueue + ?Sized> ProgressReporter for QueueProgress<'_, Q> {
    async fn report(&self, percent: u8, message: Option<&str>) -> Result<(), JobError> {
        self.queue
            .progress_claim(self.claimed, percent, message)
            .await
    }

    fn cancellation_token(&self) -> tokio_util::sync::CancellationToken {
        self.cancellation.clone()
    }
}

/// Kind-to-handler registry. Unknown kinds are failed, never dropped.
#[derive(Clone, Default)]
pub struct HandlerRegistry {
    handlers: BTreeMap<String, std::sync::Arc<dyn JobHandler>>,
}

impl HandlerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register<H: JobHandler + 'static>(&mut self, kind: impl Into<String>, handler: H) {
        self.handlers
            .insert(kind.into(), std::sync::Arc::new(handler));
    }

    pub fn kinds(&self) -> impl Iterator<Item = &str> {
        self.handlers.keys().map(String::as_str)
    }

    fn get(&self, kind: &str) -> Option<std::sync::Arc<dyn JobHandler>> {
        self.handlers.get(kind).cloned()
    }
}

/// Worker identity and resource bounds.
#[derive(Clone)]
pub struct WorkerConfig {
    pub worker_id: String,
    /// Maximum jobs claimed per batch, bounding concurrent handler work.
    pub concurrency: usize,
    pub lease: Duration,
    pub poll_interval: Duration,
    /// Notified after a failure is recorded by the queue (`None` disables).
    pub failure_observer: Option<std::sync::Arc<dyn JobFailureObserver>>,
    /// Execution-policy chain run around every handler invocation, in order.
    pub middleware: Vec<std::sync::Arc<dyn JobMiddleware>>,
}

impl std::fmt::Debug for WorkerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerConfig")
            .field("worker_id", &self.worker_id)
            .field("concurrency", &self.concurrency)
            .field("lease", &self.lease)
            .field("poll_interval", &self.poll_interval)
            .field(
                "failure_observer",
                &self.failure_observer.as_ref().map(|_| "<set>"),
            )
            .field("middleware", &self.middleware.len())
            .finish()
    }
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            worker_id: format!("worker-{}", Uuid::new_v4()),
            concurrency: 4,
            lease: Duration::from_secs(60),
            poll_interval: Duration::from_secs(1),
            failure_observer: None,
            middleware: Vec::new(),
        }
    }
}

/// Counters for one worker pass.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WorkerStats {
    pub claimed: usize,
    pub succeeded: usize,
    pub retried: usize,
    pub failed: usize,
    pub cancelled: usize,
}

async fn notify_failure(config: &WorkerConfig, job: &Job, error: String, will_retry: bool) {
    if let Some(observer) = &config.failure_observer {
        observer
            .on_failure(&JobFailure {
                job_id: job.id,
                kind: job.kind.clone(),
                tenant_id: job.tenant_id.as_ref().map(|tenant| tenant.to_string()),
                attempts: job.attempts,
                max_attempts: job.max_attempts,
                error,
                will_retry,
            })
            .await;
    }
}

/// Claims and processes one batch of due jobs concurrently. All claimed jobs
/// are driven to completion even if another claim encounters a queue error.
pub async fn process_once<Q: JobQueue + ?Sized>(
    queue: &Q,
    registry: &HandlerRegistry,
    config: &WorkerConfig,
) -> Result<WorkerStats, JobError> {
    let jobs = queue
        .claim(&config.worker_id, config.concurrency, config.lease)
        .await?;
    let mut stats = WorkerStats {
        claimed: jobs.len(),
        ..WorkerStats::default()
    };
    let mut running: FuturesUnordered<_> = jobs
        .iter()
        .map(|job| process_job(queue, registry, config, job))
        .collect();
    let mut first_error = None;
    while let Some(outcome) = running.next().await {
        match outcome {
            Ok(JobOutcome::Succeeded) => stats.succeeded += 1,
            Ok(JobOutcome::Retried) => stats.retried += 1,
            Ok(JobOutcome::Failed) => stats.failed += 1,
            Ok(JobOutcome::Cancelled) => stats.cancelled += 1,
            Ok(JobOutcome::AlreadyFinished) => {}
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(stats),
    }
}

enum JobOutcome {
    Succeeded,
    Retried,
    Failed,
    Cancelled,
    AlreadyFinished,
}

async fn process_job<Q: JobQueue + ?Sized>(
    queue: &Q,
    registry: &HandlerRegistry,
    config: &WorkerConfig,
    job: &Job,
) -> Result<JobOutcome, JobError> {
    let Some(handler) = registry.get(&job.kind) else {
        let error = format!("no handler registered for kind `{}`", job.kind);
        queue.fail_claim(job, error.clone()).await?;
        notify_failure(config, job, error, job.attempts < job.max_attempts).await;
        return Ok(JobOutcome::Failed);
    };
    let cancellation = tokio_util::sync::CancellationToken::new();
    let progress = QueueProgress {
        queue,
        claimed: job,
        cancellation: cancellation.clone(),
    };
    let result = tokio::select! {
        result = run_pipeline(
            &config.middleware,
            std::sync::Arc::clone(&handler),
            job,
            &progress,
        )
        .instrument(tracing::info_span!(
            "job.handle",
            job_id = %job.id,
            kind = %job.kind,
            tenant = job.tenant_id.as_ref().map(|tenant| tenant.as_str()),
            traceparent = job.traceparent.as_deref(),
            tracestate = job.tracestate.as_deref(),
        )) => Some(result),
        state = wait_for_cancellation(queue, job.id) => {
            cancellation.cancel();
            match state {
                Ok(()) => None,
                Err(error) => return Err(error),
            }
        }
    };
    let Some(result) = result else {
        return Ok(JobOutcome::Cancelled);
    };
    match result {
        Ok(()) => match queue.complete_claim(job).await {
            Ok(()) => Ok(JobOutcome::Succeeded),
            // A cancellation while the handler ran is not a worker error.
            Err(JobError::AlreadyFinished(_)) if queue.is_cancelled(job.id).await? => {
                Ok(JobOutcome::Cancelled)
            }
            Err(JobError::AlreadyFinished(_)) => Ok(JobOutcome::AlreadyFinished),
            Err(error) => Err(error),
        },
        Err(error) => match queue.fail_claim(job, error.clone()).await {
            Ok(()) => {
                // The claim already incremented the attempt counter, so the
                // snapshot tells whether the queue scheduled a retry.
                let will_retry = job.attempts < job.max_attempts;
                notify_failure(config, job, error, will_retry).await;
                if will_retry {
                    Ok(JobOutcome::Retried)
                } else {
                    Ok(JobOutcome::Failed)
                }
            }
            Err(JobError::AlreadyFinished(_)) if queue.is_cancelled(job.id).await? => {
                Ok(JobOutcome::Cancelled)
            }
            Err(JobError::AlreadyFinished(_)) => Ok(JobOutcome::AlreadyFinished),
            Err(error) => Err(error),
        },
    }
}

async fn wait_for_cancellation<Q: JobQueue + ?Sized>(queue: &Q, id: Uuid) -> Result<(), JobError> {
    loop {
        if queue.is_cancelled(id).await? {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Runs worker passes until the shutdown flag becomes true.
pub async fn run_worker<Q: JobQueue + ?Sized>(
    queue: &Q,
    registry: &HandlerRegistry,
    config: &WorkerConfig,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<WorkerStats, JobError> {
    let mut total = WorkerStats::default();
    loop {
        if *shutdown.borrow() {
            break;
        }
        let stats = process_once(queue, registry, config).await?;
        total.claimed += stats.claimed;
        total.succeeded += stats.succeeded;
        total.retried += stats.retried;
        total.failed += stats.failed;
        total.cancelled += stats.cancelled;
        if stats.claimed == 0 {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                _ = tokio::time::sleep(config.poll_interval) => {}
            }
        }
    }
    Ok(total)
}
