//! Background job contracts, retry policy, and cron scheduling.
//!
//! A job is a serializable unit of work identified by kind. Queues must claim
//! jobs atomically and honour leases so a crashed worker cannot strand work.
//! Retries use bounded exponential backoff; exhausted jobs move to a terminal
//! failed state rather than being retried forever.

#[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
pub mod sql;

use std::sync::RwLock;
use std::{collections::BTreeMap, time::Duration};

use async_trait::async_trait;
use axvora_tenancy::TenantId;
use cronexpr::{Crontab, parse_crontab};
use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

/// Lifecycle state of a job.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Pending,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl JobState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

/// One queued unit of work.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Job {
    pub id: Uuid,
    /// Tenant that owns this job. `None` is reserved for platform-wide jobs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<TenantId>,
    pub kind: String,
    pub payload: serde_json::Value,
    pub state: JobState,
    pub attempts: u32,
    pub max_attempts: u32,
    pub created_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduled_for: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_until: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// Completion percentage reported by the running handler, 0 to 100.
    #[serde(default)]
    pub progress: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub progress_message: Option<String>,
}

impl Job {
    pub fn new(kind: impl Into<String>, payload: impl Into<serde_json::Value>) -> Self {
        Self {
            id: Uuid::new_v4(),
            tenant_id: None,
            kind: kind.into(),
            payload: payload.into(),
            state: JobState::Pending,
            attempts: 0,
            max_attempts: 5,
            created_at: Timestamp::now(),
            scheduled_for: None,
            lease_until: None,
            last_error: None,
            progress: 0,
            progress_message: None,
        }
    }

    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts.max(1);
        self
    }

    pub fn scheduled_at(mut self, at: Timestamp) -> Self {
        self.scheduled_for = Some(at);
        self
    }

    fn is_due(&self, now: Timestamp) -> bool {
        self.state == JobState::Pending
            && self.scheduled_for.is_none_or(|scheduled| scheduled <= now)
    }
}

/// Bounded exponential backoff between job attempts.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RetryPolicy {
    pub base: SignedDuration,
    pub max: SignedDuration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            base: SignedDuration::from_secs(5),
            max: SignedDuration::from_hours(1),
        }
    }
}

impl RetryPolicy {
    /// Delay before the next attempt. `attempt` is the number of attempts
    /// already made (1 after the first failure).
    pub fn delay(&self, attempt: u32) -> SignedDuration {
        if attempt == 0 {
            return SignedDuration::ZERO;
        }
        let exponent = attempt.saturating_sub(1).min(31);
        let multiplier = 1i64.checked_shl(exponent).unwrap_or(i64::MAX);
        let delay = self
            .base
            .checked_mul(i32::try_from(multiplier).unwrap_or(i32::MAX))
            .unwrap_or(self.max);
        delay.min(self.max)
    }
}

/// Whether a failed job should be retried.
pub fn should_retry(job: &Job) -> bool {
    job.attempts < job.max_attempts
}

/// Privileged queue contract for trusted platform workers and composition code.
/// Tenant-owned application work should use [`TenantJobQueue`] for every
/// operation instead of exposing this unscoped interface.
/// Implementations must be safe under concurrent workers.
#[async_trait]
pub trait JobQueue: Send + Sync {
    async fn enqueue(&self, job: Job) -> Result<(), JobError>;
    /// Claims up to `limit` due jobs until `lease` elapses.
    async fn claim(
        &self,
        worker: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<Job>, JobError>;
    async fn complete(&self, id: Uuid) -> Result<(), JobError>;
    async fn fail(&self, id: Uuid, error: impl Into<String> + Send) -> Result<(), JobError>;
    async fn cancel(&self, id: Uuid) -> Result<(), JobError>;
    /// Reads cancellation state so workers can signal handlers across processes.
    async fn is_cancelled(&self, id: Uuid) -> Result<bool, JobError>;
    /// Records progress for a running job. Queues without progress support
    /// reject the update instead of silently dropping it.
    async fn progress(&self, id: Uuid, percent: u8, message: Option<&str>) -> Result<(), JobError> {
        let _ = (id, percent, message);
        Err(JobError::Unsupported("job progress"))
    }
}

/// Tenant-scoped job operations for application-facing use cases.
///
/// Implementations must scope every lookup and mutation by both tenant and job
/// ID. A missing job and a job owned by another tenant have the same result.
/// Callers must pass the tenant from an authenticated [`axvora_tenancy::TenantContext`],
/// never from an untrusted request header.
#[async_trait]
pub trait TenantJobQueue: Send + Sync {
    async fn enqueue_for_tenant(&self, tenant: &TenantId, job: Job) -> Result<(), JobError>;
    async fn claim_for_tenant(
        &self,
        tenant: &TenantId,
        worker: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<Job>, JobError>;
    async fn get_for_tenant(&self, tenant: &TenantId, id: Uuid) -> Result<Option<Job>, JobError>;
    async fn complete_for_tenant(&self, tenant: &TenantId, id: Uuid) -> Result<(), JobError>;
    async fn fail_for_tenant(
        &self,
        tenant: &TenantId,
        id: Uuid,
        error: String,
    ) -> Result<(), JobError>;
    async fn cancel_for_tenant(&self, tenant: &TenantId, id: Uuid) -> Result<(), JobError>;
    async fn progress_for_tenant(
        &self,
        tenant: &TenantId,
        id: Uuid,
        percent: u8,
        message: Option<&str>,
    ) -> Result<(), JobError>;
}

/// In-memory queue used for tests and single-process hosts.
#[derive(Debug, Default)]
pub struct MemoryJobQueue {
    jobs: RwLock<BTreeMap<Uuid, Job>>,
    leases: RwLock<BTreeMap<Uuid, String>>,
}

impl MemoryJobQueue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, id: Uuid) -> Option<Job> {
        self.jobs.read().ok()?.get(&id).cloned()
    }

    pub fn len(&self) -> usize {
        self.jobs.read().map(|jobs| jobs.len()).unwrap_or_default()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[async_trait]
impl JobQueue for MemoryJobQueue {
    async fn enqueue(&self, job: Job) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        if jobs.contains_key(&job.id) {
            return Err(JobError::DuplicateJob(job.id));
        }
        jobs.insert(job.id, job);
        Ok(())
    }

    async fn claim(
        &self,
        worker: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<Job>, JobError> {
        let now = Timestamp::now();
        let signed_lease = SignedDuration::try_from(lease).map_err(|_| JobError::InvalidLease)?;
        let lease_until = now
            .checked_add(signed_lease)
            .map_err(|_| JobError::InvalidLease)?;
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        let mut leases = self
            .leases
            .write()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        let mut claimed = Vec::new();
        for job in jobs.values_mut() {
            if claimed.len() >= limit {
                break;
            }
            let lease_free = job.lease_until.is_none_or(|until| until <= now);
            let reclaimable = job.state == JobState::Running && lease_free;
            if (job.is_due(now) && lease_free) || reclaimable {
                job.state = JobState::Running;
                job.attempts = job.attempts.saturating_add(1);
                job.lease_until = Some(lease_until);
                leases.insert(job.id, worker.to_owned());
                claimed.push(job.clone());
            }
        }
        Ok(claimed)
    }

    async fn complete(&self, id: Uuid) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        let job = jobs.get_mut(&id).ok_or(JobError::UnknownJob(id))?;
        if job.state.is_terminal() {
            return Err(JobError::AlreadyFinished(id));
        }
        if job.state != JobState::Running {
            return Err(JobError::NotRunning(id));
        }
        job.state = JobState::Succeeded;
        job.lease_until = None;
        Ok(())
    }

    async fn fail(&self, id: Uuid, error: impl Into<String> + Send) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        let job = jobs.get_mut(&id).ok_or(JobError::UnknownJob(id))?;
        if job.state.is_terminal() {
            return Err(JobError::AlreadyFinished(id));
        }
        job.last_error = Some(error.into());
        job.lease_until = None;
        if should_retry(job) {
            job.state = JobState::Pending;
            job.scheduled_for = Some(
                Timestamp::now()
                    .checked_add(RetryPolicy::default().delay(job.attempts))
                    .map_err(|_| JobError::InvalidLease)?,
            );
        } else {
            job.state = JobState::Failed;
        }
        Ok(())
    }

    async fn cancel(&self, id: Uuid) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        let job = jobs.get_mut(&id).ok_or(JobError::UnknownJob(id))?;
        if job.state.is_terminal() {
            return Err(JobError::AlreadyFinished(id));
        }
        job.state = JobState::Cancelled;
        job.lease_until = None;
        Ok(())
    }

    async fn is_cancelled(&self, id: Uuid) -> Result<bool, JobError> {
        let jobs = self
            .jobs
            .read()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        let job = jobs.get(&id).ok_or(JobError::UnknownJob(id))?;
        Ok(job.state == JobState::Cancelled)
    }

    async fn progress(&self, id: Uuid, percent: u8, message: Option<&str>) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        let job = jobs.get_mut(&id).ok_or(JobError::UnknownJob(id))?;
        if job.state != JobState::Running {
            return Err(JobError::NotRunning(id));
        }
        job.progress = percent.min(100);
        job.progress_message = message.map(str::to_owned);
        Ok(())
    }
}

#[async_trait]
impl TenantJobQueue for MemoryJobQueue {
    async fn enqueue_for_tenant(&self, tenant: &TenantId, mut job: Job) -> Result<(), JobError> {
        if job.tenant_id.as_ref().is_some_and(|owner| owner != tenant) {
            return Err(JobError::TenantMismatch);
        }
        job.tenant_id = Some(tenant.clone());
        JobQueue::enqueue(self, job).await
    }

    async fn claim_for_tenant(
        &self,
        tenant: &TenantId,
        worker: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<Job>, JobError> {
        let now = Timestamp::now();
        let signed_lease = SignedDuration::try_from(lease).map_err(|_| JobError::InvalidLease)?;
        let lease_until = now
            .checked_add(signed_lease)
            .map_err(|_| JobError::InvalidLease)?;
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        let mut leases = self
            .leases
            .write()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        let mut claimed = Vec::new();
        for job in jobs.values_mut() {
            if claimed.len() >= limit || job.tenant_id.as_ref() != Some(tenant) {
                continue;
            }
            let lease_free = job.lease_until.is_none_or(|until| until <= now);
            let reclaimable = job.state == JobState::Running && lease_free;
            if (job.is_due(now) && lease_free) || reclaimable {
                job.state = JobState::Running;
                job.attempts = job.attempts.saturating_add(1);
                job.lease_until = Some(lease_until);
                leases.insert(job.id, worker.to_owned());
                claimed.push(job.clone());
            }
        }
        Ok(claimed)
    }

    async fn get_for_tenant(&self, tenant: &TenantId, id: Uuid) -> Result<Option<Job>, JobError> {
        let jobs = self
            .jobs
            .read()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        Ok(jobs
            .get(&id)
            .filter(|job| job.tenant_id.as_ref() == Some(tenant))
            .cloned())
    }

    async fn complete_for_tenant(&self, tenant: &TenantId, id: Uuid) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        let job = jobs
            .get_mut(&id)
            .filter(|job| job.tenant_id.as_ref() == Some(tenant))
            .ok_or(JobError::UnknownJob(id))?;
        if job.state != JobState::Running {
            return if job.state.is_terminal() {
                Err(JobError::AlreadyFinished(id))
            } else {
                Err(JobError::NotRunning(id))
            };
        }
        job.state = JobState::Succeeded;
        job.lease_until = None;
        Ok(())
    }

    async fn fail_for_tenant(
        &self,
        tenant: &TenantId,
        id: Uuid,
        error: String,
    ) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        let job = jobs
            .get_mut(&id)
            .filter(|job| job.tenant_id.as_ref() == Some(tenant))
            .ok_or(JobError::UnknownJob(id))?;
        if job.state != JobState::Running {
            return if job.state.is_terminal() {
                Err(JobError::AlreadyFinished(id))
            } else {
                Err(JobError::NotRunning(id))
            };
        }
        job.last_error = Some(error);
        job.lease_until = None;
        if should_retry(job) {
            job.state = JobState::Pending;
            job.scheduled_for = Some(
                Timestamp::now()
                    .checked_add(RetryPolicy::default().delay(job.attempts))
                    .map_err(|_| JobError::InvalidLease)?,
            );
        } else {
            job.state = JobState::Failed;
        }
        Ok(())
    }

    async fn cancel_for_tenant(&self, tenant: &TenantId, id: Uuid) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        let job = jobs
            .get_mut(&id)
            .filter(|job| job.tenant_id.as_ref() == Some(tenant))
            .ok_or(JobError::UnknownJob(id))?;
        if job.state.is_terminal() {
            return Err(JobError::AlreadyFinished(id));
        }
        job.state = JobState::Cancelled;
        job.lease_until = None;
        Ok(())
    }

    async fn progress_for_tenant(
        &self,
        tenant: &TenantId,
        id: Uuid,
        percent: u8,
        message: Option<&str>,
    ) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::Storage("job queue poisoned".to_owned()))?;
        let job = jobs
            .get_mut(&id)
            .filter(|job| job.tenant_id.as_ref() == Some(tenant))
            .ok_or(JobError::UnknownJob(id))?;
        if job.state != JobState::Running {
            return Err(JobError::NotRunning(id));
        }
        job.progress = percent.min(100);
        job.progress_message = message.map(str::to_owned);
        Ok(())
    }
}

/// A validated cron expression using the standard five-field form.
#[derive(Clone, Debug)]
pub struct CronSchedule {
    expression: String,
    schedule: Crontab,
}

impl CronSchedule {
    pub fn parse(expression: impl Into<String>) -> Result<Self, JobError> {
        let expression = expression.into();
        let fields = expression.split_whitespace().collect::<Vec<_>>();
        let cron_expression = match fields.as_slice() {
            [minute, hour, day, month, weekday] => {
                format!("{minute} {hour} {day} {month} {weekday} UTC")
            }
            ["0", minute, hour, day, month, weekday] => {
                format!("{minute} {hour} {day} {month} {weekday} UTC")
            }
            _ => {
                return Err(JobError::InvalidSchedule(
                    "expected five fields, or six fields with seconds fixed at 0".to_owned(),
                ));
            }
        };
        let schedule = parse_crontab(&cron_expression)
            .map_err(|error| JobError::InvalidSchedule(error.to_string()))?;
        Ok(Self {
            expression,
            schedule,
        })
    }

    pub fn expression(&self) -> &str {
        &self.expression
    }

    /// Returns the next run strictly after `after`.
    pub fn next_after(&self, after: Timestamp) -> Option<Timestamp> {
        self.schedule
            .find_next(after)
            .ok()
            .map(|zoned| zoned.timestamp())
    }
}

/// Job failures.
#[derive(Clone, Debug, Eq, PartialEq, Error)]
pub enum JobError {
    #[error("job `{0}` is unknown")]
    UnknownJob(Uuid),
    #[error("job `{0}` has already finished")]
    AlreadyFinished(Uuid),
    #[error("job `{0}` is not running")]
    NotRunning(Uuid),
    #[error("this queue does not support `{0}`")]
    Unsupported(&'static str),
    #[error("invalid cron schedule: {0}")]
    InvalidSchedule(String),
    #[error("job lease or scheduled time is outside the supported time range")]
    InvalidLease,
    #[error("job storage failed: {0}")]
    Storage(String),
    #[error("job tenant does not match the authorized tenant")]
    TenantMismatch,
    #[error("job `{0}` already exists")]
    DuplicateJob(Uuid),
}

/// Handles one job kind. Returning an error records a failure and lets the
/// queue schedule a bounded retry.
#[async_trait]
pub trait JobHandler: Send + Sync {
    async fn handle(&self, job: &Job, progress: &dyn ProgressReporter) -> Result<(), String>;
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
    id: Uuid,
    cancellation: tokio_util::sync::CancellationToken,
}

#[async_trait]
impl<Q: JobQueue + ?Sized> ProgressReporter for QueueProgress<'_, Q> {
    async fn report(&self, percent: u8, message: Option<&str>) -> Result<(), JobError> {
        self.queue.progress(self.id, percent, message).await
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
#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub worker_id: String,
    /// Maximum jobs claimed per batch, bounding concurrent handler work.
    pub concurrency: usize,
    pub lease: Duration,
    pub poll_interval: Duration,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            worker_id: format!("worker-{}", Uuid::new_v4()),
            concurrency: 4,
            lease: Duration::from_secs(60),
            poll_interval: Duration::from_secs(1),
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

/// Claims and processes one batch of due jobs.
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
    for job in &jobs {
        let Some(handler) = registry.get(&job.kind) else {
            queue
                .fail(
                    job.id,
                    format!("no handler registered for kind `{}`", job.kind),
                )
                .await?;
            stats.failed += 1;
            continue;
        };
        let cancellation = tokio_util::sync::CancellationToken::new();
        let progress = QueueProgress {
            queue,
            id: job.id,
            cancellation: cancellation.clone(),
        };
        let result = tokio::select! {
            result = handler.handle(job, &progress) => Some(result),
            state = wait_for_cancellation(queue, job.id) => {
                cancellation.cancel();
                match state {
                    Ok(()) => None,
                    Err(error) => return Err(error),
                }
            }
        };
        let Some(result) = result else {
            stats.cancelled += 1;
            continue;
        };
        match result {
            Ok(()) => match queue.complete(job.id).await {
                Ok(()) => stats.succeeded += 1,
                // A cancellation while the handler ran is not a worker error.
                Err(JobError::AlreadyFinished(_)) if queue.is_cancelled(job.id).await? => {
                    stats.cancelled += 1;
                }
                Err(JobError::AlreadyFinished(_)) => {}
                Err(error) => return Err(error),
            },
            Err(error) => match queue.fail(job.id, error).await {
                Ok(()) => {
                    // The claim already incremented the attempt counter, so the
                    // snapshot tells whether the queue scheduled a retry.
                    if job.attempts < job.max_attempts {
                        stats.retried += 1;
                    } else {
                        stats.failed += 1;
                    }
                }
                Err(JobError::AlreadyFinished(_)) if queue.is_cancelled(job.id).await? => {
                    stats.cancelled += 1;
                }
                Err(JobError::AlreadyFinished(_)) => {}
                Err(error) => return Err(error),
            },
        }
    }
    Ok(stats)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_backoff_is_bounded() {
        let policy = RetryPolicy {
            base: SignedDuration::from_secs(1),
            max: SignedDuration::from_secs(8),
        };
        assert_eq!(policy.delay(0), SignedDuration::ZERO);
        assert_eq!(policy.delay(1), SignedDuration::from_secs(1));
        assert_eq!(policy.delay(3), SignedDuration::from_secs(4));
        assert_eq!(policy.delay(10), SignedDuration::from_secs(8));
    }

    #[test]
    fn cron_schedule_advances() {
        let schedule = CronSchedule::parse("0 0 * * * *").unwrap_or_else(|error| panic!("{error}"));
        let start: Timestamp = "2026-01-01T00:30:00Z"
            .parse()
            .unwrap_or_else(|error| panic!("{error}"));
        let next = schedule
            .next_after(start)
            .unwrap_or_else(|| panic!("no next run"));
        assert_eq!(next.to_string(), "2026-01-01T01:00:00Z");
    }

    #[test]
    fn cron_schedule_accepts_five_field_expressions() {
        let schedule = CronSchedule::parse("0 * * * *").unwrap_or_else(|error| panic!("{error}"));
        let start: Timestamp = "2026-01-01T00:30:00Z"
            .parse()
            .unwrap_or_else(|error| panic!("{error}"));
        let next = schedule
            .next_after(start)
            .unwrap_or_else(|| panic!("no next run"));
        assert_eq!(next.to_string(), "2026-01-01T01:00:00Z");
    }

    #[test]
    fn cron_schedule_rejects_subminute_schedules() {
        assert!(matches!(
            CronSchedule::parse("*/5 * * * * *"),
            Err(JobError::InvalidSchedule(_))
        ));
    }

    #[tokio::test]
    async fn claim_complete_and_retry_cycle() {
        let queue = MemoryJobQueue::new();
        let job = Job::new("send-receipt", serde_json::json!({"order": 7})).with_max_attempts(2);
        let id = job.id;
        queue
            .enqueue(job)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(queue.complete(id).await, Err(JobError::NotRunning(id)));
        let claimed = queue
            .claim("worker-1", 10, Duration::from_secs(60))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].state, JobState::Running);

        queue
            .fail(id, "smtp timeout")
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let stored = queue.get(id).unwrap_or_else(|| panic!("missing job"));
        assert_eq!(stored.state, JobState::Pending);
        assert_eq!(stored.attempts, 1);
    }

    #[tokio::test]
    async fn exhausted_jobs_fail_terminally() {
        let queue = MemoryJobQueue::new();
        let job = Job::new("flaky", serde_json::json!({})).with_max_attempts(1);
        let id = job.id;
        queue
            .enqueue(job)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        queue
            .claim("worker", 1, Duration::from_secs(60))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        queue
            .fail(id, "boom")
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let stored = queue.get(id).unwrap_or_else(|| panic!("missing job"));
        assert_eq!(stored.state, JobState::Failed);
        assert!(stored.state.is_terminal());
    }

    #[tokio::test]
    async fn cancelled_jobs_cannot_be_cancelled_twice() {
        let queue = MemoryJobQueue::new();
        let job = Job::new("manual", serde_json::json!({}));
        let id = job.id;
        queue
            .enqueue(job)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        queue
            .cancel(id)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(queue.cancel(id).await, Err(JobError::AlreadyFinished(id)));
    }

    #[tokio::test]
    async fn tenant_queue_isolates_reads_claims_and_mutations() {
        let queue = MemoryJobQueue::new();
        let acme = axvora_tenancy::TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
        let globex =
            axvora_tenancy::TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
        let acme_job = Job::new("report", serde_json::json!({"tenant": "acme"}));
        let globex_job = Job::new("report", serde_json::json!({"tenant": "globex"}));
        let acme_id = acme_job.id;
        let globex_id = globex_job.id;
        queue
            .enqueue_for_tenant(&acme, acme_job)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        queue
            .enqueue_for_tenant(&globex, globex_job)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            queue
                .enqueue_for_tenant(
                    &globex,
                    Job {
                        id: acme_id,
                        ..Job::new("spoofed", serde_json::json!({}))
                    }
                )
                .await,
            Err(JobError::DuplicateJob(acme_id))
        );
        assert_eq!(
            queue
                .enqueue_for_tenant(
                    &globex,
                    Job {
                        tenant_id: Some(acme.clone()),
                        ..Job::new("mismatched", serde_json::json!({}))
                    }
                )
                .await,
            Err(JobError::TenantMismatch)
        );

        assert!(
            queue
                .get_for_tenant(&acme, globex_id)
                .await
                .unwrap_or_default()
                .is_none()
        );
        assert!(matches!(
            queue.complete_for_tenant(&acme, globex_id).await,
            Err(JobError::UnknownJob(_))
        ));
        assert!(matches!(
            queue
                .fail_for_tenant(&acme, globex_id, "forbidden".to_owned())
                .await,
            Err(JobError::UnknownJob(_))
        ));
        assert!(matches!(
            queue.progress_for_tenant(&acme, globex_id, 50, None).await,
            Err(JobError::UnknownJob(_))
        ));
        let claimed = queue
            .claim_for_tenant(&acme, "worker", 10, Duration::from_secs(60))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].tenant_id.as_ref(), Some(&acme));
        assert_eq!(claimed[0].id, acme_id);
        assert!(matches!(
            queue.cancel_for_tenant(&acme, globex_id).await,
            Err(JobError::UnknownJob(_))
        ));
        assert_eq!(
            queue
                .get_for_tenant(&globex, globex_id)
                .await
                .unwrap_or_default()
                .map(|job| job.state),
            Some(JobState::Pending)
        );
        queue
            .complete_for_tenant(&acme, acme_id)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            queue
                .get_for_tenant(&acme, acme_id)
                .await
                .unwrap_or_default()
                .map(|job| job.state),
            Some(JobState::Succeeded)
        );
    }

    struct EchoHandler {
        fail: bool,
    }

    #[async_trait]
    impl JobHandler for EchoHandler {
        async fn handle(&self, _job: &Job, progress: &dyn ProgressReporter) -> Result<(), String> {
            progress
                .report(50, Some("halfway"))
                .await
                .map_err(|error| error.to_string())?;
            if self.fail {
                Err("boom".to_owned())
            } else {
                Ok(())
            }
        }
    }

    #[tokio::test]
    async fn worker_processes_success_failure_and_unknown_kinds() {
        let queue = MemoryJobQueue::new();
        let mut registry = HandlerRegistry::new();
        registry.register("ok", EchoHandler { fail: false });
        registry.register("bad", EchoHandler { fail: true });
        for kind in ["ok", "bad", "unregistered"] {
            queue
                .enqueue(Job::new(kind, serde_json::json!({})))
                .await
                .unwrap_or_else(|error| panic!("{error}"));
        }
        let config = WorkerConfig {
            worker_id: "worker-test".to_owned(),
            concurrency: 10,
            lease: Duration::from_secs(60),
            poll_interval: Duration::from_millis(1),
        };
        let stats = process_once(&queue, &registry, &config)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(stats.claimed, 3);
        assert_eq!(stats.succeeded, 1);
        assert_eq!(stats.retried, 1);
        assert_eq!(stats.failed, 1);
    }

    struct CancellationHandler {
        started: tokio::sync::Mutex<
            Option<tokio::sync::oneshot::Sender<tokio_util::sync::CancellationToken>>,
        >,
    }

    #[async_trait]
    impl JobHandler for CancellationHandler {
        async fn handle(&self, _job: &Job, progress: &dyn ProgressReporter) -> Result<(), String> {
            let cancellation = progress.cancellation_token();
            if let Some(started) = self.started.lock().await.take() {
                let _ = started.send(cancellation.clone());
            }
            cancellation.cancelled().await;
            Ok(())
        }
    }

    #[tokio::test]
    async fn cancelling_a_running_job_signals_handler_and_keeps_terminal_state() {
        let queue = std::sync::Arc::new(MemoryJobQueue::new());
        let job = Job::new("cancel-aware", serde_json::json!({}));
        let job_id = job.id;
        queue
            .enqueue(job)
            .await
            .unwrap_or_else(|error| panic!("enqueue job: {error}"));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let mut registry = HandlerRegistry::new();
        registry.register(
            "cancel-aware",
            CancellationHandler {
                started: tokio::sync::Mutex::new(Some(started_tx)),
            },
        );
        let worker_queue = queue.clone();
        let worker = tokio::spawn(async move {
            process_once(worker_queue.as_ref(), &registry, &WorkerConfig::default()).await
        });
        let token = started_rx
            .await
            .unwrap_or_else(|_| panic!("handler started"));
        queue
            .cancel(job_id)
            .await
            .unwrap_or_else(|error| panic!("cancel job: {error}"));
        let stats = worker
            .await
            .unwrap_or_else(|_| panic!("worker completed"))
            .unwrap_or_else(|error| panic!("worker observes cancellation: {error}"));
        assert!(token.is_cancelled());
        assert_eq!(stats.cancelled, 1);
        assert_eq!(
            queue.get(job_id).map(|job| job.state),
            Some(JobState::Cancelled)
        );
        assert_eq!(
            queue.complete(job_id).await,
            Err(JobError::AlreadyFinished(job_id))
        );
        assert_eq!(
            queue.get(job_id).map(|job| job.state),
            Some(JobState::Cancelled)
        );
        assert_eq!(
            queue.fail(job_id, "late handler failure").await,
            Err(JobError::AlreadyFinished(job_id))
        );
        assert_eq!(
            queue.get(job_id).map(|job| job.state),
            Some(JobState::Cancelled)
        );
    }

    #[tokio::test]
    async fn worker_stops_on_shutdown_signal() {
        let queue = MemoryJobQueue::new();
        let registry = HandlerRegistry::new();
        let config = WorkerConfig {
            worker_id: "worker-test".to_owned(),
            poll_interval: Duration::from_millis(5),
            ..WorkerConfig::default()
        };
        let (sender, mut receiver) = tokio::sync::watch::channel(false);
        let worker =
            tokio::spawn(
                async move { run_worker(&queue, &registry, &config, &mut receiver).await },
            );
        tokio::time::sleep(Duration::from_millis(20)).await;
        sender.send(true).unwrap_or_else(|error| panic!("{error}"));
        let stats = worker
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(stats.claimed, 0);
    }
}
