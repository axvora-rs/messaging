use std::time::Duration;

use async_trait::async_trait;
use axvora_tenancy::TenantId;
use uuid::Uuid;

use crate::model::{Job, JobBatchStatus, JobError};

mod memory;
pub use memory::MemoryJobQueue;

/// Upper bound for job claim batch sizes. Larger values fail closed.
pub const MAX_CLAIM_BATCH: usize = 10_000;

pub(crate) fn validated_claim_limit(limit: usize) -> Result<usize, JobError> {
    if limit == 0 || limit > MAX_CLAIM_BATCH {
        return Err(JobError::InvalidJobGroup("claim batch limit out of range"));
    }
    Ok(limit)
}

/// Privileged queue contract for trusted platform workers and composition code.
/// Tenant-owned application work should use [`TenantJobQueue`] for every operation.
#[async_trait]
pub trait JobQueue: Send + Sync {
    async fn enqueue(&self, job: Job) -> Result<(), JobError>;
    async fn claim(
        &self,
        worker: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<Job>, JobError>;
    async fn complete(&self, id: Uuid) -> Result<(), JobError>;
    async fn fail(&self, id: Uuid, error: impl Into<String> + Send) -> Result<(), JobError>;
    /// Completes a specific claim. Implementations must verify the lease token;
    /// the default rejects the operation because an ID-only fallback is unsafe.
    async fn complete_claim(&self, _claimed: &Job) -> Result<(), JobError> {
        Err(JobError::Unsupported("fenced job completion"))
    }
    /// Fails a specific claim after verifying its lease token.
    async fn fail_claim(
        &self,
        _claimed: &Job,
        _error: impl Into<String> + Send,
    ) -> Result<(), JobError> {
        Err(JobError::Unsupported("fenced job failure"))
    }
    /// Cancels a specific claim after verifying its lease token.
    ///
    /// Only the current lease holder may cancel through this method. The
    /// stored job must still be `Running` with the same attempts and
    /// `lease_until`, and the lease must not have expired. A stale, forged,
    /// or expired claim returns `JobError::LeaseLost`.
    ///
    /// This method differs from [`Self::cancel`]: the ID-based form is the
    /// privileged operator path and can cancel a live leased job owned by
    /// another worker, while the claim-fenced form never does.
    async fn cancel_claim(&self, _claimed: &Job) -> Result<(), JobError> {
        Err(JobError::Unsupported("fenced job cancellation"))
    }
    /// Cancels a non-terminal job by id, including a live leased `Running`
    /// job owned by another worker.
    ///
    /// This privileged path signals cooperative worker cancellation through
    /// `is_cancelled`. A worker that only holds a claim must use
    /// [`Self::cancel_claim`] instead.
    async fn cancel(&self, id: Uuid) -> Result<(), JobError>;
    async fn is_cancelled(&self, id: Uuid) -> Result<bool, JobError>;
    async fn progress(&self, id: Uuid, percent: u8, message: Option<&str>) -> Result<(), JobError> {
        let _ = (id, percent, message);
        Err(JobError::Unsupported("job progress"))
    }
    /// Records progress for a specific claim after verifying its live lease.
    async fn progress_claim(
        &self,
        _claimed: &Job,
        _percent: u8,
        _message: Option<&str>,
    ) -> Result<(), JobError> {
        Err(JobError::Unsupported("fenced job progress"))
    }

    /// Enqueues a group of independent jobs under one generated batch id and
    /// returns that id. Jobs must not preset `batch_id` or `depends_on`.
    /// Enqueueing is sequential, not atomic: a failure mid-group leaves the
    /// earlier jobs queued under the returned-on-success id only.
    async fn enqueue_batch(&self, mut jobs: Vec<Job>) -> Result<Uuid, JobError> {
        let batch_id = stamp_group(&mut jobs, false)?;
        for job in jobs {
            self.enqueue(job).await?;
        }
        Ok(batch_id)
    }

    /// Enqueues jobs as a chain: each job is claimable only after its
    /// predecessor succeeded. The chain shares one generated batch id, which
    /// is returned. If a job fails terminally or is cancelled, its dependent
    /// (and transitively the rest of the chain) is cancelled, never run.
    async fn enqueue_chain(&self, mut jobs: Vec<Job>) -> Result<Uuid, JobError> {
        let batch_id = stamp_group(&mut jobs, true)?;
        for job in jobs {
            self.enqueue(job).await?;
        }
        Ok(batch_id)
    }

    /// Aggregate counts for a batch or chain id, or `None` if unknown.
    async fn batch_status(&self, _batch_id: Uuid) -> Result<Option<JobBatchStatus>, JobError> {
        Err(JobError::Unsupported("job batch status"))
    }

    /// Failed jobs for operator inspection, oldest first. The limit is
    /// clamped by implementations to keep reads bounded.
    async fn failed_jobs(&self, _limit: usize) -> Result<Vec<Job>, JobError> {
        Err(JobError::Unsupported("failed job listing"))
    }

    /// Resets a failed job to pending with a fresh attempt budget so a
    /// worker can claim it again. Returns `Ok(false)` when the job exists
    /// but is not failed; unknown ids return `JobError::UnknownJob`.
    /// Dependents cancelled by the original failure stay cancelled.
    async fn replay_failed(&self, _id: Uuid) -> Result<bool, JobError> {
        Err(JobError::Unsupported("failed job replay"))
    }
}

/// Assigns one batch id to a group and, for chains, links each job to its
/// predecessor. Rejects empty groups and preset group fields so callers
/// cannot silently mix grouping models.
fn stamp_group(jobs: &mut [Job], chain: bool) -> Result<Uuid, JobError> {
    if jobs.is_empty() {
        return Err(JobError::InvalidJobGroup("group must not be empty"));
    }
    if jobs
        .iter()
        .any(|job| job.batch_id.is_some() || job.depends_on.is_some())
    {
        return Err(JobError::InvalidJobGroup(
            "jobs must not preset batch_id or depends_on",
        ));
    }
    let batch_id = Uuid::new_v4();
    let mut predecessor: Option<Uuid> = None;
    for job in jobs.iter_mut() {
        job.batch_id = Some(batch_id);
        if chain {
            job.depends_on = predecessor;
        }
        predecessor = Some(job.id);
    }
    Ok(batch_id)
}

/// Tenant-scoped job operations for application-facing use cases.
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
    /// Completes a tenant claim after verifying both tenant ownership and lease.
    async fn complete_claim_for_tenant(
        &self,
        _tenant: &TenantId,
        _claimed: &Job,
    ) -> Result<(), JobError> {
        Err(JobError::Unsupported("fenced tenant job completion"))
    }
    /// Fails a tenant claim after verifying both tenant ownership and lease.
    async fn fail_claim_for_tenant(
        &self,
        _tenant: &TenantId,
        _claimed: &Job,
        _error: String,
    ) -> Result<(), JobError> {
        Err(JobError::Unsupported("fenced tenant job failure"))
    }
    /// Cancels a tenant claim after verifying both tenant ownership and lease.
    ///
    /// The stored job must still be `Running` for this tenant with the same
    /// attempts and `lease_until`, and the lease must not have expired. A
    /// stale, forged, or expired claim returns `JobError::LeaseLost`, and a
    /// claim presented for another tenant is reported as unknown.
    ///
    /// This method differs from [`Self::cancel_for_tenant`]: the ID-based
    /// form is the privileged tenant-scoped path and can cancel a live leased
    /// job owned by another worker, while the claim-fenced form never does.
    async fn cancel_claim_for_tenant(
        &self,
        _tenant: &TenantId,
        _claimed: &Job,
    ) -> Result<(), JobError> {
        Err(JobError::Unsupported("fenced tenant job cancellation"))
    }
    /// Cancels a non-terminal job by id for the given tenant, including a
    /// live leased `Running` job owned by another worker.
    async fn cancel_for_tenant(&self, tenant: &TenantId, id: Uuid) -> Result<(), JobError>;
    async fn progress_for_tenant(
        &self,
        tenant: &TenantId,
        id: Uuid,
        percent: u8,
        message: Option<&str>,
    ) -> Result<(), JobError>;
    /// Records tenant job progress for a specific claim after verifying its
    /// tenant ownership and live lease.
    async fn progress_claim_for_tenant(
        &self,
        _tenant: &TenantId,
        _claimed: &Job,
        _percent: u8,
        _message: Option<&str>,
    ) -> Result<(), JobError> {
        Err(JobError::Unsupported("fenced tenant job progress"))
    }

    /// Tenant-scoped [`JobQueue::enqueue_batch`]: every job is stamped with
    /// the authorized tenant from the same authenticated context.
    async fn enqueue_batch_for_tenant(
        &self,
        tenant: &TenantId,
        mut jobs: Vec<Job>,
    ) -> Result<Uuid, JobError> {
        if jobs
            .iter()
            .any(|job| job.tenant_id.as_ref().is_some_and(|owner| owner != tenant))
        {
            return Err(JobError::TenantMismatch);
        }
        let batch_id = stamp_group(&mut jobs, false)?;
        for mut job in jobs {
            job.tenant_id = Some(tenant.clone());
            self.enqueue_for_tenant(tenant, job).await?;
        }
        Ok(batch_id)
    }

    /// Tenant-scoped [`JobQueue::enqueue_chain`].
    async fn enqueue_chain_for_tenant(
        &self,
        tenant: &TenantId,
        mut jobs: Vec<Job>,
    ) -> Result<Uuid, JobError> {
        if jobs
            .iter()
            .any(|job| job.tenant_id.as_ref().is_some_and(|owner| owner != tenant))
        {
            return Err(JobError::TenantMismatch);
        }
        let batch_id = stamp_group(&mut jobs, true)?;
        for mut job in jobs {
            job.tenant_id = Some(tenant.clone());
            self.enqueue_for_tenant(tenant, job).await?;
        }
        Ok(batch_id)
    }

    /// Tenant-scoped batch aggregate; jobs of other tenants are invisible.
    async fn batch_status_for_tenant(
        &self,
        _tenant: &TenantId,
        _batch_id: Uuid,
    ) -> Result<Option<JobBatchStatus>, JobError> {
        Err(JobError::Unsupported("job batch status"))
    }

    /// Tenant-scoped failed-job listing; other tenants' jobs stay invisible.
    async fn failed_jobs_for_tenant(
        &self,
        _tenant: &TenantId,
        _limit: usize,
    ) -> Result<Vec<Job>, JobError> {
        Err(JobError::Unsupported("failed job listing"))
    }

    /// Tenant-scoped replay. A job owned by another tenant is reported as
    /// unknown, matching the other tenant-scoped operations.
    async fn replay_failed_for_tenant(
        &self,
        _tenant: &TenantId,
        _id: Uuid,
    ) -> Result<bool, JobError> {
        Err(JobError::Unsupported("failed job replay"))
    }
}
