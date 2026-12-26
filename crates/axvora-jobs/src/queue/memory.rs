use std::collections::BTreeMap;
use std::sync::RwLock;
use std::time::Duration;

use async_trait::async_trait;
use axvora_tenancy::TenantId;
use jiff::{SignedDuration, Timestamp};
use uuid::Uuid;

use super::{JobQueue, TenantJobQueue};
use crate::model::{
    Job, JobBatchStatus, JobError, JobState, RetryPolicy, should_retry, validate_trace_context,
    validate_unique_key,
};

fn batch_counts<'a>(
    jobs: impl Iterator<Item = &'a Job>,
    tenant: Option<&TenantId>,
    batch_id: Uuid,
) -> Option<JobBatchStatus> {
    let mut status: Option<JobBatchStatus> = None;
    for job in jobs.filter(|job| job.batch_id == Some(batch_id)) {
        if tenant.is_some_and(|owner| job.tenant_id.as_ref() != Some(owner)) {
            continue;
        }
        let counters = status.get_or_insert_default();
        match job.state {
            JobState::Pending => counters.pending += 1,
            JobState::Running => counters.running += 1,
            JobState::Succeeded => counters.succeeded += 1,
            JobState::Failed => counters.failed += 1,
            JobState::Cancelled => counters.cancelled += 1,
        }
    }
    status
}

/// In-memory queue used for tests and single-process hosts.
#[derive(Default)]
pub struct MemoryJobQueue {
    jobs: RwLock<BTreeMap<Uuid, Job>>,
}

impl MemoryJobQueue {
    fn finish(
        &self,
        tenant: Option<&TenantId>,
        id: Uuid,
        claim: Option<&Job>,
        error: Option<String>,
    ) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        let job = jobs
            .get_mut(&id)
            .filter(|job| tenant.is_none_or(|owner| job.tenant_id.as_ref() == Some(owner)))
            .ok_or(JobError::UnknownJob(id))?;
        if job.state.is_terminal() {
            return Err(JobError::AlreadyFinished(id));
        }
        if job.state != JobState::Running {
            return Err(JobError::NotRunning(id));
        }
        if claim.map_or(1, |current| current.attempts) != job.attempts
            || claim.is_some_and(|current| {
                current.tenant_id != job.tenant_id
                    || current.state != JobState::Running
                    || current.lease_until != job.lease_until
            })
        {
            return Err(JobError::LeaseLost(id));
        }
        if job
            .lease_until
            .is_none_or(|until| until <= Timestamp::now())
        {
            return Err(JobError::LeaseLost(id));
        }
        let mut failed_terminal = false;
        if let Some(message) = error {
            if should_retry(job) {
                job.scheduled_for = Some(
                    Timestamp::now()
                        .checked_add(RetryPolicy::default().delay(job.attempts))
                        .map_err(|_| JobError::InvalidLease)?,
                );
                job.state = JobState::Pending;
            } else {
                job.state = JobState::Failed;
                failed_terminal = true;
            }
            job.last_error = Some(message);
        } else {
            job.state = JobState::Succeeded;
        }
        job.lease_until = None;
        if failed_terminal {
            Self::cancel_blocked(&mut jobs);
        }
        drop(jobs);
        Ok(())
    }

    fn record_claim_progress(
        &self,
        tenant: Option<&TenantId>,
        claimed: &Job,
        percent: u8,
        message: Option<&str>,
    ) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        let job = jobs
            .get_mut(&claimed.id)
            .filter(|job| tenant.is_none_or(|owner| job.tenant_id.as_ref() == Some(owner)))
            .ok_or(JobError::UnknownJob(claimed.id))?;
        if job.state.is_terminal() {
            return Err(JobError::AlreadyFinished(claimed.id));
        }
        if job.state != JobState::Running {
            return Err(JobError::NotRunning(claimed.id));
        }
        if claimed.state != JobState::Running
            || claimed.tenant_id != job.tenant_id
            || claimed.attempts != job.attempts
            || claimed.lease_until != job.lease_until
            || job
                .lease_until
                .is_none_or(|until| until <= Timestamp::now())
        {
            return Err(JobError::LeaseLost(claimed.id));
        }
        job.progress = percent.min(100);
        job.progress_message = message.map(str::to_owned);
        Ok(())
    }

    fn cancel_claim_in(&self, tenant: Option<&TenantId>, claimed: &Job) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        let job = jobs
            .get_mut(&claimed.id)
            .filter(|job| tenant.is_none_or(|owner| job.tenant_id.as_ref() == Some(owner)))
            .ok_or(JobError::UnknownJob(claimed.id))?;
        if job.state.is_terminal() {
            return Err(JobError::AlreadyFinished(claimed.id));
        }
        if job.state != JobState::Running {
            return Err(JobError::NotRunning(claimed.id));
        }
        if claimed.state != JobState::Running
            || claimed.tenant_id != job.tenant_id
            || claimed.attempts != job.attempts
            || claimed.lease_until != job.lease_until
            || job
                .lease_until
                .is_none_or(|until| until <= Timestamp::now())
        {
            return Err(JobError::LeaseLost(claimed.id));
        }
        job.state = JobState::Cancelled;
        job.lease_until = None;
        Self::cancel_blocked(&mut jobs);
        Ok(())
    }

    /// A dependency is satisfied only by a succeeded parent owned by the same
    /// tenant scope, so preset cross-tenant links cannot unblock a claim.
    fn dependency_satisfied(jobs: &BTreeMap<Uuid, Job>, job: &Job) -> bool {
        job.depends_on.is_none_or(|parent_id| {
            jobs.get(&parent_id).is_some_and(|parent| {
                parent.state == JobState::Succeeded && parent.tenant_id == job.tenant_id
            })
        })
    }

    /// Cancels pending dependents of terminally failed or cancelled parents,
    /// transitively. Dependents on missing parents stay pending and visible.
    fn cancel_blocked(jobs: &mut BTreeMap<Uuid, Job>) {
        loop {
            let blocked = jobs
                .values()
                .filter(|job| job.state == JobState::Pending)
                .filter_map(|job| {
                    let parent = jobs.get(&job.depends_on?)?;
                    (parent.tenant_id == job.tenant_id
                        && parent.state.is_terminal()
                        && parent.state != JobState::Succeeded)
                        .then_some(job.id)
                })
                .collect::<Vec<_>>();
            if blocked.is_empty() {
                return;
            }
            for id in blocked {
                if let Some(job) = jobs.get_mut(&id) {
                    job.state = JobState::Cancelled;
                    job.lease_until = None;
                }
            }
        }
    }

    fn candidate_ids(
        jobs: &BTreeMap<Uuid, Job>,
        tenant: Option<&TenantId>,
        now: Timestamp,
    ) -> Vec<Uuid> {
        let mut candidates = jobs
            .iter()
            .filter_map(|(id, job)| {
                if tenant.is_some_and(|owner| job.tenant_id.as_ref() != Some(owner)) {
                    return None;
                }
                if job.attempts >= job.max_attempts {
                    return None;
                }
                if !Self::dependency_satisfied(jobs, job) {
                    return None;
                }
                let lease_free = job.lease_until.is_none_or(|until| until <= now);
                let reclaimable = job.state == JobState::Running && lease_free;
                ((job.is_due(now) && lease_free) || reclaimable).then_some(*id)
            })
            .collect::<Vec<_>>();
        candidates.sort_by(|left, right| {
            let left_job = &jobs[left];
            let right_job = &jobs[right];
            right_job
                .priority
                .cmp(&left_job.priority)
                .then_with(|| left_job.created_at.cmp(&right_job.created_at))
                .then_with(|| left.cmp(right))
        });
        candidates
    }

    fn fail_exhausted(jobs: &mut BTreeMap<Uuid, Job>, now: Timestamp) {
        for job in jobs.values_mut() {
            let expired_lease =
                job.state == JobState::Running && job.lease_until.is_some_and(|until| until <= now);
            if job.attempts >= job.max_attempts && (job.state == JobState::Pending || expired_lease)
            {
                job.state = JobState::Failed;
                job.lease_until = None;
                job.last_error = Some("maximum attempts exhausted after lease expiry".to_owned());
            }
        }
        Self::cancel_blocked(jobs);
    }

    /// Rejects self-dependencies, unknown or cross-tenant parents, cycles,
    /// and over-long chains before insertion. Runs under the enqueue write
    /// lock, so the inspected parent links cannot change mid-check.
    fn validate_dependency(jobs: &BTreeMap<Uuid, Job>, job: &Job) -> Result<(), JobError> {
        use std::collections::BTreeSet;

        let Some(mut current) = job.depends_on else {
            return Ok(());
        };
        if current == job.id {
            return Err(JobError::InvalidJobGroup("job must not depend on itself"));
        }
        let mut visited: BTreeSet<Uuid> = BTreeSet::new();
        for _ in 0..1000 {
            if !visited.insert(current) {
                return Err(JobError::InvalidJobGroup("dependency cycle detected"));
            }
            let parent = jobs
                .get(&current)
                .ok_or(JobError::InvalidJobGroup("dependency parent is unknown"))?;
            if parent.tenant_id != job.tenant_id {
                return Err(JobError::InvalidJobGroup(
                    "dependency parent belongs to a different tenant scope",
                ));
            }
            match parent.depends_on {
                Some(next) => current = next,
                None => return Ok(()),
            }
        }
        Err(JobError::InvalidJobGroup("dependency chain is too long"))
    }

    fn failed_listing(
        jobs: &BTreeMap<Uuid, Job>,
        tenant: Option<&TenantId>,
        limit: usize,
    ) -> Vec<Job> {
        let mut failed: Vec<Job> = jobs
            .values()
            .filter(|job| job.state == JobState::Failed)
            .filter(|job| tenant.is_none_or(|owner| job.tenant_id.as_ref() == Some(owner)))
            .cloned()
            .collect();
        failed.sort_by(|left, right| {
            left.created_at
                .cmp(&right.created_at)
                .then_with(|| left.id.cmp(&right.id))
        });
        failed.truncate(limit.min(10_000));
        failed
    }

    fn replay_in(
        jobs: &mut BTreeMap<Uuid, Job>,
        tenant: Option<&TenantId>,
        id: Uuid,
    ) -> Result<bool, JobError> {
        let job = jobs
            .get(&id)
            .filter(|job| tenant.is_none_or(|owner| job.tenant_id.as_ref() == Some(owner)))
            .ok_or(JobError::UnknownJob(id))?;
        if job.state != JobState::Failed {
            return Ok(false);
        }
        // Replaying reactivates the unique key; refuse if another active
        // job in the same scope already holds it.
        if let Some(key) = &job.unique_key {
            let clash = jobs.values().any(|other| {
                other.id != id
                    && other.tenant_id == job.tenant_id
                    && other.unique_key.as_deref() == Some(key.as_str())
                    && !other.state.is_terminal()
            });
            if clash {
                return Err(JobError::DuplicateUniqueJob);
            }
        }
        let job = jobs.get_mut(&id).ok_or(JobError::UnknownJob(id))?;
        job.state = JobState::Pending;
        job.attempts = 0;
        job.scheduled_for = None;
        job.lease_until = None;
        job.last_error = None;
        job.progress = 0;
        job.progress_message = None;
        Ok(true)
    }

    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, id: Uuid) -> Option<Job> {
        self.jobs
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&id)
            .cloned()
    }

    pub fn len(&self) -> usize {
        self.jobs
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[async_trait]
impl JobQueue for MemoryJobQueue {
    async fn enqueue(&self, job: Job) -> Result<(), JobError> {
        validate_unique_key(&job)?;
        validate_trace_context(&job)?;
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        if jobs.contains_key(&job.id) {
            return Err(JobError::DuplicateJob(job.id));
        }
        Self::validate_dependency(&jobs, &job)?;
        if let Some(key) = &job.unique_key
            && jobs.values().any(|existing| {
                existing.tenant_id == job.tenant_id
                    && existing.unique_key.as_deref() == Some(key.as_str())
                    && !existing.state.is_terminal()
            })
        {
            return Err(JobError::DuplicateUniqueJob);
        }
        jobs.insert(job.id, job);
        drop(jobs);
        Ok(())
    }

    async fn claim(
        &self,
        _worker: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<Job>, JobError> {
        let limit = super::validated_claim_limit(limit)?;
        if lease.as_millis() == 0 {
            return Err(JobError::InvalidLease);
        }
        let now = Timestamp::now();
        let signed_lease = SignedDuration::try_from(lease).map_err(|_| JobError::InvalidLease)?;
        let lease_until = now
            .checked_add(signed_lease)
            .map_err(|_| JobError::InvalidLease)?;
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        Self::fail_exhausted(&mut jobs, now);
        let mut candidate_ids = Self::candidate_ids(&jobs, None, now);
        candidate_ids.truncate(limit);
        let mut claimed = Vec::with_capacity(candidate_ids.len());
        for id in candidate_ids {
            if let Some(job) = jobs.get_mut(&id) {
                job.state = JobState::Running;
                job.attempts = job.attempts.saturating_add(1);
                job.lease_until = Some(lease_until);
                claimed.push(job.clone());
            }
        }
        drop(jobs);
        Ok(claimed)
    }

    async fn complete(&self, id: Uuid) -> Result<(), JobError> {
        self.finish(None, id, None, None)
    }

    async fn fail(&self, id: Uuid, error: impl Into<String> + Send) -> Result<(), JobError> {
        self.finish(None, id, None, Some(error.into()))
    }

    async fn complete_claim(&self, claimed: &Job) -> Result<(), JobError> {
        self.finish(None, claimed.id, Some(claimed), None)
    }

    async fn fail_claim(
        &self,
        claimed: &Job,
        error: impl Into<String> + Send,
    ) -> Result<(), JobError> {
        self.finish(None, claimed.id, Some(claimed), Some(error.into()))
    }

    async fn cancel_claim(&self, claimed: &Job) -> Result<(), JobError> {
        self.cancel_claim_in(None, claimed)
    }

    async fn cancel(&self, id: Uuid) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        let job = jobs.get_mut(&id).ok_or(JobError::UnknownJob(id))?;
        if job.state.is_terminal() {
            return Err(JobError::AlreadyFinished(id));
        }
        job.state = JobState::Cancelled;
        job.lease_until = None;
        Self::cancel_blocked(&mut jobs);
        Ok(())
    }

    async fn batch_status(&self, batch_id: Uuid) -> Result<Option<JobBatchStatus>, JobError> {
        let jobs = self
            .jobs
            .read()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        Ok(batch_counts(jobs.values(), None, batch_id))
    }

    async fn failed_jobs(&self, limit: usize) -> Result<Vec<Job>, JobError> {
        let jobs = self
            .jobs
            .read()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        Ok(Self::failed_listing(&jobs, None, limit))
    }

    async fn replay_failed(&self, id: Uuid) -> Result<bool, JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        Self::replay_in(&mut jobs, None, id)
    }

    async fn is_cancelled(&self, id: Uuid) -> Result<bool, JobError> {
        let jobs = self
            .jobs
            .read()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        let cancelled = jobs.get(&id).ok_or(JobError::UnknownJob(id))?.state == JobState::Cancelled;
        Ok(cancelled)
    }

    async fn progress(&self, id: Uuid, percent: u8, message: Option<&str>) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        let job = jobs.get_mut(&id).ok_or(JobError::UnknownJob(id))?;
        if job.state != JobState::Running {
            return Err(JobError::NotRunning(id));
        }
        job.progress = percent.min(100);
        job.progress_message = message.map(str::to_owned);
        Ok(())
    }

    async fn progress_claim(
        &self,
        claimed: &Job,
        percent: u8,
        message: Option<&str>,
    ) -> Result<(), JobError> {
        self.record_claim_progress(None, claimed, percent, message)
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
        _worker: &str,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<Job>, JobError> {
        let limit = super::validated_claim_limit(limit)?;
        if lease.as_millis() == 0 {
            return Err(JobError::InvalidLease);
        }
        let now = Timestamp::now();
        let signed_lease = SignedDuration::try_from(lease).map_err(|_| JobError::InvalidLease)?;
        let lease_until = now
            .checked_add(signed_lease)
            .map_err(|_| JobError::InvalidLease)?;
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        Self::fail_exhausted(&mut jobs, now);
        let mut candidate_ids = Self::candidate_ids(&jobs, Some(tenant), now);
        candidate_ids.truncate(limit);
        let mut claimed = Vec::with_capacity(candidate_ids.len());
        for id in candidate_ids {
            if let Some(job) = jobs.get_mut(&id) {
                job.state = JobState::Running;
                job.attempts = job.attempts.saturating_add(1);
                job.lease_until = Some(lease_until);
                claimed.push(job.clone());
            }
        }
        drop(jobs);
        Ok(claimed)
    }

    async fn get_for_tenant(&self, tenant: &TenantId, id: Uuid) -> Result<Option<Job>, JobError> {
        let jobs = self
            .jobs
            .read()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        Ok(jobs
            .get(&id)
            .filter(|job| job.tenant_id.as_ref() == Some(tenant))
            .cloned())
    }

    async fn complete_for_tenant(&self, tenant: &TenantId, id: Uuid) -> Result<(), JobError> {
        self.finish(Some(tenant), id, None, None)
    }

    async fn fail_for_tenant(
        &self,
        tenant: &TenantId,
        id: Uuid,
        error: String,
    ) -> Result<(), JobError> {
        self.finish(Some(tenant), id, None, Some(error))
    }

    async fn complete_claim_for_tenant(
        &self,
        tenant: &TenantId,
        claimed: &Job,
    ) -> Result<(), JobError> {
        self.finish(Some(tenant), claimed.id, Some(claimed), None)
    }

    async fn fail_claim_for_tenant(
        &self,
        tenant: &TenantId,
        claimed: &Job,
        error: String,
    ) -> Result<(), JobError> {
        self.finish(Some(tenant), claimed.id, Some(claimed), Some(error))
    }

    async fn cancel_claim_for_tenant(
        &self,
        tenant: &TenantId,
        claimed: &Job,
    ) -> Result<(), JobError> {
        self.cancel_claim_in(Some(tenant), claimed)
    }

    async fn cancel_for_tenant(&self, tenant: &TenantId, id: Uuid) -> Result<(), JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        let job = jobs
            .get_mut(&id)
            .filter(|job| job.tenant_id.as_ref() == Some(tenant))
            .ok_or(JobError::UnknownJob(id))?;
        if job.state.is_terminal() {
            return Err(JobError::AlreadyFinished(id));
        }
        job.state = JobState::Cancelled;
        job.lease_until = None;
        Self::cancel_blocked(&mut jobs);
        Ok(())
    }

    async fn batch_status_for_tenant(
        &self,
        tenant: &TenantId,
        batch_id: Uuid,
    ) -> Result<Option<JobBatchStatus>, JobError> {
        let jobs = self
            .jobs
            .read()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        Ok(batch_counts(jobs.values(), Some(tenant), batch_id))
    }

    async fn failed_jobs_for_tenant(
        &self,
        tenant: &TenantId,
        limit: usize,
    ) -> Result<Vec<Job>, JobError> {
        let jobs = self
            .jobs
            .read()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        Ok(Self::failed_listing(&jobs, Some(tenant), limit))
    }

    async fn replay_failed_for_tenant(
        &self,
        tenant: &TenantId,
        id: Uuid,
    ) -> Result<bool, JobError> {
        let mut jobs = self
            .jobs
            .write()
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
        Self::replay_in(&mut jobs, Some(tenant), id)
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
            .map_err(|_| JobError::storage_message("lock job queue", "job queue lock poisoned"))?;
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

    async fn progress_claim_for_tenant(
        &self,
        tenant: &TenantId,
        claimed: &Job,
        percent: u8,
        message: Option<&str>,
    ) -> Result<(), JobError> {
        self.record_claim_progress(Some(tenant), claimed, percent, message)
    }
}
