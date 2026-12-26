//! Cron-based recurring jobs on top of the existing queues.
//!
//! A [`Scheduler`] owns one cursor per registered schedule. Each `tick`
//! enqueues at most one job per schedule: the latest occurrence in
//! `(cursor, now]`. Occurrences missed while the scheduler was down are
//! collapsed into that single enqueue (Laravel-scheduler-like: no unbounded
//! catch-up storm after an outage), and the cursor advances to `now`.
//!
//! Every auto-generated occurrence carries a deterministic unique key
//! derived from the kind and the occurrence timestamp, so overlapping
//! scheduler instances (or a restarted one replaying the same tick) dedupe
//! through the queues' active-unique enforcement instead of double-firing.

use std::time::Duration;

use axvora_tenancy::TenantId;
use jiff::Timestamp;

use crate::model::{CronSchedule, Job, JobError};
use crate::queue::{JobQueue, TenantJobQueue};

/// One recurring job definition.
#[derive(Clone)]
pub struct RecurringJob {
    pub kind: String,
    pub payload: serde_json::Value,
    pub schedule: CronSchedule,
    pub tenant_id: Option<TenantId>,
    pub max_attempts: u32,
    pub priority: u8,
    pub unique_key: Option<String>,
}

impl RecurringJob {
    pub fn new(
        kind: impl Into<String>,
        payload: impl Into<serde_json::Value>,
        schedule: CronSchedule,
    ) -> Self {
        Self {
            kind: kind.into(),
            payload: payload.into(),
            schedule,
            tenant_id: None,
            max_attempts: 5,
            priority: 0,
            unique_key: None,
        }
    }

    pub fn with_tenant(mut self, tenant: TenantId) -> Self {
        self.tenant_id = Some(tenant);
        self
    }

    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts.clamp(1, crate::model::MAX_JOB_ATTEMPTS);
        self
    }

    pub fn with_priority(mut self, priority: u8) -> Self {
        self.priority = priority;
        self
    }

    /// Pins the unique key used for every occurrence. Prefer the default
    /// per-occurrence key unless a schedule must admit only one active job
    /// across occurrences.
    pub fn with_unique_key(mut self, key: impl Into<String>) -> Self {
        self.unique_key = Some(key.into());
        self
    }

    /// Next occurrence strictly after `cursor`.
    pub fn next_after(&self, cursor: Timestamp) -> Option<Timestamp> {
        self.schedule.next_after(cursor)
    }

    /// Latest occurrence in `(cursor, now]`, collapsing missed runs.
    fn latest_due(&self, cursor: Timestamp, now: Timestamp) -> Option<Timestamp> {
        if self.schedule.next_after(cursor)? > now {
            return None;
        }

        // CronSchedule has minute precision, so a millisecond binary search
        // finds the final due occurrence in bounded work even after a long
        // scheduler outage.
        let mut low_millisecond = cursor.as_millisecond();
        if Timestamp::from_millisecond(low_millisecond).ok()? > cursor {
            low_millisecond = low_millisecond.checked_sub(1)?;
        }
        let mut low = i128::from(low_millisecond);
        let mut high = i128::from(now.as_millisecond());
        while high - low > 1 {
            let midpoint = low + (high - low) / 2;
            let candidate = Timestamp::from_millisecond(midpoint as i64).ok()?;
            if self
                .schedule
                .next_after(candidate)
                .is_some_and(|next| next <= now)
            {
                low = midpoint;
            } else {
                high = midpoint;
            }
        }

        let boundary = Timestamp::from_millisecond(low as i64).ok()?;
        self.schedule
            .next_after(boundary)
            .filter(|next| *next <= now)
    }

    fn build_job(&self, occurrence: Timestamp) -> Job {
        let mut job = Job::new(self.kind.clone(), self.payload.clone())
            .with_max_attempts(self.max_attempts)
            .with_priority(self.priority)
            .scheduled_at(occurrence);
        if let Some(tenant) = &self.tenant_id {
            job.tenant_id = Some(tenant.clone());
        }
        let key = self
            .unique_key
            .clone()
            .unwrap_or_else(|| occurrence_key(&self.kind, occurrence));
        job = job.with_unique_key(key);
        job
    }
}

/// Deterministic per-occurrence unique key: bounded regardless of kind
/// length, stable across scheduler instances and restarts.
fn occurrence_key(kind: &str, occurrence: Timestamp) -> String {
    // FNV-1a 64-bit over the kind; no extra dependency for a dedupe key.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in kind.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100_0000_01b3);
    }
    format!("recurring:{hash:016x}:{}", occurrence.as_millisecond())
}

/// Tick-based scheduler over one queue. Register schedules with the
/// timestamp from which occurrences should count, then call [`Scheduler::tick`]
/// (or [`run_scheduler`]) periodically.
#[derive(Clone, Debug)]
pub struct Scheduler {
    entries: Vec<(RecurringJob, Timestamp)>,
}

impl Scheduler {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
        }
    }

    /// Registers a schedule; occurrences are counted strictly after
    /// `starts_at`.
    pub fn register(&mut self, job: RecurringJob, starts_at: Timestamp) {
        self.entries.push((job, starts_at));
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Earliest next occurrence across all schedules, if any.
    pub fn next_due_at(&self) -> Option<Timestamp> {
        self.entries
            .iter()
            .filter_map(|(job, cursor)| job.next_after(*cursor))
            .min()
    }

    /// Enqueues every schedule whose latest occurrence is due at `now`.
    /// Returns how many jobs were newly enqueued; occurrences another
    /// scheduler instance already enqueued (unique-key duplicate) are
    /// skipped without error. A failing enqueue leaves that schedule's
    /// cursor untouched so the next tick retries it.
    pub async fn tick<Q: JobQueue + TenantJobQueue + ?Sized>(
        &mut self,
        queue: &Q,
        now: Timestamp,
    ) -> Result<usize, JobError> {
        let mut enqueued = 0;
        for (job, cursor) in &mut self.entries {
            let Some(occurrence) = job.latest_due(*cursor, now) else {
                continue;
            };
            let built = job.build_job(occurrence);
            let outcome = match &job.tenant_id {
                Some(tenant) => queue.enqueue_for_tenant(tenant, built).await,
                None => queue.enqueue(built).await,
            };
            match outcome {
                Ok(()) => {
                    enqueued += 1;
                    *cursor = now;
                }
                Err(JobError::DuplicateUniqueJob) => {
                    *cursor = now;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(enqueued)
    }
}

impl Default for Scheduler {
    fn default() -> Self {
        Self::new()
    }
}

/// Runs scheduler ticks until the shutdown flag becomes true. Returns the
/// total number of jobs enqueued across all ticks.
///
/// Uses [`Timestamp::now`] for each tick. Prefer [`run_scheduler_with_now`]
/// when the caller must inject a deterministic clock (tests, virtual time).
pub async fn run_scheduler<Q: JobQueue + TenantJobQueue + ?Sized>(
    queue: &Q,
    scheduler: &mut Scheduler,
    interval: Duration,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<usize, JobError> {
    run_scheduler_with_now(queue, scheduler, interval, shutdown, Timestamp::now).await
}

/// Like [`run_scheduler`], but each tick reads `now` from the provided clock.
pub async fn run_scheduler_with_now<Q, N>(
    queue: &Q,
    scheduler: &mut Scheduler,
    interval: Duration,
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
    mut now: N,
) -> Result<usize, JobError>
where
    Q: JobQueue + TenantJobQueue + ?Sized,
    N: FnMut() -> Timestamp,
{
    let mut total = 0;
    loop {
        if *shutdown.borrow() {
            break;
        }
        total += scheduler.tick(queue, now()).await?;
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            _ = tokio::time::sleep(interval) => {}
        }
    }
    Ok(total)
}

#[cfg(test)]
#[path = "scheduler_tests.rs"]
mod tests;
