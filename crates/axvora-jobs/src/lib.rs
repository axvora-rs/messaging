//! Background job contracts, retry policy, and cron scheduling.
//!
//! A job is a serializable unit of work identified by kind. Queues must claim
//! jobs atomically and honour leases so a crashed worker cannot strand work.
//! Retries use bounded exponential backoff; exhausted jobs move to a terminal
//! failed state rather than being retried forever.
//! Jobs are priority ordered from `0` through `255`, with higher values claimed
//! first. Equal-priority jobs retain deterministic creation-time ordering.

/// Wire and durable-schema compatibility version for job records.
pub const JOBS_PROTOCOL_VERSION: u32 = 5;

#[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
pub mod sql;

mod diagnostics;
mod failure;
mod model;
mod queue;
mod scheduler;
mod worker;

pub use failure::{JobFailure, JobFailureObserver, ThrottledFailureObserver};
pub use model::{CronSchedule, Job, JobBatchStatus, JobError, JobState, RetryPolicy, should_retry};
#[cfg(any(feature = "sqlite", feature = "postgres", feature = "mysql"))]
pub(crate) use model::{validate_trace_context, validate_unique_key};
pub use queue::MAX_CLAIM_BATCH;
pub use queue::{JobQueue, MemoryJobQueue, TenantJobQueue};
pub use scheduler::{RecurringJob, Scheduler, run_scheduler, run_scheduler_with_now};
pub use worker::{
    HandlerRegistry, JobHandler, JobMiddleware, NextJob, ProgressReporter, WorkerConfig,
    WorkerStats, process_once, run_worker,
};

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
