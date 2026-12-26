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

/// Upper bound for configured job attempts to prevent runaway retry loops.
pub const MAX_JOB_ATTEMPTS: u32 = 10_000;

/// One queued unit of work.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Job {
    pub id: Uuid,
    /// Tenant that owns this job. `None` is reserved for platform-wide jobs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<TenantId>,
    pub kind: String,
    pub payload: serde_json::Value,
    /// Higher values are claimed first. The default priority is zero.
    #[serde(default)]
    pub priority: u8,
    /// Optional tenant-scoped or platform-wide deduplication key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unique_key: Option<String>,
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
    /// Batch this job belongs to, when enqueued via a batch or chain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_id: Option<Uuid>,
    /// Job that must succeed before this job can be claimed (chain link).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub depends_on: Option<Uuid>,
    /// W3C trace context propagated from the request or outbox publisher.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traceparent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tracestate: Option<String>,
}

/// Aggregate counts for one job batch or chain.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct JobBatchStatus {
    pub pending: u64,
    pub running: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub cancelled: u64,
}

impl JobBatchStatus {
    /// Total jobs in the group across all states.
    pub fn total(&self) -> u64 {
        self.pending + self.running + self.succeeded + self.failed + self.cancelled
    }

    /// True when no job can still change state.
    pub fn is_finished(&self) -> bool {
        self.pending == 0 && self.running == 0
    }
}

impl Job {
    pub fn new(kind: impl Into<String>, payload: impl Into<serde_json::Value>) -> Self {
        Self {
            id: Uuid::new_v4(),
            tenant_id: None,
            kind: kind.into(),
            payload: payload.into(),
            priority: 0,
            unique_key: None,
            state: JobState::Pending,
            attempts: 0,
            max_attempts: 5,
            created_at: Timestamp::now(),
            scheduled_for: None,
            lease_until: None,
            last_error: None,
            progress: 0,
            progress_message: None,
            batch_id: None,
            depends_on: None,
            traceparent: None,
            tracestate: None,
        }
    }

    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts.clamp(1, MAX_JOB_ATTEMPTS);
        self
    }

    pub fn with_priority(mut self, priority: u8) -> Self {
        self.priority = priority;
        self
    }

    pub fn with_unique_key(mut self, key: impl Into<String>) -> Self {
        self.unique_key = Some(key.into());
        self
    }

    pub fn with_trace_context(
        mut self,
        traceparent: impl Into<String>,
        tracestate: Option<impl Into<String>>,
    ) -> Result<Self, JobError> {
        let traceparent = traceparent.into();
        if !valid_traceparent(&traceparent) {
            return Err(JobError::InvalidTraceContext);
        }
        if let Some(tracestate) = tracestate {
            let tracestate = tracestate.into();
            if !valid_tracestate(&tracestate) {
                return Err(JobError::InvalidTraceContext);
            }
            self.tracestate = Some(tracestate);
        }
        self.traceparent = Some(traceparent);
        Ok(self)
    }

    pub fn scheduled_at(mut self, at: Timestamp) -> Self {
        self.scheduled_for = Some(at);
        self
    }

    pub(crate) fn is_due(&self, now: Timestamp) -> bool {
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

pub(crate) fn validate_unique_key(job: &Job) -> Result<(), JobError> {
    if let Some(key) = &job.unique_key
        && (key.is_empty() || key.len() > 128 || key.chars().any(char::is_control))
    {
        return Err(JobError::InvalidUniqueKey);
    }
    Ok(())
}

pub(crate) fn validate_trace_context(job: &Job) -> Result<(), JobError> {
    if let Some(traceparent) = &job.traceparent
        && !valid_traceparent(traceparent)
    {
        return Err(JobError::InvalidTraceContext);
    }
    if let Some(tracestate) = &job.tracestate
        && !valid_tracestate(tracestate)
    {
        return Err(JobError::InvalidTraceContext);
    }
    Ok(())
}

fn valid_traceparent(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() != 55
        || &bytes[..2] != b"00"
        || bytes[2] != b'-'
        || bytes[35] != b'-'
        || bytes[52] != b'-'
    {
        return false;
    }
    let trace_id = &bytes[3..35];
    let parent_id = &bytes[36..52];
    let flags = &bytes[53..55];
    trace_id.iter().all(is_lower_hex)
        && trace_id.iter().any(|byte| *byte != b'0')
        && parent_id.iter().all(is_lower_hex)
        && parent_id.iter().any(|byte| *byte != b'0')
        && flags.iter().all(is_lower_hex)
        && flags[0] == b'0'
        && matches!(flags[1], b'0'..=b'3')
}

fn is_lower_hex(byte: &u8) -> bool {
    matches!(*byte, b'0'..=b'9' | b'a'..=b'f')
}

fn valid_tracestate(value: &str) -> bool {
    if value.len() > 512 || !value.is_ascii() {
        return false;
    }
    if value.is_empty() {
        return true;
    }

    let mut keys = std::collections::BTreeSet::new();
    for (index, member) in value.split(',').enumerate() {
        if index >= 32 {
            return false;
        }
        let member = member.trim_matches([' ', '\t']);
        if member.is_empty() {
            continue;
        }
        let Some((key, item_value)) = member.split_once('=') else {
            return false;
        };
        if !valid_tracestate_key(key) || !valid_tracestate_value(item_value) || !keys.insert(key) {
            return false;
        }
    }
    true
}

fn valid_tracestate_key(key: &str) -> bool {
    let bytes = key.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 256
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes[1..].iter().all(|byte| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(*byte, b'_' | b'-' | b'*' | b'/' | b'@')
        })
}

fn valid_tracestate_value(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 256
        && bytes.last().is_some_and(|byte| *byte != b' ')
        && bytes
            .iter()
            .all(|byte| matches!(*byte, b' ' | 0x21..=0x2b | 0x2d..=0x3c | 0x3e..=0x7e))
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
#[derive(Debug, Error)]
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
    #[error("the claimed attempt of job `{0}` is no longer current")]
    LeaseLost(Uuid),
    /// Storage or codec failure; the original error stays reachable via
    /// `Error::source` for classification, retry decisions, and tracing.
    #[error("job storage failed during {operation}")]
    Storage {
        /// Stable bounded operation label for diagnostics and metrics.
        operation: &'static str,
        /// Original failure, preserved without rewriting its message.
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("job tenant does not match the authorized tenant")]
    TenantMismatch,
    #[error("job `{0}` already exists")]
    DuplicateJob(Uuid),
    #[error("a job with this unique key is already active")]
    DuplicateUniqueJob,
    #[error("job unique key must be 1 to 128 characters and contain no control characters")]
    InvalidUniqueKey,
    /// The persisted jobs schema version is not understood by this adapter.
    #[error("stored jobs schema version is not supported")]
    SchemaMismatch,
    #[error("invalid job batch or chain: {0}")]
    InvalidJobGroup(&'static str),
    /// Cleanup exceeded its bounded batch limit. The terminal parent state
    /// may already be committed and some dependents may already be cancelled.
    #[error("job dependency cleanup exceeded its bounded batch limit")]
    DependencyCleanupLimit,
    #[error("invalid W3C trace context")]
    InvalidTraceContext,
}

impl JobError {
    /// Storage failure without a cause error (for example a locally poisoned
    /// in-memory lock, whose payload is not itself a meaningful cause).
    pub(crate) fn storage_message(operation: &'static str, message: &'static str) -> Self {
        Self::Storage {
            operation,
            source: Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                message,
            )),
        }
    }
}
