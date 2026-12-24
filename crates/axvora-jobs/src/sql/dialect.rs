use jiff::Timestamp;

use crate::JobError;

// Keep the table definition shared while allowing MySQL to use an explicit
// binary, NO PAD collation for its unique key. A plain *_bin collation can
// still ignore trailing spaces on MySQL.
macro_rules! jobs_table_ddl {
    ($unique_key:literal) => {
        concat!(
            "CREATE TABLE IF NOT EXISTS axvora_jobs (
                id VARCHAR(36) PRIMARY KEY,
                kind VARCHAR(255) NOT NULL,
                payload TEXT NOT NULL,
                state VARCHAR(16) NOT NULL,
                attempts BIGINT NOT NULL,
                max_attempts BIGINT NOT NULL,
                created_at BIGINT NOT NULL,
                scheduled_for BIGINT,
                lease_until BIGINT,
                last_error TEXT,
                worker VARCHAR(255),
                priority BIGINT NOT NULL DEFAULT 0,
                ",
            $unique_key,
            ",
                progress BIGINT NOT NULL DEFAULT 0,
                progress_message TEXT,
                tenant_id VARCHAR(64),
                batch_id VARCHAR(36),
                depends_on VARCHAR(36),
                traceparent VARCHAR(55),
                tracestate VARCHAR(512),
                unique_scope VARCHAR(64) GENERATED ALWAYS AS ((CASE WHEN unique_key IS NOT NULL AND state NOT IN ('succeeded', 'failed', 'cancelled') THEN COALESCE(tenant_id, '') ELSE NULL END)) STORED
            )"
        )
    };
}

/// SQL syntax differences between the supported relational providers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlDialect {
    Sqlite,
    Postgres,
    MySql,
}

impl SqlDialect {
    pub(super) fn placeholder(self, index: usize) -> String {
        match self {
            Self::Postgres => format!("${index}"),
            Self::Sqlite | Self::MySql => "?".to_owned(),
        }
    }

    pub(super) fn placeholders(self, start: usize, count: usize) -> String {
        (start..start + count)
            .map(|index| self.placeholder(index))
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Null-safe equality operator for tenant-scope matching between a job
    /// and its parent (MySQL lacks `IS NOT DISTINCT FROM`).
    pub(super) fn tenant_equality(self) -> &'static str {
        match self {
            Self::Postgres | Self::Sqlite => "IS NOT DISTINCT FROM",
            Self::MySql => "<=>",
        }
    }

    pub(super) fn claim_lock(self) -> &'static str {
        match self {
            Self::Sqlite => "",
            Self::Postgres | Self::MySql => "FOR UPDATE SKIP LOCKED",
        }
    }

    /// Portable table DDL accepted by SQLite, PostgreSQL, and MySQL.
    ///
    /// Indexes are created separately *after* legacy
    /// columns have been added by the versioned migration in `install()`, so
    /// upgrading a pre-version table never indexes a missing column.
    pub fn ddl(self) -> &'static [&'static str] {
        match self {
            Self::MySql => &[jobs_table_ddl!(
                "unique_key VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin"
            )],
            Self::Sqlite | Self::Postgres => &[jobs_table_ddl!("unique_key VARCHAR(128)")],
        }
    }

    /// Index DDL, applied only after the table has the current columns.
    ///
    /// The unique index over the generated `unique_scope` column makes
    /// active-duplicate rejection a database guarantee instead of a
    /// check-then-insert race: rows without an active unique key carry a
    /// NULL scope and stay unconstrained, and a key frees itself as soon as
    /// its job reaches a terminal state (the generated value becomes NULL).
    pub(super) fn index_ddl(self) -> &'static [&'static str] {
        // MySQL has no CREATE INDEX IF NOT EXISTS (verified against live
        // MySQL 8.4); `install()` existence-checks its indexes instead.
        match self {
            Self::MySql => &[
                "CREATE INDEX axvora_jobs_due ON axvora_jobs (state, scheduled_for, lease_until, priority)",
                "CREATE UNIQUE INDEX axvora_jobs_unique_active ON axvora_jobs (unique_scope, unique_key)",
            ],
            Self::Sqlite | Self::Postgres => &[
                "CREATE INDEX IF NOT EXISTS axvora_jobs_due ON axvora_jobs (state, scheduled_for, lease_until, priority)",
                "CREATE UNIQUE INDEX IF NOT EXISTS axvora_jobs_unique_active ON axvora_jobs (unique_scope, unique_key)",
            ],
        }
    }

    /// Index names in [`Self::index_ddl`] order (for MySQL existence checks).
    pub(super) fn index_names(self) -> [&'static str; 2] {
        ["axvora_jobs_due", "axvora_jobs_unique_active"]
    }

    /// Version record for the jobs schema (see `Store::install`).
    pub(super) fn schema_ddl(self) -> &'static str {
        "CREATE TABLE IF NOT EXISTS axvora_jobs_schema (version BIGINT PRIMARY KEY CHECK (version = 6))"
    }

    /// Idempotent version record insert for this dialect.
    pub(super) fn record_version_sql(self) -> &'static str {
        match self {
            Self::MySql => {
                "INSERT INTO axvora_jobs_schema (version) VALUES (6) ON DUPLICATE KEY UPDATE version = version"
            }
            Self::Sqlite | Self::Postgres => {
                "INSERT INTO axvora_jobs_schema (version) VALUES (6) ON CONFLICT DO NOTHING"
            }
        }
    }

    pub(super) const SCHEMA_VERSION: i64 = 6;
}

/// Validates and converts a claim `limit` for SQL `LIMIT` binding.
pub(crate) fn bindable_claim_limit(limit: usize) -> Result<i64, JobError> {
    let limit = crate::queue::validated_claim_limit(limit)?;
    i64::try_from(limit).map_err(|_| JobError::InvalidJobGroup("claim batch limit out of range"))
}

pub(crate) fn millis(timestamp: Timestamp) -> i64 {
    timestamp.as_millisecond()
}

pub(crate) fn timestamp(value: i64, operation: &'static str) -> Result<Timestamp, JobError> {
    Timestamp::from_millisecond(value).map_err(|source| storage(source, operation))
}

pub(crate) fn storage<E>(source: E, operation: &'static str) -> JobError
where
    E: std::error::Error + Send + Sync + 'static,
{
    JobError::Storage {
        operation,
        source: Box::new(source),
    }
}

pub(crate) fn storage_message(operation: &'static str, message: &'static str) -> JobError {
    storage(
        std::io::Error::new(std::io::ErrorKind::InvalidData, message),
        operation,
    )
}

pub(crate) fn parse_state(value: &str) -> Result<crate::JobState, JobError> {
    match value {
        "pending" => Ok(crate::JobState::Pending),
        "running" => Ok(crate::JobState::Running),
        "succeeded" => Ok(crate::JobState::Succeeded),
        "failed" => Ok(crate::JobState::Failed),
        "cancelled" => Ok(crate::JobState::Cancelled),
        _ => Err(storage_message("parse job state", "unknown job state")),
    }
}

pub(crate) fn state_text(state: crate::JobState) -> &'static str {
    match state {
        crate::JobState::Pending => "pending",
        crate::JobState::Running => "running",
        crate::JobState::Succeeded => "succeeded",
        crate::JobState::Failed => "failed",
        crate::JobState::Cancelled => "cancelled",
    }
}
