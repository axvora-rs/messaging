//! Durable SQL-backed job queues.
//!
//! Jobs are claimed inside a transaction, so two workers cannot take the same
//! row. PostgreSQL and MySQL additionally use `FOR UPDATE SKIP LOCKED`; SQLite
//! serializes writers, which provides the same guarantee. Expired leases are
//! reclaimable, so a crashed worker never strands a job.

use jiff::Timestamp;

use crate::JobError;

/// SQL syntax differences between the supported relational providers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlDialect {
    Sqlite,
    Postgres,
    MySql,
}

impl SqlDialect {
    fn placeholder(self, index: usize) -> String {
        match self {
            Self::Postgres => format!("${index}"),
            Self::Sqlite | Self::MySql => "?".to_owned(),
        }
    }

    fn placeholders(self, start: usize, count: usize) -> String {
        (start..start + count)
            .map(|index| self.placeholder(index))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn claim_lock(self) -> &'static str {
        match self {
            Self::Sqlite => "",
            Self::Postgres | Self::MySql => "FOR UPDATE SKIP LOCKED",
        }
    }

    /// Portable DDL accepted by SQLite, PostgreSQL, and MySQL.
    pub fn ddl(self) -> &'static [&'static str] {
        &[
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
                progress BIGINT NOT NULL DEFAULT 0,
                progress_message TEXT,
                tenant_id VARCHAR(64)
            )",
            "CREATE INDEX IF NOT EXISTS axvora_jobs_due ON axvora_jobs (state, scheduled_for, lease_until)",
        ]
    }
}

pub(crate) fn millis(timestamp: Timestamp) -> i64 {
    timestamp.as_millisecond()
}

pub(crate) fn timestamp(value: i64, operation: &'static str) -> Result<Timestamp, JobError> {
    Timestamp::from_millisecond(value).map_err(|_| JobError::Storage(operation.to_owned()))
}

pub(crate) fn storage(operation: &'static str) -> JobError {
    JobError::Storage(operation.to_owned())
}

pub(crate) fn parse_state(value: &str) -> Result<crate::JobState, JobError> {
    match value {
        "pending" => Ok(crate::JobState::Pending),
        "running" => Ok(crate::JobState::Running),
        "succeeded" => Ok(crate::JobState::Succeeded),
        "failed" => Ok(crate::JobState::Failed),
        "cancelled" => Ok(crate::JobState::Cancelled),
        _ => Err(storage("unknown job state")),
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

macro_rules! sql_job_queue {
    (
        feature = $feature:literal,
        module = $module:ident,
        dialect = $dialect:expr,
        pool = $pool:ty,
        row = $row:ty
    ) => {
        #[cfg(feature = $feature)]
        pub mod $module {
            use super::{SqlDialect, millis, parse_state, state_text, storage, timestamp};
            use crate::{Job, JobError, JobQueue, JobState, RetryPolicy, TenantJobQueue};
            use axvora_tenancy::TenantId;
            use async_trait::async_trait;
            use jiff::Timestamp;
            use sqlx::{AssertSqlSafe, Row};
            use std::time::Duration;
            use uuid::Uuid;

            const DIALECT: SqlDialect = $dialect;
            const COLUMNS: &str = "id, kind, payload, state, attempts, max_attempts, created_at, scheduled_for, lease_until, last_error, progress, progress_message, tenant_id";

            /// Durable job queue over one pool.
            pub struct Store {
                pool: $pool,
            }

            impl Store {
                pub fn new(pool: $pool) -> Self {
                    Self { pool }
                }

                pub fn pool(&self) -> &$pool {
                    &self.pool
                }

                /// Creates the required table and index. Idempotent.
                pub async fn install(&self) -> Result<(), JobError> {
                    for statement in DIALECT.ddl() {
                        sqlx::query(*statement)
                            .execute(&self.pool)
                            .await
                            .map_err(|_| storage("install jobs schema"))?;
                    }
                    self.ensure_tenant_column().await?;
                    Ok(())
                }

                async fn tenant_column_exists(&self) -> Result<bool, JobError> {
                    match DIALECT {
                        SqlDialect::Sqlite => {
                            let rows = sqlx::query("PRAGMA table_info(axvora_jobs)")
                                .fetch_all(&self.pool)
                                .await
                                .map_err(|_| storage("inspect jobs schema"))?;
                            for row in rows {
                                let name: String = row
                                    .try_get("name")
                                    .map_err(|_| storage("inspect jobs schema"))?;
                                if name == "tenant_id" {
                                    return Ok(true);
                                }
                            }
                            Ok(false)
                        }
                        SqlDialect::Postgres => sqlx::query_scalar(
                            "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'axvora_jobs' AND column_name = 'tenant_id')",
                        )
                        .fetch_one(&self.pool)
                        .await
                        .map_err(|_| storage("inspect jobs schema")),
                        SqlDialect::MySql => sqlx::query_scalar(
                            "SELECT COUNT(*) > 0 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'axvora_jobs' AND column_name = 'tenant_id'",
                        )
                        .fetch_one(&self.pool)
                        .await
                        .map_err(|_| storage("inspect jobs schema")),
                    }
                }

                async fn ensure_tenant_column(&self) -> Result<(), JobError> {
                    if self.tenant_column_exists().await? {
                        return Ok(());
                    }
                    if sqlx::query("ALTER TABLE axvora_jobs ADD COLUMN tenant_id VARCHAR(64)")
                        .execute(&self.pool)
                        .await
                        .is_err()
                        && !self.tenant_column_exists().await?
                    {
                        return Err(storage("add tenant column to jobs schema"));
                    }
                    Ok(())
                }

                fn job_from_row(row: &$row) -> Result<Job, JobError> {
                    let id: String = row.try_get("id").map_err(|_| storage("read job id"))?;
                    let kind: String = row.try_get("kind").map_err(|_| storage("read job kind"))?;
                    let payload: String = row
                        .try_get("payload")
                        .map_err(|_| storage("read job payload"))?;
                    let state: String = row
                        .try_get("state")
                        .map_err(|_| storage("read job state"))?;
                    let attempts: i64 = row
                        .try_get("attempts")
                        .map_err(|_| storage("read job attempts"))?;
                    let max_attempts: i64 = row
                        .try_get("max_attempts")
                        .map_err(|_| storage("read job attempts"))?;
                    let created_at: i64 = row
                        .try_get("created_at")
                        .map_err(|_| storage("read job timestamp"))?;
                    let scheduled_for: Option<i64> = row
                        .try_get("scheduled_for")
                        .map_err(|_| storage("read job timestamp"))?;
                    let lease_until: Option<i64> = row
                        .try_get("lease_until")
                        .map_err(|_| storage("read job timestamp"))?;
                    let last_error: Option<String> = row
                        .try_get("last_error")
                        .map_err(|_| storage("read job error"))?;
                    let progress: i64 = row
                        .try_get("progress")
                        .map_err(|_| storage("read job progress"))?;
                    let progress_message: Option<String> = row
                        .try_get("progress_message")
                        .map_err(|_| storage("read job progress"))?;
                    let tenant_id: Option<String> = row
                        .try_get("tenant_id")
                        .map_err(|_| storage("read job tenant"))?;
                    Ok(Job {
                        id: Uuid::parse_str(&id).map_err(|_| storage("parse job id"))?,
                        tenant_id: tenant_id
                            .map(|value| {
                                axvora_tenancy::TenantId::new(value)
                                    .map_err(|_| storage("parse job tenant"))
                            })
                            .transpose()?,
                        kind,
                        payload: serde_json::from_str(&payload)
                            .map_err(|_| storage("decode job payload"))?,
                        state: parse_state(&state)?,
                        attempts: u32::try_from(attempts)
                            .map_err(|_| storage("read job attempts"))?,
                        max_attempts: u32::try_from(max_attempts)
                            .map_err(|_| storage("read job attempts"))?,
                        created_at: timestamp(created_at, "parse job timestamp")?,
                        scheduled_for: scheduled_for
                            .map(|value| timestamp(value, "parse job timestamp"))
                            .transpose()?,
                        lease_until: lease_until
                            .map(|value| timestamp(value, "parse job timestamp"))
                            .transpose()?,
                        last_error,
                        progress: u8::try_from(progress.clamp(0, 100)).unwrap_or(100),
                        progress_message,
                    })
                }

                pub async fn state_of(&self, id: Uuid) -> Result<Option<JobState>, JobError> {
                    let sql = format!(
                        "SELECT state FROM axvora_jobs WHERE id = {}",
                        DIALECT.placeholder(1)
                    );
                    let state: Option<String> = sqlx::query_scalar(AssertSqlSafe(sql))
                        .bind(id.to_string())
                        .fetch_optional(&self.pool)
                        .await
                        .map_err(|_| storage("read job state"))?;
                    state.map(|value| parse_state(&value)).transpose()
                }

                async fn tenant_state_of(
                    &self,
                    tenant: &TenantId,
                    id: Uuid,
                ) -> Result<Option<JobState>, JobError> {
                    let sql = format!(
                        "SELECT state FROM axvora_jobs WHERE tenant_id = {} AND id = {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2)
                    );
                    let state: Option<String> = sqlx::query_scalar(AssertSqlSafe(sql))
                        .bind(tenant.as_str())
                        .bind(id.to_string())
                        .fetch_optional(&self.pool)
                        .await
                        .map_err(|_| storage("read tenant job state"))?;
                    state.map(|value| parse_state(&value)).transpose()
                }
            }

            #[async_trait]
            impl JobQueue for Store {
                async fn enqueue(&self, job: Job) -> Result<(), JobError> {
                    let sql = format!(
                        "INSERT INTO axvora_jobs (id, kind, payload, state, attempts, max_attempts, created_at, scheduled_for, lease_until, last_error, progress, progress_message, tenant_id) VALUES ({})",
                        DIALECT.placeholders(1, 13)
                    );
                    sqlx::query(AssertSqlSafe(sql))
                        .bind(job.id.to_string())
                        .bind(job.kind)
                        .bind(
                            serde_json::to_string(&job.payload)
                                .map_err(|_| storage("encode job payload"))?,
                        )
                        .bind(state_text(job.state))
                        .bind(i64::from(job.attempts))
                        .bind(i64::from(job.max_attempts))
                        .bind(millis(job.created_at))
                        .bind(job.scheduled_for.map(millis))
                        .bind(job.lease_until.map(millis))
                        .bind(job.last_error)
                        .bind(i64::from(job.progress))
                        .bind(job.progress_message)
                        .bind(job.tenant_id.map(|tenant| tenant.to_string()))
                        .execute(&self.pool)
                        .await
                        .map(|_| ())
                        .map_err(|_| storage("enqueue job"))
                }

                async fn claim(
                    &self,
                    worker: &str,
                    limit: usize,
                    lease: Duration,
                ) -> Result<Vec<Job>, JobError> {
                    let now = Timestamp::now();
                    let lease_millis =
                        i64::try_from(lease.as_millis()).map_err(|_| JobError::InvalidLease)?;
                    let lease_until = now
                        .saturating_add(jiff::SignedDuration::from_millis(lease_millis))
                        .unwrap_or(Timestamp::MAX);
                    let mut transaction =
                        self.pool.begin().await.map_err(|_| storage("begin job claim"))?;
                    let select = format!(
                        "SELECT id FROM axvora_jobs WHERE ((state = 'pending' AND (scheduled_for IS NULL OR scheduled_for <= {})) OR (state = 'running' AND lease_until IS NOT NULL AND lease_until <= {})) ORDER BY created_at LIMIT {} {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3),
                        DIALECT.claim_lock()
                    );
                    let ids: Vec<String> = sqlx::query_scalar(AssertSqlSafe(select))
                        .bind(millis(now))
                        .bind(millis(now))
                        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
                        .fetch_all(&mut *transaction)
                        .await
                        .map_err(|_| storage("select due jobs"))?;
                    let mut claimed = Vec::with_capacity(ids.len());
                    for id in ids {
                        let update = format!(
                            "UPDATE axvora_jobs SET state = 'running', attempts = attempts + 1, lease_until = {}, worker = {} WHERE id = {}",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2),
                            DIALECT.placeholder(3)
                        );
                        sqlx::query(AssertSqlSafe(update))
                            .bind(millis(lease_until))
                            .bind(worker)
                            .bind(&id)
                            .execute(&mut *transaction)
                            .await
                            .map_err(|_| storage("claim job"))?;
                        let select_one = format!(
                            "SELECT {COLUMNS} FROM axvora_jobs WHERE id = {}",
                            DIALECT.placeholder(1)
                        );
                        let row = sqlx::query(AssertSqlSafe(select_one))
                            .bind(&id)
                            .fetch_one(&mut *transaction)
                            .await
                            .map_err(|_| storage("read claimed job"))?;
                        claimed.push(Self::job_from_row(&row)?);
                    }
                    transaction
                        .commit()
                        .await
                        .map_err(|_| storage("commit job claim"))?;
                    Ok(claimed)
                }

                async fn complete(&self, id: Uuid) -> Result<(), JobError> {
                    let sql = format!(
                        "UPDATE axvora_jobs SET state = 'succeeded', lease_until = NULL, worker = NULL, progress = 100 WHERE id = {} AND state = 'running'",
                        DIALECT.placeholder(1)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(id.to_string())
                        .execute(&self.pool)
                        .await
                        .map_err(|_| storage("complete job"))?;
                    if result.rows_affected() == 0 {
                        return match self.state_of(id).await? {
                            None => Err(JobError::UnknownJob(id)),
                            Some(state) if state.is_terminal() => {
                                Err(JobError::AlreadyFinished(id))
                            }
                            Some(_) => Err(JobError::NotRunning(id)),
                        };
                    }
                    Ok(())
                }

                async fn fail(
                    &self,
                    id: Uuid,
                    error: impl Into<String> + Send,
                ) -> Result<(), JobError> {
                    let error = error.into();
                    let mut transaction =
                        self.pool.begin().await.map_err(|_| storage("begin job failure"))?;
                    let select = format!(
                        "SELECT attempts, max_attempts FROM axvora_jobs WHERE id = {} AND state = 'running'",
                        DIALECT.placeholder(1)
                    );
                    let record = sqlx::query(AssertSqlSafe(select))
                        .bind(id.to_string())
                        .fetch_optional(&mut *transaction)
                        .await
                        .map_err(|_| storage("read failed job"))?;
                    let Some(record) = record else {
                        transaction
                            .rollback()
                            .await
                            .map_err(|_| storage("rollback job failure"))?;
                        return match self.state_of(id).await? {
                            None => Err(JobError::UnknownJob(id)),
                            Some(state) if state.is_terminal() => {
                                Err(JobError::AlreadyFinished(id))
                            }
                            Some(_) => Err(JobError::NotRunning(id)),
                        };
                    };
                    let attempts: i64 = record
                        .try_get("attempts")
                        .map_err(|_| storage("read job attempts"))?;
                    let max_attempts: i64 = record
                        .try_get("max_attempts")
                        .map_err(|_| storage("read job attempts"))?;
                    if attempts < max_attempts {
                        let delay = RetryPolicy::default()
                            .delay(u32::try_from(attempts).unwrap_or(u32::MAX));
                        let next = Timestamp::now()
                            .saturating_add(delay)
                            .unwrap_or(Timestamp::MAX);
                        let update = format!(
                            "UPDATE axvora_jobs SET state = 'pending', scheduled_for = {}, lease_until = NULL, worker = NULL, last_error = {} WHERE id = {}",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2),
                            DIALECT.placeholder(3)
                        );
                        sqlx::query(AssertSqlSafe(update))
                            .bind(millis(next))
                            .bind(&error)
                            .bind(id.to_string())
                            .execute(&mut *transaction)
                            .await
                            .map_err(|_| storage("reschedule job"))?;
                    } else {
                        let update = format!(
                            "UPDATE axvora_jobs SET state = 'failed', lease_until = NULL, worker = NULL, last_error = {} WHERE id = {}",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2)
                        );
                        sqlx::query(AssertSqlSafe(update))
                            .bind(&error)
                            .bind(id.to_string())
                            .execute(&mut *transaction)
                            .await
                            .map_err(|_| storage("fail job"))?;
                    }
                    transaction
                        .commit()
                        .await
                        .map_err(|_| storage("commit job failure"))
                }

                async fn cancel(&self, id: Uuid) -> Result<(), JobError> {
                    let sql = format!(
                        "UPDATE axvora_jobs SET state = 'cancelled', lease_until = NULL, worker = NULL WHERE id = {} AND state NOT IN ('succeeded', 'failed', 'cancelled')",
                        DIALECT.placeholder(1)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(id.to_string())
                        .execute(&self.pool)
                        .await
                        .map_err(|_| storage("cancel job"))?;
                    if result.rows_affected() == 0 {
                        return match self.state_of(id).await? {
                            None => Err(JobError::UnknownJob(id)),
                            Some(_) => Err(JobError::AlreadyFinished(id)),
                        };
                    }
                    Ok(())
                }

                async fn is_cancelled(&self, id: Uuid) -> Result<bool, JobError> {
                    match self.state_of(id).await? {
                        Some(crate::JobState::Cancelled) => Ok(true),
                        Some(_) => Ok(false),
                        None => Err(JobError::UnknownJob(id)),
                    }
                }

                async fn progress(
                    &self,
                    id: Uuid,
                    percent: u8,
                    message: Option<&str>,
                ) -> Result<(), JobError> {
                    let sql = format!(
                        "UPDATE axvora_jobs SET progress = {}, progress_message = {} WHERE id = {} AND state = 'running'",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(i64::from(percent.min(100)))
                        .bind(message)
                        .bind(id.to_string())
                        .execute(&self.pool)
                        .await
                        .map_err(|_| storage("record job progress"))?;
                    if result.rows_affected() == 0 {
                        return match self.state_of(id).await? {
                            None => Err(JobError::UnknownJob(id)),
                            Some(_) => Err(JobError::NotRunning(id)),
                        };
                    }
                    Ok(())
                }
            }

            #[async_trait]
            impl TenantJobQueue for Store {
                async fn enqueue_for_tenant(
                    &self,
                    tenant: &TenantId,
                    mut job: Job,
                ) -> Result<(), JobError> {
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
                    let lease_millis =
                        i64::try_from(lease.as_millis()).map_err(|_| JobError::InvalidLease)?;
                    let lease_until = now
                        .saturating_add(jiff::SignedDuration::from_millis(lease_millis))
                        .unwrap_or(Timestamp::MAX);
                    let mut transaction =
                        self.pool.begin().await.map_err(|_| storage("begin tenant job claim"))?;
                    let select = format!(
                        "SELECT id FROM axvora_jobs WHERE tenant_id = {} AND ((state = 'pending' AND (scheduled_for IS NULL OR scheduled_for <= {})) OR (state = 'running' AND lease_until IS NOT NULL AND lease_until <= {})) ORDER BY created_at LIMIT {} {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3),
                        DIALECT.placeholder(4),
                        DIALECT.claim_lock()
                    );
                    let ids: Vec<String> = sqlx::query_scalar(AssertSqlSafe(select))
                        .bind(tenant.as_str())
                        .bind(millis(now))
                        .bind(millis(now))
                        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
                        .fetch_all(&mut *transaction)
                        .await
                        .map_err(|_| storage("select tenant jobs"))?;
                    let mut claimed = Vec::with_capacity(ids.len());
                    for id in ids {
                        let update = format!(
                            "UPDATE axvora_jobs SET state = 'running', attempts = attempts + 1, lease_until = {}, worker = {} WHERE id = {} AND tenant_id = {}",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2),
                            DIALECT.placeholder(3),
                            DIALECT.placeholder(4)
                        );
                        sqlx::query(AssertSqlSafe(update))
                            .bind(millis(lease_until))
                            .bind(worker)
                            .bind(&id)
                            .bind(tenant.as_str())
                            .execute(&mut *transaction)
                            .await
                            .map_err(|_| storage("claim tenant job"))?;
                        let select_one = format!(
                            "SELECT {COLUMNS} FROM axvora_jobs WHERE id = {} AND tenant_id = {}",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2)
                        );
                        let row = sqlx::query(AssertSqlSafe(select_one))
                            .bind(&id)
                            .bind(tenant.as_str())
                            .fetch_one(&mut *transaction)
                            .await
                            .map_err(|_| storage("read claimed tenant job"))?;
                        claimed.push(Self::job_from_row(&row)?);
                    }
                    transaction
                        .commit()
                        .await
                        .map_err(|_| storage("commit tenant job claim"))?;
                    Ok(claimed)
                }

                async fn get_for_tenant(
                    &self,
                    tenant: &TenantId,
                    id: Uuid,
                ) -> Result<Option<Job>, JobError> {
                    let sql = format!(
                        "SELECT {COLUMNS} FROM axvora_jobs WHERE tenant_id = {} AND id = {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2)
                    );
                    let row = sqlx::query(AssertSqlSafe(sql))
                        .bind(tenant.as_str())
                        .bind(id.to_string())
                        .fetch_optional(&self.pool)
                        .await
                        .map_err(|_| storage("read tenant job"))?;
                    row.as_ref().map(Self::job_from_row).transpose()
                }

                async fn complete_for_tenant(
                    &self,
                    tenant: &TenantId,
                    id: Uuid,
                ) -> Result<(), JobError> {
                    let sql = format!(
                        "UPDATE axvora_jobs SET state = 'succeeded', lease_until = NULL, worker = NULL, progress = 100 WHERE id = {} AND tenant_id = {} AND state = 'running'",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(id.to_string())
                        .bind(tenant.as_str())
                        .execute(&self.pool)
                        .await
                        .map_err(|_| storage("complete tenant job"))?;
                    if result.rows_affected() == 0 {
                        return match self.tenant_state_of(tenant, id).await? {
                            None => Err(JobError::UnknownJob(id)),
                            Some(state) if state.is_terminal() => {
                                Err(JobError::AlreadyFinished(id))
                            }
                            Some(_) => Err(JobError::NotRunning(id)),
                        };
                    }
                    Ok(())
                }

                async fn fail_for_tenant(
                    &self,
                    tenant: &TenantId,
                    id: Uuid,
                    error: String,
                ) -> Result<(), JobError> {
                    let mut transaction = self
                        .pool
                        .begin()
                        .await
                        .map_err(|_| storage("begin tenant job failure"))?;
                    let select = format!(
                        "SELECT attempts, max_attempts FROM axvora_jobs WHERE id = {} AND tenant_id = {} AND state = 'running'",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2)
                    );
                    let record = sqlx::query(AssertSqlSafe(select))
                        .bind(id.to_string())
                        .bind(tenant.as_str())
                        .fetch_optional(&mut *transaction)
                        .await
                        .map_err(|_| storage("read failed tenant job"))?;
                    let Some(record) = record else {
                        transaction
                            .rollback()
                            .await
                            .map_err(|_| storage("rollback tenant job failure"))?;
                        return match self.tenant_state_of(tenant, id).await? {
                            None => Err(JobError::UnknownJob(id)),
                            Some(state) if state.is_terminal() => {
                                Err(JobError::AlreadyFinished(id))
                            }
                            Some(_) => Err(JobError::NotRunning(id)),
                        };
                    };
                    let attempts: i64 = record
                        .try_get("attempts")
                        .map_err(|_| storage("read tenant job attempts"))?;
                    let max_attempts: i64 = record
                        .try_get("max_attempts")
                        .map_err(|_| storage("read tenant job attempts"))?;
                    let rows_affected = if attempts < max_attempts {
                        let next = Timestamp::now()
                            .saturating_add(RetryPolicy::default().delay(
                                u32::try_from(attempts).unwrap_or(u32::MAX),
                            ))
                            .unwrap_or(Timestamp::MAX);
                        let update = format!(
                            "UPDATE axvora_jobs SET state = 'pending', scheduled_for = {}, lease_until = NULL, worker = NULL, last_error = {} WHERE id = {} AND tenant_id = {} AND state = 'running'",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2),
                            DIALECT.placeholder(3),
                            DIALECT.placeholder(4)
                        );
                        let result = sqlx::query(AssertSqlSafe(update))
                            .bind(millis(next))
                            .bind(&error)
                            .bind(id.to_string())
                            .bind(tenant.as_str())
                            .execute(&mut *transaction)
                            .await
                            .map_err(|_| storage("reschedule tenant job"))?;
                        result.rows_affected()
                    } else {
                        let update = format!(
                            "UPDATE axvora_jobs SET state = 'failed', lease_until = NULL, worker = NULL, last_error = {} WHERE id = {} AND tenant_id = {} AND state = 'running'",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2),
                            DIALECT.placeholder(3)
                        );
                        let result = sqlx::query(AssertSqlSafe(update))
                            .bind(&error)
                            .bind(id.to_string())
                            .bind(tenant.as_str())
                            .execute(&mut *transaction)
                            .await
                            .map_err(|_| storage("fail tenant job"))?;
                        result.rows_affected()
                    };
                    if rows_affected == 0 {
                        transaction
                            .rollback()
                            .await
                            .map_err(|_| storage("rollback tenant job failure"))?;
                        return match self.tenant_state_of(tenant, id).await? {
                            None => Err(JobError::UnknownJob(id)),
                            Some(state) if state.is_terminal() => {
                                Err(JobError::AlreadyFinished(id))
                            }
                            Some(_) => Err(JobError::NotRunning(id)),
                        };
                    }
                    transaction
                        .commit()
                        .await
                        .map_err(|_| storage("commit tenant job failure"))
                }

                async fn cancel_for_tenant(
                    &self,
                    tenant: &TenantId,
                    id: Uuid,
                ) -> Result<(), JobError> {
                    let sql = format!(
                        "UPDATE axvora_jobs SET state = 'cancelled', lease_until = NULL, worker = NULL WHERE id = {} AND tenant_id = {} AND state NOT IN ('succeeded', 'failed', 'cancelled')",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(id.to_string())
                        .bind(tenant.as_str())
                        .execute(&self.pool)
                        .await
                        .map_err(|_| storage("cancel tenant job"))?;
                    if result.rows_affected() == 0 {
                        return match self.tenant_state_of(tenant, id).await? {
                            None => Err(JobError::UnknownJob(id)),
                            Some(_) => Err(JobError::AlreadyFinished(id)),
                        };
                    }
                    Ok(())
                }

                async fn progress_for_tenant(
                    &self,
                    tenant: &TenantId,
                    id: Uuid,
                    percent: u8,
                    message: Option<&str>,
                ) -> Result<(), JobError> {
                    let sql = format!(
                        "UPDATE axvora_jobs SET progress = {}, progress_message = {} WHERE id = {} AND tenant_id = {} AND state = 'running'",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3),
                        DIALECT.placeholder(4)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(i64::from(percent.min(100)))
                        .bind(message)
                        .bind(id.to_string())
                        .bind(tenant.as_str())
                        .execute(&self.pool)
                        .await
                        .map_err(|_| storage("record tenant job progress"))?;
                    if result.rows_affected() == 0 {
                        return match self.tenant_state_of(tenant, id).await? {
                            None => Err(JobError::UnknownJob(id)),
                            Some(_) => Err(JobError::NotRunning(id)),
                        };
                    }
                    Ok(())
                }
            }
        }
    };
}

sql_job_queue!(
    feature = "sqlite",
    module = sqlite,
    dialect = SqlDialect::Sqlite,
    pool = sqlx::SqlitePool,
    row = sqlx::sqlite::SqliteRow
);
sql_job_queue!(
    feature = "postgres",
    module = postgres,
    dialect = SqlDialect::Postgres,
    pool = sqlx::PgPool,
    row = sqlx::postgres::PgRow
);
sql_job_queue!(
    feature = "mysql",
    module = mysql,
    dialect = SqlDialect::MySql,
    pool = sqlx::MySqlPool,
    row = sqlx::mysql::MySqlRow
);

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::sqlite::Store;
    use crate::{Job, JobError, JobQueue, JobState, TenantJobQueue};
    use axvora_tenancy::TenantId;
    use std::time::Duration;

    async fn store() -> Store {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let store = Store::new(pool);
        store
            .install()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        store
    }

    #[tokio::test]
    async fn claim_lease_and_complete_round_trip() {
        let store = store().await;
        let job = Job::new("send-receipt", serde_json::json!({"order": 7}));
        let id = job.id;
        store
            .enqueue(job)
            .await
            .unwrap_or_else(|error| panic!("{error}"));

        let claimed = store
            .claim("worker-1", 10, Duration::from_secs(60))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].state, JobState::Running);
        assert_eq!(claimed[0].attempts, 1);

        assert!(
            store
                .claim("worker-2", 10, Duration::from_secs(60))
                .await
                .unwrap_or_else(|error| panic!("{error}"))
                .is_empty(),
            "a live lease must hide the job from other workers"
        );

        store
            .progress(id, 42, Some("halfway"))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        store
            .complete(id)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            store.state_of(id).await.unwrap_or_default(),
            Some(JobState::Succeeded)
        );
    }

    #[tokio::test]
    async fn expired_leases_are_reclaimed_and_retried() {
        let store = store().await;
        let job = Job::new("flaky", serde_json::json!({})).with_max_attempts(1);
        let id = job.id;
        store
            .enqueue(job)
            .await
            .unwrap_or_else(|error| panic!("{error}"));

        let first = store
            .claim("worker-1", 1, Duration::ZERO)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(first.len(), 1);
        tokio::time::sleep(Duration::from_millis(5)).await;
        let second = store
            .claim("worker-2", 1, Duration::from_secs(60))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(second.len(), 1, "an expired lease must be reclaimable");
        assert_eq!(second[0].attempts, 2);

        store
            .fail(id, "boom")
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            store.state_of(id).await.unwrap_or_default(),
            Some(JobState::Failed)
        );
    }

    #[tokio::test]
    async fn scheduled_jobs_wait_until_due() {
        let store = store().await;
        let later = jiff::Timestamp::now()
            .saturating_add(jiff::SignedDuration::from_secs(60))
            .unwrap_or(jiff::Timestamp::MAX);
        store
            .enqueue(Job::new("later", serde_json::json!({})).scheduled_at(later))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(
            store
                .claim("worker", 10, Duration::from_secs(60))
                .await
                .unwrap_or_else(|error| panic!("{error}"))
                .is_empty()
        );
    }

    #[tokio::test]
    async fn cancellation_is_terminal_and_progress_requires_running() {
        let store = store().await;
        let job = Job::new("manual", serde_json::json!({}));
        let id = job.id;
        store
            .enqueue(job)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(matches!(
            store.progress(id, 10, None).await,
            Err(JobError::NotRunning(_))
        ));
        store
            .cancel(id)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(matches!(
            store.cancel(id).await,
            Err(JobError::AlreadyFinished(_))
        ));
        assert_eq!(
            store.state_of(id).await.unwrap_or_default(),
            Some(JobState::Cancelled)
        );
    }

    #[tokio::test]
    async fn tenant_scoped_sql_jobs_survive_reopen_and_reject_cross_tenant_access() {
        let dir = tempfile::tempdir().unwrap_or_else(|error| panic!("{error}"));
        let path = dir.path().join("jobs.sqlite3");
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true),
            )
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let store = Store::new(pool);
        store
            .install()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let acme = TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
        let globex = TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
        let acme_job = Job::new("report", serde_json::json!({"value": "acme"}));
        let globex_job = Job::new("report", serde_json::json!({"value": "globex"}));
        let acme_id = acme_job.id;
        let globex_id = globex_job.id;
        store
            .enqueue_for_tenant(&acme, acme_job)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        store
            .enqueue_for_tenant(&globex, globex_job)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            store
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
            store
                .get_for_tenant(&acme, globex_id)
                .await
                .unwrap_or_default()
                .is_none()
        );
        assert!(matches!(
            store.complete_for_tenant(&acme, globex_id).await,
            Err(JobError::UnknownJob(_))
        ));
        assert!(matches!(
            store
                .fail_for_tenant(&acme, globex_id, "forbidden".to_owned())
                .await,
            Err(JobError::UnknownJob(_))
        ));
        assert!(matches!(
            store.progress_for_tenant(&acme, globex_id, 50, None).await,
            Err(JobError::UnknownJob(_))
        ));
        let claimed = store
            .claim_for_tenant(&acme, "worker", 10, Duration::from_secs(60))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, acme_id);
        assert!(matches!(
            store.cancel_for_tenant(&acme, globex_id).await,
            Err(JobError::UnknownJob(_))
        ));
        store
            .complete_for_tenant(&acme, acme_id)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        store
            .cancel_for_tenant(&globex, globex_id)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let retry_job = Job::new("retry", serde_json::json!({})).with_max_attempts(1);
        let retry_id = retry_job.id;
        store
            .enqueue_for_tenant(&acme, retry_job)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let retry_claim = store
            .claim_for_tenant(&acme, "worker", 10, Duration::from_secs(60))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(retry_claim.len(), 1);
        store
            .progress_for_tenant(&acme, retry_id, 42, Some("working"))
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        store
            .fail_for_tenant(&acme, retry_id, "expected failure".to_owned())
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        store.pool().close().await;

        let reopened_pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(false),
            )
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let reopened = Store::new(reopened_pool);
        reopened
            .install()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            reopened
                .get_for_tenant(&acme, acme_id)
                .await
                .unwrap_or_default()
                .map(|job| job.state),
            Some(JobState::Succeeded)
        );
        assert_eq!(
            reopened
                .get_for_tenant(&globex, globex_id)
                .await
                .unwrap_or_default()
                .map(|job| job.state),
            Some(JobState::Cancelled)
        );
        assert_eq!(
            reopened
                .get_for_tenant(&acme, retry_id)
                .await
                .unwrap_or_default()
                .map(|job| job.state),
            Some(JobState::Failed)
        );
    }

    #[tokio::test]
    async fn install_adds_nullable_tenant_column_to_existing_job_tables() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        sqlx::query(
            "CREATE TABLE axvora_jobs (id VARCHAR(36) PRIMARY KEY, kind VARCHAR(255) NOT NULL, payload TEXT NOT NULL, state VARCHAR(16) NOT NULL, attempts BIGINT NOT NULL, max_attempts BIGINT NOT NULL, created_at BIGINT NOT NULL, scheduled_for BIGINT, lease_until BIGINT, last_error TEXT, worker VARCHAR(255), progress BIGINT NOT NULL DEFAULT 0, progress_message TEXT)",
        )
        .execute(&pool)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        let store = Store::new(pool);
        store
            .install()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let tenant = TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
        let job = Job::new("report", serde_json::json!({}));
        let id = job.id;
        store
            .enqueue_for_tenant(&tenant, job)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            store
                .get_for_tenant(&tenant, id)
                .await
                .unwrap_or_default()
                .map(|job| job.tenant_id),
            Some(Some(tenant))
        );
    }
}
