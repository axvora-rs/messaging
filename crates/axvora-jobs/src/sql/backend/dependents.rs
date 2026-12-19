macro_rules! dependent_methods {
    ($pool:ty, $row:ty) => {
/// Cancels pending dependents whose same-tenant parent failed
                /// terminally or was cancelled, transitively, in bounded
                /// batches. Ids are materialized in Rust so the update never
                /// references its own target table in a subquery (MySQL).
                async fn cancel_blocked_dependents(
                    &self,
                    tenant: Option<&TenantId>,
                ) -> Result<(), JobError> {
                    for batch in 0..=100 {
                        let (select_sql, tenant_prefix) = match tenant {
                            Some(_) => (
                                format!(
                                    "SELECT child.id FROM axvora_jobs child INNER JOIN axvora_jobs parent ON parent.id = child.depends_on WHERE child.state = 'pending' AND child.tenant_id = {} AND parent.tenant_id = child.tenant_id AND parent.state IN ('failed', 'cancelled') LIMIT 100",
                                    DIALECT.placeholder(1)
                                ),
                                true,
                            ),
                            None => (
                                format!(
                                    "SELECT child.id FROM axvora_jobs child INNER JOIN axvora_jobs parent ON parent.id = child.depends_on WHERE child.state = 'pending' AND parent.tenant_id {} child.tenant_id AND parent.state IN ('failed', 'cancelled') LIMIT 100",
                                    DIALECT.tenant_equality()
                                ),
                                false,
                            ),
                        };
                        let mut query = sqlx::query_scalar(AssertSqlSafe(select_sql));
                        if tenant_prefix {
                            query = query.bind(tenant.map_or("", |owner| owner.as_str()));
                        }
                        let ids: Vec<String> =
                            query.fetch_all(&self.pool).await.map_err(|source| {
                                storage(source, "select blocked dependent jobs")
                            })?;
                        if ids.is_empty() {
                            return Ok(());
                        }
                        if batch == 100 {
                            return Err(JobError::DependencyCleanupLimit);
                        }
                        let update = format!(
                            "UPDATE axvora_jobs SET state = 'cancelled', lease_until = NULL, worker = NULL WHERE state = 'pending' AND id IN ({})",
                            DIALECT.placeholders(1, ids.len())
                        );
                        let mut update_query = sqlx::query(AssertSqlSafe(update));
                        for id in &ids {
                            update_query = update_query.bind(id);
                        }
                        update_query
                            .execute(&self.pool)
                            .await
                            .map_err(|source| storage(source, "cancel blocked dependent jobs"))?;
                    }
                    Err(JobError::DependencyCleanupLimit)
                }

                async fn batch_status_in(
                    pool: &$pool,
                    tenant: Option<&TenantId>,
                    batch_id: Uuid,
                ) -> Result<Option<crate::JobBatchStatus>, JobError> {
                    let sql = match tenant {
                        Some(_) => format!(
                            "SELECT state, COUNT(*) AS n FROM axvora_jobs WHERE batch_id = {} AND tenant_id = {} GROUP BY state",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2)
                        ),
                        None => format!(
                            "SELECT state, COUNT(*) AS n FROM axvora_jobs WHERE batch_id = {} GROUP BY state",
                            DIALECT.placeholder(1)
                        ),
                    };
                    let mut query = sqlx::query(AssertSqlSafe(sql)).bind(batch_id.to_string());
                    if let Some(owner) = tenant {
                        query = query.bind(owner.as_str());
                    }
                    let rows = query
                        .fetch_all(pool)
                        .await
                        .map_err(|source| storage(source, "read job batch status"))?;
                    if rows.is_empty() {
                        return Ok(None);
                    }
                    let mut status = crate::JobBatchStatus::default();
                    for row in &rows {
                        let state: String = row
                            .try_get("state")
                            .map_err(|source| storage(source, "read job batch state"))?;
                        let count: i64 = row
                            .try_get("n")
                            .map_err(|source| storage(source, "read job batch count"))?;
                        let count = u64::try_from(count).unwrap_or(0);
                        match parse_state(&state)? {
                            JobState::Pending => status.pending += count,
                            JobState::Running => status.running += count,
                            JobState::Succeeded => status.succeeded += count,
                            JobState::Failed => status.failed += count,
                            JobState::Cancelled => status.cancelled += count,
                        }
                    }
                    Ok(Some(status))
                }

                /// Maps an insert failure: a unique-index violation means a
                /// concurrent enqueue won the active unique key (the
                /// pre-insert check alone cannot prove this under races).
                /// A primary-key collision is told apart by probing for the
                /// job id, which is dialect-proof unlike error-text matching.
                async fn classify_insert_error(
                    &self,
                    source: sqlx::Error,
                    id: Uuid,
                ) -> JobError {
                    let unique = source
                        .as_database_error()
                        .is_some_and(|error| error.is_unique_violation());
                    if !unique {
                        return storage(source, "enqueue job");
                    }
                    match self.state_of(id).await {
                        Ok(Some(_)) => JobError::DuplicateJob(id),
                        Ok(None) => JobError::DuplicateUniqueJob,
                        Err(error) => error,
                    }
                }

                /// Walks the dependency chain of `job` over the pool: rejects
                /// self-dependencies, unknown or cross-tenant parents,
                /// cycles, and chains over 1000 links.
                async fn validate_dependency(&self, job: &Job) -> Result<(), JobError> {
                    use std::collections::BTreeSet;

                    let Some(mut current) = job.depends_on else {
                        return Ok(());
                    };
                    if current == job.id {
                        return Err(JobError::InvalidJobGroup(
                            "job must not depend on itself",
                        ));
                    }
                    let expected_tenant = job.tenant_id.as_ref().map(|tenant| tenant.to_string());
                    let mut visited: BTreeSet<Uuid> = BTreeSet::new();
                    for _ in 0..1000 {
                        if !visited.insert(current) {
                            return Err(JobError::InvalidJobGroup(
                                "dependency cycle detected",
                            ));
                        }
                        let sql = format!(
                            "SELECT tenant_id, depends_on FROM axvora_jobs WHERE id = {}",
                            DIALECT.placeholder(1)
                        );
                        let row = sqlx::query(AssertSqlSafe(sql))
                            .bind(current.to_string())
                            .fetch_optional(&self.pool)
                            .await
                            .map_err(|source| storage(source, "inspect dependency parent"))?;
                        let Some(row) = row else {
                            return Err(JobError::InvalidJobGroup(
                                "dependency parent is unknown",
                            ));
                        };
                        let parent_tenant: Option<String> = row
                            .try_get("tenant_id")
                            .map_err(|source| storage(source, "read dependency parent tenant"))?;
                        if parent_tenant != expected_tenant {
                            return Err(JobError::InvalidJobGroup(
                                "dependency parent belongs to a different tenant scope",
                            ));
                        }
                        let next: Option<String> = row
                            .try_get("depends_on")
                            .map_err(|source| storage(source, "read dependency parent link"))?;
                        match next {
                            Some(next) => {
                                current = Uuid::parse_str(&next)
                                    .map_err(|source| storage(source, "parse dependency parent"))?;
                            }
                            None => return Ok(()),
                        }
                    }
                    Err(JobError::InvalidJobGroup("dependency chain is too long"))
                }

                async fn failed_listing(
                    pool: &$pool,
                    tenant: Option<&TenantId>,
                    limit: usize,
                ) -> Result<Vec<Job>, JobError> {
                    let bounded = i64::try_from(limit.min(10_000)).unwrap_or(10_000);
                    let rows = match tenant {
                        Some(owner) => {
                            let sql = format!(
                                "SELECT {COLUMNS} FROM axvora_jobs WHERE state = 'failed' AND tenant_id = {} ORDER BY created_at ASC, id ASC LIMIT {}",
                                DIALECT.placeholder(1),
                                DIALECT.placeholder(2)
                            );
                            sqlx::query(AssertSqlSafe(sql))
                                .bind(owner.as_str())
                                .bind(bounded)
                                .fetch_all(pool)
                                .await
                        }
                        None => {
                            let sql = format!(
                                "SELECT {COLUMNS} FROM axvora_jobs WHERE state = 'failed' ORDER BY created_at ASC, id ASC LIMIT {}",
                                DIALECT.placeholder(1)
                            );
                            sqlx::query(AssertSqlSafe(sql))
                                .bind(bounded)
                                .fetch_all(pool)
                                .await
                        }
                    }
                    .map_err(|source| storage(source, "list failed jobs"))?;
                    rows.iter().map(Self::job_from_row).collect()
                }

                async fn replay_failed_in(
                    &self,
                    tenant: Option<&TenantId>,
                    id: Uuid,
                ) -> Result<bool, JobError> {
                    let pool = &self.pool;
                    let updated = match tenant {
                        Some(owner) => {
                            let sql = format!(
                                "UPDATE axvora_jobs SET state = 'pending', attempts = 0, scheduled_for = NULL, lease_until = NULL, worker = NULL, last_error = NULL, progress = 0, progress_message = NULL WHERE id = {} AND tenant_id = {} AND state = 'failed'",
                                DIALECT.placeholder(1),
                                DIALECT.placeholder(2)
                            );
                            sqlx::query(AssertSqlSafe(sql))
                                .bind(id.to_string())
                                .bind(owner.as_str())
                                .execute(pool)
                                .await
                        }
                        None => {
                            let sql = format!(
                                "UPDATE axvora_jobs SET state = 'pending', attempts = 0, scheduled_for = NULL, lease_until = NULL, worker = NULL, last_error = NULL, progress = 0, progress_message = NULL WHERE id = {} AND state = 'failed'",
                                DIALECT.placeholder(1)
                            );
                            sqlx::query(AssertSqlSafe(sql))
                                .bind(id.to_string())
                                .execute(pool)
                                .await
                        }
                    };
                    match updated {
                        Ok(result) if result.rows_affected() > 0 => Ok(true),
                        Ok(_) => match tenant {
                            Some(owner) => match self.tenant_state_of(owner, id).await? {
                                None => Err(JobError::UnknownJob(id)),
                                Some(_) => Ok(false),
                            },
                            None => match self.state_of(id).await? {
                                None => Err(JobError::UnknownJob(id)),
                                Some(_) => Ok(false),
                            },
                        },
                        Err(source) => {
                            if source
                                .as_database_error()
                                .is_some_and(|error| error.is_unique_violation())
                            {
                                Err(JobError::DuplicateUniqueJob)
                            } else {
                                Err(storage(source, "replay failed job"))
                            }
                        }
                    }
                }

                fn job_from_row(row: &$row) -> Result<Job, JobError> {
                    let id: String = row.try_get("id").map_err(|source| storage(source, "read job id"))?;
                    let kind: String = row.try_get("kind").map_err(|source| storage(source, "read job kind"))?;
                    let payload: String = row
                        .try_get("payload")
                        .map_err(|source| storage(source, "read job payload"))?;
                    let state: String = row
                        .try_get("state")
                        .map_err(|source| storage(source, "read job state"))?;
                    let attempts: i64 = row
                        .try_get("attempts")
                        .map_err(|source| storage(source, "read job attempts"))?;
                    let max_attempts: i64 = row
                        .try_get("max_attempts")
                        .map_err(|source| storage(source, "read job attempts"))?;
                    let created_at: i64 = row
                        .try_get("created_at")
                        .map_err(|source| storage(source, "read job timestamp"))?;
                    let scheduled_for: Option<i64> = row
                        .try_get("scheduled_for")
                        .map_err(|source| storage(source, "read job timestamp"))?;
                    let lease_until: Option<i64> = row
                        .try_get("lease_until")
                        .map_err(|source| storage(source, "read job timestamp"))?;
                    let last_error: Option<String> = row
                        .try_get("last_error")
                        .map_err(|source| storage(source, "read job error"))?;
                    let priority: i64 = row
                        .try_get("priority")
                        .map_err(|source| storage(source, "read job priority"))?;
                    let unique_key: Option<String> = row
                        .try_get("unique_key")
                        .map_err(|source| storage(source, "read job unique key"))?;
                    let progress: i64 = row
                        .try_get("progress")
                        .map_err(|source| storage(source, "read job progress"))?;
                    let progress_message: Option<String> = row
                        .try_get("progress_message")
                        .map_err(|source| storage(source, "read job progress"))?;
                    let tenant_id: Option<String> = row
                        .try_get("tenant_id")
                        .map_err(|source| storage(source, "read job tenant"))?;
                    let batch_id: Option<String> = row
                        .try_get("batch_id")
                        .map_err(|source| storage(source, "read job batch"))?;
                    let depends_on: Option<String> = row
                        .try_get("depends_on")
                        .map_err(|source| storage(source, "read job dependency"))?;
                    let traceparent: Option<String> = row
                        .try_get("traceparent")
                        .map_err(|source| storage(source, "read job traceparent"))?;
                    let tracestate: Option<String> = row
                        .try_get("tracestate")
                        .map_err(|source| storage(source, "read job tracestate"))?;
                    Ok(Job {
                        id: Uuid::parse_str(&id).map_err(|source| storage(source, "parse job id"))?,
                        tenant_id: tenant_id
                            .map(|value| {
                                axvora_tenancy::TenantId::new(value)
                                    .map_err(|source| storage(source, "parse job tenant"))
                            })
                            .transpose()?,
                        kind,
                        payload: serde_json::from_str(&payload)
                            .map_err(|source| storage(source, "decode job payload"))?,
                        state: parse_state(&state)?,
                        attempts: u32::try_from(attempts)
                            .map_err(|source| storage(source, "read job attempts"))?,
                        max_attempts: u32::try_from(max_attempts)
                            .map_err(|source| storage(source, "read job attempts"))?,
                        created_at: timestamp(created_at, "parse job timestamp")?,
                        scheduled_for: scheduled_for
                            .map(|value| timestamp(value, "parse job timestamp"))
                            .transpose()?,
                        lease_until: lease_until
                            .map(|value| timestamp(value, "parse job timestamp"))
                            .transpose()?,
                        last_error,
                        priority: u8::try_from(priority.clamp(0, 255)).unwrap_or(255),
                        unique_key,
                        progress: u8::try_from(progress.clamp(0, 100)).unwrap_or(100),
                        progress_message,
                        batch_id: batch_id
                            .map(|value| {
                                Uuid::parse_str(&value)
                                    .map_err(|source| storage(source, "parse job batch"))
                            })
                            .transpose()?,
                        depends_on: depends_on
                            .map(|value| {
                                Uuid::parse_str(&value)
                                    .map_err(|source| storage(source, "parse job dependency"))
                            })
                            .transpose()?,
                        traceparent,
                        tracestate,
                    })
                }

    };
}
pub(crate) use dependent_methods;
