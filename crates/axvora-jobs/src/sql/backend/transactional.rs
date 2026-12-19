macro_rules! transactional_methods {
    ($database:ty) => {
                /// Transactional dispatch: the job becomes visible only when
                /// the caller's transaction commits, so dispatching after a
                /// business write in the same transaction cannot lose the job
                /// to a rollback (Laravel `dispatchAfterCommit` semantics).
                pub async fn enqueue_in(
                    &self,
                    transaction: &mut Transaction<'_, $database>,
                    job: Job,
                ) -> Result<(), JobError> {
                    self.insert_job(transaction, job).await
                }

                /// Transactional dispatch stamped with the authorized tenant.
                pub async fn enqueue_in_for_tenant(
                    &self,
                    transaction: &mut Transaction<'_, $database>,
                    tenant: &TenantId,
                    mut job: Job,
                ) -> Result<(), JobError> {
                    if job.tenant_id.as_ref().is_some_and(|owner| owner != tenant) {
                        return Err(JobError::TenantMismatch);
                    }
                    job.tenant_id = Some(tenant.clone());
                    self.insert_job(transaction, job).await
                }

                async fn insert_job(
                    &self,
                    transaction: &mut Transaction<'_, $database>,
                    job: Job,
                ) -> Result<(), JobError> {
                    validate_unique_key(&job)?;
                    validate_trace_context(&job)?;
                    self.validate_dependency_in_tx(transaction, &job).await?;
                    if let Some(key) = &job.unique_key {
                        let exists: bool = match &job.tenant_id {
                            Some(tenant) => {
                                let sql = format!(
                                    "SELECT EXISTS (SELECT 1 FROM axvora_jobs WHERE tenant_id = {} AND unique_key = {} AND state NOT IN ('succeeded', 'failed', 'cancelled'))",
                                    DIALECT.placeholder(1),
                                    DIALECT.placeholder(2)
                                );
                                sqlx::query_scalar(AssertSqlSafe(sql))
                                    .bind(tenant.as_str())
                                    .bind(key)
                                    .fetch_one(&mut **transaction)
                                    .await
                                    .map_err(|source| storage(source, "check unique job"))?
                            }
                            None => {
                                let sql = format!(
                                    "SELECT EXISTS (SELECT 1 FROM axvora_jobs WHERE tenant_id IS NULL AND unique_key = {} AND state NOT IN ('succeeded', 'failed', 'cancelled'))",
                                    DIALECT.placeholder(1)
                                );
                                sqlx::query_scalar(AssertSqlSafe(sql))
                                    .bind(key)
                                    .fetch_one(&mut **transaction)
                                    .await
                                    .map_err(|source| storage(source, "check unique job"))?
                            }
                        };
                        if exists {
                            return Err(JobError::DuplicateUniqueJob);
                        }
                    }
                    let job_id = job.id;
                    let sql = format!(
                        "INSERT INTO axvora_jobs (id, kind, payload, state, attempts, max_attempts, created_at, scheduled_for, lease_until, last_error, priority, unique_key, progress, progress_message, tenant_id, batch_id, depends_on, traceparent, tracestate) VALUES ({})",
                        DIALECT.placeholders(1, 19)
                    );
                    let inserted = sqlx::query(AssertSqlSafe(sql))
                        .bind(job.id.to_string())
                        .bind(job.kind)
                        .bind(
                            serde_json::to_string(&job.payload)
                                .map_err(|source| storage(source, "encode job payload"))?,
                        )
                        .bind(state_text(job.state))
                        .bind(i64::from(job.attempts))
                        .bind(i64::from(job.max_attempts))
                        .bind(millis(job.created_at))
                        .bind(job.scheduled_for.map(millis))
                        .bind(job.lease_until.map(millis))
                        .bind(job.last_error)
                        .bind(i64::from(job.priority))
                        .bind(job.unique_key)
                        .bind(i64::from(job.progress))
                        .bind(job.progress_message)
                        .bind(job.tenant_id.map(|tenant| tenant.to_string()))
                        .bind(job.batch_id.map(|batch_id| batch_id.to_string()))
                        .bind(job.depends_on.map(|parent| parent.to_string()))
                        .bind(job.traceparent)
                        .bind(job.tracestate)
                        .execute(&mut **transaction)
                        .await;
                    match inserted {
                        Ok(_) => Ok(()),
                        Err(source) => {
                            Err(self.classify_tx_insert_error(transaction, source, job_id).await)
                        }
                    }
                }

                /// Unique-index violations from a concurrent enqueue map to
                /// `DuplicateUniqueJob`; a primary-key collision (probed on
                /// the same transaction) maps to `DuplicateJob`.
                async fn classify_tx_insert_error(
                    &self,
                    transaction: &mut Transaction<'_, $database>,
                    source: sqlx::Error,
                    id: Uuid,
                ) -> JobError {
                    let unique = source
                        .as_database_error()
                        .is_some_and(|error| error.is_unique_violation());
                    if !unique {
                        return storage(source, "enqueue job");
                    }
                    let sql = format!(
                        "SELECT 1 FROM axvora_jobs WHERE id = {} LIMIT 1",
                        DIALECT.placeholder(1)
                    );
                    match sqlx::query_scalar::<_, i32>(AssertSqlSafe(sql))
                        .bind(id.to_string())
                        .fetch_optional(&mut **transaction)
                        .await
                    {
                        Ok(Some(_)) => JobError::DuplicateJob(id),
                        Ok(None) => JobError::DuplicateUniqueJob,
                        Err(_) => JobError::DuplicateUniqueJob,
                    }
                }

                async fn validate_dependency_in_tx(
                    &self,
                    transaction: &mut Transaction<'_, $database>,
                    job: &Job,
                ) -> Result<(), JobError> {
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
                            .fetch_optional(&mut **transaction)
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
    };
}
pub(crate) use transactional_methods;
