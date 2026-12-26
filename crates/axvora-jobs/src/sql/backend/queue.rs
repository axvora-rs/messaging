macro_rules! queue_impl {
    () => {            #[async_trait]
            impl JobQueue for Store {
                async fn enqueue(&self, job: Job) -> Result<(), JobError> {
                    validate_unique_key(&job)?;
                    validate_trace_context(&job)?;
                    self.validate_dependency(&job).await?;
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
                                    .fetch_one(&self.pool)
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
                                    .fetch_one(&self.pool)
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
                        .execute(&self.pool)
                        .await;
                    match inserted {
                        Ok(_) => Ok(()),
                        Err(source) => Err(self.classify_insert_error(source, job_id).await),
                    }
                }

                async fn claim(
                    &self,
                    worker: &str,
                    limit: usize,
                    lease: Duration,
                ) -> Result<Vec<Job>, JobError> {
                    let lease_millis =
                        i64::try_from(lease.as_millis()).map_err(|_| JobError::InvalidLease)?;
                    if lease_millis == 0 {
                        return Err(JobError::InvalidLease);
                    }
                    let now = Timestamp::now();
                    let lease_until = now
                        .saturating_add(jiff::SignedDuration::from_millis(lease_millis))
                        .unwrap_or(Timestamp::MAX);
                    let mut transaction =
                        self.pool.begin().await.map_err(|source| storage(source, "begin job claim"))?;
                    let exhaust = format!(
                        "UPDATE axvora_jobs SET state = 'failed', lease_until = NULL, worker = NULL, last_error = 'maximum attempts exhausted after lease expiry' WHERE attempts >= max_attempts AND (state = 'pending' OR (state = 'running' AND lease_until IS NOT NULL AND lease_until <= {}))",
                        DIALECT.placeholder(1)
                    );
                    sqlx::query(AssertSqlSafe(exhaust))
                        .bind(millis(now))
                        .execute(&mut *transaction)
                        .await
                        .map_err(|source| storage(source, "fail exhausted jobs"))?;
                    let select = format!(
                        "SELECT id FROM axvora_jobs WHERE attempts < max_attempts AND (depends_on IS NULL OR EXISTS (SELECT 1 FROM axvora_jobs parent WHERE parent.id = axvora_jobs.depends_on AND parent.state = 'succeeded' AND parent.tenant_id {} axvora_jobs.tenant_id)) AND ((state = 'pending' AND (scheduled_for IS NULL OR scheduled_for <= {})) OR (state = 'running' AND lease_until IS NOT NULL AND lease_until <= {})) ORDER BY priority DESC, created_at ASC, id ASC LIMIT {} {}",
                        DIALECT.tenant_equality(),
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3),
                        DIALECT.claim_lock()
                    );
                    let limit = bindable_claim_limit(limit)?;
                    let ids: Vec<String> = sqlx::query_scalar(AssertSqlSafe(select))
                        .bind(millis(now))
                        .bind(millis(now))
                        .bind(limit)
                        .fetch_all(&mut *transaction)
                        .await
                        .map_err(|source| storage(source, "select due jobs"))?;
                    let mut claimed = Vec::with_capacity(ids.len());
                    for id in ids {
                        let update = format!(
                            "UPDATE axvora_jobs SET state = 'running', attempts = attempts + 1, lease_until = {}, worker = {} WHERE id = {} AND attempts < max_attempts",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2),
                            DIALECT.placeholder(3)
                        );
                        let updated = sqlx::query(AssertSqlSafe(update))
                            .bind(millis(lease_until))
                            .bind(worker)
                            .bind(&id)
                            .execute(&mut *transaction)
                            .await
                            .map_err(|source| storage(source, "claim job"))?;
                        if updated.rows_affected() != 1 {
                            continue;
                        }
                        let select_one = format!(
                            "SELECT {COLUMNS} FROM axvora_jobs WHERE id = {}",
                            DIALECT.placeholder(1)
                        );
                        let row = sqlx::query(AssertSqlSafe(select_one))
                            .bind(&id)
                            .fetch_one(&mut *transaction)
                            .await
                            .map_err(|source| storage(source, "read claimed job"))?;
                        claimed.push(Self::job_from_row(&row)?);
                    }
                    transaction
                        .commit()
                        .await
                        .map_err(|source| storage(source, "commit job claim"))?;
                    // Dependents of jobs exhausted by the claim sweep (or of
                    // earlier terminal failures) are cancelled, never run.
                    self.cancel_blocked_dependents(None).await?;
                    Ok(claimed)
                }

                async fn complete(&self, id: Uuid) -> Result<(), JobError> {
                    self.complete_claim(&self.initial_claim(id).await?).await
                }
                async fn fail(&self, id: Uuid, error: impl Into<String> + Send) -> Result<(), JobError> {
                    self.fail_claim(&self.initial_claim(id).await?, error).await
                }

                async fn complete_claim(&self, claimed: &Job) -> Result<(), JobError> {
                    if claimed.state != JobState::Running {
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    let sql = format!(
                        "UPDATE axvora_jobs SET state = 'succeeded', lease_until = NULL, worker = NULL, progress = 100 WHERE id = {} AND state = 'running' AND attempts = {} AND lease_until = {} AND lease_until > {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3),
                        DIALECT.placeholder(4)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(claimed.id.to_string())
                        .bind(i64::from(claimed.attempts))
                        .bind(claimed.lease_until.map(millis))
                        .bind(millis(Timestamp::now()))
                        .execute(&self.pool)
                        .await
                        .map_err(|source| storage(source, "complete job"))?;
                    if result.rows_affected() == 0 {
                        self.check_claim(claimed).await?;
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    Ok(())
                }

                async fn fail_claim(
                    &self,
                    claimed: &Job,
                    error: impl Into<String> + Send,
                ) -> Result<(), JobError> {
                    if claimed.state != JobState::Running {
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    let error = error.into();
                    let mut transaction =
                        self.pool.begin().await.map_err(|source| storage(source, "begin job failure"))?;
                    let select = format!(
                        "SELECT attempts, max_attempts, lease_until FROM axvora_jobs WHERE id = {} AND state = 'running'",
                        DIALECT.placeholder(1)
                    );
                    let record = sqlx::query(AssertSqlSafe(select))
                        .bind(claimed.id.to_string())
                        .fetch_optional(&mut *transaction)
                        .await
                        .map_err(|source| storage(source, "read failed job"))?;
                    let Some(record) = record else {
                        transaction
                            .rollback()
                            .await
                            .map_err(|source| storage(source, "rollback job failure"))?;
                        self.check_claim(claimed).await?;
                        return Err(JobError::LeaseLost(claimed.id));
                    };
                    let attempts: i64 = record
                        .try_get("attempts")
                        .map_err(|source| storage(source, "read job attempts"))?;
                    let max_attempts: i64 = record
                        .try_get("max_attempts")
                        .map_err(|source| storage(source, "read job attempts"))?;
                    let lease_until: Option<i64> = record
                        .try_get("lease_until")
                        .map_err(|source| storage(source, "read job lease expiry"))?;
                    if u32::try_from(attempts).ok() != Some(claimed.attempts)
                        || lease_until != claimed.lease_until.map(millis)
                        || lease_until.is_none_or(|until| until <= millis(Timestamp::now()))
                    {
                        transaction
                            .rollback()
                            .await
                            .map_err(|source| storage(source, "rollback stale job failure"))?;
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    let terminal = attempts >= max_attempts;
                    let now = millis(Timestamp::now());
                    let rows_affected = if attempts < max_attempts {
                        let delay = RetryPolicy::default()
                            .delay(u32::try_from(attempts).unwrap_or(u32::MAX));
                        let next = Timestamp::now()
                            .saturating_add(delay)
                            .unwrap_or(Timestamp::MAX);
                        let update = format!(
                            "UPDATE axvora_jobs SET state = 'pending', scheduled_for = {}, lease_until = NULL, worker = NULL, last_error = {} WHERE id = {} AND state = 'running' AND attempts = {} AND lease_until = {} AND lease_until > {}",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2),
                            DIALECT.placeholder(3),
                            DIALECT.placeholder(4),
                            DIALECT.placeholder(5),
                            DIALECT.placeholder(6)
                        );
                        let result = sqlx::query(AssertSqlSafe(update))
                            .bind(millis(next))
                            .bind(&error)
                            .bind(claimed.id.to_string())
                            .bind(i64::from(claimed.attempts))
                            .bind(claimed.lease_until.map(millis))
                            .bind(now)
                            .execute(&mut *transaction)
                            .await
                            .map_err(|source| storage(source, "reschedule job"))?;
                        result.rows_affected()
                    } else {
                        let update = format!(
                            "UPDATE axvora_jobs SET state = 'failed', lease_until = NULL, worker = NULL, last_error = {} WHERE id = {} AND state = 'running' AND attempts = {} AND lease_until = {} AND lease_until > {}",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2),
                            DIALECT.placeholder(3),
                            DIALECT.placeholder(4),
                            DIALECT.placeholder(5)
                        );
                        let result = sqlx::query(AssertSqlSafe(update))
                            .bind(&error)
                            .bind(claimed.id.to_string())
                            .bind(i64::from(claimed.attempts))
                            .bind(claimed.lease_until.map(millis))
                            .bind(now)
                            .execute(&mut *transaction)
                            .await
                            .map_err(|source| storage(source, "fail job"))?;
                        result.rows_affected()
                    };
                    if rows_affected == 0 {
                        transaction
                            .rollback()
                            .await
                            .map_err(|source| storage(source, "rollback stale job failure"))?;
                        self.check_claim(claimed).await?;
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    transaction
                        .commit()
                        .await
                        .map_err(|source| storage(source, "commit job failure"))?;
                    if terminal {
                        self.cancel_blocked_dependents(None).await?;
                    }
                    Ok(())
                }

                async fn cancel_claim(&self, claimed: &Job) -> Result<(), JobError> {
                    if claimed.state != JobState::Running {
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    let sql = format!(
                        "UPDATE axvora_jobs SET state = 'cancelled', lease_until = NULL, worker = NULL WHERE id = {} AND state = 'running' AND attempts = {} AND lease_until = {} AND lease_until > {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3),
                        DIALECT.placeholder(4)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(claimed.id.to_string())
                        .bind(i64::from(claimed.attempts))
                        .bind(claimed.lease_until.map(millis))
                        .bind(millis(Timestamp::now()))
                        .execute(&self.pool)
                        .await
                        .map_err(|source| storage(source, "cancel claimed job"))?;
                    if result.rows_affected() == 0 {
                        self.check_claim(claimed).await?;
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    self.cancel_blocked_dependents(None).await?;
                    Ok(())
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
                        .map_err(|source| storage(source, "cancel job"))?;
                    if result.rows_affected() == 0 {
                        return match self.state_of(id).await? {
                            None => Err(JobError::UnknownJob(id)),
                            Some(_) => Err(JobError::AlreadyFinished(id)),
                        };
                    }
                    self.cancel_blocked_dependents(None).await?;
                    Ok(())
                }

                async fn batch_status(
                    &self,
                    batch_id: Uuid,
                ) -> Result<Option<crate::JobBatchStatus>, JobError> {
                    Self::batch_status_in(&self.pool, None, batch_id).await
                }

                async fn failed_jobs(&self, limit: usize) -> Result<Vec<Job>, JobError> {
                    Self::failed_listing(&self.pool, None, limit).await
                }

                async fn replay_failed(&self, id: Uuid) -> Result<bool, JobError> {
                    self.replay_failed_in(None, id).await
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
                        .map_err(|source| storage(source, "record job progress"))?;
                    if result.rows_affected() == 0 {
                        return match self.state_of(id).await? {
                            None => Err(JobError::UnknownJob(id)),
                            Some(_) => Err(JobError::NotRunning(id)),
                        };
                    }
                    Ok(())
                }

                async fn progress_claim(
                    &self,
                    claimed: &Job,
                    percent: u8,
                    message: Option<&str>,
                ) -> Result<(), JobError> {
                    if claimed.state != JobState::Running {
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    let now = millis(Timestamp::now());
                    let sql = format!(
                        "UPDATE axvora_jobs SET progress = {}, progress_message = {} WHERE id = {} AND state = 'running' AND attempts = {} AND lease_until = {} AND lease_until > {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3),
                        DIALECT.placeholder(4),
                        DIALECT.placeholder(5),
                        DIALECT.placeholder(6)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(i64::from(percent.min(100)))
                        .bind(message)
                        .bind(claimed.id.to_string())
                        .bind(i64::from(claimed.attempts))
                        .bind(claimed.lease_until.map(millis))
                        .bind(now)
                        .execute(&self.pool)
                        .await
                        .map_err(|source| storage(source, "record claimed job progress"))?;
                    if result.rows_affected() == 0 {
                        self.check_claim(claimed).await?;
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    Ok(())
                }
            }
    };
}
pub(crate) use queue_impl;
