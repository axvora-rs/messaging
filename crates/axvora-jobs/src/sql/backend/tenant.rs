macro_rules! tenant_impl {
    () => {            #[async_trait]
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
                        self.pool.begin().await.map_err(|source| storage(source, "begin tenant job claim"))?;
                    let exhaust = format!(
                        "UPDATE axvora_jobs SET state = 'failed', lease_until = NULL, worker = NULL, last_error = 'maximum attempts exhausted after lease expiry' WHERE tenant_id = {} AND attempts >= max_attempts AND (state = 'pending' OR (state = 'running' AND lease_until IS NOT NULL AND lease_until <= {}))",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2)
                    );
                    sqlx::query(AssertSqlSafe(exhaust))
                        .bind(tenant.as_str())
                        .bind(millis(now))
                        .execute(&mut *transaction)
                        .await
                        .map_err(|source| storage(source, "fail exhausted tenant jobs"))?;
                    let select = format!(
                        "SELECT id FROM axvora_jobs WHERE tenant_id = {} AND attempts < max_attempts AND (depends_on IS NULL OR EXISTS (SELECT 1 FROM axvora_jobs parent WHERE parent.id = axvora_jobs.depends_on AND parent.state = 'succeeded' AND parent.tenant_id {} axvora_jobs.tenant_id)) AND ((state = 'pending' AND (scheduled_for IS NULL OR scheduled_for <= {})) OR (state = 'running' AND lease_until IS NOT NULL AND lease_until <= {})) ORDER BY priority DESC, created_at ASC, id ASC LIMIT {} {}",
                        DIALECT.placeholder(1),
                        DIALECT.tenant_equality(),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3),
                        DIALECT.placeholder(4),
                        DIALECT.claim_lock()
                    );
                    let limit = bindable_claim_limit(limit)?;
                    let ids: Vec<String> = sqlx::query_scalar(AssertSqlSafe(select))
                        .bind(tenant.as_str())
                        .bind(millis(now))
                        .bind(millis(now))
                        .bind(limit)
                        .fetch_all(&mut *transaction)
                        .await
                        .map_err(|source| storage(source, "select tenant jobs"))?;
                    let mut claimed = Vec::with_capacity(ids.len());
                    for id in ids {
                        let update = format!(
                            "UPDATE axvora_jobs SET state = 'running', attempts = attempts + 1, lease_until = {}, worker = {} WHERE id = {} AND tenant_id = {} AND attempts < max_attempts",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2),
                            DIALECT.placeholder(3),
                            DIALECT.placeholder(4)
                        );
                        let updated = sqlx::query(AssertSqlSafe(update))
                            .bind(millis(lease_until))
                            .bind(worker)
                            .bind(&id)
                            .bind(tenant.as_str())
                            .execute(&mut *transaction)
                            .await
                            .map_err(|source| storage(source, "claim tenant job"))?;
                        if updated.rows_affected() != 1 {
                            continue;
                        }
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
                            .map_err(|source| storage(source, "read claimed tenant job"))?;
                        claimed.push(Self::job_from_row(&row)?);
                    }
                    transaction
                        .commit()
                        .await
                        .map_err(|source| storage(source, "commit tenant job claim"))?;
                    self.cancel_blocked_dependents(Some(tenant)).await?;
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
                        .map_err(|source| storage(source, "read tenant job"))?;
                    row.as_ref().map(Self::job_from_row).transpose()
                }

                async fn complete_for_tenant(&self, tenant: &TenantId, id: Uuid) -> Result<(), JobError> {
                    let job = self.get_for_tenant(tenant, id).await?.ok_or(JobError::UnknownJob(id))?;
                    self.complete_claim_for_tenant(tenant, &Self::first_attempt(job)?).await
                }
                async fn fail_for_tenant(&self, tenant: &TenantId, id: Uuid, error: String) -> Result<(), JobError> {
                    let job = self.get_for_tenant(tenant, id).await?.ok_or(JobError::UnknownJob(id))?;
                    self.fail_claim_for_tenant(tenant, &Self::first_attempt(job)?, error).await
                }

                async fn complete_claim_for_tenant(
                    &self,
                    tenant: &TenantId,
                    claimed: &Job,
                ) -> Result<(), JobError> {
                    if claimed.tenant_id.as_ref() != Some(tenant) {
                        return Err(JobError::UnknownJob(claimed.id));
                    }
                    if claimed.state != JobState::Running {
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    let sql = format!(
                        "UPDATE axvora_jobs SET state = 'succeeded', lease_until = NULL, worker = NULL, progress = 100 WHERE id = {} AND tenant_id = {} AND state = 'running' AND attempts = {} AND lease_until = {} AND lease_until > {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3),
                        DIALECT.placeholder(4),
                        DIALECT.placeholder(5)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(claimed.id.to_string())
                        .bind(tenant.as_str())
                        .bind(i64::from(claimed.attempts))
                        .bind(claimed.lease_until.map(millis))
                        .bind(millis(Timestamp::now()))
                        .execute(&self.pool)
                        .await
                        .map_err(|source| storage(source, "complete tenant job"))?;
                    if result.rows_affected() == 0 {
                        self.check_tenant_claim(tenant, claimed).await?;
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    Ok(())
                }

                async fn fail_claim_for_tenant(
                    &self,
                    tenant: &TenantId,
                    claimed: &Job,
                    error: String,
                ) -> Result<(), JobError> {
                    if claimed.tenant_id.as_ref() != Some(tenant) {
                        return Err(JobError::UnknownJob(claimed.id));
                    }
                    if claimed.state != JobState::Running {
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    let mut transaction = self
                        .pool
                        .begin()
                        .await
                        .map_err(|source| storage(source, "begin tenant job failure"))?;
                    let select = format!(
                        "SELECT attempts, max_attempts, lease_until FROM axvora_jobs WHERE id = {} AND tenant_id = {} AND state = 'running'",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2)
                    );
                    let record = sqlx::query(AssertSqlSafe(select))
                        .bind(claimed.id.to_string())
                        .bind(tenant.as_str())
                        .fetch_optional(&mut *transaction)
                        .await
                        .map_err(|source| storage(source, "read failed tenant job"))?;
                    let Some(record) = record else {
                        transaction
                            .rollback()
                            .await
                            .map_err(|source| storage(source, "rollback tenant job failure"))?;
                        self.check_tenant_claim(tenant, claimed).await?;
                        return Err(JobError::LeaseLost(claimed.id));
                    };
                    let attempts: i64 = record
                        .try_get("attempts")
                        .map_err(|source| storage(source, "read tenant job attempts"))?;
                    let max_attempts: i64 = record
                        .try_get("max_attempts")
                        .map_err(|source| storage(source, "read tenant job attempts"))?;
                    let lease_until: Option<i64> = record
                        .try_get("lease_until")
                        .map_err(|source| storage(source, "read tenant job lease expiry"))?;
                    if u32::try_from(attempts).ok() != Some(claimed.attempts)
                        || lease_until != claimed.lease_until.map(millis)
                        || lease_until.is_none_or(|until| until <= millis(Timestamp::now()))
                    {
                        transaction
                            .rollback()
                            .await
                            .map_err(|source| storage(source, "rollback stale tenant job failure"))?;
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    let terminal = attempts >= max_attempts;
                    let now = millis(Timestamp::now());
                    let rows_affected = if attempts < max_attempts {
                        let next = Timestamp::now()
                            .saturating_add(RetryPolicy::default().delay(
                                u32::try_from(attempts).unwrap_or(u32::MAX),
                            ))
                            .unwrap_or(Timestamp::MAX);
                        let update = format!(
                            "UPDATE axvora_jobs SET state = 'pending', scheduled_for = {}, lease_until = NULL, worker = NULL, last_error = {} WHERE id = {} AND tenant_id = {} AND state = 'running' AND attempts = {} AND lease_until = {} AND lease_until > {}",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2),
                            DIALECT.placeholder(3),
                            DIALECT.placeholder(4),
                            DIALECT.placeholder(5),
                            DIALECT.placeholder(6),
                            DIALECT.placeholder(7)
                        );
                        let result = sqlx::query(AssertSqlSafe(update))
                            .bind(millis(next))
                            .bind(&error)
                            .bind(claimed.id.to_string())
                            .bind(tenant.as_str())
                            .bind(i64::from(claimed.attempts))
                            .bind(claimed.lease_until.map(millis))
                            .bind(now)
                            .execute(&mut *transaction)
                            .await
                            .map_err(|source| storage(source, "reschedule tenant job"))?;
                        result.rows_affected()
                    } else {
                        let update = format!(
                            "UPDATE axvora_jobs SET state = 'failed', lease_until = NULL, worker = NULL, last_error = {} WHERE id = {} AND tenant_id = {} AND state = 'running' AND attempts = {} AND lease_until = {} AND lease_until > {}",
                            DIALECT.placeholder(1),
                            DIALECT.placeholder(2),
                            DIALECT.placeholder(3),
                            DIALECT.placeholder(4),
                            DIALECT.placeholder(5),
                            DIALECT.placeholder(6)
                        );
                        let result = sqlx::query(AssertSqlSafe(update))
                            .bind(&error)
                            .bind(claimed.id.to_string())
                            .bind(tenant.as_str())
                            .bind(i64::from(claimed.attempts))
                            .bind(claimed.lease_until.map(millis))
                            .bind(now)
                            .execute(&mut *transaction)
                            .await
                            .map_err(|source| storage(source, "fail tenant job"))?;
                        result.rows_affected()
                    };
                    if rows_affected == 0 {
                        transaction
                            .rollback()
                            .await
                            .map_err(|source| storage(source, "rollback tenant job failure"))?;
                        self.check_tenant_claim(tenant, claimed).await?;
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    transaction
                        .commit()
                        .await
                        .map_err(|source| storage(source, "commit tenant job failure"))?;
                    if terminal {
                        self.cancel_blocked_dependents(Some(tenant)).await?;
                    }
                    Ok(())
                }

                async fn cancel_claim_for_tenant(
                    &self,
                    tenant: &TenantId,
                    claimed: &Job,
                ) -> Result<(), JobError> {
                    if claimed.tenant_id.as_ref() != Some(tenant) {
                        return Err(JobError::UnknownJob(claimed.id));
                    }
                    if claimed.state != JobState::Running {
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    let sql = format!(
                        "UPDATE axvora_jobs SET state = 'cancelled', lease_until = NULL, worker = NULL WHERE id = {} AND tenant_id = {} AND state = 'running' AND attempts = {} AND lease_until = {} AND lease_until > {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3),
                        DIALECT.placeholder(4),
                        DIALECT.placeholder(5)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(claimed.id.to_string())
                        .bind(tenant.as_str())
                        .bind(i64::from(claimed.attempts))
                        .bind(claimed.lease_until.map(millis))
                        .bind(millis(Timestamp::now()))
                        .execute(&self.pool)
                        .await
                        .map_err(|source| storage(source, "cancel claimed tenant job"))?;
                    if result.rows_affected() == 0 {
                        self.check_tenant_claim(tenant, claimed).await?;
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    self.cancel_blocked_dependents(Some(tenant)).await?;
                    Ok(())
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
                        .map_err(|source| storage(source, "cancel tenant job"))?;
                    if result.rows_affected() == 0 {
                        return match self.tenant_state_of(tenant, id).await? {
                            None => Err(JobError::UnknownJob(id)),
                            Some(_) => Err(JobError::AlreadyFinished(id)),
                        };
                    }
                    self.cancel_blocked_dependents(Some(tenant)).await?;
                    Ok(())
                }

                async fn batch_status_for_tenant(
                    &self,
                    tenant: &TenantId,
                    batch_id: Uuid,
                ) -> Result<Option<crate::JobBatchStatus>, JobError> {
                    Self::batch_status_in(&self.pool, Some(tenant), batch_id).await
                }

                async fn failed_jobs_for_tenant(
                    &self,
                    tenant: &TenantId,
                    limit: usize,
                ) -> Result<Vec<Job>, JobError> {
                    Self::failed_listing(&self.pool, Some(tenant), limit).await
                }

                async fn replay_failed_for_tenant(
                    &self,
                    tenant: &TenantId,
                    id: Uuid,
                ) -> Result<bool, JobError> {
                    self.replay_failed_in(Some(tenant), id).await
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
                        .map_err(|source| storage(source, "record tenant job progress"))?;
                    if result.rows_affected() == 0 {
                        return match self.tenant_state_of(tenant, id).await? {
                            None => Err(JobError::UnknownJob(id)),
                            Some(_) => Err(JobError::NotRunning(id)),
                        };
                    }
                    Ok(())
                }

                async fn progress_claim_for_tenant(
                    &self,
                    tenant: &TenantId,
                    claimed: &Job,
                    percent: u8,
                    message: Option<&str>,
                ) -> Result<(), JobError> {
                    if claimed.tenant_id.as_ref() != Some(tenant) {
                        return Err(JobError::UnknownJob(claimed.id));
                    }
                    if claimed.state != JobState::Running {
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    let now = millis(Timestamp::now());
                    let sql = format!(
                        "UPDATE axvora_jobs SET progress = {}, progress_message = {} WHERE id = {} AND tenant_id = {} AND state = 'running' AND attempts = {} AND lease_until = {} AND lease_until > {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3),
                        DIALECT.placeholder(4),
                        DIALECT.placeholder(5),
                        DIALECT.placeholder(6),
                        DIALECT.placeholder(7)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(i64::from(percent.min(100)))
                        .bind(message)
                        .bind(claimed.id.to_string())
                        .bind(tenant.as_str())
                        .bind(i64::from(claimed.attempts))
                        .bind(claimed.lease_until.map(millis))
                        .bind(now)
                        .execute(&self.pool)
                        .await
                        .map_err(|source| storage(source, "record claimed tenant job progress"))?;
                    if result.rows_affected() == 0 {
                        self.check_tenant_claim(tenant, claimed).await?;
                        return Err(JobError::LeaseLost(claimed.id));
                    }
                    Ok(())
                }
            }
    };
}
pub(crate) use tenant_impl;
