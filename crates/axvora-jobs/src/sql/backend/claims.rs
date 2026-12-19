macro_rules! claim_methods {
    () => {
        pub async fn state_of(&self, id: Uuid) -> Result<Option<JobState>, JobError> {
            let sql = format!(
                "SELECT state FROM axvora_jobs WHERE id = {}",
                DIALECT.placeholder(1)
            );
            let state: Option<String> = sqlx::query_scalar(AssertSqlSafe(sql))
                .bind(id.to_string())
                .fetch_optional(&self.pool)
                .await
                .map_err(|source| storage(source, "read job state"))?;
            state.map(|value| parse_state(&value)).transpose()
        }

        // UUID-only callers cannot prove ownership after a job is reclaimed.
        async fn initial_claim(&self, id: Uuid) -> Result<Job, JobError> {
            let sql = format!(
                "SELECT {COLUMNS} FROM axvora_jobs WHERE id = {}",
                DIALECT.placeholder(1)
            );
            let row = sqlx::query(AssertSqlSafe(sql))
                .bind(id.to_string())
                .fetch_optional(&self.pool)
                .await
                .map_err(|source| storage(source, "read job claim"))?
                .ok_or(JobError::UnknownJob(id))?;
            Self::first_attempt(Self::job_from_row(&row)?)
        }

        fn first_attempt(job: Job) -> Result<Job, JobError> {
            if job.state.is_terminal() {
                return Err(JobError::AlreadyFinished(job.id));
            }
            if job.state != JobState::Running {
                return Err(JobError::NotRunning(job.id));
            }
            if job.attempts != 1 {
                return Err(JobError::LeaseLost(job.id));
            }
            Ok(job)
        }

        async fn check_claim(&self, claimed: &Job) -> Result<(), JobError> {
            let sql = format!(
                "SELECT state, attempts, lease_until FROM axvora_jobs WHERE id = {}",
                DIALECT.placeholder(1)
            );
            let row = sqlx::query(AssertSqlSafe(sql))
                .bind(claimed.id.to_string())
                .fetch_optional(&self.pool)
                .await
                .map_err(|source| storage(source, "validate job lease"))?;
            let Some(row) = row else {
                return Err(JobError::UnknownJob(claimed.id));
            };
            let state: String = row
                .try_get("state")
                .map_err(|source| storage(source, "validate job lease state"))?;
            let attempts: i64 = row
                .try_get("attempts")
                .map_err(|source| storage(source, "validate job lease attempt"))?;
            let lease_until: Option<i64> = row
                .try_get("lease_until")
                .map_err(|source| storage(source, "validate job lease expiry"))?;
            let state = parse_state(&state)?;
            if state.is_terminal() {
                return Err(JobError::AlreadyFinished(claimed.id));
            }
            if state != JobState::Running {
                return Err(JobError::NotRunning(claimed.id));
            }
            if claimed.state != JobState::Running
                || u32::try_from(attempts).ok() != Some(claimed.attempts)
                || lease_until != claimed.lease_until.map(millis)
            {
                return Err(JobError::LeaseLost(claimed.id));
            }
            Ok(())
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
                .map_err(|source| storage(source, "read tenant job state"))?;
            state.map(|value| parse_state(&value)).transpose()
        }

        async fn check_tenant_claim(
            &self,
            tenant: &TenantId,
            claimed: &Job,
        ) -> Result<(), JobError> {
            let sql = format!(
                "SELECT state, attempts, lease_until FROM axvora_jobs WHERE tenant_id = {} AND id = {}",
                DIALECT.placeholder(1),
                DIALECT.placeholder(2)
            );
            let row = sqlx::query(AssertSqlSafe(sql))
                .bind(tenant.as_str())
                .bind(claimed.id.to_string())
                .fetch_optional(&self.pool)
                .await
                .map_err(|source| storage(source, "validate tenant job lease"))?;
            let Some(row) = row else {
                return Err(JobError::UnknownJob(claimed.id));
            };
            let state: String = row
                .try_get("state")
                .map_err(|source| storage(source, "validate tenant job lease state"))?;
            let attempts: i64 = row
                .try_get("attempts")
                .map_err(|source| storage(source, "validate tenant job lease attempt"))?;
            let lease_until: Option<i64> = row
                .try_get("lease_until")
                .map_err(|source| storage(source, "validate tenant job lease expiry"))?;
            let state = parse_state(&state)?;
            if state.is_terminal() {
                return Err(JobError::AlreadyFinished(claimed.id));
            }
            if state != JobState::Running {
                return Err(JobError::NotRunning(claimed.id));
            }
            if claimed.tenant_id.as_ref() != Some(tenant)
                || claimed.state != JobState::Running
                || u32::try_from(attempts).ok() != Some(claimed.attempts)
                || lease_until != claimed.lease_until.map(millis)
            {
                return Err(JobError::LeaseLost(claimed.id));
            }
            Ok(())
        }
    };
}
pub(crate) use claim_methods;
