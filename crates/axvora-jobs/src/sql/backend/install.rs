macro_rules! install_methods {
    () => {
        /// Creates or upgrades the jobs schema to version 6.
        ///
        /// Versions 1 through 5 are upgraded in place. MySQL requires the
        /// `utf8mb4_0900_bin` NO PAD collation and verifies its equality
        /// semantics before migration. Concurrent MySQL installers fail fast
        /// with a storage error and may retry. Unknown versions are refused.
        pub async fn install(&self) -> Result<(), JobError> {
            let mut connection = self
                .pool
                .acquire()
                .await
                .map_err(|source| storage(source, "acquire jobs schema connection"))?;
            if DIALECT != SqlDialect::MySql {
                return Self::install_on(&mut connection).await;
            }

            // DDL implicitly commits on MySQL. Keep the advisory lock on the
            // same connection as every migration operation. Closing on drop
            // releases it even when this future is cancelled or unlock fails.
            connection.close_on_drop();
            let locked: Option<i64> = sqlx::query_scalar(
                "SELECT GET_LOCK(SHA2(CONCAT(DATABASE(), ':axvora_jobs_schema'), 256), 0)",
            )
            .fetch_one(&mut *connection)
            .await
            .map_err(|source| storage(source, "lock jobs schema"))?;
            if locked != Some(1) {
                return Err(JobError::storage_message(
                    "lock jobs schema",
                    "schema lock unavailable",
                ));
            }
            let result = Self::install_on(&mut connection).await;
            let released: Result<Option<i64>, _> = sqlx::query_scalar(
                "SELECT RELEASE_LOCK(SHA2(CONCAT(DATABASE(), ':axvora_jobs_schema'), 256))",
            )
            .fetch_one(&mut *connection)
            .await;
            result?;
            let released = released.map_err(|source| storage(source, "unlock jobs schema"))?;
            if released != Some(1) {
                return Err(JobError::storage_message(
                    "unlock jobs schema",
                    "schema lock was not held",
                ));
            }
            Ok(())
        }

        async fn install_on(connection: &mut JobConnection) -> Result<(), JobError> {
            sqlx::query(DIALECT.schema_ddl())
                .execute(&mut *connection)
                .await
                .map_err(|source| storage(source, "install jobs schema"))?;
            let (count, version): (i64, Option<i64>) =
                sqlx::query_as("SELECT COUNT(*), MAX(version) FROM axvora_jobs_schema")
                    .fetch_one(&mut *connection)
                    .await
                    .map_err(|source| storage(source, "inspect jobs schema version"))?;
            if !matches!((count, version), (0, None) | (1, Some(_))) {
                return Err(JobError::SchemaMismatch);
            }
            match version {
                None => {
                    for statement in DIALECT.ddl() {
                        sqlx::query(*statement)
                            .execute(&mut *connection)
                            .await
                            .map_err(|source| storage(source, "install jobs schema"))?;
                    }
                    Self::prepare_schema(connection).await?;
                    // An interrupted older installer may have left an empty
                    // version table constrained to its old version.
                    Self::replace_schema_version(connection).await
                }
                Some(found) if (1..=4).contains(&found) => {
                    Self::prepare_schema(connection).await?;
                    Self::replace_schema_version(connection).await
                }
                Some(5) => {
                    if !Self::has_required_columns(connection).await? {
                        return Err(JobError::SchemaMismatch);
                    }
                    Self::ensure_exact_unique_key(connection).await?;
                    Self::replace_schema_version(connection).await
                }
                Some(found) if found == SqlDialect::SCHEMA_VERSION => {
                    Self::verify_schema_version(connection).await?;
                    if !Self::has_required_columns(connection).await?
                        || !Self::unique_key_has_exact_collation(connection).await?
                    {
                        return Err(JobError::SchemaMismatch);
                    }
                    Self::verify_unique_key_collation(connection).await?;
                    if DIALECT == SqlDialect::MySql {
                        Self::cleanup_schema_backup(connection).await?;
                    }
                    Ok(())
                }
                Some(_) => Err(JobError::SchemaMismatch),
            }
        }

        async fn prepare_schema(connection: &mut JobConnection) -> Result<(), JobError> {
            Self::ensure_tenant_column(connection).await?;
            Self::ensure_priority_column(connection).await?;
            Self::ensure_unique_key_column(connection).await?;
            Self::ensure_exact_unique_key(connection).await?;
            Self::ensure_batch_columns(connection).await?;
            Self::ensure_trace_columns(connection).await?;
            Self::ensure_unique_scope_column(connection).await?;
            Self::ensure_indexes(connection).await
        }

        async fn has_required_columns(connection: &mut JobConnection) -> Result<bool, JobError> {
            Ok(Self::tenant_column_exists(connection).await?
                && Self::priority_column_exists(connection).await?
                && Self::unique_key_column_exists(connection).await?
                && Self::batch_column_exists(connection).await?
                && Self::depends_on_column_exists(connection).await?
                && Self::traceparent_column_exists(connection).await?
                && Self::tracestate_column_exists(connection).await?
                && Self::unique_scope_column_exists(connection).await?)
        }
    };
}
pub(crate) use install_methods;
