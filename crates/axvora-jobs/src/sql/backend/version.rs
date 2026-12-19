macro_rules! version_methods {
    () => {
        async fn verify_schema_version(connection: &mut JobConnection) -> Result<(), JobError> {
            let valid: Option<i64> = sqlx::query_scalar(
                "SELECT COUNT(*) FROM axvora_jobs_schema HAVING COUNT(*) = 1 AND MIN(version) = 6",
            )
            .fetch_optional(&mut *connection)
            .await
            .map_err(|source| storage(source, "verify jobs schema version"))?;
            if valid != Some(1) {
                return Err(JobError::SchemaMismatch);
            }
            Ok(())
        }

        async fn record_schema_version(connection: &mut JobConnection) -> Result<(), JobError> {
            sqlx::query(DIALECT.record_version_sql())
                .execute(&mut *connection)
                .await
                .map_err(|source| storage(source, "record jobs schema version"))?;
            Self::verify_schema_version(connection).await
        }

        async fn replace_schema_version(connection: &mut JobConnection) -> Result<(), JobError> {
            if DIALECT == SqlDialect::MySql {
                return Self::replace_mysql_schema_version(connection).await;
            }
            // SQLite and PostgreSQL support transactional DDL. Keep the old
            // version visible until the replacement and its record commit.
            let mut transaction = sqlx::Connection::begin(&mut *connection)
                .await
                .map_err(|source| storage(source, "begin jobs schema upgrade"))?;
            for statement in ["DROP TABLE axvora_jobs_schema", DIALECT.schema_ddl()] {
                sqlx::query(statement)
                    .execute(&mut *transaction)
                    .await
                    .map_err(|source| storage(source, "upgrade jobs schema version"))?;
            }
            Self::record_schema_version(&mut transaction).await?;
            transaction
                .commit()
                .await
                .map_err(|source| storage(source, "commit jobs schema upgrade"))
        }

        async fn replace_mysql_schema_version(connection: &mut JobConnection) -> Result<(), JobError> {
            // MySQL DDL commits implicitly. Stage the new version and atomically
            // rename both tables so even older installers never see a gap.
            if Self::mysql_schema_backup_exists(connection).await? {
                return Err(JobError::SchemaMismatch);
            }
            for statement in [
                "CREATE TABLE IF NOT EXISTS axvora_jobs_schema_next (version BIGINT PRIMARY KEY CHECK (version = 6))",
                "INSERT INTO axvora_jobs_schema_next (version) VALUES (6) ON DUPLICATE KEY UPDATE version = version",
            ] {
                sqlx::query(statement)
                    .execute(&mut *connection)
                    .await
                    .map_err(|source| storage(source, "stage jobs schema version"))?;
            }
            let valid: Option<i64> = sqlx::query_scalar(
                "SELECT COUNT(*) FROM axvora_jobs_schema_next HAVING COUNT(*) = 1 AND MIN(version) = 6",
            )
            .fetch_optional(&mut *connection)
            .await
            .map_err(|source| storage(source, "verify staged jobs schema version"))?;
            if valid != Some(1) {
                return Err(JobError::SchemaMismatch);
            }
            sqlx::query("RENAME TABLE axvora_jobs_schema TO axvora_jobs_schema_previous, axvora_jobs_schema_next TO axvora_jobs_schema")
                .execute(&mut *connection)
                .await
                .map_err(|source| storage(source, "upgrade jobs schema version"))?;
            Self::verify_schema_version(connection).await?;
            Self::cleanup_schema_backup(connection).await
        }

        async fn mysql_schema_backup_exists(connection: &mut JobConnection) -> Result<bool, JobError> {
            sqlx::query_scalar(
                "SELECT COUNT(*) > 0 FROM information_schema.tables \
                 WHERE table_schema = DATABASE() AND table_name = 'axvora_jobs_schema_previous'",
            )
            .fetch_one(&mut *connection)
            .await
            .map_err(|source| storage(source, "inspect jobs schema backup"))
        }

        async fn cleanup_schema_backup(connection: &mut JobConnection) -> Result<(), JobError> {
            if !Self::mysql_schema_backup_exists(connection).await? {
                return Ok(());
            }
            let valid: Option<i64> = sqlx::query_scalar(
                "SELECT COUNT(*) FROM axvora_jobs_schema_previous \
                 HAVING COUNT(*) = 0 OR (COUNT(*) = 1 AND MIN(version) BETWEEN 1 AND 5)",
            )
            .fetch_optional(&mut *connection)
            .await
            .map_err(|source| storage(source, "inspect jobs schema backup"))?;
            if !matches!(valid, Some(0) | Some(1)) {
                return Err(JobError::SchemaMismatch);
            }
            sqlx::query("DROP TABLE axvora_jobs_schema_previous")
                .execute(&mut *connection)
                .await
                .map_err(|source| storage(source, "remove jobs schema backup"))?;
            Ok(())
        }
    };
}
pub(crate) use version_methods;
