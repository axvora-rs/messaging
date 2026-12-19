macro_rules! schema_methods {
    () => {
/// Creates the job indexes idempotently. SQLite/PostgreSQL
                /// accept `IF NOT EXISTS`; MySQL does not, so its indexes are
                /// existence-checked through `INFORMATION_SCHEMA.STATISTICS`.
                async fn ensure_indexes(connection: &mut JobConnection) -> Result<(), JobError> {
                    for (name, statement) in DIALECT.index_names().into_iter().zip(DIALECT.index_ddl()) {
                        if DIALECT == SqlDialect::MySql {
                            let count: i64 = sqlx::query_scalar(
                                "SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATISTICS \
                                 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'axvora_jobs' \
                                 AND INDEX_NAME = ?",
                            )
                            .bind(name)
                            .fetch_one(&mut *connection)
                            .await
                            .map_err(|source| storage(source, "inspect jobs schema"))?;
                            if count > 0 {
                                continue;
                            }
                        }
                        sqlx::query(*statement)
                            .execute(&mut *connection)
                            .await
                            .map_err(|source| storage(source, "install jobs schema"))?;
                    }
                    Ok(())
                }

                async fn tenant_column_exists(connection: &mut JobConnection) -> Result<bool, JobError> {
                    match DIALECT {
                        SqlDialect::Sqlite => {
                            let rows = sqlx::query("PRAGMA table_info(axvora_jobs)")
                                .fetch_all(&mut *connection)
                                .await
                                .map_err(|source| storage(source, "inspect jobs schema"))?;
                            for row in rows {
                                let name: String = row
                                    .try_get("name")
                                    .map_err(|source| storage(source, "inspect jobs schema"))?;
                                if name == "tenant_id" {
                                    return Ok(true);
                                }
                            }
                            Ok(false)
                        }
                        SqlDialect::Postgres => sqlx::query_scalar(
                            "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'axvora_jobs' AND column_name = 'tenant_id')",
                        )
                        .fetch_one(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "inspect jobs schema")),
                        SqlDialect::MySql => sqlx::query_scalar(
                            "SELECT COUNT(*) > 0 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'axvora_jobs' AND column_name = 'tenant_id'",
                        )
                        .fetch_one(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "inspect jobs schema")),
                    }
                }

                async fn ensure_tenant_column(connection: &mut JobConnection) -> Result<(), JobError> {
                    if Self::tenant_column_exists(connection).await? {
                        return Ok(());
                    }
                    match sqlx::query("ALTER TABLE axvora_jobs ADD COLUMN tenant_id VARCHAR(64)")
                        .execute(&mut *connection)
                        .await
                    {
                        Ok(_) => {}
                        Err(error) => {
                            if !Self::tenant_column_exists(connection).await? {
                                return Err(storage(error, "add tenant column to jobs schema"));
                            }
                        }
                    }
                    Ok(())
                }

                async fn priority_column_exists(connection: &mut JobConnection) -> Result<bool, JobError> {
                    match DIALECT {
                        SqlDialect::Sqlite => {
                            let rows = sqlx::query("PRAGMA table_info(axvora_jobs)")
                                .fetch_all(&mut *connection)
                                .await
                                .map_err(|source| storage(source, "inspect jobs schema"))?;
                            for row in rows {
                                let name: String = row
                                    .try_get("name")
                                    .map_err(|source| storage(source, "inspect jobs schema"))?;
                                if name == "priority" {
                                    return Ok(true);
                                }
                            }
                            Ok(false)
                        }
                        SqlDialect::Postgres => sqlx::query_scalar(
                            "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'axvora_jobs' AND column_name = 'priority')",
                        )
                        .fetch_one(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "inspect jobs schema")),
                        SqlDialect::MySql => sqlx::query_scalar(
                            "SELECT COUNT(*) > 0 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'axvora_jobs' AND column_name = 'priority'",
                        )
                        .fetch_one(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "inspect jobs schema")),
                    }
                }

                async fn ensure_priority_column(connection: &mut JobConnection) -> Result<(), JobError> {
                    if Self::priority_column_exists(connection).await? {
                        return Ok(());
                    }
                    match sqlx::query("ALTER TABLE axvora_jobs ADD COLUMN priority BIGINT NOT NULL DEFAULT 0")
                        .execute(&mut *connection)
                        .await
                    {
                        Ok(_) => {}
                        Err(error) => {
                            if !Self::priority_column_exists(connection).await? {
                                return Err(storage(error, "add priority column to jobs schema"));
                            }
                        }
                    }
                    Ok(())
                }

                async fn unique_key_column_exists(connection: &mut JobConnection) -> Result<bool, JobError> {
                    match DIALECT {
                        SqlDialect::Sqlite => {
                            let rows = sqlx::query("PRAGMA table_info(axvora_jobs)")
                                .fetch_all(&mut *connection)
                                .await
                                .map_err(|source| storage(source, "inspect jobs schema"))?;
                            for row in rows {
                                let name: String = row
                                    .try_get("name")
                                    .map_err(|source| storage(source, "inspect jobs schema"))?;
                                if name == "unique_key" {
                                    return Ok(true);
                                }
                            }
                            Ok(false)
                        }
                        SqlDialect::Postgres => sqlx::query_scalar(
                            "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'axvora_jobs' AND column_name = 'unique_key')",
                        )
                        .fetch_one(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "inspect jobs schema")),
                        SqlDialect::MySql => sqlx::query_scalar(
                            "SELECT COUNT(*) > 0 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'axvora_jobs' AND column_name = 'unique_key'",
                        )
                        .fetch_one(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "inspect jobs schema")),
                    }
                }

                async fn ensure_unique_key_column(connection: &mut JobConnection) -> Result<(), JobError> {
                    if Self::unique_key_column_exists(connection).await? {
                        return Ok(());
                    }
                    match sqlx::query("ALTER TABLE axvora_jobs ADD COLUMN unique_key VARCHAR(128)")
                        .execute(&mut *connection)
                        .await
                    {
                        Ok(_) => {}
                        Err(error) => {
                            if !Self::unique_key_column_exists(connection).await? {
                                return Err(storage(error, "add unique key column to jobs schema"));
                            }
                        }
                    }
                    Ok(())
                }

                async fn batch_column_exists(connection: &mut JobConnection) -> Result<bool, JobError> {
                    match DIALECT {
                        SqlDialect::Sqlite => {
                            let rows = sqlx::query("PRAGMA table_info(axvora_jobs)")
                                .fetch_all(&mut *connection)
                                .await
                                .map_err(|source| storage(source, "inspect jobs schema"))?;
                            for row in rows {
                                let name: String = row
                                    .try_get("name")
                                    .map_err(|source| storage(source, "inspect jobs schema"))?;
                                if name == "batch_id" {
                                    return Ok(true);
                                }
                            }
                            Ok(false)
                        }
                        SqlDialect::Postgres => sqlx::query_scalar(
                            "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'axvora_jobs' AND column_name = 'batch_id')",
                        )
                        .fetch_one(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "inspect jobs schema")),
                        SqlDialect::MySql => sqlx::query_scalar(
                            "SELECT COUNT(*) > 0 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'axvora_jobs' AND column_name = 'batch_id'",
                        )
                        .fetch_one(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "inspect jobs schema")),
                    }
                }

                async fn ensure_batch_columns(connection: &mut JobConnection) -> Result<(), JobError> {
                    if !Self::batch_column_exists(connection).await? {
                        match sqlx::query("ALTER TABLE axvora_jobs ADD COLUMN batch_id VARCHAR(36)")
                            .execute(&mut *connection)
                            .await
                        {
                            Ok(_) => {}
                            Err(error) => {
                                if !Self::batch_column_exists(connection).await? {
                                    return Err(storage(error, "add batch column to jobs schema"));
                                }
                            }
                        }
                    }
                    if !Self::depends_on_column_exists(connection).await? {
                        match sqlx::query("ALTER TABLE axvora_jobs ADD COLUMN depends_on VARCHAR(36)")
                            .execute(&mut *connection)
                            .await
                        {
                            Ok(_) => {}
                            Err(error) => {
                                if !Self::depends_on_column_exists(connection).await? {
                                    return Err(storage(
                                        error,
                                        "add dependency column to jobs schema",
                                    ));
                                }
                            }
                        }
                    }
                    Ok(())
                }

                async fn trace_column_exists(connection: &mut JobConnection, name: &'static str) -> Result<bool, JobError> {
                    match DIALECT {
                        SqlDialect::Sqlite => {
                            let rows = sqlx::query("PRAGMA table_info(axvora_jobs)")
                                .fetch_all(&mut *connection)
                                .await
                                .map_err(|source| storage(source, "inspect jobs schema"))?;
                            Ok(rows.into_iter().any(|row| {
                                row.try_get::<String, _>("name")
                                    .is_ok_and(|column| column == name)
                            }))
                        }
                        SqlDialect::Postgres => {
                            let sql = "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'axvora_jobs' AND column_name = $1)";
                            sqlx::query_scalar(sql)
                                .bind(name)
                                .fetch_one(&mut *connection)
                                .await
                                .map_err(|source| storage(source, "inspect jobs schema"))
                        }
                        SqlDialect::MySql => {
                            let sql = "SELECT COUNT(*) > 0 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'axvora_jobs' AND column_name = ?";
                            sqlx::query_scalar(sql)
                                .bind(name)
                                .fetch_one(&mut *connection)
                                .await
                                .map_err(|source| storage(source, "inspect jobs schema"))
                        }
                    }
                }

                async fn traceparent_column_exists(connection: &mut JobConnection) -> Result<bool, JobError> {
                    Self::trace_column_exists(connection, "traceparent").await
                }

                async fn tracestate_column_exists(connection: &mut JobConnection) -> Result<bool, JobError> {
                    Self::trace_column_exists(connection, "tracestate").await
                }

                async fn ensure_trace_columns(connection: &mut JobConnection) -> Result<(), JobError> {
                    if !Self::traceparent_column_exists(connection).await? {
                        sqlx::query("ALTER TABLE axvora_jobs ADD COLUMN traceparent VARCHAR(55)")
                            .execute(&mut *connection)
                            .await
                            .map_err(|source| storage(source, "add traceparent column to jobs schema"))?;
                    }
                    if !Self::tracestate_column_exists(connection).await? {
                        sqlx::query("ALTER TABLE axvora_jobs ADD COLUMN tracestate VARCHAR(512)")
                            .execute(&mut *connection)
                            .await
                            .map_err(|source| storage(source, "add tracestate column to jobs schema"))?;
                    }
                    Ok(())
                }

                async fn unique_scope_column_exists(connection: &mut JobConnection) -> Result<bool, JobError> {
                    match DIALECT {
                        // table_xinfo (not table_info) also lists generated columns.
                        SqlDialect::Sqlite => {
                            let rows = sqlx::query("PRAGMA table_xinfo(axvora_jobs)")
                                .fetch_all(&mut *connection)
                                .await
                                .map_err(|source| storage(source, "inspect jobs schema"))?;
                            for row in rows {
                                let name: String = row
                                    .try_get("name")
                                    .map_err(|source| storage(source, "inspect jobs schema"))?;
                                if name == "unique_scope" {
                                    return Ok(true);
                                }
                            }
                            Ok(false)
                        }
                        SqlDialect::Postgres => sqlx::query_scalar(
                            "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'axvora_jobs' AND column_name = 'unique_scope')",
                        )
                        .fetch_one(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "inspect jobs schema")),
                        SqlDialect::MySql => sqlx::query_scalar(
                            "SELECT COUNT(*) > 0 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'axvora_jobs' AND column_name = 'unique_scope'",
                        )
                        .fetch_one(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "inspect jobs schema")),
                    }
                }

                async fn ensure_unique_scope_column(connection: &mut JobConnection) -> Result<(), JobError> {
                    if Self::unique_scope_column_exists(connection).await? {
                        return Ok(());
                    }
                    match sqlx::query(
                        "ALTER TABLE axvora_jobs ADD COLUMN unique_scope VARCHAR(64) GENERATED ALWAYS AS ((CASE WHEN unique_key IS NOT NULL AND state NOT IN ('succeeded', 'failed', 'cancelled') THEN COALESCE(tenant_id, '') ELSE NULL END)) STORED",
                    )
                    .execute(&mut *connection)
                    .await
                    {
                        Ok(_) => {}
                        Err(error) => {
                            if !Self::unique_scope_column_exists(connection).await? {
                                return Err(storage(error, "add unique scope column to jobs schema"));
                            }
                        }
                    }
                    Ok(())
                }

                async fn depends_on_column_exists(connection: &mut JobConnection) -> Result<bool, JobError> {
                    match DIALECT {
                        SqlDialect::Sqlite => {
                            let rows = sqlx::query("PRAGMA table_info(axvora_jobs)")
                                .fetch_all(&mut *connection)
                                .await
                                .map_err(|source| storage(source, "inspect jobs schema"))?;
                            for row in rows {
                                let name: String = row
                                    .try_get("name")
                                    .map_err(|source| storage(source, "inspect jobs schema"))?;
                                if name == "depends_on" {
                                    return Ok(true);
                                }
                            }
                            Ok(false)
                        }
                        SqlDialect::Postgres => sqlx::query_scalar(
                            "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'axvora_jobs' AND column_name = 'depends_on')",
                        )
                        .fetch_one(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "inspect jobs schema")),
                        SqlDialect::MySql => sqlx::query_scalar(
                            "SELECT COUNT(*) > 0 FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'axvora_jobs' AND column_name = 'depends_on'",
                        )
                        .fetch_one(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "inspect jobs schema")),
                    }
                }
    };
}
pub(crate) use schema_methods;
