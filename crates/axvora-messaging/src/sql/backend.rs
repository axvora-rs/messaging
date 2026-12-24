macro_rules! sql_store {
    (
        feature = $feature:literal,
        module = $module:ident,
        dialect = $dialect:expr,
        pool = $pool:ty,
        database = $database:ty
    ) => {
        #[cfg(feature = $feature)]
        pub mod $module {
            use super::{
                SqlDialect, decode_headers, decode_payload, encode_headers, encode_payload,
                is_unique_violation, millis, parse_state, state_text, storage, storage_message, timestamp,
            };
            use crate::{
                DeadLetter, DeadLetterQueue, DeliveryState, Inbox, MessagingError, Outbox,
                OutboxMessage, TenantInbox, TenantOutbox,
            };
            use axvora_tenancy::TenantId;
            use async_trait::async_trait;
            use jiff::Timestamp;
            use sqlx::{AssertSqlSafe, Row, Transaction};
            use uuid::Uuid;

            const DIALECT: SqlDialect = $dialect;

            /// Durable outbox, inbox, and dead-letter queue over one pool.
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

                async fn requeue_dead_letter_in(
                    &self,
                    transaction: &mut Transaction<'_, $database>,
                    id: Uuid,
                    require_dead_letter: bool,
                ) -> Result<bool, MessagingError> {
                    let update = format!(
                        "UPDATE axvora_outbox SET state = 'pending', attempts = 0, published_at = NULL, next_attempt_at = NULL, last_error = NULL WHERE id = {} AND state = 'dead_lettered'",
                        DIALECT.placeholder(1)
                    );
                    let updated = sqlx::query(AssertSqlSafe(update))
                        .bind(id.to_string())
                        .execute(&mut **transaction)
                        .await
                        .map_err(|source| storage(source, "requeue outbox message"))?;
                    if updated.rows_affected() == 0 {
                        return Ok(false);
                    }

                    let delete = format!(
                        "DELETE FROM axvora_dead_letters WHERE id = {}",
                        DIALECT.placeholder(1)
                    );
                    let deleted = sqlx::query(AssertSqlSafe(delete))
                        .bind(id.to_string())
                        .execute(&mut **transaction)
                        .await
                        .map_err(|source| storage(source, "remove requeued dead letter"))?;
                    Ok(!require_dead_letter || deleted.rows_affected() == 1)
                }

                /// Adds an outbox message to the caller's business transaction.
                ///
                /// The message becomes visible to relays only when `transaction`
                /// commits; rolling it back also rolls back the outbox write.
                pub async fn enqueue_in(
                    &self,
                    transaction: &mut Transaction<'_, $database>,
                    message: OutboxMessage,
                ) -> Result<(), MessagingError> {
                    let sql = format!(
                        "INSERT INTO axvora_outbox (id, topic, payload, tenant, headers, state, attempts, created_at, published_at, next_attempt_at, last_error) VALUES ({})",
                        DIALECT.placeholders(1, 11)
                    );
                    sqlx::query(AssertSqlSafe(sql))
                        .bind(message.id.to_string())
                        .bind(message.topic)
                        .bind(encode_payload(&message.payload)?)
                        .bind(message.tenant)
                        .bind(encode_headers(&message.headers)?)
                        .bind(state_text(message.state))
                        .bind(i64::from(message.attempts))
                        .bind(millis(message.created_at))
                        .bind(message.published_at.map(millis))
                        .bind(message.next_attempt_at.map(millis))
                        .bind(message.last_error)
                        .execute(&mut **transaction)
                        .await
                        .map(|_| ())
                        .map_err(|source| storage(source, "enqueue outbox message in transaction"))
                }

                /// Adds a tenant-owned message to the caller's business transaction.
                pub async fn enqueue_in_for_tenant(
                    &self,
                    transaction: &mut Transaction<'_, $database>,
                    tenant: &TenantId,
                    mut message: OutboxMessage,
                ) -> Result<(), MessagingError> {
                    if message
                        .tenant
                        .as_deref()
                        .is_some_and(|owner| owner != tenant.as_str())
                    {
                        return Err(MessagingError::TenantMismatch);
                    }
                    message.tenant = Some(tenant.to_string());
                    self.enqueue_in(transaction, message).await
                }

                /// Records consumer deduplication in the caller's business transaction.
                ///
                /// Call this before applying business effects. A committed
                /// inbox row and the effects then become visible atomically;
                /// rollback leaves the message available for redelivery.
                pub async fn record_in(
                    &self,
                    transaction: &mut Transaction<'_, $database>,
                    message_id: Uuid,
                    topic: &str,
                ) -> Result<bool, MessagingError> {
                    let result = match sqlx::query(AssertSqlSafe(DIALECT.inbox_insert()))
                        .bind(topic)
                        .bind(message_id.to_string())
                        .bind(millis(Timestamp::now()))
                        .execute(&mut **transaction)
                        .await
                    {
                        Ok(result) => result,
                        Err(source)
                            if DIALECT == SqlDialect::MySql && is_unique_violation(&source) =>
                        {
                            return Ok(false);
                        }
                        Err(source) => {
                            return Err(storage(source, "record inbox message in transaction"));
                        }
                    };
                    Ok(result.rows_affected() == 1)
                }

                /// Records tenant-scoped deduplication in the caller's business transaction.
                pub async fn record_in_for_tenant(
                    &self,
                    transaction: &mut Transaction<'_, $database>,
                    tenant: &TenantId,
                    message_id: Uuid,
                    topic: &str,
                ) -> Result<bool, MessagingError> {
                    let result = match sqlx::query(AssertSqlSafe(DIALECT.tenant_inbox_insert()))
                        .bind(tenant.as_str())
                        .bind(topic)
                        .bind(message_id.to_string())
                        .bind(millis(Timestamp::now()))
                        .execute(&mut **transaction)
                        .await
                    {
                        Ok(result) => result,
                        Err(source)
                            if DIALECT == SqlDialect::MySql && is_unique_violation(&source) =>
                        {
                            return Ok(false);
                        }
                        Err(source) => {
                            return Err(storage(
                                source,
                                "record tenant inbox message in transaction",
                            ));
                        }
                    };
                    Ok(result.rows_affected() == 1)
                }

                /// Creates or upgrades the messaging schema idempotently.
                ///
                /// MySQL uses a connection-scoped, nonblocking migration lock.
                /// Its DDL commits implicitly, so each upgrade step is restartable.
                /// SQLite and PostgreSQL currently use schema version 1. MySQL
                /// uses version 2 for byte-exact inbox topic comparisons.
                pub async fn install(&self) -> Result<(), MessagingError> {
                    let mut connection = self.pool.acquire().await
                        .map_err(|source| storage(source, "acquire messaging migration connection"))?;
                    if DIALECT != SqlDialect::MySql {
                        return self.install_on(&mut connection).await;
                    }
                    // A cancelled migration must never return a locked connection to the pool.
                    connection.close_on_drop();
                    let locked: Option<i64> = sqlx::query_scalar(
                        "SELECT GET_LOCK(SHA2(CONCAT(DATABASE(), ':axvora_messaging_schema'), 256), 0)"
                    ).fetch_one(&mut *connection).await
                        .map_err(|source| storage(source, "lock messaging schema"))?;
                    if locked != Some(1) {
                        return Err(storage_message("lock messaging schema", "messaging migration lock unavailable"));
                    }
                    let result = self.install_on(&mut connection).await;
                    let unlocked: Result<Option<i64>, _> = sqlx::query_scalar(
                        "SELECT RELEASE_LOCK(SHA2(CONCAT(DATABASE(), ':axvora_messaging_schema'), 256))"
                    ).fetch_one(&mut *connection).await;
                    result?;
                    match unlocked.map_err(|source| storage(source, "unlock messaging schema"))? {
                        Some(1) => Ok(()),
                        _ => Err(storage_message("unlock messaging schema", "messaging migration lock was lost")),
                    }
                }

                async fn install_on(
                    &self,
                    connection: &mut <$database as sqlx::Database>::Connection,
                ) -> Result<(), MessagingError> {
                    sqlx::query(DIALECT.schema_ddl())
                        .execute(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "install messaging schema"))?;
                    let (count, minimum, version): (i64, Option<i64>, Option<i64>) =
                        sqlx::query_as("SELECT COUNT(*), MIN(version), MAX(version) FROM axvora_messaging_schema")
                            .fetch_one(&mut *connection)
                            .await
                            .map_err(|source| storage(source, "inspect messaging schema version"))?;
                    if count > 1 || minimum != version {
                        return Err(MessagingError::SchemaMismatch);
                    }
                    match version {
                        None => {
                            for statement in DIALECT.ddl() {
                                sqlx::query(*statement)
                                    .execute(&mut *connection)
                                    .await
                                    .map_err(|source| storage(source, "install messaging schema"))?;
                            }
                            for statement in DIALECT.tenant_column_upgrade() {
                                sqlx::query(*statement)
                                    .execute(&mut *connection)
                                    .await
                                    .map_err(|source| storage(source, "widen messaging tenant columns"))?;
                            }
                            if DIALECT == SqlDialect::MySql {
                                let count: i64 = sqlx::query_scalar(
                                    "SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATISTICS \
                                     WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'axvora_outbox' \
                                     AND INDEX_NAME = 'axvora_outbox_due'"
                                )
                                .fetch_one(&mut *connection)
                                .await
                                .map_err(|source| storage(source, "inspect messaging schema"))?;
                                if count == 0 {
                                    sqlx::query(DIALECT.index_ddl()[0])
                                        .execute(&mut *connection)
                                        .await
                                        .map_err(|source| storage(source, "install messaging schema"))?;
                                }
                                self.migrate_mysql(connection).await?;
                                return Ok(());
                            } else {
                                for statement in DIALECT.index_ddl() {
                                    sqlx::query(*statement)
                                        .execute(&mut *connection)
                                        .await
                                        .map_err(|source| storage(source, "install messaging schema"))?;
                                }
                            }
                            sqlx::query(DIALECT.record_version_sql())
                                .execute(&mut *connection)
                                .await
                                .map_err(|source| storage(source, "record messaging schema version"))?;
                            Ok(())
                        }
                        Some(1) if DIALECT == SqlDialect::MySql => self.migrate_mysql(connection).await,
                        Some(found) if found == DIALECT.schema_version() => {
                            if DIALECT == SqlDialect::MySql {
                                self.cleanup_mysql_migration(connection).await?;
                            }
                            Ok(())
                        }
                        Some(_) => Err(MessagingError::SchemaMismatch),
                    }
                }

                $crate::sql::mysql_migration::mysql_migration_methods!($module, $database);

            }

            #[async_trait]
            impl Outbox for Store {
                async fn enqueue(&self, message: OutboxMessage) -> Result<(), MessagingError> {
                    let sql = format!(
                        "INSERT INTO axvora_outbox (id, topic, payload, tenant, headers, state, attempts, created_at, published_at, next_attempt_at, last_error) VALUES ({})",
                        DIALECT.placeholders(1, 11)
                    );
                    sqlx::query(AssertSqlSafe(sql))
                        .bind(message.id.to_string())
                        .bind(message.topic)
                        .bind(encode_payload(&message.payload)?)
                        .bind(message.tenant)
                        .bind(encode_headers(&message.headers)?)
                        .bind(state_text(message.state))
                        .bind(i64::from(message.attempts))
                        .bind(millis(message.created_at))
                        .bind(message.published_at.map(millis))
                        .bind(message.next_attempt_at.map(millis))
                        .bind(message.last_error)
                        .execute(&self.pool)
                        .await
                        .map(|_| ())
                        .map_err(|source| storage(source, "enqueue outbox message"))
                }

                async fn pending(&self, limit: usize) -> Result<Vec<OutboxMessage>, MessagingError> {
                    let limit = MessagingError::bindable_batch_limit(limit)?;
                    let sql = format!(
                        "SELECT id, topic, payload, tenant, headers, state, attempts, created_at, published_at, next_attempt_at, last_error FROM axvora_outbox WHERE state IN ('pending', 'failed') AND NOT EXISTS (SELECT 1 FROM axvora_dead_letters WHERE axvora_dead_letters.id = axvora_outbox.id) AND (next_attempt_at IS NULL OR next_attempt_at <= {}) ORDER BY created_at LIMIT {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2)
                    );
                    let rows = sqlx::query(AssertSqlSafe(sql))
                        .bind(millis(Timestamp::now()))
                        .bind(limit)
                        .fetch_all(&self.pool)
                        .await
                        .map_err(|source| storage(source, "read pending outbox messages"))?;
                    rows.iter()
                        .map(|row| {
                            let id: String =
                                row.try_get("id").map_err(|source| storage(source, "read outbox id"))?;
                            let topic: String = row
                                .try_get("topic")
                                .map_err(|source| storage(source, "read outbox topic"))?;
                            let payload: String = row
                                .try_get("payload")
                                .map_err(|source| storage(source, "read outbox payload"))?;
                            let tenant: Option<String> = row
                                .try_get("tenant")
                                .map_err(|source| storage(source, "read outbox tenant"))?;
                            let headers: String = row
                                .try_get("headers")
                                .map_err(|source| storage(source, "read outbox headers"))?;
                            let state: String = row
                                .try_get("state")
                                .map_err(|source| storage(source, "read outbox state"))?;
                            let attempts: i64 = row
                                .try_get("attempts")
                                .map_err(|source| storage(source, "read outbox attempts"))?;
                            let created_at: i64 = row
                                .try_get("created_at")
                                .map_err(|source| storage(source, "read outbox timestamp"))?;
                            let published_at: Option<i64> = row
                                .try_get("published_at")
                                .map_err(|source| storage(source, "read outbox timestamp"))?;
                            let next_attempt_at: Option<i64> = row
                                .try_get("next_attempt_at")
                                .map_err(|source| storage(source, "read outbox timestamp"))?;
                            let last_error: Option<String> = row
                                .try_get("last_error")
                                .map_err(|source| storage(source, "read outbox error"))?;
                            Ok(OutboxMessage {
                                id: Uuid::parse_str(&id)
                                    .map_err(|source| storage(source, "parse outbox id"))?,
                                topic,
                                payload: decode_payload(&payload)?,
                                tenant,
                                headers: decode_headers(&headers)?,
                                state: parse_state(&state)?,
                                attempts: u32::try_from(attempts)
                                    .map_err(|source| storage(source, "read outbox attempts"))?,
                                created_at: timestamp(created_at, "parse outbox timestamp")?,
                                published_at: published_at
                                    .map(|value| timestamp(value, "parse outbox timestamp"))
                                    .transpose()?,
                                next_attempt_at: next_attempt_at
                                    .map(|value| timestamp(value, "parse outbox timestamp"))
                                    .transpose()?,
                                last_error,
                            })
                        })
                        .collect()
                }

                async fn mark_published(&self, id: Uuid) -> Result<(), MessagingError> {
                    let sql = format!(
                        "UPDATE axvora_outbox SET state = 'published', published_at = {}, next_attempt_at = NULL WHERE id = {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(millis(Timestamp::now()))
                        .bind(id.to_string())
                        .execute(&self.pool)
                        .await
                        .map_err(|source| storage(source, "mark outbox message published"))?;
                    if result.rows_affected() == 0 {
                        return Err(MessagingError::UnknownMessage(id));
                    }
                    Ok(())
                }

                async fn mark_failed(&self, id: Uuid) -> Result<(), MessagingError> {
                    self.mark_failed_with(id, None, "publish failed").await
                }

                async fn mark_failed_with(
                    &self,
                    id: Uuid,
                    next_attempt_at: Option<Timestamp>,
                    error: &str,
                ) -> Result<(), MessagingError> {
                    let sql = format!(
                        "UPDATE axvora_outbox SET state = 'failed', attempts = attempts + 1, next_attempt_at = {}, last_error = {} WHERE id = {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(next_attempt_at.map(millis))
                        .bind(error)
                        .bind(id.to_string())
                        .execute(&self.pool)
                        .await
                        .map_err(|source| storage(source, "mark outbox message failed"))?;
                    if result.rows_affected() == 0 {
                        return Err(MessagingError::UnknownMessage(id));
                    }
                    Ok(())
                }

                async fn mark_dead_lettered(
                    &self,
                    id: Uuid,
                    error: &str,
                ) -> Result<(), MessagingError> {
                    let sql = format!(
                        "UPDATE axvora_outbox SET state = 'dead_lettered', attempts = attempts + 1, next_attempt_at = NULL, last_error = {} WHERE id = {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2)
                    );
                    let result = sqlx::query(AssertSqlSafe(sql))
                        .bind(error)
                        .bind(id.to_string())
                        .execute(&self.pool)
                        .await
                        .map_err(|source| storage(source, "mark outbox message dead-lettered"))?;
                    if result.rows_affected() == 0 {
                        return Err(MessagingError::UnknownMessage(id));
                    }
                    Ok(())
                }

                async fn requeue_dead_letter(&self, id: Uuid) -> Result<(), MessagingError> {
                    let mut transaction = self
                        .pool
                        .begin()
                        .await
                        .map_err(|source| storage(source, "begin dead-letter requeue"))?;
                    if !self
                        .requeue_dead_letter_in(&mut transaction, id, false)
                        .await?
                    {
                        transaction
                            .rollback()
                            .await
                            .map_err(|source| storage(source, "rollback dead-letter requeue"))?;
                        return Err(MessagingError::UnknownMessage(id));
                    }
                    transaction
                        .commit()
                        .await
                        .map_err(|source| storage(source, "commit dead-letter requeue"))?;
                    Ok(())
                }
            }

            #[async_trait]
            impl TenantOutbox for Store {
                async fn enqueue_for_tenant(
                    &self,
                    tenant: &TenantId,
                    mut message: OutboxMessage,
                ) -> Result<(), MessagingError> {
                    if message
                        .tenant
                        .as_deref()
                        .is_some_and(|owner| owner != tenant.as_str())
                    {
                        return Err(MessagingError::TenantMismatch);
                    }
                    message.tenant = Some(tenant.to_string());
                    Outbox::enqueue(self, message).await
                }
            }

            #[async_trait]
            impl Inbox for Store {
                async fn record(
                    &self,
                    message_id: Uuid,
                    topic: &str,
                ) -> Result<bool, MessagingError> {
                    let result = match sqlx::query(AssertSqlSafe(DIALECT.inbox_insert()))
                        .bind(topic)
                        .bind(message_id.to_string())
                        .bind(millis(Timestamp::now()))
                        .execute(&self.pool)
                        .await
                    {
                        Ok(result) => result,
                        Err(source)
                            if DIALECT == SqlDialect::MySql && is_unique_violation(&source) =>
                        {
                            return Ok(false);
                        }
                        Err(source) => return Err(storage(source, "record inbox message")),
                    };
                    Ok(result.rows_affected() == 1)
                }

                async fn is_recorded(
                    &self,
                    message_id: Uuid,
                    topic: &str,
                ) -> Result<bool, MessagingError> {
                    let sql = format!(
                        "SELECT 1 FROM axvora_inbox WHERE topic = {} AND message_id = {} LIMIT 1",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2)
                    );
                    sqlx::query(AssertSqlSafe(sql))
                        .bind(topic)
                        .bind(message_id.to_string())
                        .fetch_optional(&self.pool)
                        .await
                        .map(|row| row.is_some())
                        .map_err(|source| storage(source, "check inbox message"))
                }
            }

            #[async_trait]
            impl TenantInbox for Store {
                async fn record_for_tenant(
                    &self,
                    tenant: &TenantId,
                    message_id: Uuid,
                    topic: &str,
                ) -> Result<bool, MessagingError> {
                    let result = match sqlx::query(AssertSqlSafe(DIALECT.tenant_inbox_insert()))
                        .bind(tenant.as_str())
                        .bind(topic)
                        .bind(message_id.to_string())
                        .bind(millis(Timestamp::now()))
                        .execute(&self.pool)
                        .await
                    {
                        Ok(result) => result,
                        Err(source)
                            if DIALECT == SqlDialect::MySql && is_unique_violation(&source) =>
                        {
                            return Ok(false);
                        }
                        Err(source) => {
                            return Err(storage(source, "record tenant inbox message"));
                        }
                    };
                    Ok(result.rows_affected() == 1)
                }

                async fn is_recorded_for_tenant(
                    &self,
                    tenant: &TenantId,
                    message_id: Uuid,
                    topic: &str,
                ) -> Result<bool, MessagingError> {
                    let sql = format!(
                        "SELECT COUNT(*) > 0 FROM axvora_inbox_tenant WHERE tenant = {} AND topic = {} AND message_id = {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2),
                        DIALECT.placeholder(3)
                    );
                    sqlx::query_scalar(AssertSqlSafe(sql))
                        .bind(tenant.as_str())
                        .bind(topic)
                        .bind(message_id.to_string())
                        .fetch_one(&self.pool)
                        .await
                        .map_err(|source| storage(source, "check tenant inbox message"))
                }
            }

            #[async_trait]
            impl DeadLetterQueue for Store {
                async fn bury(
                    &self,
                    message: &OutboxMessage,
                    error: &str,
                ) -> Result<(), MessagingError> {
                    let payload = encode_payload(&message.payload)?;
                    let headers = encode_headers(&message.headers)?;
                    let mut transaction = self
                        .pool
                        .begin()
                        .await
                        .map_err(|source| storage(source, "begin dead-letter write"))?;
                    let delete = format!(
                        "DELETE FROM axvora_dead_letters WHERE id = {}",
                        DIALECT.placeholder(1)
                    );
                    sqlx::query(AssertSqlSafe(delete))
                        .bind(message.id.to_string())
                        .execute(&mut *transaction)
                        .await
                        .map_err(|source| storage(source, "replace dead letter"))?;
                    let insert = format!(
                        "INSERT INTO axvora_dead_letters (id, topic, payload, tenant, headers, attempts, failure, dead_at) VALUES ({})",
                        DIALECT.placeholders(1, 8)
                    );
                    sqlx::query(AssertSqlSafe(insert))
                        .bind(message.id.to_string())
                        .bind(&message.topic)
                        .bind(payload)
                        .bind(&message.tenant)
                        .bind(headers)
                        .bind(i64::from(message.attempts))
                        .bind(error)
                        .bind(millis(Timestamp::now()))
                        .execute(&mut *transaction)
                        .await
                        .map_err(|source| storage(source, "bury dead letter"))?;
                    transaction
                        .commit()
                        .await
                        .map_err(|source| storage(source, "commit dead-letter write"))
                }

                async fn list(&self, limit: usize) -> Result<Vec<DeadLetter>, MessagingError> {
                    let limit = MessagingError::bindable_batch_limit(limit)?;
                    let sql = format!(
                        "SELECT id, topic, payload, tenant, headers, attempts, failure, dead_at FROM axvora_dead_letters ORDER BY dead_at LIMIT {}",
                        DIALECT.placeholder(1)
                    );
                    let rows = sqlx::query(AssertSqlSafe(sql))
                        .bind(limit)
                        .fetch_all(&self.pool)
                        .await
                        .map_err(|source| storage(source, "list dead letters"))?;
                    rows.iter()
                        .map(|row| {
                            let id: String =
                                row.try_get("id").map_err(|source| storage(source, "read dead letter id"))?;
                            let topic: String = row
                                .try_get("topic")
                                .map_err(|source| storage(source, "read dead letter topic"))?;
                            let payload: String = row
                                .try_get("payload")
                                .map_err(|source| storage(source, "read dead letter payload"))?;
                            let tenant: Option<String> = row
                                .try_get("tenant")
                                .map_err(|source| storage(source, "read dead letter tenant"))?;
                            let headers: String = row
                                .try_get("headers")
                                .map_err(|source| storage(source, "read dead letter headers"))?;
                            let attempts: i64 = row
                                .try_get("attempts")
                                .map_err(|source| storage(source, "read dead letter attempts"))?;
                            let failure: String = row
                                .try_get("failure")
                                .map_err(|source| storage(source, "read dead letter failure"))?;
                            let dead_at: i64 = row
                                .try_get("dead_at")
                                .map_err(|source| storage(source, "read dead letter timestamp"))?;
                            let id = Uuid::parse_str(&id)
                                .map_err(|source| storage(source, "parse dead letter id"))?;
                            let dead_at = timestamp(dead_at, "parse dead letter timestamp")?;
                            Ok(DeadLetter {
                                message: OutboxMessage {
                                    id,
                                    topic,
                                    payload: decode_payload(&payload)?,
                                    tenant,
                                    headers: decode_headers(&headers)?,
                                    state: DeliveryState::DeadLettered,
                                    attempts: u32::try_from(attempts)
                                        .map_err(|source| storage(source, "read dead letter attempts"))?,
                                    created_at: dead_at,
                                    published_at: None,
                                    next_attempt_at: None,
                                    last_error: Some(failure.clone()),
                                },
                                failure,
                                dead_at,
                            })
                        })
                        .collect()
                }

                async fn requeue(&self, id: Uuid) -> Result<bool, MessagingError> {
                    let mut transaction = self
                        .pool
                        .begin()
                        .await
                        .map_err(|source| storage(source, "begin dead-letter requeue"))?;
                    if !self
                        .requeue_dead_letter_in(&mut transaction, id, true)
                        .await?
                    {
                        transaction
                            .rollback()
                            .await
                            .map_err(|source| storage(source, "rollback dead-letter requeue"))?;
                        return Ok(false);
                    }
                    transaction
                        .commit()
                        .await
                        .map_err(|source| storage(source, "commit dead-letter requeue"))?;
                    Ok(true)
                }
            }
        }
    };
}

pub(super) use sql_store;
