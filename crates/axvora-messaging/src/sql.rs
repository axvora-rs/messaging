//! Durable SQL-backed outbox, inbox, and dead-letter storage.
//!
//! The schema is portable across SQLite, PostgreSQL, and MySQL: identifiers are
//! `VARCHAR(36)` UUIDs, timestamps are Unix milliseconds in `BIGINT`, and JSON
//! payloads are `TEXT`. Only placeholder syntax and the inbox upsert differ,
//! which [`SqlDialect`] encapsulates.
//!
//! This module does not open connections itself. Callers hand a provider pool
//! to the store so connection budgets remain owned by the application host.

use jiff::Timestamp;

use crate::{DeliveryState, MessagingError};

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

    fn inbox_insert(self) -> String {
        match self {
            Self::MySql => format!(
                "INSERT IGNORE INTO axvora_inbox (topic, message_id, consumed_at) VALUES ({})",
                self.placeholders(1, 3)
            ),
            Self::Sqlite | Self::Postgres => format!(
                "INSERT INTO axvora_inbox (topic, message_id, consumed_at) VALUES ({}) ON CONFLICT (topic, message_id) DO NOTHING",
                self.placeholders(1, 3)
            ),
        }
    }

    fn tenant_inbox_insert(self) -> String {
        match self {
            Self::MySql => format!(
                "INSERT IGNORE INTO axvora_inbox_tenant (tenant, topic, message_id, consumed_at) VALUES ({})",
                self.placeholders(1, 4)
            ),
            Self::Sqlite | Self::Postgres => format!(
                "INSERT INTO axvora_inbox_tenant (tenant, topic, message_id, consumed_at) VALUES ({}) ON CONFLICT (tenant, topic, message_id) DO NOTHING",
                self.placeholders(1, 4)
            ),
        }
    }

    /// Portable DDL. `VARCHAR` and `BIGINT` are accepted by all three providers
    /// and keep MySQL's indexable key lengths within InnoDB limits.
    pub fn ddl(self) -> &'static [&'static str] {
        &[
            "CREATE TABLE IF NOT EXISTS axvora_outbox (
                id VARCHAR(36) PRIMARY KEY,
                topic VARCHAR(255) NOT NULL,
                payload TEXT NOT NULL,
                tenant TEXT,
                headers TEXT NOT NULL,
                state VARCHAR(16) NOT NULL,
                attempts BIGINT NOT NULL,
                created_at BIGINT NOT NULL,
                published_at BIGINT,
                next_attempt_at BIGINT,
                last_error TEXT
            )",
            "CREATE INDEX IF NOT EXISTS axvora_outbox_due ON axvora_outbox (state, created_at)",
            "CREATE TABLE IF NOT EXISTS axvora_inbox (
                topic VARCHAR(255) NOT NULL,
                message_id VARCHAR(36) NOT NULL,
                consumed_at BIGINT NOT NULL,
                PRIMARY KEY (topic, message_id)
            )",
            "CREATE TABLE IF NOT EXISTS axvora_inbox_tenant (
                tenant VARCHAR(64) NOT NULL,
                topic VARCHAR(255) NOT NULL,
                message_id VARCHAR(36) NOT NULL,
                consumed_at BIGINT NOT NULL,
                PRIMARY KEY (tenant, topic, message_id)
            )",
            "CREATE TABLE IF NOT EXISTS axvora_dead_letters (
                id VARCHAR(36) PRIMARY KEY,
                topic VARCHAR(255) NOT NULL,
                payload TEXT NOT NULL,
                tenant TEXT,
                headers TEXT NOT NULL,
                attempts BIGINT NOT NULL,
                failure TEXT NOT NULL,
                dead_at BIGINT NOT NULL
            )",
        ]
    }

    fn tenant_column_upgrade(self) -> &'static [&'static str] {
        match self {
            Self::Sqlite => &[],
            Self::Postgres => &[
                "ALTER TABLE axvora_outbox ALTER COLUMN tenant TYPE TEXT",
                "ALTER TABLE axvora_dead_letters ALTER COLUMN tenant TYPE TEXT",
            ],
            Self::MySql => &[
                "ALTER TABLE axvora_outbox MODIFY tenant TEXT NULL",
                "ALTER TABLE axvora_dead_letters MODIFY tenant TEXT NULL",
            ],
        }
    }
}

fn storage(operation: &'static str) -> MessagingError {
    MessagingError::Storage(operation.to_owned())
}

fn millis(timestamp: Timestamp) -> i64 {
    timestamp.as_millisecond()
}

fn timestamp(value: i64, operation: &'static str) -> Result<Timestamp, MessagingError> {
    Timestamp::from_millisecond(value).map_err(|_| storage(operation))
}

fn state_text(state: DeliveryState) -> &'static str {
    match state {
        DeliveryState::Pending => "pending",
        DeliveryState::Published => "published",
        DeliveryState::Failed => "failed",
    }
}

fn parse_state(value: &str) -> Result<DeliveryState, MessagingError> {
    match value {
        "pending" => Ok(DeliveryState::Pending),
        "published" => Ok(DeliveryState::Published),
        "failed" => Ok(DeliveryState::Failed),
        _ => Err(storage("unknown outbox state")),
    }
}

fn encode_headers(
    headers: &std::collections::BTreeMap<String, String>,
) -> Result<String, MessagingError> {
    serde_json::to_string(headers).map_err(|_| storage("encode outbox headers"))
}

fn decode_headers(
    value: &str,
) -> Result<std::collections::BTreeMap<String, String>, MessagingError> {
    serde_json::from_str(value).map_err(|_| storage("decode outbox headers"))
}

fn encode_payload(payload: &serde_json::Value) -> Result<String, MessagingError> {
    serde_json::to_string(payload).map_err(|_| storage("encode outbox payload"))
}

fn decode_payload(value: &str) -> Result<serde_json::Value, MessagingError> {
    serde_json::from_str(value).map_err(|_| storage("decode outbox payload"))
}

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
                millis, parse_state, state_text, storage, timestamp,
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
                        .map_err(|_| storage("enqueue outbox message in transaction"))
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
                    let result = sqlx::query(AssertSqlSafe(DIALECT.inbox_insert()))
                        .bind(topic)
                        .bind(message_id.to_string())
                        .bind(millis(Timestamp::now()))
                        .execute(&mut **transaction)
                        .await
                        .map_err(|_| storage("record inbox message in transaction"))?;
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
                    let result = sqlx::query(AssertSqlSafe(DIALECT.tenant_inbox_insert()))
                        .bind(tenant.as_str())
                        .bind(topic)
                        .bind(message_id.to_string())
                        .bind(millis(Timestamp::now()))
                        .execute(&mut **transaction)
                        .await
                        .map_err(|_| storage("record tenant inbox message in transaction"))?;
                    Ok(result.rows_affected() == 1)
                }

                /// Creates the required tables and indexes. Idempotent.
                pub async fn install(&self) -> Result<(), MessagingError> {
                    for statement in DIALECT.ddl() {
                        sqlx::query(*statement)
                            .execute(&self.pool)
                            .await
                            .map_err(|_| storage("install messaging schema"))?;
                    }
                    for statement in DIALECT.tenant_column_upgrade() {
                        sqlx::query(*statement)
                            .execute(&self.pool)
                            .await
                            .map_err(|_| storage("widen messaging tenant columns"))?;
                    }
                    Ok(())
                }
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
                        .map_err(|_| storage("enqueue outbox message"))
                }

                async fn pending(&self, limit: usize) -> Result<Vec<OutboxMessage>, MessagingError> {
                    let sql = format!(
                        "SELECT id, topic, payload, tenant, headers, state, attempts, created_at, published_at, next_attempt_at, last_error FROM axvora_outbox WHERE state <> 'published' AND (next_attempt_at IS NULL OR next_attempt_at <= {}) ORDER BY created_at LIMIT {}",
                        DIALECT.placeholder(1),
                        DIALECT.placeholder(2)
                    );
                    let rows = sqlx::query(AssertSqlSafe(sql))
                        .bind(millis(Timestamp::now()))
                        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
                        .fetch_all(&self.pool)
                        .await
                        .map_err(|_| storage("read pending outbox messages"))?;
                    rows.iter()
                        .map(|row| {
                            let id: String =
                                row.try_get("id").map_err(|_| storage("read outbox id"))?;
                            let topic: String = row
                                .try_get("topic")
                                .map_err(|_| storage("read outbox topic"))?;
                            let payload: String = row
                                .try_get("payload")
                                .map_err(|_| storage("read outbox payload"))?;
                            let tenant: Option<String> = row
                                .try_get("tenant")
                                .map_err(|_| storage("read outbox tenant"))?;
                            let headers: String = row
                                .try_get("headers")
                                .map_err(|_| storage("read outbox headers"))?;
                            let state: String = row
                                .try_get("state")
                                .map_err(|_| storage("read outbox state"))?;
                            let attempts: i64 = row
                                .try_get("attempts")
                                .map_err(|_| storage("read outbox attempts"))?;
                            let created_at: i64 = row
                                .try_get("created_at")
                                .map_err(|_| storage("read outbox timestamp"))?;
                            let published_at: Option<i64> = row
                                .try_get("published_at")
                                .map_err(|_| storage("read outbox timestamp"))?;
                            let next_attempt_at: Option<i64> = row
                                .try_get("next_attempt_at")
                                .map_err(|_| storage("read outbox timestamp"))?;
                            let last_error: Option<String> = row
                                .try_get("last_error")
                                .map_err(|_| storage("read outbox error"))?;
                            Ok(OutboxMessage {
                                id: Uuid::parse_str(&id)
                                    .map_err(|_| storage("parse outbox id"))?,
                                topic,
                                payload: decode_payload(&payload)?,
                                tenant,
                                headers: decode_headers(&headers)?,
                                state: parse_state(&state)?,
                                attempts: u32::try_from(attempts)
                                    .map_err(|_| storage("read outbox attempts"))?,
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
                        .map_err(|_| storage("mark outbox message published"))?;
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
                        .map_err(|_| storage("mark outbox message failed"))?;
                    if result.rows_affected() == 0 {
                        return Err(MessagingError::UnknownMessage(id));
                    }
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
                    let result = sqlx::query(AssertSqlSafe(DIALECT.inbox_insert()))
                        .bind(topic)
                        .bind(message_id.to_string())
                        .bind(millis(Timestamp::now()))
                        .execute(&self.pool)
                        .await
                        .map_err(|_| storage("record inbox message"))?;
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
                        .map_err(|_| storage("check inbox message"))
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
                    let result = sqlx::query(AssertSqlSafe(DIALECT.tenant_inbox_insert()))
                        .bind(tenant.as_str())
                        .bind(topic)
                        .bind(message_id.to_string())
                        .bind(millis(Timestamp::now()))
                        .execute(&self.pool)
                        .await
                        .map_err(|_| storage("record tenant inbox message"))?;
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
                        .map_err(|_| storage("check tenant inbox message"))
                }
            }

            #[async_trait]
            impl DeadLetterQueue for Store {
                async fn bury(
                    &self,
                    message: &OutboxMessage,
                    error: &str,
                ) -> Result<(), MessagingError> {
                    let delete = format!(
                        "DELETE FROM axvora_dead_letters WHERE id = {}",
                        DIALECT.placeholder(1)
                    );
                    sqlx::query(AssertSqlSafe(delete))
                        .bind(message.id.to_string())
                        .execute(&self.pool)
                        .await
                        .map_err(|_| storage("replace dead letter"))?;
                    let insert = format!(
                        "INSERT INTO axvora_dead_letters (id, topic, payload, tenant, headers, attempts, failure, dead_at) VALUES ({})",
                        DIALECT.placeholders(1, 8)
                    );
                    sqlx::query(AssertSqlSafe(insert))
                        .bind(message.id.to_string())
                        .bind(&message.topic)
                        .bind(encode_payload(&message.payload)?)
                        .bind(&message.tenant)
                        .bind(encode_headers(&message.headers)?)
                        .bind(i64::from(message.attempts))
                        .bind(error)
                        .bind(millis(Timestamp::now()))
                        .execute(&self.pool)
                        .await
                        .map(|_| ())
                        .map_err(|_| storage("bury dead letter"))
                }

                async fn list(&self, limit: usize) -> Result<Vec<DeadLetter>, MessagingError> {
                    let sql = format!(
                        "SELECT id, topic, payload, tenant, headers, attempts, failure, dead_at FROM axvora_dead_letters ORDER BY dead_at LIMIT {}",
                        DIALECT.placeholder(1)
                    );
                    let rows = sqlx::query(AssertSqlSafe(sql))
                        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
                        .fetch_all(&self.pool)
                        .await
                        .map_err(|_| storage("list dead letters"))?;
                    rows.iter()
                        .map(|row| {
                            let id: String =
                                row.try_get("id").map_err(|_| storage("read dead letter id"))?;
                            let topic: String = row
                                .try_get("topic")
                                .map_err(|_| storage("read dead letter topic"))?;
                            let payload: String = row
                                .try_get("payload")
                                .map_err(|_| storage("read dead letter payload"))?;
                            let tenant: Option<String> = row
                                .try_get("tenant")
                                .map_err(|_| storage("read dead letter tenant"))?;
                            let headers: String = row
                                .try_get("headers")
                                .map_err(|_| storage("read dead letter headers"))?;
                            let attempts: i64 = row
                                .try_get("attempts")
                                .map_err(|_| storage("read dead letter attempts"))?;
                            let failure: String = row
                                .try_get("failure")
                                .map_err(|_| storage("read dead letter failure"))?;
                            let dead_at: i64 = row
                                .try_get("dead_at")
                                .map_err(|_| storage("read dead letter timestamp"))?;
                            let id = Uuid::parse_str(&id)
                                .map_err(|_| storage("parse dead letter id"))?;
                            let dead_at = timestamp(dead_at, "parse dead letter timestamp")?;
                            Ok(DeadLetter {
                                message: OutboxMessage {
                                    id,
                                    topic,
                                    payload: decode_payload(&payload)?,
                                    tenant,
                                    headers: decode_headers(&headers)?,
                                    state: DeliveryState::Failed,
                                    attempts: u32::try_from(attempts)
                                        .map_err(|_| storage("read dead letter attempts"))?,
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
                    let update = format!(
                        "UPDATE axvora_outbox SET state = 'pending', attempts = 0, next_attempt_at = NULL WHERE id = {}",
                        DIALECT.placeholder(1)
                    );
                    let updated = sqlx::query(AssertSqlSafe(update))
                        .bind(id.to_string())
                        .execute(&self.pool)
                        .await
                        .map_err(|_| storage("requeue outbox message"))?;
                    if updated.rows_affected() == 0 {
                        return Ok(false);
                    }
                    let delete = format!(
                        "DELETE FROM axvora_dead_letters WHERE id = {}",
                        DIALECT.placeholder(1)
                    );
                    sqlx::query(AssertSqlSafe(delete))
                        .bind(id.to_string())
                        .execute(&self.pool)
                        .await
                        .map_err(|_| storage("remove requeued dead letter"))?;
                    Ok(true)
                }
            }
        }
    };
}

sql_store!(
    feature = "sqlite",
    module = sqlite,
    dialect = SqlDialect::Sqlite,
    pool = sqlx::SqlitePool,
    database = sqlx::Sqlite
);
sql_store!(
    feature = "postgres",
    module = postgres,
    dialect = SqlDialect::Postgres,
    pool = sqlx::PgPool,
    database = sqlx::Postgres
);
sql_store!(
    feature = "mysql",
    module = mysql,
    dialect = SqlDialect::MySql,
    pool = sqlx::MySqlPool,
    database = sqlx::MySql
);

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::sqlite::Store;
    use crate::{
        DeadLetterQueue, Inbox, Outbox, OutboxMessage, PublishContext, Publisher, RelayConfig,
        TenantInbox, TenantOutbox, relay_once,
    };
    use async_trait::async_trait;
    use axvora_tenancy::TenantId;
    use jiff::Timestamp;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use uuid::Uuid;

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

    struct TogglePublisher {
        fail: AtomicBool,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl Publisher for TogglePublisher {
        async fn publish(
            &self,
            _context: &PublishContext,
            _payload: &serde_json::Value,
        ) -> Result<(), crate::MessagingError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail.load(Ordering::SeqCst) {
                Err(crate::MessagingError::Publish("broker down".to_owned()))
            } else {
                Ok(())
            }
        }

        async fn ack(&self, _message_id: Uuid) -> Result<(), crate::MessagingError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn sql_outbox_round_trips_and_respects_retry_schedule() {
        let store = store().await;
        let message = OutboxMessage::new("orders.created", serde_json::json!({"id": 1}))
            .with_tenant("acme")
            .with_header("trace", "abc");
        let id = message.id;
        store
            .enqueue(message)
            .await
            .unwrap_or_else(|error| panic!("{error}"));

        let pending = store
            .pending(10)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, id);
        assert_eq!(pending[0].tenant.as_deref(), Some("acme"));
        assert_eq!(
            pending[0].headers.get("trace").map(String::as_str),
            Some("abc")
        );

        let future = Timestamp::now()
            .saturating_add(jiff::SignedDuration::from_secs(60))
            .unwrap_or(Timestamp::MAX);
        store
            .mark_failed_with(id, Some(future), "broker down")
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(
            store
                .pending(10)
                .await
                .unwrap_or_else(|error| panic!("{error}"))
                .is_empty(),
            "not-yet-due retries must not be delivered"
        );

        store
            .mark_published(id)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(
            store
                .pending(10)
                .await
                .unwrap_or_else(|error| panic!("{error}"))
                .is_empty()
        );
    }

    #[tokio::test]
    async fn tenant_outbox_enqueues_verified_tenant_in_business_transaction() {
        let store = store().await;
        let tenant = TenantId::new("a".repeat(40)).unwrap_or_else(|error| panic!("{error}"));
        let mut transaction = store
            .pool()
            .begin()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let message = OutboxMessage::new("orders.created", serde_json::json!({"id": 7}));
        store
            .enqueue_in_for_tenant(&mut transaction, &tenant, message)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        transaction
            .commit()
            .await
            .unwrap_or_else(|error| panic!("{error}"));

        let pending = store.pending(10).await.unwrap_or_default();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].tenant.as_deref(), Some(tenant.as_str()));
        store
            .enqueue_for_tenant(
                &tenant,
                OutboxMessage::new("orders.created", serde_json::json!({"id": 8})),
            )
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            store
                .enqueue_for_tenant(
                    &tenant,
                    OutboxMessage::new("orders.created", serde_json::json!({}))
                        .with_tenant("globex"),
                )
                .await,
            Err(crate::MessagingError::TenantMismatch)
        );
        assert_eq!(store.pending(10).await.unwrap_or_default().len(), 2);
    }

    #[tokio::test]
    async fn tenant_inbox_deduplicates_per_tenant_and_topic() {
        let store = store().await;
        let acme = TenantId::new("acme").unwrap_or_else(|error| panic!("{error}"));
        let globex = TenantId::new("globex").unwrap_or_else(|error| panic!("{error}"));
        let id = Uuid::new_v4();
        assert!(
            store
                .record_for_tenant(&acme, id, "orders.created")
                .await
                .unwrap_or(false)
        );
        assert!(
            store
                .record_for_tenant(&globex, id, "orders.created")
                .await
                .unwrap_or(false)
        );
        assert!(
            !store
                .record_for_tenant(&acme, id, "orders.created")
                .await
                .unwrap_or(true)
        );
        assert!(
            store
                .is_recorded_for_tenant(&acme, id, "orders.created")
                .await
                .unwrap_or(false)
        );
        assert!(
            !store
                .is_recorded_for_tenant(&acme, id, "orders.cancelled")
                .await
                .unwrap_or(true)
        );

        let rolled_back_id = Uuid::new_v4();
        let mut transaction = store
            .pool()
            .begin()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(
            store
                .record_in_for_tenant(&mut transaction, &acme, rolled_back_id, "orders.created")
                .await
                .unwrap_or(false)
        );
        transaction
            .rollback()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(
            !store
                .is_recorded_for_tenant(&acme, rolled_back_id, "orders.created")
                .await
                .unwrap_or(true)
        );
    }

    #[tokio::test]
    async fn outbox_message_commits_or_rolls_back_with_business_transaction() {
        let store = store().await;
        sqlx::query("CREATE TABLE orders (id INTEGER PRIMARY KEY)")
            .execute(store.pool())
            .await
            .unwrap_or_else(|error| panic!("{error}"));

        let rolled_back = OutboxMessage::new("orders.created", serde_json::json!({"id": 1}));
        let mut transaction = store
            .pool()
            .begin()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        sqlx::query("INSERT INTO orders (id) VALUES (1)")
            .execute(&mut *transaction)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        store
            .enqueue_in(&mut transaction, rolled_back)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        transaction
            .rollback()
            .await
            .unwrap_or_else(|error| panic!("{error}"));

        let order_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM orders")
            .fetch_one(store.pool())
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(order_count, 0);
        assert!(
            store
                .pending(10)
                .await
                .unwrap_or_else(|error| panic!("{error}"))
                .is_empty()
        );

        let mut transaction = store
            .pool()
            .begin()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        sqlx::query("INSERT INTO orders (id) VALUES (2)")
            .execute(&mut *transaction)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        store
            .enqueue_in(
                &mut transaction,
                OutboxMessage::new("orders.created", serde_json::json!({"id": 2})),
            )
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        transaction
            .commit()
            .await
            .unwrap_or_else(|error| panic!("{error}"));

        let order_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM orders")
            .fetch_one(store.pool())
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(order_count, 1);
        assert_eq!(
            store
                .pending(10)
                .await
                .unwrap_or_else(|error| panic!("{error}"))
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn sql_inbox_suppresses_duplicates() {
        let store = store().await;
        let id = Uuid::new_v4();
        assert!(
            store
                .record(id, "orders.created")
                .await
                .unwrap_or_else(|error| panic!("{error}"))
        );
        assert!(
            !store
                .record(id, "orders.created")
                .await
                .unwrap_or_else(|error| panic!("{error}"))
        );
        assert!(
            store
                .record(id, "orders.updated")
                .await
                .unwrap_or_else(|error| panic!("{error}")),
            "the same message id on another topic is a distinct delivery"
        );
    }

    #[tokio::test]
    async fn inbox_deduplication_commits_or_rolls_back_with_business_transaction() {
        let store = store().await;
        let id = Uuid::new_v4();
        let mut transaction = store
            .pool()
            .begin()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(
            store
                .record_in(&mut transaction, id, "orders.created")
                .await
                .unwrap_or_else(|error| panic!("{error}"))
        );
        transaction
            .rollback()
            .await
            .unwrap_or_else(|error| panic!("{error}"));

        let mut transaction = store
            .pool()
            .begin()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(
            store
                .record_in(&mut transaction, id, "orders.created")
                .await
                .unwrap_or_else(|error| panic!("{error}"))
        );
        transaction
            .commit()
            .await
            .unwrap_or_else(|error| panic!("{error}"));

        let mut transaction = store
            .pool()
            .begin()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(
            !store
                .record_in(&mut transaction, id, "orders.created")
                .await
                .unwrap_or_else(|error| panic!("{error}"))
        );
        transaction
            .rollback()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
    }

    #[tokio::test]
    async fn sql_dead_letters_can_be_listed_and_requeued() {
        let store = store().await;
        let message = OutboxMessage::new("orders.created", serde_json::json!({"id": 2}));
        let id = message.id;
        store
            .enqueue(message.clone())
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        store
            .bury(&message, "poison")
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let letters = store
            .list(10)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(letters.len(), 1);
        assert_eq!(letters[0].failure, "poison");
        assert!(
            store
                .requeue(id)
                .await
                .unwrap_or_else(|error| panic!("{error}"))
        );
        assert!(
            store
                .list(10)
                .await
                .unwrap_or_else(|error| panic!("{error}"))
                .is_empty()
        );
        let pending = store
            .pending(10)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].attempts, 0);
    }

    #[tokio::test]
    async fn relay_retries_outages_then_buries_exhausted_messages() {
        let store = store().await;
        let dead = crate::MemoryDeadLetterQueue::new();
        let publisher = TogglePublisher {
            fail: AtomicBool::new(true),
            calls: AtomicUsize::new(0),
        };
        let config = RelayConfig {
            batch: 10,
            max_attempts: 2,
            base_backoff: std::time::Duration::from_millis(1),
            max_backoff: std::time::Duration::from_millis(1),
        };
        store
            .enqueue(OutboxMessage::new("orders.created", serde_json::json!({})))
            .await
            .unwrap_or_else(|error| panic!("{error}"));

        let first = relay_once(&store, &dead, &publisher, &config)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(first.retried, 1);
        assert_eq!(dead.len(), 0);

        // The retry delay is fully jittered within 1ms, so wait it out.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let second = relay_once(&store, &dead, &publisher, &config)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(second.dead_lettered, 1);
        assert_eq!(dead.len(), 1);

        publisher.fail.store(false, Ordering::SeqCst);
        let parked = dead
            .list(1)
            .await
            .unwrap_or_default()
            .first()
            .map(|entry| entry.message.id)
            .unwrap_or_default();
        assert!(dead.requeue(parked).await.unwrap_or_default());
        let third = relay_once(&store, &dead, &publisher, &config)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(third.published, 1);
    }
}
