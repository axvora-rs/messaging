use jiff::Timestamp;

use crate::{DeliveryState, MessagingError};

const OUTBOX_DDL: &str = "CREATE TABLE IF NOT EXISTS axvora_outbox (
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
            )";
const INBOX_DDL: &str = "CREATE TABLE IF NOT EXISTS axvora_inbox (
                topic VARCHAR(255) NOT NULL,
                message_id VARCHAR(36) NOT NULL,
                consumed_at BIGINT NOT NULL,
                PRIMARY KEY (topic, message_id)
            )";
const TENANT_INBOX_DDL: &str = "CREATE TABLE IF NOT EXISTS axvora_inbox_tenant (
                tenant VARCHAR(64) NOT NULL,
                topic VARCHAR(255) NOT NULL,
                message_id VARCHAR(36) NOT NULL,
                consumed_at BIGINT NOT NULL,
                PRIMARY KEY (tenant, topic, message_id)
            )";
const DEAD_LETTERS_DDL: &str = "CREATE TABLE IF NOT EXISTS axvora_dead_letters (
                id VARCHAR(36) PRIMARY KEY,
                topic VARCHAR(255) NOT NULL,
                payload TEXT NOT NULL,
                tenant TEXT,
                headers TEXT NOT NULL,
                attempts BIGINT NOT NULL,
                failure TEXT NOT NULL,
                dead_at BIGINT NOT NULL
            )";

/// SQL syntax differences between the supported relational providers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqlDialect {
    Sqlite,
    Postgres,
    MySql,
}

impl SqlDialect {
    pub(super) fn placeholder(self, index: usize) -> String {
        match self {
            Self::Postgres => format!("${index}"),
            Self::Sqlite | Self::MySql => "?".to_owned(),
        }
    }

    pub(super) fn placeholders(self, start: usize, count: usize) -> String {
        (start..start + count)
            .map(|index| self.placeholder(index))
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub(super) fn inbox_insert(self) -> String {
        match self {
            Self::MySql => format!(
                "INSERT INTO axvora_inbox (topic, message_id, consumed_at) VALUES ({})",
                self.placeholders(1, 3)
            ),
            Self::Sqlite | Self::Postgres => format!(
                "INSERT INTO axvora_inbox (topic, message_id, consumed_at) VALUES ({}) ON CONFLICT (topic, message_id) DO NOTHING",
                self.placeholders(1, 3)
            ),
        }
    }

    pub(super) fn tenant_inbox_insert(self) -> String {
        match self {
            Self::MySql => format!(
                "INSERT INTO axvora_inbox_tenant (tenant, topic, message_id, consumed_at) VALUES ({})",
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
    ///
    /// Indexes are created separately *after* legacy
    /// tenant-column widening in the versioned migration, so upgrading a
    /// pre-version table never indexes a missing column.
    pub fn ddl(self) -> &'static [&'static str] {
        match self {
            Self::MySql => &[
                OUTBOX_DDL,
                "CREATE TABLE IF NOT EXISTS axvora_inbox (
                    topic VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
                    message_id VARCHAR(36) NOT NULL,
                    consumed_at BIGINT NOT NULL,
                    PRIMARY KEY (topic, message_id)
                )",
                "CREATE TABLE IF NOT EXISTS axvora_inbox_tenant (
                    tenant VARCHAR(64) NOT NULL,
                    topic VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL,
                    message_id VARCHAR(36) NOT NULL,
                    consumed_at BIGINT NOT NULL,
                    PRIMARY KEY (tenant, topic, message_id)
                )",
                DEAD_LETTERS_DDL,
            ],
            Self::Sqlite | Self::Postgres => {
                &[OUTBOX_DDL, INBOX_DDL, TENANT_INBOX_DDL, DEAD_LETTERS_DDL]
            }
        }
    }

    /// Index DDL, applied only after legacy tenant columns have been widened
    /// by the versioned migration in `install()`.
    pub(super) fn index_ddl(self) -> &'static [&'static str] {
        // MySQL has no CREATE INDEX IF NOT EXISTS (verified against live
        // MySQL 8.4 in axvora-jobs); `install()` existence-checks instead.
        match self {
            Self::MySql => &["CREATE INDEX axvora_outbox_due ON axvora_outbox (state, created_at)"],
            Self::Sqlite | Self::Postgres => &[
                "CREATE INDEX IF NOT EXISTS axvora_outbox_due ON axvora_outbox (state, created_at)",
            ],
        }
    }

    /// Version record for the messaging schema (see `Store::install`).
    pub(super) fn schema_ddl(self) -> &'static str {
        match self {
            Self::MySql => {
                "CREATE TABLE IF NOT EXISTS axvora_messaging_schema (version BIGINT PRIMARY KEY CHECK (version = 2))"
            }
            Self::Sqlite | Self::Postgres => {
                "CREATE TABLE IF NOT EXISTS axvora_messaging_schema (version BIGINT PRIMARY KEY CHECK (version = 1))"
            }
        }
    }

    /// Idempotent version record insert for this dialect.
    pub(super) fn record_version_sql(self) -> &'static str {
        match self {
            Self::MySql => {
                "INSERT INTO axvora_messaging_schema (version) VALUES (2) ON DUPLICATE KEY UPDATE version = version"
            }
            Self::Sqlite | Self::Postgres => {
                "INSERT INTO axvora_messaging_schema (version) VALUES (1) ON CONFLICT DO NOTHING"
            }
        }
    }

    pub(super) fn schema_version(self) -> i64 {
        match self {
            Self::MySql => 2,
            Self::Sqlite | Self::Postgres => 1,
        }
    }

    pub(super) fn tenant_column_upgrade(self) -> &'static [&'static str] {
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

pub(super) fn is_unique_violation(error: &sqlx::Error) -> bool {
    error.as_database_error().is_some_and(|database_error| {
        database_error.kind() == sqlx::error::ErrorKind::UniqueViolation
    })
}

pub(super) fn storage<E>(source: E, operation: &'static str) -> MessagingError
where
    E: std::error::Error + Send + Sync + 'static,
{
    MessagingError::Storage {
        operation,
        source: Box::new(source),
    }
}

pub(super) fn storage_message(operation: &'static str, message: &'static str) -> MessagingError {
    storage(
        std::io::Error::new(std::io::ErrorKind::InvalidData, message),
        operation,
    )
}

pub(super) fn millis(timestamp: Timestamp) -> i64 {
    timestamp.as_millisecond()
}

pub(super) fn timestamp(value: i64, operation: &'static str) -> Result<Timestamp, MessagingError> {
    Timestamp::from_millisecond(value).map_err(|source| storage(source, operation))
}

pub(super) fn state_text(state: DeliveryState) -> &'static str {
    match state {
        DeliveryState::Pending => "pending",
        DeliveryState::Published => "published",
        DeliveryState::Failed => "failed",
        DeliveryState::DeadLettered => "dead_lettered",
    }
}

pub(super) fn parse_state(value: &str) -> Result<DeliveryState, MessagingError> {
    match value {
        "pending" => Ok(DeliveryState::Pending),
        "published" => Ok(DeliveryState::Published),
        "failed" => Ok(DeliveryState::Failed),
        "dead_lettered" => Ok(DeliveryState::DeadLettered),
        _ => Err(storage_message(
            "parse outbox state",
            "unknown outbox state",
        )),
    }
}

pub(super) fn encode_headers(
    headers: &std::collections::BTreeMap<String, String>,
) -> Result<String, MessagingError> {
    serde_json::to_string(headers).map_err(|source| storage(source, "encode outbox headers"))
}

pub(super) fn decode_headers(
    value: &str,
) -> Result<std::collections::BTreeMap<String, String>, MessagingError> {
    serde_json::from_str(value).map_err(|source| storage(source, "decode outbox headers"))
}

pub(super) fn encode_payload(payload: &serde_json::Value) -> Result<String, MessagingError> {
    serde_json::to_string(payload).map_err(|source| storage(source, "encode outbox payload"))
}

pub(super) fn decode_payload(value: &str) -> Result<serde_json::Value, MessagingError> {
    serde_json::from_str(value).map_err(|source| storage(source, "decode outbox payload"))
}
