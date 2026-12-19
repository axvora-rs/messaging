//! Durable SQL-backed outbox, inbox, and dead-letter storage.
//!
//! The schema is portable across SQLite, PostgreSQL, and MySQL. Identifiers are
//! `VARCHAR(36)` UUIDs, timestamps are Unix milliseconds in `BIGINT`, and JSON
//! payloads are `TEXT`. [`SqlDialect`] encapsulates provider-specific SQL.
//!
//! MySQL schema version 2 uses `utf8mb4_0900_bin` for inbox topics, preserving
//! case, trailing spaces and distinct Unicode sequences. It requires a server
//! with that collation and its NO PAD behavior. MySQL 8.4.13 and MariaDB
//! 11.4.14 were verified. Installation fails if the collation is unavailable
//! or fails the semantic check. SQLite and PostgreSQL remain on version 1.
//!
//! MySQL upgrades can rebuild inbox tables and implicitly commit DDL. Plan
//! sufficient maintenance time and disk space, and upgrade older application
//! instances before they call `install` against the new schema. Concurrent
//! installers fail promptly when the migration lock is held and can retry.
//! An interrupted upgrade can be resumed by calling `install` again.
//! Configure a bounded MySQL session `lock_wait_timeout` on the application-owned
//! pool, for example in SQLx's `after_connect` hook. DDL can wait for metadata
//! locks, and cancellation of the caller does not guarantee that the server
//! has stopped an already submitted statement.
//!
//! This module does not open connections itself. Callers hand a provider pool
//! to the store so connection budgets remain owned by the application host.

mod codec;
mod mysql_migration;

pub use codec::SqlDialect;
use codec::{
    decode_headers, decode_payload, encode_headers, encode_payload, is_unique_violation, millis,
    parse_state, state_text, storage, storage_message, timestamp,
};

mod backend;
use backend::sql_store;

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
mod tests;
