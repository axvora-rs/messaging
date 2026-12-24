//! Durable SQL-backed job queues.
//!
//! Jobs are claimed inside a transaction, so two workers cannot take the same
//! row. PostgreSQL and MySQL additionally use `FOR UPDATE SKIP LOCKED`; SQLite
//! serializes writers, which provides the same guarantee. Expired leases are
//! reclaimable, so a crashed worker never strands a job.
//!
//! # Schema upgrades
//!
//! Call `install()` before starting workers. Version 6 changes the MySQL
//! `unique_key` column to `utf8mb4_0900_bin`, a binary, NO PAD collation.
//! This preserves case, trailing spaces and distinct Unicode sequences in
//! active-key comparisons and the unique index. SQLx connections should use
//! `utf8mb4` (the SQLx default). The installer probes representative comparisons
//! and refuses servers that lack the collation or fail the probes. Tested
//! providers include MySQL 8.4.13 and MariaDB 11.4.14. Older or differently
//! configured servers require verification before deployment.
//!
//! Back up the database and schedule the upgrade before starting the new
//! workers. The column alteration may rebuild or lock the table. Stop old
//! installers and coordinate the rollout because older versions do not take
//! the new advisory lock. New MySQL installers use one connection and a
//! nonblocking, database-specific lock. A competing installer fails and can
//! retry. The migration checks the actual column on retry, including when
//! interruption occurred after DDL or while replacing the version table.
//! MySQL atomically renames a staged version table and cleans up the old
//! table on retry. SQLite and PostgreSQL use transactional DDL for the version
//! change. MySQL DDL may wait for metadata locks. Configure a bounded
//! `lock_wait_timeout` on the application-owned pool, for example through
//! SQLx's `after_connect` hook with `SET SESSION lock_wait_timeout = ...`.
//! A cancelled client future can leave DDL running on the server. Check the
//! server state before retrying or intervening.
//! Once distinct keys have been accepted, reverting to the old collation may
//! violate the old unique index. Restore a backup or resolve conflicts before
//! a deliberate downgrade.
//!
//! The installer follows the connection-scoped locking approach in
//! [SQLx's MySQL migrator](https://github.com/transact-rs/sqlx/blob/8d44fea7e6dc80c91b4b7811f269bd38818b19e3/sqlx-mysql/src/migrate.rs#L154).
//! The existing jobs schema has its own version table and conditional legacy
//! upgrades across three providers. Adopting SQLx's separate migration ledger
//! would require a coordinated ledger conversion and would still need these
//! checks for partially applied MySQL DDL.
//!
//! MySQL documents the distinction between
//! [binary collations and the binary character set](https://dev.mysql.com/doc/refman/8.4/en/charset-binary-collations.html).

mod dialect;

pub use dialect::SqlDialect;
pub(crate) use dialect::{
    bindable_claim_limit, millis, parse_state, state_text, storage, timestamp,
};

mod backend;

use backend::sql_job_queue;
sql_job_queue!(
    feature = "sqlite",
    module = sqlite,
    dialect = SqlDialect::Sqlite,
    pool = sqlx::SqlitePool,
    database = sqlx::Sqlite,
    row = sqlx::sqlite::SqliteRow
);
sql_job_queue!(
    feature = "postgres",
    module = postgres,
    dialect = SqlDialect::Postgres,
    pool = sqlx::PgPool,
    database = sqlx::Postgres,
    row = sqlx::postgres::PgRow
);
sql_job_queue!(
    feature = "mysql",
    module = mysql,
    dialect = SqlDialect::MySql,
    pool = sqlx::MySqlPool,
    database = sqlx::MySql,
    row = sqlx::mysql::MySqlRow
);

#[cfg(all(test, feature = "sqlite"))]
#[path = "tests.rs"]
mod tests;
