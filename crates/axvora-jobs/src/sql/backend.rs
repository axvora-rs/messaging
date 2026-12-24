mod install;
pub(crate) use install::install_methods;
mod schema;
pub(crate) use schema::schema_methods;
mod unique_key;
pub(crate) use unique_key::unique_key_methods;
mod version;
pub(crate) use version::version_methods;
mod dependents;
pub(crate) use dependents::dependent_methods;
mod transactional;
pub(crate) use transactional::transactional_methods;
mod claims;
pub(crate) use claims::claim_methods;
mod queue;
pub(crate) use queue::queue_impl;
mod tenant;
pub(crate) use tenant::tenant_impl;

macro_rules! sql_job_queue {
    (
        feature = $feature:literal,
        module = $module:ident,
        dialect = $dialect:expr,
        pool = $pool:ty,
        database = $database:ty,
        row = $row:ty
    ) => {
        #[cfg(feature = $feature)]
        pub mod $module {
            use super::{
                SqlDialect, bindable_claim_limit, millis, parse_state, state_text, storage,
                timestamp,
            };
            use crate::{Job, JobError, JobQueue, JobState, RetryPolicy, TenantJobQueue, validate_trace_context, validate_unique_key};
            use axvora_tenancy::TenantId;
            use async_trait::async_trait;
            use jiff::Timestamp;
            use sqlx::{AssertSqlSafe, Row, Transaction};
            use std::time::Duration;
            use uuid::Uuid;

            type JobConnection = <$database as sqlx::Database>::Connection;

            const DIALECT: SqlDialect = $dialect;
            const COLUMNS: &str = "id, kind, payload, state, attempts, max_attempts, created_at, scheduled_for, lease_until, last_error, priority, unique_key, progress, progress_message, tenant_id, batch_id, depends_on, traceparent, tracestate";

            /// Durable job queue over one pool.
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

                $crate::sql::backend::install_methods!();
                $crate::sql::backend::schema_methods!();
                $crate::sql::backend::unique_key_methods!();
                $crate::sql::backend::version_methods!();
                $crate::sql::backend::dependent_methods!($pool, $row);
                $crate::sql::backend::transactional_methods!($database);
                $crate::sql::backend::claim_methods!();
            }

            $crate::sql::backend::queue_impl!();

            $crate::sql::backend::tenant_impl!();
        }
    };
}

pub(super) use sql_job_queue;
