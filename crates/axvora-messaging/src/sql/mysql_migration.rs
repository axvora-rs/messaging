// The same store macro serves three different SQLx connection types.
macro_rules! mysql_migration_methods {
    (mysql, $database:ty) => {
        async fn migrate_mysql(
            &self,
            connection: &mut <$database as sqlx::Database>::Connection,
        ) -> Result<(), MessagingError> {
            crate::sql::mysql_migration::upgrade(connection).await
        }

        async fn cleanup_mysql_migration(
            &self,
            connection: &mut <$database as sqlx::Database>::Connection,
        ) -> Result<(), MessagingError> {
            crate::sql::mysql_migration::cleanup(connection).await
        }
    };
    ($other:ident, $database:ty) => {
        async fn migrate_mysql(
            &self,
            _connection: &mut <$database as sqlx::Database>::Connection,
        ) -> Result<(), MessagingError> {
            Ok(())
        }

        async fn cleanup_mysql_migration(
            &self,
            _connection: &mut <$database as sqlx::Database>::Connection,
        ) -> Result<(), MessagingError> {
            Ok(())
        }
    };
}

pub(super) use mysql_migration_methods;

#[cfg(feature = "mysql")]
mod migration {
    use super::super::codec::{storage, storage_message};
    use crate::MessagingError;
    use sqlx::MySqlConnection;

    const TOPIC_TABLES: [(&str, &str); 2] = [
        (
            "axvora_inbox",
            "ALTER TABLE axvora_inbox MODIFY COLUMN topic VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL",
        ),
        (
            "axvora_inbox_tenant",
            "ALTER TABLE axvora_inbox_tenant MODIFY COLUMN topic VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NOT NULL",
        ),
    ];

    struct TopicColumn {
        data_type: String,
        length: Option<i64>,
        charset: Option<String>,
        collation: Option<String>,
        nullable: String,
    }

    type TopicColumnRow = (String, Option<i64>, Option<String>, Option<String>, String);

    impl TopicColumn {
        fn has_legacy_shape(&self) -> bool {
            self.data_type == "varchar"
                && self.length == Some(255)
                && self.nullable == "NO"
                && self
                    .charset
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
                && self
                    .collation
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
        }

        fn is_exact(&self) -> bool {
            self.has_legacy_shape()
                && self.charset.as_deref() == Some("utf8mb4")
                && matches!(
                    self.collation.as_deref(),
                    Some("utf8mb4_0900_bin" | "utf8mb4_nopad_bin")
                )
        }
    }

    async fn topic_column(
        connection: &mut MySqlConnection,
        table: &str,
    ) -> Result<TopicColumn, MessagingError> {
        let row: Option<TopicColumnRow> = sqlx::query_as(
            "SELECT DATA_TYPE, CAST(CHARACTER_MAXIMUM_LENGTH AS SIGNED),
                        CHARACTER_SET_NAME, COLLATION_NAME, IS_NULLABLE
                 FROM INFORMATION_SCHEMA.COLUMNS
                 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = 'topic'",
        )
        .bind(table)
        .fetch_optional(&mut *connection)
        .await
        .map_err(|source| storage(source, "inspect messaging topic column"))?;
        let Some((data_type, length, charset, collation, nullable)) = row else {
            return Err(MessagingError::SchemaMismatch);
        };
        Ok(TopicColumn {
            data_type,
            length,
            charset,
            collation,
            nullable,
        })
    }

    async fn validate_topics(connection: &mut MySqlConnection) -> Result<(), MessagingError> {
        for (table, _) in TOPIC_TABLES {
            if !topic_column(connection, table).await?.is_exact() {
                return Err(MessagingError::SchemaMismatch);
            }
        }
        Ok(())
    }

    // utf8mb4_0900_bin compares UTF-8 bytes and uses NO PAD semantics.
    // MySQL added it in 8.0.17. MariaDB's alias was corrected in 11.4.6.
    // https://dev.mysql.com/doc/relnotes/mysql/8.0/en/news-8-0-17.html
    // https://mariadb.com/docs/release-notes/community-server/changelogs/11.4/11.4.6
    async fn check_collation(connection: &mut MySqlConnection) -> Result<(), MessagingError> {
        let equivalent: i64 = sqlx::query_scalar(
            "SELECT
                (CONVERT(0x61 USING utf8mb4) COLLATE utf8mb4_0900_bin = CONVERT(0x41 USING utf8mb4))
                OR (CONVERT(0x61 USING utf8mb4) COLLATE utf8mb4_0900_bin = CONVERT(0x6120 USING utf8mb4))
                OR (CONVERT(0x65 USING utf8mb4) COLLATE utf8mb4_0900_bin = CONVERT(0xC3A9 USING utf8mb4))
                OR (CONVERT(0xC3A9 USING utf8mb4) COLLATE utf8mb4_0900_bin = CONVERT(0x65CC81 USING utf8mb4))",
        )
        .fetch_one(&mut *connection)
        .await
        .map_err(|source| storage(source, "check messaging topic collation"))?;
        if equivalent != 0 {
            return Err(storage_message(
                "check messaging topic collation",
                "binary no-pad UTF-8 collation is unavailable",
            ));
        }
        Ok(())
    }

    /// MySQL DDL commits implicitly. Each column is inspected before changing
    /// it, and version 2 is recorded only after both changes succeed.
    ///
    /// SQLx's MySQL migrator also accounts for implicit commits, but manages
    /// its own migration-history table and filesystem migrations. This store
    /// already exposes an embedded, versioned installer, so it retains that
    /// protocol and uses SQLx for the restartable DDL and connection handling.
    /// See https://github.com/launchbadge/sqlx/blob/8d44fea7e6dc80c91b4b7811f269bd38818b19e3/sqlx-mysql/src/migrate.rs
    pub(crate) async fn upgrade(connection: &mut MySqlConnection) -> Result<(), MessagingError> {
        check_collation(connection).await?;
        // Check both legacy shapes before changing either table. Unexpected
        // schemas may contain data that cannot safely be converted.
        let mut needs_alter = [false; 2];
        for (index, (table, _)) in TOPIC_TABLES.iter().enumerate() {
            let column = topic_column(connection, table).await?;
            if !column.has_legacy_shape() {
                return Err(MessagingError::SchemaMismatch);
            }
            needs_alter[index] = !column.is_exact();
        }
        for ((_, alter), needed) in TOPIC_TABLES.into_iter().zip(needs_alter) {
            if needed {
                // MODIFY retains the primary key and converts the old column's
                // character set to UTF-8 without changing stored characters.
                sqlx::query(alter)
                    .execute(&mut *connection)
                    .await
                    .map_err(|source| storage(source, "upgrade messaging topic column"))?;
            }
        }
        validate_topics(connection).await?;
        // An empty ledger can be either a fresh v2 table or an interrupted
        // v1 install. Replace it in both cases because v1 has CHECK(version = 1).
        // The atomic rename avoids vendor-specific CHECK removal.
        for statement in [
            "CREATE TABLE IF NOT EXISTS axvora_messaging_schema_v2 (version BIGINT PRIMARY KEY CHECK (version = 2))",
            "INSERT INTO axvora_messaging_schema_v2 (version) VALUES (2) ON DUPLICATE KEY UPDATE version = version",
        ] {
            sqlx::query(statement)
                .execute(&mut *connection)
                .await
                .map_err(|source| storage(source, "upgrade messaging schema version"))?;
        }
        let staged: (i64, Option<i64>, Option<i64>) = sqlx::query_as(
            "SELECT COUNT(*), MIN(version), MAX(version) FROM axvora_messaging_schema_v2",
        )
        .fetch_one(&mut *connection)
        .await
        .map_err(|source| storage(source, "validate messaging schema version"))?;
        if staged != (1, Some(2), Some(2)) {
            return Err(MessagingError::SchemaMismatch);
        }
        sqlx::query(
            "RENAME TABLE axvora_messaging_schema TO axvora_messaging_schema_v1, axvora_messaging_schema_v2 TO axvora_messaging_schema",
        )
        .execute(&mut *connection)
        .await
        .map_err(|source| storage(source, "upgrade messaging schema version"))?;
        cleanup(connection).await
    }

    /// Recover a completed rename interrupted before its backup was removed.
    pub(crate) async fn cleanup(connection: &mut MySqlConnection) -> Result<(), MessagingError> {
        check_collation(connection).await?;
        validate_topics(connection).await?;
        let exists: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'axvora_messaging_schema_v1'",
        )
        .fetch_one(&mut *connection)
        .await
        .map_err(|source| storage(source, "inspect messaging migration backup"))?;
        if exists != 0 {
            let version: (i64, Option<i64>, Option<i64>) = sqlx::query_as(
                "SELECT COUNT(*), MIN(version), MAX(version) FROM axvora_messaging_schema_v1",
            )
            .fetch_one(&mut *connection)
            .await
            .map_err(|source| storage(source, "inspect messaging migration backup"))?;
            // The previous table can be empty after an interrupted install.
            if version != (0, None, None) && version != (1, Some(1), Some(1)) {
                return Err(MessagingError::SchemaMismatch);
            }
            sqlx::query("DROP TABLE axvora_messaging_schema_v1")
                .execute(&mut *connection)
                .await
                .map_err(|source| storage(source, "remove messaging migration backup"))?;
        }
        Ok(())
    }
}

#[cfg(feature = "mysql")]
pub(super) use migration::{cleanup, upgrade};
