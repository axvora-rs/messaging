macro_rules! unique_key_methods {
    () => {
                /// MySQL's default collations can fold case, accents, or trailing
                /// spaces. Use the UTF-8 binary NO PAD collation so the indexed
                /// key has the same equality as a Rust string. Unlike a binary
                /// column, this also preserves SQLx's string decoding.
                async fn unique_key_has_exact_collation(connection: &mut JobConnection) -> Result<bool, JobError> {
                    if DIALECT != SqlDialect::MySql {
                        return Ok(true);
                    }
                    sqlx::query_scalar(
                        "SELECT COUNT(*) > 0 FROM information_schema.columns \
                         WHERE table_schema = DATABASE() AND table_name = 'axvora_jobs' \
                         AND column_name = 'unique_key' AND data_type = 'varchar' \
                         AND character_maximum_length = 128 AND collation_name = 'utf8mb4_0900_bin'",
                    )
                    .fetch_one(&mut *connection)
                    .await
                    .map_err(|source| storage(source, "inspect jobs unique key collation"))
                }

                async fn verify_unique_key_collation(connection: &mut JobConnection) -> Result<(), JobError> {
                    if DIALECT != SqlDialect::MySql {
                        return Ok(());
                    }
                    // Some MySQL-compatible servers expose different collations
                    // under the same name. Refuse migration if equality folds
                    // case, spaces, accents, or distinct Unicode sequences.
                    for (left, right, expected) in [
                        ("same", "same", true),
                        ("A", "a", false),
                        ("a", "a ", false),
                        ("é", "e", false),
                        ("é", "e\u{301}", false),
                        ("😀", "😁", false),
                    ] {
                        let equal: bool = sqlx::query_scalar(
                            "SELECT CONVERT(? USING utf8mb4) COLLATE utf8mb4_0900_bin = \
                             CONVERT(? USING utf8mb4) COLLATE utf8mb4_0900_bin",
                        )
                        .bind(left)
                        .bind(right)
                        .fetch_one(&mut *connection)
                        .await
                        .map_err(|source| storage(source, "verify jobs unique key collation"))?;
                        if equal != expected {
                            return Err(JobError::SchemaMismatch);
                        }
                    }
                    Ok(())
                }

                async fn ensure_exact_unique_key(connection: &mut JobConnection) -> Result<(), JobError> {
                    Self::verify_unique_key_collation(connection).await?;
                    if Self::unique_key_has_exact_collation(connection).await? {
                        return Ok(());
                    }
                    // MySQL DDL commits implicitly. Rechecking the actual column
                    // makes a retry safe if DDL succeeded before version recording.
                    match sqlx::query(
                        "ALTER TABLE axvora_jobs MODIFY COLUMN unique_key \
                         VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin",
                    )
                    .execute(&mut *connection)
                    .await
                    {
                        Ok(_) => {
                            if Self::unique_key_has_exact_collation(connection).await? {
                                Ok(())
                            } else {
                                Err(JobError::SchemaMismatch)
                            }
                        }
                        Err(error) => {
                            if Self::unique_key_has_exact_collation(connection).await? {
                                Ok(())
                            } else {
                                Err(storage(error, "migrate jobs unique key collation"))
                            }
                        }
                    }
                }

    };
}
pub(crate) use unique_key_methods;
