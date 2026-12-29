//! The World's tables: world-postgres's, as its Drizzle schema declares
//! them, in the World's schema (`workflow` unless configured otherwise).
//!
//! They differ from world-postgres's where the Rust SDK needs it:
//!
//! - There are no deprecated `jsonb` twins of the `Cbor` columns, and no
//!   tables or columns for what the Rust SDK has no use for: invocations,
//!   snapshots and dynamic workflow code.
//! - `workflow_events` has an index on `(run_id, correlation_id, id)`, for
//!   the reads of a run's events by correlation ID.
//! - `workflow_stream_writers` counts the chunks each writer of a stream has
//!   stored, so a write sent again stores nothing twice.
//! - There is no `workflow_job_lock_holders`: every worker renews its jobs'
//!   locks, so a sweep doesn't tell apart those that do.
//! - `workflow_schema_migrations` records which of [`MIGRATIONS`] are
//!   applied, where world-postgres's Drizzle migrator keeps its own journal.
//!
//! The World rules' records live in these tables: a token's owner is the
//! hook row that claims it (`claims_token`), an accepted hook resume is its
//! `hook_received` event with its digest, a disposal is the hook's
//! `hook_disposed` event, and a refused start hook admission is a rejected
//! `workflow_start_hook_admissions` row.

use sqlx::{Executor, PgPool};

/// The migrations, in order, with `workflow.` standing for the World's
/// schema. The index of a migration plus one is its version.
pub const MIGRATIONS: &[&str] = &[include_str!("migrations/0001_initial.sql")];

/// The schema version [`MIGRATIONS`] bring a database to.
pub const SCHEMA_VERSION: usize = MIGRATIONS.len();

/// The schema's name as an SQL identifier.
pub(super) fn ident(schema: &str) -> String {
    format!("\"{}\"", schema.replace('"', "\"\""))
}

/// Rewrites `workflow.` in SQL text to the World's schema.
pub(super) fn qualify(sql: &str, schema: &str) -> String {
    if schema == "workflow" {
        sql.to_owned()
    } else {
        sql.replace("workflow.", &format!("{}.", ident(schema)))
    }
}

/// Brings the World's schema up to [`SCHEMA_VERSION`] in one transaction,
/// under an advisory lock so processes starting together migrate once, and
/// refuses a database a newer release migrated.
pub(super) async fn migrate(pool: &PgPool, schema: &str) -> Result<(), String> {
    let mut tx = pool.begin().await.map_err(|error| error.to_string())?;
    let lock = format!(
        "SELECT pg_advisory_xact_lock(hashtextextended({}, 0))",
        super::codec::literal(&format!("workflow_postgres.migrate_database:{schema}"))
    );
    let setup = format!(
        "CREATE SCHEMA IF NOT EXISTS {s};
         CREATE TABLE IF NOT EXISTS {s}.workflow_schema_migrations (
             version integer PRIMARY KEY,
             applied_at timestamptz NOT NULL DEFAULT now()
         );",
        s = ident(schema)
    );
    let result: Result<(), sqlx::Error> = async {
        tx.execute(sqlx::AssertSqlSafe(lock)).await?;
        tx.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(setup))).await?;
        let version: Option<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT max(version) FROM {}.workflow_schema_migrations",
            ident(schema)
        )))
        .fetch_one(&mut *tx)
        .await?;
        let version = version.unwrap_or(0).max(0) as usize;
        if version > SCHEMA_VERSION {
            return Err(sqlx::Error::Protocol(format!(
                "the workflow database has schema {version}, newer than this Postgres World's schema {SCHEMA_VERSION}"
            )));
        }
        for (index, migration) in MIGRATIONS.iter().enumerate().skip(version) {
            let sql = format!(
                "{}\nINSERT INTO {}.workflow_schema_migrations (version) VALUES ({});",
                qualify(migration, schema),
                ident(schema),
                index + 1
            );
            tx.execute(sqlx::raw_sql(sqlx::AssertSqlSafe(sql))).await?;
        }
        Ok(())
    }
    .await;
    match result {
        Ok(()) => tx.commit().await.map_err(|error| error.to_string()),
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error.to_string())
        }
    }
}
