//! The World's tables against those world-postgres's migrations create, in the
//! checkout of the Workflow SDK `SDK_DIR` names and on the database
//! `DATABASE_URL` names; skipped without either.

use std::collections::{BTreeMap, BTreeSet};

use tokio_postgres::NoTls;

use crate::worlds::postgres::testing::connect;

const DEPRECATED_COLUMN: &str = "world-postgres reads it only in rows of earlier releases";

/// The allowed differences from world-postgres's schema: the tables, columns
/// and indexes that only one of the two has, or that they define another
/// way, each with its reason.
const DIFFERENCES: &[(&str, &str)] = &[
    ("workflow_events.payload", DEPRECATED_COLUMN),
    ("workflow_hooks.metadata", DEPRECATED_COLUMN),
    ("workflow_runs.error", DEPRECATED_COLUMN),
    ("workflow_runs.execution_context", DEPRECATED_COLUMN),
    ("workflow_runs.input", DEPRECATED_COLUMN),
    ("workflow_runs.output", DEPRECATED_COLUMN),
    ("workflow_steps.error", DEPRECATED_COLUMN),
    ("workflow_steps.input", DEPRECATED_COLUMN),
    ("workflow_steps.output", DEPRECATED_COLUMN),
    (
        "workflow_runs.dynamic_workflow_code_cbor",
        "Rust has no dynamic workflow code",
    ),
    (
        "workflow_invocations",
        "Rust has no request and response invocations",
    ),
    ("workflow_snapshots", "Rust has no QuickJS snapshots"),
    (
        "workflow_job_lock_holders",
        "every worker renews its jobs' locks, so none is told apart",
    ),
    (
        "workflow_events_run_correlation_index",
        "reads a run's events by correlation ID",
    ),
    (
        "workflow_stream_writers",
        "a stream write sent again stores nothing twice",
    ),
    (
        "workflow_settings",
        "holds the queue key the World generates",
    ),
];

/// The workflow schema's columns, indexes and enums, with the table each
/// belongs to.
const OBJECTS: &str = "
    SELECT c.relname::text, c.relname || '.' || a.attname, format_type(a.atttypid, a.atttypmod)
        || CASE WHEN a.attnotnull THEN ' not null' ELSE '' END
        || coalesce(' default ' || pg_get_expr(d.adbin, d.adrelid), '')
    FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
        LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
    WHERE c.relnamespace = 'workflow'::regnamespace AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
    UNION ALL SELECT tablename::text, indexname::text, indexdef FROM pg_indexes WHERE schemaname = 'workflow'
    UNION ALL SELECT '', t.typname::text, string_agg(e.enumlabel, ', ' ORDER BY e.enumsortorder)
    FROM pg_type t JOIN pg_enum e ON e.enumtypid = t.oid
    WHERE t.typnamespace IN ('workflow'::regnamespace, 'public'::regnamespace)
    GROUP BY t.typname";

/// The table and definition of each object `migrations` create, by name, in
/// a database of their own, as world-postgres's name their schema.
async fn schema_of(
    url: &str,
    name: &str,
    migrations: &[String],
) -> BTreeMap<String, (String, String)> {
    let admin = connect(url).await;
    let database = format!("workflow_test_{name}_{}", std::process::id());
    for statement in [
        format!("DROP DATABASE IF EXISTS {database}"),
        format!("CREATE DATABASE {database}"),
    ] {
        admin.batch_execute(&statement).await.unwrap();
    }
    let mut config: tokio_postgres::Config = url.parse().unwrap();
    let (connection, messages) = config.dbname(&database).connect(NoTls).await.unwrap();
    let messages = tokio::spawn(messages);
    for migration in migrations {
        connection.batch_execute(migration).await.unwrap();
    }
    let objects = connection
        .query(OBJECTS, &[])
        .await
        .unwrap()
        .iter()
        .map(|row| {
            let definition: String = row.get(2);
            let definition = definition.replace("workflow.", "").replace("public.", "");
            (row.get(1), (row.get(0), definition))
        })
        .collect();
    drop(connection);
    messages.await.unwrap().unwrap();
    admin
        .batch_execute(&format!("DROP DATABASE {database} WITH (FORCE)"))
        .await
        .unwrap();
    objects
}

#[tokio::test]
async fn the_schema_is_the_sdks() {
    let (Ok(checkout), Ok(url)) = (std::env::var("SDK_DIR"), std::env::var("DATABASE_URL")) else {
        return;
    };
    let directory =
        std::path::Path::new(&checkout).join("packages/world-postgres/src/drizzle/migrations");
    let mut files: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "sql"))
        .collect();
    files.sort();
    let sdk: Vec<_> = files
        .iter()
        .map(|file| std::fs::read_to_string(file).unwrap())
        .collect();
    let mut own = vec!["CREATE SCHEMA workflow".to_owned()];
    own.extend(super::schema::MIGRATIONS.iter().map(|&sql| sql.to_owned()));

    let sdk = schema_of(&url, "sdk", &sdk).await;
    let own = schema_of(&url, "own", &own).await;
    let allowed = |name: &str| DIFFERENCES.iter().any(|(allowed, _)| *allowed == name);
    let mut found = BTreeSet::new();
    let mut wrong = Vec::new();
    for (name, (table, _)) in sdk.iter().chain(&own) {
        let (theirs, ours) = (sdk.get(name), own.get(name));
        if theirs == ours {
            continue;
        }
        if !allowed(name) && !allowed(table) {
            wrong.push(format!(
                "{name} is not in DIFFERENCES:\nSDK: {theirs:?}\nRust: {ours:?}"
            ));
        }
        found.extend([name.as_str(), table.as_str()]);
    }
    for (name, _) in DIFFERENCES {
        if !found.contains(name) {
            wrong.push(format!("{name} is no longer a difference"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
