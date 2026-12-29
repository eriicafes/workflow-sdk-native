//! The World's tables against those world-local creates, in the checkout of
//! the Workflow SDK `SDK_DIR` names; skipped without one.

use std::collections::BTreeMap;

/// The allowed differences from world-local's schema: the tables and indexes
/// that only one of the two has, or that they define another way, each with
/// its reason.
const DIFFERENCES: &[(&str, &str)] = &[
    (
        "stream_writers",
        "a stream write sent again stores nothing twice",
    ),
    ("stream_writers_by_run", "finds a run's stream_writers"),
];

/// The statement of each table and index `migrations` create, by name,
/// without comments and spacing.
fn schema_of<'a>(migrations: impl IntoIterator<Item = &'a str>) -> BTreeMap<String, String> {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    for migration in migrations {
        db.execute_batch(migration).unwrap();
    }
    db.prepare("SELECT name, sql FROM sqlite_master WHERE sql IS NOT NULL")
        .unwrap()
        .query_map([], |row| {
            let sql: String = row.get(1)?;
            let words: Vec<_> = sql
                .lines()
                .map(|line| line.split("--").next().unwrap_or_default())
                .flat_map(str::split_whitespace)
                .collect();
            Ok((row.get(0)?, words.join(" ")))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn the_schema_is_the_sdks() {
    let Ok(checkout) = std::env::var("SDK_DIR") else {
        return;
    };
    let source = |file: &str| {
        std::fs::read_to_string(format!("{checkout}/packages/world-local/src/{file}")).unwrap()
    };
    // The statements are in template literals of the source.
    let migrations = source("db/schema.ts");
    let (_, migrations) = migrations
        .split_once("const MIGRATIONS: string[] = [")
        .unwrap();
    let (migrations, _) = migrations.split_once("\n];").unwrap();
    let usage = source("storage/purged-usage.ts");
    let (_, usage) = usage.split_once("CREATE_TABLE_SQL = `").unwrap();
    let usage = usage
        .split_once('`')
        .unwrap()
        .0
        .replace("${TABLE}", "run_usage_purged");
    let sdk = schema_of(
        migrations
            .split('`')
            .skip(1)
            .step_by(2)
            .chain([usage.as_str()]),
    );
    let own = schema_of(super::schema::MIGRATIONS.iter().copied());

    let mut wrong = Vec::new();
    for name in sdk
        .keys()
        .chain(own.keys().filter(|name| !sdk.contains_key(*name)))
    {
        let (theirs, ours) = (sdk.get(name), own.get(name));
        let allowed = DIFFERENCES.iter().any(|(allowed, _)| allowed == name);
        if theirs != ours && !allowed {
            wrong.push(format!(
                "{name} is not in DIFFERENCES:\nSDK: {theirs:?}\nRust: {ours:?}"
            ));
        } else if theirs == ours && allowed {
            wrong.push(format!("{name} is no longer a difference"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
