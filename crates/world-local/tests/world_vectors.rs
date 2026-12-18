//! The World vectors in `spec/vectors/world`, through world-local's
//! database: before every call the store is rebuilt from what the calls
//! before it stored, so the vectors check what it persists as well as how
//! it answers.

use std::fs;

use rusqlite::{Connection, params_from_iter};
use serde::Deserialize;
use serde_json::Value;
use workflow_native_protocol::time::Timestamp;
use workflow_native_protocol::world::WorldCall;
use workflow_native_world_local::{
    LocalWorld, SELECT_EVENTS, SELECT_IN_BAND, SqlValue, Statement, migration_script,
};

#[derive(Deserialize)]
struct Vector {
    name: String,
    script: Vec<Entry>,
}

#[derive(Deserialize)]
struct Entry {
    now: Timestamp,
    call: WorldCall,
    result: Value,
}

#[test]
fn world_vectors() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/world");
    let mut failures = Vec::new();
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        let db = open();
        for (i, entry) in vector.script.into_iter().enumerate() {
            let mut world = restore(&db);
            let (result, statements) = world.call(entry.now, entry.call);
            write(&db, &statements);
            let answer = match result {
                Ok(result) => serde_json::json!({ "ok": result }),
                Err(error) => serde_json::json!({ "err": error }),
            };
            if let Err(path) = covers(&entry.result, &answer, String::new()) {
                failures.push(format!(
                    "{} [{i}]: {path} differs\nwant: {}\ngot:  {}",
                    vector.name, entry.result, answer
                ));
                break;
            }
        }
        count += 1;
    }
    assert!(count > 0);
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

#[test]
fn stream_chunks_number_from_zero() {
    let db = open();
    let mut world = LocalWorld::new();
    for chunks in [vec![b"a".to_vec(), b"b".to_vec()], vec![b"c".to_vec()]] {
        let call = WorldCall::StreamsWrite {
            run_id: workflow_native_protocol::ids::RunId("wrun_1".into()),
            name: "wrun_1-out".into(),
            chunks: chunks.into_iter().map(Into::into).collect(),
        };
        let (result, statements) = world.call(Timestamp(0), call);
        result.unwrap();
        write(&db, &statements);
    }
    let rows: Vec<(i64, Vec<u8>)> = db
        .prepare("SELECT idx, data FROM stream_chunks WHERE name = 'wrun_1-out' ORDER BY idx")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![(0, b"a".to_vec()), (1, b"b".to_vec()), (2, b"c".to_vec())]
    );
}

fn open() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(&migration_script(0).unwrap()).unwrap();
    db
}

fn restore(db: &Connection) -> LocalWorld {
    let events: Vec<String> = db
        .prepare(SELECT_EVENTS)
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let in_band: Vec<(String, i64)> = db
        .prepare(SELECT_IN_BAND)
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    LocalWorld::restore(events, in_band).unwrap()
}

fn write(db: &Connection, statements: &[Statement]) {
    for statement in statements {
        let params = statement.params.iter().map(|value| match value {
            SqlValue::Null => rusqlite::types::Value::Null,
            SqlValue::Integer(value) => rusqlite::types::Value::Integer(*value),
            SqlValue::Text(value) => rusqlite::types::Value::Text(value.clone()),
            SqlValue::Blob(value) => rusqlite::types::Value::Blob(value.clone()),
        });
        db.execute(statement.sql, params_from_iter(params))
            .unwrap_or_else(|error| panic!("{}: {error}", statement.sql));
    }
}

// Reports where `got` differs from `want`, other than in fields one of them
// leaves out and the other holds at its default.
fn covers(want: &Value, got: &Value, path: String) -> Result<(), String> {
    match (want, got) {
        (Value::Object(want), Value::Object(got)) => {
            for (key, item) in want {
                let at = format!("{path}.{key}");
                match got.get(key) {
                    Some(other) => covers(item, other, at)?,
                    None if is_default(item) => {}
                    None => return Err(at),
                }
            }
            let extra = got
                .iter()
                .find(|(key, item)| !want.contains_key(*key) && !is_default(item));
            match extra.map(|(key, _)| key) {
                Some(key) => Err(format!("{path}.{key}")),
                None => Ok(()),
            }
        }
        (Value::Array(want), Value::Array(got)) if want.len() == got.len() => want
            .iter()
            .zip(got)
            .enumerate()
            .try_for_each(|(i, (item, other))| covers(item, other, format!("{path}[{i}]"))),
        _ if want == got => Ok(()),
        _ => Err(path),
    }
}

fn is_default(value: &Value) -> bool {
    match value {
        Value::Null | Value::Bool(false) => true,
        Value::Object(map) => map.is_empty(),
        Value::Array(list) => list.is_empty(),
        Value::String(text) => text.is_empty(),
        _ => false,
    }
}
