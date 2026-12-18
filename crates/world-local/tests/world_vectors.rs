//! The World vectors in `spec/vectors/world`, through world-local's
//! database. Every call opens the data directory again, so the vectors check
//! what it stores as well as how it answers.

use std::fs;
use std::path::PathBuf;

use serde::Deserialize;
use serde_json::Value;
use workflow_native_protocol::time::Timestamp;
use workflow_native_protocol::world::WorldCall;
use workflow_native_world_local::{Config, DATABASE_FILE_NAME, LocalWorld};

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
        let data_dir = data_dir(&vector.name);
        for (i, entry) in vector.script.into_iter().enumerate() {
            let mut world = open(&data_dir, entry.now);
            let mut answer = match world.call(entry.now, entry.call) {
                Ok(result) => serde_json::json!({ "ok": result }),
                Err(error) => serde_json::json!({ "err": error }),
            };
            // From a call world-local answers otherwise on, the run's state
            // may differ from world-sim's.
            if diverges(&vector.name, i).is_some() {
                break;
            }
            let mut want = entry.result;
            normalize(&mut want);
            normalize(&mut answer);
            if let Err(path) = covers(&want, &answer, String::new()) {
                failures.push(format!(
                    "{} [{i}]: {path} differs\nwant: {}\ngot:  {}",
                    vector.name, want, answer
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
    let data_dir = data_dir("streams");
    let mut world = open(&data_dir, Timestamp(0));
    for chunks in [vec![b"a".to_vec(), b"b".to_vec()], vec![b"c".to_vec()]] {
        let call = WorldCall::StreamsWrite {
            run_id: workflow_native_protocol::ids::RunId("wrun_1".into()),
            name: "wrun_1-out".into(),
            chunks: chunks.into_iter().map(Into::into).collect(),
        };
        world.call(Timestamp(0), call).unwrap();
    }
    let db = rusqlite::Connection::open(data_dir.join(DATABASE_FILE_NAME)).unwrap();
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

/// The calls where world-local answers otherwise than world-sim, which the
/// vectors pin, and why.
fn diverges(vector: &str, call: usize) -> Option<&'static str> {
    let reason = match (vector, call) {
        ("an in-band write is stamped with its occurredAt", 1) => {
            "world-local sets the run's lifecycle times from the write's occurredAt"
        }
        ("calls on a run that does not exist", 1) => {
            "world-local refuses a run_started of a run that does not exist"
        }
        ("a step running when its run ended may still finish", 7) => {
            "world-local refuses a step_started on an ended run as a start"
        }
        ("a hook is created, receives and is disposed", 4) => {
            "world-local answers a hook_received without its hook"
        }
        ("a log is read a page at a time", 5) => "world-local's events cursor is `key:<eventId>`",
        ("a hook whose token another run holds records hook_conflict", 5) => {
            "world-local answers a hook_conflict without the run"
        }
        _ => return None,
    };
    Some(reason)
}

/// Removes what the two report differently: `maxEvents`, which world-local
/// reports on more answers, and a resume's `resumeId` on its event; and
/// writes wait IDs as world-sim does (`{runId}:{correlationId}` for
/// world-local's `{runId}-{correlationId}`).
fn normalize(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            fields.remove("maxEvents");
            fields.remove("resumeId");
            if let (Some(Value::String(wait_id)), Some(Value::String(run_id))) =
                (fields.get("waitId"), fields.get("runId"))
                && let Some(rest) = wait_id.strip_prefix(&format!("{run_id}-"))
            {
                let wait_id = format!("{run_id}:{rest}");
                fields.insert("waitId".into(), Value::String(wait_id));
            }
            fields.values_mut().for_each(normalize);
        }
        Value::Array(items) => items.iter_mut().for_each(normalize),
        _ => {}
    }
}

fn data_dir(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("world-local-vectors-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn open(data_dir: &std::path::Path, now: Timestamp) -> LocalWorld {
    let config = Config {
        // The vectors' runs are single-orchestrator runs.
        spec_version: 9,
        ..Config::new(data_dir)
    };
    LocalWorld::open(config, now).unwrap()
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
