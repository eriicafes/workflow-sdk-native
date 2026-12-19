//! The World vectors in `spec/vectors/world` and `spec/vectors/world-client`:
//! world-sim answers every call as the Workflow SDK's world-sim does.

use std::fs;

use serde::Deserialize;
use serde_json::Value;
use workflow_native_protocol::client::ClientCall;
use workflow_native_protocol::time::Timestamp;
use workflow_native_protocol::world::WorldCall;
use workflow_native_world_sim::SimWorld;

#[derive(Deserialize)]
struct Vector {
    name: String,
    script: Vec<Entry>,
}

#[derive(Deserialize)]
struct Entry {
    now: Timestamp,
    call: Option<WorldCall>,
    client: Option<ClientCall>,
    result: Value,
}

#[test]
fn world_vectors() {
    play(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/world"
    ));
}

#[test]
fn world_client_vectors() {
    play(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/world-client"
    ));
}

// Plays every vector of a directory against a new world-sim each.
fn play(dir: &str) {
    let mut failures = Vec::new();
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        let mut world = SimWorld::new();
        for (i, entry) in vector.script.into_iter().enumerate() {
            let answer = match (entry.call, entry.client) {
                (Some(call), None) => match world.call(entry.now, call) {
                    Ok(result) => serde_json::json!({ "ok": result }),
                    Err(error) => serde_json::json!({ "err": error }),
                },
                (None, Some(call)) => match world.client_call(call) {
                    Ok(result) => serde_json::json!({ "ok": result }),
                    Err(error) => serde_json::json!({ "err": error }),
                },
                _ => panic!("{} [{i}]: an entry makes one call", vector.name),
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
