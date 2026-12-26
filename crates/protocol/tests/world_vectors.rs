//! The World vectors in `spec/vectors/world`, `spec/vectors/world-local` and
//! `spec/vectors/world-client`:
//! every call and answer decodes as the protocol's types and encodes back to
//! the same JSON, less the fields left at their defaults.

use std::fs;

use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use workflow_sdk_rs_protocol::client::{ClientCall, ClientResult};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{WorldCall, WorldError, WorldResult};

#[derive(Deserialize)]
struct Vector {
    name: String,
    kind: String,
    script: Vec<Entry>,
}

#[derive(Deserialize)]
struct Entry {
    #[allow(dead_code)]
    now: Timestamp,
    call: Option<Value>,
    client: Option<Value>,
    result: Value,
}

#[test]
fn world_vectors_decode() {
    decode_world(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/world"
    ));
}

#[test]
fn world_local_vectors_decode() {
    decode_world(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/world-local"
    ));
}

#[test]
fn world_client_vectors_decode() {
    let dir = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/world-client"
    );
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(vector.kind, "world-client", "{}", vector.name);
        for (i, entry) in vector.script.into_iter().enumerate() {
            let at = format!("{} [{i}]", vector.name);
            let ok = entry.result.get("ok");
            match (&entry.call, &entry.client) {
                (Some(call), None) => {
                    same::<WorldCall>(call, &at);
                    if let Some(ok) = ok {
                        same::<WorldResult>(ok, &at);
                    }
                }
                (None, Some(call)) => {
                    same::<ClientCall>(call, &at);
                    if let Some(ok) = ok {
                        same::<ClientResult>(ok, &at);
                    }
                }
                _ => panic!("{at}: an entry makes one call"),
            }
            match (ok, entry.result.get("err")) {
                (Some(_), None) => {}
                (None, Some(err)) => same::<WorldError>(err, &at),
                _ => panic!("{at}: result is neither ok nor err"),
            }
        }
        count += 1;
    }
    assert!(count > 0);
}

// Decodes every World vector of a directory and encodes it back.
fn decode_world(dir: &str) {
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(vector.kind, "world", "{}", vector.name);
        for (i, entry) in vector.script.into_iter().enumerate() {
            let at = format!("{} [{i}]", vector.name);
            let call = entry.call.as_ref().expect("a World call");
            same::<WorldCall>(call, &at);
            match (entry.result.get("ok"), entry.result.get("err")) {
                (Some(ok), None) => same::<WorldResult>(ok, &at),
                (None, Some(err)) => same::<WorldError>(err, &at),
                _ => panic!("{at}: result is neither ok nor err"),
            }
        }
        count += 1;
    }
    assert!(count > 0);
}

// Decodes a value as `T` and checks it encodes back to the same JSON, so no
// field of the vector is dropped.
fn same<T: DeserializeOwned + serde::Serialize>(value: &Value, at: &str) {
    let decoded: T = serde_json::from_value(value.clone())
        .unwrap_or_else(|error| panic!("{at}: {error}\n{value:#}"));
    let encoded = serde_json::to_value(&decoded).unwrap();
    if let Err(path) = covers(value, &encoded, String::new()) {
        panic!("{at}: {path} differs\nvector: {value:#}\nencoded: {encoded:#}");
    }
}

// Reports where `encoded` differs from `value`, other than in fields one of
// them leaves out and the other holds at its default.
fn covers(value: &Value, encoded: &Value, path: String) -> Result<(), String> {
    match (value, encoded) {
        (Value::Object(value), Value::Object(encoded)) => {
            for (key, item) in value {
                let at = format!("{path}.{key}");
                match encoded.get(key) {
                    Some(other) => covers(item, other, at)?,
                    None if is_default(item) => {}
                    None => return Err(at),
                }
            }
            let extra = encoded
                .iter()
                .find(|(key, item)| !value.contains_key(*key) && !is_default(item));
            match extra.map(|(key, _)| key) {
                Some(key) => Err(format!("{path}.{key}")),
                None => Ok(()),
            }
        }
        (Value::Array(value), Value::Array(encoded)) if value.len() == encoded.len() => value
            .iter()
            .zip(encoded)
            .enumerate()
            .try_for_each(|(i, (item, other))| covers(item, other, format!("{path}[{i}]"))),
        _ if value == encoded => Ok(()),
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
