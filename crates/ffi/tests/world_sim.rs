//! world-sim over the C ABI: the World vectors played over bytes, in JSON
//! and CBOR.
#![cfg(all(feature = "world-sim", feature = "json"))]

use std::fs;

use serde::Deserialize;
use serde_json::Value;
use workflow_native_ffi::{
    wfn_world_sim_call, wfn_world_sim_free, wfn_world_sim_new, wfn_world_sim_output,
    wfn_world_sim_output_len,
};
use workflow_native_protocol::world::WorldCall;

#[derive(Deserialize)]
struct Vector {
    name: String,
    script: Vec<Entry>,
}

#[derive(Deserialize)]
struct Entry {
    now: i64,
    call: Value,
    result: Value,
}

#[test]
fn world_vectors_over_json() {
    play(
        1,
        |call| serde_json::to_vec(call).unwrap(),
        |bytes| serde_json::from_slice(bytes).unwrap(),
    );
}

#[test]
fn world_vectors_over_cbor() {
    play(
        0,
        |call| {
            let call: WorldCall = serde_json::from_value(call.clone()).unwrap();
            let mut bytes = Vec::new();
            ciborium::into_writer(&call, &mut bytes).unwrap();
            bytes
        },
        |bytes| {
            let answer: ciborium::Value = ciborium::from_reader(bytes).unwrap();
            json(answer)
        },
    );
}

#[test]
fn refuses_what_does_not_decode() {
    let world = wfn_world_sim_new(1);
    // SAFETY: `world` is live and the input is 3 readable bytes.
    let status = unsafe { wfn_world_sim_call(world, 0, b"{}x".as_ptr(), 3) };
    assert_eq!(status, 1);
    // SAFETY: `world` is live, and freed once.
    unsafe {
        assert!(wfn_world_sim_output_len(world) > 0);
        wfn_world_sim_free(world);
    }
    assert!(wfn_world_sim_new(7).is_null());
}

fn play(format: u32, encode: impl Fn(&Value) -> Vec<u8>, decode: impl Fn(&[u8]) -> Value) {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/world");
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        let world = wfn_world_sim_new(format);
        for (i, entry) in vector.script.iter().enumerate() {
            let input = encode(&entry.call);
            // SAFETY: `world` is live and `input` holds `input.len()` bytes;
            // the output is read before the next call.
            let answer = unsafe {
                let status = wfn_world_sim_call(world, entry.now, input.as_ptr(), input.len());
                let output = std::slice::from_raw_parts(
                    wfn_world_sim_output(world),
                    wfn_world_sim_output_len(world),
                );
                assert_eq!(
                    status,
                    0,
                    "{} [{i}]: {}",
                    vector.name,
                    String::from_utf8_lossy(output)
                );
                decode(output)
            };
            assert!(
                covers(&entry.result, &answer),
                "{} [{i}]\nwant: {}\ngot:  {answer}",
                vector.name,
                entry.result
            );
        }
        // SAFETY: `world` came from `wfn_world_sim_new` and is freed once.
        unsafe { wfn_world_sim_free(world) };
    }
}

// Converts a CBOR value to JSON, bytes as base64 as the vectors write them.
fn json(value: ciborium::Value) -> Value {
    use base64::Engine;
    match value {
        ciborium::Value::Null => Value::Null,
        ciborium::Value::Bool(value) => Value::Bool(value),
        ciborium::Value::Integer(value) => Value::from(i64::try_from(i128::from(value)).unwrap()),
        ciborium::Value::Float(value) => Value::from(value),
        ciborium::Value::Text(value) => Value::String(value),
        ciborium::Value::Bytes(value) => {
            Value::String(base64::engine::general_purpose::STANDARD.encode(value))
        }
        ciborium::Value::Array(items) => Value::Array(items.into_iter().map(json).collect()),
        ciborium::Value::Map(entries) => Value::Object(
            entries
                .into_iter()
                .map(|(key, value)| (key.into_text().unwrap(), json(value)))
                .collect(),
        ),
        other => panic!("unexpected CBOR {other:?}"),
    }
}

// Reports whether `got` is `want`, other than in fields one of them leaves
// out and the other holds at its default.
fn covers(want: &Value, got: &Value) -> bool {
    match (want, got) {
        (Value::Object(want), Value::Object(got)) => {
            want.iter().all(|(key, item)| match got.get(key) {
                Some(other) => covers(item, other),
                None => is_default(item),
            }) && got
                .iter()
                .all(|(key, item)| want.contains_key(key) || is_default(item))
        }
        (Value::Array(want), Value::Array(got)) => {
            want.len() == got.len() && want.iter().zip(got).all(|(a, b)| covers(a, b))
        }
        _ => want == got,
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
