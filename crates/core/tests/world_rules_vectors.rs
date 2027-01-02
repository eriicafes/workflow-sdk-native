//! The World vectors in `spec/vectors/world` and `spec/vectors/world-local`,
//! played through the World rules machine with an in-memory record store.
//!
//! The store answers the machine's reads, commits its decisions, and answers
//! the calls the rules don't decide (`runs.get`, `events.list`, `events.get`)
//! itself. The rules are world-local's, so the World vectors, whose
//! reference is world-sim, are played up to the calls where world-local
//! answers otherwise, as the Rust SDK's Local World plays them.

#[allow(dead_code)]
mod memory_world;

use std::fs;

use serde::Deserialize;
use serde_json::Value;
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::world::{WorldCall, WorldResult};

use memory_world::MemoryWorld;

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
    play(
        concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/world"),
        Reference::WorldSim,
    );
}

#[test]
fn world_local_vectors() {
    play(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../spec/vectors/world-local"
        ),
        Reference::WorldLocal,
    );
}

/// The vectors in `spec/vectors/transactions`: what a session does
/// around the rules, such as naming lock ticks, answering a started run,
/// and continuing a run's release. Run with `UPDATE_VECTORS=1` to fill in
/// the results of entries that have none.
#[test]
fn store_vectors() {
    let dir = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/transactions"
    );
    let update = std::env::var_os("UPDATE_VECTORS").is_some();
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let mut vector: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        let mut store = MemoryWorld::default();
        if let Some(limits) = vector.get("limits") {
            let mut merged = serde_json::to_value(&store.limits).unwrap();
            for (key, value) in limits.as_object().unwrap() {
                merged[key] = value.clone();
            }
            store.limits = serde_json::from_value(merged).unwrap();
        }
        let name = vector["name"].as_str().unwrap().to_owned();
        let mut changed = false;
        for (i, entry) in vector["script"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            let now: Timestamp = serde_json::from_value(entry["now"].clone()).unwrap();
            let call: WorldCall = serde_json::from_value(entry["call"].clone()).unwrap();
            let answer = match store.call(now, call) {
                Ok(result) => serde_json::json!({ "ok": result }),
                Err(error) => serde_json::json!({ "err": error }),
            };
            if entry["result"].is_null() && update {
                entry["result"] = answer;
                changed = true;
                continue;
            }
            assert_eq!(entry["result"], answer, "{name} [{i}]");
        }
        if changed {
            fs::write(&path, serde_json::to_string_pretty(&vector).unwrap() + "\n").unwrap();
        }
        count += 1;
    }
    assert!(count > 0);
}

/// A batch decides each event against the writes of those before it, and
/// fences once.
#[test]
fn a_batch_sees_its_own_writes() {
    use workflow_sdk_rs_core::protocol::world::EventsCreateBatchInput;

    let mut store = MemoryWorld::default();
    let run_id = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX";
    let now = Timestamp(1742984105076);
    let create = |event: Value| -> WorldCall {
        serde_json::from_value(serde_json::json!({
            "method": "events.create",
            "input": {"runId": run_id, "event": event, "options": {"inBand": true, "expectedSeqInBand": 1}}
        }))
        .unwrap()
    };
    store
        .call(
            now,
            create(serde_json::json!({
                "eventType": "run_created", "specVersion": 9,
                "data": {"deploymentId": "dpl_1", "workflowName": "order", "input": "ZGV2bFtbMV0sMTAwXQ=="}
            })),
        )
        .unwrap();
    let events: Vec<_> = [
        serde_json::json!({"eventType": "run_started", "specVersion": 9, "data": null}),
        serde_json::json!({"eventType": "step_created", "specVersion": 9, "correlationId": "step_1",
            "data": {"stepName": "a", "input": "ZGV2bFtbMV0sMTAwXQ=="}}),
        serde_json::json!({"eventType": "step_created", "specVersion": 9, "correlationId": "step_1",
            "data": {"stepName": "a", "input": "ZGV2bFtbMV0sMTAwXQ=="}}),
        serde_json::json!({"eventType": "wait_created", "specVersion": 9, "correlationId": "wait_1",
            "data": {"resumeAt": 1742984106076_i64}}),
    ]
    .into_iter()
    .map(|event| serde_json::from_value(event).unwrap())
    .collect();
    let batch = WorldCall::EventsCreateBatch(EventsCreateBatchInput {
        run_id: run_id.into(),
        in_band: true,
        expected_seq_in_band: Some(1),
        event_count: Some(1),
        events,
    });
    let Ok(WorldResult::EventBatch(result)) = store.call(now, batch.clone()) else {
        panic!("a batch result");
    };
    assert_eq!(result.allocated, Some(3));
    let outcomes: Vec<_> = result
        .results
        .iter()
        .map(|result| match result {
            Ok(result) => Ok(result.event.as_ref().unwrap().event_id.slot()),
            Err(error) => Err(error.sentinel.clone()),
        })
        .collect();
    assert_eq!(
        outcomes,
        [
            Ok(Some(2)),
            Ok(Some(3)),
            Err("entity_conflict".into()),
            Ok(Some(4))
        ]
    );
    assert_eq!(store.runs[run_id].seq_in_band, 4);
    // The same batch again is fenced out whole.
    let error = store.call(now, batch).unwrap_err();
    assert_eq!(error.sentinel, "in_band_superseded");
}

/// The World a directory's vectors were generated from.
#[derive(Clone, Copy, PartialEq)]
enum Reference {
    /// world-sim, which world-local's rules answer otherwise in places
    /// (`diverges`, `normalize`).
    WorldSim,
    /// world-local itself, answered exactly.
    WorldLocal,
}

/// Plays every vector of a directory against a new store each.
fn play(dir: &str, reference: Reference) {
    let mut failures = Vec::new();
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        let mut store = MemoryWorld::default();
        for (i, entry) in vector.script.into_iter().enumerate() {
            let mut answer = match store.call(entry.now, entry.call) {
                Ok(result) => serde_json::json!({ "ok": result }),
                Err(error) => serde_json::json!({ "err": error }),
            };
            if reference == Reference::WorldSim && diverges(&vector.name, i) {
                break;
            }
            let mut want = entry.result;
            if reference == Reference::WorldSim {
                normalize(&mut want);
                normalize(&mut answer);
            }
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

/// The calls where world-local's rules answer otherwise than world-sim,
/// which the vectors pin. The Rust SDK's Local World names why.
fn diverges(vector: &str, call: usize) -> bool {
    matches!(
        (vector, call),
        ("an in-band write is stamped with its occurredAt", 1)
            | ("calls on a run that does not exist", 1)
            | ("a step running when its run ended may still finish", 7)
            | ("a hook is created, receives and is disposed", 4)
            | ("a log is read a page at a time", 5)
            | ("run_started on a running run appends nothing", 2)
            | (
                "a hook whose token another run holds records hook_conflict",
                5
            )
            | (
                "a World without keys answers runs.getEncryptionKey with no key",
                0
            )
    )
}

/// Removes what world-local and world-sim report differently, as the Rust
/// SDK's Local World vector test does.
fn normalize(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            fields.remove("maxEvents");
            fields.remove("resumeId");
            fields.remove("cursor");
            // world-sim's vectors leave out an InBandSupersededError's
            // counts, which the SDK's error carries.
            if fields.contains_key("sentinel") {
                fields.remove("seq");
                fields.remove("seqInBand");
            }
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

/// Reports where `got` differs from `want`, other than in fields one of them
/// leaves out and the other holds at its default.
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

/// A run_started a writer decided before the run's run_created committed,
/// as a resilient start's can be, never starts the run before it was
/// created: its event keeps the writer's time and the run's times are the
/// run's creation.
#[test]
fn a_run_never_starts_before_it_was_created() {
    let mut store = MemoryWorld::default();
    let run_id = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX";
    let created_at = 1742984105076_i64;
    let call = |event: Value, options: Value| -> WorldCall {
        serde_json::from_value(serde_json::json!({
            "method": "events.create",
            "input": {"runId": run_id, "event": event, "options": options}
        }))
        .unwrap()
    };
    store
        .call(
            Timestamp(created_at),
            call(
                serde_json::json!({
                    "eventType": "run_created", "specVersion": 9,
                    "data": {"deploymentId": "dpl_1", "workflowName": "order", "input": "ZGV2bFtbMV0sMTAwXQ=="}
                }),
                serde_json::json!({}),
            ),
        )
        .unwrap();
    let started = store
        .call(
            Timestamp(created_at + 2),
            call(
                serde_json::json!({"eventType": "run_started", "specVersion": 9, "data": null, "occurredAt": created_at - 1}),
                serde_json::json!({"inBand": true, "expectedSeqInBand": 1}),
            ),
        )
        .unwrap();
    let started = serde_json::to_value(started).unwrap();
    assert_eq!(started["event"]["event"]["createdAt"], created_at - 1);
    assert_eq!(started["event"]["run"]["startedAt"], created_at);
    assert_eq!(started["event"]["run"]["updatedAt"], created_at);
}
