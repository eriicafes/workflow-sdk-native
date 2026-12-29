//! The World vectors in `spec/vectors/world`, whose reference is world-sim,
//! and in `spec/vectors/world-local`, whose reference is world-local,
//! through the Postgres World's storage.

use std::fs;

use serde::Deserialize;
use serde_json::Value;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::WorldCall;

use crate::worlds::postgres::Config;
use crate::worlds::postgres::testing::{database_url, drop_storage, open};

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

#[tokio::test(flavor = "multi_thread")]
async fn world_vectors() {
    let Some(url) = database_url() else {
        eprintln!("DATABASE_URL is not set: skipping the Postgres World's vectors");
        return;
    };
    play(
        &url,
        concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/world"),
        Reference::WorldSim,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn world_local_vectors() {
    let Some(url) = database_url() else {
        eprintln!("DATABASE_URL is not set: skipping the Postgres World's vectors");
        return;
    };
    play(
        &url,
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../spec/vectors/world-local"
        ),
        Reference::WorldLocal,
    )
    .await;
}

/// The World a directory's vectors were generated from.
#[derive(Clone, Copy, PartialEq)]
enum Reference {
    /// world-sim, which the Postgres World answers otherwise in places
    /// (`diverges`, `normalize`).
    WorldSim,
    /// world-local, which the Postgres World answers as it does.
    WorldLocal,
}

/// Plays every vector of a directory, each in a new schema.
async fn play(url: &str, dir: &str, reference: Reference) {
    let mut failures = Vec::new();
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        let world = open(url, "vector", Config::default()).await;
        for (i, entry) in vector.script.into_iter().enumerate() {
            let mut answer = match world.call(entry.now, entry.call).await {
                Ok(result) => serde_json::json!({ "ok": result }),
                Err(error) => serde_json::json!({ "err": error }),
            };
            if diverges(reference, &vector.name, i).is_some() {
                break;
            }
            let mut want = entry.result;
            normalize(&mut want, reference);
            normalize(&mut answer, reference);
            if let Err(path) = covers(&want, &answer, String::new()) {
                failures.push(format!(
                    "{} [{i}]: {path} differs\nwant: {}\ngot:  {}",
                    vector.name, want, answer
                ));
                break;
            }
        }
        drop_storage(world).await;
        count += 1;
    }
    assert!(count > 0);
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

/// The calls where the Postgres World answers otherwise than the vectors'
/// reference, and why: against world-sim, where world-local does, and
/// against either, where the Postgres World serves what the reference
/// doesn't.
fn diverges(reference: Reference, vector: &str, call: usize) -> Option<&'static str> {
    let reason = match (vector, call) {
        ("calls the reference World does not serve", 0) => {
            "the World runs lock ticks, and refuses a tick it did not name"
        }
        (
            "world-local runs no lock ticks: a waiting call names no tick and locks.tick is not served",
            4,
        ) => "the World runs lock ticks, and refuses a tick it did not name",
        _ if reference == Reference::WorldLocal => return None,
        ("an in-band write is stamped with its occurredAt", 1) => {
            "the World sets the run's lifecycle times from the write's occurredAt"
        }
        ("calls on a run that does not exist", 1) => {
            "the World refuses a run_started of a run that does not exist"
        }
        ("a step running when its run ended may still finish", 7) => {
            "the World refuses a step_started on an ended run as a start"
        }
        ("a hook is created, receives and is disposed", 4) => {
            "the World answers a hook_received without its hook"
        }
        ("run_started on a running run appends nothing", 2) => {
            "the World answers a run_started of a running run with its log"
        }
        ("a log is read a page at a time", 5) => "the World's events cursor is `key:<eventId>`",
        ("a hook whose token another run holds records hook_conflict", 5) => {
            "the World answers a hook_conflict without the run"
        }
        _ => return None,
    };
    Some(reason)
}

/// Removes what world-sim's vectors report otherwise (`maxEvents`,
/// `resumeId`, a page's cursor, and wait IDs, as world-local's tests
/// explain), and for every reference the run's `startedAt` of a run that
/// was never started, which world-local leaves out.
fn normalize(value: &mut Value, reference: Reference) {
    match value {
        Value::Object(fields) => {
            if reference == Reference::WorldSim {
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
            }
            fields
                .values_mut()
                .for_each(|value| normalize(value, reference));
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|value| normalize(value, reference)),
        _ => {}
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
