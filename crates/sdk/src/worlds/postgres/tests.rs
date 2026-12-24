//! The World vectors in `spec/vectors/world`, whose reference is world-sim,
//! and in `spec/vectors/world-local`, whose reference is world-local,
//! through the Postgres World's storage, each in a schema of its own, and
//! the storage's streams, retention and swept runs. They run on the
//! database `DATABASE_URL` names, and are skipped when it names none.

use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::Deserialize;
use serde_json::Value;
use workflow_native_protocol::client::{
    ClientCall, ClientResult, RunRef, StreamInfo, StreamRef, StreamsGetChunksInput,
};
use workflow_native_protocol::ids::RunId;
use workflow_native_protocol::time::Timestamp;
use workflow_native_protocol::world::{StreamsWriteMultiInput, WorldCall};

use super::{Config, Storage};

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

/// The database the tests run on, when `DATABASE_URL` names one.
fn database_url() -> Option<String> {
    std::env::var("DATABASE_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
}

/// A schema no other test uses.
fn schema(name: &str) -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "wtest_{}_{}_{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// Storage in a new schema, with `config`'s other settings.
async fn open(url: &str, name: &str, config: Config) -> Storage {
    let config = Config {
        connection_string: url.to_owned(),
        max_pool_size: 4,
        schema: schema(name),
        // The vectors' runs are single-orchestrator runs.
        spec_version: 9,
        ..config
    };
    Storage::connect(&config).await.unwrap()
}

/// Drops the storage's schema and closes its pool.
async fn drop_storage(storage: Storage) {
    let sql = format!(
        "DROP SCHEMA IF EXISTS {} CASCADE",
        super::schema::ident(&storage.db.schema)
    );
    let _ = sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&storage.db.pool)
        .await;
    storage.db.pool.close().await;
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

#[tokio::test(flavor = "multi_thread")]
async fn streams_read_from_index_zero_and_end_at_their_close() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "streams", Config::default()).await;
    let run_id = RunId("wrun_1".into());
    let name = "wrun_1-out".to_owned();
    for chunks in [vec![b"a".to_vec(), b"b".to_vec()], vec![b"c".to_vec()]] {
        let call = WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
            run_id: run_id.clone(),
            name: name.clone(),
            chunks: chunks.into_iter().map(Into::into).collect(),
        });
        world.call(Timestamp(0), call).await.unwrap();
    }
    let stream = StreamRef {
        run_id: run_id.clone(),
        name: name.clone(),
    };
    world
        .client_call(Timestamp(0), ClientCall::StreamsClose(stream.clone()))
        .await
        .unwrap();
    // Chunks written after the stream's end are dropped.
    world
        .call(
            Timestamp(0),
            WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
                run_id: run_id.clone(),
                name: name.clone(),
                chunks: vec![b"late".to_vec().into()],
            }),
        )
        .await
        .unwrap();

    let read = async |input| match world
        .client_call(Timestamp(0), ClientCall::StreamsGetChunks(input))
        .await
        .unwrap()
    {
        ClientResult::StreamChunks(page) => page,
        other => panic!("{other:?}"),
    };
    let first = read(StreamsGetChunksInput {
        run_id: run_id.clone(),
        name: name.clone(),
        limit: Some(2),
        ..Default::default()
    })
    .await;
    let indexes: Vec<u64> = first.data.iter().map(|chunk| chunk.index).collect();
    assert_eq!(indexes, [0, 1]);
    assert!(first.has_more && !first.done);
    let second = read(StreamsGetChunksInput {
        run_id: run_id.clone(),
        name: name.clone(),
        cursor: first.cursor,
        limit: Some(2),
        ..Default::default()
    })
    .await;
    assert_eq!(second.data.len(), 1);
    assert_eq!(second.data[0].index, 2);
    assert_eq!(second.data[0].data.as_bytes(), b"c");
    assert!(!second.has_more && second.done && second.cursor.is_none());
    let tail = read(StreamsGetChunksInput {
        run_id: run_id.clone(),
        name: name.clone(),
        start_index: Some(-1),
        ..Default::default()
    })
    .await;
    assert_eq!(tail.data[0].data.as_bytes(), b"c");
    assert_eq!(tail.data[0].index, 2);
    assert_eq!(
        world
            .client_call(Timestamp(0), ClientCall::StreamsGetInfo(stream))
            .await
            .unwrap(),
        ClientResult::StreamInfo(StreamInfo {
            tail_index: 2,
            done: true,
        })
    );
    assert_eq!(
        world
            .client_call(Timestamp(0), ClientCall::StreamsList(RunRef { run_id }))
            .await
            .unwrap(),
        ClientResult::StreamNames(vec![name])
    );
    drop_storage(world).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_that_waits_is_woken_by_a_chunk() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "wait", Config::default()).await;
    let read = StreamsGetChunksInput {
        run_id: RunId("wrun_1".into()),
        name: "out".into(),
        wait: Some(workflow_native_protocol::time::Millis(10_000)),
        ..Default::default()
    };
    let waiting = tokio::spawn({
        let world = world.clone();
        async move {
            let started = std::time::Instant::now();
            let page = world
                .client_call(Timestamp(0), ClientCall::StreamsGetChunks(read))
                .await
                .unwrap();
            (page, started.elapsed())
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    world
        .call(
            Timestamp(0),
            WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
                run_id: RunId("wrun_1".into()),
                name: "out".into(),
                chunks: vec![b"hi".to_vec().into()],
            }),
        )
        .await
        .unwrap();
    let (page, waited) = waiting.await.unwrap();
    let ClientResult::StreamChunks(page) = page else {
        panic!("{page:?}");
    };
    assert_eq!(page.data.len(), 1);
    assert!(waited < std::time::Duration::from_secs(5), "{waited:?}");
    drop_storage(world).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn retention_deletes_data_then_runs_and_refuses_late_writes() {
    let Some(url) = database_url() else {
        return;
    };
    let day: i64 = 86_400_000;
    let world = open(
        &url,
        "retention",
        Config {
            data_retention: Some(std::time::Duration::from_millis(day as u64)),
            metadata_retention: Some(std::time::Duration::from_millis(7 * day as u64)),
            ..Config::default()
        },
    )
    .await;
    // Two runs that end, one with a stream.
    let t0 = 1_742_984_105_076_i64;
    for run in [
        "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA",
        "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWB",
    ] {
        for (i, event) in [
            serde_json::json!({"eventType": "run_created", "specVersion": 9, "data": {"deploymentId": "d", "workflowName": "w", "input": "AQID"}}),
            serde_json::json!({"eventType": "run_started", "specVersion": 9}),
            serde_json::json!({"eventType": "run_completed", "specVersion": 9, "data": {"output": "BAU="}}),
        ]
        .into_iter()
        .enumerate()
        {
            let call: WorldCall = serde_json::from_value(serde_json::json!({
                "method": "events.create",
                "input": {"runId": run, "event": event, "options": {}},
            }))
            .unwrap();
            world
                .call(Timestamp(t0 + i as i64), call)
                .await
                .unwrap_or_else(|error| panic!("{run} [{i}]: {error:?}"));
        }
    }
    world
        .call(
            Timestamp(t0),
            WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
                run_id: RunId("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA".into()),
                name: "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA-out".into(),
                chunks: vec![b"x".to_vec().into()],
            }),
        )
        .await
        .unwrap();
    let run = |id: &'static str| {
        let world = world.clone();
        async move {
            world
                .call(
                    Timestamp(t0),
                    WorldCall::RunsGet(workflow_native_protocol::world::RunsGetInput {
                        run_id: RunId(id.into()),
                    }),
                )
                .await
        }
    };
    let workflow_native_protocol::world::WorldResult::Run(stored) =
        run("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA").await.unwrap()
    else {
        panic!()
    };
    assert!(stored.input.is_some() && stored.output.is_some());

    // Within the data retention, the sweep keeps everything.
    world.sweep(Timestamp(t0 + day / 2), None).await.unwrap();
    let workflow_native_protocol::world::WorldResult::Run(stored) =
        run("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA").await.unwrap()
    else {
        panic!()
    };
    assert!(stored.output.is_some());

    // Past it, the runs' data is deleted, and their streams end empty.
    world.sweep(Timestamp(t0 + 2 * day), None).await.unwrap();
    let workflow_native_protocol::world::WorldResult::Run(stored) =
        run("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA").await.unwrap()
    else {
        panic!()
    };
    assert!(
        stored.input.is_none() && stored.output.is_none(),
        "{stored:?}"
    );
    assert!(stored.expired_at.is_some());
    let ClientResult::StreamChunks(page) = world
        .client_call(
            Timestamp(t0),
            ClientCall::StreamsGetChunks(StreamsGetChunksInput {
                run_id: RunId("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA".into()),
                name: "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA-out".into(),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(page.data.is_empty() && page.done);
    let events = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {}.workflow_events WHERE run_id = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA' AND type = 'run_completed' AND payload_cbor IS NOT NULL",
        super::schema::ident(&world.db.schema)
    )))
    .fetch_one(&world.db.pool)
    .await
    .unwrap();
    assert_eq!(sqlx::Row::get::<i64, _>(&events, 0), 0);

    // Past the metadata retention, the runs are deleted, and a late write
    // to one is refused as a write to an ended run.
    world.sweep(Timestamp(t0 + 8 * day), None).await.unwrap();
    let error = run("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA").await.unwrap_err();
    assert_eq!(
        error.code,
        workflow_native_protocol::world::WorldErrorCode::NotFound
    );
    let late = |event: Value| {
        let world = world.clone();
        async move {
            let call: WorldCall = serde_json::from_value(serde_json::json!({
                "method": "events.create",
                "input": {"runId": "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWB", "event": event, "options": {}},
            }))
            .unwrap();
            world.call(Timestamp(t0 + 9 * day), call).await.unwrap_err()
        }
    };
    let started = late(serde_json::json!({"eventType": "run_started", "specVersion": 9})).await;
    assert_eq!(started.sentinel, "run_expired", "{started:?}");
    let step = late(serde_json::json!({"eventType": "step_completed", "specVersion": 9, "correlationId": "step_1", "data": {"result": "AQ=="}})).await;
    assert_eq!(
        step.code,
        workflow_native_protocol::world::WorldErrorCode::Conflict,
        "{step:?}"
    );
    drop_storage(world).await;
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
            if reference == Reference::WorldSim && diverges(&vector.name, i).is_some() {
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

/// The calls where the Postgres World answers otherwise than world-sim,
/// which the vectors pin, and why: where world-local does.
fn diverges(vector: &str, call: usize) -> Option<&'static str> {
    let reason = match (vector, call) {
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
