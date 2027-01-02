//! How the Local World's transactions share its connections, and its
//! database with other processes.

use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use futures_util::FutureExt;
use rusqlite::Connection;
use serde_json::json;
use workflow_sdk_rs_protocol::client::StreamsGetChunksInput;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{WorldCall, WorldResult};

use crate::clock::Clock;
use crate::worlds::dispatch::storage_call;
use crate::worlds::local::db::{Config, DATABASE_FILE_NAME, Storage};
use crate::worlds::local::records::{StoreError, StoreResult};
use crate::worlds::local::streamer::stream_info;
use crate::worlds::{Streamer, Transactions};

const RUN: &str = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX";
const NOW: Timestamp = Timestamp(1_742_984_105_076);

/// How long a test checks that a write still waits.
const PAUSE: Duration = Duration::from_millis(50);

#[tokio::test]
async fn reads_go_on_while_a_transaction_is_open() {
    let (_, storage) = open("reads");
    storage_call(&storage, create()).await.unwrap();
    let transaction = storage.begin().await.unwrap();
    let run = storage_call(&storage, get()).await.unwrap();
    assert!(matches!(run, WorldResult::Run(_)), "{run:?}");
    transaction.rollback().await.unwrap();
}

#[tokio::test]
async fn a_write_waits_for_the_open_transaction() {
    let (_, storage) = open("writes");
    let transaction = storage.begin().await.unwrap();
    let mut write = std::pin::pin!(storage_call(&storage, create()));
    tokio::time::timeout(PAUSE, &mut write).await.unwrap_err();
    drop(transaction);
    write.await.unwrap();
}

#[tokio::test]
async fn a_write_waits_for_another_processs_transaction() {
    let (dir, storage) = open("processes");
    let other = Connection::open(dir.join(DATABASE_FILE_NAME)).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    let mut write = std::pin::pin!(storage_call(&storage, create()));
    tokio::time::timeout(PAUSE, &mut write).await.unwrap_err();
    other.execute_batch("ROLLBACK").unwrap();
    write.await.unwrap();
}

#[tokio::test]
async fn a_read_sees_one_snapshot() {
    let (_, storage) = open("snapshot");
    let name = "strm_1";
    let input: StreamsGetChunksInput =
        serde_json::from_value(json!({"runId": "wrun_1", "name": name})).unwrap();
    // The last chunk and the stream's end commit between two statements.
    let page = storage
        .read(|database| {
            assert_eq!(stream_info(&database.db, name)?, (0, false));
            let mut writer = storage.writer().now_or_never().unwrap();
            let last = [b"last".to_vec().into()];
            writer.append_stream(NOW, "wrun_1", name, &last, true, None)?;
            database.read_chunks(&input)
        })
        .unwrap();
    assert!(page.data.is_empty() && !page.done, "{page:?}");

    // A read that fails leaves no snapshot to the next.
    let failed: StoreResult<()> = storage.read(|database| {
        stream_info(&database.db, name)?;
        Err(StoreError::Doc("refused".into()))
    });
    failed.unwrap_err();
    let page = storage
        .read(|database| database.read_chunks(&input))
        .unwrap();
    assert!(page.data.len() == 1 && page.done, "{page:?}");
}

#[tokio::test]
async fn a_write_signals_the_waiters_of_its_run_or_stream() {
    let (_, storage) = open("signals");
    let run = storage.changes(RUN);
    let other = storage.changes("wrun_other");
    storage_call(&storage, create()).await.unwrap();
    assert!(run.has_changed().unwrap());

    let stream = storage.changes("out");
    let write = json!({"runId": RUN, "name": "out", "chunks": ["AQ=="]});
    let write = serde_json::from_value(write).unwrap();
    storage.streams().write_multi(write).await.unwrap();
    assert!(stream.has_changed().unwrap());

    let stream = storage.changes("out");
    let close = json!({"runId": RUN, "name": "out"});
    let close = serde_json::from_value(close).unwrap();
    storage.streams().close(close).await.unwrap();
    assert!(stream.has_changed().unwrap());
    assert!(!other.has_changed().unwrap());
}

fn open(name: &str) -> (PathBuf, Storage) {
    let dir = std::env::temp_dir().join(format!("world-local-tx-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let config = Config {
        data_dir: Some(dir.clone()),
        clock: Clock::from_fn(|| SystemTime::UNIX_EPOCH + Duration::from_millis(NOW.0 as u64)),
        ..Config::default()
    };
    (dir, Storage::open(&config).unwrap())
}

fn create() -> WorldCall {
    serde_json::from_value(json!({"method": "events.create", "input": {
        "runId": RUN,
        "event": {"eventType": "run_created", "specVersion": 9, "data": {
            "workflowName": "order", "deploymentId": "dpl_1", "input": "ZGV2bFtbMV0sMTAwXQ=="}}}}))
    .unwrap()
}

fn get() -> WorldCall {
    serde_json::from_value(json!({"method": "runs.get", "input": {
        "runId": RUN}}))
    .unwrap()
}
