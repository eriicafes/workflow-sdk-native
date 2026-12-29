//! The storage's retention.

use serde_json::Value;
use workflow_sdk_rs_protocol::client::{ClientCall, ClientResult, StreamsGetChunksInput};
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{StreamsWriteMultiInput, WorldCall};

use crate::worlds::postgres::Config;
use crate::worlds::postgres::testing::{database_url, drop_storage, open};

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
    let writers = async || {
        let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {}.workflow_stream_writers",
            crate::worlds::postgres::schema::ident(&world.db.schema)
        )))
        .fetch_one(&world.db.pool)
        .await
        .unwrap();
        sqlx::Row::get::<i64, _>(&rows, 0)
    };
    let position = crate::worlds::streamer::WriterPosition {
        writer_id: "wrtr_1",
        chunk_seq: 0,
    };
    let duplicate = crate::worlds::postgres::streamer::append(
        &world.db,
        "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA",
        "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA-out",
        &[b"y".to_vec().into()],
        false,
        Some(position),
    )
    .await
    .ok();
    assert_eq!(duplicate, Some(false));
    assert_eq!(writers().await, 1);
    let run = |id: &'static str| {
        let world = world.clone();
        async move {
            world
                .call(
                    Timestamp(t0),
                    WorldCall::RunsGet(workflow_sdk_rs_protocol::world::RunsGetInput {
                        run_id: RunId(id.into()),
                        ..Default::default()
                    }),
                )
                .await
        }
    };
    let workflow_sdk_rs_protocol::world::WorldResult::Run(stored) =
        run("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA").await.unwrap()
    else {
        panic!()
    };
    assert!(stored.input.is_some() && stored.output.is_some());

    // Within the data retention, the sweep keeps everything.
    world.sweep(Timestamp(t0 + day / 2), None).await.unwrap();
    let workflow_sdk_rs_protocol::world::WorldResult::Run(stored) =
        run("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA").await.unwrap()
    else {
        panic!()
    };
    assert!(stored.output.is_some());

    // Past it, the runs' data is deleted, and their streams end empty.
    world.sweep(Timestamp(t0 + 2 * day), None).await.unwrap();
    let workflow_sdk_rs_protocol::world::WorldResult::Run(stored) =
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
    assert_eq!(writers().await, 0);
    let events = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {}.workflow_events WHERE run_id = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA' AND type = 'run_completed' AND payload_cbor IS NOT NULL",
        crate::worlds::postgres::schema::ident(&world.db.schema)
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
        workflow_sdk_rs_protocol::world::WorldErrorCode::NotFound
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
        workflow_sdk_rs_protocol::world::WorldErrorCode::Conflict,
        "{step:?}"
    );
    drop_storage(world).await;
}
