//! The World Remote client on a server of another process, such as another
//! SDK's. `WORLD_REMOTE_SERVER` is its URL, without which these tests are
//! skipped, `WORKFLOW_REMOTE_TOKEN` its token, and `WORLD_REMOTE_FLOW_ADDR`
//! the address it posts deliveries to, at the default flow path.

#![cfg(all(feature = "remote", feature = "testing", not(feature = "client")))]

use std::collections::BTreeMap;
use std::time::Duration;

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use workflow::rpc;
use workflow::worlds::remote::{self, Config, RemoteWorld};
use workflow::worlds::testing::world_streams;
use workflow::worlds::{
    AnalyticsRunsListInput, EventsSubscribeInput, RunsGetManyInput, RunsSetAttributesInput,
    Storage, Streamer, StreamsWriteMultiInput, World, WorldErrorCode,
};
use workflow::{Registry, step, workflow};
use workflow_sdk_rs_core::protocol::entities::AttributeChange;
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::status::Status;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Approval {
    by: String,
}

#[step]
async fn double(quantity: u32) -> u32 {
    quantity * 2
}

#[step]
async fn refuse() -> Result<(), workflow::Error> {
    Err(workflow::FatalError::msg("refused").into())
}

#[workflow]
async fn cross_order(token: String) -> Result<String, workflow::Error> {
    workflow::sleep(Duration::from_millis(50)).await;
    let (a, b) = workflow::join!(double(1), double(2));
    let hook = workflow::create_hook_with::<Approval>(workflow::HookOptions::new().token(token));
    let approval = hook.await?;
    let refused = refuse().await.is_err();
    Ok(format!("{a} {b} {} {refused}", approval.by))
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_conform() {
    let Some(world) = connect().await else { return };
    world_streams(&world).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_workflow_runs() {
    let Some(world) = connect().await else { return };
    let address = std::env::var("WORLD_REMOTE_FLOW_ADDR").expect("WORLD_REMOTE_FLOW_ADDR");
    let flow = TcpListener::bind(address).await.unwrap();
    let app = remote::handler(world.clone(), Registry::registered());
    tokio::spawn(async move { axum::serve(flow, app).await.unwrap() });

    let token = format!("cross:{}", std::process::id());
    let run = workflow::start_on(&world, cross_order, token.clone())
        .await
        .unwrap();
    let run_id = RunId(run.run_id().to_owned());
    let attributes = world
        .runs()
        .set_attributes(RunsSetAttributesInput {
            run_id: run_id.clone(),
            changes: vec![AttributeChange {
                key: "owner".into(),
                value: Some("ada".into()),
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        attributes,
        BTreeMap::from([("owner".to_owned(), "ada".to_owned())])
    );

    let approval = Approval { by: "ada".into() };
    timeout(async {
        while workflow::with_world(world.clone(), workflow::resume_hook(&token, &approval))
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(timeout(run.return_value()).await.unwrap(), "2 4 ada true");

    let missing = RunId("wrun_01JAAAAAAAAAAAAAAAAAAAAAAA".into());
    let runs = world
        .runs()
        .get_many(RunsGetManyInput {
            run_ids: vec![run_id.clone(), missing],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(runs[0].as_ref().map(|run| &run.run_id), Some(&run_id));
    assert!(runs[1].is_none());

    let listed = world
        .analytics()
        .expect("analytics")
        .runs()
        .list(AnalyticsRunsListInput {
            workflow_name: Some(runs[0].as_ref().unwrap().workflow_name.clone()),
            status: Some(Status::Completed),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(listed.data.iter().any(|run| run.run_id == run_id));

    assert!(world.features().events_feed);
    let feed = world
        .events()
        .subscribe(EventsSubscribeInput {
            run_id,
            after_slot: 1,
        })
        .await
        .unwrap()
        .expect("a feed");
    let slots: Vec<_> = timeout(
        feed.take(3)
            .map(|event| event.unwrap().event_id.slot())
            .collect(),
    )
    .await;
    assert_eq!(slots, [Some(2), Some(3), Some(4)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn errors_keep_their_names() {
    let Some(world) = connect().await else { return };
    let run_id = RunId("wrun_01JAAAAAAAAAAAAAAAAAAAAAAA".into());
    let error = world
        .runs()
        .get(workflow::worlds::RunsGetInput {
            run_id: run_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(error.sentinel, "run_not_found", "{error:?}");
    assert_eq!(error.code, WorldErrorCode::NotFound, "{error:?}");
    // A stream may belong to no run.
    world
        .streams()
        .write_multi(StreamsWriteMultiInput {
            run_id,
            name: format!("strm_{}", std::process::id()),
            chunks: vec![b"a".to_vec().into()],
        })
        .await
        .unwrap();
}

/// The served World, or `None` when no server is named.
async fn connect() -> Option<RemoteWorld> {
    let Ok(url) = std::env::var("WORLD_REMOTE_SERVER") else {
        eprintln!("WORLD_REMOTE_SERVER is not set: skipping");
        return None;
    };
    let mut client = rpc::Client::new(url);
    if let Ok(token) = std::env::var("WORKFLOW_REMOTE_TOKEN") {
        client = client.token(token);
    }
    Some(
        RemoteWorld::connect(
            client,
            Config {
                public_url: Some("http://localhost:3000".into()),
                ..Config::default()
            },
        )
        .await
        .unwrap(),
    )
}

async fn timeout<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .expect("timed out")
}
