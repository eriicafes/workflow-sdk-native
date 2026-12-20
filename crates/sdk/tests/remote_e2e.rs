//! A workflow with steps, a hook and a stream runs on a [`RemoteWorld`]
//! whose server serves the testing World: the server's executor pushes
//! each delivery to the app's flow route, which runs it through
//! [`RemoteWorld::handle`].

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::extract::{Path, Request, State};
use axum::response::Response;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use workflow::remote::{RemoteExecutor, RemoteOptions, RemoteWorld, router};
use workflow::testing::TestWorld;
use workflow::world::World;
use workflow::{Worker, step, workflow};
use workflow_native_core::protocol::client::{
    ClientCall, ClientResult, StreamRef, StreamsGetChunksInput,
};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::time::Millis;
use workflow_native_core::protocol::world::WorldCall;

const TOKEN: &str = "secret";

/// The World the steps write streams through.
static REMOTE: OnceLock<RemoteWorld> = OnceLock::new();

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Approval {
    by: String,
}

#[step]
async fn price(quantity: u32) -> u32 {
    quantity * 3
}

#[step]
async fn publish(line: String) -> Result<(), workflow::Error> {
    let world = REMOTE.get().expect("the remote World is set");
    let run_id = RunId(workflow::step::metadata().expect("in a step").run_id);
    world
        .call(WorldCall::StreamsWrite {
            run_id: run_id.clone(),
            name: "receipt".into(),
            chunks: vec![Payload(line.into_bytes())],
        })
        .await
        .map_err(|error| workflow::Error::new(error.message))?;
    world
        .client_call(ClientCall::StreamsClose(StreamRef {
            run_id,
            name: "receipt".into(),
        }))
        .await
        .map_err(|error| workflow::Error::new(error.message))?;
    Ok(())
}

#[workflow]
async fn remote_order(quantity: u32) -> Result<String, workflow::Error> {
    let total = price(quantity).await;
    let hook = workflow::create_hook_with::<Approval>(workflow::HookOptions {
        token: Some(format!("remote-order:{quantity}")),
        ..Default::default()
    });
    let approval = hook.await?;
    let line = format!("{quantity} for {total}, approved by {}", approval.by);
    publish(line.clone()).await?;
    Ok(line)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_workflow_runs_on_a_remote_world() {
    // The server: the testing World over World Remote.
    let served = TestWorld::new();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1/workflow", server.local_addr().unwrap());
    let options = RemoteOptions {
        token: Some(TOKEN.into()),
        ..RemoteOptions::default()
    };
    let app = axum::Router::new().nest("/v1/workflow", router(served.clone(), options));
    tokio::spawn(async move { axum::serve(server, app).await.unwrap() });

    // The app: its flow route runs deliveries on a RemoteWorld.
    let world = RemoteWorld::connect(&base, Some(TOKEN.into()))
        .await
        .unwrap();
    REMOTE.set(world.clone()).ok().expect("set once");
    let worker = Arc::new(Worker::new(world.clone()));
    let flow = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flow_url = format!(
        "http://{}/.well-known/workflow/v1/flow",
        flow.local_addr().unwrap()
    );
    let app = axum::Router::new()
        .route("/.well-known/workflow/v1/flow", axum::routing::any(handle))
        .with_state((world.clone(), worker.clone()));
    tokio::spawn(async move { axum::serve(flow, app).await.unwrap() });

    // The server pushes the World's deliveries to the flow route.
    let executor = RemoteExecutor::new(served.clone(), flow_url, Some(TOKEN.into()));
    tokio::spawn(async move { executor.run().await });

    let client = worker.client();
    let run = client.start(remote_order, 4).await.unwrap();
    let approval = Approval { by: "ada".into() };
    timeout(async {
        while client
            .resume_hook("remote-order:4", &approval)
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(
        timeout(run.result()).await.unwrap(),
        "4 for 12, approved by ada"
    );

    // The stream reads through the server's stream route, to its end.
    let mut chunks = Vec::new();
    let mut cursor = None;
    loop {
        let page = world
            .client_call(ClientCall::StreamsGetChunks(StreamsGetChunksInput {
                run_id: RunId(run.id().to_owned()),
                name: "receipt".into(),
                start_index: cursor.is_none().then_some(0),
                cursor: cursor.take(),
                limit: None,
                wait: Some(Millis(5000)),
            }))
            .await
            .unwrap();
        let ClientResult::StreamChunks(page) = page else {
            panic!("read {page:?}");
        };
        chunks.extend(page.data.into_iter().map(|chunk| chunk.data.0));
        if page.done {
            break;
        }
        cursor = page.cursor;
    }
    assert_eq!(chunks, vec![b"4 for 12, approved by ada".to_vec()]);
    // The served World holds what the app wrote.
    assert_eq!(
        served.stream(run.id(), "receipt"),
        vec![b"4 for 12, approved by ada".to_vec()]
    );
}

#[workflow]
async fn pinned_order(quantity: u32) -> Result<u32, workflow::Error> {
    Ok(price(quantity).await)
}

#[tokio::test(flavor = "multi_thread")]
async fn deliveries_reach_the_deployment_a_run_is_pinned_to() {
    let served = TestWorld::new();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1/workflow", server.local_addr().unwrap());
    let options = RemoteOptions {
        token: Some(TOKEN.into()),
        deployment_affinity: true,
        ..RemoteOptions::default()
    };
    let app = axum::Router::new().nest("/v1/workflow", router(served.clone(), options));
    tokio::spawn(async move { axum::serve(server, app).await.unwrap() });

    // The app's deployment dpl_a serves its flow route under /dpl_a.
    let world = RemoteWorld::connect(&base, Some(TOKEN.into()))
        .await
        .unwrap()
        .with_deployment_id("dpl_a");
    assert!(world.capabilities().deployment_affinity);
    let worker = Arc::new(Worker::new(world.clone()));
    let flow = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", flow.local_addr().unwrap());
    let reached = Arc::new(Mutex::new(Vec::new()));
    let app = axum::Router::new()
        .route("/{deployment}/flow", axum::routing::any(handle_deployment))
        .with_state((world.clone(), worker.clone(), reached.clone()));
    tokio::spawn(async move { axum::serve(flow, app).await.unwrap() });

    let flow_url = move |deployment: &str| Ok(format!("{origin}/{deployment}/flow"));
    let executor = RemoteExecutor::new(served.clone(), flow_url, Some(TOKEN.into()));
    tokio::spawn(async move { executor.run().await });

    let run = worker.client().start(pinned_order, 5).await.unwrap();
    assert_eq!(timeout(run.result()).await.unwrap(), 15);
    let reached = reached.lock().unwrap();
    assert!(!reached.is_empty());
    assert!(
        reached.iter().all(|deployment| deployment == "dpl_a"),
        "{reached:?}"
    );
}

/// The flow route.
async fn handle(
    State((world, worker)): State<(RemoteWorld, Arc<Worker>)>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let body = to_bytes(body, 1 << 20).await.unwrap_or_default();
    let response = world
        .handle(&worker, http::Request::from_parts(parts, body))
        .await;
    response.map(Body::from)
}

async fn timeout<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .expect("timed out")
}

/// A deployment's flow route state: the app and the deployments it served.
type DeploymentApp = (RemoteWorld, Arc<Worker>, Arc<Mutex<Vec<String>>>);

/// The flow route of a deployment, which records the deployments it
/// served.
async fn handle_deployment(
    State((world, worker, reached)): State<DeploymentApp>,
    Path(deployment): Path<String>,
    request: Request,
) -> Response {
    reached.lock().unwrap().push(deployment);
    handle(State((world, worker)), request).await
}
