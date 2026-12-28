//! A workflow with steps, a hook and a stream runs on a [`RemoteWorld`]
//! whose server serves the testing World: the server's executor pushes
//! each delivery to the app's flow route, which [`worlds::remote::queue`] serves.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::extract::{Path, Request, State};
use axum::response::Response;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use workflow::rpc;
use workflow::worlds::local::{Config as LocalConfig, LocalWorld};
use workflow::worlds::remote::{
    self, Config, QueueHandler, RemoteExecutor, RemoteWorld, ServeOptions,
};
use workflow::worlds::{
    Payload, StreamRef, Streamer, StreamsGetChunksInput, StreamsWriteMultiInput, World,
};
use workflow::{Registry, step, workflow};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::time::Millis;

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
    let run_id = RunId(workflow::get_step_metadata().expect("in a step").run_id);
    let streams = world.streams();
    streams
        .write_multi(StreamsWriteMultiInput {
            run_id: run_id.clone(),
            name: "receipt".into(),
            chunks: vec![Payload::from(line.into_bytes())],
        })
        .await
        .map_err(|error| workflow::Error::new(error.message))?;
    streams
        .close(StreamRef {
            run_id,
            name: "receipt".into(),
        })
        .await
        .map_err(|error| workflow::Error::new(error.message))?;
    Ok(())
}

#[workflow]
async fn remote_order(quantity: u32) -> Result<String, workflow::Error> {
    let total = price(quantity).await;
    let hook = workflow::create_hook_with::<Approval>(
        workflow::HookOptions::new().token(format!("remote-order:{quantity}")),
    );
    let approval = hook.await?;
    let line = format!("{quantity} for {total}, approved by {}", approval.by);
    publish(line.clone()).await?;
    Ok(line)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_workflow_runs_on_a_remote_world() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1/workflow", server.local_addr().unwrap());
    let flow = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let flow_url = format!(
        "http://{}/.well-known/workflow/v1/flow",
        flow.local_addr().unwrap()
    );

    // The server: the testing World over World Remote, pushing its
    // deliveries to the app's flow route.
    let served = LocalWorld::open_temp(RemoteExecutor::new(flow_url, Some(TOKEN.into())));
    serve(server, served.clone());

    // The app: the client, and the executor behind its flow route.
    let world = connect(&base, None).await;
    REMOTE.set(world.clone()).ok().expect("set once");
    let app = axum::Router::new()
        .route("/.well-known/workflow/v1/flow", axum::routing::any(handle))
        .with_state(remote::queue(world.clone(), Registry::registered()));
    tokio::spawn(async move { axum::serve(flow, app).await.unwrap() });

    let run = workflow::start_on(&world, remote_order, 4).await.unwrap();
    let approval = Approval { by: "ada".into() };
    timeout(async {
        while workflow::with_world(
            world.clone(),
            workflow::resume_hook("remote-order:4", &approval),
        )
        .await
        .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(
        timeout(run.return_value()).await.unwrap(),
        "4 for 12, approved by ada"
    );

    // The stream reads through the server's stream route, to its end.
    let mut chunks = Vec::new();
    let mut cursor = None;
    loop {
        let page = world
            .streams()
            .get_chunks(StreamsGetChunksInput {
                run_id: RunId(run.run_id().to_owned()),
                name: "receipt".into(),
                start_index: cursor.is_none().then_some(0),
                cursor: cursor.take(),
                limit: None,
                wait: Some(Millis(5000)),
            })
            .await
            .unwrap();
        chunks.extend(page.data.into_iter().map(|chunk| chunk.data.0.to_vec()));
        if page.done {
            break;
        }
        cursor = page.cursor;
    }
    assert_eq!(chunks, vec![b"4 for 12, approved by ada".to_vec()]);
    // The served World holds what the app wrote.
    assert_eq!(
        stream_chunks(&served, run.run_id(), "receipt").await,
        vec![b"4 for 12, approved by ada".to_vec()]
    );
}

#[workflow]
async fn pinned_order(quantity: u32) -> Result<u32, workflow::Error> {
    Ok(price(quantity).await)
}

#[tokio::test(flavor = "multi_thread")]
async fn deliveries_reach_the_deployment_a_run_is_pinned_to() {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1/workflow", server.local_addr().unwrap());
    let flow = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", flow.local_addr().unwrap());

    // The server routes each delivery to the deployment it is addressed
    // to, so its World declares deployment affinity.
    let flow_url = move |deployment: &str| Ok(format!("{origin}/{deployment}/flow"));
    let config = LocalConfig {
        deployment_affinity: true,
        ..LocalConfig::new(data_dir("affinity"))
    };
    let served =
        LocalWorld::open_with(config, RemoteExecutor::new(flow_url, Some(TOKEN.into()))).unwrap();
    serve(server, served.clone());

    // The app's deployment dpl_a serves its flow route under /dpl_a.
    let world = connect(&base, Some("dpl_a")).await;
    assert!(world.capabilities().deployment_affinity);
    let reached = Arc::new(Mutex::new(Vec::new()));
    let app = axum::Router::new()
        .route("/{deployment}/flow", axum::routing::any(handle_deployment))
        .with_state((
            remote::queue(world.clone(), Registry::registered()),
            reached.clone(),
        ));
    tokio::spawn(async move { axum::serve(flow, app).await.unwrap() });

    let run = workflow::start_on(&world, pinned_order, 5).await.unwrap();
    assert_eq!(timeout(run.return_value()).await.unwrap(), 15);
    let reached = reached.lock().unwrap();
    assert!(!reached.is_empty());
    assert!(
        reached.iter().all(|deployment| deployment == "dpl_a"),
        "{reached:?}"
    );
}

/// Serves `world` over World Remote on `listener`.
fn serve(listener: TcpListener, world: impl World) {
    let options = ServeOptions {
        token: Some(TOKEN.into()),
        ..ServeOptions::default()
    };
    let app = axum::Router::new().nest("/v1/workflow", remote::serve(world, options));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
}

/// Connects the app's World, of `deployment_id` when one is given.
async fn connect(base: &str, deployment_id: Option<&str>) -> RemoteWorld {
    let client = rpc::Client::new(base).token(TOKEN);
    let config = Config {
        deployment_id: deployment_id.map(str::to_owned),
        ..Config::default()
    };
    RemoteWorld::connect(client, config).await.unwrap()
}

/// The flow route.
async fn handle(State(flow): State<QueueHandler>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let body = to_bytes(body, 1 << 20).await.unwrap_or_default();
    let response = flow.handle(http::Request::from_parts(parts, body)).await;
    response.map(Body::from)
}

async fn timeout<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .expect("timed out")
}

/// The flow route of a deployment, which records the deployments it
/// served.
async fn handle_deployment(
    State((flow, reached)): State<(QueueHandler, Arc<Mutex<Vec<String>>>)>,
    Path(deployment): Path<String>,
    request: Request,
) -> Response {
    reached.lock().unwrap().push(deployment);
    handle(State(flow), request).await
}

/// Returns an empty data directory for a test.
fn data_dir(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("workflow-remote-e2e-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// The chunks written to a run's stream.
async fn stream_chunks(
    world: &impl workflow::worlds::World,
    run_id: &str,
    name: &str,
) -> Vec<Vec<u8>> {
    let mut chunks = Vec::new();
    let mut cursor = None;
    loop {
        let page = world
            .streams()
            .get_chunks(
                workflow_sdk_rs_core::protocol::client::StreamsGetChunksInput {
                    run_id: workflow_sdk_rs_core::protocol::ids::RunId(run_id.to_owned()),
                    name: name.to_owned(),
                    cursor: cursor.take(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        chunks.extend(page.data.into_iter().map(|chunk| chunk.data.0.to_vec()));
        match page.cursor {
            Some(next) if page.has_more => cursor = Some(next),
            _ => return chunks,
        }
    }
}
