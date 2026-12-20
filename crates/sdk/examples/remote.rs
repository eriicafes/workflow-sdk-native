//! A World served over World Remote, and an app that runs its workflows on
//! it, in one process.
//!
//! The server serves the in-memory test World under `/v1/workflow` and
//! pushes the World's deliveries to the app's flow route. The app runs
//! them on a [`RemoteWorld`] pointed at the server. A Workflow SDK app
//! would use `@workflow/world-remote` with the same URL and token.
//!
//! ```sh
//! cargo run -p workflow-sdk-rs --example remote --features remote,testing
//! ```

use std::sync::Arc;

use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::response::Response;
use tokio::net::TcpListener;
use workflow::remote::{Manifest, RemoteExecutor, RemoteOptions, RemoteWorld, router};
use workflow::testing::TestWorld;
use workflow::{Runners, Worker, step, workflow};

const TOKEN: &str = "a secret both sides share";

#[step]
async fn greet(name: String) -> String {
    format!("hello, {name}")
}

#[workflow]
async fn hello(name: String) -> String {
    greet(name).await
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The server.
    let world = TestWorld::new();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}/v1/workflow", listener.local_addr()?);
    let options = RemoteOptions {
        token: Some(TOKEN.into()),
        manifest: Some(Manifest::of(&Runners::linked())),
        ..RemoteOptions::default()
    };
    let server = axum::Router::new().nest("/v1/workflow", router(world.clone(), options));
    tokio::spawn(async move { axum::serve(listener, server).await });
    println!("serving World Remote at {base}");

    // The app: its flow route runs the deliveries the server pushes.
    let remote = RemoteWorld::connect(&base, Some(TOKEN.into()))
        .await
        .map_err(|error| error.message)?;
    let worker = Arc::new(Worker::new(remote.clone()));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let flow = format!(
        "http://{}/.well-known/workflow/v1/flow",
        listener.local_addr()?
    );
    let app = axum::Router::new()
        .route(
            "/.well-known/workflow/v1/flow",
            axum::routing::post(flow_route),
        )
        .with_state((remote, worker.clone()));
    tokio::spawn(async move { axum::serve(listener, app).await });

    let executor = RemoteExecutor::new(world, flow, Some(TOKEN.into()));
    tokio::spawn(async move { executor.run().await });

    let run = worker.client().start(hello, "ada".into()).await?;
    println!("{}: {}", run.id(), run.result().await?);
    Ok(())
}

/// The app's flow route.
async fn flow_route(
    State((world, worker)): State<(RemoteWorld, Arc<Worker>)>,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let body = to_bytes(body, 8 << 20).await.unwrap_or_default();
    let response = world
        .handle(&worker, http::Request::from_parts(parts, body))
        .await;
    response.map(Body::from)
}
