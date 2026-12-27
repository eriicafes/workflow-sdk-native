//! A World served over World Remote, and an app that runs its workflows on
//! it, in one process.
//!
//! The server holds the in-memory test World, serves it under
//! `/v1/workflow` and executes its deliveries by posting them to the app's
//! flow route. The app is the client and the executor: it uses the World
//! through a [`RemoteWorld`] and runs the deliveries its flow route
//! receives. A Workflow SDK app would use `@eriicafes/workflow-world-remote` with the
//! same URL and token.
//!
//! ```sh
//! cargo run -p workflow-sdk-rs --example remote --features server,remote,testing
//! ```

use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::response::Response;
use tokio::net::TcpListener;
use workflow::server::{self, Manifest, Options, RemoteExecutor};
use workflow::worlds::local::LocalWorld;
use workflow::worlds::remote::{self, Config, QueueHandler, RemoteWorld};
use workflow::{Client, Registry, step, workflow};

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
    let server_listener = TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}/v1/workflow", server_listener.local_addr()?);
    let app_listener = TcpListener::bind("127.0.0.1:0").await?;
    let flow = format!(
        "http://{}/.well-known/workflow/v1/flow",
        app_listener.local_addr()?
    );

    // The server: the World, executing its deliveries by posting them to
    // the app's flow route.
    let world = LocalWorld::open_temp(RemoteExecutor::new(flow, Some(TOKEN.into())));
    let options = Options {
        token: Some(TOKEN.into()),
        manifest: Some(Manifest::of(&Registry::registered())),
        ..Options::default()
    };
    let routes = axum::Router::new().nest("/v1/workflow", server::handler(world, options));
    tokio::spawn(async move { axum::serve(server_listener, routes).await });
    println!("serving World Remote at {base}");

    // The app: the client, and the executor behind its flow route.
    let remote = RemoteWorld::connect(Config {
        url: base,
        token: Some(TOKEN.into()),
        ..Config::default()
    })
    .await
    .map_err(|error| error.message)?;
    let app = axum::Router::new()
        .route(
            "/.well-known/workflow/v1/flow",
            axum::routing::post(flow_route),
        )
        .with_state(remote::queue(remote.clone(), Registry::registered()));
    tokio::spawn(async move { axum::serve(app_listener, app).await });

    let run = Client::new(remote).start(hello, "ada".into()).await?;
    println!("{}: {}", run.run_id(), run.return_value().await?);
    Ok(())
}

/// The app's flow route.
async fn flow_route(State(flow): State<QueueHandler>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let body = to_bytes(body, 8 << 20).await.unwrap_or_default();
    let response = flow.handle(http::Request::from_parts(parts, body)).await;
    response.map(Body::from)
}
