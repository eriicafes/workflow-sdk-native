//! Serves a World over HTTP with axum, as the World Remote protocol
//! (`spec/world-remote.md`) describes, and executes its deliveries in
//! another process.
//!
//! [`handler`] turns any [`World`] into the RPC, stream reads and the stream
//! socket, so the Workflow SDK's web UI and CLI, an app with
//! `@eriicafes/workflow-world-remote`, and a
//! [`RemoteWorld`](crate::worlds::remote::RemoteWorld) use it as their own.
//! [`webhooks`] serves webhook requests at the Workflow SDK's app route, and
//! [`routes`] serves both, as each World's `http` function does. The RPC
//! and webhooks are the [`handlers`](crate::handlers) any framework serves.
//!
//! ```ignore
//! let world = workflow::worlds::local::LocalWorld::open_default(workflow::Registry::registered())?;
//! let options = workflow::server::Options {
//!     token: Some(std::env::var("WORKFLOW_REMOTE_TOKEN")?),
//!     manifest: Some(workflow::server::Manifest::registered()),
//!     ..Default::default()
//! };
//! let app = workflow::worlds::local::http(world, options);
//! ```
//!
//! A World whose workflows run in an app that uses it through a remote
//! World executes its deliveries with a [`RemoteExecutor`], which posts each
//! to the app's flow route.

mod executor;
mod streams;

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::middleware::{Next, from_fn};
use axum::response::Response;
use axum::routing::{self, any, post};

pub use crate::handlers::{DEFAULT_PREFIX, Manifest, WEBHOOK_PATH};
pub use executor::{FlowUrl, RemoteExecutor};

use crate::handlers::{MAX_RPC_BODY, MAX_WEBHOOK_BODY, RpcHandler, WebhookHandler};
use crate::wire::delivery::has_bearer;
use crate::worlds::{BoxFuture, World};

/// Middleware around the client routes: takes a request and the rest of
/// the routes, and answers it or passes it on, such as a session or address
/// check.
pub type Middleware = Arc<dyn Fn(Request, Next) -> BoxFuture<'static, Response> + Send + Sync>;

/// How [`handler`] and [`routes`] serve a World.
#[derive(Clone, Default)]
pub struct Options {
    /// The path [`routes`] serves the client routes under, `/v1/workflow`
    /// when empty.
    pub prefix: String,
    /// The bearer token the client routes, the RPC, stream reads and the
    /// stream socket, require. `None` leaves them to `client_middleware`,
    /// and an empty token refuses every request.
    pub token: Option<String>,
    /// Wraps the client routes, inside the token check, the first
    /// outermost.
    pub client_middleware: Vec<Middleware>,
    /// The app's workflows and steps, which `client.manifest` answers.
    /// Without one, `client.manifest` is not served.
    pub manifest: Option<Manifest>,
}

/// Returns the routes that serve `world` over World Remote: `POST /rpc`,
/// `GET /runs/{runId}/streams/{name}`, `GET /runs/{runId}/events` and
/// `GET /websockets/v1/runs/{runId}/streams/{name}`. Mount them under the
/// prefix clients use as their base URL, such as `/v1/workflow`. They
/// execute no deliveries.
///
/// The client routes can read and change every run, and are open unless
/// `options` protect them with a token or middleware.
pub fn handler(world: impl World, options: Options) -> Router {
    client_routes(Arc::new(world), options)
}

/// Returns the route that serves the requests of `world`'s webhooks at
/// [`WEBHOOK_PATH`]`{token}`, where the Workflow SDK makes their URLs.
/// Merge it at the root of the app's base URL. The hook token in the URL
/// authorizes a request.
pub fn webhooks(world: impl World) -> Router {
    webhook_routes(Arc::new(world))
}

/// Returns the routes a World serves at the root of the app's base URL:
/// the client routes of [`handler`] under `options.prefix`, and the
/// webhooks of [`webhooks`].
pub fn routes(world: impl World, options: Options) -> Router {
    let world: Arc<dyn World> = Arc::new(world);
    let prefix = if options.prefix.trim_end_matches('/').is_empty() {
        DEFAULT_PREFIX.to_owned()
    } else {
        format!("/{}", options.prefix.trim_matches('/'))
    };
    Router::new()
        .nest(&prefix, client_routes(world.clone(), options))
        .merge(webhook_routes(world))
}

fn client_routes(world: Arc<dyn World>, options: Options) -> Router {
    let rpc = RpcHandler::serving(
        world,
        options.manifest.as_ref().map(Manifest::to_wire),
        true,
    );
    let mut client = Router::new()
        .route(
            "/rpc",
            post(
                |State(rpc): State<RpcHandler>, request: Request| async move {
                    match buffer(request, MAX_RPC_BODY).await {
                        Ok(request) => respond(rpc.handle(request).await),
                        Err(response) => response,
                    }
                },
            ),
        )
        .with_state(rpc.clone());
    let world = rpc.server().world.clone();
    let streams = Router::new()
        .route("/runs/{run_id}/streams/{name}", routing::get(streams::read))
        .route("/runs/{run_id}/events", routing::get(streams::events))
        .route(
            "/websockets/v1/runs/{run_id}/streams/{name}",
            routing::get(streams::socket),
        )
        .with_state(rpc.server().clone())
        .layer(from_fn(move |request: Request, next: Next| {
            world.use_request(request.headers());
            next.run(request)
        }));
    client = client.merge(streams);
    for middleware in options.client_middleware.into_iter().rev() {
        client = client.layer(from_fn(move |request: Request, next: Next| {
            middleware(request, next)
        }));
    }
    if let Some(token) = options.token {
        client = client.layer(from_fn(move |request: Request, next: Next| {
            let allowed = has_bearer(request.headers(), &token);
            async move {
                if allowed {
                    next.run(request).await
                } else {
                    unauthorized()
                }
            }
        }));
    }
    client
}

fn webhook_routes(world: Arc<dyn World>) -> Router {
    Router::new()
        .route(
            &format!("{WEBHOOK_PATH}{{token}}"),
            any(
                |State(webhook): State<WebhookHandler>, request: Request| async move {
                    match buffer(request, MAX_WEBHOOK_BODY).await {
                        Ok(request) => respond(webhook.handle(request).await),
                        Err(response) => response,
                    }
                },
            ),
        )
        .with_state(WebhookHandler::serving(world))
}

/// Reads a request's body, at most `limit` bytes.
async fn buffer(request: Request, limit: usize) -> Result<http::Request<bytes::Bytes>, Response> {
    let (parts, body) = request.into_parts();
    match axum::body::to_bytes(body, limit).await {
        Ok(body) => Ok(http::Request::from_parts(parts, body)),
        Err(_) => Err(Response::builder()
            .status(http::StatusCode::PAYLOAD_TOO_LARGE)
            .body(Body::from("request body is too large"))
            .expect("a valid response")),
    }
}

fn respond(response: http::Response<bytes::Bytes>) -> Response {
    response.map(Body::from)
}

/// The answer to a client request without the token.
fn unauthorized() -> Response {
    Response::builder()
        .status(http::StatusCode::UNAUTHORIZED)
        .header(http::header::WWW_AUTHENTICATE, "Bearer")
        .body(Body::from("unauthorized"))
        .expect("a valid response")
}
