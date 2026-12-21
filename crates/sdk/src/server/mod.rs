//! Serves a World over HTTP, as the World Remote protocol
//! (`spec/world-remote.md`) describes, and executes its deliveries in
//! another process.
//!
//! [`handler`] turns any [`World`] into the RPC, stream reads and the stream
//! socket, so the Workflow SDK's web UI and CLI, a JavaScript app with
//! `@workflow/world-remote`, and a
//! [`RemoteWorld`](crate::remote::RemoteWorld) use it as their own.
//! [`webhooks`] serves webhook requests at the Workflow SDK's app route:
//!
//! ```ignore
//! let world = std::sync::Arc::new(workflow::local::LocalWorld::open_default(
//!     workflow::Runners::registered(),
//! )?);
//! let options = workflow::server::Options {
//!     token: Some(std::env::var("WORKFLOW_REMOTE_TOKEN")?),
//!     manifest: Some(workflow::server::Manifest::registered()),
//!     ..Default::default()
//! };
//! let app = axum::Router::new()
//!     .nest("/v1/workflow", workflow::server::handler(world.clone(), options))
//!     .merge(workflow::server::webhooks(world));
//! ```
//!
//! A World whose workflows run in an app that uses it through a remote
//! World executes its deliveries with a [`RemoteExecutor`], which posts each
//! to the app's flow route.

mod executor;
mod rpc;
mod streams;
mod usage;
mod webhook;

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::middleware::{Next, from_fn};
use axum::response::Response;
use axum::routing::{self, any, post};
use ciborium::value::Value;

pub use executor::{FlowUrl, RemoteExecutor};

use crate::registry::Runners;
use crate::wire::{self, delivery::has_bearer};
use crate::world::{BoxFuture, World};
use rpc::Server;

/// Middleware around the client routes: takes a request and the rest of
/// the routes, and answers it or passes it on, such as a session or address
/// check.
pub type Middleware = Arc<dyn Fn(Request, Next) -> BoxFuture<'static, Response> + Send + Sync>;

/// How [`handler`] serves a World.
#[derive(Clone, Default)]
pub struct Options {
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

/// The path, under an app's base URL, that the Workflow SDK makes webhook
/// URLs with, followed by the hook token.
pub const WEBHOOK_PATH: &str = "/.well-known/workflow/v1/webhook/";

/// Returns the routes that serve `world` over World Remote: `POST /rpc`,
/// `GET /runs/{runId}/streams/{name}` and
/// `GET /websockets/v1/runs/{runId}/streams/{name}`. Mount them under the
/// prefix clients use as their base URL, such as `/v1/workflow`. They
/// execute no deliveries.
///
/// The client routes can read and change every run, and are open unless
/// `options` protect them with a token or middleware.
pub fn handler(world: impl World, options: Options) -> Router {
    let server = Arc::new(Server::new(
        Arc::new(world),
        options.manifest.as_ref().map(Manifest::to_wire),
    ));
    let mut client = Router::new()
        .route("/rpc", post(rpc::rpc))
        .route("/runs/{run_id}/streams/{name}", routing::get(streams::read))
        .route(
            "/websockets/v1/runs/{run_id}/streams/{name}",
            routing::get(streams::socket),
        )
        .with_state(server.clone());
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

/// Returns the route that serves the requests of `world`'s webhooks at
/// [`WEBHOOK_PATH`]`{token}`, where the Workflow SDK makes their URLs.
/// Merge it at the root of the app's base URL. The hook token in the URL
/// authorizes a request.
pub fn webhooks(world: impl World) -> Router {
    let server = Arc::new(Server::new(Arc::new(world), None));
    Router::new()
        .route(&format!("{WEBHOOK_PATH}{{token}}"), any(webhook::serve))
        .with_state(server)
}

/// The answer to a client request without the token.
fn unauthorized() -> Response {
    Response::builder()
        .status(http::StatusCode::UNAUTHORIZED)
        .header(http::header::WWW_AUTHENTICATE, "Bearer")
        .body(Body::from("unauthorized"))
        .expect("a valid response")
}

/// An app's workflows and steps, as the Workflow SDK's build writes
/// `.well-known/workflow/v1/manifest.json`: keyed by the module that
/// declares them, then by their function's name.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Manifest {
    workflows: BTreeMap<String, BTreeMap<String, String>>,
    steps: BTreeMap<String, BTreeMap<String, String>>,
}

impl Manifest {
    /// Returns an empty manifest.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the manifest of every workflow and step linked into the
    /// binary.
    pub fn registered() -> Self {
        Self::of(&Runners::registered())
    }

    /// Returns the manifest of the workflows and steps `runners` lists.
    pub fn of(runners: &Runners) -> Self {
        let mut manifest = Manifest::new();
        for name in runners.workflow_names() {
            manifest = manifest.workflow(name);
        }
        for name in runners.step_names() {
            manifest = manifest.step(name);
        }
        manifest
    }

    /// Adds a workflow by its name, such as `workflow//app::orders//place`.
    pub fn workflow(mut self, name: &str) -> Self {
        let (file, short) = split_name(name);
        self.workflows
            .entry(file)
            .or_default()
            .insert(short, name.to_owned());
        self
    }

    /// Adds a step by its name, such as `step//app::orders//charge`.
    pub fn step(mut self, name: &str) -> Self {
        let (file, short) = split_name(name);
        self.steps
            .entry(file)
            .or_default()
            .insert(short, name.to_owned());
        self
    }

    /// The manifest as `client.manifest` answers it.
    fn to_wire(&self) -> Value {
        let group = |entries: &BTreeMap<String, BTreeMap<String, String>>,
                     entry: fn(&str) -> Value| {
            Value::Map(
                entries
                    .iter()
                    .map(|(file, names)| {
                        let names = names
                            .iter()
                            .map(|(short, name)| (Value::Text(short.clone()), entry(name)))
                            .collect();
                        (Value::Text(file.clone()), Value::Map(names))
                    })
                    .collect(),
            )
        };
        wire::map(vec![
            ("version", Value::Text("1.0.0".into())),
            (
                "workflows",
                group(&self.workflows, |name| {
                    wire::map(vec![
                        ("workflowId", Value::Text(name.to_owned())),
                        (
                            "graph",
                            wire::map(vec![
                                ("nodes", Value::Array(Vec::new())),
                                ("edges", Value::Array(Vec::new())),
                            ]),
                        ),
                    ])
                }),
            ),
            (
                "steps",
                group(&self.steps, |name| {
                    wire::map(vec![("stepId", Value::Text(name.to_owned()))])
                }),
            ),
        ])
    }
}

/// Splits a `kind//<module>//<function>` name into the module and the
/// function. A name of fewer parts is both.
fn split_name(name: &str) -> (String, String) {
    let parts: Vec<&str> = name.split("//").collect();
    if parts.len() < 3 {
        return (name.to_owned(), name.to_owned());
    }
    (
        parts[1..parts.len() - 1].join("//"),
        parts[parts.len() - 1].to_owned(),
    )
}
