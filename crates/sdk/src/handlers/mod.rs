//! The handlers every World serves, on `http` types so any framework
//! serves them: [`RpcHandler`] answers the World Remote RPC
//! (`spec/world-remote.md`), which the Workflow SDK's web UI and CLI, an
//! app with `@eriicafes/workflow-world-remote` and a
//! [`RemoteWorld`](crate::worlds::remote::RemoteWorld) call, and [`WebhookHandler`]
//! answers webhook requests at the Workflow SDK's app route, and
//! [`StreamReadHandler`] answers stream reads. Each World returns them from
//! its `rpc`, `webhook` and `stream_read` functions; the `server` feature
//! mounts them with the stream socket on an axum router.
//!
//! ```ignore
//! let world = workflow::worlds::local::LocalWorld::open_default(workflow::Registry::registered())?;
//! let rpc = workflow::worlds::local::rpc(world.clone());
//! // In `POST /v1/workflow/rpc`, with the request as `http::Request<bytes::Bytes>`:
//! let response = rpc.handle(request).await;
//! ```

pub(crate) mod events_feed;
pub(crate) mod rpc;
pub(crate) mod stream_read;
pub(crate) mod usage;
pub(crate) mod webhook;

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use ciborium::value::Value;

use crate::registry::Registry;
use crate::wire;
use crate::worlds::World;
use rpc::Server;

pub use crate::webhook::WEBHOOK_PATH;

/// The path clients reach a World's RPC and stream routes under when no
/// other is set.
pub const DEFAULT_PREFIX: &str = "/v1/workflow";

/// The largest RPC request body, which a framework should read at most.
pub const MAX_RPC_BODY: usize = rpc::MAX_BODY;

/// The largest webhook request body, which a framework should read at
/// most.
pub const MAX_WEBHOOK_BODY: usize = webhook::MAX_BODY;

/// Answers a World's RPC, `POST <prefix>/rpc`. It does no path routing and
/// no authorization: mount it at `<prefix>/rpc` behind the app's own check,
/// since the RPC can read and change every run. Clones share it.
#[derive(Clone)]
pub struct RpcHandler {
    server: Arc<Server>,
}

impl RpcHandler {
    /// Returns the RPC of `world`.
    pub fn new(world: impl World) -> Self {
        Self::serving(Arc::new(world), None, false)
    }

    /// Answers `client.manifest` with `manifest`, the app's workflows and
    /// steps. Without one, `client.manifest` is not served.
    pub fn manifest(self, manifest: &Manifest) -> Self {
        Self::serving(
            self.server.world.clone(),
            Some(manifest.to_wire()),
            self.server.stream_read(),
        )
    }

    pub(crate) fn serving(
        world: Arc<dyn World>,
        manifest: Option<Value>,
        stream_read: bool,
    ) -> Self {
        RpcHandler {
            server: Arc::new(Server::new(world, manifest, stream_read)),
        }
    }

    /// Tells clients the World's stream reads, and its event feed when it
    /// has one, are served, by a [`StreamReadHandler`] under the same
    /// prefix, so they read streams as they are written and runs' events as
    /// they commit rather than polling the RPC.
    pub fn stream_read(self) -> Self {
        RpcHandler {
            server: Arc::new(Server::new(
                self.server.world.clone(),
                self.server.manifest.clone(),
                true,
            )),
        }
    }

    #[cfg(feature = "server")]
    pub(crate) fn server(&self) -> &Arc<Server> {
        &self.server
    }

    /// Answers an RPC request: 405 for a method other than `POST`, 413 for
    /// a body over [`MAX_RPC_BODY`], and the call's CBOR answer otherwise.
    pub async fn handle(&self, request: http::Request<Bytes>) -> http::Response<Bytes> {
        self.server.world.use_request(request.headers());
        rpc::handle(&self.server, request).await
    }
}

/// Answers a World's stream reads,
/// `GET <prefix>/runs/{runId}/streams/{name}?startIndex=N`, with the
/// stream's chunks in frames as they arrive, and its event feed,
/// `GET <prefix>/runs/{runId}/events?afterSlot=N`, with a run's events in
/// frames as they commit (`spec/world-remote.md`). It does no path routing
/// and no authorization: mount it behind the same check as the RPC, and
/// pass the run ID and stream name from the path. The RPC of
/// [`RpcHandler::stream_read`] tells clients it is served. Clones share it.
#[derive(Clone)]
pub struct StreamReadHandler {
    world: Arc<dyn World>,
}

pub use stream_read::StreamReadBody;

impl StreamReadHandler {
    /// Returns the stream reads of `world`.
    pub fn new(world: impl World) -> Self {
        StreamReadHandler {
            world: Arc::new(world),
        }
    }

    /// Answers a stream read of the stream `name` of run `run_id`, from the
    /// request's `startIndex`: 400 when it is not an integer, and otherwise
    /// a body of the stream's frames, which ends when the stream does or
    /// the read fails. Dropping the body stops the read. The body is a
    /// stream of byte chunks, which a framework sends as they come, such as
    /// with axum's `Body::from_stream`.
    pub fn handle<B>(
        &self,
        request: &http::Request<B>,
        run_id: &str,
        name: &str,
    ) -> http::Response<StreamReadBody> {
        self.world.use_request(request.headers());
        stream_read::read(self.world.clone(), run_id, name, request.uri())
    }

    /// Answers the event feed of run `run_id` after the request's
    /// `afterSlot`: 400 when it is not a slot, and otherwise a body of the
    /// run's events in frames from the World's feed, which ends when the
    /// feed does or fails. On a World without a feed the body is an error
    /// frame. Dropping the body unsubscribes.
    pub fn handle_events<B>(
        &self,
        request: &http::Request<B>,
        run_id: &str,
    ) -> http::Response<StreamReadBody> {
        self.world.use_request(request.headers());
        events_feed::feed(self.world.clone(), run_id, request.uri())
    }
}

/// Answers the requests of a World's webhooks at
/// [`WEBHOOK_PATH`]`{token}`, any method, where the Workflow SDK makes
/// their URLs. The token is read from the end of the request's path, under
/// any prefix, and authorizes the request. Clones share it.
#[derive(Clone)]
pub struct WebhookHandler {
    server: Arc<Server>,
}

impl WebhookHandler {
    /// Returns the webhook handler of `world`.
    pub fn new(world: impl World) -> Self {
        Self::serving(Arc::new(world))
    }

    pub(crate) fn serving(world: Arc<dyn World>) -> Self {
        WebhookHandler {
            server: Arc::new(Server::new(world, None, false)),
        }
    }

    /// Answers a webhook request: resumes the webhook that holds the token
    /// with the request, and answers as its metadata says: 202 Accepted,
    /// its static `Response`, or the `Response` a step writes. It answers
    /// 404 when no active webhook holds the token and 413 for a body over
    /// [`MAX_WEBHOOK_BODY`].
    pub async fn handle(&self, request: http::Request<Bytes>) -> http::Response<Bytes> {
        self.server.world.use_request(request.headers());
        webhook::handle(&self.server, request).await
    }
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
        Self::of(&Registry::registered())
    }

    /// Returns the manifest of the workflows and steps `registry` lists.
    pub fn of(registry: &Registry) -> Self {
        let mut manifest = Manifest::new();
        for name in registry.workflow_names() {
            manifest = manifest.workflow(name);
        }
        for name in registry.step_names() {
            manifest = manifest.step(name);
        }
        manifest
    }

    /// Adds a workflow by its name, such as `workflow//app/orders//place`.
    pub fn workflow(mut self, name: &str) -> Self {
        let (file, short) = split_name(name);
        self.workflows
            .entry(file)
            .or_default()
            .insert(short, name.to_owned());
        self
    }

    /// Adds a step by its name, such as `step//app/orders//charge`.
    pub fn step(mut self, name: &str) -> Self {
        let (file, short) = split_name(name);
        self.steps
            .entry(file)
            .or_default()
            .insert(short, name.to_owned());
        self
    }

    /// The manifest as `client.manifest` answers it.
    pub(crate) fn to_wire(&self) -> Value {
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
