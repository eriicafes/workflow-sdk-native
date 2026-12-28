//! The webhook handler every World serves, on `http` types so any framework
//! serves it: [`WebhookHandler`] answers webhook requests at the Workflow
//! SDK's app route. Each World returns it from its `webhook` function. The
//! World Remote RPC is served by [`rpc::Server`](crate::rpc::Server).

pub(crate) mod webhook;

use std::collections::BTreeMap;

use bytes::Bytes;
use ciborium::value::Value;

use crate::client::Client;
use crate::registry::Registry;
use crate::wire;
use crate::worlds::World;

pub use crate::webhook::WEBHOOK_PATH;

/// The largest webhook request body, which a framework should read at
/// most.
pub const MAX_WEBHOOK_BODY: usize = webhook::MAX_BODY;

/// Answers the requests of a World's webhooks at
/// [`WEBHOOK_PATH`]`{token}`, any method, where the Workflow SDK makes
/// their URLs. The token is read from the end of the request's path, under
/// any prefix, and authorizes the request. Clones share it.
#[derive(Clone)]
pub struct WebhookHandler {
    client: Client,
}

impl WebhookHandler {
    /// Returns the webhook handler of `world`.
    pub fn new(world: impl World) -> Self {
        WebhookHandler {
            client: Client::new(world),
        }
    }

    /// Answers a webhook request: resumes the webhook that holds the token
    /// with the request, and answers as its metadata says: 202 Accepted,
    /// its static `Response`, or the `Response` a step writes. It answers
    /// 404 when no active webhook holds the token and 413 for a body over
    /// [`MAX_WEBHOOK_BODY`].
    pub async fn handle(&self, request: http::Request<Bytes>) -> http::Response<Bytes> {
        self.client.world.use_request(request.headers());
        webhook::handle(&self.client, request).await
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

    /// The manifest as `world.getManifest` answers it.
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
