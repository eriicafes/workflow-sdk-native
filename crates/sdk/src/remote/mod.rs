//! World Remote: serves a World to other processes over HTTP, and uses a
//! World another process serves.
//!
//! [`router`] serves any [`World`] as the World Remote protocol
//! (`spec/world-remote.md`) describes, so the Workflow SDK's web UI, CLI and
//! JavaScript runtime, and [`RemoteWorld`], use it as their own:
//!
//! ```ignore
//! let world = workflow::testing::TestWorld::new();
//! let options = workflow::remote::RemoteOptions {
//!     token: Some(std::env::var("WORKFLOW_REMOTE_TOKEN")?),
//!     manifest: Some(workflow::remote::Manifest::linked()),
//!     ..Default::default()
//! };
//! let app = axum::Router::new()
//!     .nest("/v1/workflow", workflow::remote::router(world.clone(), options));
//! // Push the World's deliveries to the app that runs the workflows.
//! let executor = workflow::remote::RemoteExecutor::new(
//!     world,
//!     "https://app.example.com/.well-known/workflow/v1/flow",
//!     Some(token),
//! );
//! tokio::spawn(async move { executor.run().await });
//! ```
//!
//! [`RemoteWorld`] is a World on such a server. Its runs' deliveries are
//! pushed to the app's flow route, which [`RemoteWorld::handle`] serves:
//!
//! ```ignore
//! let world = workflow::remote::RemoteWorld::from_env().await?;
//! let worker = workflow::Worker::new(world.clone());
//! // POST /.well-known/workflow/v1/flow
//! let response = world.handle(&worker, request).await;
//! ```

mod client;
mod delivery;
mod server;
mod streams;
mod usage;
mod webhook;
mod wire;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use ciborium::value::Value;

pub use client::RemoteWorld;
pub use delivery::{FlowUrl, RemoteExecutor};
pub use server::router;

use crate::registry::Runners;
#[cfg(doc)]
use crate::world::World;

/// How [`router`] serves a World.
#[derive(Clone, Debug, Default)]
pub struct RemoteOptions {
    /// The bearer token every route but webhooks requires. `None` serves
    /// every request, and an empty token refuses every one.
    pub token: Option<String>,
    /// The app's workflows and steps, which `client.manifest` answers.
    /// Without one, `client.manifest` is not served.
    pub manifest: Option<Manifest>,
    /// Declares `deploymentAffinity` for a World that does not, for a
    /// server whose [`RemoteExecutor`] posts each delivery to the flow route
    /// of the deployment it is addressed to. Runs then replay only on the
    /// deployment they are pinned to.
    pub deployment_affinity: bool,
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
    pub fn linked() -> Self {
        Self::of(&Runners::linked())
    }

    /// Returns the manifest of the workflows and steps a worker runs.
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
