//! The Workflow SDK's `workbench/example/workflows/99_e2e.ts` fixtures in
//! Rust, written on the SDK's public API as an app writes its workflows.
//!
//! Workflows and steps keep their TypeScript names, which the suite looks
//! them up by. `e2e-conformance.json` lists the fixtures ported, and the
//! tests the Rust SDK can't express with the reason.

mod aborts;
mod attributes;
mod children;
mod errors;
mod forceclaim;
mod hooks;
mod locks;
mod metadata;
mod steps;
mod streams;
mod timing;
mod webhooks;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};
use workflow::{Registry, StepEntry, Workflow};

/// What fixtures and their steps return.
type Result<T> = std::result::Result<T, workflow::Error>;

/// Defines a module's `register`, which adds its workflows and steps to an
/// [`App`].
macro_rules! fixtures {
    (workflows: [$($workflow:ident),* $(,)?], steps: [$($step:ident),* $(,)?] $(,)?) => {
        /// Adds the module's workflows and steps.
        pub(super) fn register(app: super::App) -> super::App {
            app
                $(.workflow(stringify!($workflow), $workflow))*
                $(.step(workflow::step_entry!($step)))*
        }
    };
}
use fixtures;

/// The fixtures as the app serves them. The registry is listed by hand,
/// since [`Registry::registered`] would register the steps the
/// `stepNotRegistered` fixtures need left out.
pub struct App {
    /// The workflows and steps to execute.
    pub registry: Registry,
    workflows: Map<String, Value>,
}

impl App {
    /// Returns every fixture.
    pub fn new() -> App {
        let app = App {
            registry: Registry::new(),
            workflows: Map::new(),
        };
        [
            aborts::register,
            attributes::register,
            children::register,
            errors::register,
            forceclaim::register,
            hooks::register,
            locks::register,
            metadata::register,
            steps::register,
            streams::register,
            timing::register,
            webhooks::register,
        ]
        .into_iter()
        .fold(app, |app, register| register(app))
    }

    /// The manifest the suite reads each fixture's workflow name from. It
    /// matches `workflows/99_e2e` to the test's `workflows/99_e2e.ts` by its
    /// stem, and strips only `.ts` and `.py`, so the key has no extension.
    pub fn manifest(&self) -> Value {
        json!({
            "version": "1.0.0",
            "workflows": { "workflows/99_e2e": self.workflows },
            "steps": {},
        })
    }

    fn workflow<W: Workflow>(mut self, name: &str, workflow: W) -> App {
        let entry = json!({ "workflowId": W::NAME, "graph": { "nodes": [], "edges": [] } });
        self.workflows.insert(name.to_owned(), entry);
        self.registry = self.registry.workflow(workflow);
        self
    }

    fn step(mut self, step: &'static StepEntry) -> App {
        self.registry = self.registry.step(step);
        self
    }
}

/// A time as JavaScript's `Date.now()` gives it.
fn millis(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// JavaScript's `Date.now()`: the replay's time in workflow code.
fn date_now() -> u64 {
    millis(workflow::now())
}

const fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

const fn secs(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

const HOUR: Duration = secs(60 * 60);
const DAY: Duration = secs(24 * 60 * 60);
