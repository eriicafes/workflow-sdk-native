//! The workflows and steps a World executes.
//!
//! `#[workflow]` and `#[step]` add each function to link-time lists, so
//! [`Registry::registered`] holds every workflow and step linked into the
//! binary. A crate the binary links but never names is left out by the
//! linker; `use my_workflows as _;` keeps it. [`Registry`] lists them by
//! hand instead.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use serde::de::DeserializeOwned;
use workflow_sdk_rs_core::protocol::worker::{self, Limits, RegisteredStep};

use crate::Error;
use crate::worlds::BoxFuture;

/// A workflow function: `#[workflow]` turns one into a unit value that
/// implements this trait.
pub trait Workflow: Copy + Send + Sync + 'static {
    /// The workflow's arguments: `()` for none, the argument itself for
    /// one, and a tuple for more.
    type Args: Send + 'static;
    /// What the workflow returns when it succeeds.
    type Output: DeserializeOwned + Send + 'static;
    /// The workflow's name, `workflow//<module path>//<function>`,
    /// with a `/` for each `::` of the module path.
    const NAME: &'static str;

    /// Returns the argument list as devalue text.
    #[doc(hidden)]
    fn encode_args(args: &Self::Args) -> Result<String, crate::devalue::Error>;

    /// Returns the workflow's registration, which client builds lack.
    #[doc(hidden)]
    fn entry(self) -> Option<&'static WorkflowEntry>;
}

/// The future of one replay of a workflow: its return value or its error,
/// as devalue text.
#[doc(hidden)]
pub type WorkflowFuture = Pin<Box<dyn Future<Output = Result<String, String>>>>;

/// A registered workflow.
#[doc(hidden)]
pub struct WorkflowEntry {
    /// The workflow's name.
    pub name: &'static str,
    /// Starts a replay with the run's argument list, as devalue text.
    pub run: fn(String) -> WorkflowFuture,
}

/// How a step attempt returned.
#[doc(hidden)]
pub enum StepReturn {
    /// Its return value as devalue text.
    Ok(String),
    /// Its error.
    Err(Error),
}

/// A registered step.
#[doc(hidden)]
pub struct StepEntry {
    /// The step's name.
    pub name: &'static str,
    /// Retries after the first attempt; the SDK's 3 when unset.
    pub max_retries: Option<u32>,
    /// Runs an attempt with the step's argument list, as devalue text.
    pub run: fn(String) -> BoxFuture<'static, StepReturn>,
}

/// Every workflow `#[workflow]` registered in the binary.
#[doc(hidden)]
#[linkme::distributed_slice]
pub static WORKFLOWS: [WorkflowEntry];

/// Every step `#[step]` registered in the binary.
#[doc(hidden)]
#[linkme::distributed_slice]
pub static STEPS: [StepEntry];

/// The workflows and steps a World executes, an [`Executor`](crate::worlds::Executor).
pub struct Registry {
    workflows: BTreeMap<&'static str, &'static WorkflowEntry>,
    steps: BTreeMap<&'static str, &'static StepEntry>,
    pub(crate) limits: Limits,
}

impl Registry {
    /// Returns an empty list.
    ///
    /// # Panics
    ///
    /// In a build with the `client` feature, which compiles workflows
    /// without their code.
    pub fn new() -> Self {
        if cfg!(feature = "client") {
            panic!("Registry::new is unavailable in a build with the `client` feature");
        }
        let mut registry = Self {
            workflows: BTreeMap::new(),
            steps: BTreeMap::new(),
            limits: Limits::default(),
        };
        for entry in crate::builtin_steps::BUILTIN_STEPS.iter() {
            registry.add_step(entry);
        }
        registry
    }

    /// Returns every workflow and step linked into the binary.
    ///
    /// # Panics
    ///
    /// In a client build, or when two workflows or two steps have one name.
    pub fn registered() -> Self {
        let mut registry = Registry::new();
        for entry in WORKFLOWS.iter() {
            registry.add_workflow(entry);
        }
        for entry in STEPS.iter() {
            registry.add_step(entry);
        }
        registry
    }

    /// Adds a workflow.
    ///
    /// # Panics
    ///
    /// In a client build, where workflows have no function, or when another
    /// workflow has its name.
    pub fn workflow(mut self, workflow: impl Workflow) -> Self {
        let entry = workflow
            .entry()
            .expect("internal error: a client build of a workflow has no function");
        self.add_workflow(entry);
        self
    }

    /// Adds a step, named with [`step_entry!`](crate::step_entry).
    ///
    /// # Panics
    ///
    /// When another step has its name.
    pub fn step(mut self, step: &'static StepEntry) -> Self {
        self.add_step(step);
        self
    }

    /// Sets the core's execution limits, such as how many steps an
    /// orchestrator runs inline. A delivery reads each limit left unset from
    /// the Workflow SDK's environment variables, such as
    /// `WORKFLOW_MAX_INLINE_STEPS`.
    pub fn limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// The names of the workflows.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(crate) fn workflow_names(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.workflows.keys().copied()
    }

    /// The names of the steps.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(crate) fn step_names(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.steps.keys().copied()
    }

    pub(crate) fn workflow_entry(&self, name: &str) -> Option<&'static WorkflowEntry> {
        self.workflows.get(name).copied()
    }

    pub(crate) fn step_entry(&self, name: &str) -> Option<&'static StepEntry> {
        self.steps.get(name).copied()
    }

    /// The registry the core checks deliveries against.
    pub(crate) fn protocol(&self) -> worker::Registry {
        worker::Registry {
            workflows: self.workflows.keys().map(|name| name.to_string()).collect(),
            steps: self
                .steps
                .values()
                .map(|step| RegisteredStep {
                    name: step.name.to_owned(),
                    max_retries: step.max_retries,
                })
                .collect(),
        }
    }

    fn add_workflow(&mut self, entry: &'static WorkflowEntry) {
        if let Some(existing) = self.workflows.insert(entry.name, entry)
            && !std::ptr::eq(existing, entry)
        {
            panic!("two workflows are registered as {:?}", entry.name);
        }
    }

    fn add_step(&mut self, entry: &'static StepEntry) {
        if let Some(existing) = self.steps.insert(entry.name, entry)
            && !std::ptr::eq(existing, entry)
        {
            panic!("two steps are registered as {:?}", entry.name);
        }
    }
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(all(test, not(feature = "client")))]
mod tests {
    use super::*;

    #[test]
    fn default_registry_has_the_built_in_steps() {
        let steps: Vec<_> = Registry::default().step_names().collect();
        assert!(!steps.is_empty());
        assert_eq!(steps, Registry::new().step_names().collect::<Vec<_>>());
    }
}
