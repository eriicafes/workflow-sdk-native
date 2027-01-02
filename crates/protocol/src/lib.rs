//! Wire types shared by the Workflow SDK native core, the hosts that run it,
//! and the language SDKs built on it.
//!
//! The crate has two halves:
//!
//! - The World data model in [`ids`], [`time`], [`payload`], [`status`],
//!   [`event`], [`entities`], [`queue`] and [`world`]: runs, steps, hooks
//!   and waits as views of an append-only event log, in the shapes the
//!   Workflow SDK stores, so SDK tooling reads runs of every language.
//! - The worker protocol in [`worker`]: the messages the sans-IO core
//!   exchanges with its host, which performs World I/O, and with the language
//!   SDK, which runs workflow and step code, with [`sandbox`] its messages
//!   for workflow code on a sandboxed engine such as the SDK's QuickJS VM.
//!
//! Beside them, [`client`] holds the World calls tools and clients make,
//! such as listing runs and reading streams, which the core never asks for,
//! [`rules`] the records and writes of the World rules, which decide what
//! a World writes for `events.create` and `events.createBatch`, and
//! [`transactions`] how a World whose writes the core decides serves them.
//!
//! Every type serializes with serde in camelCase. Hosts exchange them as CBOR
//! across the C ABI and WebAssembly boundaries; JSON is supported for
//! debugging and test vectors. See `spec/` for the rules behind the types.

pub mod cbor;
pub mod client;
pub mod entities;
pub mod event;
pub mod ids;
pub mod payload;
pub mod pure;
pub mod queue;
pub mod result;
pub mod rules;
pub mod sandbox;
pub mod status;
mod tagged;
pub mod time;
pub mod transactions;
pub mod value;
pub mod worker;
pub mod world;

/// The version of the Workflow SDK's World spec these types follow. Runs
/// record it, and the core refuses deliveries of runs with a newer one.
pub const SPEC_VERSION: u32 = SPEC_VERSION_SINGLE_ORCHESTRATOR;

/// The spec version from which one orchestrator at a time makes a run's
/// decisions.
pub const SPEC_VERSION_SINGLE_ORCHESTRATOR: u32 = 9;

/// The Workflow SDK's `SPEC_VERSION_CURRENT`: the spec version the SDK
/// assumes for a World that declares none, which a health check answers
/// with when the host names no [`worker::Host::spec_version`].
pub const SPEC_VERSION_CURRENT: u32 = 8;

/// The spec version from which a run may make rate limit calls; their
/// events are written with it.
pub const SPEC_VERSION_RATE_LIMITS: u32 = 10;

/// The spec version from which a run may make lock calls; their events are
/// written with it.
pub const SPEC_VERSION_LOCKS: u32 = 11;

/// The `@workflow/core` release whose payload formats and capabilities the
/// core follows. A health check answers with it as its
/// `workflowCoreVersion`, and a host records it as a run's
/// `executionContext.workflowCoreVersion`: the Workflow SDK detects a
/// deployment's and a run's formats by it.
pub const WORKFLOW_CORE_VERSION: &str = workflow_core_version!();

/// Expands to [`WORKFLOW_CORE_VERSION`] as a literal, for the constants
/// named after the release.
#[doc(hidden)]
#[macro_export]
macro_rules! workflow_core_version {
    () => {
        "5.13.2"
    };
}

/// The spec version of a run that does not name one.
pub const SPEC_VERSION_LEGACY: u32 = 1;

/// The version of the worker protocol in [`worker`]. A host and a core must
/// agree on it; it changes with every incompatible message change.
pub const PROTOCOL_VERSION: u32 = 0;
