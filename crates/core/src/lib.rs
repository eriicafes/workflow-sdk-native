//! The Workflow SDK's sans-IO replay core.
//!
//! The core executes one delivery at a time as a state machine that speaks
//! the worker protocol in [`workflow_sdk_rs_protocol::worker`]. It owns the
//! rules of execution: reading a run's event log, deriving IDs from the
//! run's seed, matching workflow commands against the log, retries, timers,
//! hooks, inline steps, in-band fencing, payload envelopes and state
//! references. It performs no I/O and calls no user code, so it runs the
//! same natively, behind the C ABI and in WebAssembly.
//!
//! A host drives a [`session::Session`], which runs an [`orchestrator`]
//! delivery or a [`step`] delivery in turns. `spec/worker-protocol.md` describes what
//! the machine does.
//!
//! A World drives a [`rules::Rules`] machine for each `events.create` and
//! `events.createBatch` it answers: the machine decides which writes the
//! call makes, from the records the World reads for it.
//! `spec/world-rules.md` describes it.

pub mod affinity;
pub mod aside;
pub mod delivery;
pub mod devalue;
pub mod envelope;
pub mod error;
mod feed;
pub mod formats;
mod hash;
pub mod health;
mod lock_tick;
pub mod orchestrator;
mod ordered;
pub mod pure;
mod resend;
mod resume;
pub mod rules;
pub mod seed;
pub mod session;
pub mod state;
pub mod step;
mod transactions;

pub use workflow_sdk_rs_protocol as protocol;

/// The worker protocol version this core speaks.
pub const PROTOCOL_VERSION: u32 = protocol::PROTOCOL_VERSION;
