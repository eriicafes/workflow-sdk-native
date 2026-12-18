//! The Workflow SDK's sans-IO replay core.
//!
//! The core executes one delivery at a time as a state machine that speaks
//! the worker protocol in [`workflow_native_protocol::worker`]. It owns the
//! rules of execution: reading a run's event log, deriving IDs from the
//! run's seed, matching workflow commands against the log, retries, timers,
//! hooks, inline steps, in-band fencing and payload envelopes. It performs
//! no I/O and calls no user code, so it runs the same natively, behind the C
//! ABI and in WebAssembly.
//!
//! A host drives a [`delivery::Delivery`], which runs an orchestrator delivery
//! ([`orchestrator`]) or a step delivery ([`step`]). `spec/worker-protocol.md`
//! describes what the machine does, and go-workflow's `worlds/core` is the
//! reference behavior.

pub mod affinity;
pub mod delivery;
pub mod devalue;
pub mod envelope;
pub mod error;
mod lock_tick;
pub mod orchestrator;
pub mod seed;
pub mod step;

pub use workflow_native_protocol as protocol;

/// The worker protocol version this core speaks.
pub const PROTOCOL_VERSION: u32 = protocol::PROTOCOL_VERSION;
