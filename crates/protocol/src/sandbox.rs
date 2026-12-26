//! The worker protocol's messages for workflow code on a sandboxed engine:
//! an engine that replays a run from its events and reports the operations
//! its workflow holds open, as the Workflow SDK's QuickJS VM does, instead
//! of taking jobs and sending commands.

use serde::{Deserialize, Serialize};

use crate::entities::AttributeChange;
use crate::payload::EncodedValue;
use crate::time::Timestamp;

/// An engine that runs workflow code, as the Workflow SDK's `WORKFLOW_VM`
/// and a run's `executionContext.workflowVm` name it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum WorkflowVm {
    /// The SDK's default engine, `node:vm` in JavaScript: the language's
    /// own runtime, which takes jobs and sends commands
    /// ([`Action::Replay`](crate::worker::Action::Replay)).
    #[default]
    Node,
    /// The SDK's QuickJS VM, a sandboxed engine
    /// ([`Action::SandboxReplay`](crate::worker::Action::SandboxReplay)).
    Quickjs,
}

impl WorkflowVm {
    /// The engines' names, in the Workflow SDK's `WORKFLOW_VMS` order.
    pub const NAMES: [&'static str; 2] = ["node", "quickjs"];

    /// The engine `name` names, as `WORKFLOW_VM` and
    /// `executionContext.workflowVm` name it.
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "node" => Some(Self::Node),
            "quickjs" => Some(Self::Quickjs),
            _ => None,
        }
    }

    /// The engine's name.
    pub fn name(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Quickjs => "quickjs",
        }
    }
}

/// Where a sandboxed engine's workflow stopped after an
/// [`Action::SandboxReplay`](crate::worker::Action::SandboxReplay).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum SandboxResult {
    /// It suspended. The engine keeps it for the delivery's next replay.
    Suspended {
        /// The operations it holds open, in the order it made them.
        operations: Vec<SandboxOperation>,
    },
    /// It returned.
    Completed {
        /// The return value.
        output: EncodedValue,
        /// The operations it left open, whose events the run still
        /// records before it ends.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        operations: Vec<SandboxOperation>,
    },
    /// It threw, which fails the run.
    Failed {
        /// The error, as the run's `run_failed` records it.
        error: EncodedValue,
        /// The error's code, as the Workflow SDK's `classifyRunError`
        /// classifies it: `USER_ERROR` for the workflow's own error.
        error_code: String,
        /// The operations it left open, as in `Completed`.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        operations: Vec<SandboxOperation>,
    },
    /// The engine found that the workflow does not follow its log, as the
    /// Workflow SDK's `ReplayDivergenceError`.
    Diverged {
        /// What diverged: the error's message without the docs link, which
        /// the core adds as the SDK frames the error.
        message: String,
        /// The event it diverged at, when it names one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        event_id: Option<String>,
    },
}

/// One operation a sandboxed engine's workflow holds open, as the Workflow
/// SDK's QuickJS VM reports it (`PendingOperation`). `hasCreatedEvent`
/// tells whether the log holds the event that declares it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum SandboxOperation {
    /// A step call.
    Step {
        /// The step's ID.
        correlation_id: String,
        /// The step's registered name.
        step_id: String,
        /// The step's argument list, as the engine serialized it; absent
        /// with `serializationError`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input: Option<EncodedValue>,
        /// The `SerializationError` the arguments failed to serialize
        /// with, which the run records as the step's failure.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        serialization_error: Option<EncodedValue>,
        /// The log holds the step's `step_created`.
        has_created_event: bool,
    },
    /// A sleep.
    Wait {
        /// The wait's ID.
        correlation_id: String,
        /// When it is due.
        resume_at: Timestamp,
        /// The log holds its `wait_created`.
        has_created_event: bool,
    },
    /// A rate limit call.
    Rate {
        /// The call's ID.
        correlation_id: String,
        /// The rate limit's key.
        key: String,
        /// The calls the key lets through per period.
        limit: u64,
        /// The period, in milliseconds.
        period_ms: u64,
        /// The calls the key may save up.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        burst: Option<u64>,
        /// The latest the call waits.
        expires_at: Timestamp,
        /// Permits keys with the reserved `$` prefix.
        #[serde(default)]
        allow_reserved_key: bool,
        /// The log holds its `rate_created`.
        has_created_event: bool,
        /// The slot the World reserved, once the engine read the call's
        /// waiting `rate_created`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resume_at: Option<Timestamp>,
        /// The log slot of that `rate_created`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        created_slot: Option<u64>,
    },
    /// A lock call.
    Lock {
        /// The call's ID.
        correlation_id: String,
        /// The lock's key.
        key: String,
        /// How many calls may hold the key at once.
        concurrency: u64,
        /// How long a held slot lasts, in milliseconds.
        lease_ttl_ms: u64,
        /// Permits keys with the reserved `$` prefix.
        #[serde(default)]
        allow_reserved_key: bool,
        /// The log holds its `lock_created`.
        has_created_event: bool,
        /// The call's backstop, once the engine read its waiting
        /// `lock_created`, when the World set one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_at: Option<Timestamp>,
        /// The log slot of that `lock_created`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        created_slot: Option<u64>,
    },
    /// The release of a held lock slot.
    LockRelease {
        /// The lock call's ID.
        correlation_id: String,
        /// The lock's key.
        key: String,
        /// The fencing token of the slot it releases.
        fencing_token: u64,
        /// The log slot of the call's `lock_acquired`, when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        acquired_slot: Option<u64>,
        /// The log holds its `lock_released`.
        has_created_event: bool,
    },
    /// A hook.
    Hook {
        /// The hook's ID.
        correlation_id: String,
        /// Its token.
        token: String,
        /// The earliest time the token may be reused.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token_retention_until: Option<Timestamp>,
        /// HTTP requests to the hook's URL resume it.
        #[serde(default)]
        is_webhook: bool,
        /// Take the token from the run that holds it.
        #[serde(default)]
        force: bool,
        /// The hook's metadata.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<EncodedValue>,
        /// The log holds its `hook_created`.
        has_created_event: bool,
        /// The run's start hook, which the run's creation created.
        #[serde(default)]
        start_hook: bool,
        /// The SDK made the hook for itself.
        #[serde(default)]
        is_system: bool,
        /// An abort controller's hook.
        #[serde(default)]
        is_abort_signal: bool,
        /// The workflow aborted the controller: the run records
        /// `abortPayload` on the hook and its stream.
        #[serde(default)]
        abort_requested: bool,
        /// The abort's `{ aborted: true, reason }`, as the engine
        /// serialized it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        abort_payload: Option<EncodedValue>,
        /// The workflow's end disposed of the system hook.
        #[serde(default)]
        disposed: bool,
        /// The workflow waits on the hook's creation.
        #[serde(default)]
        has_get_conflict_awaiter: bool,
    },
    /// An attribute write.
    Attribute {
        /// The write's ID.
        correlation_id: String,
        /// The changes, in order.
        changes: Vec<AttributeChange>,
        /// Permits keys with the reserved `$` prefix.
        #[serde(default)]
        allow_reserved_attributes: bool,
        /// The log holds its `attr_set`.
        has_created_event: bool,
    },
    /// A hook's disposal.
    HookDispose {
        /// The hook's ID.
        correlation_id: String,
        /// The hook's token.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token: Option<String>,
        /// The log holds its `hook_disposed`.
        has_created_event: bool,
    },
}

impl SandboxOperation {
    /// The operation's correlation ID.
    pub fn correlation_id(&self) -> &str {
        match self {
            Self::Step { correlation_id, .. }
            | Self::Wait { correlation_id, .. }
            | Self::Rate { correlation_id, .. }
            | Self::Lock { correlation_id, .. }
            | Self::LockRelease { correlation_id, .. }
            | Self::Hook { correlation_id, .. }
            | Self::Attribute { correlation_id, .. }
            | Self::HookDispose { correlation_id, .. } => correlation_id,
        }
    }

    /// Whether the log holds the event that declares the operation.
    pub fn has_created_event(&self) -> bool {
        match self {
            Self::Step {
                has_created_event, ..
            }
            | Self::Wait {
                has_created_event, ..
            }
            | Self::Rate {
                has_created_event, ..
            }
            | Self::Lock {
                has_created_event, ..
            }
            | Self::LockRelease {
                has_created_event, ..
            }
            | Self::Hook {
                has_created_event, ..
            }
            | Self::Attribute {
                has_created_event, ..
            }
            | Self::HookDispose {
                has_created_event, ..
            } => *has_created_event,
        }
    }
}

/// A host's settings for the snapshots of the Workflow SDK's QuickJS VM,
/// and the process's hints about the delivery's run, as the SDK's QuickJS
/// orchestrator reads them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct QuickJsSettings {
    /// The host's `WORKFLOW_SNAPSHOT_THRESHOLD`, as its environment sets
    /// it: the snapshot threshold of a run that records none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_threshold: Option<String>,
    /// The host's `WORKFLOW_SNAPSHOT_ALLOW_UNENCRYPTED` is `1` or `true`:
    /// it snapshots runs without an encryption key.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unencrypted_snapshots: bool,
    /// The World stores VM snapshots (`experimental_snapshots`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub world_snapshots: bool,
    /// The World supplies run encryption keys (`getEncryptionKeyForRun`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub run_keys: bool,
    /// The process saw the run below its snapshot threshold
    /// (`runsBelowSnapshotThreshold`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub below_threshold: bool,
    /// The process saw the run reach its snapshot threshold
    /// (`runsAtSnapshotThreshold`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub at_threshold: bool,
}
