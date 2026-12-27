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
        /// Its open hooks, as the engine's `openHooks` lists them. Unset,
        /// the engine can't tell what the workflow waits on, and the core
        /// takes every open hook as one it may wait on.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        open_hooks: Option<Vec<OpenHook>>,
        /// The workflow read the clock in this replay, as the engine's
        /// `clockReads` counts: what it does next may hang on the time of
        /// the last event it took.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        read_clock: bool,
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
        /// What the core logs of the error, as the SDK's QuickJS
        /// orchestrator logs a run's failure. Without it, the failure is not
        /// logged.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        report: Option<crate::worker::ThrownError>,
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
    /// The engine could not restore the workflow from the checkpoint the
    /// replay named, and holds no workflow: the core reads the whole log
    /// and replays it from the run's start, as the SDK's QuickJS
    /// orchestrator falls back.
    Unrestored {
        /// Why, as the SDK names it: `restore_failed`, or
        /// `live_checkout_miss` for a parked live VM another delivery took.
        reason: String,
    },
}

/// A hook a workflow on a sandboxed engine holds open.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct OpenHook {
    /// The hook's ID.
    pub correlation_id: String,
    /// The hook's token.
    pub token: String,
    /// The workflow waits on the hook's next payload.
    #[serde(default)]
    pub observed: bool,
    /// The SDK made the hook for itself.
    #[serde(default)]
    pub is_system: bool,
    /// The workflow disposed of it.
    #[serde(default)]
    pub disposed: bool,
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
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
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
    /// The process found the run's heap too large to snapshot
    /// (`oversizedSnapshotRuns`): no delivery captures it again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub oversized: bool,
    /// The process parks suspended heaps in memory
    /// (`isParkedQuickJSCacheEnabled`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub parking: bool,
    /// The events a run's log holds before a delivery parks its heap
    /// below the snapshot threshold (`getParkedQuickJSCacheMinEvents`).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub parking_min_events: u64,
    /// The heap the process holds parked for the run, when it holds one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parked: Option<ParkedCheckpoint>,
}

/// A heap the host holds parked in memory for a run, as the Workflow SDK's
/// parked QuickJS cache holds it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ParkedCheckpoint {
    /// The log cursor that covers exactly the events the heap consumed.
    #[serde(default)]
    pub events_cursor: String,
    /// The log positions through that cursor.
    #[serde(default)]
    pub event_count: u64,
    /// Why the heap can't be restored, as the SDK names a parked miss
    /// (`invalid_metadata`, `format_mismatch`): unset when it can.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unusable: Option<String>,
    /// The events the heap consumed since a snapshot of the run was last
    /// stored (`eventsSincePersisted`).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub events_since_persisted: u64,
    /// The core's scan of the run's log before the heap's cursor, as a
    /// [`CheckpointCapture`] handed it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan: Option<crate::event::JsonValue>,
}

/// What a delivery's span records of its run's checkpoints.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct CheckpointTelemetry {
    /// The checkpoint the workflow was restored from, unset when it was
    /// replayed from the run's start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored: Option<CheckpointSource>,
    /// The delivery read only the log after the checkpoint's cursor
    /// (`workflow.quickjs.snapshot.tail_load`), rather than finding the
    /// snapshot once it read the whole log.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub tail_load: bool,
    /// Why the delivery didn't restore from a stored snapshot, as the SDK
    /// names it (`workflow.quickjs.snapshot.fallback_reason`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_reason: Option<String>,
}

/// Where the checkpoint a replay restores the workflow from is held.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum CheckpointSource {
    /// The heap the host holds parked for the run
    /// ([`QuickJsSettings::parked`]).
    Parked,
    /// The snapshot the World stores for the run, which an
    /// [`Action::LoadCheckpoint`](crate::worker::Action::LoadCheckpoint)
    /// loaded.
    Storage,
}

/// What the host found of the run's stored snapshot after an
/// [`Action::LoadCheckpoint`](crate::worker::Action::LoadCheckpoint).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum CheckpointLoad {
    /// The World stores none.
    Missing,
    /// The host can't restore from it: it failed to load, or its format,
    /// engine, bounds or bytes are not the host's. The host logs why, as
    /// the SDK does.
    Unusable {
        /// The World stores a snapshot for the run.
        stored: bool,
        /// Why, as the SDK names the fallback (`load_failed`,
        /// `format_mismatch`, `out_of_bounds`, `invalid_count`, or a
        /// `SnapshotRejectedError`'s reason); unset when snapshots are off
        /// for the run.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// The host opened it and holds it for the delivery's restore.
    Loaded {
        /// The log cursor that covers exactly the events the heap consumed.
        events_cursor: String,
        /// The log positions through that cursor.
        event_count: u64,
    },
}

/// What the host does with the run's checkpoints as a delivery ends, as
/// [`Action::Done`](crate::worker::Action::Done) carries it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct CheckpointDone {
    /// Capture the suspended workflow the host holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture: Option<CheckpointCapture>,
    /// Drop the heap the host holds parked for the run.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub evict: bool,
    /// Delete the snapshot the World stores for the run, after the
    /// delivery's response.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub delete: bool,
    /// The run ended or was found ended: the process forgets what it saw
    /// of its snapshot threshold.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub forget: bool,
    /// The run suspended below its snapshot threshold, with no snapshot
    /// stored that the delivery knows of (`noteSnapshotThresholdProgress`):
    /// `true` below it, `false` at or past it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub below_threshold: Option<bool>,
    /// Why the delivery couldn't restore from the heap the host holds
    /// parked, as the SDK names a parked miss (`cursor_rejected`, `gap`,
    /// ...), which the host reports as the SDK does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parked_miss: Option<String>,
    /// What the delivery's span records of the run's checkpoints, as the
    /// SDK's QuickJS orchestrator records it for a run that snapshots or
    /// restored a parked heap; unset for any other.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry: Option<CheckpointTelemetry>,
}

/// A capture of a suspended workflow's heap, to store, to park, or both.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct CheckpointCapture {
    /// Store it as the run's snapshot, after the delivery's response.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub persist: bool,
    /// Park it in the process's memory.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub park: bool,
    /// The cursor after the delivery's last read of the log.
    pub events_cursor: String,
    /// The log positions through that cursor.
    pub event_count: u64,
    /// The log's event IDs are slots.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub slot_tracked: bool,
    /// The run's log can never hold a `consumedThrough` mark
    /// (`neverAllowsSpeculativeDecisions`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub never_marked: bool,
    /// The highest slot the delivery handed the workflow, which may lie
    /// above the cursor; the host proves the cursor covers the heap
    /// (`positionCoveringHeap`) before it stores or parks it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fed_through_slot: Option<u64>,
    /// The events the heap consumed since a snapshot was last stored, which
    /// a parked heap carries.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub events_since_persisted: u64,
    /// The core's scan of the log the heap consumed, which a parked heap
    /// carries for the delivery that restores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan: Option<crate::event::JsonValue>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}
