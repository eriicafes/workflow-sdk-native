//! The event log.
//!
//! A run is an append-only log of events. Runs, steps, hooks and waits are
//! views derived from it, and the log is the only copy of their payloads.
//! An event's `eventType` decides the shape of its `data`; on the wire the
//! two sit side by side, as the Workflow SDK stores them.

use std::collections::BTreeMap;

use crate::cbor::Decode;
use serde::{Deserialize, Serialize};

use crate::entities::{AttributeChange, AttributeWriter, HookForceClaim, StartHook};
use crate::ids::{CorrelationId, EventId, RunId};
use crate::payload::Payload;
use crate::tagged::tagged;
use crate::time::Timestamp;

/// The kind of an event.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Decode,
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum EventType {
    /// A new run with its workflow name, input and attributes; always the
    /// first event of a run.
    RunCreated,
    /// An orchestrator started replaying the run.
    RunStarted,
    /// The run's output.
    RunCompleted,
    /// The run's error.
    RunFailed,
    /// The run was cancelled.
    RunCancelled,
    /// Changes to the run's attributes.
    AttrSet,
    /// A step with its name and input.
    StepCreated,
    /// A delivery started an attempt of the step.
    StepStarted,
    /// The step's output.
    StepCompleted,
    /// The step's final error.
    StepFailed,
    /// A failed attempt and when the step is retried.
    StepRetrying,
    /// A hook and the token it claims.
    HookCreated,
    /// A hook's payload, or a webhook's request or response.
    HookReceived,
    /// A hook released its token, or lost it to a forced claim.
    HookDisposed,
    /// A hook could not be created because another run owns its token. Only
    /// a World records it.
    HookConflict,
    /// A timer.
    WaitCreated,
    /// A wait completed.
    WaitCompleted,
    /// Fills a slot whose writer allocated it and stopped. Only a World
    /// writes it, and replay ignores it.
    Noop,
    /// A rate limit call that waits for its slot. Requested by the
    /// orchestrator; the World commits what it decided in place of the request.
    RateCreated,
    /// A rate limit call goes ahead.
    RateAcquired,
    /// A rate limit call's slot is past its longest wait.
    RateFailed,
    /// A lock call that waits for a slot. Requested by the orchestrator; the
    /// World commits what it decided in place of the request.
    LockCreated,
    /// A lock call holds a slot.
    LockAcquired,
    /// A lock call gave its slot back.
    LockReleased,
    /// A lock call ended without holding a slot.
    LockFailed,
}

impl EventType {
    /// Returns the type as the log names it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RunCreated => "run_created",
            Self::RunStarted => "run_started",
            Self::RunCompleted => "run_completed",
            Self::RunFailed => "run_failed",
            Self::RunCancelled => "run_cancelled",
            Self::AttrSet => "attr_set",
            Self::StepCreated => "step_created",
            Self::StepStarted => "step_started",
            Self::StepCompleted => "step_completed",
            Self::StepFailed => "step_failed",
            Self::StepRetrying => "step_retrying",
            Self::HookCreated => "hook_created",
            Self::HookReceived => "hook_received",
            Self::HookDisposed => "hook_disposed",
            Self::HookConflict => "hook_conflict",
            Self::WaitCreated => "wait_created",
            Self::WaitCompleted => "wait_completed",
            Self::Noop => "noop",
            Self::RateCreated => "rate_created",
            Self::RateAcquired => "rate_acquired",
            Self::RateFailed => "rate_failed",
            Self::LockCreated => "lock_created",
            Self::LockAcquired => "lock_acquired",
            Self::LockReleased => "lock_released",
            Self::LockFailed => "lock_failed",
        }
    }

    /// Reports whether a writer may append an event of this type: any type
    /// but run_created, which creating a run writes, and hook_conflict and
    /// noop, which only a World records.
    pub fn is_creatable(self) -> bool {
        !matches!(self, Self::RunCreated | Self::HookConflict | Self::Noop)
    }
}

/// An event of a run's log.
#[derive(Clone, Debug, PartialEq, Serialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
// serde writes a struct that flattens a field as a map of unknown length,
// the flattened entries after the field `x-flatten` names; the schema
// records it for hosts that write the same bytes.
#[cfg_attr(feature = "schema", schemars(extend("x-flatten" = "eventId")))]
#[serde(rename_all = "camelCase")]
pub struct Event {
    /// The run the event belongs to.
    pub run_id: RunId,
    /// The event's ID, which orders it in the log.
    pub event_id: EventId,
    /// The event's type and data. The data reads from `data`, or from
    /// `eventData` as the Workflow SDK's World names it.
    #[serde(flatten)]
    pub kind: EventKind,
    /// The step, hook or wait the event belongs to; empty for run events.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub correlation_id: CorrelationId,
    /// When the World appended the event. For an in-band write it is the
    /// writer's `occurredAt`, so a replay reads the time the writer used.
    pub created_at: Timestamp,
    /// When the writer decided the event, when it said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub occurred_at: Option<Timestamp>,
    /// The logical resume a hook_received records, for deduplication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_id: Option<String>,
    /// The spec version of the writer.
    pub spec_version: u32,
    /// For a write the SDK's orchestrator made running ahead: the highest
    /// slot its log held when the workflow consumed this event. It orders
    /// the events another writer committed below it after it on replay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumed_through: Option<u64>,
}

/// An event to append: an [`Event`] before the World gives it an ID and a
/// time.
#[derive(Clone, Debug, PartialEq, Serialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
// serde writes a struct that flattens a field as a map of unknown length,
// the flattened entries after the field `x-flatten` names; the schema
// records it for hosts that write the same bytes.
#[cfg_attr(feature = "schema", schemars(extend("x-flatten" = "")))]
#[serde(rename_all = "camelCase")]
pub struct CreateEventRequest {
    /// The event's type and data. The data reads from `data`, or from
    /// `eventData` as the Workflow SDK's World names it.
    #[serde(flatten)]
    pub kind: EventKind,
    /// The step, hook or wait the event belongs to; empty for run events.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub correlation_id: CorrelationId,
    /// When the writer decided the event. A World stores an in-band write's
    /// `occurredAt` as the event's `createdAt`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub occurred_at: Option<Timestamp>,
    /// Sent with an in-band write the workflow consumed before it was
    /// committed: the highest slot of the log the writer held when the
    /// workflow consumed it. A World that declares `consumedThrough` stores
    /// it on the event as it is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumed_through: Option<u64>,
    /// The spec version of the writer.
    pub spec_version: u32,
}

tagged! {
"EventKind" (tag = "eventType", content = "data") [rename_all = "snake_case"]:
/// An event's type with the data that type carries.
#[decode(content_alias = "eventData")]
#[derive(Clone, Debug, PartialEq)]
pub enum EventKind {
    /// See [`EventType::RunCreated`].
    RunCreated(RunCreatedData),
    /// See [`EventType::RunStarted`]. A run's first delivery may carry the
    /// run's creation, so its run_started creates a run whose run_created
    /// never landed.
    RunStarted(#[serde(default)] Option<RunCreatedData>),
    /// See [`EventType::RunCompleted`].
    RunCompleted(RunCompletedData),
    /// See [`EventType::RunFailed`].
    RunFailed(RunFailedData),
    /// See [`EventType::RunCancelled`]. A cancellation without a reason has
    /// no data.
    RunCancelled(#[serde(default)] Option<RunCancelledData>),
    /// See [`EventType::AttrSet`].
    AttrSet(AttrSetData),
    /// See [`EventType::StepCreated`].
    StepCreated(StepCreatedData),
    /// See [`EventType::StepStarted`].
    StepStarted(StepStartedData),
    /// See [`EventType::StepCompleted`].
    StepCompleted(StepResultData),
    /// See [`EventType::StepFailed`].
    StepFailed(StepResultData),
    /// See [`EventType::StepRetrying`].
    StepRetrying(StepResultData),
    /// See [`EventType::HookCreated`].
    HookCreated(HookCreatedData),
    /// See [`EventType::HookReceived`].
    HookReceived(HookReceivedData),
    /// See [`EventType::HookDisposed`].
    HookDisposed(#[serde(default)] Option<HookDisposedData>),
    /// See [`EventType::HookConflict`].
    HookConflict(HookConflictData),
    /// See [`EventType::WaitCreated`].
    WaitCreated(WaitCreatedData),
    /// See [`EventType::WaitCompleted`].
    WaitCompleted(#[serde(default)] Option<WaitCompletedData>),
    /// See [`EventType::Noop`].
    Noop,
    /// See [`EventType::RateCreated`].
    RateCreated(RateCreatedData),
    /// See [`EventType::RateAcquired`].
    RateAcquired(RateAcquiredData),
    /// See [`EventType::RateFailed`].
    RateFailed(RateFailedData),
    /// See [`EventType::LockCreated`].
    LockCreated(LockCreatedData),
    /// See [`EventType::LockAcquired`].
    LockAcquired(LockAcquiredData),
    /// See [`EventType::LockReleased`].
    LockReleased(LockReleasedData),
    /// See [`EventType::LockFailed`].
    LockFailed(LockFailedData),
}
}

impl EventKind {
    /// Returns the event's type.
    pub fn event_type(&self) -> EventType {
        match self {
            Self::RunCreated(_) => EventType::RunCreated,
            Self::RunStarted(_) => EventType::RunStarted,
            Self::RunCompleted(_) => EventType::RunCompleted,
            Self::RunFailed(_) => EventType::RunFailed,
            Self::RunCancelled(_) => EventType::RunCancelled,
            Self::AttrSet(_) => EventType::AttrSet,
            Self::StepCreated(_) => EventType::StepCreated,
            Self::StepStarted(_) => EventType::StepStarted,
            Self::StepCompleted(_) => EventType::StepCompleted,
            Self::StepFailed(_) => EventType::StepFailed,
            Self::StepRetrying(_) => EventType::StepRetrying,
            Self::HookCreated(_) => EventType::HookCreated,
            Self::HookReceived(_) => EventType::HookReceived,
            Self::HookDisposed(_) => EventType::HookDisposed,
            Self::HookConflict(_) => EventType::HookConflict,
            Self::WaitCreated(_) => EventType::WaitCreated,
            Self::WaitCompleted(_) => EventType::WaitCompleted,
            Self::Noop => EventType::Noop,
            Self::RateCreated(_) => EventType::RateCreated,
            Self::RateAcquired(_) => EventType::RateAcquired,
            Self::RateFailed(_) => EventType::RateFailed,
            Self::LockCreated(_) => EventType::LockCreated,
            Self::LockAcquired(_) => EventType::LockAcquired,
            Self::LockReleased(_) => EventType::LockReleased,
            Self::LockFailed(_) => EventType::LockFailed,
        }
    }
}

/// The data of a run_created event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunCreatedData {
    /// The workflow the run executes.
    pub workflow_name: String,
    /// The run's argument list, `[input]`, as a payload; empty when a read
    /// left payloads out or the run's data was deleted.
    #[serde(default, skip_serializing_if = "Payload::is_empty")]
    pub input: Payload,
    /// The run's initial attributes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub attributes: BTreeMap<String, String>,
    /// The deployment the run is pinned to; empty leaves it unpinned.
    #[serde(default)]
    pub deployment_id: String,
    /// The run's public key in base64, when its payloads are encrypted.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub encryption_public_key: String,
    /// Plain-text metadata about how the run was started, such as
    /// `workflowCoreVersion`, `features` and `traceCarrier`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub execution_context: BTreeMap<String, JsonValue>,
    /// The run's start hook, created with the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_hook: Option<StartHook>,
    /// Permits attribute keys with the reserved `$` prefix.
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_reserved_attributes: bool,
}

/// The data of a run_completed event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunCompletedData {
    /// The run's return value as a payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Payload>,
}

/// The data of a run_failed event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunFailedData {
    /// The run's error as a payload, in the SDK's error format.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<Payload>,
    /// Classifies a failure the runtime caused, such as
    /// `REPLAY_DIVERGENCE`, so tools can tell it from a workflow error.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error_code: String,
}

/// The data of a run_cancelled event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunCancelledData {
    /// Why the run was cancelled, in at most 512 UTF-16 code units.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cancel_reason: String,
}

/// The data of an attr_set event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct AttrSetData {
    /// The changes, applied in order.
    pub changes: Vec<AttributeChange>,
    /// What wrote them.
    pub writer: AttributeWriter,
    /// Permits keys with the reserved `$` prefix.
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_reserved_attributes: bool,
}

/// The data of a step_created event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StepCreatedData {
    /// The step's registered name, which step deliveries look it up by.
    pub step_name: String,
    /// The workflow of the step's run.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub workflow_name: String,
    /// The step's argument list as a payload; empty when a read left
    /// payloads out or the run's data was deleted.
    #[serde(default, skip_serializing_if = "Payload::is_empty")]
    pub input: Payload,
    /// Reports that the orchestrator runs the step's attempts itself rather
    /// than handing them to step deliveries.
    #[serde(default)]
    pub inline: bool,
    /// The queued message of the orchestrator that created the step.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub creator_message_id: String,
}

/// The data of a step_started event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StepStartedData {
    /// The step's name.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub step_name: String,
    /// The attempt this start begins, from 1.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub attempt: u32,
    /// The workflow of the step's run, on an inline step's first start.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub workflow_name: String,
    /// The step's input, on an inline step's first start, which creates the
    /// step without a step_created.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Payload>,
    /// Marks an inline step's first start.
    #[serde(default, skip_serializing_if = "is_false")]
    pub inline: bool,
}

impl StepStartedData {
    /// Reports whether this start creates its step, as an inline step's
    /// first start does. A replay page may leave out its input.
    pub fn creates_step(&self) -> bool {
        self.inline && !self.step_name.is_empty()
    }
}

/// The data of a step_completed, step_failed or step_retrying event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
// serde writes a struct that flattens a field as a map of unknown length,
// the flattened entries after the field `x-flatten` names; the schema
// records it for hosts that write the same bytes.
#[cfg_attr(feature = "schema", schemars(extend("x-flatten" = "creatorMessageId")))]
#[serde(rename_all = "camelCase")]
pub struct StepResultData {
    /// The step's name.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub step_name: String,
    /// The workflow of the step's run.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub workflow_name: String,
    /// The attempt the result belongs to.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub attempt: u32,
    /// The step's return value, on step_completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Payload>,
    /// The step's error, on step_failed and step_retrying.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<Payload>,
    /// When the next attempt may start, on step_retrying.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after: Option<Timestamp>,
    /// The queued message of the orchestrator that ran an inline attempt.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub creator_message_id: String,
    /// Latency telemetry recorded on a step's final event.
    #[serde(flatten)]
    pub telemetry: StepTelemetry,
}

/// Latency telemetry a step's final event records, in milliseconds, as the
/// Workflow SDK's `StepLatencyEventData`: an orchestrator writes it on the
/// outcome of the first attempt of the first step of a batch it runs inline,
/// when the step's start was measurable. Every field is optional; tools read
/// them, replay ignores them.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StepTelemetry {
    /// Time to first step: from the run's creation to the start of the
    /// step's code, when nothing but the runtime stood between them.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "millis"
    )]
    pub ttfs: Option<u64>,
    /// Step-to-step overhead: from the previous step's outcome to the start
    /// of the step's code, when the two ran back to back.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "millis"
    )]
    pub stso: Option<u64>,
    /// The steps with an outcome in the log when the step was scheduled; set
    /// with `stso`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_count: Option<u32>,
    /// The events in the log when the step was scheduled; set with `stso`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_count: Option<u32>,
    /// From the answer to the delivery's `run_started` to the write of the
    /// step's start, when the delivery started the run.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "millis"
    )]
    pub rsfs: Option<u64>,
    /// How long the replay that scheduled the step ran: its last pass only.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "millis"
    )]
    pub final_scheduling_replay: Option<u64>,
    /// The runtime's modes the measurement ran under, such as
    /// `preclaimedStart` (the step's start was written with its creation)
    /// and `retained` (the workflow was resumed rather than replayed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub optimizations: Option<Vec<String>>,
}

/// The data of a hook_created event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HookCreatedData {
    /// The token the hook claims.
    pub token: String,
    /// The hook's metadata as a payload. A webhook's says how it responds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Payload>,
    /// Reports that HTTP requests to the hook's URL resume it. Data without
    /// it reads as a webhook's.
    #[serde(default = "default_true")]
    pub is_webhook: bool,
    /// Reports that the framework created the hook for its own use.
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_system: bool,
    /// Reserves the token until this time, including after the run ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_retention_until: Option<Timestamp>,
    /// Takes the token from the run that holds it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub force: bool,
    /// The hook a forced claim took the token from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force_claimed_from: Option<HookForceClaim>,
}

/// The data of a hook_conflict event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HookConflictData {
    /// The token the hook asked for.
    pub token: String,
    /// The run that holds it.
    pub conflicting_run_id: RunId,
    /// Why the World refused a forced claim it supports, such as a holder
    /// that predates involuntary disposal. Absent from a World's refusal of
    /// a forced claim it does not support.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force_refused_reason: Option<String>,
}

/// The data of a hook_received event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HookReceivedData {
    /// The value sent to the hook as a payload. A webhook receives its
    /// request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<Payload>,
    /// The workflow of the hook's run.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub workflow_name: String,
    /// The token the payload was sent to.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub token: String,
}

/// The data of a hook_disposed event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HookDisposedData {
    /// The token the hook released.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub token: String,
    /// The hook that took the token with a forced claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force_claimed_by: Option<HookForceClaim>,
}

/// The data of a wait_created event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct WaitCreatedData {
    /// When the wait is due.
    pub resume_at: Timestamp,
    /// The queued message of the orchestrator that created the wait, whose
    /// chain of timer messages arms it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub creator_message_id: String,
}

/// The data of a wait_completed event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct WaitCompletedData {
    /// When the wait was due, as its wait_created records it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_at: Option<Timestamp>,
}

/// An arbitrary JSON value carried in plain-text metadata, such as a run's
/// execution context.
pub type JsonValue = crate::value::Value;

/// The data of a rate_created event: the call, and on a committed one the
/// slot it waits for.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RateCreatedData {
    /// The rate limit's key.
    pub key: String,
    /// The calls the key lets through per period.
    pub limit: u64,
    /// The period, in milliseconds.
    pub period_ms: u64,
    /// The latest the call waits for its slot.
    pub expires_at: Timestamp,
    /// The calls the key may save up, when more than 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub burst: Option<u64>,
    /// When the call's slot comes; set by the World on a committed event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acquire_at: Option<Timestamp>,
    /// The queued message of the orchestrator that made the call.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub creator_message_id: String,
    /// How often the World reserved the call again after a late wake.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_wakes: Option<u32>,
    /// Permits keys with the reserved `$` prefix.
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_reserved_key: bool,
}

/// The data of a rate_acquired event. An orchestrator's claim carries only
/// `createdSlot`; the World fills in the call.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RateAcquiredData {
    /// The rate limit's key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// The calls the key lets through per period.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    /// The period, in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub period_ms: Option<u64>,
    /// The latest the call waited for its slot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<Timestamp>,
    /// The calls the key may save up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub burst: Option<u64>,
    /// The call's slot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acquire_at: Option<Timestamp>,
    /// The slot of the rate_created whose wait this ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_slot: Option<u64>,
}

/// The data of a rate_failed event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RateFailedData {
    /// The rate limit's key.
    #[serde(default)]
    pub key: String,
    /// The calls the key lets through per period.
    #[serde(default)]
    pub limit: u64,
    /// The period, in milliseconds.
    #[serde(default)]
    pub period_ms: u64,
    /// The latest the call would wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<Timestamp>,
    /// The calls the key may save up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub burst: Option<u64>,
    /// Why: `max_wait`.
    #[serde(default)]
    pub reason: String,
    /// The slot that was past the call's longest wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acquire_at: Option<Timestamp>,
    /// How often the World reserved the call again after a late wake.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_wakes: Option<u32>,
}

/// The data of a lock_created event: the call, and on a committed one when
/// it asks again for its slot.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockCreatedData {
    /// The lock's key.
    pub key: String,
    /// How many calls may hold the key at once.
    pub concurrency: u64,
    /// How long a held slot lasts, in milliseconds.
    pub lease_ttl_ms: u64,
    /// When the call asks again for its slot; set by the World on a
    /// committed event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_at: Option<Timestamp>,
    /// The queued message of the orchestrator that made the call.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub creator_message_id: String,
    /// The writer arms the lock ticks the World names.
    #[serde(default, skip_serializing_if = "is_false")]
    pub lock_ticks: bool,
    /// Permits keys with the reserved `$` prefix.
    #[serde(default, skip_serializing_if = "is_false")]
    pub allow_reserved_key: bool,
}

/// The data of a lock_acquired event. An orchestrator's claim carries only
/// `createdSlot` and `lockTicks`; the World fills in the slot.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockAcquiredData {
    /// The lock's key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// How many calls may hold the key at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<u64>,
    /// How long the slot lasts, in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_ttl_ms: Option<u64>,
    /// The slot's fencing token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fencing_token: Option<u64>,
    /// When the call took the slot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_at: Option<Timestamp>,
    /// When the slot's lease runs out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_expires_at: Option<Timestamp>,
    /// The slot of the lock_created whose wait this ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_slot: Option<u64>,
    /// The writer arms the lock ticks the World names.
    #[serde(default, skip_serializing_if = "is_false")]
    pub lock_ticks: bool,
}

/// The data of a lock_released event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockReleasedData {
    /// The token of the slot given back.
    pub fencing_token: u64,
    /// The slot of the slot's lock_acquired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acquired_slot: Option<u64>,
    /// Whether the slot was still held; set by the World.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub released: Option<bool>,
    /// Whether the slot's lease had run out; set by the World.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_expired: Option<bool>,
}

/// The data of a lock_failed event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockFailedData {
    /// The lock's key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// How many calls may hold the key at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<u64>,
    /// How long a held slot lasts, in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_ttl_ms: Option<u64>,
    /// Why: `waitlist_full`, `concurrency_too_high`, `expired`,
    /// `reclaimed`, `released` or `withdrawn`, or a reason of a newer World.
    pub reason: String,
    /// The most concurrency the World accepts, with `concurrency_too_high`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<u64>,
    /// The slot of the call's lock_created, when it failed after waiting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_slot: Option<u64>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}

fn default_true() -> bool {
    true
}

/// Reads a duration in milliseconds written as an integer or, by an
/// encoder that writes numbers as floats, as a float.
fn millis<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    struct Millis;

    impl<'de> serde::de::Visitor<'de> for Millis {
        type Value = Option<u64>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a number of milliseconds")
        }

        fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D: serde::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            deserializer.deserialize_any(self)
        }

        fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(Some(v.max(0) as u64))
        }

        fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(Some(v))
        }

        fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Self::Value, E> {
            Ok(Some(v.max(0.0).round() as u64))
        }
    }

    deserializer.deserialize_option(Millis)
}

/// Reads events. An event's type and data lie among its other fields, where
/// serde's derive would buffer the whole event to find them. The fields are
/// read as they come instead, the data once the type is known: writers put
/// the type first, and the data is buffered only when it comes before it.
mod read {
    use std::fmt;

    use serde::de::{self, DeserializeSeed, IntoDeserializer, MapAccess, Visitor};
    use serde::{Deserialize, Deserializer, forward_to_deserialize_any};

    use super::{
        CreateEventRequest, Event, EventKind, EventType, StepResultData, StepTelemetry, millis,
    };
    use crate::ids::{CorrelationId, EventId, RunId};
    use crate::payload::Payload;
    use crate::tagged::{Buffered, FIRST, Ordered};
    use crate::time::Timestamp;

    #[derive(Deserialize)]
    #[serde(remote = "Event", rename_all = "camelCase")]
    struct EventFields {
        run_id: RunId,
        event_id: EventId,
        kind: EventKind,
        #[serde(default)]
        correlation_id: CorrelationId,
        created_at: Timestamp,
        #[serde(default)]
        occurred_at: Option<Timestamp>,
        #[serde(default)]
        resume_id: Option<String>,
        spec_version: u32,
        #[serde(default)]
        consumed_through: Option<u64>,
    }

    impl<'de> Deserialize<'de> for Event {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            EventFields::deserialize(WithKind(deserializer))
        }
    }

    #[derive(Deserialize)]
    #[serde(remote = "CreateEventRequest", rename_all = "camelCase")]
    struct NewEventFields {
        kind: EventKind,
        #[serde(default)]
        correlation_id: CorrelationId,
        #[serde(default)]
        occurred_at: Option<Timestamp>,
        #[serde(default)]
        consumed_through: Option<u64>,
        spec_version: u32,
    }

    impl<'de> Deserialize<'de> for CreateEventRequest {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            NewEventFields::deserialize(WithKind(deserializer))
        }
    }

    /// The fields of [`StepResultData`] and its [`StepTelemetry`].
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct StepResultFields {
        #[serde(default)]
        step_name: String,
        #[serde(default)]
        workflow_name: String,
        #[serde(default)]
        attempt: u32,
        #[serde(default)]
        result: Option<Payload>,
        #[serde(default)]
        error: Option<Payload>,
        #[serde(default)]
        retry_after: Option<Timestamp>,
        #[serde(default)]
        creator_message_id: String,
        #[serde(default, deserialize_with = "millis")]
        ttfs: Option<u64>,
        #[serde(default, deserialize_with = "millis")]
        stso: Option<u64>,
        #[serde(default)]
        step_count: Option<u32>,
        #[serde(default)]
        event_count: Option<u32>,
        #[serde(default, deserialize_with = "millis")]
        rsfs: Option<u64>,
        #[serde(default, deserialize_with = "millis")]
        final_scheduling_replay: Option<u64>,
        #[serde(default)]
        optimizations: Option<Vec<String>>,
    }

    impl<'de> Deserialize<'de> for StepResultData {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let fields = StepResultFields::deserialize(deserializer)?;
            Ok(StepResultData {
                step_name: fields.step_name,
                workflow_name: fields.workflow_name,
                attempt: fields.attempt,
                result: fields.result,
                error: fields.error,
                retry_after: fields.retry_after,
                creator_message_id: fields.creator_message_id,
                telemetry: StepTelemetry {
                    ttfs: fields.ttfs,
                    stso: fields.stso,
                    step_count: fields.step_count,
                    event_count: fields.event_count,
                    rsfs: fields.rsfs,
                    final_scheduling_replay: fields.final_scheduling_replay,
                    optimizations: fields.optimizations,
                },
            })
        }
    }

    /// Presents an event's type and data as one field, `kind`.
    struct WithKind<D>(D);

    impl<'de, D: Deserializer<'de>> Deserializer<'de> for WithKind<D> {
        type Error = D::Error;

        fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, D::Error> {
            self.0
                .deserialize_struct(FIRST, &["eventType"], EventVisitor::<V, true>(visitor))
        }

        forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct map struct enum identifier ignored_any
        }
    }

    /// Reads an event, buffering data that comes before its type if
    /// `BUFFER`.
    struct EventVisitor<V, const BUFFER: bool>(V);

    impl<'de, V: Visitor<'de>, const BUFFER: bool> Visitor<'de> for EventVisitor<V, BUFFER> {
        type Value = V::Value;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            self.0.expecting(f)
        }

        fn visit_newtype_struct<D: Deserializer<'de>>(self, map: D) -> Result<V::Value, D::Error> {
            map.deserialize_map(EventVisitor::<V, false>(self.0))
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<V::Value, A::Error> {
            self.0.visit_map(EventMap::<A, BUFFER> {
                map,
                event_type: None,
                data: Data::Unread,
                kind_next: false,
            })
        }
    }

    struct EventMap<A, const BUFFER: bool> {
        map: A,
        event_type: Option<EventType>,
        data: Data,
        /// Reports that `kind` was the last key given.
        kind_next: bool,
    }

    /// Where the event's data is.
    enum Data {
        /// Not come to yet.
        Unread,
        /// The next value.
        Next,
        /// Read before the event's type.
        Buffered(Buffered),
        /// The event has none.
        Absent,
        Read,
    }

    impl<'de, A: MapAccess<'de>, const BUFFER: bool> MapAccess<'de> for EventMap<A, BUFFER> {
        type Error = A::Error;

        fn next_key_seed<K: DeserializeSeed<'de>>(
            &mut self,
            seed: K,
        ) -> Result<Option<K::Value>, A::Error> {
            let mut seed = Some(seed);
            loop {
                let kind_next = match self.map.next_key_seed(EventKey(&mut seed))? {
                    Some(EventKeyRead::Other(key)) => return Ok(Some(key)),
                    Some(EventKeyRead::Type) => {
                        self.event_type = Some(self.map.next_value()?);
                        // Data that came before it has its type now.
                        matches!(self.data, Data::Buffered(_))
                    }
                    Some(EventKeyRead::Data) if self.event_type.is_some() => {
                        self.data = Data::Next;
                        true
                    }
                    Some(EventKeyRead::Data) if !BUFFER => {
                        return Err(de::Error::missing_field("eventType"));
                    }
                    Some(EventKeyRead::Data) => {
                        self.data = Data::Buffered(self.map.next_value()?);
                        false
                    }
                    None if matches!(self.data, Data::Unread) => {
                        if self.event_type.is_none() {
                            return Err(de::Error::missing_field("eventType"));
                        }
                        self.data = Data::Absent;
                        true
                    }
                    None => return Ok(None),
                };
                if kind_next {
                    self.kind_next = true;
                    let seed = seed.take().expect("the key was not read yet");
                    return seed.deserialize("kind".into_deserializer()).map(Some);
                }
            }
        }

        fn next_value_seed<T: DeserializeSeed<'de>>(
            &mut self,
            seed: T,
        ) -> Result<T::Value, A::Error> {
            if !std::mem::take(&mut self.kind_next) {
                return self.map.next_value_seed(seed);
            }
            let kind = KindMap::<A, BUFFER> {
                event_type: self.event_type,
                data: Some(std::mem::replace(&mut self.data, Data::Read)),
                map: &mut self.map,
            };
            seed.deserialize(Ordered(kind))
        }
    }

    /// Reads an event's key: its type's, its data's, under either name, or
    /// another, which `0` reads.
    struct EventKey<'a, K>(&'a mut Option<K>);

    enum EventKeyRead<T> {
        Type,
        Data,
        Other(T),
    }

    impl<'de, K: DeserializeSeed<'de>> DeserializeSeed<'de> for EventKey<'_, K> {
        type Value = EventKeyRead<K::Value>;

        fn deserialize<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            deserializer.deserialize_identifier(self)
        }
    }

    impl<'de, K: DeserializeSeed<'de>> Visitor<'de> for EventKey<'_, K> {
        type Value = EventKeyRead<K::Value>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a key")
        }

        fn visit_str<E: de::Error>(self, key: &str) -> Result<Self::Value, E> {
            self.visit_bytes(key.as_bytes())
        }

        fn visit_bytes<E: de::Error>(self, key: &[u8]) -> Result<Self::Value, E> {
            Ok(match key {
                b"eventType" => EventKeyRead::Type,
                b"data" | b"eventData" => EventKeyRead::Data,
                _ => {
                    let seed = self.0.take().expect("a key is read once");
                    EventKeyRead::Other(seed.deserialize(de::value::BytesDeserializer::new(key))?)
                }
            })
        }
    }

    /// An event's type and data as its [`EventKind`] reads them.
    struct KindMap<'a, A, const BUFFER: bool> {
        event_type: Option<EventType>,
        data: Option<Data>,
        map: &'a mut A,
    }

    impl<'de, A: MapAccess<'de>, const BUFFER: bool> MapAccess<'de> for KindMap<'_, A, BUFFER> {
        type Error = A::Error;

        fn next_key_seed<K: DeserializeSeed<'de>>(
            &mut self,
            seed: K,
        ) -> Result<Option<K::Value>, A::Error> {
            let key = match (self.event_type, &self.data) {
                (Some(_), _) => "eventType",
                (None, Some(Data::Next | Data::Buffered(_))) => "data",
                _ => return Ok(None),
            };
            seed.deserialize(key.into_deserializer()).map(Some)
        }

        fn next_value_seed<T: DeserializeSeed<'de>>(
            &mut self,
            seed: T,
        ) -> Result<T::Value, A::Error> {
            if let Some(event_type) = self.event_type.take() {
                return seed.deserialize(event_type.as_str().into_deserializer());
            }
            match self.data.take() {
                Some(Data::Buffered(data)) if BUFFER => seed.deserialize(data.into_deserializer()),
                _ => self.map.next_value_seed(seed),
            }
        }
    }
}
