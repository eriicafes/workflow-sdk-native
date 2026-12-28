//! The World calls the core asks its host to make, and their results.
//!
//! A World is the backend a run is recorded in: event storage, a delivery
//! queue and streams. The core never reaches a World itself. It asks its host
//! for each call as an [`crate::worker::Action::WorldCall`], and the host makes it on
//! whatever World it has. Each variant's method name is the World RPC
//! method it maps to.
//!
//! Only the calls a delivery makes are here.

use crate::cbor::Decode;
use serde::{Deserialize, Serialize};

use crate::client::{HooksGetByTokenInput, StreamRef};
use crate::entities::{Hook, Run, Step, Wait};
use crate::event::{Event, NewEvent};
use crate::ids::{EventId, HookId, RunId, StepId};
use crate::queue::{QueueBatchInput, QueueInput, QueueResult};
use crate::time::Timestamp;

/// A World call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "method", content = "input")]
pub enum WorldCall {
    /// Reads a run.
    #[serde(rename = "runs.get")]
    RunsGet(RunsGetInput),
    /// Lists a run's events, in log order unless the pagination says
    /// otherwise.
    #[serde(rename = "events.list")]
    EventsList(EventsListInput),
    /// Lists the events of one step, hook or wait of a run, in log order
    /// unless the pagination says otherwise.
    #[serde(rename = "events.listByCorrelationId")]
    EventsListByCorrelationId(crate::client::EventsListByCorrelationIdInput),
    /// Reads one event of a run, with its data.
    #[serde(rename = "events.get")]
    EventsGet(EventsGetInput),
    /// Appends one event. A run_created, or a run_started that carries
    /// the run's creation, creates its run.
    #[serde(rename = "events.create")]
    EventsCreate(Box<EventsCreateInput>),
    /// Appends events in order, as one fenced write when in-band.
    #[serde(rename = "events.createBatch")]
    EventsCreateBatch(EventsCreateBatchInput),
    /// Queues one message.
    #[serde(rename = "queue.queue")]
    Queue(Box<QueueInput>),
    /// Queues messages on one queue; each succeeds or fails on its own.
    #[serde(rename = "queue.queueBatch")]
    QueueBatch(QueueBatchInput),
    /// Runs a lock tick: the World hands free slots of the tick's lock queue
    /// to its waiting calls, and names the next tick while calls still wait.
    #[serde(rename = "locks.tick")]
    LocksTick(LockTickParams),
    /// Resolves the 32-byte key a run's payloads are encrypted with.
    #[serde(rename = "runs.getEncryptionKey")]
    RunsGetEncryptionKey(RunsGetEncryptionKeyInput),
    /// Appends chunks to a run's stream.
    #[serde(rename = "streams.writeMulti")]
    StreamsWriteMulti(StreamsWriteMultiInput),
    /// Closes a run's stream.
    #[serde(rename = "streams.close")]
    StreamsClose(StreamRef),
    /// Reads the hook that holds a token.
    #[serde(rename = "hooks.getByToken")]
    HooksGetByToken(HooksGetByTokenInput),
}

impl WorldCall {
    /// The World RPC method the call maps to.
    pub fn method(&self) -> &'static str {
        match self {
            Self::RunsGet(_) => "runs.get",
            Self::EventsList(_) => "events.list",
            Self::EventsListByCorrelationId(_) => "events.listByCorrelationId",
            Self::EventsGet(_) => "events.get",
            Self::EventsCreate(_) => "events.create",
            Self::EventsCreateBatch(_) => "events.createBatch",
            Self::Queue(_) => "queue.queue",
            Self::QueueBatch(_) => "queue.queueBatch",
            Self::LocksTick(_) => "locks.tick",
            Self::RunsGetEncryptionKey(_) => "runs.getEncryptionKey",
            Self::StreamsWriteMulti(_) => "streams.writeMulti",
            Self::StreamsClose(_) => "streams.close",
            Self::HooksGetByToken(_) => "hooks.getByToken",
        }
    }
}

/// The arguments of `runs.get`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunsGetInput {
    /// The run.
    pub run_id: RunId,
    /// Whether the run carries its payloads, its input and output.
    #[serde(default, skip_serializing_if = "crate::client::is_all")]
    pub resolve_data: crate::client::ResolveData,
}

/// The arguments of `runs.getEncryptionKey`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunsGetEncryptionKeyInput {
    /// The run.
    pub run_id: RunId,
    /// The run's deployment.
    pub deployment_id: String,
}

/// The arguments of `events.get`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventsGetInput {
    /// The run.
    pub run_id: RunId,
    /// The event.
    pub event_id: EventId,
}

/// The arguments of `streams.writeMulti`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StreamsWriteMultiInput {
    /// The run.
    pub run_id: RunId,
    /// The stream's name.
    pub name: String,
    /// The chunks, in order.
    pub chunks: Vec<crate::payload::Payload>,
}

/// The arguments of `events.list`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventsListInput {
    /// The run.
    pub run_id: RunId,
    /// The page to read. Without a limit, the World's own.
    #[serde(default, skip_serializing_if = "crate::client::is_first_page")]
    pub pagination: crate::client::Pagination,
    /// Whether the events carry their payloads.
    #[serde(default, skip_serializing_if = "crate::client::is_all")]
    pub resolve_data: crate::client::ResolveData,
}

/// The arguments of `events.create`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventsCreateInput {
    /// The run. Empty for a run_created creates the run under a new ID.
    #[serde(default)]
    pub run_id: RunId,
    /// The event to append.
    pub event: NewEvent,
    /// How the write is fenced and what it returns.
    #[serde(default)]
    pub options: EventsCreateOptions,
}

/// How an append is fenced and which events it returns.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventsCreateOptions {
    /// The number of events the writer holds. The result then carries every
    /// event after it, so the writer catches up without another read; for an
    /// in-band write, the events in the slots it skipped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_count: Option<u64>,
    /// The cursor of a page of `events.list` the writer read up to. The
    /// result then carries the events after it, the write's own among them,
    /// and the cursor past them, so the writer reads nothing more. Advisory:
    /// a World may answer without them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since_cursor: Option<String>,
    /// Makes the write in-band: one the run's orchestrator makes, which the
    /// World fences with `expected_seq_in_band`. An out-of-band write is
    /// never refused.
    #[serde(default, skip_serializing_if = "is_false")]
    pub in_band: bool,
    /// The orchestrator's count of in-band positions, required with
    /// `in_band`: the World appends only while the run's count equals it, so
    /// of two overlapping orchestrators only one writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_seq_in_band: Option<u64>,
    /// Names one logical resume of a hook, for deduplication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_id: Option<String>,
    /// The hex SHA-256 of the resume's payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_payload_digest: Option<String>,
    /// Marks a step_failed recording the failure of a step function that
    /// ran. Advisory.
    #[serde(default, skip_serializing_if = "is_false")]
    pub after_step_body: bool,
    /// When the step a first step_started starts was created. Telemetry.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::time::number"
    )]
    #[cfg_attr(feature = "schema", schemars(with = "Option<crate::time::UnixMillis>"))]
    pub step_created_at: Option<Timestamp>,
    /// The replays of the delivery that diverged before the replay that
    /// made this write got past them, on the first write after they did.
    /// Telemetry: a World may log it and never stores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_divergence_count: Option<u32>,
    /// The events those replays diverged at, oldest first and at most the
    /// newest 8, sent with `replay_divergence_count`. Telemetry, as it is.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replay_divergence_event_ids: Vec<EventId>,
    /// Asks a World that answers a `run_started` with the run's log not to:
    /// the writer reads no log from the answer. Set on the `run_started` a
    /// run's first delivery writes without reading the log, as the SDK's
    /// `skipPreload`. Advisory, and only for `run_started`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub skip_preload: bool,
}

/// The arguments of `events.createBatch`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventsCreateBatchInput {
    /// The run.
    pub run_id: RunId,
    /// Makes the whole batch one in-band write.
    #[serde(default, skip_serializing_if = "is_false")]
    pub in_band: bool,
    /// Fences the in-band batch, as `EventsCreateOptions` does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_seq_in_band: Option<u64>,
    /// The number of events the writer holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_count: Option<u64>,
    /// The events, in order.
    pub events: Vec<NewEvent>,
}

/// The result of a World call, by call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum WorldResult {
    /// The result of `runs.get`.
    Run(Box<Run>),
    /// The result of `events.list`.
    Events(EventsPage),
    /// The result of `events.create` and `events.get`.
    Event(Box<EventResult>),
    /// The result of `events.createBatch`: one result per event.
    EventBatch(EventBatchResult),
    /// The result of `queue.queue`.
    Queued(QueueResult),
    /// The result of `queue.queueBatch`: one result per message.
    QueuedBatch(
        #[serde(with = "crate::result::list")]
        #[cfg_attr(
            feature = "schema",
            schemars(with = "Vec<crate::result::Wire<QueueResult, WorldError>>")
        )]
        Vec<Result<QueueResult, WorldError>>,
    ),
    /// The result of `hooks.getByToken`.
    Hook(Box<Hook>),
    /// The result of `runs.getEncryptionKey`: the key, or `None` when the run is
    /// not encrypted.
    EncryptionKey(Option<crate::payload::Payload>),
    /// What `locks.tick` did.
    LockTick(LockTickResult),
    /// What the World rules' `runs.deleteData` did to one run.
    RunDataDeleted(crate::client::DeleteRunDataResult),
    /// What the World rules' `runs.expire` did to one run.
    RunExpired(crate::rules::RunExpireResult),
    /// The result of a call with no output.
    Done,
}

/// A page of a run's events, with the log's counts as of the read.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventsPage {
    /// The events.
    pub data: Vec<Event>,
    /// Continues with the next page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Reports that more events follow.
    pub has_more: bool,
    /// The log's counts as of the read, from a World that fences in-band
    /// writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<EventLogSnapshot>,
    /// The most events the World lets the run record, when it reports it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_events: Option<u32>,
}

/// A run's log counts as of a read.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventLogSnapshot {
    /// The highest slot allocated to any write.
    pub seq: u64,
    /// The slots allocated to in-band writes.
    pub seq_in_band: u64,
}

/// The result of appending one event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventResult {
    /// The appended event, or the one already admitted for the same write.
    /// A `run_started` of a run that is already running appends none, and
    /// the World answers with the run, as the Workflow SDK's Worlds do.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<Event>,
    /// The events the options selected: the run's log a `run_started`
    /// preloads unless the writer asks for `skip_preload`, a page of at
    /// most `max_events`, or the events in the slots an in-band write
    /// skipped.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<Event>,
    /// Reports that `events` is incomplete: more of the log follows a
    /// preload, or an in-band write's report of skipped slots stops short.
    /// The writer reads the log before relying on it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_more: bool,
    /// The cursor past the last of `events`, when they are a `run_started`'s
    /// preload or the events after the writer's `since_cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// The run after the write, when the World answers with it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<Run>,
    /// The step a step event created or changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<Step>,
    /// The hook a hook event created or changed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook: Option<Hook>,
    /// The wait a wait event created or completed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<Wait>,
    /// Reports that this call created the step of a step_created.
    #[serde(default, skip_serializing_if = "is_false")]
    pub step_created: bool,
    /// The slots the write allocated: 1 for an appended event, 0 for one
    /// that converged on an event the log held. When absent, the writer
    /// infers it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allocated: Option<u64>,
    /// The most events the World lets the run record, on a write of the
    /// run's lifecycle such as `run_started`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_events: Option<u32>,
    /// The waiting lock calls a lock write handed a slot to. The writer
    /// wakes each one's run so it claims the slot; the World never stores
    /// these.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lock_handoffs: Vec<LockHandoff>,
    /// On a lock write's answer, from a World that runs lock ticks: the tick
    /// that serves the key's queue, which the writer arms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lock_tick: Option<LockTickRef>,
}

/// A slot a lock write handed to a waiting call.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockHandoff {
    /// The waiting call's run.
    pub run_id: RunId,
    /// The waiting call.
    pub correlation_id: String,
    /// The token the call's claim then holds.
    #[serde(default)]
    pub fencing_token: u64,
    /// The run's workflow, which names the queue its wake goes to; a run
    /// without one claims its slot at its backstop.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_name: Option<String>,
    /// The run's deployment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployment_id: Option<String>,
}

/// A lock tick a World names.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockTickRef {
    /// The tick, chosen by the World.
    pub id: String,
    /// When the tick should run.
    #[serde(with = "crate::time::required_number")]
    #[cfg_attr(feature = "schema", schemars(with = "crate::time::UnixMillis"))]
    pub at: Timestamp,
}

/// The result of appending a batch of events.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventBatchResult {
    /// One result per event, in order.
    #[serde(with = "crate::result::list")]
    #[cfg_attr(
        feature = "schema",
        schemars(with = "Vec<crate::result::Wire<EventResult, WorldError>>")
    )]
    pub results: Vec<Result<EventResult, WorldError>>,
    /// The events in the slots an in-band batch skipped.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<Event>,
    /// Reports that `events` is incomplete.
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_more: bool,
    /// The slots the batch allocated, as one block. When absent, the writer
    /// infers it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allocated: Option<u64>,
}

/// A failed World call, as the World RPC reports one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct WorldError {
    /// The error's class.
    pub code: WorldErrorCode,
    /// A description for people.
    pub message: String,
    /// The specific error, such as `run_not_found`, `in_band_superseded`,
    /// `hook_conflict` or `step_not_startable`, which the core branches on.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub sentinel: String,
    /// The run holding a hook token, for `hook_conflict` and
    /// `hook_force_claimed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflicting_run_id: Option<RunId>,
    /// The hook token another run holds, for `hook_conflict` and
    /// `hook_force_claimed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<Box<str>>,
    /// The hook of `conflicting_run_id` the token now belongs to, for
    /// `hook_force_claimed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claimed_by_hook_id: Option<Box<HookId>>,
    /// How long a throttled or too-early call asks the caller to wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after: Option<crate::time::Millis>,
    /// The step a step error names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_id: Option<StepId>,
    /// The SDK's class of the error, such as `AttributeValidationError`,
    /// when the World names one. A run the error fails records it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// With `too_early` on a lock claim: when the call asks again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_at: Option<Timestamp>,
    /// With `too_early` on a lock claim: the tick that wakes the call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lock_tick: Option<Box<LockTickRef>>,
    /// With `too_early` on a lock claim: slots the refused write handed to
    /// waiting calls all the same.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lock_handoffs: Vec<LockHandoff>,
    /// With `in_band_superseded`: the run's event count when the write was
    /// refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    /// With `in_band_superseded`: the run's in-band count when the write
    /// was refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq_in_band: Option<u64>,
    /// The HTTP status the World answered with, when it answered with one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "schema", schemars(with = "Option<u32>"))]
    pub status: Option<u16>,
}

/// The class of a failed World call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum WorldErrorCode {
    /// The entity does not exist.
    NotFound,
    /// The input is malformed.
    InvalidArgument,
    /// The write conflicts with the log, such as a superseded fence.
    Conflict,
    /// The call was cancelled.
    Cancelled,
    /// The call timed out.
    DeadlineExceeded,
    /// The call came before the time the World allows it, such as a step
    /// started before its retry is due.
    TooEarly,
    /// The World throttled the call.
    ResourceExhausted,
    /// The World does not support the call.
    Unimplemented,
    /// Anything else; the call may be retried.
    Internal,
}

/// The World behavior the core adapts to, as the Workflow SDK's
/// `WorldCapabilities` names it. Each is unsupported when unset, so a World
/// that declares nothing gets the conservative behavior.
///
/// It reads a World's declaration as the SDK's `parseWorldCapabilities`
/// does: an unknown key is ignored, and a capability of another shape than
/// its own (a boolean, or `{active}` for `hookRetention` and
/// `atomicStartHook`) reads as unset.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Capabilities {
    /// The World serves `invoke()`: request and response processing through
    /// its queue handler.
    #[serde(default, skip_serializing_if = "is_false")]
    pub invoke: bool,
    /// The World keeps a hook's token past the hook's end, until its
    /// `tokenRetentionUntil`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_retention: Option<Active>,
    /// A run_created creates a run's start hook with the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub atomic_start_hook: Option<Active>,
    /// The World enforces a step's `maxConcurrency`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub max_concurrency: bool,
    /// The World's queue can hold a message for its sender, who runs it in
    /// the request that sent it, with the queue as its backstop.
    #[serde(
        default,
        skip_serializing_if = "is_false",
        rename = "experimental_queueHold"
    )]
    pub experimental_queue_hold: bool,
    /// The World fences in-band writes: its `events.list` reports the run's
    /// in-band count and it refuses a stale in-band write as
    /// `in_band_superseded`. A run of spec version 9 or later needs it, and
    /// its orchestrator writes nothing without it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub in_band_fence: bool,
    /// An in-band write's answer reports the slots it consumed.
    #[serde(default, skip_serializing_if = "is_false")]
    pub consumed_through: bool,
    /// `events.createBatch` reports every item's outcome before any later
    /// write of the run is admitted.
    #[serde(default, skip_serializing_if = "is_false")]
    pub batch_outcome_barrier: bool,
    /// The World admits rate limit events.
    #[serde(default, skip_serializing_if = "is_false")]
    pub rate_limits: bool,
    /// Rate limit events may be written in `events.createBatch`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub rate_events_in_batch: bool,
    /// The World admits lock events.
    #[serde(default, skip_serializing_if = "is_false")]
    pub locks: bool,
    /// The World runs lock ticks with `locks.tick`: it may answer a waiting
    /// lock call with a tick instead of a retry time.
    #[serde(default, skip_serializing_if = "is_false")]
    pub lock_ticks: bool,
    /// A hook resume names itself, and the World writes its `hook_received`
    /// once.
    #[serde(default, skip_serializing_if = "is_false")]
    pub hook_resume_dedup: bool,
    /// A hook resume returns the hook it resolved.
    #[serde(default, skip_serializing_if = "is_false")]
    pub resolved_hook_resume: bool,
    /// A hook created with `force` can take its token from the run that
    /// holds it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub hook_force_claim: bool,
    /// Deliveries can be addressed to a deployment, and runs replay only on
    /// the deployment they are pinned to.
    #[serde(default, skip_serializing_if = "is_false")]
    pub deployment_affinity: bool,
    /// The World stores a run's dynamic workflow code with the run.
    #[serde(default, skip_serializing_if = "is_false")]
    pub dynamic_workflow_code: bool,
}

impl<'de> Deserialize<'de> for Capabilities {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Declaration::deserialize(deserializer).map(|declaration| read_capabilities(&declaration))
    }
}

/// A World's capabilities as it declares them: the Workflow SDK World's
/// `capabilities` object, which the core reads as [`Capabilities`] and a
/// health check answers with as the World wrote it, its unknown and
/// malformed keys included, in its order. Ones made from [`Capabilities`]
/// are declared as they serialize.
#[derive(Clone, Debug, PartialEq)]
pub struct DeclaredCapabilities {
    capabilities: Capabilities,
    declaration: Option<Declaration>,
}

impl DeclaredCapabilities {
    /// The capabilities as the core reads them.
    pub fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    /// The capabilities of a World that declares `declared`, or none when
    /// it declares none.
    pub fn or_none(declared: Option<&DeclaredCapabilities>) -> &Capabilities {
        static NONE: std::sync::LazyLock<Capabilities> =
            std::sync::LazyLock::new(Capabilities::default);
        declared.map_or(&NONE, DeclaredCapabilities::capabilities)
    }
}

impl From<Capabilities> for DeclaredCapabilities {
    fn from(capabilities: Capabilities) -> Self {
        DeclaredCapabilities {
            capabilities,
            declaration: None,
        }
    }
}

impl Serialize for DeclaredCapabilities {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.declaration {
            Some(declaration) => declaration.serialize(serializer),
            None => self.capabilities.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for DeclaredCapabilities {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let declaration = Declaration::deserialize(deserializer)?;
        Ok(DeclaredCapabilities {
            capabilities: read_capabilities(&declaration),
            declaration: Some(declaration),
        })
    }
}

/// A capability that is on for some runs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Active {
    /// Reports whether it is on.
    pub active: bool,
}

impl Capabilities {
    /// Reports whether the World keeps hook tokens past the hook's end.
    pub fn hook_retention(&self) -> bool {
        self.hook_retention.is_some_and(|c| c.active)
    }

    /// The spec version a World of these capabilities creates runs with, as
    /// the Workflow SDK's `mintedSpecVersion` picks it: the
    /// single-orchestrator version, then the rate limit version once the
    /// World keeps rate limits, then the lock version once it also keeps
    /// locks.
    pub fn minted_spec_version(&self) -> u32 {
        match (self.rate_limits, self.locks) {
            (true, true) => crate::SPEC_VERSION_LOCKS,
            (true, false) => crate::SPEC_VERSION_RATE_LIMITS,
            _ => crate::SPEC_VERSION,
        }
    }
}

/// What a World Remote server answers `world.spec` with.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Spec {
    /// The RPC version the server speaks.
    pub rpc_version: u32,
    /// The spec version of the runs the World creates.
    pub spec_version: u32,
    /// The World's deployment when it answered.
    #[serde(default)]
    pub deployment_id: String,
    /// The World's environment, such as `production`, or empty.
    #[serde(default)]
    pub environment: String,
    /// The World's capabilities.
    #[serde(default)]
    pub capabilities: Capabilities,
    /// The optional members the server serves.
    #[serde(default)]
    pub features: Features,
}

/// The optional World members that are not capabilities. Each is off when
/// unset.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Features {
    /// The `analytics.*` calls.
    #[serde(default, skip_serializing_if = "is_false")]
    pub analytics: bool,
    /// `runs.setAttributes`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub set_attributes: bool,
    /// `runs.deleteDataMany`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub delete_data: bool,
    /// Run IDs carry the region that created them.
    #[serde(default, skip_serializing_if = "is_false")]
    pub regional_run_ids: bool,
    /// `events.createBatch`. Without it events are written one at a time
    /// with `events.create`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub create_batch: bool,
    /// The furthest ahead the queue accepts a message, in milliseconds,
    /// which caps the hops of a wait's timer. `None` means no limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_queue_delay_ms: Option<u64>,
    /// `deployments.manifest`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub manifest: bool,
    /// The stream read calls.
    #[serde(default, skip_serializing_if = "is_false")]
    pub stream_read: bool,
    /// The stream write sessions a writer sends its chunks over. Without it
    /// chunks are written with `streams.writeMulti`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub stream_write_session: bool,
    /// `usage.*`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub usage: bool,
    /// `runs.getMany`: the World reads several runs in one operation.
    /// Without it they are read one at a time with `runs.get`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub get_many: bool,
    /// `runs.cancelMany`: the World cancels several runs in one operation.
    /// Without it they are cancelled one at a time.
    #[serde(default, skip_serializing_if = "is_false")]
    pub cancel_many: bool,
    /// A live feed of a run's events, `events.subscribe`. Without it
    /// readers read the log.
    #[serde(default, skip_serializing_if = "is_false")]
    pub events_feed: bool,
}

/// The longest hop of a wait's timer unless the host sets another, as the
/// Workflow SDK's `WAIT_CONTINUATION_MAX_DELAY_SECONDS`: 23 hours, an hour
/// under Vercel Queues' message retention. A World whose queue reaches less
/// far declares its limit as its [`Features::max_queue_delay_ms`].
pub const WAIT_CONTINUATION_MAX_DELAY_MS: u64 = 82_800_000;

impl Features {
    /// The optional members a World has, from its methods' dotted names in
    /// the Workflow SDK's World: `events.createBatch` is
    /// [`Features::create_batch`], any `analytics.*` method is
    /// [`Features::analytics`], and so on. The queue's maximum delay is not
    /// a method, so it is left unset.
    pub fn from_methods<S: AsRef<str>>(methods: &[S]) -> Self {
        let mut features = Features::default();
        for method in methods {
            let method = method.as_ref();
            for (name, flag) in FEATURE_METHODS {
                if method == *name || name.ends_with('.') && method.starts_with(name) {
                    *flag(&mut features) = true;
                }
            }
        }
        features
    }

    /// The dotted names of the World methods the features declare, one for
    /// each: the methods [`Features::from_methods`] reads back to them.
    pub fn methods(&self) -> Vec<String> {
        // A feature two names stand for is listed under the first.
        let mut left = self.clone();
        let mut methods = Vec::new();
        for (name, flag) in FEATURE_METHODS {
            if std::mem::take(flag(&mut left)) {
                let wildcard = if name.ends_with('.') { "*" } else { "" };
                methods.push(format!("{name}{wildcard}"));
            }
        }
        methods
    }
}

/// The World methods each feature stands for, by their dotted names in the
/// Workflow SDK's World. A name ending in `.` stands for any method of that
/// namespace.
const FEATURE_METHODS: &[(&str, FeatureFlag)] = &[
    ("analytics.", |f| &mut f.analytics),
    ("runs.experimentalSetAttributes", |f| &mut f.set_attributes),
    ("runs.deleteDataMany", |f| &mut f.delete_data),
    ("regionForRunId", |f| &mut f.regional_run_ids),
    ("events.createBatch", |f| &mut f.create_batch),
    ("getManifest", |f| &mut f.manifest),
    ("streams.get", |f| &mut f.stream_read),
    ("streams.createWriteSession", |f| {
        &mut f.stream_write_session
    }),
    ("experimental_usage.", |f| &mut f.usage),
    ("analytics.usage.", |f| &mut f.usage),
    ("runs.getMany", |f| &mut f.get_many),
    ("runs.cancelMany", |f| &mut f.cancel_many),
    ("events.subscribe", |f| &mut f.events_feed),
];

/// Selects one feature's flag.
type FeatureFlag = fn(&mut Features) -> &mut bool;

/// The input of `locks.tick`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockTickParams {
    /// The tick, as the World named it.
    pub id: String,
    /// The deployment the tick runs on.
    pub deployment_id: String,
}

/// The answer of `locks.tick`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockTickResult {
    /// The waiting calls the tick handed slots to.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lock_handoffs: Vec<LockHandoff>,
    /// The next tick, while calls still wait, or at now while calls of
    /// ended runs are left to close.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<LockTickRef>,
}

/// Reads a World's capabilities from its declaration as the Workflow SDK's
/// `parseWorldCapabilities` does: anything but an object declares none, an
/// unknown key is ignored, and a capability of another shape than its own
/// reads as unset.
fn read_capabilities(declaration: &Declaration) -> Capabilities {
    let mut capabilities = Capabilities::default();
    let Declaration::Object(entries) = declaration else {
        return capabilities;
    };
    for (name, value) in entries {
        let flag = matches!(value, Declaration::Bool(true));
        let active = match value {
            Declaration::Object(fields) => match fields.as_slice() {
                [(key, Declaration::Bool(active))] if key == "active" => {
                    Some(Active { active: *active })
                }
                _ => None,
            },
            _ => None,
        };
        let field = match name.as_str() {
            "hookRetention" => {
                capabilities.hook_retention = active;
                continue;
            }
            "atomicStartHook" => {
                capabilities.atomic_start_hook = active;
                continue;
            }
            "invoke" => &mut capabilities.invoke,
            "maxConcurrency" => &mut capabilities.max_concurrency,
            "experimental_queueHold" => &mut capabilities.experimental_queue_hold,
            "inBandFence" => &mut capabilities.in_band_fence,
            "consumedThrough" => &mut capabilities.consumed_through,
            "batchOutcomeBarrier" => &mut capabilities.batch_outcome_barrier,
            "rateLimits" => &mut capabilities.rate_limits,
            "rateEventsInBatch" => &mut capabilities.rate_events_in_batch,
            "locks" => &mut capabilities.locks,
            "lockTicks" => &mut capabilities.lock_ticks,
            "hookResumeDedup" => &mut capabilities.hook_resume_dedup,
            "resolvedHookResume" => &mut capabilities.resolved_hook_resume,
            "hookForceClaim" => &mut capabilities.hook_force_claim,
            "deploymentAffinity" => &mut capabilities.deployment_affinity,
            "dynamicWorkflowCode" => &mut capabilities.dynamic_workflow_code,
            _ => continue,
        };
        *field = flag;
    }
    capabilities
}

/// A value of a World's capabilities declaration, as the World wrote it,
/// its objects' keys in their order. A value JSON has no form for reads as
/// `null`.
#[derive(Clone, Debug, PartialEq)]
enum Declaration {
    Null,
    Bool(bool),
    Integer(i64),
    Unsigned(u64),
    Float(f64),
    String(String),
    Array(Vec<Declaration>),
    Object(Vec<(String, Declaration)>),
}

impl Serialize for Declaration {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{SerializeMap, SerializeSeq};
        match self {
            Declaration::Null => serializer.serialize_unit(),
            Declaration::Bool(value) => serializer.serialize_bool(*value),
            Declaration::Integer(value) => serializer.serialize_i64(*value),
            Declaration::Unsigned(value) => serializer.serialize_u64(*value),
            Declaration::Float(value) => serializer.serialize_f64(*value),
            Declaration::String(value) => serializer.serialize_str(value),
            Declaration::Array(values) => {
                let mut seq = serializer.serialize_seq(Some(values.len()))?;
                for value in values {
                    seq.serialize_element(value)?;
                }
                seq.end()
            }
            Declaration::Object(entries) => {
                let mut map = serializer.serialize_map(Some(entries.len()))?;
                for (key, value) in entries {
                    map.serialize_entry(key, value)?;
                }
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for Declaration {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(DeclarationVisitor)
    }
}

struct DeclarationVisitor;

impl<'de> serde::de::Visitor<'de> for DeclarationVisitor {
    type Value = Declaration;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a capabilities declaration")
    }

    fn visit_bool<E>(self, v: bool) -> Result<Declaration, E> {
        Ok(Declaration::Bool(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Declaration, E> {
        Ok(Declaration::Integer(v))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Declaration, E> {
        Ok(Declaration::Unsigned(v))
    }

    fn visit_i128<E>(self, v: i128) -> Result<Declaration, E> {
        Ok(Declaration::Float(v as f64))
    }

    fn visit_u128<E>(self, v: u128) -> Result<Declaration, E> {
        Ok(Declaration::Float(v as f64))
    }

    fn visit_f64<E>(self, v: f64) -> Result<Declaration, E> {
        Ok(Declaration::Float(v))
    }

    fn visit_str<E>(self, v: &str) -> Result<Declaration, E> {
        Ok(Declaration::String(v.to_owned()))
    }

    fn visit_bytes<E>(self, _: &[u8]) -> Result<Declaration, E> {
        Ok(Declaration::Null)
    }

    fn visit_none<E>(self) -> Result<Declaration, E> {
        Ok(Declaration::Null)
    }

    fn visit_unit<E>(self) -> Result<Declaration, E> {
        Ok(Declaration::Null)
    }

    fn visit_some<D: serde::Deserializer<'de>>(self, d: D) -> Result<Declaration, D::Error> {
        Declaration::deserialize(d)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Declaration, A::Error> {
        let mut values = Vec::new();
        while let Some(value) = seq.next_element::<Declaration>()? {
            values.push(value);
        }
        Ok(Declaration::Array(values))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Declaration, A::Error> {
        let mut entries = Vec::new();
        while let Some(key) = map.next_key::<String>()? {
            entries.push((key, map.next_value::<Declaration>()?));
        }
        Ok(Declaration::Object(entries))
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[cfg(test)]
mod tests {
    use super::Features;

    #[test]
    fn features_round_trip_through_methods() {
        let features = Features {
            analytics: true,
            create_batch: true,
            usage: true,
            events_feed: true,
            ..Features::default()
        };
        let methods = features.methods();
        assert_eq!(
            methods,
            [
                "analytics.*",
                "events.createBatch",
                "experimental_usage.*",
                "events.subscribe"
            ]
        );
        assert_eq!(Features::from_methods(&methods), features);
        // A World's own method names, as the SDK's World has them.
        let read =
            Features::from_methods(&["analytics.runs.list", "analytics.usage.getRun", "runs.get"]);
        assert!(read.analytics && read.usage && !read.create_batch);
    }
}
