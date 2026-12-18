//! The World calls the core asks its host to make, and their results.
//!
//! A World is the backend a run is recorded in: event storage, a delivery
//! queue and streams. The core never reaches a World itself. It asks its host
//! for each call as an [`crate::worker::Effect`], and the host makes it on
//! whatever World it has: in process, or over the World RPC that
//! go-workflow's `worlds.HTTPHandler` serves (CBOR envelopes of
//! `{method, input, rpcVersion}`). Each variant's method name is the RPC
//! method it maps to.
//!
//! Only the calls a delivery makes are here. Client calls such as listing
//! runs belong to the World RPC, which the spec documents separately.

use serde::{Deserialize, Serialize};

use crate::entities::{Hook, Run, Step, Wait};
use crate::event::{Event, NewEvent, RunCreatedData};
use crate::ids::{EventId, RunId, StepId};
use crate::queue::{LockTickMessage, QueueMessage, QueueResult};
use crate::time::Timestamp;

/// A World call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "method", content = "input")]
pub enum WorldCall {
    /// Reads a run.
    #[serde(rename = "runs.get")]
    RunsGet {
        /// The run.
        #[serde(rename = "runId")]
        run_id: RunId,
    },
    /// Reads a page of a run's events in log order.
    #[serde(rename = "events.list")]
    EventsList(EventsListInput),
    /// Reads one event of a run, with its data.
    #[serde(rename = "events.get")]
    EventsGet {
        /// The run.
        #[serde(rename = "runId")]
        run_id: RunId,
        /// The event.
        #[serde(rename = "eventId")]
        event_id: EventId,
    },
    /// Creates a run and its run_created event.
    #[serde(rename = "events.createRun")]
    EventsCreateRun(EventsCreateRunInput),
    /// Appends one event.
    #[serde(rename = "events.create")]
    EventsCreate(EventsCreateInput),
    /// Appends events in order, as one fenced write when in-band.
    #[serde(rename = "events.createBatch")]
    EventsCreateBatch(EventsCreateBatchInput),
    /// Queues one message.
    #[serde(rename = "queue.queue")]
    Queue(Box<QueueMessage>),
    /// Queues a lock tick message on the lock tick queue, due at
    /// `notBefore`. Sends with one idempotency key are one message.
    #[serde(rename = "queue.lockTick")]
    QueueLockTick {
        /// The message.
        tick: LockTickMessage,
        /// When it is due.
        #[serde(rename = "notBefore")]
        not_before: Timestamp,
        /// The message's key: the tick and its grid point.
        #[serde(rename = "idempotencyKey")]
        idempotency_key: String,
    },
    /// Runs a lock tick: the World hands free slots of the tick's lock queue
    /// to its waiting calls, and names the next tick while calls still wait.
    #[serde(rename = "locks.tick")]
    LocksTick(LockTickMessage),
    /// Queues messages; each item succeeds or fails on its own.
    #[serde(rename = "queue.queueBatch")]
    QueueBatch {
        /// The messages.
        items: Vec<QueueMessage>,
    },
    /// Resolves the 32-byte key a run's payloads are encrypted with.
    #[serde(rename = "runs.encryptionKey")]
    EncryptionKey {
        /// The run.
        #[serde(rename = "runId")]
        run_id: RunId,
        /// The run's deployment.
        #[serde(rename = "deploymentId")]
        deployment_id: String,
    },
    /// Appends chunks to a run's stream.
    #[serde(rename = "streams.writeMulti")]
    StreamsWrite {
        /// The run.
        #[serde(rename = "runId")]
        run_id: RunId,
        /// The stream's name.
        name: String,
        /// The chunks, in order.
        chunks: Vec<crate::payload::Payload>,
    },
}

/// The arguments of `events.list`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventsListInput {
    /// The run.
    pub run_id: RunId,
    /// Continues after the page that returned it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// The most events to return; the World's default when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// The arguments of `events.createRun`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventsCreateRunInput {
    /// The run's ID.
    pub run_id: RunId,
    /// The run_created data.
    #[serde(flatten)]
    pub data: RunCreatedData,
    /// Reports that a first delivery's run_started creates the run, because
    /// the start's run_created never landed.
    #[serde(default, skip_serializing_if = "is_false")]
    pub from_run_started: bool,
}

/// The arguments of `events.create`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventsCreateInput {
    /// The run.
    pub run_id: RunId,
    /// The event to append.
    pub event: NewEvent,
    /// How the write is fenced and what it returns.
    #[serde(default)]
    pub options: EventsCreateOptions,
}

/// How an append is fenced and which events it returns.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventsCreateOptions {
    /// The number of events the writer holds. The result then carries every
    /// event after it, so the writer catches up without another read; for an
    /// in-band write, the events in the slots it skipped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_count: Option<u64>,
    /// Makes the write in-band: the World appends only while the run's in-band
    /// count equals it, so of two overlapping orchestrators only one writes.
    /// `None` makes it out-of-band, which is never refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_band_count: Option<u64>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_created_at: Option<Timestamp>,
}

/// The arguments of `events.createBatch`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventsCreateBatchInput {
    /// The run.
    pub run_id: RunId,
    /// Fences the whole batch as one in-band write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_band_count: Option<u64>,
    /// The number of events the writer holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_count: Option<u64>,
    /// The events, in order.
    pub events: Vec<NewEvent>,
}

/// The result of a World call, by call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum WorldResult {
    /// The result of `runs.get`.
    Run(Box<Run>),
    /// The result of `events.list`.
    Events(EventPage),
    /// The result of `events.create`, `events.createRun` and `events.get`.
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
    /// The result of `runs.encryptionKey`: the key, or `None` when the run is
    /// not encrypted.
    EncryptionKey(Option<crate::payload::Payload>),
    /// What `locks.tick` did.
    LockTick(LockTickResult),
    /// The result of a call with no output.
    Done,
}

/// A page of events.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventPage {
    /// The events, in log order.
    pub data: Vec<Event>,
    /// Continues with the next page; `None` on the last.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// The run's in-band count as of the read, which covers every event the
    /// page returns. An orchestrator fences its writes with the first page's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_band_count: Option<u64>,
    /// The most events the World lets the run record, when it reports it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_events: Option<u32>,
}

/// The result of appending one event.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EventResult {
    /// The appended event, or the one already admitted for the same write.
    pub event: Event,
    /// The events the options selected.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<Event>,
    /// Reports that an in-band write's report of skipped slots is
    /// incomplete; the writer reads the log before relying on it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub more_events: bool,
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
    /// The run's in-band count after the call.
    pub in_band_count: u64,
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
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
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
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockTickRef {
    /// The tick, chosen by the World.
    pub id: String,
    /// When the tick should run.
    pub at: Timestamp,
}

/// The result of appending a batch of events.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
    pub more_events: bool,
}

/// A failed World call, as the World RPC reports one.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
    /// The run holding a hook token, for `hook_conflict`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflicting_run_id: Option<RunId>,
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
    pub lock_tick: Option<LockTickRef>,
    /// With `too_early` on a lock claim: slots the refused write handed to
    /// waiting calls all the same.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lock_handoffs: Vec<LockHandoff>,
}

/// The class of a failed World call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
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

/// The World behavior the core adapts to: the Workflow SDK's
/// `WorldCapabilities` the core reads, under the SDK's names, and the
/// native `batch` and `maxQueueDelay`. Each is unsupported when unset, so a
/// host that declares nothing gets the conservative behavior.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Capabilities {
    /// The World fences in-band writes: its `events.list` reports the run's
    /// in-band count and it refuses a stale in-band write as
    /// `in_band_superseded`. A run of spec version 9 or later needs it, and
    /// its orchestrator writes nothing without it.
    #[serde(default)]
    pub in_band_fence: bool,
    /// The World serves `events.createBatch`. Without it the core writes a
    /// batch's events one at a time with `events.create`, as the SDK does
    /// for a World with no batch method.
    #[serde(default)]
    pub batch: bool,
    /// Deliveries can be addressed to a deployment, and runs replay only on
    /// the deployment they are pinned to.
    #[serde(default)]
    pub deployment_affinity: bool,
    /// The World keeps a hook's token past the hook's end
    /// (`tokenRetentionUntil`).
    #[serde(default)]
    pub hook_retention: bool,
    /// A hook can take its token from the run that holds it (`force`).
    #[serde(default)]
    pub hook_force_claim: bool,
    /// The World runs lock ticks (`locks.tick`): it may answer a waiting
    /// lock call with a tick instead of a retry time.
    #[serde(default)]
    pub lock_ticks: bool,
    /// The furthest ahead the queue accepts a message; later timers are
    /// reached in hops. `None` means no limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_queue_delay: Option<crate::time::Millis>,
}

/// The answer of `locks.tick`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockTickResult {
    /// The waiting calls the tick handed slots to.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lock_handoffs: Vec<LockHandoff>,
    /// The next tick, while calls still wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<LockTickRef>,
}

fn is_false(value: &bool) -> bool {
    !*value
}
