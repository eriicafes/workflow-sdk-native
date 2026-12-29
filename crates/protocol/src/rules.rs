//! The World rules machine's messages: what a World asks the core to decide
//! when it answers `events.create`, `events.createBatch` and `locks.tick`,
//! when it continues the release of an ended run (`runs.reclaim`), deletes
//! a run's data (`runs.deleteData`) and enforces its retention
//! (`runs.expire`), the records the machine reads, and the decision it
//! returns.
//!
//! A World starts a machine per call with [`RulesStart`], answers each
//! [`RulesNext::Read`] with a [`RulesAnswer`], and commits the
//! [`RulesDecision`] of [`RulesNext::Done`]. `spec/world-rules.md` describes
//! the loop and the records.

use crate::cbor::Decode;
use serde::{Deserialize, Serialize};

use crate::entities::{Hook, HookForceClaim, Run, Step, Wait};
use crate::event::{Event, EventType};
use crate::ids::{HookId, RunId, StepId};
use crate::tagged::tagged;
use crate::time::Timestamp;
use crate::world::{
    EventsCreateBatchInput, EventsCreateInput, LockHandoff, LocksTickInput, WorldError, WorldResult,
};

/// Starts a rules machine for one World call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RulesStart {
    /// The call to decide.
    pub call: RulesCall,
    /// The World's clock when it takes the call.
    pub now: Timestamp,
    /// What the World is configured with.
    pub limits: RulesLimits,
    /// The World's tag, which partitions its lock keys: lock calls record
    /// it, so a run's end reclaims them under it. `None` for an untagged
    /// World.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
}

tagged! {
"RulesCall" (tag = "method", content = "input") []:
/// A World call the rules decide.
#[derive(Clone, Debug, PartialEq)]
pub enum RulesCall {
    /// `events.create`: one event, `run_created` included.
    #[serde(rename = "events.create")]
    EventsCreate(Box<EventsCreateInput>),
    /// `events.createBatch`: events in order, each decided against the
    /// writes of those before it.
    #[serde(rename = "events.createBatch")]
    EventsCreateBatch(EventsCreateBatchInput),
    /// `locks.tick`: the housekeeping of the tick's lock key, answered with
    /// a `lockTick` result.
    #[serde(rename = "locks.tick")]
    LocksTick(LocksTickInput),
    /// `runs.reclaim`: continues the release of an ended run whose end left
    /// records to release (a decision's `reclaimPending`). Answered with
    /// `done`.
    #[serde(rename = "runs.reclaim")]
    RunsReclaim(RunsReclaimParams),
    /// `runs.deleteData`: deletes one finished run's data, as one run of
    /// `runs.deleteDataMany`. Answered with `runDataDeleted`.
    #[serde(rename = "runs.deleteData")]
    RunsDeleteData(RunsDeleteDataParams),
    /// `runs.expire`: does what the World's retention has made due for one
    /// run: deletes its data, its hooks whose token retention ran out, or
    /// the run and every record of it. Answered with `runExpired`.
    #[serde(rename = "runs.expire")]
    RunsExpire(RunsExpireParams),
}
}

impl RulesCall {
    /// The call's method name.
    pub fn method(&self) -> &'static str {
        match self {
            Self::EventsCreate(_) => "events.create",
            Self::EventsCreateBatch(_) => "events.createBatch",
            Self::LocksTick(_) => "locks.tick",
            Self::RunsReclaim(_) => "runs.reclaim",
            Self::RunsDeleteData(_) => "runs.deleteData",
            Self::RunsExpire(_) => "runs.expire",
        }
    }
}

/// The input of `runs.reclaim`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunsReclaimParams {
    /// The ended run.
    pub run_id: RunId,
}

/// The input of `runs.deleteData`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunsDeleteDataParams {
    /// The run.
    pub run_id: RunId,
}

/// The input of `runs.expire`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunsExpireParams {
    /// The run.
    pub run_id: RunId,
}

/// What `runs.expire` did to a run, and when it next has something due.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunExpireResult {
    /// Reports that the decision deletes the run's data (`purgeRun`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub purged: bool,
    /// The run's hooks the decision deletes, with their tokens.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub hooks_deleted: u32,
    /// Reports that the decision deletes the run and every record of it
    /// (`deleteRun`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub deleted: bool,
    /// When the run next has something due, once this decision commits:
    /// its data's deletion, a hook's token retention ending, or the
    /// run's deletion. `None` when nothing is left to expire, or the run
    /// hasn't ended. A time at or before now means `runs.expire` is due
    /// again once the release named in `reclaimPending` is done.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_at: Option<Timestamp>,
}

/// What a World is configured with.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RulesLimits {
    /// The most events a run records, reported as `maxEvents`.
    pub max_events: u32,
    /// The longest a hook's token is kept past its run, in days. Read from
    /// an integer or a float.
    #[serde(deserialize_with = "number")]
    pub hook_retention_days: f64,
    /// The most calls that may wait on one lock key. A call that would wait
    /// beyond it fails with `lock_failed` reason `waitlist_full`. `None` for
    /// the Workflow SDK's 100,000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lock_waiters: Option<u64>,
    /// The most concurrency a lock call may ask for. A call asking for more
    /// fails with `lock_failed` reason `concurrency_too_high`, carrying
    /// `maxConcurrency`. `None` for no maximum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lock_concurrency: Option<u64>,
    /// The most record writes the release of an ended run adds to one
    /// decision: its lock calls closed with their keys' states, and its
    /// hooks and tokens deleted. What doesn't fit is left to `runs.reclaim`,
    /// and the decision names the run in `reclaimPending`. A lock tick
    /// closes ended runs' calls within it too, at least one, and names its
    /// next tick at now while some are left. `None` releases everything
    /// with the run's end, and a tick closes every ended run's call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_run_end_records: Option<u32>,
    /// How long after a run ends its data is deleted, in milliseconds: the
    /// write that ends a run sets its `expiredAt` that long after its end,
    /// and `runs.expire` deletes its data once that has passed. `None`
    /// keeps a run's data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_retention_ms: Option<u64>,
    /// How long after a run ends the run and every record of it are
    /// deleted, in milliseconds, by `runs.expire`. A hook's token retention
    /// that ends later holds the deletion until then, and so does the run
    /// ID's window, until run creation refuses the ID as too old. `None`
    /// keeps runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata_retention_ms: Option<u64>,
}

/// What the machine needs next.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum RulesNext {
    /// Records to read. The World answers with a [`RulesAnswer`] holding
    /// one record per read, in order.
    Read {
        /// The reads.
        reads: Vec<RulesRead>,
    },
    /// The machine decided the call.
    Done {
        /// What to commit and answer.
        decision: Box<RulesDecision>,
    },
}

/// The World's answer to a [`RulesNext::Read`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RulesAnswer {
    /// One record per read, in the order of the reads; [`RulesRecord::None`]
    /// for a record the World doesn't hold.
    pub answers: Vec<RulesRecord>,
}

/// What a call decided.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RulesDecision {
    /// The events to append, in order, each with its event ID: the next
    /// slots of its run's log.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<Event>,
    /// The record writes, applied in order after the events are appended.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub writes: Vec<RulesWrite>,
    /// The call's answer: an `event` for `events.create`, an `eventBatch`
    /// for `events.createBatch`. `None` when `error` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<WorldResult>,
    /// The call's refusal, answered instead of `result`. The events and
    /// writes still commit: they record the refusal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<WorldError>,
    /// A run this decision ended, or continued the release of, that still
    /// holds records to release: once the decision commits, the World calls
    /// `runs.reclaim` for it, and again while that call's decision names it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reclaim_pending: Option<RunId>,
    /// With `runs.reclaim`: the waiting lock calls its release handed slots
    /// to. The World wakes their runs, as it would a lock write's handoffs,
    /// for instance by adding them to the answer of the call that ended the
    /// run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lock_handoffs: Vec<LockHandoff>,
    /// With a decision that ends a run (`run_completed`, `run_failed`,
    /// `run_cancelled`): when `runs.expire` first has something to do for
    /// the run once its release has ended, computed as `runs.expire`
    /// computes its `nextAt`: the earliest of its `expiredAt`, unless the
    /// decision purged its data, its deletion under `metadataRetentionMs`,
    /// and the end of the token retention of a hook that still retains its
    /// token. `None` when nothing of the run will ever be due, and on a
    /// decision that ends no run. A World that schedules each run's
    /// expiry, such as with a queue, schedules the first at this time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expire_at: Option<Timestamp>,
}

/// A record the machine reads, named by its key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum RulesRead {
    /// A run the World serves: [`RulesRecord::Run`].
    Run {
        /// The run.
        run_id: RunId,
    },
    /// A run stored under any of the World's tags, such as a hook token's
    /// owner: [`RulesRecord::Run`].
    RunAnyTag {
        /// The run.
        run_id: RunId,
    },
    /// The highest slot of a run's log, for a run the World doesn't serve:
    /// [`RulesRecord::Slot`], or none for an empty log.
    LastSlot {
        /// The run.
        run_id: RunId,
    },
    /// A step: [`RulesRecord::Step`].
    Step {
        /// The step's run.
        run_id: RunId,
        /// The step.
        step_id: StepId,
    },
    /// A wait: [`RulesRecord::Wait`].
    Wait {
        /// The wait's run.
        run_id: RunId,
        /// The wait's correlation ID.
        correlation_id: String,
    },
    /// A live or retained hook: [`RulesRecord::Hook`].
    Hook {
        /// The hook.
        hook_id: HookId,
    },
    /// A run's live and retained hooks: [`RulesRecord::Hooks`].
    RunHooks {
        /// The run.
        run_id: RunId,
    },
    /// The owner of a hook token: [`RulesRecord::Token`].
    Token {
        /// The token.
        token: String,
    },
    /// A hook's disposal: [`RulesRecord::Disposal`].
    Disposal {
        /// The hook.
        hook_id: HookId,
    },
    /// A committed hook resume: [`RulesRecord::Resume`].
    Resume {
        /// The resumed hook's run.
        run_id: RunId,
        /// The resume's ID.
        resume_id: String,
    },
    /// A refused start hook admission: [`RulesRecord::StartHookRejection`].
    StartHookRejection {
        /// The refused run.
        run_id: RunId,
    },
    /// The event at a slot of a run's log: [`RulesRecord::Event`].
    EventAt {
        /// The run.
        run_id: RunId,
        /// The slot.
        slot: u64,
    },
    /// An event of a type and correlation ID in a run's log:
    /// [`RulesRecord::Event`].
    FindEvent {
        /// The run.
        run_id: RunId,
        /// The correlation ID.
        correlation_id: String,
        /// The event type.
        event_type: EventType,
    },
    /// The first slot after `after` that holds an event of a correlation
    /// ID: [`RulesRecord::Slot`].
    CorrelationAfter {
        /// The run.
        run_id: RunId,
        /// The correlation ID.
        correlation_id: String,
        /// The slot the search starts after.
        after: u64,
    },
    /// The events of a run's log strictly between two slots, with their
    /// payloads: [`RulesRecord::Events`].
    Events {
        /// The run.
        run_id: RunId,
        /// The slot before the first.
        after: u64,
        /// The slot after the last.
        before: u64,
    },
    /// A lock key's state: [`RulesRecord::LockKey`].
    LockKey {
        /// The key.
        key: String,
        /// The tag the key is partitioned by, empty for none.
        tag: String,
    },
    /// A run's lock call: [`RulesRecord::LockCall`].
    LockCall {
        /// The call's run.
        run_id: RunId,
        /// The call.
        correlation_id: String,
    },
    /// Every lock call a run made, by correlation ID:
    /// [`RulesRecord::LockCalls`].
    RunLockCalls {
        /// The run.
        run_id: RunId,
    },
    /// A rate limit key's state, in the World's tag:
    /// [`RulesRecord::RateKey`].
    RateKey {
        /// The key.
        key: String,
    },
    /// The lock key a lock tick the World named serves:
    /// [`RulesRecord::LockTick`].
    LockTick {
        /// The tick's ID.
        id: String,
    },
    /// A run with its payloads, its input, output and error and its start
    /// hook's metadata, which the session reads for a client's answer:
    /// [`RulesRecord::Run`]. The rules never read it.
    RunPayloads {
        /// The run.
        run_id: RunId,
    },
    /// A step with its input, output and error, for a client's answer:
    /// [`RulesRecord::Step`].
    StepPayloads {
        /// The step's run.
        run_id: RunId,
        /// The step.
        step_id: StepId,
    },
    /// A hook with its metadata, for a client's answer:
    /// [`RulesRecord::Hook`].
    HookPayloads {
        /// The hook.
        hook_id: HookId,
    },
}

tagged! {
"RulesRecord":
/// A record the World answers a read with.
#[derive(Clone, Debug, PartialEq)]
pub enum RulesRecord {
    /// The World holds no such record.
    None,
    /// A run the World deleted under its retention and keeps the ID of, for
    /// a `run` read: a write to it is refused as one to a finished run.
    /// Otherwise as [`RulesRecord::None`].
    Swept,
    /// A run.
    Run {
        /// The run's record.
        record: Box<RunRecord>,
    },
    /// A slot of a run's log.
    Slot {
        /// The slot.
        slot: u64,
    },
    /// A step.
    Step {
        /// The step.
        step: Box<Step>,
    },
    /// A wait.
    Wait {
        /// The wait.
        wait: Wait,
    },
    /// A hook.
    Hook {
        /// The hook.
        hook: Box<Hook>,
    },
    /// Hooks, in the order the World lists them.
    Hooks {
        /// The hooks.
        hooks: Vec<Hook>,
    },
    /// A hook token's owner.
    Token {
        /// The owner.
        owner: TokenOwner,
    },
    /// A hook's disposal.
    Disposal {
        /// The disposal.
        disposal: HookDisposal,
    },
    /// A committed hook resume.
    Resume {
        /// The resume.
        resume: HookResume,
    },
    /// A refused start hook admission.
    StartHookRejection {
        /// The refusal.
        rejection: StartHookRejection,
    },
    /// An event.
    Event {
        /// The event.
        event: Box<Event>,
    },
    /// Events, in log order.
    Events {
        /// The events.
        events: Vec<Event>,
    },
    /// A lock key's state.
    LockKey {
        /// The state.
        state: LockKeyState,
    },
    /// A lock call.
    LockCall {
        /// The call.
        call: LockCallRecord,
    },
    /// Lock calls, by correlation ID.
    LockCalls {
        /// The calls.
        calls: Vec<LockCallRecord>,
    },
    /// A rate limit key's state.
    RateKey {
        /// The state.
        state: RateKeyState,
    },
    /// The lock key a lock tick serves.
    LockTick {
        /// The tick.
        tick: LockTickRecord,
    },
}
}

/// A record write. Each replaces or deletes one record, except the purges.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum RulesWrite {
    /// Creates or replaces a run. A created run takes the World's tag.
    PutRun {
        /// The run's record.
        record: Box<RunRecord>,
    },
    /// Creates or replaces a step.
    PutStep {
        /// The step.
        step: Box<Step>,
    },
    /// Creates or replaces a wait.
    PutWait {
        /// The wait's correlation ID.
        correlation_id: String,
        /// The wait.
        wait: Wait,
    },
    /// Deletes every wait of a run.
    DeleteRunWaits {
        /// The run.
        run_id: RunId,
    },
    /// Creates or replaces a hook.
    PutHook {
        /// The hook.
        hook: Box<Hook>,
    },
    /// Deletes a hook.
    DeleteHook {
        /// The hook.
        hook_id: HookId,
    },
    /// Gives a token to an owner.
    PutToken {
        /// The token.
        token: String,
        /// The owner.
        owner: TokenOwner,
    },
    /// Releases a token.
    DeleteToken {
        /// The token.
        token: String,
    },
    /// Records a hook's disposal.
    PutDisposal {
        /// The hook.
        hook_id: HookId,
        /// The disposal.
        disposal: HookDisposal,
    },
    /// Records a committed hook resume.
    PutResume {
        /// The resumed hook's run.
        run_id: RunId,
        /// The resume's ID.
        resume_id: String,
        /// The resume.
        resume: HookResume,
    },
    /// Records a refused start hook admission.
    PutStartHookRejection {
        /// The refused run.
        run_id: RunId,
        /// The refusal.
        rejection: StartHookRejection,
    },
    /// Replaces a lock key's state.
    PutLockKey {
        /// The key.
        key: String,
        /// The tag the key is partitioned by, empty for none.
        tag: String,
        /// The state.
        state: LockKeyState,
    },
    /// Creates or replaces a lock call.
    PutLockCall {
        /// The call.
        call: LockCallRecord,
    },
    /// Replaces a rate limit key's state, in the World's tag.
    PutRateKey {
        /// The key.
        key: String,
        /// The state.
        state: RateKeyState,
    },
    /// Deletes a run's payloads under its retention: those of its steps,
    /// events and hooks, its streams' chunks, which end empty, and its
    /// snapshot. The run's own payloads go with the `putRun` before it,
    /// which also marks its data purged.
    PurgeRun {
        /// The run.
        run_id: RunId,
        /// Reports that the run's data was deleted before, so what its
        /// records hold now is not what it wrote: world-local saves no
        /// usage sizes from them.
        #[serde(default, skip_serializing_if = "is_false")]
        purged_before: bool,
    },
    /// Deletes what a step still running when its run's data was deleted
    /// wrote since: its step's output and error and its event's payload.
    PurgeStepWrite {
        /// The run.
        run_id: RunId,
        /// The step.
        step_id: StepId,
        /// The slot of the step's event.
        slot: u64,
    },
    /// Deletes a run and every record of it: its run record and log
    /// counts, its events, steps, waits, hooks, the tokens its hooks hold,
    /// its hooks' disposals and resumes, its start hook rejection and its
    /// lock calls, which are all closed, and the World's own records of it,
    /// such as its stream chunks, snapshot and queued messages. Lock and
    /// rate limit keys are not the run's and stay.
    DeleteRun {
        /// The run.
        run_id: RunId,
    },
    /// Records the lock key a lock tick the session named serves, which
    /// a `lockTick` read answers, for the deployment whose calls it wakes.
    /// Written once per ID; a later write of the same ID changes nothing.
    PutLockTick {
        /// The tick's ID.
        id: String,
        /// The lock key.
        key: String,
        /// The tag the key is partitioned by, empty for none.
        tag: String,
        /// The deployment the tick serves.
        deployment_id: String,
    },
}

/// A run with its log counts.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunRecord {
    /// The run.
    pub run: Run,
    /// The highest slot of the run's log.
    pub event_count: u64,
    /// The slots allocated to in-band writes, `run_created` included.
    pub seq_in_band: u64,
    /// Reports that the run's data was deleted (`purgeRun`): what its
    /// `expiredAt` deadline asked for is done.
    #[serde(default, skip_serializing_if = "is_false")]
    pub data_purged: bool,
}

/// The hook holding a token.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct TokenOwner {
    /// The hook.
    pub hook_id: HookId,
    /// The hook's run.
    pub run_id: RunId,
    /// When the token is released after its run ends, if it is kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_until: Option<Timestamp>,
}

/// A disposed hook. Disposal is permanent.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HookDisposal {
    /// The hook's run.
    pub run_id: RunId,
    /// The hook that took the token, when a forced claim disposed it. Only
    /// its run and hook IDs are kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force_claimed_by: Option<HookForceClaim>,
}

/// A committed hook resume.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HookResume {
    /// The resumed hook.
    pub hook_id: HookId,
    /// The slot of its `hook_received`.
    pub slot: u64,
    /// The hex SHA-256 of the resume's payload, when the writer gave one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_digest: Option<String>,
}

/// A refused start hook admission: every later attempt answers the same.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StartHookRejection {
    /// The start hook's token.
    pub token: String,
    /// The run that held the token.
    pub conflicting_run_id: RunId,
}

/// A lock key's open calls and counters.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockKeyState {
    /// The last fencing token the key handed out.
    #[serde(default)]
    pub last_token: u64,
    /// The last queue position the key handed out.
    #[serde(default)]
    pub last_seq: u64,
    /// The open calls, in the order they were added.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entries: Vec<LockEntry>,
}

/// An open call on a lock key.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockEntry {
    /// The call's run.
    pub run_id: RunId,
    /// The call.
    pub correlation_id: String,
    /// Where the call stands.
    pub status: LockEntryStatus,
    /// The concurrency it asked for.
    pub concurrency: u64,
    /// The lease it asked for, in milliseconds.
    pub lease_ttl_ms: u64,
    /// Where to wake its run when it is handed a slot.
    #[serde(default)]
    pub wake: LockWake,
    /// Its position in the queue, while queued.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    /// Its fencing token, once granted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fencing_token: Option<u64>,
    /// When it was granted, in epoch milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granted_at_ms: Option<i64>,
    /// When it took its slot, in epoch milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_at_ms: Option<i64>,
    /// When its lease runs out, in epoch milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_expires_at_ms: Option<i64>,
    /// When it asks again, in epoch milliseconds, while queued.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_at_ms: Option<i64>,
}

/// Where an open lock call stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum LockEntryStatus {
    /// Waiting for a slot.
    Queued,
    /// Handed a slot it has not claimed yet.
    Granted,
    /// Holding a slot.
    Held,
}

/// Where to wake a run handed a lock slot.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockWake {
    /// The run's deployment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployment_id: Option<String>,
    /// The run's workflow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_name: Option<String>,
}

/// A run's lock call: the key it is on, what it asked for and how it ended.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockCallRecord {
    /// The call's run.
    pub run_id: RunId,
    /// The call.
    pub correlation_id: String,
    /// The tag its key is partitioned by, empty for none.
    #[serde(default)]
    pub tag: String,
    /// The key.
    pub key: String,
    /// The concurrency it asked for.
    pub concurrency: u64,
    /// The lease it asked for, in milliseconds.
    pub lease_ttl_ms: u64,
    /// How it ended, once it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed: Option<LockCallClosed>,
}

/// How a lock call ended.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockCallClosed {
    /// Why it ended.
    pub reason: LockClosedReason,
    /// The fencing token it held, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fencing_token: Option<u64>,
    /// When it ended, in epoch milliseconds.
    pub closed_at_ms: i64,
}

/// Why a lock call ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum LockClosedReason {
    /// Its run released it.
    Released,
    /// Its lease ran out.
    Expired,
    /// Its run ended.
    Reclaimed,
    /// It was withdrawn.
    Withdrawn,
}

impl LockClosedReason {
    /// The reason as stored and as `lock_failed` names it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Released => "released",
            Self::Expired => "expired",
            Self::Reclaimed => "reclaimed",
            Self::Withdrawn => "withdrawn",
        }
    }

    /// Reads a stored reason.
    pub fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "released" => Self::Released,
            "expired" => Self::Expired,
            "reclaimed" => Self::Reclaimed,
            "withdrawn" => Self::Withdrawn,
            _ => return None,
        })
    }
}

/// The lock key a lock tick serves, as the World recorded it when it named
/// the tick.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LockTickRecord {
    /// The key.
    pub key: String,
    /// The tag the key is partitioned by, empty for none.
    #[serde(default)]
    pub tag: String,
}

/// A rate limit key's state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RateKeyState {
    /// The key's next free slot, its theoretical arrival time, in epoch
    /// microseconds.
    pub tat_us: i64,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(value: &u32) -> bool {
    *value == 0
}

/// Reads a number written as an integer or a float, as encoders that write
/// whole floats as integers send it.
fn number<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
    struct Number;

    impl serde::de::Visitor<'_> for Number {
        type Value = f64;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a number")
        }

        fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<f64, E> {
            Ok(v as f64)
        }

        fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<f64, E> {
            Ok(v as f64)
        }

        fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<f64, E> {
            Ok(v)
        }
    }

    deserializer.deserialize_any(Number)
}
