//! Orchestrator deliveries.
//!
//! An orchestrator delivery is the run's orchestrator. It reads the run and its
//! log, starts the run on its first orchestrator, and replays the workflow: it
//! activates the SDK with the jobs the log resolves, matches the commands the
//! workflow sends against the log's declarations, and, when the workflow
//! yields, records what it declared, queues its steps, or ends the run. Its
//! writes are in-band, fenced by the run's in-band count, so of two overlapping
//! orchestrators only one writes.

use crate::protocol::pure::Codec;
use crate::protocol::world::{RunsGetEncryptionKeyInput, RunsGetInput};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

pub(crate) mod attributes;
pub use attributes::check_changes as check_attribute_changes;
pub(crate) mod aborts;
mod ahead;
mod checkpoint;
mod children;
mod consumed;
mod engine;
mod first;
mod hooks;
mod inline;
mod latency;
mod linger;
pub(crate) mod locks;
mod replay;
mod sandbox;
mod timers;
pub(crate) mod warnings;

use crate::affinity::{self, Guard};
use crate::delivery::{
    Action, Appended, call_failed, delivery_prefix, delivery_workflow, devalue_text, iso_8601,
    retry, run_context, run_info, run_queue_input, wrap_payload,
};
use crate::envelope::{self, Encryption, Entropy, RunKeys};
use crate::error::{Cause, ERROR_DOCS, ErrorRecord};
use crate::protocol::client::{Pagination, ResolveData};
use crate::protocol::entities::Run;
use crate::protocol::event::{
    AttrSetData, Event, EventKind, LockCreatedData, LockReleasedData, NewEvent, RateCreatedData,
    RunCompletedData, RunCreatedData, RunFailedData, StepCreatedData, StepStartedData,
    WaitCompletedData, WaitCreatedData,
};
use crate::protocol::ids::{EventId, RunId, StepId, WaitId};
use crate::protocol::payload::{EncodedValue, Payload};
use crate::protocol::queue::{
    MAX_STEP_MESSAGE_INPUT_BYTES, QueueBatchInput, QueueBatchItem, QueueInput, QueueOptions,
    QueuePayload, RunInput, SPEC_VERSION_SUPPORTS_CBOR_QUEUE_TRANSPORT, StepDispatchInput,
    WorkflowInvokePayload, workflow_queue_name,
};
use crate::protocol::status::Status;
use crate::protocol::time::{Millis, Timestamp};
use crate::protocol::value::Value as JsonValue;
use crate::protocol::worker::{
    ABORT_TOKEN_PREFIX, CHILD_RUN_COMPLETION_TOKEN_PREFIX, Command, CommandReply, DeliveryOutcome,
    DeliveryStart, InlinePolicy, LogLevel, LogRecord, RepeatedSteps, ReplayResult, RunInfo,
    StepInvocation, StepOutcome,
};
use crate::protocol::world::{
    EventBatchResult, EventResult, EventsCreateBatchInput, EventsCreateInput, EventsCreateOptions,
    EventsListInput, Features, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use crate::seed::RunSeed;
use crate::state::{StateContext, Write as StateWrite};
use crate::step::step_retention;
use hooks::{HookOptions, HookWrites, PassHook};
use inline::InlineRun;
pub use inline::{
    DEFAULT_INLINE_STEP_DEADLINE_MARGIN, DEFAULT_MAX_INLINE_STEPS,
    DEFAULT_MAX_INLINE_STEPS_DURATION,
};
use timers::OpenWait;

/// How many replays a delivery makes after its replay diverged before it
/// fails the run with a corrupted event log, unless the host sets
/// [`Limits::replay_divergence_max_retries`], as the Workflow SDK's
/// `REPLAY_DIVERGENCE_MAX_RETRIES`.
///
/// [`Limits::replay_divergence_max_retries`]: crate::protocol::worker::Limits::replay_divergence_max_retries
pub const MAX_RECOVERY_REPLAYS: u32 = 3;
/// The most divergent event IDs a write reports, the newest kept, as the
/// Workflow SDK's `MAX_REPORTED_DIVERGENCE_EVENT_IDS`.
const MAX_REPORTED_DIVERGENCE_EVENT_IDS: usize = 8;
/// How long an orchestrator whose in-band write the World refused waits for its
/// message again: long enough for the orchestrator that wrote first to finish.
pub const FENCE_REFUSAL_REDELIVERY: Millis = Millis(1000);
/// How long a delivery may spend on everything but inline steps before it
/// gives up, unless the host sets a time between [`MIN_REPLAY_TIMEOUT`] and
/// [`MAX_REPLAY_TIMEOUT`].
pub const REPLAY_TIMEOUT: Millis = Millis(240_000);
/// The shortest replay budget a host may set.
pub const MIN_REPLAY_TIMEOUT: Millis = Millis(30_000);
/// The longest replay budget a host may set.
pub const MAX_REPLAY_TIMEOUT: Millis = Millis(780_000);
/// The deliveries of a message that may run out of replay budget before
/// its run fails, unless the host sets
/// [`Limits::replay_timeout_max_retries`].
///
/// [`Limits::replay_timeout_max_retries`]: crate::protocol::worker::Limits::replay_timeout_max_retries
pub const REPLAY_TIMEOUT_MAX_RETRIES: u32 = 3;
/// The first spec version whose runs this orchestrator runs: earlier runs
/// have the Workflow SDK's earlier orchestrator.
pub const SINGLE_ORCHESTRATOR_SPEC: u32 = 9;
/// The execution context key naming the workflow that started a run and
/// waits for it through its child-run completion hook.
const COMPLETION_PARENT_RUN_ID: &str = "completionParentRunId";

/// The SDK's advice to runs that outgrow their event ceiling.
const QUICKJS_SNAPSHOT_REMEDIATION: &str = "Run long-running workflows on the QuickJS VM with snapshotting by setting WORKFLOW_VM=quickjs in the environment that starts runs. Snapshotted QuickJS runs resume without replaying the full event log and are exempt from the default per-run event limit. Runs keep the VM they started with.";
/// The run error code of a failure the workflow's code or its World caused.
pub(super) const USER_ERROR: &str = "USER_ERROR";
/// The run error code of the SDK's own runtime errors.
pub(super) const RUNTIME_ERROR: &str = "RUNTIME_ERROR";
/// The World refused a write because another orchestrator wrote first.
pub(super) const IN_BAND_SUPERSEDED: &str = "in_band_superseded";
/// The World already holds the write, or the run ended.
pub(super) const ENTITY_CONFLICT: &str = "entity_conflict";
/// The run ended and passed its retention.
pub(super) const RUN_EXPIRED: &str = "run_expired";
/// The hook a write names does not exist.
const HOOK_NOT_FOUND: &str = "hook_not_found";
/// A queue's refusal of a message due further ahead than it reaches, which
/// no retry brings closer.
pub(super) const QUEUE_DELAY_UNSUPPORTED: &str = "queue_delay_unsupported";
/// The World refused a `run_started` because another delivery started the
/// run, which has not ended.
const RUN_ALREADY_STARTED: &str = "run_already_started";

/// The World refused a start hook candidate's token because another run
/// holds it.
const HOOK_CONFLICT: &str = "hook_conflict";

/// The World refused a start hook candidate for good.
const START_HOOK_ADMISSION_REJECTED: &str = "START_HOOK_ADMISSION_REJECTED";
/// The error code of a run whose orchestrator message passed the most
/// deliveries.
const MAX_DELIVERIES_EXCEEDED: &str = "MAX_DELIVERIES_EXCEEDED";

/// How long a read may take when the limits leave it unset, as the SDK's
/// `DEFAULT_ORCHESTRATOR_READ_TIMEOUT_MS`.
const READ_TIMEOUT: i64 = 5_000;

/// The attempts of a read of the log after other writers' events, as the
/// SDK's `ORCHESTRATOR_READ_ATTEMPTS`.
const READ_ATTEMPTS: u32 = 3;

/// The spec version of the events the SDK's spec 8 orchestrator writes, as
/// its `SPEC8_EVENT_SPEC_VERSION`.
const SPEC8_EVENT_SPEC_VERSION: u32 = 8;

/// The in-band count right after a run's creation.
const IN_BAND_COUNT_AT_RUN_CREATION: u64 = 1;
/// The most events one write of an orchestrator's declarations holds.
const MAX_BATCH_EVENTS: usize = 64;

/// Why an orchestrator writes nothing on a World without the in-band fence,
/// in the SDK's words.
const IN_BAND_FENCE_MISSING: &str = "Spec version 9 runs require the in-band writer fence (`capabilities.inBandFence`), which the configured World does not declare. A World that has not implemented the fence should declare `specVersion: mintedSpecVersion()`, which creates spec 8 runs. Once it returns `snapshot: { seq, seqInBand }` from `events.list` and refuses a stale in-band write with `InBandSupersededError` (412), it can declare `capabilities.inBandFence: true` and `specVersion: mintedSpecVersion(process.env, { inBandFence: true })`, which creates spec 9 runs by default (`WORKFLOW_SPEC_VERSION=8` opts out), or spec 10 runs once it also declares `capabilities.rateLimits` and passes `rateLimits: true`. See \"Building a World\" in the Workflow docs.";
/// The most bytes one write of an orchestrator's declarations holds, counting
/// [`BATCH_EVENT_ALLOWANCE`] for each event besides its payload.
const MAX_BATCH_BYTES: usize = 512 * 1024;
const BATCH_EVENT_ALLOWANCE: usize = 1024;
/// The most events a speculative creation batch holds, as the SDK's
/// `MAX_BATCH_EVENTS`.
const SPECULATIVE_BATCH_EVENTS: usize = 16;
/// The most values one `Random` command draws.
const MAX_RANDOM_DRAWS: u32 = 1 << 16;
/// The most step messages one `queue.queueBatch` carries.
const QUEUE_BATCH_SIZE: usize = 16;
/// How old a step's last send may be for an orchestrator to send its message
/// again: inside the day every World deduplicates a step's message key for.
const RESEND_MAX_AGE: i64 = 23 * 60 * 60 * 1000;

/// The machine of one orchestrator delivery.
pub(crate) struct OrchestratorDelivery {
    start: DeliveryStart,
    /// Whether the World writes events in batches: it has
    /// `events.createBatch`.
    create_batch: bool,
    /// The delivered message.
    message: WorkflowInvokePayload,
    entropy: Entropy,
    /// The codec the host compresses payloads with.
    codec: Codec,
    registered: bool,
    run: Option<Run>,
    keys: Option<RunKeys>,
    keys_read: bool,
    /// A payload of the log that failed to decrypt, which fails the run
    /// instead of the delivery being retried.
    unopened: std::cell::Cell<Option<envelope::EnvelopeError>>,
    /// The run's input as `runs.get` returned it with all its data, for a
    /// log that holds no creation.
    run_input: Option<Payload>,
    /// What the process remembers of the run's steps for the repeated-step
    /// warning, from its earlier deliveries and this one's counts.
    repeated: Option<RepeatedSteps>,
    /// What the process remembers of the run's orchestrator.
    remembered: consumed::Remembered,
    /// The attributes the delivery's span gains.
    attributes: BTreeMap<String, JsonValue>,
    log: Log,
    /// The run's in-band count as of the last read or write, which fences
    /// the orchestrator's writes.
    in_band: u64,
    /// The workflow the SDK holds, while it holds one.
    pass: Option<Pass>,
    /// The next activation replays the workflow from its start, whatever
    /// the SDK holds: the log was read again after a write the World held
    /// or reported incompletely.
    restart: bool,
    /// The events the delivery wrote.
    own: HashSet<EventId>,
    /// The divergences of the delivery's replays, oldest first.
    divergences: Vec<Divergence>,
    /// The divergences the delivery's first `events.create` after a replay
    /// got past them reports, as the Workflow SDK's
    /// `ReplayRecoveryReporter`, and whether a replay got past them.
    divergence_report: Option<(DivergenceReport, bool)>,
    /// The most deliveries of the message, when this delivery is past them:
    /// it only fails the run.
    past_max_deliveries: Option<u32>,
    /// How long the delivery lingered, by what for.
    linger_times: Option<crate::protocol::worker::LingerTimes>,
    /// The records the delivery reports for the host to log.
    logs: Vec<crate::protocol::worker::LogRecord>,
    /// Why the delivery ended early or restarted in place, as the SDK's
    /// exit reasons.
    exit: Option<String>,
    /// Whether the delivery hands its run to the next delivery.
    handoff: bool,
    /// The passes over the log the delivery began, as the SDK's
    /// `loopIteration`.
    passes: u32,
    /// The inline attempts the delivery started, as the SDK's QuickJS
    /// orchestrator counts `inlineStepsExecuted`.
    inline_started: u32,
    /// The attempt of the read of the log the delivery makes after other
    /// writers' events, under a deadline, while it is in flight.
    read_attempt: Option<u32>,
    /// The deadline of the read the delivery just asked for, until the
    /// delivery arms it.
    read_deadline: Option<Millis>,
    /// The last `consumedThrough` mark a write carried: marks never
    /// decrease.
    consumed_through: u64,
    /// The events the workflow the host holds on a sandboxed engine took,
    /// in order; `None` when it holds none.
    sandbox_fed: Option<Vec<EventId>>,
    /// The delivery booted the run's workflow on its sandboxed engine.
    sandbox_booted: bool,
    /// The checkpoints of the run's workflow on its sandboxed engine.
    checkpoint: checkpoint::Checkpoints,
    /// The mark of the write in flight, whose answer must echo it.
    mark_sent: Option<u64>,
    /// The World answered a marked write without its mark, as the SDK's
    /// `disableRunAheadLiveOrderFor` records: no write carries one after.
    live_order_disabled: bool,
    /// The World recorded an outcome written ahead at a time other than
    /// the `occurredAt` it was sent, as the SDK's `disableRunAheadFor`.
    run_ahead_disabled: bool,
    /// The delivery restarted in place after its `run_started` conflicted
    /// with an earlier start, as the SDK's `startConflictRestarted`.
    start_conflict_restarted: bool,
    /// The times the delivery restarted in place after its run-ahead
    /// stopped, as the SDK's `runAheadRestarts`: it runs ahead no more
    /// after one.
    run_ahead_restarts: u32,
    /// The hook resume whose wake this delivery is, until a step reports
    /// its time to resume or carries it on.
    resume: Option<crate::resume::Tracking>,
    /// The hook resume an inline batch took, with the batch's attempts that
    /// have yet to report it.
    batch_resume: Option<(crate::resume::Tracking, Vec<StepId>)>,
    /// The steps whose messages the delivery queued.
    queued: HashSet<String>,
    /// The waits whose timers the delivery queued.
    armed: HashSet<String>,
    /// The chains whose waits the delivery completed, by creator message.
    completed_chains: HashSet<String>,
    /// The waits the message asks to complete before they are due, until
    /// the delivery completes them.
    wake_up: HashSet<String>,
    /// The inline steps whose attempts the delivery ran or queued.
    ran_inline: HashSet<String>,
    /// The state context of inline steps a delivery runs without a pass.
    loose_state: std::cell::RefCell<StateContext>,
    /// The inline attempts the delivery runs next, in order.
    inline_queue: VecDeque<InlineRun>,
    /// The inline attempts whose start is written, which the host starts
    /// next.
    starting: Vec<InlineRun>,
    /// The run-ahead stopped on the answer of the write that started the
    /// attempts in `starting`: as the SDK's stop rejects that write, they
    /// don't run, and the fresh load finds them open.
    drop_starting: bool,
    /// The inline attempts the host runs.
    running: Vec<InlineRun>,
    /// How many inline attempts returned that the delivery has not taken
    /// yet: the host reported them while a write was in flight.
    pub(crate) returned_waiting: usize,
    /// The inline attempts that returned, whose outcomes the delivery writes
    /// before it replays.
    outcomes: VecDeque<(InlineRun, StepOutcome)>,
    /// The outcomes the workflow took before they were written, which the
    /// delivery's next write carries first (see `ahead`).
    ahead: Vec<ahead::Ahead>,
    /// How the write in flight carries `ahead`, when it does.
    ahead_sent: Option<ahead::Carried>,
    /// The call `ahead`'s outcomes, written alone, go before.
    after_ahead: Option<WorldCall>,
    /// The provisional IDs of outcomes the workflow took ahead of their
    /// write, with the IDs the World gave them.
    ahead_ids: Vec<(EventId, EventId)>,
    /// How the delivery ends once its running inline attempts have returned
    /// and their outcomes are written, while it drains them.
    draining: Option<DeliveryOutcome>,
    /// The most events the World lets the run record, as it last said.
    world_max_events: Option<u32>,
    /// The log read stopped at the run's event ceiling.
    stopped_at_limit: bool,
    /// The pass wrote attributes, or failed steps whose arguments didn't
    /// serialize, so the delivery replays again for the workflow to take
    /// them.
    wrote_attributes: bool,
    /// The World held a write the log lacks, so the next pass reads the
    /// log again.
    reload_log: bool,
    /// A write reported other writers' events, from the slots it skipped,
    /// since the last replay began. The workflow has not seen them, so the
    /// delivery replays again before it waits or ends, as the SDK wakes on
    /// any event that isn't its own.
    unseen_events: bool,
    /// Time charged to the replay budget so far, and since when it is being
    /// charged; `None` while an inline step runs.
    budget_spent: i64,
    budget_since: Option<Timestamp>,
    /// Whether each event of the batch last written is an `attr_set`.
    batch_attributes: Vec<bool>,
    /// The steps whose `step_started` each event of the batch in flight
    /// writes, by the event's position.
    batch_starts: Vec<Option<String>>,
    /// Whether the batch in flight went out as one `events.create`: a lone
    /// event, which the SDK never sends as a batch of one, or any batch on
    /// a World without batches.
    batch_single: bool,
    /// Why the World refused the `step_started` of a step, by step, for
    /// the warning about a body that ran ahead of it.
    start_refusals: HashMap<String, String>,
    /// The notice for the parent of the run this delivery ended.
    parent_notice: Option<crate::aside::ParentNotice>,
    /// The waiting lock calls this delivery asked for their slot, and when
    /// the World said each asks again; `None` when only a wake asks.
    lock_not_before: HashMap<String, Option<Timestamp>>,
    /// The waiting lock calls one of this run's own writes handed a slot.
    own_handoffs: HashSet<String>,
    /// The wakes owed to other runs this delivery handed lock slots to.
    lock_wakes: Vec<QueueInput>,
    /// The ticks the World named, to arm on the lock tick queue, at their
    /// grid points.
    lock_tick_arms: Vec<crate::protocol::world::LockTickRef>,
    /// The claims made again of the rate limit slot being claimed, which
    /// the World found too early.
    rate_retries: usize,
    /// Whether the delivery's first read of the log held nothing but the
    /// run's creation and start and attribute writes, once read.
    started_clean: Option<bool>,
    /// When the answer to the `run_started` the delivery wrote arrived.
    run_started_at: Option<Timestamp>,
    /// When the replay of the current pass began, and whether it resumed
    /// the workflow the SDK held rather than replaying it from its start.
    replay_began: Timestamp,
    replay_retained: bool,
    /// What the first inline step of the pass's batch measures.
    batch_tracking: Option<latency::Tracking>,
    /// On a sandboxed engine, how long the replay that declared the pass's
    /// steps ran and whether it created hooks, for the batch's tracking,
    /// decided once the pass's other writes are in the log.
    sandbox_batch: Option<(i64, bool)>,
    /// The delivery takes the SDK's turbo path: it started the run without
    /// reading it, as the first delivery of the run's first message.
    turbo: bool,
    /// The delivery took the turbo path when it began, whatever it did
    /// after.
    turbo_taken: bool,
    /// The age of a first message too old for the turbo path.
    turbo_skipped_message_age_ms: Option<u64>,
    /// Turbo still starts new inline steps' bodies while their creation is
    /// written; it stops for the rest of the delivery once the workflow
    /// holds anything but steps and attribute writes.
    turbo_optimistic: bool,
    /// The inline steps whose bodies run while the batch holding their
    /// start is unanswered, until it commits them.
    unconfirmed: HashSet<String>,
    /// What the host logs: the attempts whose outcome was dropped.
    state: State,
}

enum State {
    /// Waiting for `runs.get`.
    ReadRun,
    /// Waiting for a page of the log, and on the first page of the
    /// delivery for the run's key.
    ReadLog { first: bool, key: bool },
    /// Waiting for a page of the log after the cursor of the log in hand,
    /// with the events of the pages before it, as the SDK's `loadAfter`
    /// reads the log's tail.
    ReadAfter { events: Vec<Event> },
    /// Waiting for `run_started`.
    StartRun,
    /// Waiting for the `run_started` that creates a run whose `run_created`
    /// never landed.
    ResilientStart,
    /// Waiting for the `run_started` of the first delivery of the run's
    /// first message, written without reading the run, and for the run's
    /// key.
    FirstStart,
    /// Waiting for the last event of the log, which tells whether the
    /// delivery has anything to do.
    ReadTail,
    /// Waiting for the next hop of a wait's timer to queue.
    Hop,
    /// Waiting for the timers of the chains of the waits `due`, which
    /// complete next.
    ArmChains { due: Vec<OpenWait> },
    /// Waiting for the completion or claim of `current`; `rest` follow it,
    /// then the replay.
    CompleteWaits {
        current: Box<OpenWait>,
        rest: Vec<OpenWait>,
    },
    /// Waiting for the timer of a claim the World found too early; `rest`
    /// follow it.
    RearmClaim { rest: Vec<OpenWait> },
    /// Waiting for a rate limit, lock or attribute write of a pass.
    WriteCalls(Box<locks::CallWrites>),
    /// Waiting for the run, after the World refused a release as not held.
    ReleaseRefused {
        writes: Box<locks::CallWrites>,
        error: Box<WorldError>,
    },
    /// Waiting for the wakes of runs this delivery handed lock slots to,
    /// then ending with `outcome`.
    LockWakes {
        outcome: DeliveryOutcome,
        /// How many of the sends are wakes; the rest arm lock ticks.
        wakes: usize,
    },
    /// Waiting for the workflow to yield.
    Replaying,
    /// Waiting for the run's stored checkpoint to load.
    LoadCheckpoint,
    /// Waiting for the events before a restored checkpoint of the
    /// operations the workflow holds open, which `result` reported.
    Hydrate(Box<checkpoint::Hydrating>),
    /// Waiting for the `hook_received` of a resume carried on the message.
    ResumeHook,
    /// Waiting for a hook write.
    WriteHooks(Box<HookWrites>),
    /// Waiting for the wakes of runs whose tokens a forced claim took.
    WakeVictims(Box<HookWrites>),
    /// Waiting for a write of the record of an abort.
    WriteAborts(Box<HookWrites>),
    /// Waiting for the timer queued before the declarations, `chunks`.
    ArmBeforeDeclare { chunks: Vec<Vec<NewEvent>> },
    /// Waiting for a write of the declarations; `rest` follow it.
    Declare { rest: Vec<Vec<NewEvent>> },
    /// Waiting for the step messages to queue.
    QueueSteps,
    /// Waiting for an inline attempt's `step_started`.
    StartInline(Box<InlineRun>),
    /// Waiting for the timers queued before the delivery waits on its
    /// inline attempts.
    ArmBeforeAwait,
    /// Waiting for an inline attempt the host runs to return, or, short of
    /// that, for `until` or the run's log to grow.
    AwaitingInline { until: Option<Timestamp> },
    /// Waiting for an inline attempt's outcome; `handoff` is the step's
    /// message to its next attempt, when it retries.
    InlineOutcome { handoff: Option<Box<QueueInput>> },
    /// Waiting for the message that hands a retried inline step to step
    /// deliveries.
    HandOff,
    /// Waiting for the timers queued as the delivery ends.
    ArmTimers,
    /// Waiting for the timers queued as the delivery hands its run to the
    /// next delivery.
    HandOffTimers,
    /// Waiting for the timers queued before the delivery waits for a rate
    /// limit slot until `until`.
    ArmBeforeWait { until: Timestamp },
    /// Waiting in the delivery for a rate limit slot.
    Waiting { until: Timestamp },
    /// Waiting for the timers queued before the delivery lingers.
    ArmBeforeLinger(linger::Linger),
    /// Lingering with nothing left to run.
    Lingering(linger::Linger),
    /// Waiting before claiming again the slot of `wait`, which the World
    /// found too early; `rest` follow it.
    RateRetry {
        wait: Box<OpenWait>,
        rest: Vec<OpenWait>,
    },
    /// Waiting for a write of the steps the workflow never awaited; `rest`
    /// follow it, then the run's end.
    RecordUnawaited {
        rest: Vec<Vec<NewEvent>>,
        end: Box<NewEvent>,
    },
    /// Waiting for the message handed to the orchestrator of the run's
    /// spec version.
    HandOn,
    /// Waiting for the message re-routed to the run's deployment.
    Reroute,
    /// Waiting for the run with all its data, for the input of a log that
    /// holds no creation.
    ReadInput,
    /// Waiting for the run's `DEPLOYMENT_MISMATCH` failure.
    Mismatch,
    /// Waiting for the run's `MAX_DELIVERIES_EXCEEDED` failure.
    MaxDeliveries,
    /// Waiting for the run whose `MAX_DELIVERIES_EXCEEDED` failure was
    /// answered without it, for its parent.
    MaxDeliveriesRun,
    /// Waiting for the key of a run of an earlier spec version whose
    /// message is past the most deliveries, then fail it with
    /// `spec_version`'s payloads.
    EarlierSpecKey { spec_version: u32 },
    /// Waiting for the out-of-band `MAX_DELIVERIES_EXCEEDED` failure of a
    /// run of an earlier spec version.
    EarlierSpecMaxDeliveries,
    /// Waiting for the out-of-band failure of a run whose setup threw,
    /// such as one on an engine the host doesn't run.
    SetupFailed,
    /// Waiting for the run, read again after the World refused a write
    /// because the run may have ended under the delivery; `error` is the
    /// refusal.
    RunEnded { error: Box<WorldError> },
    /// Waiting for the run's end.
    End,
}

/// The workflow the SDK holds, from the replay that started it through the
/// activations that resumed it: what it reached and what it declared that
/// the log does not hold yet.
struct Pass {
    seed: RunSeed,
    /// The ULIDs of the declarations the replay has reached.
    reached: HashSet<String>,
    /// The steps the replay declared that the log does not hold, in order.
    steps: Vec<PendingStep>,
    /// The waits the replay declared that the log does not hold, in order.
    waits: Vec<(WaitId, Timestamp)>,
    /// The hooks the replay reached, in order.
    hooks: Vec<PassHook>,
    /// The attribute writes the replay made that the log does not hold, in
    /// order.
    attributes: Vec<(String, AttrSetData)>,
    /// The rate limit calls the replay made that the log does not hold.
    rates: Vec<(String, RateCreatedData)>,
    /// The lock calls the replay made that the log does not hold.
    locks: Vec<(String, LockCreatedData)>,
    /// The releases the replay made that the log does not hold.
    releases: Vec<(String, LockReleasedData)>,
    /// A hook of the replay opened the run's start hook.
    start_hook_bound: bool,
    divergence: Option<Divergence>,
    /// The events whose jobs the workflow took, in the order it took them.
    taken: Vec<EventId>,
    /// The events of the log the workflow's replies and jobs account for:
    /// those the log held when it last took jobs.
    seen: HashSet<EventId>,
    /// The log's events whose jobs the activation has yet to hand over, in
    /// order, and the replay clock: the time of the last job handed over.
    queued: VecDeque<usize>,
    clock: Timestamp,
    /// The log holds the workflow's child-run completion hook, so an
    /// activation ends before each job the waits for runs may own.
    serial: bool,
    /// The waits for runs.
    children: children::Children,
    /// The abort controllers whose abort the workflow was handed.
    aborted: HashSet<String>,
    /// The state the replay read and wrote: the versions of the step
    /// outputs it took, and the strings of the run's input and the hook
    /// payloads it took.
    state: std::cell::RefCell<StateContext>,
}

struct PendingStep {
    id: StepId,
    name: String,
    input: EncodedValue,
    inline: InlinePolicy,
    /// The error the step's arguments failed to serialize with.
    input_error: Option<EncodedValue>,
}

/// The replay divergences a write reports.
#[derive(Clone)]
struct DivergenceReport {
    count: u32,
    event_ids: Vec<EventId>,
}

#[derive(Clone)]
struct Divergence {
    event_id: EventId,
    message: String,
}

/// The run's log as the delivery holds it.
#[derive(Default)]
struct Log {
    events: Vec<Event>,
    /// The index of each declaration, by the ULID of its correlation ID.
    declarations: HashMap<String, usize>,
    /// The log positions before the first event the delivery read after a
    /// checkpoint's cursor, which it doesn't hold; 0 for a whole log.
    restored: u64,
    /// The events before those positions the delivery read by their
    /// correlation, which start `events`.
    hydrated: usize,
    /// The cursor the delivery reads the log after: a checkpoint's.
    base: Option<String>,
    /// The cursor after the delivery's last page of the log, and the log
    /// positions it covers.
    cursor: Option<String>,
    through: u64,
    /// The fence the first page of the delivery's last read carried.
    fence: Option<crate::protocol::world::EventLogSnapshot>,
}

impl OrchestratorDelivery {
    /// The state context: the pass's, else the one inline steps run without
    /// a pass share.
    fn state(&self) -> &std::cell::RefCell<StateContext> {
        self.pass
            .as_ref()
            .map_or(&self.loose_state, |pass| &pass.state)
    }

    /// A new state context, which hands the host the identity of the
    /// objects it rebuilds when the host asks for it.
    fn state_context(&self) -> StateContext {
        let mut context = StateContext::new();
        context.set_marks_identity(self.start.frozen_identity);
        context
    }

    /// Reads an opened step output with the state context, which registers
    /// the versions it holds: the value without its records.
    fn read_output(&self, value: EncodedValue) -> Result<EncodedValue, String> {
        let Some(text) = value.devalue() else {
            return Ok(value);
        };
        match self.state().borrow_mut().read(text, false) {
            Ok(Some(plain)) => Ok(EncodedValue::from_devalue(plain.as_bytes())),
            Ok(None) => Ok(value),
            Err(error) => Err(error.to_string()),
        }
    }

    /// Registers an opened hook payload or run input as a source of strings
    /// later state may refer to.
    fn add_source(&self, id: &str, value: &EncodedValue) {
        if let Some(text) = value.devalue() {
            // A payload the core cannot read holds no string state refers to.
            let _ = self.state().borrow_mut().add_source(id, text);
        }
    }

    /// Starts the machine for `start`'s message, `message`, which has no
    /// step ID.
    pub(crate) fn start(
        start: DeliveryStart,
        message: WorkflowInvokePayload,
    ) -> Result<(Self, Action), String> {
        let seed: [u8; 32] = start.entropy.as_bytes().try_into().map_err(|_| {
            format!(
                "the host's entropy is {} bytes, not 32",
                start.entropy.0.len()
            )
        })?;
        let registered = start
            .registry
            .workflows
            .iter()
            .any(|name| name == delivery_workflow(&start));
        let mut machine = OrchestratorDelivery {
            create_batch: Features::from_methods(&start.methods).create_batch,
            entropy: Entropy::new(seed),
            codec: start.codec,
            registered,
            run: None,
            keys: None,
            keys_read: false,
            unopened: std::cell::Cell::new(None),
            run_input: None,
            repeated: start.memory.repeated_steps.clone(),
            remembered: consumed::Remembered::new(&start.memory, &start.meta),
            attributes: BTreeMap::new(),
            log: Log::default(),
            in_band: 0,
            pass: None,
            restart: false,
            own: HashSet::new(),
            divergences: Vec::new(),
            divergence_report: None,
            past_max_deliveries: None,
            linger_times: None,
            logs: Vec::new(),
            exit: None,
            handoff: false,
            passes: 0,
            inline_started: 0,
            read_attempt: None,
            read_deadline: None,
            consumed_through: 0,
            sandbox_fed: None,
            sandbox_booted: false,
            checkpoint: checkpoint::Checkpoints::default(),
            mark_sent: None,
            live_order_disabled: false,
            run_ahead_disabled: false,
            start_conflict_restarted: false,
            run_ahead_restarts: 0,
            resume: crate::resume::Tracking::from_message(
                message.hook_resume_timing.as_ref(),
                crate::resume::StepExecution::Inline,
                Some(start.now),
            ),
            batch_resume: None,
            queued: HashSet::new(),
            armed: HashSet::new(),
            completed_chains: HashSet::new(),
            wake_up: message.complete_waits.iter().cloned().collect(),
            ran_inline: HashSet::new(),
            loose_state: std::cell::RefCell::new({
                let mut context = StateContext::new();
                context.set_marks_identity(start.frozen_identity);
                context
            }),
            inline_queue: VecDeque::new(),
            starting: Vec::new(),
            drop_starting: false,
            returned_waiting: 0,
            running: Vec::new(),
            outcomes: VecDeque::new(),
            ahead: Vec::new(),
            ahead_sent: None,
            after_ahead: None,
            ahead_ids: Vec::new(),
            draining: None,
            world_max_events: None,
            stopped_at_limit: false,
            wrote_attributes: false,
            reload_log: false,
            unseen_events: false,
            budget_spent: 0,
            budget_since: Some(start.now),
            batch_attributes: Vec::new(),
            batch_starts: Vec::new(),
            batch_single: false,
            start_refusals: HashMap::new(),
            parent_notice: None,
            lock_not_before: HashMap::new(),
            own_handoffs: HashSet::new(),
            lock_wakes: Vec::new(),
            lock_tick_arms: Vec::new(),
            rate_retries: 0,
            started_clean: None,
            run_started_at: None,
            replay_began: start.now,
            replay_retained: false,
            batch_tracking: None,
            sandbox_batch: None,
            turbo: false,
            turbo_taken: false,
            turbo_skipped_message_age_ms: None,
            turbo_optimistic: false,
            unconfirmed: HashSet::new(),
            state: State::ReadRun,
            start,
            message,
        };
        // As the SDK does before anything else, a message delivered more
        // times than the limit fails the run.
        let max = crate::step::max_deliveries(&machine.start.limits);
        if machine.start.meta.attempt > max {
            let attempt = machine.start.meta.attempt;
            let record = machine.run_log(
                LogLevel::Error,
                &format!("Workflow handler exceeded max deliveries ({attempt}/{max})"),
                vec![
                    ("attempt", attempt.into()),
                    ("errorCode", MAX_DELIVERIES_EXCEEDED.into()),
                    ("errorAttribution", "sdk".into()),
                ],
            );
            machine.log(record);
            machine.past_max_deliveries = Some(max);
            // The spec the message is stamped with, as the SDK's
            // `resolveRunSpec` takes it; unstamped, the run's.
            let message = &machine.message;
            let stamped = [
                message.run_input.as_ref().map(|input| input.spec_version),
                message
                    .run_context
                    .as_ref()
                    .map(|context| context.spec_version),
                Some(message.run_spec_version),
            ]
            .into_iter()
            .flatten()
            .find(|spec| *spec != 0);
            let action = match stamped {
                Some(spec) if spec < SINGLE_ORCHESTRATOR_SPEC => {
                    machine.read_earlier_spec_key(spec)
                }
                // As the SDK's `writeMaxDeliveriesFailure`, a run of this
                // spec is failed from its log and key alone.
                Some(_) => machine.read_max_deliveries_log(),
                None => machine.read_run(),
            };
            return Ok((machine, action));
        }
        if let Some(action) = timers::continue_hop(&mut machine) {
            return Ok((machine, action));
        }
        let now = machine.start.now;
        let action = match machine.check_noop() {
            Some(action) => action,
            None => machine.begin(now),
        };
        Ok((machine, action))
    }

    /// Begins the delivery's work: starts the run on the turbo path, or
    /// reads it.
    fn begin(&mut self, now: Timestamp) -> Action {
        match self.start_first(now) {
            Some(action) => action,
            None => self.read_run(),
        }
    }

    /// Returns the run, once the delivery has read or been told it.
    /// The run the delivery runs.
    pub(crate) fn workflow_name(&self) -> &str {
        match &self.run {
            Some(run) => &run.workflow_name,
            None => delivery_workflow(&self.start),
        }
    }

    pub(crate) fn run_id(&self) -> &RunId {
        &self.message.run_id
    }

    /// Continues in place from a fresh read after the run's `run_started`
    /// conflicted with an earlier start, as the SDK's exit
    /// `start-conflict-restart`. As the SDK's `restartAfterStartConflict`,
    /// a delivery restarts so once: a later conflict fails the delivery, to
    /// be delivered again, as the SDK throws the conflict.
    pub(super) fn restart_after_start_conflict(&mut self, error: &WorldError) -> Action {
        if self.start_conflict_restarted {
            return crate::delivery::retry_call("events.create", error);
        }
        self.start_conflict_restarted = true;
        self.forget_consumed();
        let mut attributes = vec![
            ("workflowRunId", self.message.run_id.0.clone().into()),
            ("turbo", self.turbo.into()),
        ];
        if error.sentinel == RUN_ALREADY_STARTED {
            attributes.push(("code", "RUN_ALREADY_STARTED".into()));
        }
        attributes.push(("deliveryCount", self.start.meta.delivery_count.into()));
        if let Some(id) = &self.start.meta.request_id {
            attributes.push(("requestId", id.clone().into()));
        }
        self.info(
            "run_started conflicted with an earlier start of the run; continuing in place from a full load",
            attributes,
        );
        self.exit = Some("start-conflict-restart".into());
        self.read_run()
    }

    /// Ends a delivery whose in-band write the fence refused with a counted
    /// redelivery of its message, as the SDK's exit `superseded`.
    pub(super) fn superseded(&mut self) -> Action {
        self.exit = Some("superseded".into());
        self.forget_consumed();
        self.handoff = false;
        Action::Done(DeliveryOutcome::Redeliver {
            after: FENCE_REFUSAL_REDELIVERY,
        })
    }

    pub(crate) fn run_read(&self) -> Option<&Run> {
        self.run.as_ref()
    }

    /// Takes the notice for the parent of the run this delivery ended.
    pub(crate) fn take_parent_notice(&mut self) -> Option<crate::aside::ParentNotice> {
        self.parent_notice.take()
    }

    /// Takes the results of the effects the machine asked for, in order.
    pub(crate) fn on_effects(
        &mut self,
        now: Timestamp,
        mut results: Vec<Result<WorldResult, WorldError>>,
    ) -> Action {
        if let Some(sent) = self.mark_sent.take() {
            self.check_consumed_through(sent, &results);
        }
        if let Some(carried) = self.ahead_sent.take() {
            let first = (!results.is_empty()).then(|| results.remove(0));
            match self.take_ahead(now, carried, first) {
                Err(action) => return action,
                Ok(Some(rest)) => results.insert(0, rest),
                Ok(None) => return Action::Effects(vec![self.call_after_ahead()]),
            }
        }
        let mut results = results.into_iter();
        match std::mem::replace(&mut self.state, State::ReadRun) {
            State::ReadRun => match results.next() {
                Some(Ok(WorldResult::Run(run))) => self.run_found(*run),
                Some(Err(error)) if self.past_max_deliveries.is_some() => {
                    self.max_deliveries_unwritten("runs.get", &error)
                }
                // Resilient start: the run's first message carries what the
                // World needs to create the run from its run_started.
                _ if self.message.run_input.is_some() => self.start_resilient(now),
                Some(Err(error)) => crate::delivery::retry_call("runs.get", &error),
                _ => retry("runs.get returned no run"),
            },
            State::ReadLog { first, key } => {
                let page = match results.next() {
                    Some(Ok(WorldResult::Events(page))) => page,
                    Some(Err(error)) if self.past_max_deliveries.is_some() => {
                        return self.max_deliveries_unwritten("events.list", &error);
                    }
                    // Any page of a checkpoint's tail, as the SDK's
                    // `loadSnapshotTail` fails whole on any page.
                    Some(Err(error))
                        if (first && self.log.base.is_some()) || self.checkpoint.tail.is_some() =>
                    {
                        return self.tail_refused(&error);
                    }
                    Some(Err(error)) => return crate::delivery::retry_call("events.list", &error),
                    _ => return retry("events.list returned no events"),
                };
                if key {
                    match results.next() {
                        Some(Ok(WorldResult::EncryptionKey(key))) => {
                            if let Err(message) = self.take_key(key) {
                                return retry(message);
                            }
                        }
                        Some(Err(error)) => {
                            return crate::delivery::retry_call("runs.getEncryptionKey", &error);
                        }
                        _ => return retry("runs.getEncryptionKey returned no key"),
                    }
                }
                if first {
                    self.log.fence = page.snapshot;
                }
                if first && let Some(snapshot) = page.snapshot {
                    self.in_band = snapshot.seq_in_band;
                }
                if first {
                    self.stopped_at_limit = false;
                }
                if page.max_events.is_some() {
                    self.world_max_events = page.max_events;
                }
                for event in page.data {
                    self.log.push(event);
                }
                if page.cursor.is_some() {
                    self.log.cursor = page.cursor.clone();
                    self.log.through = self.log.positions();
                }
                // A run past its ceiling fails on what the read holds,
                // without reading the rest of its log.
                let at_limit = self
                    .event_limit()
                    .is_some_and(|limit| self.workflow_events() >= limit as usize);
                let next = page.cursor.filter(|_| page.has_more);
                if next.is_some() && at_limit {
                    self.stopped_at_limit = true;
                } else if let Some(cursor) = next {
                    self.state = State::ReadLog {
                        first: false,
                        key: false,
                    };
                    return Action::Effects(vec![self.list_events(Some(cursor))]);
                }
                self.read_attempt = None;
                if let Some(max) = self.past_max_deliveries {
                    return self.fail_max_deliveries(now, max);
                }
                if let Some(action) = self.tail_read() {
                    return action;
                }
                let reroute = self.queue_input(
                    &self.run().workflow_name,
                    WorkflowInvokePayload {
                        run_id: self.message.run_id.clone(),
                        hook_input: self.message.hook_input.clone(),
                        hook_resume_timing: self.message.hook_resume_timing.clone(),
                        ..Default::default()
                    },
                    QueueOptions::default(),
                );
                match affinity::guard(&self.start, self.run(), reroute) {
                    Guard::Continue => {}
                    Guard::Reroute(message) => {
                        self.state = State::Reroute;
                        return Action::Effects(vec![WorldCall::Queue(message)]);
                    }
                    Guard::Fail(error) => return self.fail_mismatch(now, error),
                }
                if self.stopped_at_limit {
                    return self.fail_max_events();
                }
                if self.started_clean.is_none() {
                    self.started_clean = Some(self.log.restored == 0 && self.log.started_clean());
                }
                if self.run().status == Status::Pending {
                    let event = self.run_started(now);
                    self.state = State::StartRun;
                    return Action::Effects(vec![self.create_event(event)]);
                }
                self.note_replayed_first();
                self.resume_hook(now)
            }
            State::ReadTail => self.tail_checked(now, results.next()),
            State::ReadAfter { events } => self.read_after_page(now, events, results.next()),
            State::StartRun => match results.next() {
                // Another delivery started the run: continue from a fresh
                // read.
                Some(Err(error)) if error.sentinel == RUN_ALREADY_STARTED => {
                    self.restart_after_start_conflict(&error)
                }
                Some(Err(error)) if self.start_hook_refused(&error) => {
                    self.ack_refused_start_hook(&error)
                }
                Some(Err(error)) if run_ended(&error) => Action::Done(DeliveryOutcome::Ack),
                Some(Err(error)) if error.sentinel == IN_BAND_SUPERSEDED => self.superseded(),
                Some(Err(error)) => crate::delivery::retry_call("events.create", &error),
                Some(Ok(WorldResult::Event(mut result))) => {
                    // As the SDK does, the run the World answers with
                    // replaces the one read, so its start time is known.
                    if let Some(run) = result.run.take() {
                        self.run = Some(run);
                    }
                    self.merge(*result);
                    self.run_started_at = Some(now);
                    self.resume_hook(now)
                }
                result => match self.written(now, result) {
                    Ok(()) => {
                        self.run_started_at = Some(now);
                        self.resume_hook(now)
                    }
                    Err(action) => action,
                },
            },
            // The run exists now. As the SDK does, the run the World answers
            // with is the run read, and the delivery reads its key and log
            // as any delivery does; a World that answers without the run
            // has it read.
            State::FirstStart => {
                let started = results.next();
                self.first_started(now, started, results.next())
            }
            State::ResilientStart => match results.next() {
                Some(Ok(WorldResult::Event(result))) if result.run.is_some() => {
                    self.run_started_at = Some(now);
                    let run = result.run.expect("the answer holds the run");
                    self.run_found(run)
                }
                Some(Ok(_)) => {
                    self.run_started_at = Some(now);
                    self.read_run()
                }
                Some(Err(error)) if error.sentinel == RUN_ALREADY_STARTED => {
                    self.restart_after_start_conflict(&error)
                }
                Some(Err(error)) if self.start_hook_refused(&error) => {
                    self.ack_refused_start_hook(&error)
                }
                Some(Err(error)) if run_ended(&error) => Action::Done(DeliveryOutcome::Ack),
                Some(Err(error)) if error.sentinel == IN_BAND_SUPERSEDED => self.superseded(),
                Some(Err(error)) => crate::delivery::retry_call("events.create", &error),
                None => retry("events.create returned no event"),
            },
            State::ResumeHook => self.hook_resumed(now, results.next()),
            State::Hop => match self.queued(now, results) {
                Ok(()) => Action::Done(DeliveryOutcome::Ack),
                Err(action) => action,
            },
            State::ArmTimers => match self.queued(now, results) {
                Ok(()) => {
                    self.suspended_cleanly();
                    Action::Done(DeliveryOutcome::Ack)
                }
                Err(action) => action,
            },
            State::HandOffTimers => match self.queued(now, results) {
                Ok(()) => Action::Done(timers::HANDOFF),
                Err(action) => action,
            },
            State::ArmBeforeWait { until } => match self.queued(now, results) {
                Ok(()) => self.wait_until(now, until),
                Err(action) => action,
            },
            State::Waiting { .. } | State::RateRetry { .. } | State::Lingering(_) => {
                unreachable!("a waiting orchestrator waits for the host")
            }
            State::ArmBeforeLinger(linger) => match self.queued(now, results) {
                Ok(()) => self.keep_lingering(now, linger),
                Err(action) => action,
            },
            State::ArmChains { due } => match self.queued(now, results) {
                Ok(()) => self.complete_waits(now, due),
                Err(action) => action,
            },
            State::CompleteWaits { current, rest } => {
                self.wait_completed(now, *current, rest, results.next())
            }
            State::RearmClaim { rest } => match self.queued(now, results) {
                Ok(()) => self.complete_waits(now, rest),
                Err(action) => action,
            },
            State::WriteCalls(writes) => self.call_written(now, *writes, results.next()),
            State::ReleaseRefused { writes, error } => {
                self.release_refused(now, *writes, *error, results.next())
            }
            State::LockWakes { outcome, wakes } => {
                self.owed_sent(outcome, wakes, results.collect())
            }
            State::ArmBeforeDeclare { mut chunks } => {
                if let Err(action) = self.queued(now, results) {
                    return action;
                }
                let chunk = chunks.remove(0);
                let call = self.create_batch(chunk);
                self.state = State::Declare { rest: chunks };
                Action::Effects(vec![call])
            }
            State::WriteHooks(writes) => self.hook_written(now, *writes, results.next()),
            // A run that is not woken reads its loss on its next orchestrator.
            State::WakeVictims(writes) => self.write_hooks(now, *writes),
            State::WriteAborts(writes) => self.abort_written(now, *writes, results.next()),
            State::Replaying => unreachable!("a replaying orchestrator waits for the SDK"),
            State::LoadCheckpoint => unreachable!("a loading orchestrator waits for the host"),
            State::Hydrate(hydrating) => self.hydrated(now, *hydrating, results.collect()),
            State::Declare { mut rest } => {
                if let Err(action) = self.written_batch(now, results.next(), false) {
                    return action;
                }
                self.confirm_starts();
                if rest.is_empty() {
                    // The batch held the starts of the pass's new inline
                    // steps.
                    for run in self.inline_queue.iter_mut().filter(|run| run.started) {
                        run.start_answered.get_or_insert(now);
                    }
                    return self.queue_steps(now);
                }
                let chunk = rest.remove(0);
                let call = self.create_batch(chunk);
                self.state = State::Declare { rest };
                Action::Effects(vec![call])
            }
            State::QueueSteps => match self.queued(now, results) {
                Ok(()) => self.next_inline(now),
                Err(action) => action,
            },
            State::StartInline(run) => self.inline_started(now, *run, results.next()),
            State::ArmBeforeAwait => match self.queued(now, results) {
                Ok(()) => self.wait_inline(now),
                Err(action) => action,
            },
            State::AwaitingInline { .. } => unreachable!("inline steps wait for the SDK"),
            State::InlineOutcome { handoff } => {
                self.inline_written(now, handoff.map(|message| *message), results.next())
            }
            State::HandOff => match self.queued(now, results) {
                Ok(()) => self.write_next_outcome(now),
                Err(action) => action,
            },
            State::RecordUnawaited { mut rest, end } => {
                if let Err(action) = self.written_batch(now, results.next(), true) {
                    return action;
                }
                if rest.is_empty() {
                    self.state = State::End;
                    return Action::Effects(vec![self.create_event(*end)]);
                }
                let chunk = rest.remove(0);
                let call = self.create_batch(chunk);
                self.state = State::RecordUnawaited { rest, end };
                Action::Effects(vec![call])
            }
            State::HandOn => match results.next() {
                Some(Ok(_)) => Action::Done(DeliveryOutcome::Ack),
                Some(Err(error)) => crate::delivery::retry_call("queue.queue", &error),
                None => retry("queue.queue returned no result"),
            },
            State::ReadInput => match results.next() {
                Some(Ok(WorldResult::Run(run))) => match run.input {
                    Some(input) => {
                        self.run_input = Some(input);
                        self.replay(now)
                    }
                    None => retry(format!("run {} has no input", self.message.run_id.0)),
                },
                Some(Err(error)) => crate::delivery::retry_call("runs.get", &error),
                _ => retry("runs.get returned no run"),
            },
            State::Reroute => match results.next() {
                Some(Ok(_)) => Action::Done(DeliveryOutcome::Ack),
                Some(Err(error)) => match affinity::reroute_failed(&self.start, self.run(), &error)
                {
                    Some(failure) => self.fail_mismatch(now, failure),
                    None => crate::delivery::retry_call("queue.queue", &error),
                },
                None => retry("queue.queue returned no result"),
            },
            State::RunEnded { error } => match results.next() {
                Some(Ok(WorldResult::Run(run))) if run.status.is_terminal() => {
                    let status = match run.status {
                        Status::Completed => "completed",
                        Status::Failed => "failed",
                        _ => "cancelled",
                    };
                    self.record_ended();
                    self.log_run_ended(("status", status.into()), &error);
                    Action::Done(DeliveryOutcome::Ack)
                }
                Some(Err(read)) if read.sentinel == RUN_EXPIRED => {
                    self.record_ended();
                    self.log_run_ended(("runExpired", true.into()), &error);
                    Action::Done(DeliveryOutcome::Ack)
                }
                Some(Err(read)) if retryable(&read) => {
                    crate::delivery::retry_call("runs.get", &read)
                }
                // A run still going, or one the World cannot read: the
                // refusal fails it.
                Some(_) => self.fail_world(now, &error),
                None => retry("runs.get returned no run"),
            },
            State::EarlierSpecKey { spec_version } => {
                self.fail_earlier_spec(spec_version, results.next())
            }
            State::SetupFailed => self.setup_failed(results.next()),
            State::EarlierSpecMaxDeliveries => match results.next() {
                Some(Ok(WorldResult::Event(result))) => {
                    let run = result.run.as_ref().or(self.run.as_ref());
                    self.parent_notice =
                        run.and_then(|run| parent_notice(run, &result.appended().kind));
                    Action::Done(DeliveryOutcome::Ack)
                }
                Some(Err(error)) => self.max_deliveries_unwritten("events.create", &error),
                _ => retry("events.create returned no event"),
            },
            State::MaxDeliveries => match results.next() {
                Some(Err(error)) if error.sentinel == IN_BAND_SUPERSEDED => {
                    let record = self.run_log(
                        LogLevel::Warn,
                        "Max-deliveries failure refused by the in-band fence; retrying via queue redelivery",
                        vec![("attempt", self.start.meta.attempt.into())],
                    );
                    self.log(record);
                    retry(format!(
                        "Max-deliveries failure of run \"{}\" was refused by the in-band fence; redelivering to retry it",
                        self.message.run_id.0
                    ))
                }
                Some(Err(error)) if run_ended(&error) => Action::Done(DeliveryOutcome::Ack),
                Some(Err(error)) => self.max_deliveries_unwritten("events.create", &error),
                Some(Ok(WorldResult::Event(result))) => {
                    // The run the write answered with, or the one read; a
                    // delivery that read neither reads it for its parent.
                    let ended = result.appended().kind.clone();
                    let run = result.run.as_ref().or(self.run.as_ref());
                    let notice = run.map(|run| parent_notice(run, &ended));
                    self.merge(*result);
                    match notice {
                        Some(notice) => {
                            self.parent_notice = notice;
                            Action::Done(DeliveryOutcome::Ack)
                        }
                        None => {
                            self.state = State::MaxDeliveriesRun;
                            Action::Effects(vec![WorldCall::RunsGet(RunsGetInput {
                                run_id: self.message.run_id.clone(),
                                resolve_data: ResolveData::None,
                            })])
                        }
                    }
                }
                _ => retry("events.create returned no event"),
            },
            // A run whose parent can't be read is not notified, as the
            // SDK's `notifyParentOfRunCompletion` gives up.
            State::MaxDeliveriesRun => {
                match results.next() {
                    Some(Ok(WorldResult::Run(run))) => {
                        let failed = EventKind::RunFailed(RunFailedData::default());
                        self.parent_notice = parent_notice(&run, &failed);
                    }
                    Some(Err(error)) => self.log(
                        LogRecord::new(
                            LogLevel::Error,
                            "Failed to resume the parent workflow's child-run completion hook. A parent waiting on this run notices it finished at its next safety-net check.",
                        )
                        .with("workflowRunId", self.message.run_id.0.clone())
                        .with("status", "failed")
                        .with("error", error.message.clone()),
                    ),
                    _ => {}
                }
                Action::Done(DeliveryOutcome::Ack)
            }
            // Another writer ended the run first.
            State::Mismatch | State::End => match results.next() {
                Some(Err(error)) if run_ended(&error) => Action::Done(DeliveryOutcome::Ack),
                Some(Err(error)) => crate::delivery::retry_call("events.create", &error),
                Some(Ok(WorldResult::Event(result))) => {
                    self.parent_notice = parent_notice(self.run(), &result.appended().kind);
                    // The run's end released its lock slots: the delivery
                    // wakes the runs they went to as it ends.
                    self.merge(*result);
                    Action::Done(DeliveryOutcome::Ack)
                }
                _ => retry("events.create returned no event"),
            },
        }
    }

    /// Answers a command the workflow sent while it runs.
    pub(crate) fn on_command(&mut self, command: Command) -> Result<CommandReply, String> {
        let pass = self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass");
        if let Some(divergence) = &pass.divergence {
            return Ok(CommandReply::Diverged {
                reason: divergence.message.clone(),
            });
        }
        let command = match command {
            Command::CreateHook {
                token,
                metadata,
                webhook,
                force,
                system,
                token_retention_until,
                retention_option,
            } => {
                return self.create_hook(HookOptions {
                    token,
                    metadata,
                    webhook,
                    force,
                    system,
                    token_retention_until,
                    retention_option,
                });
            }
            Command::DisposeHook { hook_id } => return self.dispose_hook(hook_id),
            Command::AwaitHookCreation { hook_id } => return self.await_hook_creation(hook_id),
            Command::AwaitChildRun { run_id, child } => {
                return self.await_child_run(run_id, child);
            }
            Command::CreateAbortController => return self.create_abort_controller(),
            Command::Abort { token, reason } => return self.abort(token, reason),
            Command::SetAttributes {
                changes,
                allow_reserved_attributes,
            } => return self.set_attributes(changes, allow_reserved_attributes),
            command => command,
        };
        let pass = self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass");
        match command {
            Command::Step {
                step_name: name,
                input,
                inline,
                input_error,
            } => {
                let ulid = pass.seed.ulid().map_err(|error| error.to_string())?;
                let id = StepId(format!("step_{ulid}"));
                pass.reached.insert(ulid.clone());
                let Some(&index) = self.log.declarations.get(&ulid) else {
                    let input = match input.devalue().filter(|_| input_error.is_none()) {
                        Some(text) => {
                            let entropy = &mut self.entropy;
                            let written = pass.state.get_mut().write(
                                text,
                                StateWrite::StepInput,
                                &mut || entropy.uuid(),
                            );
                            match written {
                                Ok(Some(text)) => EncodedValue::from_devalue(text.as_bytes()),
                                _ => input,
                            }
                        }
                        None => input,
                    };
                    pass.steps.push(PendingStep {
                        id: id.clone(),
                        name,
                        input,
                        inline,
                        input_error,
                    });
                    return Ok(CommandReply::StepScheduled { correlation_id: id });
                };
                let event = &self.log.events[index];
                let recorded = match &event.kind {
                    EventKind::StepCreated(data) => &data.step_name,
                    EventKind::StepStarted(data) => &data.step_name,
                    kind => {
                        let message = format!(
                            "Replay divergence: Unexpected event type for step {} (name: {name}) \"{}\"",
                            id.0,
                            event_type_name(kind)
                        );
                        return Ok(self.diverge(index, message));
                    }
                };
                if *recorded != name {
                    let message = format!(
                        "Replay divergence: step event {} for {} belongs to \"{recorded}\", but the current step consumer is \"{name}\"",
                        event_type_name(&event.kind),
                        id.0
                    );
                    return Ok(self.diverge(index, message));
                }
                Ok(CommandReply::StepScheduled { correlation_id: id })
            }
            Command::Random { count } => {
                if count > MAX_RANDOM_DRAWS {
                    return Err(format!(
                        "a random draw of {count} values is over the most, {MAX_RANDOM_DRAWS}"
                    ));
                }
                let values = (0..count).map(|_| pass.seed.float()).collect();
                Ok(CommandReply::Random { values })
            }
            Command::Ulid => {
                let ulid = pass.seed.ulid().map_err(|error| error.to_string())?;
                Ok(CommandReply::Ulid { ulid })
            }
            Command::RandomBytes { count } => {
                if count > MAX_RANDOM_DRAWS {
                    return Err(format!(
                        "a random draw of {count} bytes is over the most, {MAX_RANDOM_DRAWS}"
                    ));
                }
                let bytes: Vec<u8> = (0..count)
                    .map(|_| (pass.seed.float() * 256.0) as u8)
                    .collect();
                Ok(CommandReply::Bytes {
                    bytes: bytes.into(),
                })
            }
            Command::Uuid => Ok(CommandReply::Uuid {
                uuid: crate::seed::uuid(|| pass.seed.float()),
            }),
            Command::Sleep { until } => {
                let ulid = pass.seed.ulid().map_err(|error| error.to_string())?;
                let id = WaitId(format!("wait_{ulid}"));
                pass.reached.insert(ulid.clone());
                let Some(&index) = self.log.declarations.get(&ulid) else {
                    pass.waits.push((id.clone(), until));
                    return Ok(CommandReply::WaitScheduled { correlation_id: id });
                };
                let event = &self.log.events[index];
                let EventKind::WaitCreated(created) = &event.kind else {
                    let message = format!(
                        "Replay divergence: Unexpected event type for wait {} \"{}\"",
                        id.0,
                        event_type_name(&event.kind)
                    );
                    return Ok(self.diverge(index, message));
                };
                // The recorded deadline stands for the replay's; a completion
                // must name it.
                let expected = created.resume_at;
                let completion = self.log.events.iter().position(|event| {
                    event.correlation_id == id.0
                        && matches!(&event.kind, EventKind::WaitCompleted(Some(WaitCompletedData { resume_at: Some(at) })) if *at != expected)
                });
                if let Some(index) = completion {
                    let EventKind::WaitCompleted(Some(WaitCompletedData {
                        resume_at: Some(recorded),
                    })) = self.log.events[index].kind
                    else {
                        unreachable!("the completion names a deadline");
                    };
                    let message = format!(
                        "Replay divergence: wait_completed event for {} has resumeAt \"{}\", but the current wait consumer expects \"{}\"",
                        id.0,
                        iso_8601(recorded),
                        iso_8601(expected)
                    );
                    return Ok(self.diverge(index, message));
                }
                Ok(CommandReply::WaitScheduled { correlation_id: id })
            }
            Command::RateLimit {
                key,
                limit,
                period_ms,
                expires_at,
                burst,
                allow_reserved_key,
            } => self.rate_limit(RateCreatedData {
                key,
                limit,
                period_ms,
                expires_at,
                burst,
                allow_reserved_key,
                ..Default::default()
            }),
            Command::Lock {
                key,
                concurrency,
                lease_ttl_ms,
                allow_reserved_key,
            } => self.lock(LockCreatedData {
                key,
                concurrency,
                lease_ttl_ms,
                allow_reserved_key,
                ..Default::default()
            }),
            Command::ReleaseLock { lock_id } => self.release_lock(lock_id),
            Command::CreateHook { .. }
            | Command::DisposeHook { .. }
            | Command::AwaitHookCreation { .. }
            | Command::SetAttributes { .. }
            | Command::AwaitChildRun { .. }
            | Command::CreateAbortController
            | Command::Abort { .. } => {
                unreachable!("hook, attribute, run and abort commands are answered above")
            }
        }
    }

    /// Takes where the workflow stopped.
    pub(crate) fn on_replayed(
        &mut self,
        now: Timestamp,
        result: ReplayResult,
    ) -> Result<Action, String> {
        if matches!(result, ReplayResult::Suspended) {
            match self.next_activation() {
                Ok(Some(jobs)) => return Ok(Action::Replay(jobs)),
                Ok(None) => {}
                Err(message) => match self.unopened.take() {
                    Some(error) => return Ok(self.fail_decryption(&error)),
                    None => return Err(message),
                },
            }
        }
        let pass = self
            .pass
            .take()
            .expect("a replaying orchestrator has a pass");
        if let Some(divergence) = pass.divergence {
            return Ok(self.recover(now, divergence));
        }
        if matches!(result, ReplayResult::Stopped) {
            self.pass = Some(pass);
            return Err("the workflow stopped without a divergence".into());
        }
        // The SDK's replay finds an event no declaration consumed only once
        // the workflow waits; one that returns or throws first ends with it.
        if matches!(result, ReplayResult::Suspended)
            && let Some(divergence) = self.unreached(&pass)
        {
            return Ok(self.recover(now, divergence));
        }
        // A replay got past the divergences: the next natural write reports
        // them.
        if let Some((_, active)) = &mut self.divergence_report {
            *active = true;
        }
        Ok(match result {
            ReplayResult::Suspended => self.declare(now, pass),
            ReplayResult::Completed { output } => {
                let output = self.wrap(devalue_text(&output));
                let end = EventKind::RunCompleted(RunCompletedData {
                    output: Some(output),
                });
                self.end_run(now, pass, end)
            }
            ReplayResult::Failed {
                error,
                error_code,
                report,
            } => {
                let error_code = if error_code.is_empty() {
                    USER_ERROR.to_owned()
                } else {
                    error_code
                };
                if let Some(report) = report {
                    // As the SDK's `failRun` logs the failure before its
                    // write.
                    let mut record =
                        LogRecord::new(LogLevel::Error, "Error while running workflow")
                            .with("workflowRunId", self.message.run_id.0.clone())
                            .with("errorCode", error_code.clone())
                            .with("errorName", report.name)
                            .with("errorMessage", report.message);
                    if let Some(stack) = report.stack {
                        record = record.with("errorStack", stack);
                    }
                    if let Some(cause) = report.cause.filter(|cause| !cause.is_empty()) {
                        record = record.with("errorCause", cause);
                    }
                    self.log(record);
                }
                let error = self.wrap(devalue_text(&error));
                let end = EventKind::RunFailed(RunFailedData {
                    error: Some(error),
                    error_code,
                });
                self.end_run(now, pass, end)
            }
            ReplayResult::Stopped => unreachable!("a stop without a divergence is refused"),
        })
    }

    /// Records what the workflow declared, as in-band writes: its hooks one
    /// at a time, then its steps and waits.
    fn declare(&mut self, now: Timestamp, pass: Pass) -> Action {
        if self.sandboxed() {
            // The SDK's QuickJS engine decides a batch's tracking from the
            // log once the pass's hook, lock and rate limit writes landed.
            let created_hooks = pass.hooks.iter().any(|hook| hook.create.is_some());
            self.sandbox_batch = Some((now.0 - self.replay_began.0, created_hooks));
            self.batch_tracking = None;
        } else {
            let (_, has_hooks) = self.holds_waits_and_hooks(&pass);
            self.batch_tracking =
                self.latency_tracking(now.0 - self.replay_began.0, has_hooks, &pass);
        }
        let holds_steps = self.resume.is_some() && self.holds_steps(&pass);
        if holds_steps && let Some(resume) = &mut self.resume {
            resume.next_step_encountered(now);
        }
        // As the SDK's turbo does, bodies stop starting ahead of their start
        // for the rest of the delivery once the workflow holds a hook, a
        // wait or a call another writer may answer.
        if self.turbo_optimistic && self.holds_more_than_steps(&pass) {
            self.turbo_optimistic = false;
        }
        if Self::has_hook_writes(&pass) {
            return self.begin_hook_writes(now, pass, None);
        }
        self.declare_calls(now, pass)
    }

    /// Records the rate limit and lock calls the workflow made, then its
    /// steps and waits.
    fn declare_calls(&mut self, now: Timestamp, pass: Pass) -> Action {
        if Self::has_call_writes(&pass) {
            return self.begin_call_writes(now, pass);
        }
        self.declare_steps(now, pass)
    }

    /// Records the steps and waits the workflow declared, then queues the
    /// steps' messages.
    fn declare_steps(&mut self, now: Timestamp, mut pass: Pass) -> Action {
        if let Some((replay_ms, created_hooks)) = self.sandbox_batch.take() {
            self.batch_tracking = self.latency_tracking(replay_ms, created_hooks, &pass);
        }
        let (failed, steps): (Vec<&PendingStep>, Vec<&PendingStep>) = pass
            .steps
            .iter()
            .partition(|step| step.input_error.is_some());
        let policies: Vec<InlinePolicy> = steps.iter().map(|step| step.inline).collect();
        let inline = self.plan_inline(now, &policies);
        // Turbo's optimistic creation, and its fan-out: with no wait and no
        // step whose arguments failed to serialize, the new inline steps
        // start while the batch creating them is written, when each allows
        // retries. A World that runs ahead takes the SDK's speculative
        // creation instead, which preclaims the starts.
        let optimistic = self.turbo_optimistic
            && failed.is_empty()
            && pass.waits.is_empty()
            && self.ahead.is_empty()
            && !(self.start.capabilities().batch_outcome_barrier || self.start.store.is_some())
            && inline.iter().any(|inline| *inline)
            && steps
                .iter()
                .zip(&inline)
                .filter(|(_, inline)| **inline)
                .all(|(step, _)| self.max_retries(&step.name) > 0);
        // Run-ahead's speculative creation: the outcomes the workflow took
        // ahead go in the batch creating its next inline steps, whose bodies
        // start while it is written, as the SDK's `writeCreationAhead`, when
        // each step allows retries, the batch is one write, and the steps
        // after the first stay within the run-ahead depth beside the
        // outcomes it carries.
        let speculative = !self.ahead.is_empty()
            && !self.start.optimizations.optimistic_inline_start_disabled()
            && self.create_batch
            && failed.is_empty()
            && pass.waits.is_empty()
            && pass.attributes.is_empty()
            && !steps.is_empty()
            && steps.len() <= SPECULATIVE_BATCH_EVENTS
            && inline.iter().all(|inline| *inline)
            && steps
                .iter()
                .map(|step| BATCH_EVENT_ALLOWANCE + step.input.0.len())
                .sum::<usize>()
                <= MAX_BATCH_BYTES
            && self.ahead.len() + steps.len() - 1 <= self.run_ahead_depth() as usize
            && steps.iter().all(|step| self.max_retries(&step.name) > 0);
        let first_inline = self.inline_queue.len();
        let mut events = Vec::new();
        self.wrote_attributes = !pass.attributes.is_empty() || !failed.is_empty();
        for (id, data) in &pass.attributes {
            let kind = EventKind::AttrSet(data.clone());
            events.push(self.new_event(kind, id.clone(), now));
        }
        for (step, inline) in steps.into_iter().zip(inline) {
            let input = self.wrap_workflow_value(devalue_text(&step.input));
            let workflow_name = self.run().workflow_name.clone();
            let kind = if inline {
                // An inline step's first start creates it, and the orchestrator
                // runs the attempt.
                self.ran_inline.insert(step.id.0.clone());
                self.inline_queue.push_back(InlineRun {
                    id: step.id.clone(),
                    name: step.name.clone(),
                    attempt: 1,
                    started: true,
                    input: step.input.clone(),
                    step_state: None,
                    preclaimed: true,
                    optimistic: false,
                    start_sent: Some(now),
                    start_answered: None,
                    code_started: None,
                    tracking: None,
                    unopened: None,
                });
                EventKind::StepStarted(StepStartedData {
                    step_name: step.name.clone(),
                    attempt: 1,
                    workflow_name,
                    input: Some(input),
                    inline: true,
                })
            } else {
                EventKind::StepCreated(StepCreatedData {
                    step_name: step.name.clone(),
                    workflow_name,
                    input,
                    inline: false,
                    creator_message_id: self.message_id(),
                })
            };
            events.push(self.new_event(kind, step.id.0.clone(), now));
        }
        let inline_count = self.inline_queue.len() - first_inline;
        let background = events.len() > inline_count + pass.attributes.len();
        if let Err(action) = self.queue_open_inline() {
            return action;
        }
        let mut tracking = self.batch_tracking.take();
        // The SDK's QuickJS engine writes a batch's starts with its
        // creations only when the World writes batches and the batch holds
        // more than a lone inline step; otherwise each step's start is
        // written alone.
        if self.sandboxed()
            && !(self.create_batch && (inline_count > 1 || (inline_count == 1 && background)))
            && let Some(tracking) = &mut tracking
        {
            tracking.start_alone();
        }
        if let Some(first) = self.inline_queue.get_mut(first_inline) {
            first.tracking = tracking.map(Box::new);
        }
        for (id, resume_at) in &pass.waits {
            let kind = EventKind::WaitCreated(WaitCreatedData {
                resume_at: *resume_at,
                creator_message_id: self.message_id(),
            });
            events.push(self.new_event(kind, id.0.clone(), now));
        }
        for step in failed {
            events.extend(self.failed_step_events(step, now));
        }
        let created: Vec<(String, Timestamp)> = pass
            .waits
            .iter()
            .map(|(id, resume_at)| (id.0.clone(), *resume_at))
            .collect();
        // The workflow stays with the SDK, its declarations written.
        pass.attributes.clear();
        pass.steps.clear();
        pass.waits.clear();
        self.pass = Some(pass);
        let mut chunks = batch_chunks(events, self.batch_limit());
        if chunks.is_empty() && !self.ahead.is_empty() {
            // The outcomes the workflow took ahead are written before the
            // pass's steps run.
            chunks.push(Vec::new());
        }
        if chunks.is_empty() {
            return self.queue_steps(now);
        }
        // The earliest new wait of the delivery's chain gets its timer before
        // its creation lands, so a delivery that stops after the write leaves
        // no wait without one.
        let timers = self.arm_before_creation(&created, now);
        if !timers.is_empty() {
            self.state = State::ArmBeforeDeclare { chunks };
            return Action::Effects(timers);
        }
        let chunk = chunks.remove(0);
        let call = self.create_batch(chunk);
        self.state = State::Declare { rest: chunks };
        let start = if optimistic || speculative {
            self.start_optimistically(now, first_inline, speculative)
        } else {
            Vec::new()
        };
        if start.is_empty() {
            return Action::Effects(vec![call]);
        }
        Action::EffectsAndSteps {
            calls: vec![call],
            start,
        }
    }

    /// Has the host start the new inline steps the pass queued from
    /// `first_inline` while the batch creating them is written, as the
    /// SDK's turbo starts a body whose creation-bearing start is in flight.
    /// Their outcomes are written once the batch commits them, and dropped
    /// when it does not. A step whose input the state context cannot read
    /// waits for the batch, as without turbo. Run-ahead's `speculative`
    /// creation starts the bodies with the starts the batch carries, as the
    /// SDK's preclaimed starts, where turbo's start optimistically.
    fn start_optimistically(
        &mut self,
        now: Timestamp,
        first_inline: usize,
        speculative: bool,
    ) -> Vec<StepInvocation> {
        let queued: Vec<InlineRun> = self.inline_queue.drain(first_inline..).collect();
        let mut start = Vec::new();
        for mut run in queued {
            let readable = !run.preclaimed
                || run
                    .input
                    .devalue()
                    .is_none_or(|text| !self.state().borrow_mut().needs_recovery(text));
            if !run.preclaimed || !readable || self.read_inline_input(&mut run).is_err() {
                self.inline_queue.push_back(run);
                continue;
            }
            run.preclaimed = speculative;
            run.optimistic = !speculative;
            run.code_started = Some(now);
            let mut invocation = self.invocation(&run);
            invocation.started_at = now;
            start.push(invocation);
            self.unconfirmed.insert(run.id.0.clone());
            self.running.push(run);
        }
        self.hold_resume(start.iter().map(|step| step.step_id.clone()).collect());
        start
    }

    /// Reports whether the suspended workflow awaits a step, as the SDK's
    /// `suspension.stepCount > 0`: one it declared that the log does not
    /// hold, or one it reached that the log leaves without an outcome.
    fn holds_steps(&self, pass: &Pass) -> bool {
        !pass.steps.is_empty()
            || inline::log_steps(&self.log.events).iter().any(|step| {
                !step.terminal
                    && step
                        .id
                        .strip_prefix("step_")
                        .is_some_and(|ulid| pass.reached.contains(ulid))
            })
    }

    /// Reports whether the workflow holds anything but steps and attribute
    /// writes: a hook, a wait, or a rate limit or lock call, as the items of
    /// the SDK's suspension that end turbo's optimistic starts.
    fn holds_more_than_steps(&self, pass: &Pass) -> bool {
        let (waits, hooks) = self.holds_waits_and_hooks(pass);
        waits
            || hooks
            || !pass.hooks.is_empty()
            || !pass.rates.is_empty()
            || !pass.locks.is_empty()
            || !pass.releases.is_empty()
    }

    /// Decides what the first step the pass's batch runs inline measures,
    /// from the log as the replay saw it.
    /// `has_hooks` says whether the pass's hooks keep the batch from
    /// measuring STSO.
    fn latency_tracking(
        &self,
        replay_ms: i64,
        has_hooks: bool,
        pass: &Pass,
    ) -> Option<latency::Tracking> {
        let (has_waits, _) = self.holds_waits_and_hooks(pass);
        let run = self.run();
        latency::tracking(latency::Scheduling {
            events: &self.log.events,
            started_clean: self.started_clean == Some(true),
            // On the turbo path only the time in the run's ID is trusted,
            // as the SDK's turbo run is made up locally.
            run_created_at: crate::seed::run_created_at(&run.run_id.0)
                .map(|time| Timestamp(time as i64))
                .ok()
                .or((!self.turbo).then_some(run.created_at)),
            run_started_at: self.run_started_at,
            replay_ms,
            has_waits,
            has_hooks,
            retained: self.replay_retained,
            turbo: self.turbo,
        })
    }

    /// Reports whether the workflow holds a wait that is not over, and a
    /// hook it has not disposed of, as the Workflow SDK counts the waits and
    /// hooks of a suspension.
    fn holds_waits_and_hooks(&self, pass: &Pass) -> (bool, bool) {
        let mut waits: HashSet<&str> = HashSet::new();
        let mut hooks: HashSet<&str> = HashSet::new();
        let mut aborts: HashSet<&str> = HashSet::new();
        for event in &self.log.events {
            let id = event.correlation_id.as_str();
            match &event.kind {
                EventKind::WaitCreated(_) => {
                    waits.insert(id);
                }
                EventKind::WaitCompleted(_) => {
                    waits.remove(id);
                }
                EventKind::HookCreated(data) => {
                    hooks.insert(id);
                    if data.token.starts_with(ABORT_TOKEN_PREFIX) {
                        aborts.insert(id);
                    }
                }
                EventKind::HookDisposed(_) | EventKind::HookConflict(_) => {
                    hooks.remove(id);
                }
                // An abort controller's hook ends with its abort.
                EventKind::HookReceived(_) if aborts.contains(id) => {
                    hooks.remove(id);
                }
                _ => {}
            }
        }
        for hook in &pass.hooks {
            let id = hook.id.0.as_str();
            if hook.dispose || hook.abort.is_some() {
                hooks.remove(id);
            } else if hook.create.is_some() {
                hooks.insert(id);
            }
        }
        (
            !waits.is_empty() || !pass.waits.is_empty(),
            !hooks.is_empty(),
        )
    }

    /// Queues the messages of the steps the delivery created, and on a
    /// redelivery those of steps a delivery that stopped created and may not
    /// have queued; then ends the delivery.
    fn queue_steps(&mut self, now: Timestamp) -> Action {
        let items: Vec<QueueBatchItem> = self
            .owed_messages(now)
            .into_iter()
            .filter(|item| {
                let id = item
                    .message
                    .invoke()
                    .and_then(|message| message.step_id.as_ref())
                    .expect("a step message names its step");
                self.queued.insert(id.0.clone())
            })
            .collect();
        if items.is_empty() {
            return self.next_inline(now);
        }
        let mut items = items;
        // With no step to run inline to report the resume's time to resume,
        // the first step message carries it on, as the SDK's
        // `resumeTimingForMessage`.
        if self.inline_queue.is_empty()
            && self.starting.is_empty()
            && let Some(timing) = self.take_resume().and_then(|resume| resume.for_message())
            && let QueuePayload::Invoke(message) = &mut items[0].message
        {
            message.hook_resume_timing = Some(timing);
        }
        let queue_name =
            workflow_queue_name(delivery_prefix(&self.start), &self.run().workflow_name);
        let calls = items
            .chunks(QUEUE_BATCH_SIZE)
            .map(|items| {
                WorldCall::QueueBatch(QueueBatchInput {
                    queue_name: queue_name.clone(),
                    items: items.to_vec(),
                })
            })
            .collect();
        self.state = State::QueueSteps;
        Action::Effects(calls)
    }

    /// Returns the messages of the steps that run from step deliveries and that
    /// a delivery of this orchestrator may owe, as the Workflow SDK sends them:
    /// those this delivery created; on a redelivery, those created within
    /// [`RESEND_MAX_AGE`] that haven't started, and inline steps an
    /// orchestrator's retry handed over within it that haven't started again;
    /// and on a recovery, every step without a result that runs from its own
    /// message. Every send of a step's message has the same key, so a World
    /// that deduplicates stores one.
    fn owed_messages(&mut self, now: Timestamp) -> Vec<QueueBatchItem> {
        let recovery = self.message.recovery;
        let redelivery = self.passes_resend_gate();
        let run = self.run();
        let mut sent = Vec::new();
        let mut too_old = Vec::new();
        let items = inline::log_steps(&self.log.events)
            .into_iter()
            .filter_map(|step| {
                if step.terminal {
                    return None;
                }
                let own =
                    !step.inline && step.starts == 0 && self.own_creation(step.created_event_id);
                let resent = if own || self.resend_decided(step.id) {
                    false
                } else if recovery {
                    !step.inline || step.retried
                } else if !redelivery {
                    false
                } else {
                    let sent_at = if !step.inline {
                        (step.starts == 0).then_some(step.creation_time)
                    } else {
                        step.retrying
                            .filter(|(_, creator)| !creator.is_empty())
                            .map(|(at, _)| at)
                    };
                    let young = sent_at.map(|at| now.0 - at.0 < RESEND_MAX_AGE);
                    if young == Some(false) {
                        too_old.push(StepId(step.id.to_owned()));
                    }
                    young == Some(true)
                };
                if !own && !resent {
                    return None;
                }
                if !own && !self.queued.contains(step.id) {
                    sent.push(StepId(step.id.to_owned()));
                }
                let attempt = step.starts + 1;
                Some(QueueBatchItem {
                    message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                        run_id: run.run_id.clone(),
                        run_spec_version: crate::protocol::SPEC_VERSION,
                        step_id: Some(StepId(step.id.to_owned())),
                        step_name: step.name.to_owned(),
                        step_attempt: (attempt > 1).then_some(attempt),
                        step_resent: !own,
                        step_created_at: step.created_at.filter(|_| attempt == 1),
                        step_created_event_id: Some(step.created_event_id.clone()),
                        // As the SDK sends them, the messages it sends again
                        // leave their input to the creation event.
                        step_input: if own {
                            carried_input(run, step.input)
                        } else {
                            None
                        },
                        run_context: Some(run_context(run)),
                        ..Default::default()
                    })),
                    opts: QueueOptions {
                        deployment_id: run.deployment_id.clone(),
                        idempotency_key: step_message_key(step.id, step.name),
                        retention_seconds: Some(step_retention(self.max_retries(step.name))),
                        spec_version: Some(crate::protocol::SPEC_VERSION),
                        ..Default::default()
                    },
                })
            })
            .collect();
        if redelivery {
            self.note_resends(sent, too_old);
        }
        items
    }

    /// Reports whether this delivery wrote the creation of a step.
    fn own_creation(&self, created: &EventId) -> bool {
        self.own.contains(created)
    }

    /// Ends the run with `end`, recording first the hooks, steps and waits
    /// the workflow declared and never awaited, as the Workflow SDK does:
    /// nothing runs them.
    fn end_run(&mut self, now: Timestamp, pass: Pass, end: EventKind) -> Action {
        let end = self.new_event(end, String::new(), now);
        if Self::has_hook_writes(&pass) {
            return self.begin_hook_writes(now, pass, Some(end));
        }
        self.record_unawaited(now, pass, end)
    }

    /// Returns the events of a step whose arguments failed to serialize, as
    /// the SDK's `finalizeUnserializableStep` writes them: its creation, with
    /// the SDK's placeholder input, and its failure with the error.
    fn failed_step_events(&mut self, step: &PendingStep, now: Timestamp) -> [NewEvent; 2] {
        let error = step
            .input_error
            .as_ref()
            .expect("a failed step has an input error");
        let workflow_name = self.run().workflow_name.clone();
        let created = EventKind::StepCreated(StepCreatedData {
            step_name: step.name.clone(),
            workflow_name,
            input: self.wrap(crate::step::UNSERIALIZABLE_STEP_INPUT.as_bytes()),
            inline: true,
            creator_message_id: self.message_id(),
        });
        // As the SDK writes it, without the workflow's name.
        let failed = EventKind::StepFailed(crate::protocol::event::StepResultData {
            step_name: step.name.clone(),
            attempt: 1,
            error: Some(self.wrap(devalue_text(error))),
            ..Default::default()
        });
        [
            self.new_event(created, step.id.0.clone(), now),
            self.new_event(failed, step.id.0.clone(), now),
        ]
    }

    /// Records the steps and waits the workflow never awaited, then ends the
    /// run with `end`.
    fn record_unawaited(&mut self, now: Timestamp, pass: Pass, end: NewEvent) -> Action {
        let mut unawaited = Vec::new();
        for (id, data) in &pass.attributes {
            let kind = EventKind::AttrSet(data.clone());
            unawaited.push(self.new_event(kind, id.clone(), now));
        }
        for step in &pass.steps {
            if step.input_error.is_some() {
                unawaited.extend(self.failed_step_events(step, now));
                continue;
            }
            let input = self.wrap(devalue_text(&step.input));
            let kind = EventKind::StepCreated(StepCreatedData {
                step_name: step.name.clone(),
                workflow_name: self.run().workflow_name.clone(),
                input,
                ..Default::default()
            });
            unawaited.push(self.new_event(kind, step.id.0.clone(), now));
        }
        for (id, resume_at) in &pass.waits {
            let kind = EventKind::WaitCreated(WaitCreatedData {
                resume_at: *resume_at,
                creator_message_id: String::new(),
            });
            unawaited.push(self.new_event(kind, id.0.clone(), now));
        }
        let mut chunks = batch_chunks(unawaited, self.batch_limit());
        if chunks.is_empty() {
            self.state = State::End;
            return Action::Effects(vec![self.create_event(end)]);
        }
        let chunk = chunks.remove(0);
        let call = self.create_batch(chunk);
        self.state = State::RecordUnawaited {
            rest: chunks,
            end: Box::new(end),
        };
        Action::Effects(vec![call])
    }

    /// Fails a run of a workflow the SDK did not register.
    fn fail_unregistered(&mut self) -> Action {
        let workflow = &self.run().workflow_name;
        let error = ErrorRecord::runtime(
            "WorkflowNotRegisteredError",
            format!(
                "Workflow \"{workflow}\" is not registered in the current deployment. This usually means a run was started against a deployment that does not have this workflow, or there was a build/bundling issue."
            ),
            "workflow-not-registered",
        );
        self.fail_run(None, error, "WORKFLOW_NOT_REGISTERED")
    }

    /// Stops charging the replay budget while an inline step runs.
    pub(super) fn pause_budget(&mut self, now: Timestamp) {
        if let Some(since) = self.budget_since.take() {
            self.budget_spent += now.0 - since.0;
        }
    }

    /// Charges the replay budget again once an inline step returns.
    pub(super) fn resume_budget(&mut self, now: Timestamp) {
        self.budget_since.get_or_insert(now);
    }

    /// The replay budget spent by `now`.
    fn budget_spent_by(&self, now: Timestamp) -> i64 {
        self.budget_spent + self.budget_since.map_or(0, |since| now.0 - since.0)
    }

    fn replay_timeout(&self) -> i64 {
        self.start
            .limits
            .replay_timeout
            .map_or(REPLAY_TIMEOUT.0, |limit| {
                limit.0.clamp(MIN_REPLAY_TIMEOUT.0, MAX_REPLAY_TIMEOUT.0)
            }) as i64
    }

    /// Ends a delivery that spent its replay budget: the queue delivers the
    /// message again while retries remain, and then the run fails.
    fn replay_timed_out(&mut self, now: Timestamp) -> Option<Action> {
        let spent = self.budget_spent_by(now);
        let limit = self.replay_timeout();
        if spent < limit {
            return None;
        }
        // The SDK's QuickJS orchestrator stops its loop on the budget and
        // continues the run in the next delivery (`continueInNextDelivery`).
        if self.sandboxed() {
            self.exit = Some("quickjs-continue".into());
            return Some(self.hand_off(now));
        }
        let seconds = limit as f64 / 1000.0;
        let attempt = self.start.meta.attempt.max(1);
        let retries = self
            .start
            .limits
            .replay_timeout_max_retries
            .unwrap_or(REPLAY_TIMEOUT_MAX_RETRIES);
        if attempt <= retries {
            return Some(retry(format!(
                "Workflow replay exceeded maximum duration ({seconds}s)"
            )));
        }
        let error = ErrorRecord::typed(
            "FatalError",
            format!(
                "Workflow replay exceeded maximum duration ({seconds}s) after {attempt} attempts\n├▶ hint: Replay time grows with the size of the event log. {QUICKJS_SNAPSHOT_REMEDIATION}\n╰▶ docs: {ERROR_DOCS}/replay-timeout"
            ),
        );
        let error = self.wrap(error.to_devalue().as_bytes());
        let kind = EventKind::RunFailed(RunFailedData {
            error: Some(error),
            error_code: "REPLAY_TIMEOUT".into(),
        });
        let mut event = self.new_event(kind, String::new(), now);
        event.spec_version = affinity::run_write_spec_version(self.run());
        self.state = State::End;
        Some(Action::Effects(vec![self.create_event(event)]))
    }

    /// Fails a run whose log holds as many events as its ceiling allows.
    fn fail_max_events(&mut self) -> Action {
        let limit = self.event_limit().expect("a run at its ceiling has one");
        let count = self.workflow_events();
        let title = if self.stopped_at_limit {
            format!(
                "Workflow exceeded the maximum of {limit} events per run (its event log holds at least {count} events)"
            )
        } else {
            format!("Workflow exceeded the maximum of {limit} events per run")
        };
        let error = ErrorRecord::runtime(
            "MaxEventsExceededError",
            format!(
                "{title}\n├▶ hint: {QUICKJS_SNAPSHOT_REMEDIATION} Alternatively, split the work into child workflows."
            ),
            "max-events-exceeded",
        );
        self.fail_run(None, error, "MAX_EVENTS_EXCEEDED")
    }

    /// The most events the run may record: the World's ceiling, lowered by
    /// the host's.
    fn event_limit(&self) -> Option<u32> {
        match (self.world_max_events, self.start.limits.max_events) {
            (Some(world), Some(host)) => Some(world.min(host)),
            (world, host) => world.or(host),
        }
    }

    /// The events the run's ceiling counts: all but `noop`s, and the log
    /// positions a checkpoint restored, as the SDK's QuickJS orchestrator
    /// adds its snapshot's `eventCount`, also while it reads the log after
    /// the snapshot's cursor.
    fn workflow_events(&self) -> usize {
        self.log.restored as usize
            + self.checkpoint.tail_events() as usize
            + self.log.events[self.log.hydrated..]
                .iter()
                .filter(|event| !matches!(event.kind, EventKind::Noop))
                .count()
    }

    /// Keeps `error` when it is a decryption failure, for
    /// [`Self::retry_or_fail`] to fail the run with.
    pub(super) fn note_unopened(&self, error: &envelope::EnvelopeError) {
        if error.is_decryption() {
            self.unopened.set(Some(error.clone()));
        }
    }

    /// The delivery's end when a payload of the log could not be opened:
    /// a payload that failed to decrypt fails the run with a
    /// `RuntimeDecryptionError` (`RUNTIME_ERROR`), as the SDK's replay
    /// does, and any other failure retries the delivery with `message`.
    pub(super) fn retry_or_fail(&mut self, message: String) -> Action {
        match self.unopened.take() {
            Some(error) => self.fail_decryption(&error),
            None => retry(message),
        }
    }

    /// Fails the run with the `RuntimeDecryptionError` of a payload that
    /// failed to decrypt, as the SDK's `failRun` records it.
    fn fail_decryption(&mut self, error: &envelope::EnvelopeError) -> Action {
        let error = error.decryption_error();
        let record = LogRecord::new(LogLevel::Error, "Error while running workflow").with_all([
            ("workflowRunId", self.message.run_id.0.clone().into()),
            ("errorCode", RUNTIME_ERROR.into()),
            ("errorName", "RuntimeDecryptionError".into()),
            ("errorMessage", error.message.clone().into()),
            ("errorStack", error.stack().into()),
        ]);
        self.log(record);
        self.pass = None;
        self.fail_run(None, error, RUNTIME_ERROR)
    }

    /// Fails the run with an error of the core's own, in-band.
    fn fail_run(&mut self, now: Option<Timestamp>, error: ErrorRecord, code: &str) -> Action {
        let error = self.wrap(error.to_devalue().as_bytes());
        let kind = EventKind::RunFailed(RunFailedData {
            error: Some(error),
            error_code: code.into(),
        });
        let now = now.unwrap_or(self.start.now);
        let event = self.new_event(kind, String::new(), now);
        self.state = State::End;
        Action::Effects(vec![self.create_event(event)])
    }

    /// Fails the run of a message delivered more than `max` times, as the
    /// SDK's `writeMaxDeliveriesFailure`: in-band, from the log just read.
    fn fail_max_deliveries(&mut self, now: Timestamp, max: u32) -> Action {
        let error = ErrorRecord::typed(
            "FatalError",
            format!(
                "Workflow exceeded maximum queue deliveries ({}/{max})",
                self.start.meta.attempt
            ),
        );
        // Without the run, its payloads are of this orchestrator's spec.
        let spec_version = self
            .run
            .as_ref()
            .map_or(crate::protocol::SPEC_VERSION, |run| run.spec_version);
        let compression = crate::pure::compression(spec_version, self.codec);
        let encryption = self.keys.as_ref().map_or(Encryption::None, Encryption::Run);
        let error = Payload::from(envelope::wrap(
            error.to_devalue().as_bytes(),
            compression,
            encryption,
            &mut self.entropy,
        ));
        let kind = EventKind::RunFailed(RunFailedData {
            error: Some(error),
            error_code: MAX_DELIVERIES_EXCEEDED.into(),
        });
        let event = self.new_event(kind, String::new(), now);
        self.state = State::MaxDeliveries;
        Action::Effects(vec![self.create_event(event)])
    }

    /// Reads the log and key of a run past the most deliveries, without the
    /// run, as the SDK's `writeMaxDeliveriesFailure` loads the log for the
    /// fence of its write and reads the key by the run's ID alone.
    fn read_max_deliveries_log(&mut self) -> Action {
        self.state = State::ReadLog {
            first: true,
            key: true,
        };
        Action::Effects(vec![
            self.list_events(None),
            WorldCall::RunsGetEncryptionKey(RunsGetEncryptionKeyInput {
                run_id: self.message.run_id.clone(),
                deployment_id: String::new(),
            }),
        ])
    }

    /// Reads the key of a run of an earlier spec version past the most
    /// deliveries, as the SDK reads it by the run's ID alone before it
    /// fails the run.
    fn read_earlier_spec_key(&mut self, spec_version: u32) -> Action {
        self.state = State::EarlierSpecKey { spec_version };
        Action::Effects(vec![WorldCall::RunsGetEncryptionKey(
            RunsGetEncryptionKeyInput {
                run_id: self.message.run_id.clone(),
                deployment_id: String::new(),
            },
        )])
    }

    /// Fails a run of an earlier spec version whose message was delivered
    /// more than the most times, as the SDK's spec 8 orchestrator does
    /// (`writeMaxDeliveriesFailure`): out of band, without reading the log,
    /// as a spec 8 event, with payloads of the run's spec version.
    fn fail_earlier_spec(
        &mut self,
        spec_version: u32,
        key: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        match key {
            Some(Ok(WorldResult::EncryptionKey(key))) => {
                if let Err(message) = self.take_key(key) {
                    return retry(message);
                }
            }
            Some(Err(error)) => {
                return self.max_deliveries_unwritten("runs.getEncryptionKey", &error);
            }
            _ => return retry("runs.getEncryptionKey returned no key"),
        }
        let max = self.past_max_deliveries.unwrap_or_default();
        let error = ErrorRecord::typed(
            "FatalError",
            format!(
                "Workflow exceeded maximum queue deliveries ({}/{max})",
                self.start.meta.attempt
            ),
        );
        let compression = crate::pure::compression(spec_version, self.codec);
        let encryption = self.keys.as_ref().map_or(Encryption::None, Encryption::Run);
        let error = Payload::from(envelope::wrap(
            error.to_devalue().as_bytes(),
            compression,
            encryption,
            &mut self.entropy,
        ));
        let event = NewEvent {
            kind: EventKind::RunFailed(RunFailedData {
                error: Some(error),
                error_code: MAX_DELIVERIES_EXCEEDED.into(),
            }),
            correlation_id: String::new(),
            occurred_at: None,
            consumed_through: None,
            spec_version: SPEC8_EVENT_SPEC_VERSION,
        };
        self.state = State::EarlierSpecMaxDeliveries;
        Action::Effects(vec![WorldCall::EventsCreate(Box::new(EventsCreateInput {
            run_id: self.message.run_id.clone(),
            event,
            options: EventsCreateOptions::default(),
        }))])
    }

    /// Ends a delivery past the most deliveries whose failure of the run
    /// the World refused at `call`: a retryable refusal is delivered again, and
    /// another leaves the run as it is, as the SDK does.
    fn max_deliveries_unwritten(&mut self, call: &str, error: &WorldError) -> Action {
        if run_ended(error) {
            return Action::Done(DeliveryOutcome::Ack);
        }
        let attempt = self.start.meta.attempt;
        let error_fields = || {
            vec![
                ("attempt", attempt.into()),
                (
                    "errorName",
                    world_error(error).error_name().to_owned().into(),
                ),
                ("errorMessage", error.message.clone().into()),
            ]
        };
        if retryable(error) {
            let record = self.run_log(
                LogLevel::Warn,
                "Transient error marking run as failed after max deliveries, retrying via queue redelivery",
                error_fields(),
            );
            self.log(record);
            return crate::delivery::retry_call(call, error);
        }
        let record = self.run_log(
            LogLevel::Error,
            &format!(
                "Failed to mark run as failed after {attempt} delivery attempts. A persistent error is preventing the run from being terminated. The run will remain in its current state until manually resolved. This is most likely due to a persistent outage of the workflow backend or a bug in the workflow runtime and should be reported to the Workflow team."
            ),
            error_fields(),
        );
        self.log(record);
        Action::Done(DeliveryOutcome::Ack)
    }

    /// Fails the run of a delivery that reached the wrong deployment,
    /// in-band and unencrypted: the run's key may be gone with its
    /// deployment.
    fn fail_mismatch(&mut self, now: Timestamp, error: ErrorRecord) -> Action {
        let run = self.run.as_ref().expect("the run was read");
        let error = wrap_payload(
            run,
            None,
            self.codec,
            &mut self.entropy,
            error.to_devalue().as_bytes(),
        );
        let kind = EventKind::RunFailed(RunFailedData {
            error: Some(error),
            error_code: affinity::DEPLOYMENT_MISMATCH.into(),
        });
        let mut event = self.new_event(kind, String::new(), now);
        event.spec_version = affinity::run_write_spec_version(self.run());
        self.state = State::Mismatch;
        Action::Effects(vec![self.create_event(event)])
    }

    /// Replays again from a fresh read of the run and its log after a
    /// divergence, as the Workflow SDK does, and fails the run with a
    /// corrupted event log once the recovery replays the limits allow
    /// ([`MAX_RECOVERY_REPLAYS`] unless set) have diverged too. The first
    /// `events.create` after a replay that gets past the divergences
    /// reports them, and so does the run's failure.
    fn recover(&mut self, now: Timestamp, divergence: Divergence) -> Action {
        let prior = self
            .divergences
            .last()
            .map(|prior| prior.event_id.0.clone());
        let recovering = !self.divergences.is_empty();
        self.divergences.push(divergence.clone());
        let count = self.divergences.len() as u32;
        let max = self
            .start
            .limits
            .replay_divergence_max_retries
            .unwrap_or(MAX_RECOVERY_REPLAYS);
        let ids: Vec<EventId> = self
            .divergences
            .iter()
            .rev()
            .take(max as usize + 1)
            .rev()
            .map(|divergence| divergence.event_id.clone())
            .collect();
        let report = DivergenceReport {
            count,
            event_ids: ids.clone(),
        };
        let mut fields = vec![
            ("errorCode", JsonValue::from("REPLAY_DIVERGENCE")),
            ("divergenceEventId", divergence.event_id.0.clone().into()),
        ];
        if let Some(prior) = prior {
            fields.push(("priorDivergenceEventId", prior.into()));
        }
        fields.extend([
            (
                "divergenceEventIds",
                JsonValue::Array(ids.iter().map(|id| id.0.clone().into()).collect()),
            ),
            ("divergenceCount", count.into()),
            ("maxRecoveryReplays", max.into()),
        ]);
        // The pass that diverged, as the SDK's `loopIteration`; its QuickJS
        // orchestrator replays before the loop that counts them.
        let iteration = if self.sandboxed() { 0 } else { self.passes };
        fields.push(("loopIteration", iteration.into()));
        fields.extend([
            ("deliveryAttempt", self.start.meta.attempt.into()),
            ("eventLogLength", self.log.events.len().into()),
        ]);
        if let Some(last) = self.log.events.last() {
            fields.push(("eventLogLastEventId", last.event_id.0.clone().into()));
        }
        fields.extend([
            ("isRecoveryReplay", recovering.into()),
            ("hasHookInput", self.message.hook_input.is_some().into()),
            (
                "hasWaitContinuation",
                self.message.wait_continuation.is_some().into(),
            ),
        ]);
        let cause = ErrorRecord::runtime(
            "ReplayDivergenceError",
            &divergence.message,
            "replay-divergence",
        );
        if count <= max {
            // The message as the error carries it, with its docs link.
            fields.push(("errorMessage", cause.message.clone().into()));
            let record = self.run_log(
                LogLevel::Warn,
                "Workflow replay diverged; replaying again from a fresh load before declaring the event log corrupted",
                fields,
            );
            self.log(record);
            self.divergence_report = Some((report, false));
            self.forget_consumed();
            self.full_loads();
            return self.read_run();
        }
        let ids: Vec<&str> = ids.iter().map(|id| id.0.as_str()).collect();
        let message = format!(
            "Workflow replay diverged {count} times after {max} recovery replays; latest divergent event was {}; divergent event ids: {}. Last divergence: {}",
            divergence.event_id.0,
            ids.join(", "),
            cause.message
        );
        let cause_link = format!("ReplayDivergenceError: {}", cause.message);
        let error = ErrorRecord::runtime("CorruptedEventLogError", message, "corrupted-event-log")
            .with_cause(cause);
        fields.extend([
            ("workflowRunId", self.message.run_id.0.clone().into()),
            ("errorCode", "CORRUPTED_EVENT_LOG".into()),
            ("errorName", "CorruptedEventLogError".into()),
            ("errorMessage", error.message.clone().into()),
            ("errorStack", error.stack().into()),
            // The SDK's `formatErrorCauseChain`: the divergence it wraps.
            ("errorCause", cause_link.into()),
        ]);
        self.log(LogRecord::new(LogLevel::Error, "Error while running workflow").with_all(fields));
        self.divergence_report = Some((report, true));
        self.fail_run(Some(now), error, "CORRUPTED_EVENT_LOG")
    }

    /// Returns the divergence of a replay that left a declaration of the log
    /// unreached: every job was delivered, so the workflow will not reach it.
    /// Its message is the SDK's `onUnconsumedEvent` one, with the context
    /// `describeDivergenceContext` gives it: no invocation pending at the
    /// event's ID, the event consumer stopped at the event among the events
    /// of the log, with nothing parked, after the event before it.
    fn unreached(&self, pass: &Pass) -> Option<Divergence> {
        let index = self
            .log
            .declarations
            .iter()
            .filter(|(ulid, _)| !pass.reached.contains(*ulid))
            .map(|(_, index)| *index)
            .min()?;
        let event = &self.log.events[index];
        Some(Divergence {
            event_id: event.event_id.clone(),
            message: format!(
                "Replay could not consume event: eventType={}, correlationId={}, eventId={}. \
                 pending at this id: none. consumer: index={index}, length={}, parked=0, \
                 lastConsumed={}",
                event_type_name(&event.kind),
                event.correlation_id,
                event.event_id.0,
                self.log.events.len(),
                index
                    .checked_sub(1)
                    .map_or("none", |before| self.log.events[before].event_id.0.as_str()),
            ),
        })
    }

    fn diverge(&mut self, index: usize, message: String) -> CommandReply {
        let event_id = self.log.events[index].event_id.clone();
        let pass = self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass");
        pass.divergence = Some(Divergence {
            event_id,
            message: message.clone(),
        });
        CommandReply::Diverged { reason: message }
    }

    /// Goes on with the run the delivery read, or that its resilient
    /// start's `run_started` answered with: acknowledges a run that ended,
    /// hands an earlier spec's run to its own orchestrator, and otherwise
    /// reads the run's log, with its key on the delivery's first read.
    fn run_found(&mut self, run: Run) -> Action {
        if run.status.is_terminal() {
            self.found_ended();
            return Action::Done(DeliveryOutcome::Ack);
        }
        // Past the most deliveries, a run of an earlier spec fails as its
        // own orchestrator fails it.
        if self.past_max_deliveries.is_some()
            && run.spec_version != 0
            && run.spec_version < SINGLE_ORCHESTRATOR_SPEC
        {
            let spec_version = run.spec_version;
            self.run = Some(run);
            return self.read_earlier_spec_key(spec_version);
        }
        // A run of an earlier spec reached this orchestrator on a
        // wrong routing hint: hand its message to the run's own.
        if run.spec_version != 0 && run.spec_version < SINGLE_ORCHESTRATOR_SPEC {
            let message = self.queue_input(
                &run.workflow_name,
                WorkflowInvokePayload {
                    run_spec_version: run.spec_version,
                    ..self.message.clone()
                },
                QueueOptions {
                    deployment_id: run.deployment_id.clone(),
                    spec_version: Some(run.spec_version),
                    ..Default::default()
                },
            );
            self.state = State::HandOn;
            return Action::Effects(vec![WorldCall::Queue(Box::new(message))]);
        }
        // As the SDK's in-band writer, refuse to drive the run
        // on a World that cannot fence its writes.
        if !self.start.capabilities().in_band_fence {
            return retry(IN_BAND_FENCE_MISSING);
        }
        self.run = Some(run);
        if let Some(action) = self.look_for_checkpoint() {
            return action;
        }
        self.read_log()
    }

    /// Reads the run's log: after the checkpoint the delivery restores
    /// from, else whole, with the run's key on the delivery's first read.
    pub(super) fn read_log(&mut self) -> Action {
        self.log = self.log.fresh();
        let key = !self.keys_read;
        let mut calls = vec![self.list_events(self.log.base.clone())];
        if key {
            let run = self.run();
            calls.push(WorldCall::RunsGetEncryptionKey(RunsGetEncryptionKeyInput {
                run_id: run.run_id.clone(),
                deployment_id: run.deployment_id.clone(),
            }));
        }
        self.state = State::ReadLog { first: true, key };
        Action::Effects(calls)
    }

    /// The run's `run_started`. On the run's first message it carries the
    /// creation data, so a World that never saw `run_created` creates the
    /// run from it.
    fn run_started(&self, now: Timestamp) -> NewEvent {
        let input = self.message.run_input.as_ref();
        let mut event = self.new_event(
            EventKind::RunStarted(input.map(RunInput::creation_data)),
            String::new(),
            now,
        );
        if let Some(input) = input.filter(|input| input.spec_version != 0) {
            event.spec_version = input.spec_version;
        }
        event
    }

    /// Writes the `run_started` that creates a run the World could not
    /// read, from the creation data of the run's first message. The run
    /// holds no position yet, so the write is fenced at the count right after
    /// the run's creation, as the SDK's resilient start is.
    fn start_resilient(&mut self, now: Timestamp) -> Action {
        if !self.start.capabilities().in_band_fence {
            return retry(IN_BAND_FENCE_MISSING);
        }
        self.in_band = IN_BAND_COUNT_AT_RUN_CREATION;
        self.log = Log::default();
        let event = self.run_started(now);
        self.state = State::ResilientStart;
        Action::Effects(vec![self.create_event(event)])
    }

    /// Whether the World refused the start hook a run's first message
    /// carries, so the candidate never becomes a run.
    fn start_hook_refused(&self, error: &WorldError) -> bool {
        let candidate = self
            .message
            .run_input
            .as_ref()
            .is_some_and(|input| input.start_hook.is_some());
        candidate
            && (error.sentinel == HOOK_CONFLICT || error.sentinel == START_HOOK_ADMISSION_REJECTED)
    }

    /// Acknowledges the queued copy of a start hook candidate the World
    /// refused, logging the refusal as the SDK's
    /// `ackRefusedStartHookCandidate` does: another run owns the token, or
    /// the World will never admit it.
    pub(super) fn ack_refused_start_hook(&mut self, error: &WorldError) -> Action {
        let run_id = self.message.run_id.0.clone();
        let record = if error.sentinel == HOOK_CONFLICT {
            let mut record = LogRecord::new(
                LogLevel::Info,
                "Start Hook candidate refused: another run owns the token, skipping",
            )
            .with("workflowRunId", run_id);
            if let Some(owner) = &error.conflicting_run_id {
                record = record.with("conflictingRunId", owner.0.clone());
            }
            record
        } else {
            LogRecord::new(
                LogLevel::Error,
                "Start Hook candidate permanently rejected by the World, skipping",
            )
            .with("workflowRunId", run_id)
            .with("error", error.message.clone())
        };
        self.log(record);
        Action::Done(DeliveryOutcome::Ack)
    }

    /// A run message on the queue of `workflow_name`, under the delivery's
    /// queue prefix.
    pub(super) fn queue_input(
        &self,
        workflow_name: &str,
        message: WorkflowInvokePayload,
        opts: QueueOptions,
    ) -> QueueInput {
        run_queue_input(delivery_prefix(&self.start), workflow_name, message, opts)
    }

    /// Reads the log again after other writers' events, as the SDK's
    /// `loadAfter` does: only the events after the cursor of the log in
    /// hand, or, with no cursor, the run and its whole log. The read of the
    /// tail runs under the deadline of the SDK's `readWithDeadline`,
    /// doubling with each of its 3 attempts; one that waits for the
    /// outcomes written ahead to land gets its deadline once it is sent.
    pub(super) fn read_after(&mut self) -> Action {
        let Some(cursor) = self.log.cursor.clone() else {
            return self.read_run();
        };
        if self.read_timeout() > 0 {
            self.read_attempt = Some(1);
        }
        self.state = State::ReadAfter { events: Vec::new() };
        let call = self.list_events(Some(cursor));
        if self.ahead.is_empty() {
            self.arm_read_deadline();
            return Action::Effects(vec![call]);
        }
        Action::Effects(vec![self.after_ahead(call)])
    }

    /// Arms the deadline of the attempt of the read in flight.
    pub(super) fn arm_read_deadline(&mut self) {
        if let Some(attempt) = self.read_attempt {
            self.read_deadline = Some(Millis((self.read_timeout() << (attempt - 1)) as u64));
        }
    }

    /// Takes a page of the log's tail: reads the next one while more
    /// follows, and then adds the events the log doesn't hold and goes on
    /// with the next pass.
    fn read_after_page(
        &mut self,
        now: Timestamp,
        mut events: Vec<Event>,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        let page = match result {
            Some(Ok(WorldResult::Events(page))) => page,
            Some(Err(error)) => return crate::delivery::retry_call("events.list", &error),
            _ => return retry("events.list returned no events"),
        };
        if page.max_events.is_some() {
            self.world_max_events = page.max_events;
        }
        events.extend(page.data);
        if let Some(cursor) = page.cursor.clone().filter(|_| page.has_more) {
            self.state = State::ReadAfter { events };
            return Action::Effects(vec![self.list_events(Some(cursor))]);
        }
        self.read_attempt = None;
        for event in events {
            if self.log.holds(&event) {
                continue;
            }
            if !matches!(event.kind, EventKind::Noop) {
                self.unseen_events = true;
            }
            self.log.push(event);
        }
        if page.cursor.is_some() {
            self.log.cursor = page.cursor;
            self.log.through = self.log.positions();
        }
        self.begin_pass(now)
    }

    /// Takes the deadline of the read the delivery just asked for.
    pub(crate) fn take_read_deadline(&mut self) -> Option<Millis> {
        self.read_deadline.take()
    }

    /// Takes the passing of the deadline of the read in flight, whose calls
    /// the delivery abandons: logs the SDK's warning, then reads again with
    /// twice the deadline, or past the last attempt fails the delivery, to
    /// be delivered again, with the SDK's `TIMEOUT` error. `None` when no
    /// read is in flight.
    pub(crate) fn read_timed_out(&mut self) -> Option<Action> {
        let attempt = self.read_attempt?;
        let timeout = self.read_timeout() << (attempt - 1);
        let label = "Incremental event log read";
        let record = warnings::read_timed_out(
            &self.message.run_id.0,
            label,
            timeout,
            attempt,
            READ_ATTEMPTS,
        );
        self.logs.push(record);
        if attempt >= READ_ATTEMPTS {
            self.read_attempt = None;
            return Some(retry(format!(
                "{label} did not answer within {timeout}ms (attempt {attempt} of {READ_ATTEMPTS})"
            )));
        }
        self.read_attempt = Some(attempt + 1);
        self.arm_read_deadline();
        if let Some(cursor) = self.log.cursor.clone() {
            self.state = State::ReadAfter { events: Vec::new() };
            return Some(Action::Effects(vec![self.list_events(Some(cursor))]));
        }
        Some(self.read_run())
    }

    /// How long the first attempt of a read may take, as the SDK's
    /// `WORKFLOW_ORCHESTRATOR_READ_TIMEOUT_MS`; 0 for no deadline.
    fn read_timeout(&self) -> i64 {
        self.start
            .limits
            .orchestrator_read_timeout
            .map_or(READ_TIMEOUT, |timeout| timeout.0 as i64)
    }

    pub(super) fn read_run(&mut self) -> Action {
        self.state = State::ReadRun;
        let mut call = WorldCall::RunsGet(RunsGetInput {
            run_id: self.message.run_id.clone(),
            resolve_data: ResolveData::None,
        });
        if !self.ahead.is_empty() {
            call = self.after_ahead(call);
        }
        Action::Effects(vec![call])
    }

    fn take_key(&mut self, key: Option<Payload>) -> Result<(), String> {
        self.keys_read = true;
        if let Some(Payload(key)) = key {
            let key = <[u8; 32]>::try_from(&key[..])
                .map_err(|_| format!("the run's key is {} bytes, not 32", key.len()))?;
            self.keys = Some(RunKeys::new(&key));
        }
        Ok(())
    }

    /// Takes the result of an in-band `events.create`: `Err` holds the
    /// action that ends the delivery.
    fn written(
        &mut self,
        now: Timestamp,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Result<(), Action> {
        match result {
            Some(Ok(WorldResult::Event(result))) => {
                self.merge(*result);
                Ok(())
            }
            Some(Err(error)) => Err(self.refused(now, "events.create", &error)),
            _ => Err(retry("events.create returned no event")),
        }
    }

    /// Takes the result of an in-band `events.createBatch`. As the SDK
    /// does, a write the World already holds is no failure for an attribute
    /// write, nor, when `drain` is set for a run's end, for a step or
    /// wait, whose run may also have ended; an attribute write the World
    /// finds invalid fails the run.
    fn written_batch(
        &mut self,
        now: Timestamp,
        result: Option<Result<WorldResult, WorldError>>,
        drain: bool,
    ) -> Result<(), Action> {
        let single = self.batch_single;
        let call = if single {
            "events.create"
        } else {
            "events.createBatch"
        };
        let batch: EventBatchResult = match result {
            Some(Ok(WorldResult::EventBatch(batch))) if !single => batch,
            // A batch written as one event, alone; its answer or refusal is
            // the batch's one result.
            Some(Ok(WorldResult::Event(result))) if single => EventBatchResult {
                results: vec![Ok(*result)],
                events: Vec::new(),
                has_more: false,
                allocated: None,
            },
            Some(Err(error)) if single => EventBatchResult {
                results: vec![Err(error)],
                events: Vec::new(),
                has_more: false,
                allocated: None,
            },
            Some(Err(error)) => {
                for step in std::mem::take(&mut self.batch_starts).into_iter().flatten() {
                    self.start_refusals.insert(step, error.message.clone());
                }
                return Err(self.refused(now, call, &error));
            }
            _ => return Err(retry(format!("{call} returned no results"))),
        };
        // As the SDK's in-band writer, the batch advances the count by the
        // slots the World reports it allocated, or else by its events the
        // log did not hold when the batch was sent.
        let allocated = batch.allocated.unwrap_or_else(|| {
            batch
                .results
                .iter()
                .flatten()
                .map(|result| self.allocated(result))
                .sum()
        });
        self.in_band += allocated;
        let own: HashSet<EventId> = batch
            .results
            .iter()
            .flatten()
            .map(|result| result.appended().event_id.clone())
            .collect();
        self.merge_reported(batch.events, batch.has_more, |id| own.contains(id));
        let attributes = std::mem::take(&mut self.batch_attributes);
        self.note_start_refusals(&batch.results);
        let mut refusal = None;
        for (index, result) in batch.results.into_iter().enumerate() {
            let error = match result {
                Ok(result) => {
                    self.absorb(result);
                    continue;
                }
                Err(error) => error,
            };

            if refusal.is_some() {
                continue;
            }
            if attributes.get(index).copied().unwrap_or(false) {
                if error.sentinel == ENTITY_CONFLICT {
                    self.reload_log = true;
                    continue;
                }
                if validation_failure(&error) {
                    refusal = Some(Err(fatal_validation("setAttributes", &error)));
                    continue;
                }
            } else if drain && run_ended(&error) {
                continue;
            }
            refusal = Some(Ok(error));
        }
        match refusal {
            Some(Ok(error)) => Err(self.refused(now, call, &error)),
            Some(Err(failure)) => Err(self.fail_run(Some(now), failure, USER_ERROR)),
            None => Ok(()),
        }
    }

    /// Notes why the World refused each `step_started` the batch in
    /// flight wrote, from its `results`.
    fn note_start_refusals<T>(&mut self, results: &[Result<T, WorldError>]) {
        let starts = std::mem::take(&mut self.batch_starts);
        for (step, result) in starts.into_iter().zip(results) {
            if let (Some(step), Err(error)) = (step, result) {
                self.start_refusals.insert(step, error.message.clone());
            }
        }
    }

    /// Ends the delivery after the World refused a write as the SDK's
    /// replay does: a fence refusal asks for the message again, a
    /// transient failure is retried, a refusal that may mean the run ended
    /// under the delivery reads the run again, and anything else fails the
    /// run with the World's error.
    fn refused(&mut self, now: Timestamp, call: &str, error: &WorldError) -> Action {
        if error.sentinel == IN_BAND_SUPERSEDED {
            return self.superseded();
        }
        if retryable(error) {
            return crate::delivery::retry_call(call, error);
        }
        if run_ended(error) {
            self.state = State::RunEnded {
                error: Box::new(error.clone()),
            };
            return Action::Effects(vec![WorldCall::RunsGet(RunsGetInput {
                run_id: self.message.run_id.clone(),
                resolve_data: ResolveData::None,
            })]);
        }
        self.fail_world(now, error)
    }

    /// Logs that the run a refused write found ended under the replay, as
    /// the SDK's `runEndedUnderReplay` does before acknowledging: the run's
    /// status, or that reading it found it expired.
    fn log_run_ended(&mut self, read: (&str, JsonValue), error: &WorldError) {
        self.log(
            LogRecord::new(
                LogLevel::Info,
                "Run already finished during replay, skipping",
            )
            .with("workflowRunId", self.message.run_id.0.clone())
            .with_all([read, ("message", error.message.clone().into())]),
        );
    }

    /// Fails the run with a World error the SDK does not retry, as the
    /// SDK's replay records it: a plain error named after its class.
    fn fail_world(&mut self, now: Timestamp, error: &WorldError) -> Action {
        let error = world_error(error);
        // As the SDK's `failRun` logs the failure before its write.
        let name = error.name.clone().unwrap_or_else(|| error.r#type.clone());
        self.log(
            LogRecord::new(LogLevel::Error, "Error while running workflow").with_all([
                ("workflowRunId", self.message.run_id.0.clone().into()),
                ("errorCode", USER_ERROR.into()),
                ("errorName", name.into()),
                ("errorMessage", error.message.clone().into()),
                ("errorStack", error.stack().into()),
            ]),
        );
        self.fail_run(Some(now), error, USER_ERROR)
    }

    /// Takes the answer of one in-band write: advances the in-band count by
    /// the slots it allocated, then takes what it returned.
    fn merge(&mut self, result: EventResult) {
        self.in_band += self.allocated(&result);
        self.absorb(result);
    }

    /// The slots a write allocated: as the World reports it, or else, as
    /// the SDK infers it, one unless the log already held its event, which
    /// makes it an idempotent replay.
    fn allocated(&self, result: &EventResult) -> u64 {
        result
            .allocated
            .unwrap_or_else(|| u64::from(!self.log.holds(result.appended())))
    }

    /// Takes what a write's answer returned, without counting its slots.
    fn absorb(&mut self, result: EventResult) {
        if result.max_events.is_some() {
            self.world_max_events = result.max_events;
        }
        self.take_handoffs(&result.lock_handoffs);
        self.take_tick(result.lock_tick.as_ref());
        let event = result.appended().clone();
        let own = event.event_id.clone();
        self.merge_reported(result.events, result.has_more, |id| *id == own);
        self.note_committed(&event);
        self.own.insert(own);
        self.log.merge(event);
    }

    /// Merges the events a write reported from the slots it skipped, which
    /// `own` doesn't name: other writers' events. One the log didn't hold
    /// marks the log as holding events the workflow hasn't seen, and a
    /// report the World says is incomplete has the next pass read the log.
    fn merge_reported(
        &mut self,
        events: Vec<Event>,
        has_more: bool,
        own: impl Fn(&EventId) -> bool,
    ) {
        if has_more {
            self.reload_log = true;
        }
        for event in events {
            if own(&event.event_id) || self.log.holds(&event) {
                continue;
            }
            if !matches!(event.kind, EventKind::Noop) {
                self.unseen_events = true;
            }
            self.log.push(event);
        }
    }

    fn wrap(&mut self, text: &[u8]) -> Payload {
        let run = self.run.as_ref().expect("the run was read");
        wrap_payload(run, self.keys.as_ref(), self.codec, &mut self.entropy, text)
    }

    fn run(&self) -> &Run {
        self.run.as_ref().expect("the run was read")
    }

    /// Wraps a value the workflow produced, as `wrap`; on a sandboxed
    /// engine only encrypted, as the SDK writes its QuickJS VM's bytes.
    fn wrap_workflow_value(&mut self, text: &[u8]) -> Payload {
        if !self.sandboxed() {
            return self.wrap(text);
        }
        let encryption = self
            .keys
            .as_ref()
            .map_or(envelope::Encryption::None, envelope::Encryption::Run);
        Payload::from(envelope::wrap(
            text,
            envelope::Compression::None,
            encryption,
            &mut self.entropy,
        ))
    }

    /// Returns the run as workflow and step code see it. Its start is the
    /// run's `startedAt`, else its `run_started`, else the delivery's start,
    /// as the Workflow SDK's orchestrator takes it.
    fn run_info(&self) -> RunInfo {
        let started_at = self
            .log
            .events
            .iter()
            .find(|event| matches!(event.kind, EventKind::RunStarted(_)))
            .map_or(self.start.now, |event| event.created_at);
        run_info(&self.start, self.run(), started_at, self.keys.is_some())
    }

    fn message_id(&self) -> String {
        self.start.meta.message_id.clone()
    }

    fn list_events(&self, cursor: Option<String>) -> WorldCall {
        WorldCall::EventsList(EventsListInput {
            run_id: self.message.run_id.clone(),
            pagination: Pagination {
                cursor,
                ..Pagination::default()
            },
            ..EventsListInput::default()
        })
    }

    fn new_event(&self, kind: EventKind, correlation_id: String, now: Timestamp) -> NewEvent {
        NewEvent {
            kind,
            correlation_id,
            occurred_at: Some(now),
            consumed_through: None,
            spec_version: crate::protocol::SPEC_VERSION,
        }
    }

    /// The most events one write holds: one on a World without batches.
    fn batch_limit(&self) -> usize {
        if self.create_batch {
            MAX_BATCH_EVENTS
        } else {
            1
        }
    }

    /// Returns the in-band write of `event`, after the outcomes the
    /// workflow took ahead of their write.
    fn create_event(&mut self, event: NewEvent) -> WorldCall {
        let mut call = if self.ahead.is_empty() {
            self.event_call(event)
        } else {
            self.create_after_ahead(event)
        };
        let target = match (&mut call, &mut self.after_ahead) {
            (_, Some(WorldCall::EventsCreate(input))) => Some(input),
            (WorldCall::EventsCreate(input), _) => Some(input),
            _ => None,
        };
        if let Some(input) = target
            && let Some((report, true)) = &self.divergence_report
        {
            input.options.replay_divergence_count = Some(report.count);
            let skip = report
                .event_ids
                .len()
                .saturating_sub(MAX_REPORTED_DIVERGENCE_EVENT_IDS);
            input.options.replay_divergence_event_ids = report.event_ids[skip..].to_vec();
            self.divergence_report = None;
        }
        call
    }

    /// Returns the in-band write of `events`, after the outcomes the
    /// workflow took ahead of their write.
    fn create_batch(&mut self, events: Vec<NewEvent>) -> WorldCall {
        self.batch_attributes = events
            .iter()
            .map(|event| matches!(event.kind, EventKind::AttrSet(_)))
            .collect();
        self.batch_starts = events
            .iter()
            .map(|event| {
                matches!(event.kind, EventKind::StepStarted(_))
                    .then(|| event.correlation_id.clone())
            })
            .collect();
        // A lone write goes out as itself, never as a batch of one.
        self.batch_single = !self.create_batch || events.len() == 1;
        if self.batch_single {
            let event = events.into_iter().next().expect("a batch holds an event");
            return self.create_event(event);
        }
        if !self.ahead.is_empty() {
            return self.batch_after_ahead(events);
        }
        self.batch_call(events)
    }

    fn event_call(&self, event: NewEvent) -> WorldCall {
        WorldCall::EventsCreate(Box::new(EventsCreateInput {
            run_id: self.message.run_id.clone(),
            event,
            options: EventsCreateOptions {
                event_count: Some(self.committed_events() as u64),
                in_band: true,
                expected_seq_in_band: Some(self.in_band),
                ..Default::default()
            },
        }))
    }

    fn batch_call(&self, events: Vec<NewEvent>) -> WorldCall {
        WorldCall::EventsCreateBatch(EventsCreateBatchInput {
            run_id: self.message.run_id.clone(),
            in_band: true,
            expected_seq_in_band: Some(self.in_band),
            event_count: Some(self.committed_events() as u64),
            events,
        })
    }
}

impl Log {
    /// The run's creation data, when the log starts with it: its
    /// `run_created`, or a `run_started` at the first slot that carries it,
    /// which is how a World records a run its resilient start created (the
    /// SDK's `isRunCreationEvent`).
    pub(super) fn creation(&self) -> Option<&RunCreatedData> {
        let first = self.events.first()?;
        match &first.kind {
            EventKind::RunCreated(data) => Some(data),
            EventKind::RunStarted(Some(data)) if first.event_id.slot() == Some(1) => Some(data),
            _ => None,
        }
    }

    /// Reports whether the log holds nothing but the run's creation and
    /// start, attribute writes and noops, as a run's first steps find it.
    fn started_clean(&self) -> bool {
        self.events.iter().all(|event| {
            matches!(
                event.kind,
                EventKind::RunCreated(_)
                    | EventKind::RunStarted(_)
                    | EventKind::AttrSet(_)
                    | EventKind::Noop
            )
        })
    }

    /// The log positions the delivery holds or restored through.
    fn positions(&self) -> u64 {
        self.restored + (self.events.len() - self.hydrated) as u64
    }

    /// The log to read again: what a checkpoint restored with its hydrated
    /// events, else empty.
    fn fresh(&mut self) -> Log {
        let mut log = Log {
            restored: self.restored,
            base: self.base.clone(),
            ..Log::default()
        };
        for event in self.events.drain(..self.hydrated) {
            log.push(event);
        }
        log.hydrated = log.events.len();
        log
    }

    /// Puts events before the restored positions, which the delivery read
    /// by their correlation, at the start of the log.
    fn hydrate(&mut self, mut events: Vec<Event>) {
        events.retain(|event| {
            !self.events[..self.hydrated]
                .iter()
                .any(|known| known.event_id == event.event_id)
        });
        events.sort_by_key(|event| event.event_id.slot().unwrap_or(0));
        let count = events.len();
        let rest = self.events.split_off(self.hydrated);
        let mut prefix = std::mem::take(&mut self.events);
        prefix.extend(events);
        self.declarations.clear();
        for event in prefix.into_iter().chain(rest) {
            self.push(event);
        }
        self.hydrated += count;
    }

    /// Appends an event read in log order.
    fn push(&mut self, event: Event) {
        let declares = match &event.kind {
            EventKind::StepCreated(_)
            | EventKind::WaitCreated(_)
            | EventKind::HookCreated(_)
            | EventKind::HookConflict(_)
            | EventKind::RateCreated(_)
            | EventKind::RateAcquired(_)
            | EventKind::RateFailed(_)
            | EventKind::LockCreated(_)
            | EventKind::LockAcquired(_)
            | EventKind::LockFailed(_) => true,
            // An inline step's first step_started creates it.
            EventKind::StepStarted(data) => data.input.is_some(),
            EventKind::AttrSet(_) => attributes::workflow_write(&event),
            _ => false,
        };
        if declares && let Some(ulid) = event_correlation_ulid(&event) {
            self.declarations
                .entry(ulid.to_owned())
                .or_insert(self.events.len());
        }
        self.events.push(event);
    }

    /// Adds an event a write returned, unless the log holds it.
    fn merge(&mut self, event: Event) {
        if !self.holds(&event) {
            self.push(event);
        }
    }

    /// Whether the log holds the event: by its slot when its ID carries
    /// one, or else by its ID.
    fn holds(&self, event: &Event) -> bool {
        match event.event_id.slot() {
            Some(slot) => slot <= self.positions(),
            None => self
                .events
                .iter()
                .any(|known| known.event_id == event.event_id),
        }
    }
}

/// Splits events into the batches an orchestrator writes one after another, in
/// order: each holds at most `limit` events and
/// [`MAX_BATCH_BYTES`] bytes, and an event over the byte limit goes alone.
fn batch_chunks(events: Vec<NewEvent>, limit: usize) -> Vec<Vec<NewEvent>> {
    let mut chunks: Vec<Vec<NewEvent>> = Vec::new();
    let mut size = 0;
    for event in events {
        let bytes = BATCH_EVENT_ALLOWANCE + payload_size(&event.kind);
        let fits = chunks
            .last()
            .is_some_and(|chunk| chunk.len() < limit && size + bytes <= MAX_BATCH_BYTES);
        if !fits {
            chunks.push(Vec::new());
            size = 0;
        }
        size += bytes;
        chunks.last_mut().expect("a chunk was pushed").push(event);
    }
    chunks
}

/// Retries the delivery after a failed queue call.
fn retry_queue(call: &str, error: &WorldError) -> Action {
    crate::delivery::retry_call(call, error)
}

/// Whether a refused write may mean the run ended: a cancellation, or
/// another writer's terminal event, landed first, or the run passed its
/// retention.
pub(super) fn run_ended(error: &WorldError) -> bool {
    error.sentinel == ENTITY_CONFLICT || error.sentinel == RUN_EXPIRED
}

/// Whether the SDK retries a delivery for a World error rather than
/// failing the run: a throttle, a server failure, or a call that timed out
/// or never produced an answer.
pub(super) fn retryable(error: &WorldError) -> bool {
    error.sentinel == "throttled"
        || matches!(
            error.code,
            WorldErrorCode::ResourceExhausted
                | WorldErrorCode::Internal
                | WorldErrorCode::DeadlineExceeded
                | WorldErrorCode::Cancelled
        )
}

/// Whether the World refused a write as invalid, which no replay can fix.
pub(super) fn validation_failure(error: &WorldError) -> bool {
    error.code == WorldErrorCode::InvalidArgument
        || error.name.as_deref() == Some("AttributeValidationError")
}

/// The SDK's `FatalError` for a write the World refused as invalid, made
/// by `call`.
pub(super) fn fatal_validation(call: &str, error: &WorldError) -> ErrorRecord {
    ErrorRecord::typed(
        "FatalError",
        format!("{call} failed World validation: {}", error.message),
    )
    .with_cause(world_error(error))
}

/// A World error as the SDK records it: a plain error named after the
/// SDK's class for it.
pub(super) fn world_error(error: &WorldError) -> ErrorRecord {
    let name = error.name.clone().unwrap_or_else(|| {
        match error.sentinel.as_str() {
            ENTITY_CONFLICT | RUN_ALREADY_STARTED => "EntityConflictError",
            RUN_EXPIRED => "RunExpiredError",
            "too_early" => "TooEarlyError",
            "hook_conflict" => "HookConflictError",
            HOOK_NOT_FOUND => "HookNotFoundError",
            "run_not_found" => "WorkflowRunNotFoundError",
            _ => "WorkflowWorldError",
        }
        .to_owned()
    });
    // The World's own validation error has no cause; the SDK's error
    // classes write an undefined one.
    let cause = (name != "AttributeValidationError").then(|| Box::new(Cause::Undefined));
    ErrorRecord {
        cause,
        ..ErrorRecord::named(name, error.message.clone())
    }
}

/// What an event counts against [`MAX_BATCH_BYTES`] besides its allowance,
/// as the SDK's `creationBatchBytes`: the step input it carries.
fn payload_size(kind: &EventKind) -> usize {
    match kind {
        EventKind::StepCreated(data) => data.input.0.len(),
        EventKind::StepStarted(data) => data.input.as_ref().map_or(0, |input| input.0.len()),
        _ => 0,
    }
}

/// Returns the idempotency key of the message of a step: its ID and the
/// FNV-1a hash of its name's UTF-16 code units, in hexadecimal, as the
/// Workflow SDK keys it.
pub fn step_message_key(step_id: &str, name: &str) -> String {
    let mut hash: u32 = 0x811c_9dc5;
    for unit in name.encode_utf16() {
        hash ^= u32::from(unit);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    format!("{step_id}:{hash:08x}")
}

/// Returns the input a step message carries: the step's, when its run's
/// spec carries input on messages and it fits.
pub(super) fn carried_input(run: &Run, input: Option<&Payload>) -> Option<StepDispatchInput> {
    input
        .filter(|input| {
            run.spec_version >= SPEC_VERSION_SUPPORTS_CBOR_QUEUE_TRANSPORT
                && input.as_bytes().len() <= MAX_STEP_MESSAGE_INPUT_BYTES
        })
        .map(|input| StepDispatchInput {
            input: input.clone(),
        })
}

/// Returns the notice for the workflow that started `run`, after this
/// delivery wrote the run's end, as the Workflow SDK's `afterRunCompleted`
/// and `afterRunFailed` send it: to the hook `wkf_child_run_completion:` and
/// the parent's run ID, named by the run's execution context.
fn parent_notice(run: &Run, end: &EventKind) -> Option<crate::aside::ParentNotice> {
    let status = match end {
        EventKind::RunCompleted(_) => "completed",
        EventKind::RunFailed(_) => "failed",
        _ => return None,
    };
    let parent = run
        .execution_context
        .get(COMPLETION_PARENT_RUN_ID)
        .and_then(|parent| match parent {
            JsonValue::String(parent) if !parent.is_empty() => Some(parent.as_str()),
            _ => None,
        })?;
    let run_id = serde_json::to_string(run.run_id.as_str()).expect("a string serializes");
    let payload = format!(r#"[{{"runId":1,"status":2}},{run_id},"{status}"]"#);
    Some(crate::aside::ParentNotice {
        run_id: run.run_id.clone(),
        status,
        parent_run_id: RunId::from(parent),
        token: format!("{CHILD_RUN_COMPLETION_TOKEN_PREFIX}{parent}"),
        payload: payload.into_bytes(),
    })
}

/// The ULID of an event's correlation ID, which the run's seed drew.
fn event_correlation_ulid(event: &Event) -> Option<&str> {
    event.correlation_id.split_once('_').map(|(_, ulid)| ulid)
}

fn event_type_name(kind: &EventKind) -> &'static str {
    kind.event_type().as_str()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consumes_events_in_the_order_their_marks_give() {
        // The example of the SDK's consumptionOrder.
        let marks = [None, None, None, Some(3), None, Some(3), None];
        let events: Vec<Event> = marks
            .iter()
            .enumerate()
            .map(|(index, mark)| {
                let mut event: Event = serde_json::from_value(serde_json::json!({
                    "runId": "wrun_01J",
                    "eventId": format!("evnt_{:026}", index + 1),
                    "eventType": "noop",
                    "createdAt": 0,
                    "specVersion": 9,
                }))
                .unwrap();
                event.consumed_through = *mark;
                event
            })
            .collect();
        let order: Vec<u64> = replay::consumption_order(&events)
            .iter()
            .map(|&index| events[index].event_id.slot().unwrap())
            .collect();
        assert_eq!(order, [1, 2, 3, 4, 6, 5, 7]);
        let unmarked = &events[..3];
        assert_eq!(replay::consumption_order(unmarked).len(), 3);
    }

    #[test]
    fn keys_step_messages_as_the_sdk_does() {
        // From the SDK's stepDispatchIdempotencyKey.
        assert_eq!(
            step_message_key("step_01JQ8Z5K3M6G4WXDR51YHYTE1C", "charge"),
            "step_01JQ8Z5K3M6G4WXDR51YHYTE1C:c0ca2371"
        );
    }

    #[test]
    fn carries_input_that_fits_on_runs_that_take_it() {
        let run = test_run(SPEC_VERSION_SUPPORTS_CBOR_QUEUE_TRANSPORT);
        let fits = Payload::from(vec![0; MAX_STEP_MESSAGE_INPUT_BYTES]);
        let large = Payload::from(vec![0; MAX_STEP_MESSAGE_INPUT_BYTES + 1]);
        assert!(carried_input(&run, Some(&fits)).is_some());
        assert!(carried_input(&run, Some(&large)).is_none());
        let older = test_run(SPEC_VERSION_SUPPORTS_CBOR_QUEUE_TRANSPORT - 1);
        assert!(carried_input(&older, Some(&fits)).is_none());
    }

    #[test]
    fn a_run_without_a_spec_or_root_is_legacy_and_its_own_root() {
        let context = run_context(&test_run(0));
        assert_eq!(context.spec_version, crate::protocol::SPEC_VERSION_LEGACY);
        assert_eq!(context.root_run_id, "wrun_01J");
    }

    fn test_run(spec_version: u32) -> Run {
        serde_json::from_value(serde_json::json!({
            "runId": "wrun_01J",
            "workflowName": "order",
            "status": "running",
            "specVersion": spec_version,
            "createdAt": 1,
            "updatedAt": 1,
        }))
        .unwrap()
    }
}
