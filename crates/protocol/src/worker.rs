//! The worker protocol: how one delivery is executed.
//!
//! Three parties take part:
//!
//! - The **core**, a sans-IO state machine. It owns every rule of execution:
//!   reading the event log, deriving IDs from the run's seed, matching the
//!   workflow's commands against the log, detecting divergence, deciding
//!   retries, timers, hooks and inline steps, fencing writes, and wrapping
//!   values in payload envelopes. It does no I/O and calls no user code.
//! - The **host**, the language binding's driver loop. It feeds the core a
//!   delivery, makes the World calls the core asks for, and passes
//!   activations and step invocations to the SDK.
//! - The **SDK**, the language-facing library. It runs workflow code and step
//!   functions, serializes its language's values to devalue text, and keeps
//!   workflow code deterministic in its language's own way.
//!
//! A delivery runs as a loop. The host starts a machine with a
//! [`DeliveryStart`], then repeatedly asks it what [`Next`] and answers with
//! a [`HostInput`]:
//!
//! ```text
//! start(DeliveryStart)
//! loop {
//!     match next() {
//!         Effects(calls)  => make the World calls, answer EffectsCompleted with
//!                            their results
//!         Read(reads)     => (Store Worlds) read the records in the write's
//!                            transaction, opening it, and answer Store
//!         Commit(commit)  => (Store Worlds) commit the write, closing its
//!                            transaction, and answer Store
//!         Activate(act)   => SDK applies the jobs to the workflow it holds, or to
//!                            a new one when the first job is StartWorkflow,
//!                            and runs workflow code until it can make no
//!                            progress, sending Commands as it goes, each
//!                            answered at once by a CommandReply, then
//!                            answer Yield
//!         AwaitSteps(new) => SDK starts each new step function alongside those
//!                            already running, then answers StepsCompleted
//!                            once at least one has returned, or Woke at
//!                            `until` or when the run's log grows
//!         Done{outcome}   => resume the parent's hook if asked, then
//!                            acknowledge or redeliver the message; stop
//!     }
//! }
//! ```
//!
//! [`Command`]s are synchronous because workflow code needs their answers at
//! once: a step's ID, a hook's token, random bytes. Everything that waits on
//! the outside world arrives later as a [`Job`] in an [`Activation`].
//!
//! Across the C ABI and WebAssembly every message is CBOR.

use serde::{Deserialize, Serialize};

use crate::entities::{AttributeChange, HookForceClaim};
use crate::ids::{HookId, RunId, StepId, WaitId};
use crate::payload::{EncodedValue, Payload};
use crate::queue::{QueueMeta, QueuePayload, WorkflowInvokePayload};
use crate::rules::RulesRead;
use crate::store::{StoreAnswer, StoreCommit, StoreConfig};
use crate::time::{Millis, Timestamp};
use crate::world::{Capabilities, WorldCall, WorldError, WorldResult};

#[cfg(doc)]
use crate::world::Features;

/// Starts the machine for one delivery.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct DeliveryStart {
    /// The worker protocol version the host speaks; the core refuses
    /// another.
    pub protocol_version: u32,
    /// The delivered message: a run's or a lock tick. The host answers a
    /// health check itself.
    pub message: QueuePayload,
    /// The delivery, as the queue describes it. Its `queueName` names the
    /// message's workflow and the queues the core sends to.
    pub meta: QueueMeta,
    /// The host's current time.
    pub now: Timestamp,
    /// 32 random bytes from the host, which seed the core's nonces and
    /// ephemeral keys when it encrypts payloads. Workflow code never sees
    /// them: its randomness comes from the run's seed.
    pub entropy: Payload,
    /// The deployment whose code the host runs; empty when the World has no
    /// deployments.
    #[serde(default)]
    pub deployment_id: String,
    /// The environment the host's World writes in, such as Vercel's
    /// `production` or `preview`; empty when the World has no environments.
    /// A run's first message from a client in another environment is
    /// acknowledged without running it, so the run isn't created twice.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub environment: String,
    /// What the World supports: the Workflow SDK World's `capabilities`
    /// object as the World declares it. The core reads it as the SDK does,
    /// tolerantly: an unknown key is ignored and a malformed one reads as
    /// unsupported.
    #[serde(default)]
    pub capabilities: Capabilities,
    /// The World's methods, by their dotted names in the Workflow SDK's
    /// World (`events.createBatch`, `runs.getMany`), from which the core
    /// takes the optional members it uses ([`Features::from_methods`]).
    #[serde(default)]
    pub methods: Vec<String>,
    /// The furthest ahead the World's queue takes a message, when it has a
    /// limit, which caps the hops a wait's timer takes. Unset, the World's
    /// queue takes a message due any time ahead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_queue_delay_ms: Option<Millis>,
    /// When the World is a Store World: how it is configured. The core then
    /// decides the delivery's writes (`events.create`, `events.createBatch`,
    /// `locks.tick`) itself, asking the host to read and commit them on the
    /// Store with [`Next::Read`] and [`Next::Commit`], instead of making
    /// them as World calls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store: Option<StoreConfig>,
    /// What the SDK has registered, so the core fails a run or step that
    /// names something unknown without activating the SDK.
    pub registry: Registry,
    /// Execution limits; defaults apply to unset fields.
    #[serde(default)]
    pub limits: Limits,
}

impl DeliveryStart {
    /// The delivered run message, when it is one.
    pub fn invoke(&self) -> Option<&WorkflowInvokePayload> {
        self.message.invoke()
    }
}

/// The workflows and steps an SDK has registered.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Registry {
    /// Workflow names.
    pub workflows: Vec<String>,
    /// Steps. A step delivery runs a step by its name alone, without
    /// replaying its workflow, as the Workflow SDK does.
    pub steps: Vec<RegisteredStep>,
}

/// A step an SDK has registered.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RegisteredStep {
    /// The step's name.
    pub name: String,
    /// Retries after the first attempt; 3 when unset, as in the Workflow
    /// SDK. A step's retries come from its registration, never from the
    /// call that scheduled it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_retries: Option<u32>,
}

/// Execution limits.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Limits {
    /// The most steps an orchestrator runs inline before handing the rest to
    /// step deliveries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_inline_steps: Option<u32>,
    /// How long an orchestrator keeps running steps inline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_inline_steps_duration: Option<Millis>,
    /// How long before the end of `max_inline_steps_duration` an
    /// orchestrator stops starting steps inline, so the steps it started can
    /// finish within it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inline_step_deadline_margin: Option<Millis>,
    /// How many inline results an orchestrator hands to the workflow ahead of
    /// their writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_ahead_depth: Option<u32>,
    /// How long one replay may run before the delivery gives up.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_timeout: Option<Millis>,
    /// The most events a run may record. It only lowers the World's own
    /// ceiling, the `maxEvents` of a log page or a `run_started` write, and
    /// applies alone when the World reports none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_events: Option<u32>,
    /// The most deliveries of a message before the core gives up on it: 48,
    /// and a lower value only lowers it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_deliveries: Option<u32>,
    /// How many times a delivery that reached a deployment other than its
    /// run's queues its message again before the run fails: 3 by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployment_mismatch_max_retries: Option<u32>,
    /// How far ahead a rate limit call's slot may be for an orchestrator to
    /// wait for it in the delivery with [`Next::Wait`] instead of ending and
    /// leaving it to the call's timer: 5 seconds by default, as the Workflow
    /// SDK's `WORKFLOW_ORCHESTRATOR_RATE_WAIT_MS`. `0` turns it off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_wait: Option<Millis>,
    /// The longest hop of a wait's timer, as the Workflow SDK's
    /// `WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS` sets it: 23 hours
    /// unset ([`WAIT_CONTINUATION_MAX_DELAY_MS`]). A World's
    /// [`DeliveryStart::max_queue_delay_ms`] caps it.
    ///
    /// [`WAIT_CONTINUATION_MAX_DELAY_MS`]: crate::world::WAIT_CONTINUATION_MAX_DELAY_MS
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_continuation_max_delay: Option<Millis>,
    /// How close to due an open wait is, at most, for a delivery that may
    /// hold a coalesced timer to arm it whatever its chain, below the 5
    /// seconds it always is, as the Workflow SDK's
    /// `WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS` sets it: 2 seconds
    /// when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub near_elapsed_wait_threshold: Option<Millis>,
}

/// What the machine needs next.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Next {
    /// World calls to make. They are independent: the host may make them
    /// concurrently, and answers them with [`HostInput::EffectsCompleted`],
    /// all at once or as they finish. Until all are answered, the machine
    /// lists those not yet answered.
    Effects {
        /// The calls.
        effects: Vec<Effect>,
    },
    /// Records to read on the Store, in the transaction of the write the
    /// core decides, which the first read of it opens. The host answers
    /// with [`HostInput::Store`].
    Read {
        /// The reads.
        reads: Vec<RulesRead>,
    },
    /// A write to commit on the Store, closing its transaction. The host
    /// answers with [`HostInput::Store`].
    Commit {
        /// The commit.
        commit: StoreCommit,
    },
    /// Workflow code to run. The host answers with [`HostInput::Yield`],
    /// and keeps the workflow for the delivery's next activation.
    Activate(Activation),
    /// Step functions to run. The host starts each step in `start`
    /// alongside the steps it already runs for the machine, then waits until
    /// at least one of them returns, and answers with
    /// [`HostInput::StepsCompleted`] holding every step that returned. It
    /// answers [`HostInput::Woke`] instead when `until` passes first, or
    /// sooner when it learns the run's log grew; the steps run on, and a
    /// step that returns meanwhile is held for the next `AwaitSteps`. Step
    /// code sends its commands with [`StepCommand`] while it runs.
    AwaitSteps {
        /// The steps to start.
        start: Vec<StepInvocation>,
        /// When the machine goes on without a step returning, if ever.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        until: Option<Timestamp>,
    },
    /// Nothing to do before `until`. The host waits, then answers with
    /// [`HostInput::Woke`]; it may answer sooner when it learns the run's
    /// log grew.
    Wait {
        /// When the machine goes on.
        until: Timestamp,
    },
    /// The delivery is over.
    Done {
        /// What to do with the message.
        outcome: DeliveryOutcome,
        /// The resume the host makes before it acknowledges, when this
        /// delivery ended a run another workflow started.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        notify_parent: Option<ParentNotice>,
        /// Why the delivery discarded its message without running it, which
        /// the host logs as an error.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        refusal: Option<String>,
    },
}

/// Tells the workflow that started a run that the run ended, through the
/// parent's child-run completion hook. The host resumes the hook by its
/// token with the payload, as the client's hook resume does, and never fails
/// the delivery for it: a hook or run that is gone ends the notice, and a
/// conflict or retryable failure is tried again after 250 ms, 1 s, 3 s and
/// 6 s before the host logs it and gives up.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ParentNotice {
    /// The parent run.
    pub parent_run_id: RunId,
    /// The token of the parent's child-run completion hook.
    pub token: String,
    /// The hook's payload, `{ runId, status }`.
    pub payload: EncodedValue,
}

/// One World call the machine asks for.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Effect {
    /// Identifies the call in its answer.
    pub id: EffectId,
    /// The call.
    pub call: WorldCall,
}

/// Identifies an effect within one delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct EffectId(pub u32);

/// A message from the host to the machine.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HostMessage {
    /// The host's current time.
    pub now: Timestamp,
    /// The message.
    pub input: HostInput,
}

/// The host's answer to [`Next`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum HostInput {
    /// The results of effects, at least one.
    EffectsCompleted {
        /// The effects that finished since the last answer.
        completed: Vec<EffectCompletion>,
    },
    /// The workflow ran as far as it could.
    Yield {
        /// Where it stopped.
        result: WorkflowYield,
    },
    /// Step functions returned.
    StepsCompleted {
        /// The steps that returned since the last answer, at least one.
        completed: Vec<StepCompletion>,
    },
    /// The Store's answer to [`Next::Read`] or [`Next::Commit`].
    Store {
        /// The answer.
        answer: StoreAnswer,
    },
    /// The wait is over.
    Woke {
        /// The host woke the machine early because another writer appended
        /// to the run's log, which the machine then reads again.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        log_grew: bool,
    },
}

/// The result of one effect.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EffectCompletion {
    /// The effect.
    pub id: EffectId,
    /// Its result.
    #[serde(with = "crate::result")]
    #[cfg_attr(
        feature = "schema",
        schemars(with = "crate::result::Wire<WorldResult, WorldError>")
    )]
    pub result: Result<WorldResult, WorldError>,
}

/// Workflow code for the SDK to run: jobs to apply, in order, before running
/// the workflow until it can make no more progress.
///
/// The SDK holds one workflow per delivery between activations, parked where
/// it last yielded. An activation whose first job is [`Job::StartWorkflow`]
/// replays the run from its start: the SDK discards the workflow it holds
/// and calls the workflow function again. Every other activation holds only
/// the jobs that came since the last one, which the SDK applies to the
/// workflow it holds.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Activation {
    /// The jobs, in event-log order. The SDK applies each in turn and lets
    /// the workflow code it unblocks run before applying the next, so
    /// concurrent awaits resolve in the order the log recorded them.
    pub jobs: Vec<Job>,
}

/// What workflow code may read about its run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunInfo {
    /// The run's ID.
    pub run_id: RunId,
    /// The run's workflow.
    pub workflow_name: String,
    /// The run's deployment.
    #[serde(default)]
    pub deployment_id: String,
    /// When the run started, which workflow and step code read as
    /// `workflowStartedAt`.
    pub started_at: Timestamp,
    /// The first run of the run's lineage, which step code reads.
    pub root_run_id: RunId,
}

/// One thing that happened to the workflow. Each job carries `at`, the replay
/// clock: workflow code that reads the time after the job sees `at`, so every
/// replay reads the same times.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Job {
    /// Discard the workflow the SDK holds for this delivery, if any, and
    /// call the workflow function from its start: the replay of the run
    /// from its log. The first activation of a delivery starts with it, and
    /// so does an activation after the core found the workflow it holds
    /// out of step with the log; no other job is ever first.
    StartWorkflow {
        /// The replay clock: the run's creation time.
        at: Timestamp,
        /// The workflow's argument list.
        input: EncodedValue,
        /// The run.
        run: RunInfo,
    },
    /// A step finished.
    ResolveStep {
        /// The replay clock.
        at: Timestamp,
        /// The step.
        step_id: StepId,
        /// Its return value, or its error.
        #[serde(with = "crate::result")]
        #[cfg_attr(
            feature = "schema",
            schemars(with = "crate::result::Wire<EncodedValue, EncodedValue>")
        )]
        result: Result<EncodedValue, EncodedValue>,
    },
    /// A wait is due.
    FireWait {
        /// The replay clock.
        at: Timestamp,
        /// The wait.
        wait_id: WaitId,
    },
    /// A hook's creation is recorded: it holds its token. Settles what
    /// waits on the creation, such as the SDK's `hook.getConflict()`.
    HookCreated {
        /// The replay clock.
        at: Timestamp,
        /// The hook.
        hook_id: HookId,
    },
    /// A hook received a payload. A hook may receive many.
    HookReceived {
        /// The replay clock.
        at: Timestamp,
        /// The hook.
        hook_id: HookId,
        /// The payload; a webhook's is its request.
        payload: EncodedValue,
    },
    /// A hook could not claim its token because another run holds it.
    HookConflict {
        /// The replay clock.
        at: Timestamp,
        /// The hook.
        hook_id: HookId,
        /// The run that holds the token.
        conflicting_run_id: RunId,
    },
    /// A hook lost its token to another hook's forced claim; it receives no
    /// more payloads.
    HookClaimed {
        /// The replay clock.
        at: Timestamp,
        /// The hook.
        hook_id: HookId,
        /// The hook that took the token.
        claimed_by: HookForceClaim,
    },
    /// An attribute write the workflow made is recorded. It does not move
    /// the replay clock.
    AttributesSet {
        /// The write.
        attributes_id: String,
    },
    /// A rate limit call goes ahead.
    RateAcquired {
        /// The replay clock.
        at: Timestamp,
        /// The call.
        rate_id: String,
    },
    /// A rate limit call's slot is past its longest wait; the SDK rejects
    /// the call with its `RateLimitMaxWaitError`.
    RateFailed {
        /// The replay clock.
        at: Timestamp,
        /// The call.
        rate_id: String,
        /// The slot that was too late, when the World said.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        acquire_at: Option<Timestamp>,
    },
    /// A lock call holds a slot. The SDK resolves the call with the slot,
    /// held from then until workflow code releases it.
    LockAcquired {
        /// The replay clock.
        at: Timestamp,
        /// The call.
        lock_id: String,
        /// The slot's fencing token.
        fencing_token: u64,
        /// When the slot's lease runs out.
        lease_expires_at: Timestamp,
    },
    /// A lock call ended without holding a slot; the SDK rejects the call
    /// with the error its reason names.
    LockFailed {
        /// The replay clock.
        at: Timestamp,
        /// The call.
        lock_id: String,
        /// Why, as the World recorded it.
        reason: String,
        /// The most concurrency the World accepts, with
        /// `concurrency_too_high`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_concurrency: Option<u64>,
    },
    /// A held slot was given back; the SDK resolves the release.
    LockReleased {
        /// The replay clock.
        at: Timestamp,
        /// The call.
        lock_id: String,
        /// Whether the slot was still held.
        released: bool,
        /// Whether its lease had run out.
        lease_expired: bool,
    },
    /// The run was cancelled. Workflow code sees cancellation where it
    /// awaits.
    Cancel {
        /// The replay clock.
        at: Timestamp,
        /// Why, when the canceller said.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        reason: String,
    },
}

/// A durable operation workflow code declares. The machine answers each at
/// once with a [`CommandReply`]. Commands must be sent in the order the
/// workflow code reaches them; that order is what replay matches against the
/// log.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Command {
    /// Declare a step call.
    ScheduleStep {
        /// The step's registered name.
        name: String,
        /// The step's argument list.
        input: EncodedValue,
        /// Whether the orchestrator may run the step itself.
        #[serde(default)]
        inline: InlinePolicy,
        /// The `SerializationError` the step's arguments failed to
        /// serialize with, as devalue text. The core then records the step
        /// as failed with it, as the SDK does, and doesn't read `input`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_error: Option<EncodedValue>,
    },
    /// Declare a timer.
    Sleep {
        /// When it is due. The SDK turns a duration into a time with the
        /// replay clock.
        until: Timestamp,
    },
    /// Declare a hook.
    CreateHook {
        /// The token to claim; the machine draws one from the run's seed
        /// when unset.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token: Option<String>,
        /// The hook's metadata.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<EncodedValue>,
        /// HTTP requests to the hook's URL resume it.
        #[serde(default)]
        webhook: bool,
        /// Take the token from the run that holds it.
        #[serde(default)]
        force: bool,
        /// The SDK made the hook for itself, such as an abort signal's or a
        /// parent's child-run completion hook: written as `isSystem`.
        #[serde(default)]
        system: bool,
        /// Reserve the token until this time.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token_retention_until: Option<Timestamp>,
    },
    /// Release a hook's token.
    DisposeHook {
        /// The hook.
        hook_id: HookId,
    },
    /// The workflow waits on a hook's creation, such as with the SDK's
    /// `hook.getConflict()`: the orchestrator that records the creation replays
    /// again so the workflow sees it.
    AwaitHookCreation {
        /// The hook.
        hook_id: HookId,
    },
    /// Change the run's attributes. An SDK sends no command for an empty
    /// change. Step code sends it while its step runs too: the reply is
    /// then a [`CommandReply::Call`] with the out-of-band write to make.
    SetAttributes {
        /// The changes, applied in order.
        changes: Vec<AttributeChange>,
        /// Permits keys with the reserved `$` prefix.
        #[serde(default)]
        allow_reserved_attributes: bool,
    },
    /// Make a rate limit call: go ahead once the key lets the call through.
    /// The SDK turns its duration options into milliseconds and times.
    RateLimit {
        /// The rate limit's key.
        key: String,
        /// The calls the key lets through per period.
        limit: u64,
        /// The period, in milliseconds.
        period_ms: u64,
        /// The latest the call waits: the replay clock plus its longest
        /// wait, at most 30 days.
        expires_at: Timestamp,
        /// The calls the key may save up.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        burst: Option<u64>,
        /// Permits keys with the reserved `$` prefix.
        #[serde(default)]
        allow_reserved_key: bool,
    },
    /// Make a lock call: hold one of the key's slots.
    Lock {
        /// The lock's key.
        key: String,
        /// How many calls may hold the key at once.
        #[serde(default = "default_lock_concurrency")]
        concurrency: u64,
        /// How long a held slot lasts, in milliseconds.
        #[serde(default = "default_lock_lease")]
        lease_ttl_ms: u64,
        /// Permits keys with the reserved `$` prefix.
        #[serde(default)]
        allow_reserved_key: bool,
    },
    /// Give back the slot a lock call holds.
    ReleaseLock {
        /// The call.
        lock_id: String,
    },
    /// Draw values in [0, 1) from the run's seed, as `Math.random` does in
    /// the Workflow SDK. Workflow code's randomness, IDs and tokens all come
    /// from one generator, so draws must go through the machine in order. A
    /// random byte is the floor of a value times 256.
    Random {
        /// How many values.
        count: u32,
    },
    /// Draw the next ULID from the run's seed, as the SDK's
    /// `generateUlid` does for the IDs its abort signals name. It advances
    /// the stream the run's correlation IDs come from.
    Ulid,
}

/// Whether an orchestrator may run a step's attempts itself.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum InlinePolicy {
    /// Inline within the orchestrator's limits.
    #[default]
    Auto,
    /// Inline regardless of the limits.
    Always,
    /// Always a step delivery.
    Never,
}

/// The machine's answer to a [`Command`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum CommandReply {
    /// The step's ID, which its [`Job::ResolveStep`] names.
    StepScheduled {
        /// The step.
        step_id: StepId,
    },
    /// The wait's ID, which its [`Job::FireWait`] names.
    WaitScheduled {
        /// The wait.
        wait_id: WaitId,
    },
    /// The hook's ID and the token it claims.
    HookCreated {
        /// The hook.
        hook_id: HookId,
        /// Its token.
        token: String,
    },
    /// The rate limit call's ID, which its jobs name.
    RateScheduled {
        /// The call.
        rate_id: String,
    },
    /// The lock call's ID, which its jobs and its release name.
    LockScheduled {
        /// The call.
        lock_id: String,
    },
    /// The drawn values.
    Random {
        /// The values, in draw order.
        values: Vec<f64>,
    },
    /// The drawn ULID.
    Ulid {
        /// The ULID.
        ulid: String,
    },
    /// The attribute write's ID, which its [`Job::AttributesSet`] names.
    AttributesScheduled {
        /// The write.
        attributes_id: String,
    },
    /// The command is invalid; the SDK throws an error with the message
    /// where the workflow made the call: a `RangeError` for a rate limit
    /// or lock call, a `FatalError` otherwise.
    Rejected {
        /// Why.
        message: String,
    },
    /// The World call that carries out a command step code sent: the host
    /// makes it, and its result is the answer step code awaits.
    Call {
        /// The call.
        call: Box<WorldCall>,
    },
    /// The command was accepted.
    Ok,
    /// The command does not match what the run's log recorded at this point,
    /// so workflow code is not deterministic or changed under a running run.
    /// The SDK stops running workflow code and yields; the machine replays
    /// again from a fresh read of the log.
    Diverged {
        /// What the log recorded and what the replay reached.
        reason: String,
    },
}

/// Where the workflow stopped.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum WorkflowYield {
    /// It waits on jobs it has not received. The SDK keeps it, parked, for
    /// the delivery's next activation.
    Blocked,
    /// It returned.
    Completed {
        /// The return value.
        output: EncodedValue,
    },
    /// It threw or returned an error, which fails the run.
    Failed {
        /// The error.
        error: EncodedValue,
    },
    /// The SDK stopped after a [`CommandReply::Diverged`].
    Stopped,
}

/// A step attempt for the SDK to run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StepInvocation {
    /// The run.
    pub run: RunInfo,
    /// The step.
    pub step_id: StepId,
    /// The step's registered name.
    pub step_name: String,
    /// The step's argument list, as recorded: an inline attempt runs with the
    /// recorded input too, never the workflow's own value.
    pub input: EncodedValue,
    /// This attempt, from 1.
    pub attempt: u32,
    /// The most attempts the step gets.
    pub max_attempts: u32,
    /// When the step's first attempt started.
    pub started_at: Timestamp,
    /// Reports that the orchestrator runs the attempt inline.
    pub inline: bool,
}

/// A step attempt that returned.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StepCompletion {
    /// The step.
    pub step_id: StepId,
    /// How the attempt ended.
    pub outcome: StepOutcome,
}

/// A command step code sends while its step runs, naming the step.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StepCommand {
    /// The running step.
    pub step_id: StepId,
    /// The command.
    pub command: Command,
}

/// How a step attempt ended.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum StepOutcome {
    /// The step returned.
    Completed {
        /// The return value.
        output: EncodedValue,
    },
    /// The step threw or returned an error.
    Failed {
        /// The error.
        error: EncodedValue,
        /// The error's message, which the core quotes when it fails the step
        /// for using its attempts.
        #[serde(default)]
        message: String,
        /// The error is fatal: no retry.
        #[serde(default)]
        fatal: bool,
        /// When to retry, when the error asked for a time.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_after: Option<Timestamp>,
    },
}

/// How a delivery ended, which tells the host what to do with its message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum DeliveryOutcome {
    /// Acknowledge the message.
    Ack,
    /// Deliver the same message again after `after`; zero is a handoff.
    Redeliver {
        /// The delay.
        after: Millis,
    },
    /// The delivery failed; the World retries it as its queue retries
    /// failures.
    Retry {
        /// Why.
        message: String,
    },
}

/// A lock call's concurrency when it names none.
pub const DEFAULT_LOCK_CONCURRENCY: u64 = 1;

/// A lock call's lease when it names none: an hour.
pub const DEFAULT_LOCK_LEASE_MS: u64 = 60 * 60 * 1000;

fn default_lock_concurrency() -> u64 {
    DEFAULT_LOCK_CONCURRENCY
}

fn default_lock_lease() -> u64 {
    DEFAULT_LOCK_LEASE_MS
}
