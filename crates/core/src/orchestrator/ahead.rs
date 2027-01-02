//! Running ahead of the delivery's own writes.
//!
//! When an inline attempt returns, its outcome is written at once and the
//! workflow takes it before the World answers: the log holds the outcome at
//! the slot the write will take, and the replay and the write run side by
//! side. What the workflow then decides (its next inline steps) is written
//! the same way behind it, and those steps' bodies start before their
//! creations commit. This is the Workflow SDK's run-ahead
//! (`runtime/spec9/run-ahead.ts`, `in-band-writer.ts`).
//!
//! The delivery's run-ahead writes go out through a [`Channel`], one on the
//! wire at a time, since each carries the fence the one before it moved. On
//! a World whose batches stop at a refused outcome (one that declares
//! `batchOutcomeBarrier`, and every Store World, whose writes the core
//! decides), those waiting behind the one on the wire join one batch. Every
//! other in-band write of the delivery, a full read of its log and its end
//! wait until the channel is empty.
//!
//! A read of the log's tail goes out beside the channel's writes, as the SDK's
//! `loadAfter`, and an attempt that returns while it is out is written at
//! once. The page may then hold an event at a slot the log has a write ahead
//! at. That write's own commit is left to its answer, and another writer's
//! event has the channel empty before the log is taken up again. Either way
//! the next read starts where this one did.
//!
//! The workflow runs ahead only at a boundary where no other writer can
//! change what it does next ([`Observation::inert`]): every open step runs
//! in this delivery, the workflow waits on no open hook, and no wait is
//! about to fall due. With speculative decisions
//! ([`OrchestratorDelivery::speculative_decisions`]) every boundary is one:
//! a replay takes another writer's event where this delivery did, by the
//! marks of its writes. Before a boundary that is not inert decides
//! anything, the channel empties.
//!
//! The World may give a write another slot than the one the workflow took
//! it at, when another writer's event landed first. The log then takes the
//! slots the World gave, and the `node` workflow goes on when it consumed
//! the same events in the same order, or starts over from the log. A
//! sandboxed engine can't take back what it consumed: its delivery
//! continues from a fresh load, with no run-ahead. A write the World
//! refused, or answered in a way that breaks what the workflow read ahead,
//! stops the channel, and the delivery with it writes nothing more from
//! what it decided.

use crate::hash::HashSet;
use crate::ordered::sort_by_number;
use std::collections::VecDeque;

use super::inline::{InlineRun, LogStep, runnable, step_telemetry};
use super::timers::HANDOFF;
use super::{
    BATCH_EVENT_ALLOWANCE, IN_BAND_SUPERSEDED, MAX_BATCH_BYTES, OrchestratorDelivery, Pass,
    SPECULATIVE_BATCH_EVENTS, State, Then, event_type_name, payload_size, stamped_spec,
};
use crate::delivery::{Action, Appended, devalue_text};
use crate::protocol::event::{CreateEventRequest, Event, EventKind, EventType, StepResultData};
use crate::protocol::ids::EventId;
use crate::protocol::status::Status;
use crate::protocol::time::Timestamp;
use crate::protocol::value::Value as JsonValue;
use crate::protocol::worker::{
    ABORT_TOKEN_PREFIX, CHILD_RUN_COMPLETION_TOKEN_PREFIX, LogLevel, LogRecord, PushedEvent,
    StepOutcome,
};
use crate::protocol::world::{
    EventBatchResult, EventResult, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use crate::resend::{self, Attempt};
use crate::step::{AttemptResult, attempt_result, start_not_confirmed};

/// The execution context key of the engine a run records, as the SDK's
/// `workflowVm`.
const WORKFLOW_VM: &str = "workflowVm";
/// The execution context key of a run's own setting for speculative
/// decisions, as the SDK's `SPECULATIVE_DECISIONS_CONTEXT_KEY`.
pub(crate) const SPECULATIVE_DECISIONS: &str = "allowSpeculativeDecisions";

/// How many outcomes a delivery runs ahead of when the limits leave it
/// unset, as the SDK's `RUN_AHEAD_DEPTH`.
const RUN_AHEAD_DEPTH: u32 = 10;
/// The most outcomes a delivery runs ahead of, as the SDK's
/// `MAX_RUN_AHEAD_DEPTH`.
const MAX_RUN_AHEAD_DEPTH: u32 = 16;
/// How many times a delivery whose run-ahead stopped continues in place, as
/// the SDK's `MAX_RUN_AHEAD_RESTARTS`.
const MAX_RUN_AHEAD_RESTARTS: u32 = 1;
/// How long after now an open wait counts as about to fall due, when the
/// limits leave it unset, and the least it may be, as the SDK's
/// `OPEN_WAIT_CLOCK_SKEW_MS` and `MIN_RUN_AHEAD_WAIT_ALLOWANCE_MS`.
const OPEN_WAIT_CLOCK_SKEW: i64 = 30_000;
const MIN_WAIT_ALLOWANCE: i64 = 1_000;

/// One run-ahead write: an outcome, or the creation of the steps of a
/// boundary.
struct Write {
    events: Vec<CreateEventRequest>,
    creation: bool,
    /// The `run_started` of a turbo delivery.
    start: bool,
    /// The slots the workflow took the events at.
    slots: Vec<u64>,
    /// The open hooks the boundary's workflow waited on, and the steps the
    /// delivery ran at it: another writer's event of the first, or of a
    /// step not among the second, would have changed what it did.
    sensitive_hooks: HashSet<String>,
    self_steps: HashSet<String>,
    /// The boundary it was decided at, by its count.
    boundary: u32,
}

/// The delivery's run-ahead writes that no World answered yet.
#[derive(Default)]
pub(super) struct Channel {
    /// The groups waiting to go out, each one write on the wire.
    queued: VecDeque<Vec<Write>>,
    /// The group on the wire.
    sending: Option<Vec<Write>>,
    /// Which of its events the World named before it answered.
    echoed: HashSet<usize>,
    /// The World's answer to it, until the workflow the host runs yields.
    answered: Option<Result<WorldResult, WorldError>>,
    /// The rate limit calls' writes that go out behind the last group in its
    /// batch, whose answer the delivery waits for.
    joined: Vec<CreateEventRequest>,
    /// How many of them the write on the wire holds.
    joined_sending: usize,
    /// What the World answered them.
    joined_answer: Option<EventBatchResult>,
    /// Why the channel stopped.
    failure: Option<Failure>,
}

/// Why the delivery's run-ahead stopped.
enum Failure {
    /// The SDK's `RunAheadStopError`, with its reason.
    Stopped(String),
    /// Another writer's event may have changed what the workflow did, for
    /// this reason: what it decided is written no more, but the outcomes of
    /// steps whose start is in the log are.
    Hazard(String),
    /// The World gave a write another slot than the one a sandboxed engine
    /// took it at, which it can't take back: nothing more is decided ahead,
    /// and the writes already decided go out.
    Displaced(String),
    /// The World refused the write.
    Refused(Box<WorldError>),
    /// The World refused the `run_started` the delivery writes beside its
    /// first steps.
    Start(Box<WorldError>),
}

impl Channel {
    /// Reports whether a write is on the wire or waits to go out.
    pub(super) fn busy(&self) -> bool {
        self.sending.is_some() || !self.queued.is_empty()
    }

    /// Reports whether the workflow took an event no World answered yet: a
    /// write other than the `run_started` of a turbo delivery, which no
    /// workflow reads.
    pub(super) fn speculates(&self) -> bool {
        self.writes().any(|write| !write.start)
    }

    /// Reports whether the World has yet to answer the `run_started` of a
    /// turbo delivery.
    pub(super) fn starts_run(&self) -> bool {
        self.writes().any(|write| write.start)
    }

    /// The writes of the channel, in order.
    fn writes(&self) -> impl Iterator<Item = &Write> {
        self.sending.iter().chain(&self.queued).flatten()
    }

    /// How many of the log's last events the World has not confirmed.
    pub(super) fn pending(&self) -> usize {
        self.writes().map(|write| write.events.len()).sum()
    }
}

/// What a boundary observes of other writers, as the SDK's
/// `OutOfBandObservation`.
#[derive(Clone, Debug, Default)]
pub(super) struct Observation {
    pub(super) observed_hooks: usize,
    pub(super) unknown_hooks: usize,
    pub(super) abort_signal_hooks: usize,
    pub(super) system_hooks: usize,
    pub(super) external_steps: usize,
    pub(super) wait_due: bool,
    /// Another writer can't change what the workflow does next, or its
    /// events are taken where this delivery took them.
    pub(super) inert: bool,
    /// The workflow read the clock past an event the World has not
    /// committed.
    pub(super) clock: bool,
    /// Inert only by the marks of the delivery's writes.
    pub(super) speculative: bool,
    /// The delivery starts or resumes a step inline at the boundary.
    pub(super) schedules_inline: bool,
    sensitive_hooks: HashSet<String>,
    self_steps: HashSet<String>,
}

/// What the delivery counts of its run-ahead, for its span.
#[derive(Default)]
pub(super) struct Stats {
    pub(super) recorded: bool,
    /// The depth the last boundary found, and whether the delivery decided
    /// ahead beside other writers then: a World that breaks what run-ahead
    /// relies on turns both off only for what follows.
    depth: u32,
    decides: bool,
    pub(super) inert: u32,
    pub(super) speculative: u32,
    pub(super) observed_hook: u32,
    pub(super) unknown_hook: u32,
    pub(super) abort_signal: u32,
    pub(super) system_hook: u32,
    pub(super) external_step: u32,
    pub(super) wait_due: u32,
    pub(super) boundaries: u32,
    pub(super) drained: u32,
    pub(super) depth_cap: u32,
    pub(super) failure_stops: u32,
    pub(super) hazard_stops: u32,
    pub(super) clock_drained: u32,
    /// The most boundaries with writes in flight at once.
    pub(super) contexts_max: u32,
    pub(super) repairs: u32,
    pub(super) repairs_outcome: u32,
    pub(super) repairs_creation: u32,
    pub(super) repairs_read: u32,
    /// The repairs the workflow the host holds went on from.
    pub(super) repairs_retained: u32,
    /// The repairs that read the log.
    pub(super) repair_reads: u32,
    /// How long the repairs took.
    pub(super) repair_ms: i64,
    /// The repair in progress: how many writes were answered since it came
    /// due, whether it reads the log, and when it began.
    pub(super) repair_writes: usize,
    pub(super) repair_read: bool,
    pub(super) repair_began: Option<Timestamp>,
}

impl OrchestratorDelivery {
    /// Decides what the boundary the workflow suspended at observes of
    /// other writers, as the SDK's `observeOutOfBandWriters`.
    pub(super) fn observe(&self, now: Timestamp, pass: &Pass) -> Observation {
        let mut seen = Observation::default();
        let awaiting_creation = pass
            .hooks
            .iter()
            .any(|hook| hook.create.is_some() && hook.awaited);
        let steps: Vec<LogStep<'_>> = self.log.events.open_steps().collect();
        let open: Vec<&str> = steps
            .iter()
            .filter(|step| runnable(step) && !self.ran_inline.contains(step.id))
            .map(|step| step.id)
            .collect();
        let slots = if awaiting_creation || now.0 >= self.inline_cutoff() {
            0
        } else {
            self.max_inline_steps()
                .saturating_sub(open.len() + self.running.len())
        };
        seen.self_steps = self
            .running
            .iter()
            .map(|run| run.id.0.clone())
            .chain(self.outcomes.iter().map(|(run, _)| run.id.0.clone()))
            .chain(open.iter().map(|id| (*id).to_owned()))
            .chain(pass.steps.iter().take(slots).map(|step| step.id.0.clone()))
            .collect();
        seen.schedules_inline =
            (!awaiting_creation && !open.is_empty()) || (slots > 0 && !pass.steps.is_empty());
        seen.external_steps = steps
            .iter()
            .map(|step| step.id)
            .chain(pass.steps.iter().map(|step| step.id.0.as_str()))
            .filter(|id| !seen.self_steps.contains(*id))
            .count();
        let observed = pass.observed.as_ref();
        for (id, token, system) in self.open_hooks(pass) {
            seen.system_hooks += usize::from(system);
            let completion = token.starts_with(CHILD_RUN_COMPLETION_TOKEN_PREFIX);
            let sensitive = if system && !completion {
                seen.abort_signal_hooks += 1;
                true
            } else if completion && pass.children.observes(&id) {
                seen.observed_hooks += 1;
                true
            } else if token == self.completion_token()
                && !self.sandboxed()
                && !self.start.awaits_runs
            {
                false
            } else {
                match observed {
                    None => {
                        seen.unknown_hooks += 1;
                        true
                    }
                    Some(observed) if observed.contains(&id) => {
                        seen.observed_hooks += 1;
                        true
                    }
                    Some(_) => false,
                }
            };
            if sensitive {
                seen.sensitive_hooks.insert(id);
            }
        }
        let skew = self
            .start
            .limits
            .open_wait_clock_skew
            .map_or(OPEN_WAIT_CLOCK_SKEW, |skew| skew.0 as i64);
        let window = now.0.min(self.inline_deadline()) + skew.max(MIN_WAIT_ALLOWANCE);
        seen.wait_due = self
            .open_waits()
            .iter()
            .any(|wait| wait.resume_at.0 <= window || self.wake_up.contains(&wait.id))
            || pass.waits.iter().any(|(_, at)| at.0 <= window);
        let quiet = seen.sensitive_hooks.is_empty() && seen.external_steps == 0 && !seen.wait_due;
        let speculative = self.speculative_decisions();
        seen.inert = quiet || speculative;
        seen.speculative = !quiet && speculative;
        if speculative {
            seen.sensitive_hooks.clear();
        }
        seen
    }

    /// The hooks the workflow holds open, with their tokens and whether the
    /// SDK made them for itself.
    pub(super) fn open_hooks(&self, pass: &Pass) -> Vec<(String, String, bool)> {
        let system = |token: &str, marked: bool| {
            marked
                || token.starts_with(ABORT_TOKEN_PREFIX)
                || token.starts_with(CHILD_RUN_COMPLETION_TOKEN_PREFIX)
        };
        let mut open: Vec<(String, String, bool)> = Vec::new();
        if pass.start_hook_bound
            && let Some((id, hook)) = self.start_hook()
        {
            open.push((id.0, hook.token, false));
        }
        let events = self.log.events.of(&[
            EventType::HookCreated,
            EventType::HookDisposed,
            EventType::HookConflict,
        ]);
        for (_, event) in events {
            let id = &event.correlation_id;
            match &event.kind {
                EventKind::HookCreated(data) => open.push((
                    id.clone(),
                    data.token.clone(),
                    system(&data.token, data.is_system),
                )),
                // Of one that ended under the replay, the workflow has yet
                // to know.
                EventKind::HookDisposed(_) | EventKind::HookConflict(_)
                    if pass.seen.contains(&event.event_id) =>
                {
                    open.retain(|(hook, ..)| hook != id);
                }
                // An abort controller's hook ends with its abort.
                EventKind::HookReceived(_) => {
                    open.retain(|(hook, token, _)| {
                        hook != id || !token.starts_with(ABORT_TOKEN_PREFIX)
                    });
                }
                _ => {}
            }
        }
        for hook in &pass.hooks {
            if hook.dispose || hook.abort.is_some() {
                open.retain(|(id, ..)| *id != hook.id.0);
            } else if let Some(create) = &hook.create {
                open.push((
                    hook.id.0.clone(),
                    hook.token.clone(),
                    system(&hook.token, create.is_system),
                ));
            }
        }
        open
    }

    /// Counts a boundary that starts steps inline, and keeps whether its
    /// steps run ahead.
    pub(super) fn count_boundary(&mut self, seen: &Observation) {
        self.boundary = None;
        // A QuickJS delivery goes on once the run ended, up to the write the
        // World refuses, but runs nothing ahead of it.
        if self.end_seen() {
            return;
        }
        self.run_ahead_stats.clock_drained += u32::from(seen.clock);
        if !seen.schedules_inline {
            return;
        }
        let depth = self.run_ahead_depth();
        let decides = self.speculative_decisions();
        let stats = &mut self.run_ahead_stats;
        stats.recorded = true;
        stats.depth = depth;
        stats.decides = decides;
        if seen.inert && !seen.speculative {
            stats.inert += 1;
        } else {
            stats.speculative += u32::from(seen.speculative);
            stats.observed_hook += u32::from(seen.observed_hooks > 0);
            stats.unknown_hook += u32::from(seen.unknown_hooks > 0);
            stats.abort_signal += u32::from(seen.abort_signal_hooks > 0);
            stats.system_hook += u32::from(seen.system_hooks > 0);
            stats.external_step += u32::from(seen.external_steps > 0);
            stats.wait_due += u32::from(seen.wait_due);
        }
        if depth == 0 {
            return;
        }
        if seen.inert {
            stats.boundaries += 1;
            self.boundary = Some(Box::new(seen.clone()));
        } else {
            stats.drained += 1;
        }
    }

    /// Records on the delivery's span what its boundaries observed and how
    /// its run-ahead went, once one started steps inline.
    pub(crate) fn record_run_ahead(&mut self) {
        if !self.run_ahead_stats.recorded {
            return;
        }
        let sandboxed = self.sandboxed();
        let stats = &self.run_ahead_stats;
        let depth = stats.depth;
        let mut values: Vec<(&str, JsonValue)> = Vec::new();
        if sandboxed {
            // The SDK's QuickJS entrypoint records no run-ahead with a depth
            // of zero, and classifies no boundary.
            if depth == 0 {
                return;
            }
            values.push((
                "run_ahead.clock_drained_boundaries",
                stats.clock_drained.into(),
            ));
        } else {
            values.extend([
                ("out_of_band.inert_boundaries", stats.inert.into()),
                (
                    "out_of_band.speculative_boundaries",
                    stats.speculative.into(),
                ),
                ("run_ahead.speculative_decisions", stats.decides.into()),
                (
                    "out_of_band.observed_hook_boundaries",
                    stats.observed_hook.into(),
                ),
                (
                    "out_of_band.unknown_hook_boundaries",
                    stats.unknown_hook.into(),
                ),
                (
                    "out_of_band.abort_signal_boundaries",
                    stats.abort_signal.into(),
                ),
                (
                    "out_of_band.system_hook_boundaries",
                    stats.system_hook.into(),
                ),
                (
                    "out_of_band.external_step_boundaries",
                    stats.external_step.into(),
                ),
                ("out_of_band.wait_due_boundaries", stats.wait_due.into()),
                // The core learns of a displaced write from its own answer
                // alone, never from the feed, a report or a read.
                ("run_ahead.repairs.feed", 0u32.into()),
                ("run_ahead.repairs.outcome", stats.repairs_outcome.into()),
                ("run_ahead.repairs.creation", stats.repairs_creation.into()),
                ("run_ahead.repairs.response", 0u32.into()),
                ("run_ahead.repairs.read", stats.repairs_read.into()),
                ("run_ahead.repair_ms", stats.repair_ms.into()),
                ("run_ahead.repairs_retained", stats.repairs_retained.into()),
                ("run_ahead.repair_reads", stats.repair_reads.into()),
            ]);
        }
        values.extend([
            ("run_ahead.depth", depth.into()),
            ("run_ahead.boundaries", stats.boundaries.into()),
            ("run_ahead.drained_boundaries", stats.drained.into()),
            ("run_ahead.depth_cap_steps", stats.depth_cap.into()),
            ("run_ahead.failure_stops", stats.failure_stops.into()),
            ("run_ahead.hazard_stops", stats.hazard_stops.into()),
            ("run_ahead.repairs", stats.repairs.into()),
            ("run_ahead.contexts_max", stats.contexts_max.into()),
        ]);
        for (name, value) in values {
            self.attribute(&format!("workflow.{name}"), value);
        }
    }

    /// Logs that the log was put right after a displaced write, as the SDK's
    /// `repairRunAhead` does; `retained` tells whether the workflow the host
    /// holds goes on from it.
    pub(super) fn repaired(&mut self, now: Timestamp, retained: bool) {
        if !std::mem::take(&mut self.displaced) {
            return;
        }
        let stats = &mut self.run_ahead_stats;
        let writes = std::mem::take(&mut stats.repair_writes);
        let read = std::mem::take(&mut stats.repair_read);
        if writes == 0 {
            // The run's start alone reported only part of the log: nothing
            // ran ahead of it.
            stats.repair_began = None;
            return;
        }
        stats.repairs_retained += u32::from(retained);
        stats.repair_reads += u32::from(read);
        if let Some(began) = stats.repair_began.take() {
            stats.repair_ms += (now.0 - began.0).max(0);
        }
        let record = LogRecord::new(LogLevel::Debug, "Run-ahead repaired")
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("writes", writes as u64)
            .with("readLog", read)
            .with("rebased", retained);
        self.log(record);
    }

    /// The most outcomes a delivery runs ahead of: the limits' depth, or
    /// the SDK's default, at most its ceiling. None once the run-ahead of
    /// the delivery stopped, or the World broke what it relies on.
    pub(super) fn run_ahead_depth(&self) -> u32 {
        if self.run_ahead_disabled || self.run_ahead_restarts > 0 {
            return 0;
        }
        self.start
            .limits
            .run_ahead_depth
            .unwrap_or(RUN_AHEAD_DEPTH)
            .min(MAX_RUN_AHEAD_DEPTH)
    }

    /// Counts a step whose outcome waited for the run-ahead's depth.
    pub(super) fn count_depth_cap(&mut self) {
        self.run_ahead_stats.depth_cap += 1;
    }

    /// Whether `steps` more may be ahead of their outcomes, as the SDK's
    /// `withinRunAheadDepth`.
    pub(super) fn within_run_ahead_depth<'a>(
        &'a self,
        steps: impl IntoIterator<Item = &'a str>,
    ) -> bool {
        if self.channel.failure.is_some() || self.displaced {
            return false;
        }
        let ahead: HashSet<&str> = self
            .channel
            .writes()
            .filter(|write| !write.creation && !write.start)
            .flat_map(|write| &write.events)
            .map(|event| event.correlation_id.as_str())
            .chain(steps)
            .collect();
        ahead.len() <= self.run_ahead_depth() as usize
    }

    /// Whether the outcome of the returned attempt `run` may be written
    /// ahead: its boundary was inert, it wrote nothing to its own run, and
    /// it ended its step.
    pub(super) fn runs_ahead(
        &self,
        now: Timestamp,
        run: &InlineRun,
        outcome: &StepOutcome,
    ) -> bool {
        run.ahead.is_some()
            && !self.fan_out.creates()
            && !run.wrote_to_run
            && self.divergences.is_empty()
            && self.channel.failure.is_none()
            && self.run_ahead_depth() > 0
            && !matches!(
                self.attempt_result(now, run, outcome.clone()),
                AttemptResult::Retrying { .. }
            )
    }

    /// What an inline attempt's outcome makes of its step, as its write
    /// records it.
    fn attempt_result(
        &self,
        now: Timestamp,
        run: &InlineRun,
        outcome: StepOutcome,
    ) -> AttemptResult {
        let max_retries = self.max_retries(&run.name);
        attempt_result(&run.name, run.attempt, max_retries, now, Some(now), outcome)
    }

    /// Writes the outcome of the returned attempt `run` ahead: the log
    /// holds it at the slot its write takes, for the workflow to take in
    /// the next replay.
    pub(super) fn write_outcome_ahead(
        &mut self,
        now: Timestamp,
        run: InlineRun,
        outcome: StepOutcome,
    ) {
        let decided = run.decided;
        let now = decided.map_or(now, |(at, _)| at);
        let kind = match self.attempt_result(now, &run, outcome) {
            AttemptResult::Completed(output) => {
                let output = self.write_inline_output(&run, output);
                let result = self.wrap(devalue_text(&output));
                EventKind::StepCompleted(StepResultData {
                    step_name: run.name.clone(),
                    workflow_name: self.run().workflow_name.clone(),
                    result: Some(result),
                    telemetry: step_telemetry(&run),
                    ..Default::default()
                })
            }
            AttemptResult::Failed { error, outlived } => {
                self.log_outlived(&run, outlived);
                EventKind::StepFailed(StepResultData {
                    step_name: run.name.clone(),
                    workflow_name: self.run().workflow_name.clone(),
                    attempt: run.attempt,
                    error: Some(self.wrap(devalue_text(&error))),
                    telemetry: step_telemetry(&run),
                    ..Default::default()
                })
            }
            AttemptResult::Retrying { .. } | AttemptResult::NotRun(_) => {
                unreachable!("a delivery runs ahead of an attempt that ended its step")
            }
        };
        let event = self.new_event(kind, run.id.0.clone());
        let context = run.ahead.unwrap_or_default();
        let mark = decided.and_then(|(_, mark)| mark);
        self.write_ahead(now, vec![event], false, *context, mark);
    }

    /// Writes `events`, which the workflow or the delivery decided at a
    /// boundary that observed `seen`, ahead of their commit. They carry the
    /// mark `decided`, or that of the log as it is now.
    pub(super) fn write_ahead(
        &mut self,
        now: Timestamp,
        mut events: Vec<CreateEventRequest>,
        creation: bool,
        seen: Observation,
        decided: Option<u64>,
    ) {
        // A mark decided before the writes since carries theirs: marks never
        // decrease.
        let mark = decided
            .or_else(|| self.consumed_through_now(&events, creation))
            .map(|mark| mark.max(self.consumed_through));
        self.consumed_through = mark.unwrap_or(self.consumed_through);
        if creation {
            for event in &events {
                self.created_ahead.insert(event.correlation_id.clone());
                self.created_ahead_pending
                    .insert(event.correlation_id.clone());
            }
        }
        for event in &mut events {
            event.consumed_through = mark;
            // The workflow reads this time from the event before the World
            // answers.
            event.occurred_at = Some(now);
        }
        let slots = self.place(now, &events);
        let write = Write {
            events,
            creation,
            start: false,
            slots,
            sensitive_hooks: seen.sensitive_hooks,
            self_steps: seen.self_steps,
            boundary: self.run_ahead_stats.boundaries,
        };
        let in_flight: HashSet<u32> = (self.channel.writes().chain([&write]))
            .filter(|write| !write.start)
            .map(|write| write.boundary)
            .collect();
        let stats = &mut self.run_ahead_stats;
        stats.contexts_max = stats.contexts_max.max(in_flight.len() as u32);
        let barrier = self.outcome_barrier();
        if let Some(open) = self.channel.queued.back_mut()
            && barrier
            && self.create_batch
            && self.channel.joined.is_empty()
            && !open.iter().any(|write| write.start)
        {
            let all = || open.iter().chain([&write]).flat_map(|write| &write.events);
            let bytes: usize = all()
                .map(|event| BATCH_EVENT_ALLOWANCE + payload_size(&event.kind))
                .sum();
            if all().count() <= SPECULATIVE_BATCH_EVENTS && bytes <= MAX_BATCH_BYTES {
                open.push(write);
                return;
            }
        }
        self.channel.queued.push_back(vec![write]);
    }

    /// Whether the World commits nothing of a batch behind an outcome it
    /// refuses, so writes decided from an outcome may share its batch.
    fn outcome_barrier(&self) -> bool {
        self.start.host.capabilities().batch_outcome_barrier
            || self.start.host.transactions.is_some()
    }

    /// Whether a rate limit call's write may go out behind the outcome that
    /// waits to go out, in its batch, as the SDK's `writeRate` joins it: the
    /// workflow made the call from that outcome.
    pub(super) fn joins_outcome(&self) -> bool {
        self.batches_rates()
            && self.outcome_barrier()
            && self.channel.joined.is_empty()
            && (self.channel.queued.back())
                .is_some_and(|open| !open.iter().any(|write| write.start))
    }

    /// Has the write of rate limit calls `calls` go out in the batch of the
    /// channel's last group, when it may and fits.
    pub(crate) fn join_rates(&mut self, calls: &[WorldCall]) {
        let events = match calls {
            [WorldCall::EventsCreate(input)] => std::slice::from_ref(&input.event),
            [WorldCall::EventsCreateBatch(input)] => &input.events[..],
            _ => return,
        };
        let rates = events.iter().all(|event| {
            matches!(
                event.kind,
                EventKind::RateCreated(_) | EventKind::RateAcquired(_)
            )
        });
        if !rates || !self.joins_outcome() {
            return;
        }
        let open = self.channel.queued.back().into_iter().flatten();
        let all = || (open.clone().flat_map(|write| &write.events)).chain(events);
        let bytes: usize = all()
            .map(|event| BATCH_EVENT_ALLOWANCE + payload_size(&event.kind))
            .sum();
        if all().count() <= SPECULATIVE_BATCH_EVENTS && bytes <= MAX_BATCH_BYTES {
            self.channel.joined = events.to_vec();
        }
    }

    /// Takes the World's answer to the rate limit calls' writes that went
    /// out behind an outcome.
    pub(crate) fn take_joined(&mut self) -> Option<WorldResult> {
        let answer = self.channel.joined_answer.take()?;
        self.batch_single = false;
        Some(WorldResult::EventBatch(answer))
    }

    /// Puts `events` in the log at the slots their write will take, and
    /// returns the slots.
    fn place(&mut self, now: Timestamp, events: &[CreateEventRequest]) -> Vec<u64> {
        let mut slots = Vec::with_capacity(events.len());
        for (event, slot) in events.iter().zip(self.next_slot()..) {
            let event_id = EventId::for_slot(slot);
            slots.push(slot);
            self.own.insert(event_id.clone());
            self.log.push(Event {
                run_id: self.message.run_id.clone(),
                event_id,
                kind: event.kind.clone(),
                correlation_id: event.correlation_id.clone(),
                created_at: now,
                occurred_at: Some(now),
                resume_id: None,
                spec_version: event.spec_version,
                consumed_through: event.consumed_through,
            });
        }
        slots
    }

    /// Writes the `run_started` of a turbo delivery while its workflow and
    /// its first steps run.
    pub(super) fn write_start_beside(&mut self, now: Timestamp, event: CreateEventRequest) {
        let events = vec![event];
        let slots = self.place(now, &events);
        self.starts_beside = true;
        self.channel.queued.push_back(vec![Write {
            events,
            creation: false,
            start: true,
            slots,
            sensitive_hooks: HashSet::default(),
            self_steps: HashSet::default(),
            boundary: 0,
        }]);
    }

    /// Reports whether `event`, which the World pushed, is a run-ahead write
    /// at the slot it was placed at, whose answer follows.
    pub(crate) fn awaits_own(&self, event: &PushedEvent) -> bool {
        self.channel.writes().any(|write| {
            write.events.iter().zip(&write.slots).any(|(own, slot)| {
                event.event_id.slot() == Some(*slot)
                    && own.correlation_id == event.correlation_id
                    && event_type_name(&own.kind) == event.event_type
            })
        })
    }

    /// Reports, once, that the World answered the `run_started` the turbo
    /// delivery's first steps ran beside.
    pub(crate) fn take_run_started(&mut self) -> bool {
        let started = self.starts_beside && !self.channel.starts_run();
        self.starts_beside &= !started;
        started
    }

    /// Reports whether a run-ahead write is on the wire or waits to go out.
    pub(crate) fn channel_busy(&self) -> bool {
        self.channel.busy() || self.fan_out.creates()
    }

    /// Keeps the World's answer to the channel's write on the wire until the
    /// workflow the host runs yields.
    pub(crate) fn background_answered(&mut self, result: Result<WorldResult, WorldError>) {
        self.channel.answered = Some(result);
    }

    /// Takes the answer to the channel's write on the wire, when the World
    /// gave one.
    pub(crate) fn take_background(&mut self, now: Timestamp) {
        if let Some(result) = self.channel.answered.take() {
            self.settle(now, result);
        }
    }

    /// The time no write is sent again from: within the inline margin of
    /// the platform's deadline.
    pub(crate) fn resend_deadline(&self) -> Option<i64> {
        let margin = self
            .start
            .limits
            .inline_step_deadline_margin
            .unwrap_or(super::inline::DEFAULT_INLINE_STEP_DEADLINE_MARGIN);
        self.start
            .runtime_deadline
            .map(|deadline| deadline.0 - margin.0 as i64)
    }

    /// Notes that the World failed an in-band write with `error`, and
    /// returns how long to wait before it is sent again, or `None` when it
    /// is not.
    pub(crate) fn write_failed_unanswered(
        &mut self,
        now: Timestamp,
        error: &WorldError,
        attempt: Attempt,
    ) -> Option<i64> {
        // Past the most deliveries the SDK writes the run's end outside its
        // in-band writer: a failure is the queue's to deliver again.
        if self.past_max_deliveries.is_some() {
            return None;
        }
        if !resend::answers(error) {
            self.world_errors.errors += 1;
            self.world_errors.seen = true;
        }
        let Some(delay) = resend::delay(now, error, attempt, self.resend_deadline()) else {
            self.unanswered_write |= attempt.failed > 1;
            return None;
        };
        self.world_errors.resends += 1;
        let record = LogRecord::new(LogLevel::Warn, "In-band write failed; sending it again")
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("attempt", attempt.failed)
            .with("delayMs", delay)
            .with(
                "errorName",
                error.name.clone().unwrap_or("WorkflowWorldError".into()),
            )
            .with("errorMessage", error.message.clone())
            .with("status", i64::from(crate::rules::errors::status(error)));
        self.log(record);
        self.live_logs = true;
        Some(delay)
    }

    /// Notes that a write the World failed before committed.
    pub(crate) fn write_recovered(&mut self, now: Timestamp, attempt: Attempt) {
        self.world_errors.recovered += 1;
        let record = LogRecord::new(
            LogLevel::Info,
            "In-band write committed after sending it again",
        )
        .with("workflowRunId", self.message.run_id.0.clone())
        .with("attempts", attempt.failed + 1)
        .with("failingMs", now.0 - attempt.first_failure.0);
        self.log(record);
    }

    /// Reports whether the delivery decides nothing more yet: the World
    /// failed a write, and writes are still to be answered. Counts the
    /// drain, as the SDK's `drainAfterWorldError` does.
    pub(crate) fn drains_writes(&mut self, now: Timestamp) -> bool {
        if self.world_errors.draining.is_none() {
            if !self.world_errors.seen {
                return false;
            }
            self.world_errors.draining = Some(now);
            self.world_errors.drains += 1;
            let record = LogRecord::new(
                LogLevel::Debug,
                "World error; draining queued in-band writes before deciding more",
            )
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("queuedWrites", self.channel.busy())
            .with("speculativeWrites", self.channel.pending() as u64)
            .with("inlineStepsRunning", self.running.len() as u64);
            self.log(record);
        }
        if self.channel.busy() {
            return true;
        }
        self.world_errors.seen = false;
        if let Some(began) = self.world_errors.draining.take() {
            self.world_errors.drain_ms += (now.0 - began.0).max(0);
        }
        for (name, value) in self.world_errors.attributes() {
            self.attribute(name, value);
        }
        false
    }

    /// The next write of the channel, when none is on the wire and it runs.
    pub(crate) fn next_background(&mut self) -> Option<WorldCall> {
        if self.fan_out.creates() {
            return self.next_chunk();
        }
        let stopped = matches!(
            self.channel.failure,
            Some(Failure::Stopped(_) | Failure::Refused(_) | Failure::Start(_))
        );
        if self.channel.sending.is_some() || stopped {
            return None;
        }
        let group = self.channel.queued.pop_front()?;
        let start = group[0].start;
        let creation = group[0].creation;
        let mut events: Vec<CreateEventRequest> = group
            .iter()
            .flat_map(|write| write.events.iter().cloned())
            .collect();
        if self.channel.queued.is_empty() {
            self.channel.joined_sending = self.channel.joined.len();
            events.append(&mut self.channel.joined);
        }
        self.channel.sending = Some(group);
        // A lone event goes out as a single write, never as a batch of one,
        // as the SDK's `sendBatchOfOne` sends it.
        Some(if start {
            self.start_call(events.remove(0))
        } else if events.len() == 1 {
            let failed = matches!(events[0].kind, EventKind::StepFailed(_)) && !creation;
            let mut call = self.event_call(events.remove(0));
            if let WorldCall::EventsCreate(input) = &mut call {
                input.options.after_step_body = failed;
            }
            call
        } else {
            self.batch_call(events)
        })
    }

    /// Fences and counts the in-band writes of `calls`, decided while the
    /// channel ran, from the log its writes left.
    pub(crate) fn refresh_calls(&mut self, calls: &mut [WorldCall]) {
        let count = Some(self.committed_through());
        for call in calls {
            match call {
                WorldCall::EventsCreate(input) if input.options.in_band => {
                    input.options.expected_seq_in_band = Some(self.in_band);
                    input.options.event_count = count;
                }
                WorldCall::EventsCreateBatch(input) if input.in_band => {
                    input.expected_seq_in_band = Some(self.in_band);
                    input.event_count = count;
                }
                _ => {}
            }
        }
    }

    /// Takes the World's answer to the channel's write on the wire: the log
    /// takes its events at the slots they committed at, with the events
    /// other writers wrote before them.
    fn settle(&mut self, now: Timestamp, result: Result<WorldResult, WorldError>) {
        if let Some(chunk) = self.take_chunk() {
            return self.chunk_created(now, chunk, result);
        }
        let group = self
            .channel
            .sending
            .take()
            .expect("the channel has a write on the wire");
        self.channel.echoed.clear();
        self.channel.joined_answer = None;
        let sent = group.iter().map(|write| write.events.len()).sum::<usize>();
        let start = group[0].start;
        let joined = std::mem::take(&mut self.channel.joined_sending);
        let (mut results, mut reported, mut has_more, allocated) = match result {
            Ok(WorldResult::Event(result)) if sent == 1 => {
                (vec![Ok(*result)], Vec::new(), false, None)
            }
            Ok(WorldResult::EventBatch(batch)) if batch.results.len() == sent + joined => {
                (batch.results, batch.events, batch.has_more, batch.allocated)
            }
            Ok(_) => {
                let error = crate::rules::errors::internal(
                    "events.createBatch returned too few results".into(),
                );
                return self.write_failed(&group, sent, error);
            }
            Err(error) => return self.write_failed(&group, sent, error),
        };
        for result in results.iter_mut().flatten() {
            reported.append(&mut result.events);
            has_more |= std::mem::take(&mut result.has_more);
        }
        let mut pending = self.log.take_last(sent + self.channel.pending());
        let rest = pending.split_off(sent);
        // Counted once the log no longer holds the group's own events.
        let mut allocated = allocated.unwrap_or_else(|| self.batch_allocated(&results));
        if joined > 0 {
            // The rate limit calls' part of the answer counts their own slots;
            // the rest is the group's.
            let results = results.split_off(sent);
            let theirs = self.batch_allocated(&results).min(allocated);
            allocated -= theirs;
            self.channel.joined_answer = Some(EventBatchResult {
                results,
                events: Vec::new(),
                has_more: false,
                allocated: Some(theirs),
            });
        }
        self.in_band += allocated;
        let failure = self.check_group(&group, &results, &reported, has_more);
        let own: HashSet<EventId> = results
            .iter()
            .flatten()
            .map(|result| result.appended().event_id.clone())
            .collect();
        // The write's events, and those the World reported before them, in
        // the order they committed.
        let mut landed: Vec<(Event, Option<EventId>)> = reported
            .into_iter()
            .filter(|event| !own.contains(&event.event_id) && !self.log.holds(event))
            .map(|event| (event, None))
            .collect();
        for (result, placed) in results.into_iter().zip(pending) {
            if let Ok(result) = result {
                landed.push((self.absorb_answer(result), Some(placed.event_id)));
            }
        }
        if landed
            .iter()
            .all(|(event, _)| event.event_id.slot().is_some())
        {
            sort_by_number(&mut landed, |(event, _)| event.event_id.slot().unwrap_or(0));
        }
        if has_more {
            self.reload_log = true;
        }
        let mut renamed = Vec::new();
        for (event, placed) in landed {
            let next = self.log.positions() + 1;
            if event.event_id.slot().is_some_and(|slot| slot > next) {
                // A read that is out may bring what is missing.
                match self.reads_tail() || self.read_is_out() {
                    true => self.gap_beside_read = true,
                    false => self.reload_log = true,
                }
            }
            match placed {
                Some(placed) => {
                    self.note_start_answered(&event);
                    renamed.push((placed, event.event_id.clone()));
                    // A World that records the creating `run_started` as the
                    // creation wrote it at the slot the log holds the
                    // creation at: the two replay alike.
                    if start && (event.event_id.0.is_empty() || self.log.holds(&event)) {
                        continue;
                    }
                }
                None => {
                    self.unseen_events |= !matches!(event.kind, EventKind::Noop);
                }
            }
            self.log.insert(event);
        }
        if let Some(failure) = failure {
            let message = failure.message().to_owned();
            if matches!(failure, Failure::Stopped(_) | Failure::Refused(_)) {
                let refused = match &failure {
                    Failure::Refused(error) => self.refused_start(error),
                    _ => true,
                };
                self.warn_failed_starts(&group, refused, Some(&message));
            }
            self.stop_run_ahead(failure);
        }
        // The writes behind it take the slots after it. Those the channel
        // dropped as it stopped leave the log.
        let kept: HashSet<EventId> = self
            .channel
            .queued
            .iter()
            .flatten()
            .flat_map(|write| &write.slots)
            .map(|slot| EventId::for_slot(*slot))
            .collect();
        let mut slots = Vec::new();
        for mut event in rest {
            if !kept.contains(&event.event_id) {
                continue;
            }
            let slot = self.log.highest_slot(0).max(self.log.named) + 1;
            let id = EventId::for_slot(slot);
            renamed.push((std::mem::replace(&mut event.event_id, id.clone()), id));
            slots.push(slot);
            self.log.push(event);
        }
        let mut slots = slots.into_iter();
        for write in self.channel.queued.iter_mut().flatten() {
            for slot in &mut write.slots {
                *slot = slots.next().expect("every queued event has a slot");
            }
        }
        self.rename(renamed);
        if self.displaced {
            let queued = !self.channel.queued.is_empty();
            self.run_ahead_stats.repair_writes +=
                group.iter().filter(|write| queued || !write.start).count();
        }
        self.confirm_starts();
    }

    /// Stops the channel after the World failed the write of `group`, of
    /// `sent` events.
    fn write_failed(&mut self, group: &[Write], sent: usize, error: WorldError) {
        let rest = self.channel.pending();
        self.log.take_last(sent + rest);
        self.warn_failed_starts(group, self.refused_start(&error), Some(&error.message));
        // The World answered a lone creation with a refusal, as it answers
        // one of a batch.
        let failure = match &group[0].events[..] {
            _ if group[0].start => Failure::Start(Box::new(error)),
            [event]
                if sent == 1 && group[0].creation && definite(&error) && !superseded(&error) =>
            {
                Failure::Stopped(refusal(event, &error))
            }
            _ => Failure::Refused(Box::new(error)),
        };
        self.stop_run_ahead(failure);
    }

    /// Notes when the start of a running attempt that ran ahead of it was
    /// answered.
    fn note_start_answered(&mut self, event: &Event) {
        if matches!(event.kind, EventKind::StepStarted(_)) {
            self.created_ahead_pending.remove(&event.correlation_id);
        }
    }

    /// Checks the answer to `group` as the SDK's run-ahead verifies each
    /// write, and returns why the delivery may not go on from it.
    fn check_group(
        &mut self,
        group: &[Write],
        results: &[Result<EventResult, WorldError>],
        reported: &[Event],
        has_more: bool,
    ) -> Option<Failure> {
        let own: HashSet<&EventId> = results
            .iter()
            .flatten()
            .map(|result| &result.appended().event_id)
            .collect();
        if let Some(reason) = self.hazard(group, reported, &own) {
            return Some(Failure::Hazard(reason));
        }
        let placed: Vec<(u64, &'static str)> = group
            .iter()
            .flat_map(|write| write.slots.iter().zip(&write.events))
            .map(|(slot, event)| (*slot, event_type_name(&event.kind)))
            .collect();
        let sandboxed = self.sandboxed();
        let mut displaced = sandboxed
            .then(|| {
                reported.iter().find_map(|event| {
                    let slot = event.event_id.slot()?;
                    let (_, event_type) = placed.iter().find(|(at, _)| *at == slot)?;
                    Some(format!(
                        "the speculative {event_type} placed at {} was displaced by a {}",
                        EventId::for_slot(slot).0,
                        event_type_name(&event.kind)
                    ))
                })
            })
            .flatten();
        let mut results = results.iter();
        for write in group {
            let mut moved = false;
            for ((event, slot), result) in write.events.iter().zip(&write.slots).zip(&mut results) {
                let committed = match result {
                    Ok(result) => result.appended(),
                    Err(error) if write.creation => {
                        return Some(Failure::Stopped(refusal(event, error)));
                    }
                    Err(error) if superseded(error) => {
                        return Some(Failure::Refused(Box::new(error.clone())));
                    }
                    Err(error) => {
                        let message = format!(
                            "A run-ahead {} was refused ({}: {})",
                            event_type_name(&event.kind),
                            crate::rules::errors::status(error),
                            error.message
                        );
                        return Some(Failure::Refused(Box::new(WorldError {
                            message,
                            ..error.clone()
                        })));
                    }
                };
                if write.start {
                    // The writes behind it move with it.
                    if committed.event_id.slot().is_some_and(|at| at != *slot)
                        && !self.channel.queued.is_empty()
                    {
                        self.displaced = true;
                        displaced = sandboxed.then(|| {
                            format!(
                                "the run_started placed at {} committed at {}",
                                EventId::for_slot(*slot).0,
                                committed.event_id.0
                            )
                        });
                    }
                    continue;
                }
                if Some(committed.created_at) != event.occurred_at {
                    // The World keeps its own time for the event, so the
                    // workflow read a `Date.now()` its replay never
                    // reproduces: no run-ahead for it again in this process.
                    self.run_ahead_disabled = true;
                    return Some(Failure::Stopped(
                        "the World does not record an in-band write at its occurredAt".into(),
                    ));
                }
                if event.consumed_through.is_some()
                    && committed.consumed_through != event.consumed_through
                {
                    self.live_order_disabled = true;
                    return Some(Failure::Stopped(
                        "the World does not return the consumedThrough of an in-band write".into(),
                    ));
                }
                if committed.event_id.slot().is_some_and(|at| at != *slot) {
                    moved = true;
                    if sandboxed && displaced.is_none() {
                        displaced = Some(format!(
                            "the speculative {} placed at {} committed at {}",
                            event_type_name(&event.kind),
                            EventId::for_slot(*slot).0,
                            committed.event_id.0
                        ));
                    }
                }
            }
            if moved && !self.displaced {
                self.displaced = true;
                let stats = &mut self.run_ahead_stats;
                stats.repairs += 1;
                if write.creation {
                    stats.repairs_creation += 1;
                } else {
                    stats.repairs_outcome += 1;
                }
            }
        }
        // A sandboxed engine can't take back an event it consumed.
        displaced.map(|reason| {
            if has_more {
                Failure::Stopped(
                    "a speculative write was displaced by events the World did not report".into(),
                )
            } else {
                Failure::Displaced(reason)
            }
        })
    }

    /// The reason an event of `reported` could have changed what the
    /// workflow did ahead of the writes of `group`, as the SDK's
    /// `runAheadHazard`, logged as the SDK logs it.
    fn hazard(
        &mut self,
        group: &[Write],
        reported: &[Event],
        own: &HashSet<&EventId>,
    ) -> Option<String> {
        if self.speculative_decisions() {
            return None;
        }
        let writes = || group.iter().chain(self.channel.queued.iter().flatten());
        let found = reported.iter().find_map(|event| {
            if own.contains(&event.event_id) || self.log.holds(event) {
                return None;
            }
            let id = &event.correlation_id;
            let event_type = event_type_name(&event.kind);
            let reason = match &event.kind {
                EventKind::HookReceived(_)
                | EventKind::HookDisposed(_)
                | EventKind::HookConflict(_)
                    if writes().any(|write| write.sensitive_hooks.contains(id)) =>
                {
                    format!("{event_type} for a hook the workflow may be waiting on")
                }
                EventKind::StepStarted(_)
                | EventKind::StepCompleted(_)
                | EventKind::StepFailed(_)
                | EventKind::StepRetrying(_)
                    if !self.ran_inline.contains(id)
                        && !writes().any(|write| write.self_steps.contains(id)) =>
                {
                    format!("{event_type} of a step this delivery does not run")
                }
                EventKind::WaitCompleted(_) => "wait_completed written by another writer".into(),
                _ => return None,
            };
            Some((event.clone(), event_type, reason))
        });
        let (event, event_type, reason) = found?;
        let slots: Vec<JsonValue> = writes()
            .flat_map(|write| &write.slots)
            .map(|slot| (*slot).into())
            .collect();
        self.run_ahead_stats.hazard_stops += 1;
        let record = LogRecord::new(
            LogLevel::Error,
            "Run-ahead stopped: an event that could change the workflow landed below a speculative write",
        )
        .with("workflowRunId", self.message.run_id.0.clone())
        .with_all([
            ("possibleLogCorruption", JsonValue::from(true)),
            ("reason", reason.clone().into()),
            ("source", "skipped-slot report".into()),
            ("eventType", event_type.into()),
            ("eventId", event.event_id.0.clone().into()),
            ("correlationId", event.correlation_id.clone().into()),
            ("speculativeSlots", JsonValue::Array(slots)),
        ]);
        self.log(record);
        Some(reason)
    }

    /// Stops the channel. Nothing it holds goes out any more, but on a
    /// hazard the outcomes of steps whose start is in the log, as the SDK's
    /// `mayStillWriteAfterHazard` lets them.
    fn stop_run_ahead(&mut self, failure: Failure) {
        if matches!(failure, Failure::Displaced(_)) {
            self.channel.failure.get_or_insert(failure);
            return;
        }
        self.channel.joined.clear();
        let mut dropped = Vec::new();
        let hazard = matches!(failure, Failure::Hazard(_));
        for group in std::mem::take(&mut self.channel.queued) {
            let (keep, drop): (Vec<Write>, Vec<Write>) = group.into_iter().partition(|write| {
                hazard
                    && !write.creation
                    && write
                        .events
                        .iter()
                        .all(|event| self.start_committed(&event.correlation_id))
            });
            dropped.extend(drop);
            if !keep.is_empty() {
                self.channel.queued.push_back(keep);
            }
        }
        let (refused, message) = match &failure {
            Failure::Refused(error) | Failure::Start(error) => {
                (self.refused_start(error), Some(&*error.message))
            }
            _ => (true, None),
        };
        self.warn_failed_starts(&dropped, refused, message);
        if matches!(self.channel.failure, None | Some(Failure::Displaced(_))) {
            let start = matches!(failure, Failure::Start(_));
            self.run_ahead_stats.failure_stops += u32::from(!hazard && !start);
            self.channel.failure = Some(failure);
        }
    }

    /// Reports whether the start of the step `id` is in the log: it was not
    /// created ahead, or its creation committed.
    pub(super) fn start_committed(&self, id: &str) -> bool {
        !self.created_ahead_pending.contains(id)
    }

    /// Warns of each attempt whose code ran ahead of a start in `writes`
    /// that did not commit, as the SDK's `BatchStartReports`: `refused` when
    /// the World answered so.
    fn warn_failed_starts(&mut self, writes: &[Write], refused: bool, message: Option<&str>) {
        let starts: Vec<(String, String, u32)> = writes
            .iter()
            .filter(|write| write.creation)
            .flat_map(|write| &write.events)
            .filter_map(|event| match &event.kind {
                EventKind::StepStarted(data) => Some((
                    event.correlation_id.clone(),
                    data.step_name.clone(),
                    data.attempt,
                )),
                _ => None,
            })
            .filter(|(id, ..)| !self.start_committed(id) && self.entered.contains(id))
            .collect();
        for (id, name, attempt) in starts {
            let run_id = &self.message.run_id.0;
            let record = start_not_confirmed(refused, run_id, &id, &name, attempt, message);
            self.log(record);
        }
    }

    /// Reports whether `error`, which a write failed with, says the World
    /// committed nothing for it: a refusal of a write sent again after one
    /// that got no answer does not, as in the SDK's `isAnsweredRefusal`.
    pub(super) fn refused_start(&self, error: &WorldError) -> bool {
        resend::refuses(error) && !self.unanswered_write
    }

    /// How the delivery goes on once its run-ahead stopped, or `None` while
    /// it runs and while the delivery drains to its end. The write on the
    /// wire is answered first.
    pub(crate) fn run_ahead_failed(&mut self, now: Timestamp) -> Option<Action> {
        if self.draining.is_some() || self.channel.failure.is_none() {
            return None;
        }
        self.read_beside = None;
        self.channel.joined_answer = None;
        self.starting.clear();
        self.inline_queue.clear();
        self.pass = None;
        self.sandbox_fed = None;
        self.renamed.clear();
        if self.channel.busy() {
            return Some(self.drain_channel(State::DrainStopped));
        }
        let failure = self.channel.failure.take()?;
        self.displaced = false;
        self.writes_stopped = matches!(
            failure,
            Failure::Stopped(_) | Failure::Refused(_) | Failure::Start(_)
        );
        Some(match failure {
            Failure::Refused(error) => self.refused("events.create", &error),
            Failure::Start(error) => self.first_refused(now, &error),
            Failure::Stopped(reason) | Failure::Hazard(reason) | Failure::Displaced(reason) => {
                self.continue_from_load(now, reason)
            }
        })
    }

    /// Stops the delivery's run-ahead for `reason`, which the delivery
    /// itself found, and goes on as [`Self::run_ahead_failed`] does.
    pub(super) fn abandon_run_ahead(&mut self, now: Timestamp, reason: String) -> Action {
        self.stop_run_ahead(Failure::Stopped(reason));
        self.run_ahead_failed(now)
            .expect("a stopped delivery that doesn't drain goes on")
    }

    /// Continues the delivery in place from a fresh load once its run-ahead
    /// stopped for `reason`, with no run-ahead for the rest of it, as the
    /// SDK does (exit `run-ahead-restart`). A second stop hands the run to
    /// the next delivery.
    pub(super) fn continue_from_load(&mut self, now: Timestamp, reason: String) -> Action {
        self.forget_consumed();
        let fields = |restarts: u32| {
            vec![
                ("reason", JsonValue::from(reason.clone())),
                ("runAheadRestarts", restarts.into()),
            ]
        };
        let run = ("workflowRunId", self.message.run_id.0.clone().into());
        if self.run_ahead_restarts >= MAX_RUN_AHEAD_RESTARTS {
            let mut fields = fields(self.run_ahead_restarts);
            fields.insert(0, run);
            self.info(
                "Run-ahead stopped again after a restart in place; handing the run to the next delivery",
                fields,
            );
            self.exit = Some(format!("run-ahead-stop-handoff:{reason}"));
            self.handoff = true;
            self.stopped_again = true;
            self.send_owed = true;
            return Action::Done(HANDOFF);
        }
        // The span keeps what the delivery ran ahead until now, unless what
        // follows records its own.
        self.record_run_ahead();
        self.run_ahead_stats = Stats::default();
        self.run_ahead_restarts += 1;
        let mut fields = fields(self.run_ahead_restarts);
        fields.insert(0, run);
        self.info(
            "Run-ahead stopped before writing from a speculative state; continuing in place from a fresh load",
            fields,
        );
        self.exit = Some(format!("run-ahead-restart:{reason}"));
        self.restart_in_place(now)
    }

    /// Starts the delivery over from a fresh load of the run, once the
    /// attempts it runs returned, as the SDK's `restartInPlace`.
    pub(super) fn restart_in_place(&mut self, now: Timestamp) -> Action {
        // The outcomes of attempts whose start is in the log are written.
        if self.writes_stopped {
            self.outcomes.clear();
        }
        self.live_logs = true;
        if !self.running.is_empty() {
            return self.drain_inline(Then::Restart);
        }
        if !self.outcomes.is_empty() {
            self.draining = Some(Then::Restart);
            return self.write_next_outcome(now);
        }
        self.writes_stopped = false;
        self.unanswered_write = false;
        self.restart = true;
        self.reload_log = false;
        self.unseen_events = false;
        self.turbo_optimistic = false;
        self.outcomes.clear();
        self.starting.clear();
        self.inline_queue.clear();
        self.ran_inline.clear();
        self.unconfirmed.clear();
        self.entered.clear();
        self.created_ahead_pending.clear();
        self.boundary = None;
        self.look_again();
        self.restart_after_sends(now)
    }

    /// Reads the log again to start over in place, once the messages the
    /// delivery's writes owe are sent, and the run before it when the message
    /// names its spec version: the SDK reads the run of any other message as
    /// it is delivered, and keeps it.
    pub(super) fn restart_after_sends(&mut self, now: Timestamp) -> Action {
        let calls = self.unsent_messages(now);
        if calls.is_empty() {
            return self.read_restart();
        }
        self.state = State::RestartSends;
        Action::Effects(calls)
    }

    /// Reads the run's log again, after the run unless the one in hand is
    /// kept. A run read before it started is read again.
    pub(super) fn read_restart(&mut self) -> Action {
        match self.run.clone() {
            Some(run) if run.status != Status::Pending && stamped_spec(&self.message).is_none() => {
                self.run_found(run)
            }
            _ => self.read_run(),
        }
    }

    /// Reports whether the delivery decides ahead of its writes beside
    /// other writers, as the SDK's `speculativeDecisions`: the World stores
    /// `consumedThrough`, and the run allows speculative decisions
    /// (`allowsSpeculativeDecisions`). The run must record its engine
    /// (`workflowVm`); its own `allowSpeculativeDecisions` stamp decides,
    /// and a run without one follows the host's setting, which turns them
    /// off for every run when `false`.
    pub(super) fn speculative_decisions(&self) -> bool {
        if !self.start.host.capabilities().consumed_through || self.live_order_disabled {
            return false;
        }
        let host = self.start.limits.allow_speculative_decisions;
        if host == Some(false) {
            return false;
        }
        let context = &self.run().execution_context;
        if !matches!(context.get(WORKFLOW_VM), Some(JsonValue::String(_))) {
            return false;
        }
        match context.get(SPECULATIVE_DECISIONS) {
            Some(JsonValue::Bool(stamp)) => *stamp,
            _ => host == Some(true),
        }
    }

    /// The `consumedThrough` mark of a write the workflow consumes ahead of
    /// its commit, as the SDK's `consumedThroughNow`: the highest slot the
    /// log holds a committed event at, never lower than the last mark, nor
    /// than the slot of the start of the step whose outcome it is, unless
    /// the delivery created the step ahead. `None` without speculative
    /// decisions, when no write carries one.
    fn consumed_through_now(&self, events: &[CreateEventRequest], creation: bool) -> Option<u64> {
        let outcome = events.first().filter(|_| !creation);
        self.consumed_through_of(outcome.map_or("", |event| &event.correlation_id))
    }

    /// The mark of the outcome of `step`, or of a creation when empty, as
    /// [`Self::consumed_through_now`] has it.
    pub(super) fn consumed_through_of(&self, step: &str) -> Option<u64> {
        if !self.speculative_decisions() {
            return None;
        }
        let start = Some(step)
            .filter(|step| !step.is_empty() && !self.created_ahead.contains(*step))
            .and_then(|step| {
                self.log
                    .events
                    .about(step)
                    .rev()
                    .find(|(_, known)| {
                        matches!(known.kind, EventKind::StepStarted(_))
                            && self.own.contains(&known.event_id)
                    })
                    .and_then(|(_, known)| known.event_id.slot())
            })
            .unwrap_or(0);
        Some(
            self.consumed_through
                .max(self.committed_through())
                .max(start),
        )
    }

    /// Reports whether the World answered a marked write without its mark.
    pub(crate) fn live_order_disabled(&self) -> bool {
        self.live_order_disabled
    }

    /// Reports whether the World recorded an outcome written ahead at a
    /// time other than the `occurredAt` it was sent.
    pub(crate) fn run_ahead_disabled(&self) -> bool {
        self.run_ahead_disabled
    }

    /// The highest slot up to which the log holds every committed event. An
    /// answer that left some below its own to a read is not counted until
    /// the read brings them.
    pub(super) fn committed_through(&self) -> u64 {
        let ahead = self.channel.pending();
        let highest = self.log.highest_slot(ahead);
        let held = self.log.positions() - ahead as u64;
        if highest <= held {
            return highest;
        }
        self.log.restored + self.log.dense(ahead) as u64
    }

    /// Notes the slot of an event the World pushed or a read brought, as the
    /// SDK's `observeEvent`: a write made ahead next lands above it. One of
    /// the write on the wire is not counted again with that write's.
    pub(crate) fn observe_event(&mut self, id: &EventId, event_type: &str, correlation_id: &str) {
        let Some(slot) = id.slot() else {
            return;
        };
        if slot <= self.log.named.max(self.committed_through()) {
            return;
        }
        self.log.named = slot;
        let sent = self.channel.sending.iter().flatten();
        let own = sent.flat_map(|write| &write.events).position(|event| {
            event.correlation_id == correlation_id && event_type_name(&event.kind) == event_type
        });
        if let Some(own) = own {
            self.channel.echoed.insert(own);
        }
    }

    /// The slot of the next event placed ahead of its commit: past every
    /// slot the World named and those the writes on their way take, as the
    /// SDK's writer predicts it, and past every event of the log.
    fn next_slot(&self) -> u64 {
        let unnamed = self.channel.pending() - self.channel.echoed.len();
        let named = self.log.named.max(self.committed_through());
        (named + unnamed as u64).max(self.log.highest_slot(0)) + 1
    }

    /// Notes that a read of the log found another writer's event at the
    /// slot of one written ahead, as the SDK's `noteDisplacedSpeculation`.
    pub(super) fn displaced_by_read(&mut self) {
        if !std::mem::replace(&mut self.displaced, true) {
            self.run_ahead_stats.repairs += 1;
            self.run_ahead_stats.repairs_read += 1;
        }
    }

    /// Gives the events the workflow took ahead of their commit the IDs the
    /// World gave them, each first ID of `renamed` becoming its second. All
    /// move at once: one may take the slot another left.
    fn rename(&mut self, mut renamed: Vec<(EventId, EventId)>) {
        renamed.retain(|(from, to)| from != to);
        if renamed.is_empty() {
            return;
        }
        for (from, _) in &renamed {
            self.own.remove(from);
        }
        self.own.extend(renamed.iter().map(|(_, to)| to.clone()));
        if let Some(fed) = self.sandbox_fed.as_mut() {
            for taken in fed {
                if let Some((_, to)) = renamed.iter().find(|(from, _)| from == taken) {
                    *taken = to.clone();
                }
            }
        }
        self.renamed.push(renamed);
    }

    /// Applies the renames of the events the workflow took to the workflow
    /// the host holds.
    pub(super) fn rename_taken(&mut self) {
        let steps = std::mem::take(&mut self.renamed);
        let Some(pass) = self.pass.as_mut() else {
            return;
        };
        for renamed in steps {
            let to = |id: &EventId| {
                renamed
                    .iter()
                    .find(|(from, _)| from == id)
                    .map_or_else(|| id.clone(), |(_, to)| to.clone())
            };
            for taken in &mut pass.taken {
                *taken = to(taken);
            }
            pass.seen = pass.seen.iter().map(to).collect();
        }
    }

    /// Goes on with the boundary the channel emptied before, as the SDK's
    /// orchestrator drains one that is not inert: the workflow takes the
    /// log again when a write was displaced or another writer's event
    /// landed.
    pub(super) fn drained_boundary(&mut self, now: Timestamp, pass: Pass) -> Action {
        if self.displaced || self.unseen_events || self.reload_log {
            self.pass = Some(pass);
            return self.after_drain(now);
        }
        self.declare_boundary(now, pass)
    }

    /// Goes on from the log once the channel emptied.
    pub(super) fn after_drain(&mut self, now: Timestamp) -> Action {
        if self.displaced && self.channel.speculates() {
            return self.drain_channel(State::DrainRead);
        }
        if self.reload_log {
            self.run_ahead_stats.repair_read = self.displaced;
            self.run_ahead_stats.repair_began = self.displaced.then_some(now);
            return self.read_after();
        }
        self.begin_pass(now)
    }

    /// Has the machine go on at `state` once the channel is empty.
    pub(super) fn drain_channel(&mut self, state: State) -> Action {
        self.state = state;
        Action::Settle
    }

    /// Goes on once the channel is empty, after [`Action::Settle`].
    pub(crate) fn channel_empty(&mut self, now: Timestamp) -> Action {
        match std::mem::replace(&mut self.state, State::ReadRun) {
            State::DrainBoundary(pass) => self.drained_boundary(now, *pass),
            State::DrainAfterPass => self.after_pass(now),
            State::DrainOutcomes | State::DrainFanOut => self.write_next_outcome(now),
            State::DrainRead => self.after_drain(now),
            State::DrainDiverged => self.replay_afresh(),
            State::DrainStopped => self
                .run_ahead_failed(now)
                .expect("a stopped run-ahead goes on once its last write is answered"),
            _ => unreachable!("only a draining orchestrator waits for the channel"),
        }
    }

    /// Goes on with the attempts the delivery awaits after the channel took
    /// an answer: when the workflow has an event to take, when an outcome
    /// waited for the run-ahead's depth, or when nothing runs any more.
    pub(crate) fn background_settled(&mut self, now: Timestamp) -> Option<Action> {
        if !matches!(self.state, State::AwaitingInline { .. }) || self.draining.is_some() {
            return None;
        }
        if self.drains_writes(now) {
            return None;
        }
        let idle = self.running.is_empty() && !self.channel.busy();
        let blocked = !self.outcomes.is_empty();
        // An answer without all the events before its own leaves them to the
        // read before the next pass, which waits for something to act on.
        let displaced = self.displaced && self.reload_log;
        if !blocked && !self.unseen_events && !displaced && !idle {
            return None;
        }
        self.resume_budget(now);
        if let Some(action) = self.settle_fan_out() {
            return Some(action);
        }
        Some(if blocked {
            self.write_next_outcome(now)
        } else if self.reload_log {
            self.after_drain(now)
        } else {
            self.begin_pass(now)
        })
    }
}

/// The reason a creation written ahead was refused, as the SDK words it.
fn refusal(event: &CreateEventRequest, error: &WorldError) -> String {
    format!(
        "a speculative {} was refused ({}: {})",
        event_type_name(&event.kind),
        crate::rules::errors::status(error),
        error.message
    )
}

impl Failure {
    /// Why the run-ahead stopped, as the warning about a refused start says.
    fn message(&self) -> &str {
        match self {
            Failure::Refused(error) | Failure::Start(error) => &error.message,
            Failure::Stopped(reason) | Failure::Hazard(reason) | Failure::Displaced(reason) => {
                reason
            }
        }
    }
}

/// Reports whether the World's fence refused the write.
fn superseded(error: &WorldError) -> bool {
    error.sentinel == IN_BAND_SUPERSEDED
}

/// Reports whether the World decided the write and refused it, as the SDK's
/// `isDefiniteRefusal`.
fn definite(error: &WorldError) -> bool {
    !super::retryable(error) && error.code != WorldErrorCode::Unimplemented
}
