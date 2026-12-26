//! Step latency telemetry: the fields the Workflow SDK records on the outcome
//! of an inline step's first attempt (`StepLatencyEventData`), so a backend
//! reads a run's step latencies from its events alone.
//!
//! When a pass's batch runs steps inline, the orchestrator decides from the
//! log as the replay saw it whether the batch's first step measures TTFS
//! (time to first step: the run's first steps, with nothing but the runtime
//! between the run's creation and them) and STSO (step-to-step overhead: a
//! step that follows the previous one's outcome back to back), as the SDK's
//! `computeStepLatencyTracking` does. Once the step's attempt returns, the
//! outcome carries the measurements, as the SDK's
//! `computeStepLatencyEventData` computes them. The core sees time only in
//! the host's feeds, so each instant is the `now` of the feed it acted on:
//! the step's code starts when the core has the host start it, its start is
//! written when the core sends the write, and a replay runs from the
//! activation that began it until the workflow yielded.

use crate::protocol::event::{Event, EventKind, StepTelemetry};
use crate::protocol::time::Timestamp;

/// How far below zero a duration may fall and still be read as clock skew
/// between machines, which counts as zero; anything further is a corrupt
/// anchor, and the measurement is dropped.
const MAX_CLOCK_SKEW_MS: i64 = 60_000;

/// What a batch's first inline step measures, decided when the batch is
/// scheduled: the SDK's `StepLatencyTracking`.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Tracking {
    /// The run's creation, when the step measures TTFS.
    ttfs_anchor: Option<i64>,
    /// The first pre-step `attr_set`, which ends the TTFS measurement when
    /// the log holds one.
    pre_step_attr_start: Option<i64>,
    /// The previous step's outcome, when the step measures STSO.
    prev_step_end: Option<i64>,
    /// The steps with an outcome in the log, with STSO.
    step_count: Option<u32>,
    /// The events of the log, with STSO.
    event_count: Option<u32>,
    /// The answer to the delivery's `run_started`, when the step measures
    /// TTFS and the delivery started the run.
    rsfs_anchor: Option<i64>,
    /// How long the replay that scheduled the batch ran.
    replay_ms: i64,
    /// The workflow the SDK held was resumed rather than replayed from its
    /// start.
    retained: bool,
    /// The delivery took the SDK's turbo path.
    turbo: bool,
    /// The step's start was written on its own rather than with a batch
    /// of creations, as the SDK's QuickJS engine starts a batch's lone new
    /// step (`createInlineStep`): its outcome reports no preclaimed start.
    started_alone: bool,
}

impl Tracking {
    /// Marks the step's start as written on its own, as the SDK's QuickJS
    /// engine writes it when it has no batch of creations to share.
    pub(super) fn start_alone(&mut self) {
        self.started_alone = true;
    }
}

/// The delivery's view of the pass whose batch runs steps inline.
pub(super) struct Scheduling<'a> {
    /// The log as the replay saw it, before the pass's own writes.
    pub(super) events: &'a [Event],
    /// The delivery's first read of the log held nothing but the run's
    /// creation and start and attribute writes.
    pub(super) started_clean: bool,
    /// The run's creation: the time in its ID, or else its record's.
    pub(super) run_created_at: Option<Timestamp>,
    /// When the answer to the `run_started` the delivery wrote arrived.
    pub(super) run_started_at: Option<Timestamp>,
    /// How long the replay that scheduled the batch ran.
    pub(super) replay_ms: i64,
    /// The workflow holds a wait that is not over.
    pub(super) has_waits: bool,
    /// The workflow holds a hook it has not disposed of.
    pub(super) has_hooks: bool,
    /// The workflow the SDK held was resumed rather than replayed.
    pub(super) retained: bool,
    /// The delivery took the SDK's turbo path.
    pub(super) turbo: bool,
}

/// How a step's attempt ran, for its outcome's telemetry.
pub(super) struct Attempt {
    /// The attempt's number, from 1.
    pub(super) attempt: u32,
    /// When the core had the host start the step's code.
    pub(super) code_started: Timestamp,
    /// When the core sent the write of the step's start.
    pub(super) start_sent: Option<Timestamp>,
    /// The step's start was written with its creation.
    pub(super) preclaimed: bool,
    /// The step's code started before its start was written.
    pub(super) optimistic: bool,
}

/// Decides what the first inline step of a batch measures, or `None` when it
/// measures neither TTFS nor STSO, as the SDK's `computeStepLatencyTracking`.
/// Hook writes before the batch are not subtracted from TTFS: the SDK
/// subtracts only those of earlier batches of the delivery, and any batch
/// after one that ran steps measures no TTFS.
pub(super) fn tracking(scheduling: Scheduling<'_>) -> Option<Tracking> {
    let events = scheduling.events;
    let mut ttfs =
        scheduling.started_clean && scheduling.run_created_at.is_some() && !scheduling.has_waits;
    let mut pre_step_attr_start: Option<i64> = None;
    if ttfs {
        for event in events {
            if disqualifies_ttfs(&event.kind) {
                ttfs = false;
                break;
            }
            if matches!(event.kind, EventKind::AttrSet(_)) {
                let at = event_time(event);
                pre_step_attr_start = Some(pre_step_attr_start.map_or(at, |min| min.min(at)));
            }
        }
    }
    let mut prev_step_end = None;
    let mut step_count = None;
    let mut event_count = None;
    let last = events.last();
    if !scheduling.has_waits
        && !scheduling.has_hooks
        && let Some(last) = last
        && is_outcome(&last.kind)
    {
        prev_step_end = Some(event_time(last));
        let mut ended: Vec<&str> = events
            .iter()
            .filter(|event| is_outcome(&event.kind))
            .map(|event| event.correlation_id.as_str())
            .collect();
        ended.sort_unstable();
        ended.dedup();
        step_count = Some(ended.len() as u32);
        event_count = Some(events.len() as u32);
    }
    if !ttfs && prev_step_end.is_none() {
        return None;
    }
    Some(Tracking {
        ttfs_anchor: ttfs
            .then(|| scheduling.run_created_at.map(|at| at.0))
            .flatten(),
        pre_step_attr_start: pre_step_attr_start.filter(|_| ttfs),
        prev_step_end,
        step_count,
        event_count,
        rsfs_anchor: ttfs
            .then(|| scheduling.run_started_at.map(|at| at.0))
            .flatten(),
        replay_ms: scheduling.replay_ms,
        retained: scheduling.retained,
        turbo: scheduling.turbo,
        started_alone: false,
    })
}

/// Returns the telemetry the outcome of an attempt records, as the SDK's
/// `computeStepLatencyEventData`: none for a retry, or when the step
/// measures neither TTFS nor STSO.
pub(super) fn telemetry(tracking: &Tracking, attempt: &Attempt) -> Option<StepTelemetry> {
    if attempt.attempt != 1 {
        return None;
    }
    let code_started = attempt.code_started.0;
    let measured = |raw: i64| (raw >= -MAX_CLOCK_SKEW_MS).then(|| raw.max(0) as u64);
    let ttfs_end = tracking.pre_step_attr_start.unwrap_or(code_started);
    let ttfs = tracking
        .ttfs_anchor
        .and_then(|anchor| measured(ttfs_end - anchor));
    let stso = tracking
        .prev_step_end
        .and_then(|end| measured(code_started - end));
    if ttfs.is_none() && stso.is_none() {
        return None;
    }
    let rsfs = tracking
        .rsfs_anchor
        .zip(attempt.start_sent)
        .map(|(anchor, sent)| (sent.0 - anchor).max(0) as u64);
    let mut optimizations = Vec::new();
    if tracking.turbo {
        optimizations.push("turbo".to_owned());
    }
    if attempt.optimistic {
        optimizations.push("optimisticStart".to_owned());
    }
    if attempt.preclaimed && !tracking.started_alone {
        optimizations.push("preclaimedStart".to_owned());
    }
    if tracking.retained {
        optimizations.push("retained".to_owned());
    }
    Some(StepTelemetry {
        ttfs,
        stso,
        step_count: stso.and(tracking.step_count),
        event_count: stso.and(tracking.event_count),
        rsfs,
        final_scheduling_replay: Some(tracking.replay_ms.max(0) as u64),
        optimizations: Some(optimizations),
    })
}

/// Reports whether an event before the first step makes the run's path to
/// it depend on more than the runtime: any step event, a hook payload, or a
/// wait.
fn disqualifies_ttfs(kind: &EventKind) -> bool {
    matches!(
        kind,
        EventKind::StepCreated(_)
            | EventKind::StepStarted(_)
            | EventKind::StepCompleted(_)
            | EventKind::StepFailed(_)
            | EventKind::StepRetrying(_)
            | EventKind::HookReceived(_)
            | EventKind::WaitCreated(_)
            | EventKind::WaitCompleted(_)
    )
}

fn is_outcome(kind: &EventKind) -> bool {
    matches!(kind, EventKind::StepCompleted(_) | EventKind::StepFailed(_))
}

/// When the writer decided the event, or else when the World appended it.
fn event_time(event: &Event) -> i64 {
    event.occurred_at.unwrap_or(event.created_at).0
}
