//! Running ahead of an inline step's result.
//!
//! When an inline attempt returns, the orchestrator writes its outcome and
//! replays, so the workflow takes the result and declares what it does next,
//! which the orchestrator writes in turn: two writes for each step of a
//! sequence. On a World whose batches stop at a refused outcome (one that
//! declares `batchOutcomeBarrier`, and every Store World, whose writes the
//! core decides), the orchestrator instead hands up to
//! [`Limits::run_ahead_depth`] completed attempts' results to the workflow
//! before their `step_completed`s are written, as the SDK's run-ahead does,
//! and writes the outcomes in the same batch as the declarations the
//! workflow then makes: one write for each step. The core makes one write
//! at a time, so on any other World running ahead would save no write: the
//! outcomes would still go alone, before the write the workflow decided.
//!
//! [`Limits::run_ahead_depth`]: crate::protocol::worker::Limits::run_ahead_depth
//!
//! The workflow runs ahead only on what no other writer can change, and
//! nothing it does becomes visible before the outcome commits:
//!
//! - The boundary is inert: every step the log leaves open runs in this
//!   delivery, and the run has no open hook, wait due soon, rate limit call or lock
//!   call. No other writer can then add an event the workflow would take as
//!   a job, so a replay of the log in slot order takes the same jobs in the
//!   same order, whatever another writer commits before the batch.
//! - The outcome is the first event of the delivery's next write, whatever
//!   that is, so it keeps its place in the log: before every event the
//!   workflow decided after taking it. A write that cannot carry it (a
//!   hook's, a lock call's, an attribute write's), and a read of the run,
//!   go out once the outcome is written alone first.
//! - The World refuses everything after a refused outcome in the batch, so
//!   nothing the workflow decided from a result commits without it. A
//!   refused outcome ends the delivery as a refused outcome write does.
//! - The steps the workflow starts next run, and their messages and the
//!   delivery's end go out, only after the batch commits. A delivery that
//!   stops first leaves the step started inline without a result, which the
//!   next orchestrator runs again, as when it stops after the step returns
//!   and before its outcome is written.

use std::collections::HashSet;

use super::inline::{InlineRun, log_steps, step_telemetry};
use super::{
    BATCH_EVENT_ALLOWANCE, MAX_BATCH_BYTES, MAX_BATCH_EVENTS, OrchestratorDelivery, payload_size,
};
use crate::delivery::{Action, Appended, devalue_text, retry};
use crate::protocol::event::{Event, EventKind, NewEvent, StepResultData};
use crate::protocol::ids::EventId;
use crate::protocol::time::Timestamp;
use crate::protocol::value::Value as JsonValue;
use crate::protocol::worker::StepOutcome;
use crate::protocol::world::{EventBatchResult, WorldCall, WorldError, WorldResult};
use crate::step::{AttemptResult, attempt_result};

/// The execution context key of the engine a run records, as the SDK's
/// `workflowVm`.
const WORKFLOW_VM: &str = "workflowVm";
/// The execution context key of a run's own setting for speculative
/// decisions, as the SDK's `SPECULATIVE_DECISIONS_CONTEXT_KEY`.
pub(crate) const SPECULATIVE_DECISIONS: &str = "allowSpeculativeDecisions";

/// The clock skew allowed an open wait when the limits leave it unset, as
/// the SDK's `OPEN_WAIT_CLOCK_SKEW_MS`.
const OPEN_WAIT_CLOCK_SKEW_MS: i64 = 30_000;
/// The least allowance run-ahead's wait check uses, as the SDK's
/// `MIN_RUN_AHEAD_WAIT_ALLOWANCE_MS`.
const MIN_RUN_AHEAD_WAIT_ALLOWANCE_MS: i64 = 1_000;
/// How many outcomes a delivery runs ahead of when the limits leave it
/// unset, as the SDK's `RUN_AHEAD_DEPTH`.
const RUN_AHEAD_DEPTH: u32 = 10;
/// The most outcomes a delivery runs ahead of, as the SDK's
/// `MAX_RUN_AHEAD_DEPTH`.
const MAX_RUN_AHEAD_DEPTH: u32 = 16;

/// An outcome the workflow took before it was written.
pub(super) struct Ahead {
    /// The ID the workflow took it under, until the World gives it one.
    pub(super) provisional: EventId,
    pub(super) event: NewEvent,
}

/// How the write in flight carries the outcomes written ahead.
#[derive(Clone, Copy)]
pub(super) enum Carried {
    /// Before the one event of a write that was an `events.create`.
    Create,
    /// Before the events of a batch.
    Batch,
    /// Alone, before the call in `after_ahead`.
    Alone,
}

impl OrchestratorDelivery {
    /// Reports whether the workflow may take the results of the attempts
    /// that returned before their outcomes are written: each completed, they
    /// are within the run-ahead depth, the World, or the core on a Store
    /// World, stops a batch at a refused outcome, the delivery's replay
    /// never diverged, the workflow the SDK holds is in step with the log,
    /// the inline window and the replay budget last, and the boundary is
    /// inert.
    pub(super) fn runs_ahead(&self, now: Timestamp) -> bool {
        let start = &self.start;
        let barrier = start.capabilities().batch_outcome_barrier || start.store.is_some();
        let depth = self.run_ahead_depth();
        if !barrier
            || self.outcomes.len() > depth as usize
            || !self.divergences.is_empty()
            || !self.create_batch
            || self.outcomes.is_empty()
            || !self.ahead.is_empty()
            || self.pass.is_none()
            || self.restart
            || self.reload_log
            || self.run_ahead_restarts > 0
            || self.unseen_events
            || self.budget_spent_by(now) >= self.replay_timeout()
            // Past the inline window the next pass hands off, so the
            // outcomes are written before it.
            || now.0 >= self.inline_deadline()
        {
            return false;
        }
        // As the SDK writes a `step_completed` or a `step_failed` ahead: an
        // attempt left to retry hands the step to its own message instead.
        let completed = self.outcomes.iter().all(|(run, outcome)| {
            !matches!(
                self.attempt_result(now, run, outcome.clone()),
                AttemptResult::Retrying { .. }
            )
        });
        let fits = self
            .event_limit()
            .is_none_or(|limit| self.workflow_events() + self.outcomes.len() < limit as usize);
        completed && fits && self.inert(now)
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

    /// The most outcomes a delivery runs ahead of: the limits' depth, or
    /// the SDK's default, at most its ceiling.
    pub(super) fn run_ahead_depth(&self) -> u32 {
        self.start
            .limits
            .run_ahead_depth
            .unwrap_or(RUN_AHEAD_DEPTH)
            .min(MAX_RUN_AHEAD_DEPTH)
    }

    /// Hands the results of the attempts that returned to the workflow
    /// before their outcomes are written: the log holds each outcome under a
    /// provisional ID until the delivery's next write carries it.
    pub(super) fn run_ahead(&mut self, now: Timestamp) -> Action {
        while let Some((run, outcome)) = self.outcomes.pop_front() {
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
                AttemptResult::Failed(error) => EventKind::StepFailed(StepResultData {
                    step_name: run.name.clone(),
                    workflow_name: self.run().workflow_name.clone(),
                    attempt: run.attempt,
                    error: Some(self.wrap(devalue_text(&error))),
                    telemetry: step_telemetry(&run),
                    ..Default::default()
                }),
                AttemptResult::Retrying { .. } => {
                    unreachable!("a delivery runs ahead of an attempt that retries")
                }
            };
            let mut event = self.new_event(kind, run.id.0.clone(), now);
            event.consumed_through = self.consumed_through_now();
            let provisional = EventId(format!("ahead_{}", run.id.0));
            self.log.events.push(Event {
                run_id: self.run().run_id.clone(),
                event_id: provisional.clone(),
                kind: event.kind.clone(),
                correlation_id: event.correlation_id.clone(),
                created_at: now,
                occurred_at: Some(now),
                resume_id: None,
                spec_version: event.spec_version,
                consumed_through: event.consumed_through,
            });
            self.ahead.push(Ahead { provisional, event });
        }
        self.begin_pass(now)
    }

    /// Reports whether the delivery decides ahead of its writes beside
    /// other writers, as the SDK's `speculativeDecisions`: the World stores
    /// `consumedThrough`, and the run allows speculative decisions
    /// (`allowsSpeculativeDecisions`). The run must record its engine
    /// (`workflowVm`); its own `allowSpeculativeDecisions` stamp decides,
    /// and a run without one follows the host's setting, which turns them
    /// off for every run when `false`.
    pub(super) fn speculative_decisions(&self) -> bool {
        if !self.start.capabilities().consumed_through || self.live_order_disabled {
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
    /// log holds a committed event at, never lower than the last mark.
    /// `None` without speculative decisions, when no write carries one.
    fn consumed_through_now(&mut self) -> Option<u64> {
        if !self.speculative_decisions() {
            return None;
        }
        self.consumed_through = self.consumed_through.max(self.committed_events() as u64);
        Some(self.consumed_through)
    }

    /// Checks that the World echoed the `consumedThrough` mark `sent` of the
    /// write that `results` answer, as the SDK's `checkConsumedThrough`: a
    /// World that doesn't would replay the log in slot order. The delivery
    /// then makes no more marked writes, and the process none for the World
    /// (`disableRunAheadLiveOrderFor`); its run-ahead stops, and once the
    /// answer is taken it continues in place from a fresh load, with no
    /// run-ahead for the rest of it, as the SDK's exit `run-ahead-restart`.
    pub(super) fn check_consumed_through(
        &mut self,
        sent: u64,
        results: &[Result<WorldResult, WorldError>],
    ) {
        let echoed = |event: &Event| event.consumed_through == Some(sent);
        let all_echoed = results.iter().all(|result| match result {
            Ok(WorldResult::Event(result)) => result.event.as_ref().is_none_or(echoed),
            Ok(WorldResult::EventBatch(batch)) => batch
                .results
                .iter()
                .flatten()
                .all(|result| result.event.as_ref().is_none_or(echoed)),
            _ => true,
        });
        if all_echoed || self.live_order_disabled {
            return;
        }
        self.live_order_disabled = true;
        self.reload_log = true;
        self.drop_starting = true;
        self.run_ahead_restarts += 1;
        let reason = "the World does not return the consumedThrough of an in-band write";
        self.info(
            "Run-ahead stopped before writing from a speculative state; continuing in place from a fresh load",
            vec![
                ("workflowRunId", self.message.run_id.0.clone().into()),
                ("reason", reason.into()),
                ("runAheadRestarts", self.run_ahead_restarts.into()),
            ],
        );
        self.exit = Some(
            "run-ahead-restart:the World does not return the consumedThrough of an in-band write"
                .into(),
        );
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

    /// The mark of the events of `call`.
    fn mark_of(call: &WorldCall) -> Option<u64> {
        match call {
            WorldCall::EventsCreate(input) => input.event.consumed_through,
            WorldCall::EventsCreateBatch(input) => {
                input.events.iter().find_map(|event| event.consumed_through)
            }
            _ => None,
        }
    }

    /// Reports whether no other writer can add an event the workflow takes
    /// as a job: every step the log leaves open runs in this delivery, and
    /// the run has no open hook, wait due soon, rate limit call or lock call. With
    /// speculative decisions, open steps, hooks and waits don't count: a
    /// replay consumes another writer's event where this delivery did, by
    /// the marks of its writes.
    fn inert(&self, now: Timestamp) -> bool {
        let speculative = self.speculative_decisions();
        // A wait counts only when it is due within the window: the earlier
        // of now and the inline window's end, plus the clock skew allowed
        // an open wait, as the SDK's `getRunAheadWaitWindowEndMs`. One due
        // later is completed by this orchestrator at the top of a later
        // pass, or by its timer's delivery, which the fence orders.
        let skew = self
            .start
            .limits
            .open_wait_clock_skew
            .map_or(OPEN_WAIT_CLOCK_SKEW_MS, |skew| skew.0 as i64);
        let window_end =
            now.0.min(self.inline_deadline()) + skew.max(MIN_RUN_AHEAD_WAIT_ALLOWANCE_MS);
        let own: HashSet<&str> = self
            .running
            .iter()
            .chain(self.outcomes.iter().map(|(run, _)| run))
            .map(|run| run.id.0.as_str())
            .collect();
        if !speculative
            && log_steps(&self.log.events)
                .iter()
                .any(|step| !step.terminal && !own.contains(step.id))
        {
            return false;
        }
        let mut open = HashSet::new();
        if !speculative && let Some((hook, _)) = self.start_hook() {
            open.insert(hook.0);
        }
        for event in &self.log.events {
            let id = event.correlation_id.clone();
            match &event.kind {
                EventKind::HookCreated(_) if !speculative => {
                    open.insert(id);
                }
                EventKind::WaitCreated(data) if !speculative && data.resume_at.0 <= window_end => {
                    open.insert(id);
                }
                EventKind::RateCreated(_) | EventKind::LockCreated(_) => {
                    open.insert(id);
                }
                EventKind::HookDisposed(_)
                | EventKind::WaitCompleted(_)
                | EventKind::RateAcquired(_)
                | EventKind::RateFailed(_)
                | EventKind::LockReleased(_)
                | EventKind::LockFailed(_) => {
                    open.remove(&id);
                }
                _ => {}
            }
        }
        open.is_empty()
    }

    /// The events of the log the World committed: all but the outcomes
    /// written ahead, which end it.
    pub(super) fn committed_events(&self) -> usize {
        self.log.positions() as usize - self.ahead.len()
    }

    /// Returns the write that carries the outcomes written ahead before
    /// `event`, or, when `event` cannot go in a batch with them, writes them
    /// alone first and sends `event`'s write after.
    pub(super) fn create_after_ahead(&mut self, mut event: NewEvent) -> WorldCall {
        event.consumed_through = self.consumed_through_now();
        if joins_create(&event.kind) && self.fits_ahead(std::slice::from_ref(&event)) {
            let mut events: Vec<NewEvent> = self.ahead.iter().map(|a| a.event.clone()).collect();
            events.push(event);
            self.ahead_sent = Some(Carried::Create);
            let call = self.batch_call(events);
            self.mark_sent = Self::mark_of(&call);
            return call;
        }
        let call = self.event_call(event);
        self.after_ahead(call)
    }

    /// Returns the batch that carries the outcomes written ahead before
    /// `events`, or, when they don't fit in one batch, writes the outcomes
    /// alone first and sends `events` after.
    pub(super) fn batch_after_ahead(&mut self, mut events: Vec<NewEvent>) -> WorldCall {
        // The declarations the workflow made after taking the outcomes
        // carry their mark too.
        let mark = self.consumed_through_now();
        for event in &mut events {
            event.consumed_through = mark;
        }
        if self.fits_ahead(&events) {
            let mut carried: Vec<NewEvent> = self.ahead.iter().map(|a| a.event.clone()).collect();
            carried.extend(events);
            self.ahead_sent = Some(Carried::Batch);
            let call = self.batch_call(carried);
            self.mark_sent = Self::mark_of(&call);
            return call;
        }
        let call = self.batch_call(events);
        self.after_ahead(call)
    }

    /// Writes the outcomes written ahead alone, and keeps `call` to make
    /// once they are written.
    pub(super) fn after_ahead(&mut self, call: WorldCall) -> WorldCall {
        let events = self.ahead.iter().map(|a| a.event.clone()).collect();
        self.after_ahead = Some(call);
        self.ahead_sent = Some(Carried::Alone);
        let call = self.batch_call(events);
        self.mark_sent = Self::mark_of(&call);
        call
    }

    /// Whether the outcomes written ahead and `events` fit in one batch.
    fn fits_ahead(&self, events: &[NewEvent]) -> bool {
        let all = || self.ahead.iter().map(|a| &a.event).chain(events);
        let bytes: usize = all()
            .map(|event| BATCH_EVENT_ALLOWANCE + payload_size(&event.kind))
            .sum();
        all().count() <= MAX_BATCH_EVENTS && bytes <= MAX_BATCH_BYTES
    }

    /// Takes the answer of the write that carried the outcomes written
    /// ahead: takes their results, and returns the rest of the answer as
    /// the call they went ahead of would have been answered, or `None` when
    /// they went alone. A refused outcome ends the delivery as a refused
    /// outcome write does.
    pub(super) fn take_ahead(
        &mut self,
        now: Timestamp,
        carried: Carried,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Result<Option<Result<WorldResult, WorldError>>, Action> {
        const CALL: &str = "events.createBatch";
        let ahead = std::mem::take(&mut self.ahead);
        let committed = self.log.events.len() - ahead.len();
        self.log.events.truncate(committed);
        // The log positions before the outcomes, counting those a restored
        // checkpoint holds.
        let committed_positions = self.log.positions() as usize;
        let mut batch = match result {
            Some(Ok(WorldResult::EventBatch(batch))) => batch,
            Some(Err(error)) => return Err(self.refused(now, CALL, &error)),
            _ => return Err(retry(format!("{CALL} returned no results"))),
        };
        let expected = ahead.len()
            + match carried {
                Carried::Create => 1,
                Carried::Batch => 0,
                Carried::Alone => 0,
            };
        if batch.results.len() < expected {
            return Err(retry(format!("{CALL} returned too few results")));
        }
        let rest = batch.results.split_off(ahead.len());
        // As for any batch, the slots the World reports it allocated, or
        // else those the outcomes took; the rest of the answer counts its
        // own.
        match batch.allocated {
            Some(allocated) => self.in_band += allocated,
            None => {
                let allocated: u64 = batch
                    .results
                    .iter()
                    .flatten()
                    .map(|result| self.allocated(result))
                    .sum();
                self.in_band += allocated;
            }
        }
        let own: HashSet<EventId> = batch
            .results
            .iter()
            .chain(&rest)
            .flatten()
            .map(|result| result.appended().event_id.clone())
            .collect();
        let reported = std::mem::take(&mut batch.events);
        // Each outcome's place in the log as the workflow took it: the slot
        // after the events the log held, in order.
        let placed: Vec<(u64, &'static str)> = ahead
            .iter()
            .enumerate()
            .map(|(index, outcome)| {
                let slot = (committed_positions + 1 + index) as u64;
                (slot, outcome.event.kind.event_type().as_str())
            })
            .collect();
        let mut displaced = self.displaced_by(&reported, &placed);
        // As the SDK's run-ahead, a World that keeps its own time for an
        // outcome written ahead gave the workflow a `Date.now()` its replay
        // never reproduces: no run-ahead for it again in this process.
        let elsewhen = ahead.iter().zip(&batch.results).any(|(outcome, result)| {
            result
                .as_ref()
                .is_ok_and(|result| Some(result.appended().created_at) != outcome.event.occurred_at)
        });
        let has_more = batch.has_more;
        self.merge_reported(reported, has_more, |id| own.contains(id));
        for ((outcome, result), &(slot, event_type)) in
            ahead.into_iter().zip(batch.results).zip(&placed)
        {
            match result {
                Ok(result) => {
                    let id = &result.appended().event_id;
                    if displaced.is_none() && id.slot().is_some_and(|at| at != slot) {
                        displaced = Some(format!(
                            "the speculative {event_type} placed at {} committed at {}",
                            EventId::for_slot(slot).0,
                            id.0
                        ));
                    }
                    self.ahead_ids
                        .push((outcome.provisional, result.appended().event_id.clone()));
                    self.absorb(result);
                }
                Err(error) => return Err(self.refused(now, CALL, &error)),
            }
        }
        if elsewhen {
            // The SDK's check rejects the write's commit, so the attempts
            // whose start it carried don't run.
            self.run_ahead_disabled = true;
            self.drop_starting = true;
            self.restart_after_displacement(
                "the World does not record an in-band write at its occurredAt".into(),
            );
        } else if let Some(reason) = displaced {
            let reason = if has_more {
                "a speculative write was displaced by events the World did not report".into()
            } else {
                reason
            };
            self.restart_after_displacement(reason);
        }
        let counted = batch.allocated.is_some();
        Ok(match carried {
            Carried::Alone => None,
            Carried::Create => Some(match rest.into_iter().next() {
                Some(Ok(mut result)) => {
                    if counted {
                        result.allocated = Some(0);
                    }
                    Ok(WorldResult::Event(Box::new(result)))
                }
                Some(Err(error)) => Err(error),
                None => unreachable!("the batch's results were counted"),
            }),
            Carried::Batch => Some(Ok(WorldResult::EventBatch(EventBatchResult {
                results: rest,
                events: Vec::new(),
                has_more: false,
                allocated: counted.then_some(0),
            }))),
        })
    }

    /// On a sandboxed engine, which can't take back an event it consumed,
    /// the reason another writer's event in `reported` displaced an outcome
    /// written ahead from the slot the workflow took it at, as the SDK's
    /// QuickJS orchestrator words it. On `node` the next replay takes the
    /// log as it committed.
    fn displaced_by(&self, reported: &[Event], placed: &[(u64, &str)]) -> Option<String> {
        if !self.sandboxed() {
            return None;
        }
        reported.iter().find_map(|event| {
            let slot = event.event_id.slot()?;
            let (_, event_type) = placed.iter().find(|(at, _)| *at == slot)?;
            Some(format!(
                "the speculative {event_type} placed at {} was displaced by a {}",
                EventId::for_slot(slot).0,
                event.kind.event_type().as_str()
            ))
        })
    }

    /// Continues the delivery in place from a fresh load once its run-ahead
    /// stopped for `reason` (another writer displaced an outcome written
    /// ahead, or the World recorded one at another time), with no run-ahead
    /// for the rest of it, as the SDK does (exit `run-ahead-restart`).
    pub(super) fn restart_after_displacement(&mut self, reason: String) {
        self.reload_log = true;
        self.run_ahead_restarts += 1;
        self.info(
            "Run-ahead stopped before writing from a speculative state; continuing in place from a fresh load",
            vec![
                ("workflowRunId", self.message.run_id.0.clone().into()),
                ("reason", reason.clone().into()),
                ("runAheadRestarts", self.run_ahead_restarts.into()),
            ],
        );
        self.exit = Some(format!("run-ahead-restart:{reason}"));
    }

    /// Returns the call the outcomes written ahead went before, fenced and
    /// counted from the log their write left.
    pub(super) fn call_after_ahead(&mut self) -> WorldCall {
        let mut call = self
            .after_ahead
            .take()
            .expect("outcomes written alone go before a call");
        let count = Some(self.committed_events() as u64);
        match &mut call {
            WorldCall::EventsCreate(input) => {
                input.options.expected_seq_in_band = Some(self.in_band);
                input.options.event_count = count;
            }
            WorldCall::EventsCreateBatch(input) => {
                input.expected_seq_in_band = Some(self.in_band);
                input.event_count = count;
            }
            _ => {}
        }
        self.mark_sent = Self::mark_of(&call);
        // A read of the log's tail that waited for the outcomes gets its
        // deadline as it is sent.
        if matches!(call, WorldCall::EventsList(_)) {
            self.arm_read_deadline();
        }
        call
    }

    /// Gives the events the workflow took ahead of their write the IDs the
    /// World gave them, in the workflow the SDK holds, or on a sandboxed
    /// engine in the events its workflow took, which then goes on from them.
    pub(super) fn rename_ahead(&mut self) {
        let renames = std::mem::take(&mut self.ahead_ids);
        if let Some(fed) = self.sandbox_fed.as_mut() {
            for (provisional, id) in &renames {
                for taken in fed.iter_mut().filter(|taken| *taken == provisional) {
                    *taken = id.clone();
                }
            }
        }
        let Some(pass) = self.pass.as_mut() else {
            return;
        };
        for (provisional, id) in renames {
            for taken in pass.taken.iter_mut().filter(|taken| **taken == provisional) {
                *taken = id.clone();
            }
            if pass.seen.remove(&provisional) {
                pass.seen.insert(id);
            }
        }
    }
}

/// Reports whether an event written with `events.create` may go in a batch
/// after the outcomes written ahead: the events of steps, waits and the
/// run's end, which every World takes in a batch. Hook, attribute, rate
/// limit and lock writes go alone, as the SDK writes them.
fn joins_create(kind: &EventKind) -> bool {
    matches!(
        kind,
        EventKind::StepCreated(_)
            | EventKind::StepStarted(_)
            | EventKind::StepCompleted(_)
            | EventKind::StepFailed(_)
            | EventKind::StepRetrying(_)
            | EventKind::WaitCreated(_)
            | EventKind::WaitCompleted(_)
            | EventKind::RunCompleted(_)
            | EventKind::RunFailed(_)
    )
}
