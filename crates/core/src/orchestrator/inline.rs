//! Inline steps: steps an orchestrator runs itself instead of queueing them.
//!
//! An orchestrator runs up to `Limits.maxInlineSteps` new steps inline while it
//! is within `maxInlineStepsDuration` of its start. An inline step's first
//! `step_started`, with its input, creates it in the declarations' batch. The
//! orchestrator runs its attempts one at a time, writes each outcome in-band,
//! and replays, so the workflow takes the result in the same delivery. An
//! attempt that fails with a retry hands the step to step deliveries for good,
//! and a orchestrator that finds an inline attempt started without a result
//! (its delivery stopped) runs the next attempt.

use std::collections::HashMap;

use super::{OrchestratorDelivery, State, carried_input, step_message_key};
use crate::delivery::run_context;
use crate::delivery::{Action, retry};
use crate::envelope;
use crate::protocol::event::{Event, EventKind, StepResultData, StepStartedData};
use crate::protocol::ids::{EventId, StepId};
use crate::protocol::payload::{EncodedValue, Payload};
use crate::protocol::queue::QueueMessage;
use crate::protocol::time::{Millis, Timestamp};
use crate::protocol::worker::{InlinePolicy, StepInvocation, StepOutcome};
use crate::protocol::world::{WorldError, WorldResult};
use crate::step::{
    AttemptResult, DEFAULT_MAX_RETRIES, attempt_result, exceeded_retries, not_registered,
    step_retention,
};

/// How many new steps an orchestrator runs inline at once when the host sets no
/// limit, and the most it may set.
pub const DEFAULT_MAX_INLINE_STEPS: u32 = 3;
const MAX_INLINE_STEPS_LIMIT: u32 = 16;
/// How long after its start an orchestrator starts new steps inline when the
/// host sets no duration.
pub const DEFAULT_MAX_INLINE_STEPS_DURATION: Millis = Millis(2 * 60 * 1000);

/// An attempt of an inline step the orchestrator runs.
pub(super) struct InlineRun {
    pub(super) id: StepId,
    pub(super) name: String,
    pub(super) attempt: u32,
    /// The attempt's `step_started` is written: an inline step's first,
    /// which the declarations' batch holds.
    pub(super) started: bool,
    pub(super) input: EncodedValue,
}

/// A step as the log records it.
pub(super) struct LogStep<'a> {
    pub(super) id: &'a str,
    pub(super) name: &'a str,
    pub(super) inline: bool,
    /// The step's creation, when a `step_created` recorded it.
    pub(super) created_at: Option<Timestamp>,
    /// The event that created it: its `step_created`, or an inline step's
    /// first `step_started`.
    pub(super) created_event_id: &'a EventId,
    /// Its input, as its creation event holds it.
    pub(super) input: Option<&'a Payload>,
    /// The time of its creation event.
    pub(super) creation_time: Timestamp,
    pub(super) starts: u32,
    pub(super) last_started_at: Option<Timestamp>,
    pub(super) terminal: bool,
    pub(super) retried: bool,
    /// The last of its events is a `step_retrying`, and the message of the
    /// orchestrator that wrote it, when an orchestrator did.
    pub(super) retrying: Option<(Timestamp, &'a str)>,
}

impl OrchestratorDelivery {
    /// Decides which of the pass's new steps run inline, in order: those the
    /// workflow asks to, and the rest while the orchestrator has inline slots
    /// left.
    pub(super) fn plan_inline(&self, now: Timestamp, policies: &[InlinePolicy]) -> Vec<bool> {
        let limits = &self.start.limits;
        let max = limits
            .max_inline_steps
            .unwrap_or(DEFAULT_MAX_INLINE_STEPS)
            .min(MAX_INLINE_STEPS_LIMIT) as usize;
        let window = limits
            .max_inline_steps_duration
            .unwrap_or(DEFAULT_MAX_INLINE_STEPS_DURATION);
        let in_window = now.0 < self.start.now.0 + window.0 as i64;
        let open = log_steps(&self.log.events)
            .iter()
            .filter(|step| runnable(step) && !self.ran_inline.contains(step.id))
            .count();
        let mut slots = if in_window {
            max.saturating_sub(open + self.inline_queue.len())
        } else {
            0
        };
        policies
            .iter()
            .map(|policy| match policy {
                InlinePolicy::Always => true,
                InlinePolicy::Never => false,
                InlinePolicy::Auto if slots > 0 => {
                    slots -= 1;
                    true
                }
                InlinePolicy::Auto => false,
            })
            .collect()
    }

    /// Queues the next attempt of each inline step the log leaves open that
    /// this delivery has not run: a stopped delivery started it.
    pub(super) fn queue_open_inline(&mut self) -> Result<(), Action> {
        let mut open = Vec::new();
        for step in log_steps(&self.log.events) {
            if !runnable(&step) || self.ran_inline.contains(step.id) {
                continue;
            }
            let input = match self.creation_input(step.id) {
                Ok(input) => input,
                Err(message) => return Err(retry(message)),
            };
            open.push(InlineRun {
                id: StepId(step.id.to_owned()),
                name: step.name.to_owned(),
                attempt: step.starts + 1,
                started: false,
                input,
            });
        }
        for run in open {
            self.ran_inline.insert(run.id.0.clone());
            self.inline_queue.push_back(run);
        }
        Ok(())
    }

    /// Runs the next queued inline attempt, or ends the pass.
    pub(super) fn next_inline(&mut self, now: Timestamp) -> Action {
        let Some(run) = self.inline_queue.pop_front() else {
            return self.after_pass(now);
        };
        let max_retries = self.max_retries(&run.name);
        if !self
            .start
            .registry
            .steps
            .iter()
            .any(|step| step.name == run.name)
        {
            let error = not_registered(&run.name);
            return self.write_inline_failure(now, &run, error.to_devalue().into_bytes(), false);
        }
        if run.attempt > 1 {
            let lost = super::locks::lost_lock_at_retry(&self.log.events, &run.id.0, now);
            if let Some(lost) = lost {
                let error = lost.error().to_devalue().into_bytes();
                return self.write_inline_failure(now, &run, error, false);
            }
        }
        if run.attempt > max_retries + 1 {
            let last_started_at = self
                .step_events(&run.id.0)
                .filter(|event| matches!(event.kind, EventKind::StepStarted(_)))
                .map(|event| event.created_at)
                .last();
            let error = exceeded_retries(&run.name, max_retries, run.attempt, last_started_at);
            return self.write_inline_failure(now, &run, error.to_devalue().into_bytes(), false);
        }
        if run.started {
            return self.invoke(now, run);
        }
        let kind = EventKind::StepStarted(StepStartedData {
            step_name: run.name.clone(),
            attempt: run.attempt,
            ..Default::default()
        });
        let event = self.new_event(kind, run.id.0.clone(), now);
        let call = self.create_event(event);
        self.state = State::StartInline(Box::new(run));
        Action::Effects(vec![call])
    }

    /// Takes the result of an inline attempt's `step_started`.
    pub(super) fn inline_started(
        &mut self,
        now: Timestamp,
        run: InlineRun,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        match self.written(now, result) {
            Ok(()) => self.invoke(now, run),
            Err(action) => action,
        }
    }

    /// Takes the outcome of the inline attempt the SDK ran and writes it.
    pub(crate) fn on_step(&mut self, now: Timestamp, outcome: StepOutcome) -> Action {
        let State::RunningInline(run) = std::mem::replace(&mut self.state, State::ReadRun) else {
            unreachable!("only an orchestrator running a step inline takes an outcome");
        };
        self.resume_budget(now);
        let max_retries = self.max_retries(&run.name);
        // A retry is carried by a message sent now.
        match attempt_result(&run.name, run.attempt, max_retries, now, Some(now), outcome) {
            AttemptResult::Completed(output) => {
                let result = self.wrap(&output);
                let kind = EventKind::StepCompleted(StepResultData {
                    step_name: run.name.clone(),
                    workflow_name: self.run().workflow_name.clone(),
                    result: Some(result),
                    ..Default::default()
                });
                self.write_inline_outcome(now, &run, kind, false, None)
            }
            AttemptResult::Failed(error) => self.write_inline_failure(now, &run, error, true),
            AttemptResult::Retrying { error, retry_at } => {
                let error = self.wrap(&error);
                let kind = EventKind::StepRetrying(StepResultData {
                    step_name: run.name.clone(),
                    attempt: run.attempt,
                    error: Some(error),
                    retry_after: Some(retry_at),
                    creator_message_id: self.message_id(),
                    ..Default::default()
                });
                let run_info = self.run();
                let steps = log_steps(&self.log.events);
                let created = steps.iter().find(|step| step.id == run.id.0);
                let handoff = QueueMessage {
                    run_id: run_info.run_id.clone(),
                    workflow_name: run_info.workflow_name.clone(),
                    deployment_id: run_info.deployment_id.clone(),
                    run_spec_version: crate::protocol::SPEC_VERSION,
                    step_id: Some(run.id.clone()),
                    step_name: run.name.clone(),
                    step_attempt: Some(run.attempt + 1),
                    step_created_event_id: created.map(|step| step.created_event_id.clone()),
                    step_input: created.and_then(|step| carried_input(run_info, step.input)),
                    run_context: Some(run_context(run_info)),
                    not_before: Some(retry_at),
                    idempotency_key: step_message_key(&run.id.0, &run.name),
                    retention: Some(step_retention(max_retries)),
                    ..Default::default()
                };
                self.write_inline_outcome(now, &run, kind, false, Some(handoff))
            }
        }
    }

    /// Takes the result of an inline attempt's outcome, queues the step's
    /// retry when it failed with one, and replays.
    pub(super) fn inline_written(
        &mut self,
        now: Timestamp,
        handoff: Option<QueueMessage>,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        if let Err(action) = self.written(now, result) {
            return action;
        }
        match handoff {
            Some(message) => {
                self.state = State::HandOff;
                Action::Effects(vec![crate::protocol::world::WorldCall::Queue(Box::new(
                    message,
                ))])
            }
            None => self.begin_pass(now),
        }
    }

    /// Has the SDK run an inline attempt, whose time the replay budget does
    /// not charge.
    fn invoke(&mut self, now: Timestamp, run: InlineRun) -> Action {
        self.pause_budget(now);
        let started_at = self
            .step_events(&run.id.0)
            .find(|event| matches!(event.kind, EventKind::StepStarted(_)))
            .map_or(self.start.now, |event| event.created_at);
        let invocation = StepInvocation {
            run: self.run_info(),
            step_id: run.id.clone(),
            step_name: run.name.clone(),
            input: run.input.clone(),
            attempt: run.attempt,
            max_attempts: self.max_retries(&run.name) + 1,
            started_at,
            inline: true,
        };
        self.state = State::RunningInline(Box::new(run));
        Action::RunStep(Box::new(invocation))
    }

    fn write_inline_failure(
        &mut self,
        now: Timestamp,
        run: &InlineRun,
        error: Vec<u8>,
        after_step_body: bool,
    ) -> Action {
        let error = self.wrap(&error);
        let kind = EventKind::StepFailed(StepResultData {
            step_name: run.name.clone(),
            workflow_name: self.run().workflow_name.clone(),
            attempt: run.attempt,
            error: Some(error),
            ..Default::default()
        });
        self.write_inline_outcome(now, run, kind, after_step_body, None)
    }

    fn write_inline_outcome(
        &mut self,
        now: Timestamp,
        run: &InlineRun,
        kind: EventKind,
        after_step_body: bool,
        handoff: Option<QueueMessage>,
    ) -> Action {
        let event = self.new_event(kind, run.id.0.clone(), now);
        let mut call = self.create_event(event);
        if let crate::protocol::world::WorldCall::EventsCreate(input) = &mut call {
            input.options.after_step_body = after_step_body;
        }
        self.state = State::InlineOutcome {
            handoff: handoff.map(Box::new),
        };
        Action::Effects(vec![call])
    }

    /// Returns the input a step's creation records, opened.
    fn creation_input(&self, id: &str) -> Result<EncodedValue, String> {
        let input = self.step_events(id).find_map(|event| match &event.kind {
            EventKind::StepCreated(data) => Some(&data.input),
            EventKind::StepStarted(StepStartedData {
                input: Some(input), ..
            }) => Some(input),
            _ => None,
        });
        let Some(input) = input else {
            return Err(format!("step {id} has no creation event"));
        };
        envelope::open(&input.0, self.keys.as_ref())
            .map(EncodedValue)
            .map_err(|error| format!("step {id}'s input: {error}"))
    }

    pub(super) fn max_retries(&self, name: &str) -> u32 {
        self.start
            .registry
            .steps
            .iter()
            .find(|step| step.name == name)
            .and_then(|step| step.max_retries)
            .unwrap_or(DEFAULT_MAX_RETRIES)
    }

    fn step_events<'a>(&'a self, id: &'a str) -> impl Iterator<Item = &'a Event> + 'a {
        self.log
            .events
            .iter()
            .filter(move |event| event.correlation_id == id)
    }
}

/// Returns the log's steps in the order they were created, as the Workflow
/// SDK's log analysis reads them.
pub(super) fn log_steps(events: &[Event]) -> Vec<LogStep<'_>> {
    let mut order: Vec<&str> = Vec::new();
    let mut steps: HashMap<&str, LogStep<'_>> = HashMap::new();
    for event in events {
        let id = event.correlation_id.as_str();
        if id.is_empty() {
            continue;
        }
        if !steps.contains_key(id) {
            let creation = match &event.kind {
                EventKind::StepCreated(data) => Some((
                    data.step_name.as_str(),
                    data.inline,
                    Some(event.created_at),
                    Some(&data.input),
                )),
                EventKind::StepStarted(data) if data.inline && !data.step_name.is_empty() => {
                    Some((data.step_name.as_str(), true, None, data.input.as_ref()))
                }
                _ => None,
            };
            if let Some((name, inline, created_at, input)) = creation {
                order.push(id);
                steps.insert(
                    id,
                    LogStep {
                        id,
                        name,
                        inline,
                        created_at,
                        created_event_id: &event.event_id,
                        input,
                        creation_time: event.created_at,
                        starts: 0,
                        last_started_at: None,
                        terminal: false,
                        retried: false,
                        retrying: None,
                    },
                );
            }
        }
        if matches!(event.kind, EventKind::StepCreated(_)) {
            continue;
        }
        let Some(step) = steps.get_mut(id) else {
            continue;
        };
        if step.terminal {
            continue;
        }
        match &event.kind {
            EventKind::StepStarted(_) => {
                step.starts += 1;
                step.last_started_at = Some(event.created_at);
                step.retrying = None;
            }
            EventKind::StepRetrying(data) => {
                step.retried = true;
                step.retrying = Some((event.created_at, data.creator_message_id.as_str()));
            }
            EventKind::StepCompleted(_) | EventKind::StepFailed(_) => step.terminal = true,
            _ => {}
        }
    }
    order
        .into_iter()
        .map(|id| steps.remove(id).expect("every ordered step is held"))
        .collect()
}

/// Reports whether an orchestrator runs a step's next attempt inline: an inline
/// step with no result whose attempts never retried.
pub(super) fn runnable(step: &LogStep<'_>) -> bool {
    step.inline && !step.terminal && !step.retried
}
