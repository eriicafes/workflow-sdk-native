//! Starting a run on the first delivery of its first message.
//!
//! The first delivery of the message `start()` queued, the only one that
//! carries the run's creation (`runInput`), finds the run pending with only
//! its `run_created` in the log, as the SDK's turbo delivery assumes. So it
//! writes `run_started` without reading the run or its log first: fenced at
//! the in-band count right after the run's creation, from the log holding
//! `run_created` at its first slot, which it rebuilds from the creation, and
//! reads the run's key beside it. The World answers with the run and
//! reports any event another writer appended after `run_created`, so the
//! delivery then holds the run and its whole log, and replays without a
//! read. Any other answer has it read the run and its log as any delivery
//! does, and a start hook the World refuses acknowledges the message.
//!
//! This is the SDK's turbo path, which `WORKFLOW_TURBO`
//! ([`Optimizations::turbo`](crate::protocol::worker::Optimizations::turbo))
//! turns off. On it, the delivery's new inline steps run while the batch
//! creating them is written (see `declare_steps`), and their latency
//! telemetry reports `turbo`. A start hook candidate's first delivery starts
//! the run the same way, as the SDK's start hook first delivery does, but
//! takes no other turbo shortcut.

use super::{
    IN_BAND_COUNT_AT_RUN_CREATION, IN_BAND_SUPERSEDED, Log, OrchestratorDelivery,
    RUN_ALREADY_STARTED, RUN_EXPIRED, SINGLE_ORCHESTRATOR_SPEC, State, run_ended,
};
use crate::delivery::{Action, Appended, retry, retry_call};
use crate::protocol::entities::Run;
use crate::protocol::event::{CreateEventRequest, Event, EventKind};
use crate::protocol::ids::EventId;
use crate::protocol::queue::RunInput;
use crate::protocol::status::Status;
use crate::protocol::time::Timestamp;
use crate::protocol::world::{
    EventResult, RunsGetEncryptionKeyInput, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use crate::seed::run_created_at;

/// The slot of a run's `run_created`.
pub(crate) const FIRST_EVENT_SLOT: u64 = 1;

/// The oldest the first message of a run may be for its first delivery to
/// start the run without reading it, as the Workflow SDK's
/// `TURBO_FIRST_DELIVERY_MAX_AGE_MS`: an older one may be a platform's
/// replay of a first delivery that already ran.
const TURBO_FIRST_DELIVERY_MAX_AGE_MS: i64 = 15_000;

impl OrchestratorDelivery {
    /// Whether the delivery took the turbo path when it began, and the age
    /// of a first message too old for it, for the delivery's span.
    pub(crate) fn turbo_report(&self) -> (bool, Option<u64>) {
        (self.turbo_taken, self.turbo_skipped_message_age_ms)
    }

    /// Starts the run without reading it, when turbo is on and the delivery
    /// is the first of the run's first message: its first attempt and
    /// delivery, queued at most [`TURBO_FIRST_DELIVERY_MAX_AGE_MS`] before,
    /// without a hook payload or a deployment the run is not pinned to. The
    /// delivery then takes the SDK's turbo path, unless the run's creation
    /// carries a start hook, which the World may refuse with its start.
    pub(super) fn start_first(&mut self, now: Timestamp) -> Option<Action> {
        self.message.run_input.as_ref()?;
        let start = &self.start;
        let young = start
            .meta
            .created_at
            .is_none_or(|created| now.0 - created.0 <= TURBO_FIRST_DELIVERY_MAX_AGE_MS);
        if !young && start.meta.delivery_count == 1 {
            let age = start
                .meta
                .created_at
                .map(|created| (now.0 - created.0).max(0) as u64);
            self.turbo_skipped_message_age_ms = age;
            let mut attributes = vec![("workflowRunId", self.message.run_id.0.clone().into())];
            attributes.extend(age.map(|age| ("messageAgeMs", age.into())));
            attributes.extend(
                start
                    .meta
                    .request_id
                    .clone()
                    .map(|id| ("requestId", id.into())),
            );
            self.info(
                "First orchestrator message is older than a first delivery can be; loading the log instead of taking the turbo path",
                attributes,
            );
        }
        let input = self.message.run_input.as_ref()?;
        let start = &self.start;
        let first = start.optimizations.turbo()
            && young
            && start.meta.attempt == 1
            && start.meta.delivery_count == 1
            && start.host.capabilities().in_band_fence
            && self.message.hook_input.is_none()
            && (input.spec_version == 0 || input.spec_version >= SINGLE_ORCHESTRATOR_SPEC)
            && (!start.host.capabilities().deployment_affinity
                || input.deployment_id == start.deployment_id);
        if !first {
            return None;
        }
        self.turbo = input.start_hook.is_none();
        if !self.turbo {
            self.attributes
                .insert("workflow.start_hook.first_delivery".into(), true.into());
        }
        self.turbo_taken = self.turbo;
        self.turbo_optimistic =
            self.turbo && !self.start.optimizations.optimistic_inline_start_disabled();
        let key = WorldCall::RunsGetEncryptionKey(RunsGetEncryptionKeyInput {
            run_id: self.message.run_id.clone(),
            deployment_id: input.deployment_id.clone(),
        });
        let turbo = self.turbo;
        let run = self.synthesized_run(now, input);
        self.in_band = IN_BAND_COUNT_AT_RUN_CREATION;
        self.log = Log::default();
        let started = self.run_started();
        self.state = State::FirstStart;
        if !turbo {
            let call = self.start_call(started);
            return Some(Action::Effects(vec![call, key]));
        }
        self.log.push(self.creation(&run)?);
        self.run = Some(run);
        self.run_started_at = Some(now);
        self.started_clean = Some(self.log.started_clean());
        self.write_start_beside(now, started);
        Some(Action::Effects(vec![key]))
    }

    /// The run as its creation and start leave it, before the World answers
    /// with it.
    fn synthesized_run(&self, now: Timestamp, input: &RunInput) -> Run {
        Run {
            run_id: self.message.run_id.clone(),
            workflow_name: input.workflow_name.clone(),
            status: Status::Running,
            input: Some(input.input.clone()),
            output: None,
            error: None,
            error_code: String::new(),
            attributes: input.attributes.clone(),
            deployment_id: input.deployment_id.clone(),
            encryption_public_key: input.encryption_public_key.clone(),
            spec_version: input.spec_version,
            created_at: now,
            updated_at: now,
            started_at: Some(now),
            completed_at: None,
            execution_context: input.execution_context.clone(),
            expired_at: None,
            start_hook: input.start_hook.clone(),
        }
    }

    /// The write of the first delivery's `run_started`, fenced right after
    /// the run's creation.
    pub(super) fn start_call(&self, started: CreateEventRequest) -> WorldCall {
        let mut call = self.event_call(started);
        if let WorldCall::EventsCreate(create) = &mut call {
            create.options.event_count = Some(FIRST_EVENT_SLOT);
            create.options.skip_preload = true;
        }
        call
    }

    /// Takes the answers to the first delivery's `run_started` and key read.
    pub(super) fn first_started(
        &mut self,
        now: Timestamp,
        started: Option<Result<WorldResult, WorldError>>,
        key: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        match key {
            Some(Ok(WorldResult::EncryptionKey(key))) => {
                if let Err(message) = self.take_key(key) {
                    return retry(message);
                }
            }
            Some(Err(error)) => return retry_call("runs.getEncryptionKey", &error),
            _ => return retry("runs.getEncryptionKey returned no key"),
        }
        if self.turbo {
            return self.begin_pass(now);
        }
        let result = match started {
            Some(Ok(WorldResult::Event(result))) => *result,
            Some(Err(error)) => return self.first_refused(now, &error),
            _ => return retry("events.create returned no event"),
        };
        self.run_started_at = Some(now);
        match self.first_log(result) {
            Ok(result) => {
                self.merge(result);
                if let Some(action) = self.check_admission(true) {
                    return action;
                }
                self.started_clean = Some(self.log.started_clean());
                self.resume_hook(now)
            }
            Err(run) => {
                if let Some(run) = run {
                    self.run = Some(*run);
                    if let Some(action) = self.check_admission(true) {
                        return action;
                    }
                }
                self.attribute("workflow.start_hook.first_delivery.fallback", "report");
                self.info(
                    "Start Hook first delivery: run_started report incomplete, loading the log",
                    vec![
                        ("workflowRunId", self.message.run_id.0.clone().into()),
                        ("reason", "report".into()),
                    ],
                );
                self.read_run()
            }
        }
    }

    /// Goes on after the World refused the first delivery's `run_started`.
    pub(super) fn first_refused(&mut self, now: Timestamp, error: &WorldError) -> Action {
        // A refused start hook candidate never becomes a run.
        if self.start_hook_refused(error) {
            return self.ack_refused_start_hook(error);
        }
        let candidate = !self.turbo;
        if error.sentinel == IN_BAND_SUPERSEDED {
            if !candidate {
                return self.superseded(error);
            }
            // The run moved past its creation: the candidate's first
            // delivery assumed the log, so it sets up again from a read.
            self.attribute("workflow.start_hook.first_delivery.fallback", "fence");
            self.info(
                "Start Hook first delivery: run_started refused, setting up again from a full load",
                vec![
                    ("workflowRunId", self.message.run_id.0.clone().into()),
                    ("reason", "fence".into()),
                    ("message", error.message.clone().into()),
                ],
            );
            return self.restart_in_place(now);
        }
        // The run started before: as the SDK restarts in place after any
        // conflict of a start that assumed the log, read it as any delivery
        // does, off the turbo path.
        if error.sentinel != RUN_EXPIRED
            && (error.code == WorldErrorCode::Conflict || error.sentinel == RUN_ALREADY_STARTED)
        {
            if candidate {
                self.attribute("workflow.start_hook.first_delivery.fallback", "conflict");
            }
            let action = self.restart_after_start_conflict(now, error);
            self.turbo = false;
            self.turbo_optimistic = false;
            return action;
        }
        if run_ended(error) {
            if candidate {
                self.attribute("workflow.start_hook.first_delivery.run_ended", true);
            }
            return self.ended_in_setup(error);
        }
        self.setup_call_failed("events.create", error)
    }

    /// The run's `run_created`, as its first message creates it.
    fn creation(&self, run: &Run) -> Option<Event> {
        let input = self.message.run_input.as_ref()?;
        Some(Event {
            run_id: run.run_id.clone(),
            event_id: EventId::for_slot(FIRST_EVENT_SLOT),
            kind: EventKind::RunCreated(input.creation_data()),
            correlation_id: String::new(),
            created_at: created_at(run),
            occurred_at: None,
            resume_id: None,
            spec_version: run.spec_version,
            consumed_through: None,
        })
    }

    /// Takes the run the `run_started` answered with and the log it
    /// reported, behind `run_created`, and returns the answer to merge: or
    /// the run alone when the answer holds less than the whole log. A World
    /// that records the creating `run_started` as the creation answers with
    /// it at the first slot, where `run_created` replays alike.
    fn first_log(&mut self, mut result: EventResult) -> Result<EventResult, Option<Box<Run>>> {
        let Some(run) = result.run.take() else {
            return Err(None);
        };
        let slot = result.appended().event_id.slot();
        let whole = !result.has_more
            && slot.is_some_and(|slot| {
                slot == FIRST_EVENT_SLOT
                    || slot == FIRST_EVENT_SLOT + 1 + result.events.len() as u64
            });
        let created = self.creation(&run).filter(|_| whole);
        let Some(created) = created else {
            return Err(Some(Box::new(run)));
        };
        self.run = Some(run);
        self.log.push(created);
        for event in &result.events {
            self.log.push(event.clone());
        }
        Ok(result)
    }
}

/// When the run was created: the time in its ID, or else its record's.
fn created_at(run: &Run) -> Timestamp {
    run_created_at(&run.run_id.0)
        .map(|time| Timestamp(time as i64))
        .unwrap_or(run.created_at)
}
