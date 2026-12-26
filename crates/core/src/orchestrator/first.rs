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
use crate::protocol::event::{Event, EventKind};
use crate::protocol::ids::EventId;
use crate::protocol::time::Timestamp;
use crate::protocol::worker::DeliveryOutcome;
use crate::protocol::world::{
    EventResult, RunsGetEncryptionKeyInput, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use crate::seed::run_created_at;

/// The slot of a run's `run_created`.
const FIRST_EVENT_SLOT: u64 = 1;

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
            && start.capabilities().in_band_fence
            && self.message.hook_input.is_none()
            && (input.spec_version == 0 || input.spec_version >= SINGLE_ORCHESTRATOR_SPEC)
            && (!start.capabilities().deployment_affinity
                || input.deployment_id == start.deployment_id);
        if !first {
            return None;
        }
        self.turbo = input.start_hook.is_none();
        self.turbo_taken = self.turbo;
        self.turbo_optimistic =
            self.turbo && !self.start.optimizations.optimistic_inline_start_disabled();
        let key = WorldCall::RunsGetEncryptionKey(RunsGetEncryptionKeyInput {
            run_id: self.message.run_id.clone(),
            deployment_id: input.deployment_id.clone(),
        });
        self.in_band = IN_BAND_COUNT_AT_RUN_CREATION;
        self.log = Log::default();
        let mut call = self.event_call(self.run_started(now));
        if let WorldCall::EventsCreate(create) = &mut call {
            create.options.event_count = Some(FIRST_EVENT_SLOT);
            create.options.skip_preload = true;
        }
        self.state = State::FirstStart;
        Some(Action::Effects(vec![call, key]))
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
        let result = match started {
            Some(Ok(WorldResult::Event(result))) => *result,
            // A refused start hook candidate never becomes a run.
            Some(Err(error)) if self.start_hook_refused(&error) => {
                return self.ack_refused_start_hook(&error);
            }
            // The run started before, or another orchestrator wrote: as the
            // SDK restarts in place after any conflict of a start that
            // assumed the log, read it as any delivery does, off the turbo
            // path.
            Some(Err(error))
                if error.sentinel != RUN_EXPIRED
                    && (error.code == WorldErrorCode::Conflict
                        || error.sentinel == RUN_ALREADY_STARTED
                        || error.sentinel == IN_BAND_SUPERSEDED) =>
            {
                let action = self.restart_after_start_conflict(&error);
                self.turbo = false;
                self.turbo_optimistic = false;
                return action;
            }
            Some(Err(error)) if run_ended(&error) => return Action::Done(DeliveryOutcome::Ack),
            Some(Err(error)) => return retry_call("events.create", &error),
            _ => return retry("events.create returned no event"),
        };
        self.run_started_at = Some(now);
        match self.first_log(result) {
            Some(result) => {
                self.merge(result);
                self.started_clean = Some(self.log.started_clean());
                self.resume_hook(now)
            }
            None => self.read_run(),
        }
    }

    /// Takes the run the `run_started` answered with and the log it
    /// reported, behind `run_created`, and returns the answer to merge: or
    /// `None` when the answer holds less than the whole log.
    fn first_log(&mut self, mut result: EventResult) -> Option<EventResult> {
        let run = result.run.take()?;
        let slot = result.appended().event_id.slot()?;
        if result.has_more || slot != FIRST_EVENT_SLOT + 1 + result.events.len() as u64 {
            return None;
        }
        let input = self.message.run_input.as_ref()?;
        let created = Event {
            run_id: run.run_id.clone(),
            event_id: EventId::for_slot(FIRST_EVENT_SLOT),
            kind: EventKind::RunCreated(input.creation_data()),
            correlation_id: String::new(),
            created_at: created_at(&run),
            occurred_at: None,
            resume_id: None,
            spec_version: run.spec_version,
            consumed_through: None,
        };
        self.run = Some(run);
        self.log.push(created);
        for event in &result.events {
            self.log.push(event.clone());
        }
        Some(result)
    }
}

/// When the run was created: the time in its ID, or else its record's.
fn created_at(run: &Run) -> Timestamp {
    run_created_at(&run.run_id.0)
        .map(|time| Timestamp(time as i64))
        .unwrap_or(run.created_at)
}
