//! The Workflow SDK's reference World: a port of `@workflow/world-sim`'s
//! in-memory store (`packages/world-sim/src/store.ts` in vercel/workflow),
//! answering the protocol's World calls as `@workflow/native`'s World adapter
//! answers them over that store.
//!
//! It keeps every refusal of the World contract (the in-band fence,
//! terminal-run guards, step ordering, hook tokens, waits) and none of the
//! mechanisms concurrency needs: there are no locks, rate limits, batches,
//! queues, streams or encryption keys, and those calls answer
//! `unimplemented`. It is sans-IO: every call takes the World's clock.
//!
//! The World vectors in `spec/vectors/world` pin its answers.

mod cursor;
mod errors;

use std::collections::{BTreeMap, BTreeSet};

use workflow_native_protocol::entities::{Hook, HookResumeContext, Run, Step, Wait};
use workflow_native_protocol::event::{
    Event, EventKind, HookConflictData, JsonValue, NewEvent, RunCreatedData, StepCreatedData,
};
use workflow_native_protocol::ids::{EventId, HookId, RunId, StepId};
use workflow_native_protocol::status::{Status, WaitStatus};
use workflow_native_protocol::time::Timestamp;
use workflow_native_protocol::world::{
    Capabilities, EventPage, EventResult, EventsCreateInput, EventsCreateRunInput, EventsListInput,
    WorldCall, WorldError, WorldResult,
};

use errors::status_name;

/// The most events a run may record.
pub const MAX_EVENTS_PER_RUN: u32 = 25_000;

/// The page size of `events.list` when the call names none.
pub const DEFAULT_PAGE_LIMIT: u32 = 20;

/// The first spec version whose runs have a single orchestrator, which
/// alone completes their waits and records an inline step's creation on its
/// `step_started`.
pub const SPEC_VERSION_SINGLE_ORCHESTRATOR: u32 = 9;

/// A run's in-band count once its `run_created` is written.
pub const IN_BAND_SEQ_AT_RUN_CREATION: u64 = 1;

/// An in-memory World holding any number of runs.
#[derive(Clone, Debug, Default)]
pub struct SimWorld {
    /// Every event, in the order it was committed.
    events: Vec<Event>,
    runs: BTreeMap<RunId, Run>,
    steps: BTreeMap<(RunId, StepId), Step>,
    /// Live hooks by ID. A disposed hook, or a hook of a run that ended, is
    /// removed.
    hooks: BTreeMap<HookId, Hook>,
    /// The live hook holding each token.
    token_owners: BTreeMap<String, HookId>,
    /// Hooks disposed explicitly; disposal is permanent.
    disposed_hooks: BTreeSet<HookId>,
    /// Waits by `<runId>:<correlationId>`.
    waits: BTreeMap<String, Wait>,
    /// Each run's in-band count, `run_created` counting as the first.
    seq_in_band: BTreeMap<RunId, u64>,
    /// The spec version of the runs `events.createRun` creates.
    run_spec_version: u32,
}

impl SimWorld {
    /// Returns an empty World whose `events.createRun` creates runs of the
    /// single-orchestrator spec version.
    pub fn new() -> Self {
        Self::with_run_spec_version(SPEC_VERSION_SINGLE_ORCHESTRATOR)
    }

    /// Returns an empty World whose `events.createRun` creates runs of
    /// `spec_version`.
    pub fn with_run_spec_version(spec_version: u32) -> Self {
        Self {
            run_spec_version: spec_version,
            ..Self::default()
        }
    }

    /// Returns the live hook that holds `token`, as `hooks.getByToken`
    /// reads it.
    pub fn hook_by_token(&self, token: &str) -> Option<&Hook> {
        self.token_owners
            .get(token)
            .and_then(|hook| self.hooks.get(hook))
    }

    /// Rebuilds a World from the events another one committed, in the
    /// order it committed them, and each run's in-band count: what a store
    /// that persists the events reads back.
    pub fn restore(
        run_spec_version: u32,
        events: impl IntoIterator<Item = Event>,
        in_band: impl IntoIterator<Item = (RunId, u64)>,
    ) -> Self {
        let mut world = Self::with_run_spec_version(run_spec_version);
        for event in events {
            // A cancellation of a cancelled run is logged and changes
            // nothing, as `append_event` takes it.
            let repeated = matches!(event.kind, EventKind::RunCancelled(_))
                && world
                    .runs
                    .get(&event.run_id)
                    .is_some_and(|run| run.status == Status::Cancelled);
            if !repeated {
                world.apply(&event, event.created_at);
            }
            world.events.push(event);
        }
        world.seq_in_band.extend(in_band);
        world
    }

    /// Returns a run as `runs.get` reads it.
    pub fn run(&self, run_id: &RunId) -> Option<Run> {
        self.runs.get(run_id).cloned().map(|run| self.counted(run))
    }

    /// Returns every run.
    pub fn runs(&self) -> impl Iterator<Item = Run> + '_ {
        self.runs.values().cloned().map(|run| self.counted(run))
    }

    /// Returns a run's events, in the order they were committed.
    pub fn events(&self, run_id: &RunId) -> Vec<&Event> {
        self.events
            .iter()
            .filter(|event| event.run_id == *run_id)
            .collect()
    }

    /// Returns a run's steps.
    pub fn steps<'a>(&'a self, run_id: &'a RunId) -> impl Iterator<Item = &'a Step> + 'a {
        self.steps
            .iter()
            .filter(move |((owner, _), _)| owner == run_id)
            .map(|(_, step)| step)
    }

    /// Returns a run's live waits.
    pub fn waits<'a>(&'a self, run_id: &'a RunId) -> impl Iterator<Item = &'a Wait> + 'a {
        self.waits
            .values()
            .filter(move |wait| wait.run_id == *run_id)
    }

    /// Returns every live hook.
    pub fn hooks(&self) -> impl Iterator<Item = &Hook> {
        self.hooks.values()
    }

    /// Returns each token's live hook.
    pub fn token_owners(&self) -> impl Iterator<Item = (&str, &HookId)> {
        self.token_owners
            .iter()
            .map(|(token, hook_id)| (token.as_str(), hook_id))
    }

    /// Reports whether a hook's disposal committed.
    pub fn is_disposed(&self, hook_id: &HookId) -> bool {
        self.disposed_hooks.contains(hook_id)
    }

    /// The capabilities the World declares, as `@workflow/world-sim` does:
    /// it fences in-band writes. It serves no `events.createBatch`, so the
    /// core writes events one at a time against it.
    pub fn capabilities(&self) -> Capabilities {
        Capabilities {
            in_band_fence: true,
            ..Capabilities::default()
        }
    }

    /// Answers a World call made when the World's clock reads `now`.
    pub fn call(&mut self, now: Timestamp, call: WorldCall) -> Result<WorldResult, WorldError> {
        match call {
            WorldCall::RunsGet { run_id } => {
                let run = self
                    .runs
                    .get(&run_id)
                    .ok_or_else(|| errors::run_not_found(&run_id))?;
                Ok(WorldResult::Run(Box::new(self.counted(run.clone()))))
            }
            WorldCall::EventsList(input) => Ok(WorldResult::Events(self.list(input))),
            WorldCall::EventsGet { run_id, event_id } => {
                let event = self
                    .events
                    .iter()
                    .find(|event| event.run_id == run_id && event.event_id == event_id)
                    .ok_or_else(|| {
                        errors::internal(format!("Event {event_id} in run {run_id} not found"))
                    })?;
                Ok(WorldResult::Event(Box::new(EventResult {
                    event: event.clone(),
                    in_band_count: self.read_seq_in_band(&run_id),
                    ..result()
                })))
            }
            WorldCall::EventsCreateRun(input) => {
                let input = self.create_run_input(input);
                self.create(now, input)
                    .map(|result| WorldResult::Event(Box::new(result)))
            }
            WorldCall::EventsCreate(input) => self
                .create(now, input)
                .map(|result| WorldResult::Event(Box::new(result))),
            other => Err(errors::unimplemented(method(&other))),
        }
    }

    /// Appends one event, fenced when the write is in-band.
    fn create(
        &mut self,
        now: Timestamp,
        input: EventsCreateInput,
    ) -> Result<EventResult, WorldError> {
        let EventsCreateInput {
            run_id,
            event,
            options,
        } = input;
        let fence = options.in_band_count;
        if let Some(expected) = fence {
            let current = self.read_seq_in_band(&run_id);
            if expected != current {
                return Err(errors::in_band_superseded(&run_id, expected, current));
            }
        }
        let written = self.append_event(now, &run_id, event, fence.is_some())?;
        let Some(event) = written.event else {
            return Err(errors::run_already_started(&run_id));
        };
        if let Some(expected) = fence {
            self.seq_in_band.insert(run_id.clone(), expected + 1);
        }
        let in_band_count = self.read_seq_in_band(&run_id);
        Ok(EventResult {
            event,
            run: written.run.map(|run| Run {
                in_band_count,
                ..run
            }),
            step: written.step,
            hook: written.hook,
            wait: written.wait,
            step_created: written.step_created,
            max_events: written.max_events,
            in_band_count,
            ..result()
        })
    }

    /// world-sim's `create`: validates one event, appends it and folds it into
    /// the entities.
    fn append_event(
        &mut self,
        now: Timestamp,
        run_id: &RunId,
        new: NewEvent,
        in_band: bool,
    ) -> Result<Written, WorldError> {
        let NewEvent {
            kind,
            correlation_id,
            occurred_at,
            spec_version,
        } = new;

        // A single-orchestrator run's waits are completed only by its
        // orchestrator.
        if matches!(kind, EventKind::WaitCompleted(_))
            && !in_band
            && self.runs.get(run_id).map_or(0, |run| run.spec_version)
                >= SPEC_VERSION_SINGLE_ORCHESTRATOR
        {
            return Err(errors::wait_completion_in_band_only());
        }
        let in_band_at = if in_band { occurred_at } else { None };
        let mut position = self.position(run_id, in_band_at, now);
        let mut current_run = self.runs.get(run_id).cloned();

        // Resilient start: a run_started carrying the run's data creates a run
        // whose run_created never landed.
        if let (EventKind::RunStarted(Some(seed)), None) = (&kind, &current_run) {
            if !seed.deployment_id.is_empty() && !seed.workflow_name.is_empty() {
                let synthetic = Event {
                    kind: EventKind::RunCreated(RunCreatedData {
                        deployment_id: seed.deployment_id.clone(),
                        workflow_name: seed.workflow_name.clone(),
                        input: seed.input.clone(),
                        execution_context: seed.execution_context.clone(),
                        attributes: seed.attributes.clone(),
                        encryption_public_key: seed.encryption_public_key.clone(),
                        ..RunCreatedData::default()
                    }),
                    ..event(run_id, position.clone(), spec_version)
                };
                current_run = self.apply(&synthetic, now).run;
                self.events.push(synthetic);
                position = self.position(run_id, in_band_at, now);
            }
        }

        if matches!(kind, EventKind::RunFailed(_) | EventKind::AttrSet(_)) && current_run.is_none()
        {
            return Err(errors::run_not_found(run_id));
        }

        let creates_child = match &kind {
            EventKind::StepCreated(_)
            | EventKind::HookCreated(_)
            | EventKind::WaitCreated(_)
            | EventKind::RateCreated(_)
            | EventKind::LockCreated(_) => true,
            EventKind::StepStarted(data) => data.input.is_some(),
            _ => false,
        };
        let lazy_step_start = creates_child && matches!(kind, EventKind::StepStarted(_));

        // Terminal-run guards.
        if let Some(run) = current_run.as_ref().filter(|run| run.status.is_terminal()) {
            let status = status_name(run.status);
            if matches!(kind, EventKind::RunCancelled(_)) && run.status == Status::Cancelled {
                // Cancelling a cancelled run is idempotent.
                let appended = Event {
                    kind,
                    correlation_id,
                    ..event(run_id, position, spec_version)
                };
                self.events.push(appended.clone());
                return Ok(Written {
                    event: Some(appended),
                    run: current_run,
                    max_events: Some(MAX_EVENTS_PER_RUN),
                    ..Written::default()
                });
            }
            if matches!(kind, EventKind::RunStarted(_)) {
                return Err(errors::run_expired(format!(
                    "Workflow run \"{run_id}\" is already in terminal state \"{status}\""
                )));
            }
            if matches!(
                kind,
                EventKind::RunCompleted(_) | EventKind::RunFailed(_) | EventKind::RunCancelled(_)
            ) {
                return Err(errors::entity_conflict(format!(
                    "Cannot transition run from terminal state \"{status}\""
                )));
            }
            if creates_child {
                return Err(errors::entity_conflict(format!(
                    "Cannot create new entities on run in terminal state \"{status}\""
                )));
            }
            if matches!(kind, EventKind::AttrSet(_)) {
                return Err(errors::entity_conflict(format!(
                    "Cannot set attributes on run in terminal state \"{status}\""
                )));
            }
        }

        // Step ordering guards.
        let step_key = (run_id.clone(), StepId(correlation_id.clone()));
        let mut validated_step = None;
        if matches!(
            kind,
            EventKind::StepStarted(_)
                | EventKind::StepCompleted(_)
                | EventKind::StepFailed(_)
                | EventKind::StepRetrying(_)
        ) && !correlation_id.is_empty()
        {
            validated_step = self.steps.get(&step_key).cloned();
            match &validated_step {
                None if !lazy_step_start => {
                    return Err(errors::world_error(format!(
                        "Step \"{correlation_id}\" not found"
                    )));
                }
                Some(_) if lazy_step_start => {
                    // A lazy step_started is the exactly-once claim of its step.
                    return Err(errors::entity_conflict(format!(
                        "Step \"{correlation_id}\" already created"
                    )));
                }
                Some(step) => {
                    if matches!(
                        step.status,
                        Status::Completed | Status::Failed | Status::Cancelled
                    ) {
                        return Err(errors::entity_conflict(format!(
                            "Cannot modify step in terminal state \"{}\"",
                            status_name(step.status)
                        )));
                    }
                    if let (EventKind::StepStarted(_), Some(retry_after)) =
                        (&kind, step.retry_after)
                    {
                        if retry_after > now {
                            let seconds = (retry_after.0 - now.0 + 999) / 1000;
                            return Err(errors::too_early(
                                format!(
                                    "Cannot start step \"{correlation_id}\": retryAfter timestamp has not been reached yet"
                                ),
                                u64::try_from(seconds).unwrap_or(0),
                            ));
                        }
                    }
                    if let Some(run) = current_run.as_ref().filter(|run| run.status.is_terminal()) {
                        // A step running when its run ended may still report back.
                        if step.status != Status::Running {
                            return Err(errors::run_expired(format!(
                                "Cannot modify non-running step on run in terminal state \"{}\"",
                                status_name(run.status)
                            )));
                        }
                    }
                }
                None => {}
            }
        }

        // Hook existence guards.
        let hook_id = HookId(correlation_id.clone());
        if matches!(
            kind,
            EventKind::HookReceived(_) | EventKind::HookDisposed(_)
        ) && !correlation_id.is_empty()
            && (self.disposed_hooks.contains(&hook_id) || !self.hooks.contains_key(&hook_id))
        {
            return Err(errors::hook_not_found());
        }

        // A run_started's data only bootstraps the resilient start; the log
        // keeps it on run_created.
        let kind = match kind {
            EventKind::RunStarted(_) => EventKind::RunStarted(None),
            kind => kind,
        };
        let mut appended = Event {
            kind,
            correlation_id: correlation_id.clone(),
            ..event(run_id, position, spec_version)
        };

        // Per-event-type validation.
        let wait_key = wait_key(run_id, &correlation_id);
        match &appended.kind {
            EventKind::RunCreated(_) if self.runs.contains_key(run_id) => {
                return Err(errors::entity_conflict(format!(
                    "Workflow run \"{run_id}\" already exists"
                )));
            }
            EventKind::RunStarted(_) => {
                if let Some(run) = current_run
                    .clone()
                    .filter(|run| run.status == Status::Running)
                {
                    // A concurrent invocation started it: nothing is appended.
                    return Ok(Written {
                        run: Some(run),
                        max_events: Some(MAX_EVENTS_PER_RUN),
                        ..Written::default()
                    });
                }
            }
            EventKind::StepCreated(_) if self.steps.contains_key(&step_key) => {
                return Err(errors::entity_conflict(format!(
                    "Step \"{correlation_id}\" already created"
                )));
            }
            EventKind::HookCreated(data) => {
                let owner = self
                    .token_owners
                    .get(&data.token)
                    .filter(|owner| **owner != hook_id);
                if let Some(owner) = owner {
                    // Another hook holds the token: the run records the
                    // conflict instead of the hook.
                    let conflict = Event {
                        kind: EventKind::HookConflict(HookConflictData {
                            token: data.token.clone(),
                            conflicting_run_id: self.hooks[owner].run_id.clone(),
                        }),
                        created_at: now,
                        ..appended
                    };
                    self.events.push(conflict.clone());
                    return Ok(Written {
                        event: Some(conflict),
                        run: current_run,
                        ..Written::default()
                    });
                }
                if self.hooks.contains_key(&hook_id) {
                    return Err(errors::entity_conflict(format!(
                        "Hook \"{correlation_id}\" already created"
                    )));
                }
                if !self.runs.contains_key(run_id) {
                    return Err(errors::run_not_found(run_id));
                }
            }
            EventKind::HookDisposed(_) if self.disposed_hooks.contains(&hook_id) => {
                return Err(errors::entity_conflict(format!(
                    "Hook \"{correlation_id}\" already disposed"
                )));
            }
            EventKind::WaitCreated(_) if self.waits.contains_key(&wait_key) => {
                return Err(errors::entity_conflict(format!(
                    "Wait \"{correlation_id}\" already exists"
                )));
            }
            EventKind::WaitCompleted(_) => match self.waits.get(&wait_key) {
                None => {
                    return Err(errors::world_error(format!(
                        "Wait \"{correlation_id}\" not found"
                    )));
                }
                Some(wait) if wait.status == WaitStatus::Completed => {
                    return Err(errors::entity_conflict(format!(
                        "Wait \"{correlation_id}\" already completed"
                    )));
                }
                Some(_) => {}
            },
            _ => {}
        }

        // Lazy step creation: a step_started with its input creates its step.
        let mut step_created = false;
        if let EventKind::StepStarted(data) = &mut appended.kind {
            if lazy_step_start && validated_step.is_none() {
                if let Some(input) = data.input.clone() {
                    let created = Event {
                        kind: EventKind::StepCreated(StepCreatedData {
                            step_name: data.step_name.clone(),
                            input,
                            ..StepCreatedData::default()
                        }),
                        correlation_id: correlation_id.clone(),
                        ..event(
                            run_id,
                            (appended.event_id.clone(), appended.created_at),
                            spec_version,
                        )
                    };
                    step_created = true;
                    // Before single orchestrators the log records the
                    // creation too, and keeps the input there.
                    let legacy = current_run.as_ref().map_or(0, |run| run.spec_version)
                        < SPEC_VERSION_SINGLE_ORCHESTRATOR;
                    if legacy {
                        data.input = None;
                    }
                    self.apply(&created, now);
                    if legacy {
                        self.events.push(created);
                        let (event_id, created_at) = self.position(run_id, in_band_at, now);
                        appended.event_id = event_id;
                        appended.created_at = created_at;
                    }
                }
            }
        }

        let applied = self.apply(&appended, now);
        self.events.push(appended.clone());
        let max_events = applied.run.is_some().then_some(MAX_EVENTS_PER_RUN);
        Ok(Written {
            event: Some(appended),
            run: applied.run,
            step: applied.step,
            hook: applied.hook,
            wait: applied.wait,
            step_created,
            max_events,
        })
    }

    /// Folds one event into the entities and reports what it touched. An
    /// event whose subject is missing changes nothing.
    fn apply(&mut self, event: &Event, at: Timestamp) -> Applied {
        let run_id = &event.run_id;
        let correlation_id = &event.correlation_id;
        match &event.kind {
            EventKind::RunCreated(data) => {
                let run = Run {
                    run_id: run_id.clone(),
                    workflow_name: data.workflow_name.clone(),
                    status: Status::Pending,
                    input: Some(data.input.clone()),
                    output: None,
                    error: None,
                    error_code: String::new(),
                    attributes: data.attributes.clone(),
                    deployment_id: data.deployment_id.clone(),
                    encryption_public_key: data.encryption_public_key.clone(),
                    in_band_count: 0,
                    spec_version: event.spec_version,
                    created_at: at,
                    updated_at: at,
                    started_at: None,
                    completed_at: None,
                    execution_context: data.execution_context.clone(),
                    expired_at: None,
                    start_hook: None,
                };
                self.runs.insert(run_id.clone(), run.clone());
                Applied::run(run)
            }
            EventKind::RunStarted(_) => {
                let Some(existing) = self.runs.get(run_id) else {
                    return Applied::default();
                };
                let run = Run {
                    status: Status::Running,
                    output: None,
                    error: None,
                    completed_at: None,
                    started_at: Some(existing.started_at.unwrap_or(at)),
                    updated_at: at,
                    ..existing.clone()
                };
                self.runs.insert(run_id.clone(), run.clone());
                Applied::run(run)
            }
            EventKind::RunCompleted(_) | EventKind::RunFailed(_) | EventKind::RunCancelled(_) => {
                let Some(existing) = self.runs.get(run_id) else {
                    return Applied::default();
                };
                let (status, output, error, error_code) = match &event.kind {
                    EventKind::RunCompleted(data) => {
                        (Status::Completed, data.output.clone(), None, String::new())
                    }
                    EventKind::RunFailed(data) => (
                        Status::Failed,
                        None,
                        data.error.clone(),
                        data.error_code.clone(),
                    ),
                    _ => (Status::Cancelled, None, None, String::new()),
                };
                let run = Run {
                    status,
                    output,
                    error,
                    error_code,
                    completed_at: Some(at),
                    updated_at: at,
                    ..existing.clone()
                };
                self.runs.insert(run_id.clone(), run.clone());
                self.release_run_resources(run_id);
                Applied::run(run)
            }
            EventKind::AttrSet(data) => {
                let Some(existing) = self.runs.get(run_id) else {
                    return Applied::default();
                };
                let mut attributes = existing.attributes.clone();
                for change in &data.changes {
                    match &change.value {
                        Some(value) => attributes.insert(change.key.clone(), value.clone()),
                        None => attributes.remove(&change.key),
                    };
                }
                let run = Run {
                    attributes,
                    updated_at: at,
                    ..existing.clone()
                };
                self.runs.insert(run_id.clone(), run.clone());
                Applied::run(run)
            }
            EventKind::StepCreated(data) => {
                if correlation_id.is_empty() {
                    return Applied::default();
                }
                let step = new_step(event, &data.step_name, Some(data.input.clone()), at);
                self.steps
                    .insert((run_id.clone(), step.step_id.clone()), step.clone());
                Applied::step(step)
            }
            EventKind::StepStarted(_)
            | EventKind::StepCompleted(_)
            | EventKind::StepFailed(_)
            | EventKind::StepRetrying(_) => {
                if correlation_id.is_empty() {
                    return Applied::default();
                }
                let key = (run_id.clone(), StepId(correlation_id.clone()));
                let existing = match (self.steps.get(&key), &event.kind) {
                    (Some(step), _) => step.clone(),
                    (None, EventKind::StepStarted(data)) if data.input.is_some() => {
                        new_step(event, &data.step_name, data.input.clone(), at)
                    }
                    _ => return Applied::default(),
                };
                let step = match &event.kind {
                    EventKind::StepStarted(_) => Step {
                        status: Status::Running,
                        started_at: Some(existing.started_at.unwrap_or(at)),
                        attempt: existing.attempt + 1,
                        retry_after: None,
                        updated_at: at,
                        ..existing
                    },
                    EventKind::StepCompleted(data) => Step {
                        status: Status::Completed,
                        output: data.result.clone(),
                        completed_at: Some(at),
                        updated_at: at,
                        ..existing
                    },
                    EventKind::StepFailed(data) => Step {
                        status: Status::Failed,
                        error: data.error.clone(),
                        completed_at: Some(at),
                        updated_at: at,
                        ..existing
                    },
                    EventKind::StepRetrying(data) => Step {
                        status: Status::Pending,
                        error: data.error.clone(),
                        retry_after: data.retry_after,
                        updated_at: at,
                        ..existing
                    },
                    _ => unreachable!(),
                };
                self.steps.insert(key, step.clone());
                Applied::step(step)
            }
            EventKind::HookCreated(data) => {
                if correlation_id.is_empty() {
                    return Applied::default();
                }
                let hook_id = HookId(correlation_id.clone());
                let hook = Hook {
                    run_id: run_id.clone(),
                    hook_id: hook_id.clone(),
                    token: data.token.clone(),
                    resume_context: self
                        .runs
                        .get(run_id)
                        .map(resume_context)
                        .unwrap_or_default(),
                    metadata: data.metadata.clone(),
                    is_webhook: data.is_webhook,
                    is_system: data.is_system,
                    token_retention_until: None,
                    claimed_from: None,
                    spec_version: event.spec_version,
                    created_at: at,
                };
                self.hooks.insert(hook_id.clone(), hook.clone());
                self.token_owners.insert(data.token.clone(), hook_id);
                Applied::hook(hook)
            }
            EventKind::HookReceived(_) => match self.hooks.get(&HookId(correlation_id.clone())) {
                Some(hook) if !correlation_id.is_empty() => Applied::hook(hook.clone()),
                _ => Applied::default(),
            },
            EventKind::HookDisposed(_) => {
                if correlation_id.is_empty() {
                    return Applied::default();
                }
                let hook_id = HookId(correlation_id.clone());
                self.disposed_hooks.insert(hook_id.clone());
                if let Some(hook) = self.hooks.remove(&hook_id) {
                    if self.token_owners.get(&hook.token) == Some(&hook_id) {
                        self.token_owners.remove(&hook.token);
                    }
                }
                Applied::default()
            }
            EventKind::WaitCreated(data) => {
                if correlation_id.is_empty() {
                    return Applied::default();
                }
                let key = wait_key(run_id, correlation_id);
                let wait = Wait {
                    wait_id: key.clone(),
                    run_id: run_id.clone(),
                    status: WaitStatus::Waiting,
                    resume_at: Some(data.resume_at),
                    completed_at: None,
                    created_at: at,
                    updated_at: at,
                    spec_version: event.spec_version,
                };
                self.waits.insert(key, wait.clone());
                Applied::wait(wait)
            }
            EventKind::WaitCompleted(_) => {
                let key = wait_key(run_id, correlation_id);
                let Some(existing) = self.waits.get(&key).filter(|_| !correlation_id.is_empty())
                else {
                    return Applied::default();
                };
                let wait = Wait {
                    status: WaitStatus::Completed,
                    completed_at: Some(at),
                    updated_at: at,
                    ..existing.clone()
                };
                self.waits.insert(key, wait.clone());
                Applied::wait(wait)
            }
            _ => Applied::default(),
        }
    }

    /// Reads a page of a run's events, ordered by creation time and ID.
    fn list(&self, input: EventsListInput) -> EventPage {
        // Read before the page, so a load that follows its cursor to the end
        // covers every in-band write this count stands for.
        let in_band_count = self.read_seq_in_band(&input.run_id);
        let mut events: Vec<&Event> = self.events_for(&input.run_id).collect();
        events.sort_by(|a, b| (a.created_at, &a.event_id).cmp(&(b.created_at, &b.event_id)));
        if let Some(cursor) = &input.cursor {
            let (time, id) = cursor::decode(cursor);
            events.retain(|event| match time {
                None => false,
                Some(time) if event.created_at == time => {
                    id.is_some_and(|id| event.event_id.as_str() > id)
                }
                Some(time) => event.created_at > time,
            });
        }
        let limit = input.limit.unwrap_or(DEFAULT_PAGE_LIMIT) as usize;
        let has_more = events.len() > limit;
        events.truncate(limit);
        let cursor = has_more.then(|| {
            let last = events.last().expect("a page with more has events");
            cursor::encode(last.created_at, last.event_id.as_str())
        });
        EventPage {
            data: events.into_iter().cloned().collect(),
            cursor,
            in_band_count: Some(in_band_count),
            max_events: None,
        }
    }

    /// The `events.create` call an `events.createRun` makes.
    fn create_run_input(&self, input: EventsCreateRunInput) -> EventsCreateInput {
        let EventsCreateRunInput {
            run_id,
            data,
            from_run_started,
        } = input;
        let kind = if from_run_started {
            EventKind::RunStarted(Some(data))
        } else {
            EventKind::RunCreated(data)
        };
        EventsCreateInput {
            run_id,
            event: NewEvent {
                kind,
                correlation_id: String::new(),
                occurred_at: None,
                spec_version: self.run_spec_version,
            },
            options: Default::default(),
        }
    }

    /// Releases the hooks and waits of a run that ended, freeing its tokens.
    fn release_run_resources(&mut self, run_id: &RunId) {
        let released: Vec<HookId> = self
            .hooks
            .iter()
            .filter(|(_, hook)| hook.run_id == *run_id)
            .map(|(hook_id, _)| hook_id.clone())
            .collect();
        for hook_id in released {
            if let Some(hook) = self.hooks.remove(&hook_id) {
                if self.token_owners.get(&hook.token) == Some(&hook_id) {
                    self.token_owners.remove(&hook.token);
                }
            }
        }
        self.waits.retain(|_, wait| wait.run_id != *run_id);
    }

    /// The next event's ID and time: an in-band write's `occurredAt`, or
    /// the clock.
    fn position(
        &self,
        run_id: &RunId,
        at: Option<Timestamp>,
        now: Timestamp,
    ) -> (EventId, Timestamp) {
        let committed = self
            .events_for(run_id)
            .filter_map(|event| event.event_id.slot())
            .max()
            .unwrap_or(0);
        (EventId::for_slot(committed + 1), at.unwrap_or(now))
    }

    fn events_for<'a>(&'a self, run_id: &'a RunId) -> impl Iterator<Item = &'a Event> + 'a {
        self.events
            .iter()
            .filter(move |event| event.run_id == *run_id)
    }

    fn read_seq_in_band(&self, run_id: &RunId) -> u64 {
        self.seq_in_band
            .get(run_id)
            .copied()
            .unwrap_or(IN_BAND_SEQ_AT_RUN_CREATION)
    }

    fn counted(&self, run: Run) -> Run {
        Run {
            in_band_count: self.read_seq_in_band(&run.run_id),
            ..run
        }
    }
}

/// What a write appended and touched.
#[derive(Default)]
struct Written {
    /// The appended event; `None` for a run_started of a running run.
    event: Option<Event>,
    run: Option<Run>,
    step: Option<Step>,
    hook: Option<Hook>,
    wait: Option<Wait>,
    step_created: bool,
    max_events: Option<u32>,
}

/// The entities one event changed.
#[derive(Default)]
struct Applied {
    run: Option<Run>,
    step: Option<Step>,
    hook: Option<Hook>,
    wait: Option<Wait>,
}

impl Applied {
    fn run(run: Run) -> Self {
        Self {
            run: Some(run),
            ..Self::default()
        }
    }

    fn step(step: Step) -> Self {
        Self {
            step: Some(step),
            ..Self::default()
        }
    }

    fn hook(hook: Hook) -> Self {
        Self {
            hook: Some(hook),
            ..Self::default()
        }
    }

    fn wait(wait: Wait) -> Self {
        Self {
            wait: Some(wait),
            ..Self::default()
        }
    }
}

/// An event of a run at a position, of no type yet.
fn event(run_id: &RunId, (event_id, created_at): (EventId, Timestamp), spec_version: u32) -> Event {
    Event {
        run_id: run_id.clone(),
        event_id,
        kind: EventKind::Noop,
        correlation_id: String::new(),
        created_at,
        occurred_at: None,
        resume_id: None,
        spec_version,
        consumed_through: None,
    }
}

fn result() -> EventResult {
    EventResult {
        event: event(&RunId::default(), (EventId::default(), Timestamp(0)), 0),
        events: Vec::new(),
        more_events: false,
        run: None,
        step: None,
        hook: None,
        wait: None,
        step_created: false,
        in_band_count: 0,
        max_events: None,
        lock_handoffs: Vec::new(),
        lock_tick: None,
    }
}

fn new_step(
    event: &Event,
    step_name: &str,
    input: Option<workflow_native_protocol::payload::Payload>,
    at: Timestamp,
) -> Step {
    Step {
        run_id: event.run_id.clone(),
        step_id: StepId(event.correlation_id.clone()),
        step_name: step_name.into(),
        status: Status::Pending,
        input,
        output: None,
        error: None,
        attempt: 0,
        spec_version: event.spec_version,
        created_at: at,
        updated_at: at,
        started_at: None,
        completed_at: None,
        retry_after: None,
    }
}

/// The resume context a hook copies off its run.
fn resume_context(run: &Run) -> HookResumeContext {
    let workflow_core_version = match run.execution_context.get("workflowCoreVersion") {
        Some(JsonValue::String(version)) => version.clone(),
        _ => String::new(),
    };
    HookResumeContext {
        deployment_id: run.deployment_id.clone(),
        workflow_name: run.workflow_name.clone(),
        encryption_public_key: run.encryption_public_key.clone(),
        run_spec_version: run.spec_version,
        workflow_core_version,
    }
}

fn wait_key(run_id: &RunId, correlation_id: &str) -> String {
    format!("{run_id}:{correlation_id}")
}

fn method(call: &WorldCall) -> &'static str {
    match call {
        WorldCall::RunsGet { .. } => "runs.get",
        WorldCall::EventsList(_) => "events.list",
        WorldCall::EventsGet { .. } => "events.get",
        WorldCall::EventsCreateRun(_) => "events.createRun",
        WorldCall::EventsCreate(_) => "events.create",
        WorldCall::EventsCreateBatch(_) => "events.createBatch",
        WorldCall::Queue(_) => "queue.queue",
        WorldCall::QueueLockTick { .. } => "queue.lockTick",
        WorldCall::LocksTick(_) => "locks.tick",
        WorldCall::QueueBatch { .. } => "queue.queueBatch",
        WorldCall::EncryptionKey { .. } => "runs.encryptionKey",
        WorldCall::StreamsWrite { .. } => "streams.writeMulti",
    }
}
