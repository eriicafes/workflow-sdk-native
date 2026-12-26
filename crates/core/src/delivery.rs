//! The machine that executes one delivery.
//!
//! A `Delivery` runs one of the delivery machines (an orchestrator, a step
//! or a lock tick delivery) one `Action` at a time. It does no I/O and
//! keeps no clock: the [`Session`](crate::session::Session) that holds it
//! turns its actions into the protocol's turns, answers them from the
//! host's feeds, and tells it when its waits are over.

use std::collections::{BTreeMap, HashSet};
use std::fmt;

use crate::aside::ParentNotice;
use crate::envelope::{self, Encryption, Entropy, RunKeys};
use crate::lock_tick::LockTickDelivery;
use crate::orchestrator::OrchestratorDelivery;
use crate::protocol::entities::Run;
use crate::protocol::event::{Event, EventKind, EventType};
use crate::protocol::ids::{RunId, StepId};
use crate::protocol::payload::{EncodedValue, Payload};
use crate::protocol::pure::Codec;
use crate::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, RunDispatchContext, WORKFLOW_QUEUE_PREFIX,
    WorkflowInvokePayload, queue_prefix, queue_workflow_name, workflow_queue_name,
};
use crate::protocol::sandbox::{
    CheckpointDone, CheckpointLoad, CheckpointSource, SandboxResult, WorkflowVm,
};
use crate::protocol::status::Status;
use crate::protocol::time::{Millis, Timestamp};
use crate::protocol::value::Value as JsonValue;
use crate::protocol::worker::{
    ActionId, Command, CommandReply, DeliveryOutcome, DeliveryStart, Job, LingerTimes, LogLevel,
    LogRecord, ReplayResult, RunEnded, RunInfo, StepCommand, StepInvocation, StepOutcome,
};
use crate::protocol::world::{EventResult, WorldCall, WorldError, WorldResult};
use crate::step::StepDelivery;

/// A World call of the delivery, and its result once answered.
type CallState = (ActionId, WorldCall, Option<Result<WorldResult, WorldError>>);

/// One delivery's machine.
pub(crate) struct Delivery {
    now: Timestamp,
    machine: Machine,
    action: Action,
    /// The notice for the workflow that started the delivery's run, once
    /// the delivery wrote the run's end.
    parent_notice: Option<ParentNotice>,
    /// Errors the host logs.
    errors: Vec<String>,
    /// The runs whose end the delivery wrote.
    run_ended: Vec<RunEnded>,
    /// How long the orchestrator lingered.
    lingered: Option<LingerTimes>,
    /// Whether the orchestrator took the turbo path, and the age of a first
    /// message too old for it.
    turbo: (bool, Option<u64>),
    /// The records the orchestrator reports for the host to log.
    logs: Vec<LogRecord>,
    /// Why the orchestrator ended early or restarted in place, and whether
    /// it handed its run to the next delivery.
    exit: (Option<String>, bool),
    /// Whether the World answered a marked write without its mark.
    disable_live_order: bool,
    /// Whether the World recorded an outcome written ahead at another time.
    disable_run_ahead: bool,
    /// What the host does with the run's checkpoints as the delivery ends.
    checkpoint: Option<CheckpointDone>,
    /// The ID the next World call or timer of the delivery takes.
    next_id: u32,
    /// The timer of the deadline of the orchestrator's read in flight.
    deadline: Option<ActionId>,
    /// The World calls of a read whose deadline passed, whose answers are
    /// dropped.
    abandoned: HashSet<ActionId>,
    /// The World calls of the current [`Action::Effects`], and their
    /// results once answered.
    effects: Vec<CallState>,
    /// The steps the host runs for the machine.
    running: Vec<StepInvocation>,
    /// What the delivery asks of the host since the session last took it.
    asked: Vec<Asked>,
    /// The orchestrator's in-band write that failed without an answer, sent
    /// again once its timer fires.
    resend: Option<Resend>,
}

/// An in-band write the orchestrator sends again after it failed with a
/// retryable World error of unknown outcome, as the SDK's `InBandWriter`
/// does under its resend policy.
struct Resend {
    /// The write.
    call: WorldCall,
    /// The attempts that failed.
    attempts: u32,
    /// When its first attempt failed.
    first_failure: Timestamp,
    /// The timer it waits on before its next attempt, while it waits.
    timer: Option<ActionId>,
}

/// Something new the delivery asks of the host.
pub(crate) enum Asked {
    /// A World call.
    Call(ActionId, WorldCall),
    /// A replay of the workflow.
    Replay(Vec<Job>),
    /// A replay of the workflow on a sandboxed engine.
    SandboxReplay(Box<SandboxAsk>),
    /// The load of a run's stored checkpoint.
    LoadCheckpoint(WorkflowVm, Box<Run>),
    /// A step to start.
    Step(StepInvocation),
    /// A timer: the deadline of a read the orchestrator makes.
    Timer(ActionId, Timestamp),
}

/// A message the session cannot accept in the delivery's state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProtocolError(pub String);

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "worker protocol: {}", self.0)
    }
}

impl std::error::Error for ProtocolError {}

/// What a delivery's machine waits on next.
pub(crate) enum Action {
    /// World calls, made at once; the machine takes their results together.
    Effects(Vec<WorldCall>),
    /// A replay of the workflow with these jobs.
    Replay(Vec<Job>),
    /// A replay of the workflow on a sandboxed engine.
    SandboxReplay(Box<SandboxAsk>),
    /// The load of the run's stored checkpoint on its sandboxed engine.
    LoadCheckpoint(WorkflowVm),
    /// The steps it started, and those running, until one returns or, when
    /// set, until the time passes or another writer appends to the run's
    /// log.
    AwaitSteps {
        start: Vec<StepInvocation>,
        until: Option<Timestamp>,
    },
    /// The time, or another writer's event.
    Wait(Timestamp),
    /// A linger with nothing left to run: the time, another writer's event,
    /// or the World's push of the run's events going down.
    Linger(Timestamp),
    Done(DeliveryOutcome),
    /// World calls, as [`Action::Effects`], with steps the host starts
    /// beside them. The machine takes the calls' results first, and the
    /// steps' completions once it next awaits steps.
    EffectsAndSteps {
        calls: Vec<WorldCall>,
        start: Vec<StepInvocation>,
    },
}

/// A replay on a sandboxed engine, as
/// [`crate::protocol::worker::Action::SandboxReplay`] asks for it.
#[derive(Clone)]
pub(crate) struct SandboxAsk {
    pub(crate) engine: WorkflowVm,
    pub(crate) run: Option<Box<Run>>,
    pub(crate) restore: Option<CheckpointSource>,
    pub(crate) tail_load: bool,
    pub(crate) events: Vec<Event>,
}

/// A step attempt that returned.
pub(crate) struct StepCompletion {
    pub(crate) step_id: StepId,
    pub(crate) outcome: StepOutcome,
}

enum Machine {
    Step(Box<StepDelivery>),
    Orchestrator(Box<OrchestratorDelivery>),
    LockTick(Box<LockTickDelivery>),
    Done,
}

impl Delivery {
    /// Starts the machine for a delivery.
    pub(crate) fn start(start: DeliveryStart) -> Self {
        let now = start.now;
        let refusal = cross_environment(&start);
        let (machine, action) = if start.protocol_version != crate::PROTOCOL_VERSION {
            let message = format!(
                "the host speaks worker protocol {}, the core {}",
                start.protocol_version,
                crate::PROTOCOL_VERSION
            );
            (Machine::Done, retry(message))
        } else if refusal.is_some() {
            (Machine::Done, Action::Done(DeliveryOutcome::Ack))
        } else {
            match start.message.clone() {
                QueuePayload::LockTick(tick) => {
                    let (machine, action) = LockTickDelivery::start(start, tick);
                    (Machine::LockTick(Box::new(machine)), action)
                }
                // The session's aside answers a health check.
                QueuePayload::HealthCheck(_) => (Machine::Done, Action::Done(DeliveryOutcome::Ack)),
                QueuePayload::Invoke(message) if message.step_id.is_none() => {
                    match OrchestratorDelivery::start(start, *message) {
                        Ok((machine, action)) => (Machine::Orchestrator(Box::new(machine)), action),
                        Err(message) => (Machine::Done, retry(message)),
                    }
                }
                QueuePayload::Invoke(message) => match StepDelivery::start(start, *message) {
                    Ok((machine, action)) => (Machine::Step(Box::new(machine)), action),
                    Err(message) => (Machine::Done, retry(message)),
                },
            }
        };
        let mut delivery = Delivery {
            now,
            machine,
            action: Action::Done(DeliveryOutcome::Ack),
            parent_notice: None,
            errors: refusal.into_iter().collect(),
            run_ended: Vec::new(),
            lingered: None,
            turbo: (false, None),
            logs: Vec::new(),
            exit: (None, false),
            disable_live_order: false,
            disable_run_ahead: false,
            checkpoint: None,
            next_id: 1,
            deadline: None,
            abandoned: HashSet::new(),
            effects: Vec::new(),
            running: Vec::new(),
            asked: Vec::new(),
            resend: None,
        };
        delivery.enter(action);
        delivery
    }

    /// What the machine waits on.
    pub(crate) fn action(&self) -> &Action {
        &self.action
    }

    /// Takes what the delivery asked of the host since the last take.
    pub(crate) fn take_asked(&mut self) -> Vec<Asked> {
        std::mem::take(&mut self.asked)
    }

    /// The delivery's outcome, once it ended.
    pub(crate) fn done(&self) -> Option<&DeliveryOutcome> {
        match &self.action {
            Action::Done(outcome) => Some(outcome),
            _ => None,
        }
    }

    /// Takes the notice for the workflow that started the delivery's run.
    pub(crate) fn take_parent_notice(&mut self) -> Option<ParentNotice> {
        self.parent_notice.take()
    }

    /// Takes what the delivery's end reports to the host.
    pub(crate) fn take_report(&mut self) -> Report {
        Report {
            errors: std::mem::take(&mut self.errors),
            run_ended: std::mem::take(&mut self.run_ended),
            lingered: self.lingered.take(),
            turbo: self.turbo.0,
            turbo_skipped_message_age_ms: self.turbo.1,
            logs: std::mem::take(&mut self.logs),
            exit_reason: self.exit.0.take(),
            handoff: self.exit.1,
            disable_run_ahead_live_order: self.disable_live_order,
            disable_run_ahead: self.disable_run_ahead,
            checkpoint: self.checkpoint.take(),
        }
    }

    /// The run whose log an orchestrator delivery watches.
    pub(crate) fn watched_run(&self) -> Option<&RunId> {
        match &self.machine {
            Machine::Orchestrator(orchestrator) => Some(orchestrator.run_id()),
            _ => None,
        }
    }

    /// Takes a new ID for a World call or a timer.
    pub(crate) fn new_id(&mut self) -> ActionId {
        let id = ActionId(self.next_id);
        self.next_id += 1;
        id
    }

    /// Adds a record an orchestrator delivery reports for the host to log.
    pub(crate) fn log(&mut self, record: LogRecord) {
        if let Machine::Orchestrator(orchestrator) = &mut self.machine {
            orchestrator.log(record);
        }
    }

    /// Reports whether `id` is a World call of a read whose deadline
    /// passed, whose answer is dropped.
    pub(crate) fn abandoned(&self, id: ActionId) -> bool {
        self.abandoned.contains(&id)
    }

    /// Reports whether `id` is the timer of the deadline of the
    /// orchestrator's read.
    pub(crate) fn owns_deadline(&self, id: ActionId) -> bool {
        self.deadline == Some(id)
    }

    /// Takes the passing of the deadline of the orchestrator's read: when
    /// the read is still in flight, its calls are abandoned and the
    /// orchestrator reads again or gives up.
    pub(crate) fn deadline_passed(&mut self, now: Timestamp) {
        self.now = self.now.max(now);
        self.deadline = None;
        let Machine::Orchestrator(orchestrator) = &mut self.machine else {
            return;
        };
        if self.effects.is_empty() {
            return;
        }
        let Some(action) = orchestrator.read_timed_out() else {
            return;
        };
        for (id, _, _) in self.effects.drain(..) {
            self.abandoned.insert(id);
        }
        self.enter(action);
    }

    /// Reports whether `id` is a World call the delivery waits on.
    pub(crate) fn awaits_call(&self, id: ActionId) -> bool {
        self.effects
            .iter()
            .any(|(effect, _, result)| *effect == id && result.is_none())
    }

    /// Reports whether the host runs `step_id` for the machine.
    pub(crate) fn runs_step(&self, step_id: &StepId) -> bool {
        self.running
            .iter()
            .any(|invocation| &invocation.step_id == step_id)
    }

    /// Tells an orchestrator how many of its inline attempts returned
    /// that it has not taken yet.
    pub(crate) fn steps_returned(&mut self, count: usize) {
        if let Machine::Orchestrator(orchestrator) = &mut self.machine {
            orchestrator.returned_waiting = count;
        }
    }

    /// Answers one of the delivery's World calls. Once every call of the
    /// current effects is answered, the machine takes their results.
    pub(crate) fn world_result(
        &mut self,
        now: Timestamp,
        id: ActionId,
        result: Result<WorldResult, WorldError>,
    ) -> Result<(), ProtocolError> {
        self.now = self.now.max(now);
        let Some(slot) = self
            .effects
            .iter_mut()
            .find(|(effect, _, result)| *effect == id && result.is_none())
        else {
            return Err(ProtocolError(format!(
                "no World call {} is outstanding",
                id.0
            )));
        };
        let result = answered(&slot.1, result);
        if let Some(action) = self.resend_after(id, &result) {
            self.asked.push(action);
            return Ok(());
        }
        let Some(slot) = self
            .effects
            .iter_mut()
            .find(|(effect, _, result)| *effect == id && result.is_none())
        else {
            unreachable!("the answered call is outstanding");
        };
        if let Ok(result) = &result {
            self.run_ended.extend(run_ends(
                &slot.1,
                result,
                delivery_workflow_name(&self.machine),
            ));
        }
        slot.2 = Some(result);
        if self.effects.iter().any(|(_, _, result)| result.is_none()) {
            return Ok(());
        }
        let results = self
            .effects
            .drain(..)
            .map(|(_, _, result)| result.expect("every effect is answered"))
            .collect();
        let now = self.now;
        let action = match &mut self.machine {
            Machine::Step(step) => step.on_effects(now, results),
            Machine::Orchestrator(orchestrator) => orchestrator.on_effects(now, results),
            Machine::LockTick(tick) => tick.on_effects(now, results),
            Machine::Done => unreachable!("a done machine asks for no effects"),
        };
        self.enter(action);
        Ok(())
    }

    /// Reports whether `id` is the timer of an in-band write the
    /// orchestrator sends again.
    pub(crate) fn owns_resend(&self, id: ActionId) -> bool {
        self.resend
            .as_ref()
            .is_some_and(|resend| resend.timer == Some(id))
    }

    /// Sends the in-band write whose resend timer fired again.
    pub(crate) fn resend_fired(&mut self, now: Timestamp) {
        self.now = self.now.max(now);
        let id = self.new_id();
        let resend = self.resend.as_mut().expect("a resend timer has its write");
        let timer = resend.timer.take();
        let call = resend.call.clone();
        let slot = self
            .effects
            .iter_mut()
            .find(|(effect, _, _)| Some(*effect) == timer)
            .expect("the write sent again is one of the effects");
        slot.0 = id;
        self.asked.push(Asked::Call(id, call));
    }

    /// Decides whether the orchestrator's in-band write `id`, answered with
    /// `result`, goes out again, as the SDK's `InBandWriter` sends a write
    /// that failed with a retryable World error of unknown outcome again
    /// with the same count, after a backoff doubling from 250 ms up to 4
    /// seconds (or the World's `retryAfter`, when longer), until a minute
    /// past its first failure. Returns the timer it waits on, and logs as
    /// the SDK does.
    fn resend_after(
        &mut self,
        id: ActionId,
        result: &Result<WorldResult, WorldError>,
    ) -> Option<Asked> {
        let Machine::Orchestrator(orchestrator) = &mut self.machine else {
            return None;
        };
        let call = &self.effects.iter().find(|(effect, ..)| *effect == id)?.1;
        let in_band = match call {
            WorldCall::EventsCreate(input) => input.options.in_band,
            WorldCall::EventsCreateBatch(input) => input.in_band,
            _ => false,
        };
        if !in_band {
            return None;
        }
        let error = match result {
            Ok(_) => {
                if let Some(resend) = self.resend.take() {
                    orchestrator.runtime_log(
                        LogLevel::Info,
                        "In-band write committed after sending it again",
                        vec![
                            ("attempts", (resend.attempts + 1).into()),
                            ("failingMs", (self.now.0 - resend.first_failure.0).into()),
                        ],
                    );
                }
                return None;
            }
            Err(error) if unknown_outcome(error) => error,
            Err(_) => {
                self.resend = None;
                return None;
            }
        };
        let (attempts, first_failure) = self.resend.as_ref().map_or((1, self.now), |resend| {
            (resend.attempts + 1, resend.first_failure)
        });
        let backoff = (RESEND_BASE_DELAY_MS << (attempts - 1).min(16)).min(RESEND_MAX_DELAY_MS);
        let delay = error
            .retry_after
            .map_or(backoff, |after| backoff.max(after.0 as i64));
        if self.now.0 + delay > first_failure.0 + RESEND_WINDOW_MS {
            self.resend = None;
            return None;
        }
        let mut attributes = vec![("attempt", attempts.into()), ("delayMs", delay.into())];
        if let Some(name) = &error.name {
            attributes.push(("errorName", name.clone().into()));
        }
        attributes.push(("errorMessage", error.message.clone().into()));
        orchestrator.runtime_log(
            LogLevel::Warn,
            "In-band write failed; sending it again",
            attributes,
        );
        let timer = ActionId(self.next_id);
        self.next_id += 1;
        let slot = self
            .effects
            .iter_mut()
            .find(|(effect, ..)| *effect == id)
            .expect("the write is one of the effects");
        slot.0 = timer;
        self.resend = Some(Resend {
            call: slot.1.clone(),
            attempts,
            first_failure,
            timer: Some(timer),
        });
        Some(Asked::Timer(timer, Timestamp(self.now.0 + delay)))
    }

    /// Answers a replay with where the workflow stopped.
    pub(crate) fn replayed(
        &mut self,
        now: Timestamp,
        result: ReplayResult,
    ) -> Result<(), ProtocolError> {
        self.now = self.now.max(now);
        let (Action::Replay(_), Machine::Orchestrator(orchestrator)) =
            (&self.action, &mut self.machine)
        else {
            return Err(ProtocolError("replayed answers no replay".into()));
        };
        let action = orchestrator
            .on_replayed(self.now, result)
            .map_err(ProtocolError)?;
        self.enter(action);
        Ok(())
    }

    /// Answers a replay on a sandboxed engine with where the workflow
    /// stopped.
    pub(crate) fn sandbox_replayed(
        &mut self,
        now: Timestamp,
        result: SandboxResult,
    ) -> Result<(), ProtocolError> {
        self.now = self.now.max(now);
        let (Action::SandboxReplay(_), Machine::Orchestrator(orchestrator)) =
            (&self.action, &mut self.machine)
        else {
            return Err(ProtocolError("no sandbox replay is outstanding".into()));
        };
        let action = orchestrator
            .on_sandbox_replayed(self.now, result)
            .map_err(ProtocolError)?;
        self.enter(action);
        Ok(())
    }

    /// Answers the load of a run's stored checkpoint.
    pub(crate) fn checkpoint_loaded(
        &mut self,
        now: Timestamp,
        result: CheckpointLoad,
    ) -> Result<(), ProtocolError> {
        self.now = self.now.max(now);
        let (Action::LoadCheckpoint(_), Machine::Orchestrator(orchestrator)) =
            (&self.action, &mut self.machine)
        else {
            return Err(ProtocolError("no checkpoint load is outstanding".into()));
        };
        let action = orchestrator.on_checkpoint_loaded(self.now, result);
        self.enter(action);
        Ok(())
    }

    /// The span attributes of the attempt of `step_id` whose code started
    /// at `code_started`, as the host reported with its outcome: the time
    /// to resume of the hook resume it reports, if it does.
    pub(crate) fn step_attributes(
        &mut self,
        step_id: &StepId,
        code_started: Timestamp,
    ) -> BTreeMap<String, JsonValue> {
        match &mut self.machine {
            Machine::Step(step) => step.resume_attributes(code_started),
            Machine::Orchestrator(orchestrator) => {
                orchestrator.inline_resume_attributes(step_id, code_started)
            }
            Machine::LockTick(_) | Machine::Done => BTreeMap::new(),
        }
    }

    /// Hands the machine the steps that returned while it awaits steps.
    pub(crate) fn steps_done(&mut self, now: Timestamp, completed: Vec<StepCompletion>) {
        self.now = self.now.max(now);
        debug_assert!(matches!(self.action, Action::AwaitSteps { .. }));
        self.running.retain(|invocation| {
            !completed
                .iter()
                .any(|completion| completion.step_id == invocation.step_id)
        });
        let now = self.now;
        let action = match &mut self.machine {
            Machine::Step(step) => step.on_steps(now, completed),
            Machine::Orchestrator(orchestrator) => orchestrator.on_steps(now, completed),
            Machine::LockTick(_) | Machine::Done => {
                unreachable!("only a step or orchestrator runs steps")
            }
        };
        self.enter(action);
    }

    /// Wakes the orchestrator from its wait: its time passed, or another
    /// writer appended to the run's log.
    pub(crate) fn woke(&mut self, now: Timestamp, log_grew: bool) {
        self.now = self.now.max(now);
        let Machine::Orchestrator(orchestrator) = &mut self.machine else {
            unreachable!("only an orchestrator waits")
        };
        let action = orchestrator.on_woke(self.now, log_grew);
        self.enter(action);
    }

    /// Ends the orchestrator's linger: the World's push of its run's events
    /// is down.
    pub(crate) fn feed_down(&mut self, now: Timestamp) {
        self.now = self.now.max(now);
        let Machine::Orchestrator(orchestrator) = &mut self.machine else {
            unreachable!("only an orchestrator lingers")
        };
        let action = orchestrator.feed_down(self.now);
        self.enter(action);
    }

    /// Answers a command the workflow sends while it replays.
    pub(crate) fn command(&mut self, command: Command) -> Result<CommandReply, ProtocolError> {
        match (&mut self.machine, &self.action) {
            (Machine::Orchestrator(orchestrator), Action::Replay(_)) => {
                orchestrator.on_command(command).map_err(ProtocolError)
            }
            _ => Err(ProtocolError(
                "a command comes only while the workflow replays".into(),
            )),
        }
    }

    /// Answers a command step code sends while its step runs. It may come at
    /// any point of the loop: the step runs alongside the machine.
    pub(crate) fn step_command(
        &mut self,
        command: StepCommand,
    ) -> Result<CommandReply, ProtocolError> {
        let invocation = self
            .running
            .iter()
            .find(|invocation| invocation.step_id == command.step_id)
            .ok_or_else(|| ProtocolError(format!("step {} is not running", command.step_id.0)))?;
        let run = match &self.machine {
            Machine::Orchestrator(orchestrator) => orchestrator.run_read(),
            Machine::Step(step) => step.run_read(),
            Machine::LockTick(_) | Machine::Done => None,
        };
        match (command.command, run) {
            (
                Command::SetAttributes {
                    changes,
                    allow_reserved_attributes,
                },
                Some(run),
            ) => Ok(crate::orchestrator::attributes::step_write(
                run,
                invocation,
                changes,
                allow_reserved_attributes,
            )),
            (Command::Abort { token, reason }, _) => Ok(crate::orchestrator::aborts::step_abort(
                invocation, token, reason,
            )),
            (command, _) => Err(ProtocolError(format!(
                "step code cannot send {}",
                command_name(&command)
            ))),
        }
    }

    fn enter(&mut self, action: Action) {
        match &action {
            Action::Effects(calls) => {
                debug_assert!(!calls.is_empty(), "an effects action holds calls");
                for call in calls {
                    let id = self.new_id();
                    self.effects.push((id, call.clone(), None));
                    self.asked.push(Asked::Call(id, call.clone()));
                }
                if let Machine::Orchestrator(orchestrator) = &mut self.machine
                    && let Some(within) = orchestrator.take_read_deadline()
                {
                    let id = self.new_id();
                    self.deadline = Some(id);
                    self.asked
                        .push(Asked::Timer(id, Timestamp(self.now.0 + within.0 as i64)));
                }
            }
            Action::Replay(jobs) => self.asked.push(Asked::Replay(jobs.clone())),
            Action::SandboxReplay(ask) => self.asked.push(Asked::SandboxReplay(ask.clone())),
            Action::LoadCheckpoint(engine) => {
                let Machine::Orchestrator(orchestrator) = &self.machine else {
                    unreachable!("only an orchestrator loads checkpoints")
                };
                let run = Box::new(orchestrator.checkpoint_run().clone());
                self.asked.push(Asked::LoadCheckpoint(*engine, run));
            }
            Action::AwaitSteps { start, .. } => {
                self.running.extend(start.iter().cloned());
                self.asked.extend(start.iter().cloned().map(Asked::Step));
                debug_assert!(!self.running.is_empty(), "a machine awaits running steps");
            }
            Action::Wait(_) | Action::Linger(_) => {}
            Action::EffectsAndSteps { calls, start } => {
                self.running.extend(start.iter().cloned());
                self.asked.extend(start.iter().cloned().map(Asked::Step));
                return self.enter(Action::Effects(calls.clone()));
            }
            Action::Done(outcome) => {
                if !self.running.is_empty() {
                    // Every step the host runs returns before the delivery
                    // ends, and its outcome is written, as the SDK settles
                    // its inline steps before it acknowledges.
                    let Machine::Orchestrator(orchestrator) = &mut self.machine else {
                        unreachable!("only an orchestrator ends with steps running")
                    };
                    let action = orchestrator.drain_inline(outcome.clone());
                    return self.enter(action);
                }
                if let Machine::Orchestrator(orchestrator) = &mut self.machine {
                    // However the orchestrator ends, it first sends what it
                    // owes.
                    if let Some(owed) = orchestrator.owed_sends(self.now, outcome) {
                        return self.enter(owed);
                    }
                    if let Some(feed) = orchestrator.feed_before_capture(self.now, outcome) {
                        return self.enter(feed);
                    }
                    self.parent_notice = orchestrator.take_parent_notice();
                    self.errors.extend(orchestrator.take_errors());
                    self.lingered = orchestrator.linger_times();
                    self.turbo = orchestrator.turbo_report();
                    self.logs = orchestrator.take_logs();
                    self.exit = orchestrator.exit();
                    self.disable_live_order = orchestrator.live_order_disabled();
                    self.disable_run_ahead = orchestrator.run_ahead_disabled();
                    self.checkpoint = orchestrator.take_checkpoint();
                }
                self.machine = Machine::Done;
            }
        }
        self.action = action;
    }
}

/// The backoff before an in-band write's first resend, as the SDK's
/// `IN_BAND_WRITE_RESEND_BASE_DELAY_MS`.
const RESEND_BASE_DELAY_MS: i64 = 250;
/// The longest backoff between resends, as the SDK's
/// `IN_BAND_WRITE_RESEND_MAX_DELAY_MS`.
const RESEND_MAX_DELAY_MS: i64 = 4_000;
/// How long after its first failure an in-band write may be sent again, as
/// the SDK's `IN_BAND_WRITE_RESEND_WINDOW_MS`.
const RESEND_WINDOW_MS: i64 = 60_000;

/// Whether a write's World error leaves its outcome unknown, so the write
/// may have committed: a server failure or a call that timed out, as the
/// SDK's `isRetryableWorldError`, and not one of the refusals the SDK takes
/// as a definite answer (`isDefiniteRefusal`), a throttle among them.
fn unknown_outcome(error: &WorldError) -> bool {
    use crate::protocol::world::WorldErrorCode;
    const REFUSALS: [&str; 7] = [
        "EntityConflictError",
        "RunExpiredError",
        "HookNotFoundError",
        "TooEarlyError",
        "ThrottleError",
        "WorkflowRunNotFoundError",
        "AttributeValidationError",
    ];
    matches!(
        error.code,
        WorldErrorCode::Internal | WorldErrorCode::DeadlineExceeded
    ) && error.sentinel.is_empty()
        && error
            .name
            .as_deref()
            .is_none_or(|name| !REFUSALS.contains(&name))
}

/// The event a write's answer appended. Every answer the machines read holds
/// one: [`Delivery::send`] reads an answer without one as a refusal.
pub(crate) trait Appended {
    /// The appended event.
    fn appended(&self) -> &Event;
    /// Takes the appended event.
    fn into_appended(self) -> Event;
}

impl Appended for EventResult {
    fn appended(&self) -> &Event {
        self.event
            .as_ref()
            .expect("the delivery refuses eventless answers")
    }

    fn into_appended(self) -> Event {
        self.event.expect("the delivery refuses eventless answers")
    }
}

/// The run ends a World call that succeeded with `result` wrote: its
/// `run_completed` and `run_failed` events the World took.
fn run_ends(call: &WorldCall, result: &WorldResult, workflow_name: &str) -> Vec<RunEnded> {
    let end = |run_id: &RunId, kind: &EventKind| {
        let (status, error, error_code) = match kind {
            EventKind::RunCompleted(_) => (Status::Completed, None, String::new()),
            EventKind::RunFailed(data) => {
                (Status::Failed, data.error.clone(), data.error_code.clone())
            }
            _ => return None,
        };
        Some(RunEnded {
            run_id: run_id.clone(),
            workflow_name: workflow_name.to_owned(),
            status,
            error,
            error_code,
        })
    };
    match (call, result) {
        (WorldCall::EventsCreate(input), WorldResult::Event(_)) => {
            end(&input.run_id, &input.event.kind).into_iter().collect()
        }
        (WorldCall::EventsCreateBatch(input), WorldResult::EventBatch(batch)) => input
            .events
            .iter()
            .zip(&batch.results)
            .filter(|(_, result)| result.is_ok())
            .filter_map(|(event, _)| end(&input.run_id, &event.kind))
            .collect(),
        _ => Vec::new(),
    }
}

/// The workflow of the run a delivery's machine runs.
fn delivery_workflow_name(machine: &Machine) -> &str {
    match machine {
        Machine::Orchestrator(orchestrator) => orchestrator.workflow_name(),
        Machine::Step(step) => step.workflow_name(),
        _ => "",
    }
}

/// The key a host sends a World call under at most once per process: a
/// wait's timer keyed by the second it was sent (`wait:<id>:<resumeAt>:s<second>`),
/// which the queue would drop as a repeat anyway, as the Workflow SDK's
/// `sendNearDueTimerOnce` skips it.
pub(crate) fn once_key(call: &WorldCall) -> Option<String> {
    let WorldCall::Queue(input) = call else {
        return None;
    };
    let key = &input.opts.idempotency_key;
    let rest = key.strip_prefix("wait:")?;
    let digits = &rest[rest.rfind(":s")? + 2..];
    (!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())).then(|| key.clone())
}

/// Ends a delivery with a failure the World retries as its queue retries
/// failures.
pub(crate) fn retry(message: impl Into<String>) -> Action {
    Action::Done(DeliveryOutcome::Retry {
        message: message.into(),
    })
}

/// Ends a delivery by delivering its message again after `after`, in whole
/// seconds of at least one, as the Workflow SDK asks its queue.
pub(crate) fn redeliver_after(after: i64) -> Action {
    let seconds = (after.max(0) as u64).div_ceil(1000).max(1);
    Action::Done(DeliveryOutcome::Redeliver {
        after: Millis(seconds * 1000),
    })
}

/// Wraps devalue text in the run's payload envelope: compressed with the
/// host's codec from spec version 5, and encrypted when the run has a key.
pub(crate) fn wrap_payload(
    run: &Run,
    keys: Option<&RunKeys>,
    codec: Codec,
    entropy: &mut Entropy,
    text: &[u8],
) -> Payload {
    let compression = crate::pure::compression(run.spec_version, codec);
    let encryption = keys.map_or(Encryption::None, Encryption::Run);
    Payload::from(envelope::wrap(text, compression, encryption, entropy))
}

/// The devalue text of a value from the SDK, after its `devl` prefix, which
/// the session checks every value it takes for.
pub(crate) fn devalue_text(value: &EncodedValue) -> &[u8] {
    value
        .devalue()
        .expect("the session takes only values with the devl prefix")
}

/// Describes a failed World call.
pub(crate) fn call_failed(call: &str, error: &WorldError) -> String {
    let sentinel = if error.sentinel.is_empty() {
        String::new()
    } else {
        format!(" ({})", error.sentinel)
    };
    format!("{call} failed{sentinel}: {}", error.message)
}

/// The queue prefix of the delivery's queue, which the core's messages go
/// under.
pub(crate) fn delivery_prefix(start: &DeliveryStart) -> &str {
    queue_prefix(&start.meta.queue_name).unwrap_or(WORKFLOW_QUEUE_PREFIX)
}

/// The workflow the delivery's queue belongs to.
pub(crate) fn delivery_workflow(start: &DeliveryStart) -> &str {
    queue_workflow_name(&start.meta.queue_name).unwrap_or_default()
}

/// A run message on the queue of `workflow_name`.
pub(crate) fn run_queue_input(
    prefix: &str,
    workflow_name: &str,
    message: WorkflowInvokePayload,
    opts: QueueOptions,
) -> QueueInput {
    QueueInput {
        queue_name: workflow_queue_name(prefix, workflow_name),
        message: QueuePayload::Invoke(Box::new(message)),
        opts,
    }
}

/// The delay of a message due at `at`, or `None` when it is due by `now`.
pub(crate) fn delay_seconds(now: Timestamp, at: Timestamp) -> Option<f64> {
    (at.0 > now.0).then(|| (at.0 - now.0) as f64 / 1000.0)
}

/// The orchestrator message that consumes what a step delivery recorded.
pub(crate) fn wake_message(prefix: &str, run: &crate::protocol::entities::Run) -> QueueInput {
    run_queue_input(
        prefix,
        &run.workflow_name,
        WorkflowInvokePayload {
            run_id: run.run_id.clone(),
            run_spec_version: run.spec_version,
            ..Default::default()
        },
        QueueOptions {
            deployment_id: run.deployment_id.clone(),
            spec_version: Some(run.spec_version).filter(|v| *v > 0),
            ..Default::default()
        },
    )
}

/// Formats a time as JavaScript's `Date.prototype.toISOString` does.
pub(crate) fn iso_8601(time: Timestamp) -> String {
    time.to_iso_string()
}

/// Reads a World call's answer as the machines take it, the same from every
/// World: a write answered without an event is a refusal, `run_already_started`
/// for a `run_started` (the Workflow SDK's Worlds answer a run that is
/// already running with the run alone), and a failure for any other write.
fn answered(
    call: &WorldCall,
    result: Result<WorldResult, WorldError>,
) -> Result<WorldResult, WorldError> {
    let eventless = |event_type: Option<EventType>| {
        if event_type == Some(EventType::RunStarted) {
            let run_id = match call {
                WorldCall::EventsCreate(input) => input.run_id.0.as_str(),
                _ => "",
            };
            crate::rules::errors::run_already_started(run_id)
        } else {
            crate::rules::errors::internal(format!("{} answered without an event", call.method()))
        }
    };
    match (call, result) {
        (WorldCall::EventsCreate(input), Ok(WorldResult::Event(result)))
            if result.event.is_none() =>
        {
            Err(eventless(Some(input.event.kind.event_type())))
        }
        (WorldCall::EventsCreateBatch(input), Ok(WorldResult::EventBatch(mut batch))) => {
            for (item, event) in batch.results.iter_mut().zip(&input.events) {
                if matches!(item, Ok(result) if result.event.is_none()) {
                    *item = Err(eventless(Some(event.kind.event_type())));
                }
            }
            Ok(WorldResult::EventBatch(batch))
        }
        (_, Ok(WorldResult::Event(result))) if result.event.is_none() => Err(eventless(None)),
        (_, result) => result,
    }
}

fn command_name(command: &Command) -> &'static str {
    match command {
        Command::Step { .. } => "step",
        Command::Sleep { .. } => "sleep",
        Command::CreateHook { .. } => "createHook",
        Command::DisposeHook { .. } => "disposeHook",
        Command::AwaitHookCreation { .. } => "awaitHookCreation",
        Command::SetAttributes { .. } => "setAttributes",
        Command::Random { .. } => "random",
        Command::Ulid => "ulid",
        Command::RandomBytes { .. } => "randomBytes",
        Command::Uuid => "uuid",
        Command::RateLimit { .. } => "rateLimit",
        Command::Lock { .. } => "lock",
        Command::ReleaseLock { .. } => "releaseLock",
        Command::AwaitChildRun { .. } => "awaitChildRun",
        Command::CreateAbortController => "createAbortController",
        Command::Abort { .. } => "abort",
    }
}

/// Returns what workflow and step code read about a run.
pub(crate) fn run_info(
    start: &DeliveryStart,
    run: &Run,
    started_at: Timestamp,
    encryption: bool,
) -> RunInfo {
    let context = run_context(run);
    RunInfo {
        run_id: run.run_id.clone(),
        workflow_name: run.workflow_name.clone(),
        deployment_id: run.deployment_id.clone(),
        started_at: context.started_at.unwrap_or(started_at),
        root_run_id: RunId(context.root_run_id),
        url: workflow_url(&start.base_url),
        encryption,
        stream_prefix: crate::pure::stream_prefix(&run.run_id.0),
        spec_version: run.spec_version,
    }
}

/// The app's URL as the Workflow SDK's `createWorkflowBaseUrl` makes it
/// from its origin and base path: without the query, the fragment and
/// trailing slashes.
fn workflow_url(base_url: &str) -> String {
    let end = base_url.find(['?', '#']).unwrap_or(base_url.len());
    base_url[..end].trim_end_matches('/').to_owned()
}

/// The attribute naming the first run of a run's lineage.
pub(crate) const ROOT_RUN_ID_ATTRIBUTE: &str = "$rootRunId";

/// Returns the identity a step message carries of its run, as the Workflow
/// SDK's `runDispatchContext` builds it.
pub(crate) fn run_context(run: &Run) -> RunDispatchContext {
    RunDispatchContext {
        deployment_id: run.deployment_id.clone(),
        spec_version: if run.spec_version == 0 {
            crate::protocol::SPEC_VERSION_LEGACY
        } else {
            run.spec_version
        },
        started_at: run.started_at,
        root_run_id: run
            .attributes
            .get(ROOT_RUN_ID_ATTRIBUTE)
            .cloned()
            .unwrap_or_else(|| run.run_id.0.clone()),
    }
}

/// Why a run's first message must not run in this delivery: its client
/// created the run in another environment than the host's World writes in,
/// so a resilient `run_started` here would create a second copy of the run.
/// As the SDK's `refuseCrossEnvironmentDelivery` does, the check is skipped
/// when either environment is unknown, and the message is acknowledged
/// without a write.
fn cross_environment(start: &DeliveryStart) -> Option<String> {
    let message = start.invoke()?;
    if message.step_id.is_some() {
        return None;
    }
    let creator = &message.run_input.as_ref()?.environment;
    let current = &start.environment;
    if creator.is_empty() || current.is_empty() || creator == current {
        return None;
    }
    Some(format!(
        "Refusing to run this workflow: it was created in the \"{creator}\" environment but this \
         deployment runs in \"{current}\". Executing it here would create a second copy of the \
         same run id in both environments, one pending forever, one running, so the queue \
         message is being discarded without executing and without retrying. The client that \
         called start() wrote the run to its own environment but addressed the queue message \
         to a deployment in another one. Check that the environment that client authenticates \
         as matches the environment of the deployment it targets. The run it created is still \
         pending in \"{creator}\" and will not run."
    ))
}

/// What a delivery's end reports to the host.
pub(crate) struct Report {
    /// What the host logs as errors.
    pub(crate) errors: Vec<String>,
    /// The runs whose end the delivery wrote.
    pub(crate) run_ended: Vec<RunEnded>,
    /// How long the orchestrator lingered.
    pub(crate) lingered: Option<LingerTimes>,
    /// What the host logs.
    pub(crate) logs: Vec<LogRecord>,
    /// Why the orchestrator ended early or restarted in place.
    pub(crate) exit_reason: Option<String>,
    /// Whether the orchestrator handed its run to the next delivery.
    pub(crate) handoff: bool,
    /// Whether the World answered a marked write without its mark.
    pub(crate) disable_run_ahead_live_order: bool,
    /// Whether the World recorded an outcome written ahead at another time.
    pub(crate) disable_run_ahead: bool,
    /// Whether the orchestrator took the turbo path.
    pub(crate) turbo: bool,
    /// The age of a first message too old for the turbo path.
    pub(crate) turbo_skipped_message_age_ms: Option<u64>,
    /// What the host does with the run's checkpoints.
    pub(crate) checkpoint: Option<CheckpointDone>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redelivers_in_whole_seconds() {
        let after = |ms| match redeliver_after(ms) {
            Action::Done(DeliveryOutcome::Redeliver { after }) => after.0,
            _ => unreachable!(),
        };
        assert_eq!(after(-5), 1000);
        assert_eq!(after(1), 1000);
        assert_eq!(after(1000), 1000);
        assert_eq!(after(1001), 2000);
    }

    #[test]
    fn workflow_urls_drop_their_query_and_trailing_slashes() {
        assert_eq!(workflow_url("https://app.example/"), "https://app.example");
        assert_eq!(
            workflow_url("https://app.example/base//?x=1#y"),
            "https://app.example/base"
        );
        assert_eq!(workflow_url(""), "");
    }
}
