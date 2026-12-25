//! The machine that executes one delivery.
//!
//! A host starts a [`Delivery`] with the delivered message, then loops: it
//! asks [`Delivery::next`] what the machine needs and answers with
//! [`Delivery::send`], until `next` returns [`Next::Done`]. The machine does
//! no I/O: every World call is an effect the host makes, and every step
//! function is a [`Next::AwaitSteps`] the host hands to its SDK, which runs
//! the steps concurrently.

use std::fmt;

use crate::envelope::{self, Compression, Encryption, Entropy, RunKeys};
use crate::lock_tick::LockTickDelivery;
use crate::orchestrator::OrchestratorDelivery;
use crate::protocol::entities::Run;
use crate::protocol::event::{Event, EventType};
use crate::protocol::payload::Payload;
use crate::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, RunDispatchContext, WORKFLOW_QUEUE_PREFIX,
    WorkflowInvokePayload, queue_prefix, queue_workflow_name, workflow_queue_name,
};
use crate::protocol::time::{Millis, Timestamp};
use crate::protocol::worker::{
    Activation, Command, CommandReply, DeliveryOutcome, DeliveryStart, Effect, EffectId, HostInput,
    HostMessage, Next, ParentNotice, StepCommand, StepCompletion, StepInvocation,
};
use crate::protocol::world::{EventResult, WorldCall, WorldError, WorldResult};
use crate::step::StepDelivery;

/// The spec version from which a run's payloads are compressed.
const SPEC_VERSION_COMPRESSION: u32 = 5;

/// One delivery's machine.
pub struct Delivery {
    now: Timestamp,
    machine: Machine,
    action: Action,
    notify_parent: Option<ParentNotice>,
    refusal: Option<String>,
    next_effect: u32,
    effects: Vec<(Effect, Option<Result<WorldResult, WorldError>>)>,
    /// The steps the host runs for the machine.
    running: Vec<StepInvocation>,
}

/// A host message the machine cannot accept in its state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProtocolError(pub String);

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "worker protocol: {}", self.0)
    }
}

impl std::error::Error for ProtocolError {}

/// What a delivery's machine asks for next, before effect IDs are assigned.
pub(crate) enum Action {
    Effects(Vec<WorldCall>),
    Activate(Activation),
    AwaitSteps {
        start: Vec<StepInvocation>,
        until: Option<Timestamp>,
    },
    Wait(Timestamp),
    Done(DeliveryOutcome),
}

enum Machine {
    Step(Box<StepDelivery>),
    Orchestrator(Box<OrchestratorDelivery>),
    LockTick(Box<LockTickDelivery>),
    Done,
}

impl Delivery {
    /// Starts the machine for a delivery.
    pub fn start(start: DeliveryStart) -> Self {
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
                QueuePayload::HealthCheck(_) => (
                    Machine::Done,
                    retry("the host answers health checks".to_owned()),
                ),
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
            notify_parent: None,
            refusal,
            next_effect: 1,
            effects: Vec::new(),
            running: Vec::new(),
        };
        delivery.enter(action);
        delivery
    }

    /// Returns what the machine needs next. Until the host answers, it
    /// returns the same; while effects are outstanding, only those not yet
    /// answered.
    pub fn next(&self) -> Next {
        match &self.action {
            Action::Effects(_) => Next::Effects {
                effects: self
                    .effects
                    .iter()
                    .filter(|(_, result)| result.is_none())
                    .map(|(effect, _)| effect.clone())
                    .collect(),
            },
            Action::Activate(activation) => Next::Activate(activation.clone()),
            Action::AwaitSteps { start, until } => Next::AwaitSteps {
                start: start.clone(),
                until: *until,
            },
            Action::Wait(until) => Next::Wait { until: *until },
            Action::Done(outcome) => Next::Done {
                outcome: outcome.clone(),
                notify_parent: self.notify_parent.clone(),
                refusal: self.refusal.clone(),
            },
        }
    }

    /// Answers what [`Delivery::next`] asked for.
    pub fn send(&mut self, message: HostMessage) -> Result<(), ProtocolError> {
        if message.now > self.now {
            self.now = message.now;
        }
        match (message.input, &self.action) {
            (HostInput::EffectsCompleted { completed }, Action::Effects(_)) => {
                if completed.is_empty() {
                    return Err(ProtocolError("effectsCompleted names no effect".into()));
                }
                for answer in &completed {
                    match self
                        .effects
                        .iter()
                        .find(|(effect, _)| effect.id == answer.id)
                    {
                        None => {
                            return Err(ProtocolError(format!(
                                "no effect {} is outstanding",
                                answer.id.0
                            )));
                        }
                        Some((_, Some(_))) => {
                            return Err(ProtocolError(format!(
                                "effect {} was already answered",
                                answer.id.0
                            )));
                        }
                        Some(_) => {}
                    }
                }
                for answer in completed {
                    let slot = self
                        .effects
                        .iter_mut()
                        .find(|(effect, _)| effect.id == answer.id)
                        .expect("every answer names an outstanding effect");
                    if slot.1.is_some() {
                        return Err(ProtocolError(format!(
                            "effect {} was answered twice",
                            answer.id.0
                        )));
                    }
                    slot.1 = Some(answered(&slot.0.call, answer.result));
                }
                if self.effects.iter().all(|(_, result)| result.is_some()) {
                    let results = self
                        .effects
                        .drain(..)
                        .map(|(_, result)| result.expect("every effect is answered"))
                        .collect();
                    let action = match &mut self.machine {
                        Machine::Step(step) => step.on_effects(self.now, results),
                        Machine::Orchestrator(orchestrator) => {
                            orchestrator.on_effects(self.now, results)
                        }
                        Machine::LockTick(tick) => tick.on_effects(self.now, results),
                        Machine::Done => unreachable!("a done machine asks for no effects"),
                    };
                    self.enter(action);
                }
                Ok(())
            }
            (HostInput::StepsCompleted { completed }, Action::AwaitSteps { .. }) => {
                let completed = self.take_completed(completed)?;
                let action = match &mut self.machine {
                    Machine::Step(step) => step.on_steps(self.now, completed),
                    Machine::Orchestrator(orchestrator) => {
                        orchestrator.on_steps(self.now, completed)
                    }
                    Machine::LockTick(_) | Machine::Done => {
                        unreachable!("only a step or orchestrator runs steps")
                    }
                };
                self.enter(action);
                Ok(())
            }
            (HostInput::Woke { log_grew }, Action::Wait(_) | Action::AwaitSteps { .. }) => {
                let action = match &mut self.machine {
                    Machine::Orchestrator(orchestrator) => orchestrator.on_woke(self.now, log_grew),
                    Machine::Step(_) => {
                        // A step delivery waits on its step alone.
                        return Err(ProtocolError("woke does not answer a step delivery".into()));
                    }
                    Machine::LockTick(_) | Machine::Done => {
                        unreachable!("only an orchestrator waits")
                    }
                };
                self.enter(action);
                Ok(())
            }
            (HostInput::Yield { result }, Action::Activate(_)) => {
                let action = match &mut self.machine {
                    Machine::Orchestrator(orchestrator) => orchestrator
                        .on_yield(self.now, result)
                        .map_err(ProtocolError)?,
                    Machine::Step(_) | Machine::LockTick(_) | Machine::Done => {
                        unreachable!("only an orchestrator activates the workflow")
                    }
                };
                self.enter(action);
                Ok(())
            }
            (input, _) => Err(ProtocolError(format!(
                "{} does not answer {}",
                input_name(&input),
                next_name(&self.next())
            ))),
        }
    }

    /// Answers a command the workflow sends while the machine has it
    /// activated.
    pub fn command(&mut self, command: Command) -> Result<CommandReply, ProtocolError> {
        match (&mut self.machine, &self.action) {
            (Machine::Orchestrator(orchestrator), Action::Activate(_)) => {
                orchestrator.on_command(command).map_err(ProtocolError)
            }
            _ => Err(ProtocolError(format!(
                "a command does not answer {}",
                next_name(&self.next())
            ))),
        }
    }

    /// Answers a command step code sends while its step runs. It may come at
    /// any point of the loop: the step runs alongside the machine.
    pub fn step_command(&mut self, command: StepCommand) -> Result<CommandReply, ProtocolError> {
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
            (command, _) => Err(ProtocolError(format!(
                "step code cannot send {}",
                command_name(&command)
            ))),
        }
    }

    /// Takes the steps that returned off the running ones, refusing a step
    /// that is not running or an empty answer.
    fn take_completed(
        &mut self,
        completed: Vec<StepCompletion>,
    ) -> Result<Vec<StepCompletion>, ProtocolError> {
        if completed.is_empty() {
            return Err(ProtocolError("stepsCompleted names no step".into()));
        }
        for completion in &completed {
            let index = self
                .running
                .iter()
                .position(|invocation| invocation.step_id == completion.step_id)
                .ok_or_else(|| {
                    ProtocolError(format!("step {} is not running", completion.step_id.0))
                })?;
            self.running.remove(index);
        }
        Ok(completed)
    }

    fn enter(&mut self, action: Action) {
        if let Action::Effects(calls) = &action {
            debug_assert!(!calls.is_empty(), "an effects action holds calls");
            for call in calls {
                let id = EffectId(self.next_effect);
                self.next_effect += 1;
                self.effects.push((
                    Effect {
                        id,
                        call: call.clone(),
                    },
                    None,
                ));
            }
        }
        if let Action::AwaitSteps { start, .. } = &action {
            self.running.extend(start.iter().cloned());
            debug_assert!(!self.running.is_empty(), "a machine awaits running steps");
        }
        if let Action::Done(outcome) = &action {
            if !self.running.is_empty() {
                // Every step the host runs returns before the delivery ends,
                // and its outcome is written, as the SDK settles its inline
                // steps before it acknowledges.
                let Machine::Orchestrator(orchestrator) = &mut self.machine else {
                    unreachable!("only an orchestrator ends with steps running")
                };
                let action = orchestrator.drain_inline(outcome.clone());
                return self.enter(action);
            }
            if let Machine::Orchestrator(orchestrator) = &mut self.machine {
                // However the orchestrator ends, it first sends what it owes.
                if let Some(owed) = orchestrator.owed_sends(self.now, outcome) {
                    return self.enter(owed);
                }
                self.notify_parent = orchestrator.take_parent_notice();
            }
            self.machine = Machine::Done;
        }
        self.action = action;
    }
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

/// Wraps devalue text in the run's payload envelope: compressed from spec
/// version 5, and encrypted when the run has a key.
pub(crate) fn wrap_payload(
    run: &Run,
    keys: Option<&RunKeys>,
    entropy: &mut Entropy,
    text: &[u8],
) -> Payload {
    let compression = if run.spec_version >= SPEC_VERSION_COMPRESSION {
        Compression::Zstd
    } else {
        Compression::None
    };
    let encryption = keys.map_or(Encryption::None, Encryption::Run);
    Payload::from(envelope::wrap(text, compression, encryption, entropy))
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

pub(crate) fn input_name(input: &HostInput) -> &'static str {
    match input {
        HostInput::Store { .. } => "store",
        HostInput::EffectsCompleted { .. } => "effectsCompleted",
        HostInput::Yield { .. } => "yield",
        HostInput::StepsCompleted { .. } => "stepsCompleted",
        HostInput::Woke { .. } => "woke",
    }
}

fn command_name(command: &Command) -> &'static str {
    match command {
        Command::ScheduleStep { .. } => "scheduleStep",
        Command::Sleep { .. } => "sleep",
        Command::CreateHook { .. } => "createHook",
        Command::DisposeHook { .. } => "disposeHook",
        Command::AwaitHookCreation { .. } => "awaitHookCreation",
        Command::SetAttributes { .. } => "setAttributes",
        Command::Random { .. } => "random",
        Command::Ulid => "ulid",
        Command::RateLimit { .. } => "rateLimit",
        Command::Lock { .. } => "lock",
        Command::ReleaseLock { .. } => "releaseLock",
    }
}

pub(crate) fn next_name(next: &Next) -> &'static str {
    match next {
        Next::Effects { .. } => "effects",
        Next::Read { .. } => "read",
        Next::Commit { .. } => "commit",
        Next::Activate(_) => "activate",
        Next::AwaitSteps { .. } => "awaitSteps",
        Next::Wait { .. } => "wait",
        Next::Done { .. } => "done",
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::worker::EffectCompletion;

    fn step_start() -> DeliveryStart {
        DeliveryStart {
            protocol_version: crate::PROTOCOL_VERSION,
            message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                run_id: crate::protocol::ids::RunId("wrun_1".into()),
                step_id: Some(crate::protocol::ids::StepId("step_1".into())),
                step_name: "s".into(),
                ..Default::default()
            })),
            meta: crate::protocol::queue::QueueMeta {
                queue_name: "__wkf_workflow_w".into(),
                ..Default::default()
            },
            now: Timestamp(0),
            entropy: crate::protocol::payload::Payload::from(vec![0; 32]),
            deployment_id: String::new(),
            environment: String::new(),
            capabilities: Default::default(),
            methods: Vec::new(),
            max_queue_delay_ms: None,
            store: None,
            registry: Default::default(),
            limits: Default::default(),
        }
    }

    fn answer(id: u32) -> HostMessage {
        HostMessage {
            now: Timestamp(0),
            input: HostInput::EffectsCompleted {
                completed: vec![EffectCompletion {
                    id: EffectId(id),
                    result: Ok(WorldResult::Done),
                }],
            },
        }
    }

    #[test]
    fn refuses_answers_to_what_it_did_not_ask() {
        let mut delivery = Delivery::start(step_start());
        let step = HostMessage {
            now: Timestamp(0),
            input: HostInput::StepsCompleted {
                completed: vec![StepCompletion {
                    step_id: crate::protocol::ids::StepId("step_1".into()),
                    outcome: crate::protocol::worker::StepOutcome::Completed {
                        output: crate::protocol::payload::EncodedValue::from(&b"[1]"[..]),
                    },
                }],
            },
        };
        assert!(delivery.send(step).is_err());
        assert!(delivery.send(answer(9)).is_err());
        assert!(delivery.send(answer(1)).is_ok());
        assert!(delivery.send(answer(1)).is_err());
    }

    #[test]
    fn ends_deliveries_it_cannot_run() {
        let mut other_protocol = step_start();
        other_protocol.protocol_version += 1;
        let mut short_entropy = step_start();
        short_entropy.entropy = short_entropy.entropy.0[..31].into();
        for start in [other_protocol, short_entropy] {
            assert!(matches!(
                Delivery::start(start).next(),
                Next::Done {
                    outcome: DeliveryOutcome::Retry { .. },
                    ..
                }
            ));
        }
    }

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
}
