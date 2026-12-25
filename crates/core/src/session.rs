//! Sessions: what a host drives.
//!
//! A [`Session`] runs one delivery as the worker protocol's loop of turns:
//! the host starts it with a [`DeliveryStart`], carries out each [`Turn`]'s
//! actions and feeds their answers back with [`Session::feed`]. The session
//! holds the delivery's machine and decides everything the turns leave to
//! no one else: it keeps the steps that returned until the machine takes
//! them, ends the machine's waits when their time passes or the run's live
//! feed brings another writer's event, and runs that feed itself.
//!
//! On a Store World ([`DeliveryStart::store`]) the session decides the
//! delivery's writes (`events.create`, `events.createBatch`, `locks.tick`)
//! itself, one at a time before the delivery's other World calls, asking
//! the host to read and commit them on the Store ([`Action::Read`],
//! [`Action::Commit`]). Between writes it keeps the run's records its writes
//! left, and, on a Store that checks conditions, decides the next write from
//! them without reading them again.
//!
//! A [`CallSession`] decides one client write on a Store: a run's
//! creation, a cancel, a hook resume, or a run's reclaim, data deletion or
//! expiry.

use std::collections::VecDeque;

use crate::delivery::{self, Asked, Delivery, ProtocolError, StepCompletion};
use crate::feed::LogWatch;
use crate::protocol::payload::EncodedValue;
use crate::protocol::rules::RulesCall;
use crate::protocol::store::{CallNext, CallStart, StoreAnswer, StoreConfig, StoreRequest};
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{
    Action, ActionId, Answer, Command, CommandReply, DeliveryStart, Feed, ReplayResult,
    StepCommand, StepOutcome, Turn,
};
use crate::protocol::world::{WorldCall, WorldResult};
use crate::store::{Caller, Committed, StoreCall};

pub use crate::store::{LOCK_TICK_PREFIX, lock_tick_id};

/// The World method of a live feed of a run's events.
const EVENTS_SUBSCRIBE: &str = "events.subscribe";

/// One delivery's session.
pub struct Session {
    delivery: Delivery,
    store: Option<StoreConfig>,
    now: Timestamp,
    /// The write being decided on the Store, and its World call.
    current: Option<(ActionId, StoreCall)>,
    /// The current write's request is out, waiting on the Store's answer.
    store_asked: bool,
    /// The writes waiting to be decided.
    queue: VecDeque<(ActionId, RulesCall)>,
    /// The records the delivery's last write left.
    held: Option<Committed>,
    /// The delivery's World calls that go out once its Store writes are
    /// answered.
    deferred: Vec<Action>,
    /// The steps that returned, until the machine takes them.
    returned: Vec<StepCompletion>,
    /// The timer of the machine's wait.
    wake: Option<(ActionId, Timestamp)>,
    /// What an orchestrator delivery knows of its run's log.
    watch: Option<LogWatch>,
    /// The World pushes a run's events.
    push: bool,
    /// The delivery's end went out.
    ended: bool,
}

impl Session {
    /// Starts the session of a delivery and returns its first turn.
    pub fn start(start: DeliveryStart) -> (Self, Turn) {
        let now = start.now;
        let store = start.store.clone();
        let push = start
            .methods
            .iter()
            .any(|method| method == EVENTS_SUBSCRIBE);
        let limits = start.limits.clone();
        let delivery = Delivery::start(start);
        let watch = delivery
            .watched_run()
            .map(|run_id| LogWatch::new(run_id.clone(), &limits));
        let mut session = Session {
            delivery,
            store,
            now,
            current: None,
            store_asked: false,
            queue: VecDeque::new(),
            held: None,
            deferred: Vec::new(),
            returned: Vec::new(),
            wake: None,
            watch,
            push,
            ended: false,
        };
        let actions = session.advance();
        (session, Turn { actions })
    }

    /// Takes the answers the host feeds and returns the next turn.
    pub fn feed(&mut self, feed: Feed) -> Result<Turn, ProtocolError> {
        if self.ended {
            return Err(ProtocolError("the delivery is over".into()));
        }
        if feed.answers.is_empty() {
            return Err(ProtocolError("a feed holds no answer".into()));
        }
        self.now = self.now.max(feed.now);
        let mut actions = Vec::new();
        for answer in feed.answers {
            self.answer(answer, &mut actions)?;
        }
        actions.extend(self.advance());
        Ok(Turn { actions })
    }

    /// Answers a command the workflow sends while it replays.
    pub fn command(&mut self, command: Command) -> Result<CommandReply, ProtocolError> {
        match &command {
            Command::Step {
                input, input_error, ..
            } => {
                // Arguments that failed to serialize leave the input empty.
                match input_error {
                    Some(error) => check_value(error)?,
                    None => check_value(input)?,
                }
            }
            Command::CreateHook {
                metadata: Some(metadata),
                ..
            } => check_value(metadata)?,
            _ => {}
        }
        self.delivery.command(command)
    }

    /// Answers a command step code sends while its step runs.
    pub fn step_command(&mut self, command: StepCommand) -> Result<CommandReply, ProtocolError> {
        self.delivery.step_command(command)
    }

    /// Takes one answer, adding what the feed asks next to `actions`.
    fn answer(&mut self, answer: Answer, actions: &mut Vec<Action>) -> Result<(), ProtocolError> {
        let now = self.now;
        let delivery = &mut self.delivery;
        let mut new_id = || delivery.new_id();
        match answer {
            Answer::WorldResult { id, result } => {
                if let Some(watch) = self.watch.as_mut().filter(|watch| watch.owns(id)) {
                    actions.extend(watch.polled(now, result, &mut new_id));
                    return Ok(());
                }
                if !self.delivery.awaits_call(id)
                    || self.current.as_ref().is_some_and(|(write, _)| *write == id)
                    || self.queue.iter().any(|(write, _)| *write == id)
                {
                    return Err(ProtocolError(format!(
                        "no World call {} is outstanding",
                        id.0
                    )));
                }
                if let (Some(watch), Ok(result)) = (self.watch.as_mut(), &result) {
                    let delivery = &mut self.delivery;
                    actions.extend(watch.know_result(now, result, &mut || delivery.new_id()));
                }
                self.delivery.world_result(now, id, result)
            }
            Answer::Store { answer } => {
                let Some((_, call)) = self.current.as_mut().filter(|_| self.store_asked) else {
                    return Err(ProtocolError("store answers no Store request".into()));
                };
                if let Some(watch) = &mut self.watch {
                    match (&answer, call.request()) {
                        (StoreAnswer::Records { records }, _) => watch.know_records(records),
                        (StoreAnswer::Committed, Some(StoreRequest::Commit { commit })) => {
                            actions.extend(watch.know_commit(now, &commit, &mut new_id));
                        }
                        _ => {}
                    }
                }
                self.store_asked = false;
                call.send(answer).map_err(ProtocolError)
            }
            Answer::Replayed { result } => {
                match &result {
                    ReplayResult::Completed { output } => check_value(output)?,
                    ReplayResult::Failed { error } => check_value(error)?,
                    ReplayResult::Suspended | ReplayResult::Stopped => {}
                }
                self.delivery.replayed(now, result)
            }
            Answer::StepDone { step_id, outcome } => {
                match &outcome {
                    StepOutcome::Completed { output } => check_value(output)?,
                    StepOutcome::Failed { error, .. } => check_value(error)?,
                }
                if !self.delivery.runs_step(&step_id)
                    || self
                        .returned
                        .iter()
                        .any(|completion| completion.step_id == step_id)
                {
                    return Err(ProtocolError(format!("step {} is not running", step_id.0)));
                }
                self.returned.push(StepCompletion { step_id, outcome });
                Ok(())
            }
            Answer::Fired { id } => {
                match (&self.wake, &mut self.watch) {
                    (Some((wake, at)), _) if *wake == id => {
                        // The wait is over, however the host's clock reads.
                        self.now = self.now.max(*at);
                        self.wake = None;
                    }
                    (_, Some(watch)) => actions.extend(watch.fired(id, &mut new_id)),
                    _ => {}
                }
                Ok(())
            }
            Answer::Events { events } => {
                if let Some(watch) = &mut self.watch {
                    actions.extend(watch.pushed(now, events, &mut new_id));
                }
                Ok(())
            }
            Answer::Watched { live } => {
                if let Some(watch) = &mut self.watch {
                    actions.extend(watch.watched(now, live, &mut new_id));
                }
                Ok(())
            }
        }
    }

    /// Moves the delivery on as far as it goes without the host, and
    /// returns the actions it asks for.
    fn advance(&mut self) -> Vec<Action> {
        let mut actions = Vec::new();
        loop {
            self.take_asked(&mut actions);
            if self.write(&mut actions) {
                continue;
            }
            if !self.wait(&mut actions) {
                break;
            }
        }
        if let Some((outcome, notify_parent, refusal)) = self.delivery.done()
            && !self.ended
        {
            self.ended = true;
            actions.push(Action::Done {
                outcome,
                notify_parent,
                refusal,
            });
        }
        actions
    }

    /// Takes what the delivery asked for: Store writes to decide, World
    /// calls, replays and steps.
    fn take_asked(&mut self, actions: &mut Vec<Action>) {
        for asked in self.delivery.take_asked() {
            match asked {
                Asked::Call(id, call) => match (&self.store, call) {
                    (Some(_), WorldCall::EventsCreate(input)) => {
                        self.queue.push_back((id, RulesCall::EventsCreate(input)));
                    }
                    (Some(_), WorldCall::EventsCreateBatch(input)) => {
                        self.queue
                            .push_back((id, RulesCall::EventsCreateBatch(input)));
                    }
                    (Some(_), WorldCall::LocksTick(input)) => {
                        self.queue.push_back((id, RulesCall::LocksTick(input)));
                    }
                    (_, call) => self.deferred.push(Action::WorldCall { id, call }),
                },
                Asked::Replay(jobs) => actions.push(Action::Replay { jobs }),
                Asked::Step(invocation) => actions.push(Action::StartStep(invocation)),
            }
        }
    }

    /// Decides the delivery's Store writes one at a time, then lets its
    /// other World calls out. Returns true when a write was answered, which
    /// moved the delivery on.
    fn write(&mut self, actions: &mut Vec<Action>) -> bool {
        if self.current.is_none()
            && let Some((id, call)) = self.queue.pop_front()
        {
            let config = self.store.clone().expect("a Store World");
            let seed = matches!(
                call,
                RulesCall::EventsCreate(_) | RulesCall::EventsCreateBatch(_)
            )
            .then_some(self.held.as_ref())
            .flatten();
            let decided = StoreCall::start(Caller::Delivery, config, self.now, call, seed);
            self.current = Some((id, decided));
        }
        let Some((id, call)) = &self.current else {
            actions.append(&mut self.deferred);
            return false;
        };
        let Some(answered) = call.answered() else {
            if !self.store_asked {
                self.store_asked = true;
                actions.push(
                    match call
                        .request()
                        .expect("an unanswered write asks for something")
                    {
                        StoreRequest::Read { reads } => Action::Read { reads },
                        StoreRequest::Commit { commit } => Action::Commit { commit },
                    },
                );
            }
            return false;
        };
        let id = *id;
        let result = answered.result.clone();
        match call.committed() {
            Some(committed) => self.held = Some(committed.clone()),
            // A refusal may come from records the session no longer knows.
            None if result.is_err() => self.held = None,
            None => {}
        }
        if !matches!(
            result,
            Ok(WorldResult::Event(_) | WorldResult::EventBatch(_))
        ) && result.is_err()
        {
            self.held = None;
        }
        self.current = None;
        self.delivery
            .world_result(self.now, id, result)
            .expect("the delivery waits on its write");
        true
    }

    /// Ends the machine's wait when it is over. Returns true when it ended
    /// one, which moved the delivery on.
    fn wait(&mut self, actions: &mut Vec<Action>) -> bool {
        let (until, steps) = match self.delivery.action() {
            delivery::Action::AwaitSteps { until, .. } => (*until, true),
            delivery::Action::Wait(until) => (Some(*until), false),
            _ => return false,
        };
        if steps && !self.returned.is_empty() {
            let returned = std::mem::take(&mut self.returned);
            self.delivery.steps_done(self.now, returned);
            return true;
        }
        if let Some(watch) = &mut self.watch {
            // An orchestrator watches its log while it runs steps inline, and
            // while it waits in the delivery on a World that pushes.
            if steps || self.push {
                let delivery = &mut self.delivery;
                actions.extend(watch.start(self.now, self.push, &mut || delivery.new_id()));
            }
            if watch.take_grew() {
                // The wait's timer stays armed for the next wait until the
                // same time.
                self.delivery.woke(self.now, true);
                return true;
            }
        }
        let Some(until) = until else {
            return false;
        };
        if until <= self.now {
            self.wake = None;
            self.delivery.woke(self.now, false);
            return true;
        }
        if self.wake.is_none_or(|(_, at)| at != until) {
            let id = self.delivery.new_id();
            self.wake = Some((id, until));
            actions.push(Action::Timer { id, at: until });
        }
        false
    }
}

/// Refuses a value from the SDK without the `devl` prefix.
fn check_value(value: &EncodedValue) -> Result<(), ProtocolError> {
    match value.devalue() {
        Some(_) => Ok(()),
        None => Err(ProtocolError(
            "a value from the SDK lacks its devl prefix".into(),
        )),
    }
}

/// One client write decided on a Store.
pub struct CallSession {
    call: Result<StoreCall, CallNext>,
}

impl CallSession {
    /// Starts deciding a call.
    pub fn start(start: CallStart) -> Self {
        if start.protocol_version != crate::PROTOCOL_VERSION {
            let message = format!(
                "the host speaks worker protocol {}, the core {}",
                start.protocol_version,
                crate::PROTOCOL_VERSION
            );
            return CallSession {
                call: Err(CallNext::Done {
                    result: Err(crate::rules::errors::internal(message)),
                    lock_handoffs: Vec::new(),
                }),
            };
        }
        CallSession {
            call: Ok(StoreCall::start(
                Caller::Client,
                start.store,
                start.now,
                start.call,
                None,
            )),
        }
    }

    /// What the session needs next.
    pub fn next(&self) -> CallNext {
        match &self.call {
            Err(next) => next.clone(),
            Ok(call) => match call.request() {
                Some(request) => request.into(),
                None => {
                    let answered = call.answered().expect("an answered call");
                    CallNext::Done {
                        result: answered.result.clone(),
                        lock_handoffs: answered.lock_handoffs.clone(),
                    }
                }
            },
        }
    }

    /// Answers what [`CallSession::next`] asked for.
    pub fn send(
        &mut self,
        answer: crate::protocol::store::StoreAnswer,
    ) -> Result<(), ProtocolError> {
        match &mut self.call {
            Ok(call) if call.request().is_some() => call.send(answer).map_err(ProtocolError),
            _ => Err(ProtocolError(
                "the call is answered; nothing is asked".into(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::ids::{RunId, StepId};
    use crate::protocol::payload::Payload;
    use crate::protocol::queue::{QueueMeta, QueuePayload, WorkflowInvokePayload};
    use crate::protocol::worker::DeliveryOutcome;

    fn step_start() -> DeliveryStart {
        DeliveryStart {
            protocol_version: crate::PROTOCOL_VERSION,
            message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                run_id: RunId("wrun_1".into()),
                step_id: Some(StepId("step_1".into())),
                step_name: "s".into(),
                ..Default::default()
            })),
            meta: QueueMeta {
                queue_name: "__wkf_workflow_w".into(),
                ..Default::default()
            },
            now: Timestamp(0),
            entropy: Payload::from(vec![0; 32]),
            deployment_id: String::new(),
            environment: String::new(),
            base_url: String::new(),
            capabilities: Default::default(),
            methods: Vec::new(),
            max_queue_delay_ms: None,
            store: None,
            registry: Default::default(),
            limits: Default::default(),
        }
    }

    fn feed(answers: Vec<Answer>) -> Feed {
        Feed {
            now: Timestamp(0),
            answers,
        }
    }

    fn result(id: u32) -> Answer {
        Answer::WorldResult {
            id: ActionId(id),
            result: Ok(WorldResult::Done),
        }
    }

    #[test]
    fn refuses_answers_to_what_it_did_not_ask() {
        let (mut session, turn) = Session::start(step_start());
        assert!(matches!(
            turn.actions.as_slice(),
            [Action::WorldCall {
                id: ActionId(1),
                ..
            }]
        ));
        let step = Answer::StepDone {
            step_id: StepId("step_1".into()),
            outcome: StepOutcome::Completed {
                output: EncodedValue::from_devalue(b"[1]"),
            },
        };
        assert!(session.feed(feed(vec![step])).is_err());
        assert!(session.feed(feed(vec![result(9)])).is_err());
        assert!(session.feed(feed(Vec::new())).is_err());
        assert!(session.feed(feed(vec![result(1)])).is_ok());
        assert!(session.feed(feed(vec![result(1)])).is_err());
    }

    #[test]
    fn ends_deliveries_it_cannot_run() {
        let mut other_protocol = step_start();
        other_protocol.protocol_version += 1;
        let mut short_entropy = step_start();
        short_entropy.entropy = short_entropy.entropy.0[..31].into();
        for start in [other_protocol, short_entropy] {
            let (mut session, turn) = Session::start(start);
            assert!(matches!(
                turn.actions.as_slice(),
                [Action::Done {
                    outcome: DeliveryOutcome::Retry { .. },
                    ..
                }]
            ));
            assert!(session.feed(feed(vec![result(1)])).is_err());
        }
    }

    #[test]
    fn refuses_values_without_their_prefix() {
        assert!(check_value(&EncodedValue::from_devalue(b"[1]")).is_ok());
        assert!(check_value(&EncodedValue::from(&b"[1]"[..])).is_err());
    }
}
