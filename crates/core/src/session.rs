//! Sessions: what a host drives.
//!
//! A [`Session`] runs one delivery. On a World that serves its own writes
//! it is the [`Delivery`] machine alone. On a Store World
//! ([`DeliveryStart::store`]) the session decides the delivery's writes
//! (`events.create`, `events.createBatch`, `locks.tick`) itself, one at a
//! time before the delivery's other World calls, asking the host to read
//! and commit them on the Store ([`Next::Read`], [`Next::Commit`]).
//! Between writes it keeps the run's records its writes left, and, on a
//! Store that checks conditions, decides the next write from them without
//! reading them again.
//!
//! A [`CallSession`] decides one client write on a Store: a run's
//! creation, a cancel, a hook resume, or a run's reclaim, data deletion or
//! expiry.

use std::collections::{BTreeSet, VecDeque};

use crate::delivery::{Delivery, ProtocolError, input_name, next_name};
use crate::protocol::rules::RulesCall;
use crate::protocol::store::{CallNext, CallStart, StoreConfig, StoreRequest};
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{
    Command, CommandReply, DeliveryStart, EffectCompletion, EffectId, HostInput, HostMessage, Next,
    StepCommand,
};
use crate::protocol::world::{WorldCall, WorldResult};
use crate::store::{Caller, Committed, StoreCall};

pub use crate::store::{LOCK_TICK_PREFIX, lock_tick_id};

/// One delivery's session.
pub struct Session {
    delivery: Delivery,
    store: Option<StoreConfig>,
    now: Timestamp,
    /// The write being decided on the Store, and its effect.
    current: Option<(EffectId, StoreCall)>,
    /// The writes waiting to be decided.
    queue: VecDeque<(EffectId, RulesCall)>,
    /// The effects the session decides, once taken from the delivery.
    taken: BTreeSet<EffectId>,
    /// The records the delivery's last write left.
    held: Option<Committed>,
}

impl Session {
    /// Starts the session of a delivery.
    pub fn start(start: DeliveryStart) -> Self {
        let now = start.now;
        let store = start.store.clone();
        let mut session = Session {
            delivery: Delivery::start(start),
            store,
            now,
            current: None,
            queue: VecDeque::new(),
            taken: BTreeSet::new(),
            held: None,
        };
        session.take_writes();
        session
    }

    /// What the session needs next. Until the host answers, it returns the
    /// same.
    pub fn next(&self) -> Next {
        if let Some((_, call)) = &self.current {
            return match call.request().expect("a current write asks for something") {
                StoreRequest::Read { reads } => Next::Read { reads },
                StoreRequest::Commit { commit } => Next::Commit { commit },
            };
        }
        match self.delivery.next() {
            Next::Effects { effects } => Next::Effects {
                effects: effects
                    .into_iter()
                    .filter(|effect| !self.taken.contains(&effect.id))
                    .collect(),
            },
            next => next,
        }
    }

    /// Answers what [`Session::next`] asked for.
    pub fn send(&mut self, message: HostMessage) -> Result<(), ProtocolError> {
        if message.now > self.now {
            self.now = message.now;
        }
        match message.input {
            HostInput::Store { answer } => {
                let Some((_, call)) = &mut self.current else {
                    return Err(ProtocolError(format!(
                        "store does not answer {}",
                        next_name(&self.next())
                    )));
                };
                call.send(answer).map_err(ProtocolError)?;
                self.settle()
            }
            HostInput::EffectsCompleted { completed }
                if completed
                    .iter()
                    .any(|answer| self.taken.contains(&answer.id)) =>
            {
                Err(ProtocolError(
                    "effectsCompleted names an effect the session decides".into(),
                ))
            }
            input => {
                if self.current.is_some() {
                    return Err(ProtocolError(format!(
                        "the session waits on the Store, not {}",
                        input_name(&input)
                    )));
                }
                self.delivery.send(HostMessage {
                    now: message.now,
                    input,
                })?;
                self.take_writes();
                Ok(())
            }
        }
    }

    /// Answers a command the workflow sends while the delivery has it
    /// activated.
    pub fn command(&mut self, command: Command) -> Result<CommandReply, ProtocolError> {
        self.delivery.command(command)
    }

    /// Answers a command step code sends while its step runs.
    pub fn step_command(&mut self, command: StepCommand) -> Result<CommandReply, ProtocolError> {
        self.delivery.step_command(command)
    }

    /// Takes the writes of the delivery's World calls, on a Store World,
    /// and starts deciding the first.
    fn take_writes(&mut self) {
        let Some(_) = &self.store else { return };
        if self.current.is_some() {
            return;
        }
        if self.queue.is_empty()
            && let Next::Effects { effects } = self.delivery.next()
        {
            for effect in effects {
                if self.taken.contains(&effect.id) {
                    continue;
                }
                let call = match effect.call {
                    WorldCall::EventsCreate(input) => RulesCall::EventsCreate(input),
                    WorldCall::EventsCreateBatch(input) => RulesCall::EventsCreateBatch(input),
                    WorldCall::LocksTick(input) => RulesCall::LocksTick(input),
                    _ => continue,
                };
                self.taken.insert(effect.id);
                self.queue.push_back((effect.id, call));
            }
        }
        if let Some((id, call)) = self.queue.pop_front() {
            let config = self.store.clone().expect("a Store World");
            let seed = matches!(
                call,
                RulesCall::EventsCreate(_) | RulesCall::EventsCreateBatch(_)
            )
            .then_some(self.held.as_ref())
            .flatten();
            let decided = StoreCall::start(Caller::Delivery, config, self.now, call, seed);
            self.current = Some((id, decided));
            // A write decided from what the session holds may need no
            // Store at all.
            let _ = self.settle();
        }
    }

    /// Answers the delivery once the current write is answered, and moves
    /// on to the next.
    fn settle(&mut self) -> Result<(), ProtocolError> {
        let Some((id, call)) = &self.current else {
            return Ok(());
        };
        let Some(answered) = call.answered() else {
            return Ok(());
        };
        let id = *id;
        let result = answered.result.clone();
        match call.committed() {
            Some(committed) => self.held = Some(committed.clone()),
            None if result.is_err() => self.held = None,
            None => {}
        }
        if !matches!(
            result,
            Ok(WorldResult::Event(_) | WorldResult::EventBatch(_))
        ) {
            // A refusal may come from records the session no longer knows.
            if result.is_err() {
                self.held = None;
            }
        }
        self.current = None;
        self.delivery.send(HostMessage {
            now: self.now,
            input: HostInput::EffectsCompleted {
                completed: vec![EffectCompletion { id, result }],
            },
        })?;
        self.take_writes();
        Ok(())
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
