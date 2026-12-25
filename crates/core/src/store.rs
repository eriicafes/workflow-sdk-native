//! One write decided on a Store: the World rules run against the records
//! the Store reads, and everything a World does around them.
//!
//! A [`StoreCall`] decides a call with a [`Rules`] machine, asking the host
//! to read the records it needs ([`StoreRequest::Read`]) and then to commit
//! what it decided ([`StoreRequest::Commit`]), one Store transaction per
//! decision. Around the rules it:
//!
//! - refuses a batch with an event refused because its run does not exist
//!   whole, committing nothing, and a write to a run retention deleted
//!   ([`RulesRecord::Swept`]);
//! - names the lock tick that serves each lock key a lock write left calls
//!   of the run's deployment waiting on ([`lock_tick_id`]), and answers the
//!   write with the first;
//! - gives an `in_band_superseded` refusal the run's counts;
//! - answers a client's `run_started` of a started run with the run and the
//!   events after the writer's, and a client's write with the payloads of
//!   the entities it answers with, read in the write's transaction;
//! - decides the write again from fresh reads when the Store reports a
//!   conflict;
//! - once a write that ended a run commits, continues the run's release
//!   with `runs.reclaim` until it ends, and adds the slots that handed on
//!   to the write's answer; a `runs.expire` expires the run again after
//!   such a release.
//!
//! `spec/world-rules.md` describes the session.

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

use crate::protocol::entities::Run;
use crate::protocol::event::{Event, EventKind, EventType};
use crate::protocol::ids::RunId;
use crate::protocol::rules::{
    RulesAnswer, RulesCall, RulesDecision, RulesNext, RulesRead, RulesRecord, RulesStart,
    RulesWrite, RunExpireResult, RunRecord, RunsReclaimParams,
};
use crate::protocol::status::Status;
use crate::protocol::store::{
    RunExpiry, StoreAnswer, StoreCommit, StoreCondition, StoreConfig, StoreRequest,
};
use crate::protocol::time::Timestamp;
use crate::protocol::world::{
    EventBatchResult, EventResult, LockHandoff, LockTickRef, WorldError, WorldResult,
};
use crate::rules::{self, Rules, errors};

/// The prefix of a lock tick's ID.
pub const LOCK_TICK_PREFIX: &str = "lk:";

/// How many times a write is decided again after the Store reported a
/// conflict before the session gives up.
const MAX_CONFLICTS: u32 = 64;

/// How many times `runs.expire` expires a run whose release it left to
/// `runs.reclaim`: the release a first call leaves is done by the reclaims,
/// so the second finds none.
const MAX_EXPIRE_ROUNDS: u32 = 4;

/// Who asked for a write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Caller {
    /// The core, for a delivery: answers leave out payloads it holds, and a
    /// `run_started` of a started run is refused with `run_already_started`.
    Delivery,
    /// A client, through a call session: answers carry every payload.
    Client,
}

/// A call's answer, once the session has it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Answered {
    pub(crate) result: Result<WorldResult, WorldError>,
    /// The slots releases handed on that no result holds: those of
    /// `runs.reclaim` and `runs.expire`.
    pub(crate) lock_handoffs: Vec<LockHandoff>,
}

/// The records a committed write left, which a delivery's next write may
/// decide from without reading them again.
#[derive(Clone, Debug, Default)]
pub(crate) struct Committed {
    pub(crate) records: BTreeMap<RulesRead, RulesRecord>,
}

/// One call decided on a Store.
pub(crate) struct StoreCall {
    caller: Caller,
    config: StoreConfig,
    now: Timestamp,
    call: RulesCall,
    /// Records known before the first read, with the conditions that hold
    /// them.
    seed: BTreeMap<RulesRead, RulesRecord>,
    conditions: Vec<StoreCondition>,
    conflicts: u32,
    stage: Stage,
    /// The answer of the call itself, once its own decision committed.
    answer: Option<Result<WorldResult, WorldError>>,
    lock_handoffs: Vec<LockHandoff>,
    /// What a follow-up after the call's own decision is for.
    follow: Follow,
    /// The records the call's own decision left, once it committed.
    committed: Option<Committed>,
    /// How many times a `runs.expire` has expired its run.
    rounds: u32,
}

enum Stage {
    /// The rules decide, reading as they need.
    Decide {
        rules: Box<Rules>,
    },
    /// The session reads what the answer needs after the decision.
    Finish {
        reads: Vec<RulesRead>,
        prepared: Box<Prepared>,
    },
    /// The decision commits.
    Commit {
        prepared: Box<Prepared>,
    },
    Done(Box<Answered>),
}

/// What follows the decision being made.
#[derive(Clone, Debug, PartialEq)]
enum Follow {
    /// The call's own decision.
    Call,
    /// The release of an ended run the call left, `count` reclaims in.
    Reclaim { run_id: RunId, count: u64 },
}

/// A decision ready to commit, with its answer.
struct Prepared {
    commit: StoreCommit,
    answer: Result<WorldResult, WorldError>,
    reclaim_pending: Option<RunId>,
    lock_handoffs: Vec<LockHandoff>,
    /// The rules' records, with the decision's writes applied, for a
    /// delivery's next write.
    committed: Option<Committed>,
    opened: bool,
}

impl StoreCall {
    /// Starts deciding `call`. A delivery's `seed` holds the records its
    /// earlier writes left, which the rules read without asking the Store
    /// when the Store checks conditions.
    pub(crate) fn start(
        caller: Caller,
        config: StoreConfig,
        now: Timestamp,
        call: RulesCall,
        seed: Option<&Committed>,
    ) -> Self {
        let (seed, conditions) = match seed {
            Some(seed) if config.conditions => {
                let conditions = seed
                    .records
                    .values()
                    .filter_map(|record| match record {
                        RulesRecord::Run { record } => Some(StoreCondition::Run {
                            run_id: record.run.run_id.clone(),
                            event_count: record.event_count,
                            seq_in_band: record.seq_in_band,
                        }),
                        _ => None,
                    })
                    .collect();
                (seed.records.clone(), conditions)
            }
            _ => (BTreeMap::new(), Vec::new()),
        };
        let mut session = StoreCall {
            caller,
            config,
            now,
            call: call.clone(),
            seed,
            conditions,
            conflicts: 0,
            stage: Stage::Done(Box::new(Answered {
                result: Ok(WorldResult::Done),
                lock_handoffs: Vec::new(),
            })),
            answer: None,
            lock_handoffs: Vec::new(),
            follow: Follow::Call,
            committed: None,
            rounds: 1,
        };
        session.decide(call);
        session
    }

    /// What the Store is asked for next, or `None` once the call is
    /// answered.
    pub(crate) fn request(&self) -> Option<StoreRequest> {
        match &self.stage {
            Stage::Decide { rules, .. } => match rules.next() {
                RulesNext::Read { reads } => Some(StoreRequest::Read {
                    reads: reads.clone(),
                }),
                RulesNext::Done { .. } => unreachable!("a decided machine is finished at once"),
            },
            Stage::Finish { reads, .. } => Some(StoreRequest::Read {
                reads: reads.clone(),
            }),
            Stage::Commit { prepared } => Some(StoreRequest::Commit {
                commit: prepared.commit.clone(),
            }),
            Stage::Done(_) => None,
        }
    }

    /// The call's answer, once it has one.
    pub(crate) fn answered(&self) -> Option<&Answered> {
        match &self.stage {
            Stage::Done(answered) => Some(answered),
            _ => None,
        }
    }

    /// The records the call's own decision left, once it committed: what
    /// a delivery's next write may decide from.
    pub(crate) fn committed(&self) -> Option<&Committed> {
        self.committed.as_ref()
    }

    /// Takes the Store's answer to [`StoreCall::request`].
    pub(crate) fn send(&mut self, answer: StoreAnswer) -> Result<(), String> {
        let stage = std::mem::replace(
            &mut self.stage,
            Stage::Done(Box::new(Answered {
                result: Ok(WorldResult::Done),
                lock_handoffs: Vec::new(),
            })),
        );
        match (stage, answer) {
            (_, StoreAnswer::Failed { error }) => {
                self.fail(*error);
                Ok(())
            }
            (Stage::Decide { mut rules }, StoreAnswer::Records { records }) => {
                if let Some(error) = self.swept(&rules, &records) {
                    let prepared = Prepared {
                        commit: StoreCommit::default(),
                        answer: Err(error),
                        reclaim_pending: None,
                        lock_handoffs: Vec::new(),
                        committed: None,
                        opened: true,
                    };
                    self.stage = Stage::Commit {
                        prepared: Box::new(prepared),
                    };
                    return Ok(());
                }
                let answers = records
                    .into_iter()
                    .map(|record| match record {
                        RulesRecord::Swept => RulesRecord::None,
                        record => record,
                    })
                    .collect();
                rules
                    .send(RulesAnswer { answers })
                    .map_err(|error| error.0)?;
                self.advance(rules, true);
                Ok(())
            }
            (
                Stage::Finish {
                    reads,
                    mut prepared,
                },
                StoreAnswer::Records { records },
            ) => {
                if records.len() != reads.len() {
                    return Err(format!(
                        "{} reads were answered with {} records",
                        reads.len(),
                        records.len()
                    ));
                }
                self.finish(&mut prepared, &reads, records);
                self.stage = Stage::Commit { prepared };
                Ok(())
            }
            (Stage::Commit { prepared }, StoreAnswer::Committed) => {
                self.after_commit(*prepared);
                Ok(())
            }
            (Stage::Commit { .. }, StoreAnswer::Conflict) => {
                self.conflicts += 1;
                if self.conflicts > MAX_CONFLICTS {
                    self.fail(errors::internal(format!(
                        "the Store conflicted {MAX_CONFLICTS} times deciding {}",
                        self.call.method()
                    )));
                    return Ok(());
                }
                // The records held may be what changed: read them all.
                self.seed.clear();
                self.conditions.clear();
                let call = match &self.follow {
                    Follow::Call => self.call.clone(),
                    Follow::Reclaim { run_id, .. } => reclaim(run_id),
                };
                self.decide(call);
                Ok(())
            }
            (stage, answer) => {
                let asked = match &stage {
                    Stage::Commit { .. } => "a commit",
                    Stage::Done(_) => "nothing",
                    _ => "records",
                };
                self.stage = stage;
                Err(format!("{answer:?} does not answer {asked}"))
            }
        }
    }

    /// Starts deciding `call`.
    fn decide(&mut self, call: RulesCall) {
        let start = RulesStart {
            call,
            now: self.now,
            limits: self.config.limits.clone(),
            tag: self.config.tag.clone(),
        };
        let rules = if self.follow == Follow::Call {
            Rules::seeded(start, self.seed.clone())
        } else {
            Rules::start(start)
        };
        self.advance(Box::new(rules), false);
    }

    /// Moves on from the rules' last answer: reads more, or prepares the
    /// commit of their decision.
    fn advance(&mut self, rules: Box<Rules>, opened: bool) {
        if rules.decision().is_none() {
            self.stage = Stage::Decide { rules };
            return;
        }
        let mut prepared = self.prepare(&rules, opened);
        let reads = self.finishing_reads(&rules, &prepared);
        if reads.is_empty() {
            let records = Vec::new();
            self.finish(&mut prepared, &reads, records);
            if !prepared.opened
                && prepared.commit.events.is_empty()
                && prepared.commit.writes.is_empty()
            {
                self.after_commit(prepared);
            } else {
                self.stage = Stage::Commit {
                    prepared: Box::new(prepared),
                };
            }
        } else {
            prepared.opened = true;
            self.stage = Stage::Finish {
                reads,
                prepared: Box::new(prepared),
            };
        }
    }

    /// Prepares the commit of the rules' decision and its answer.
    fn prepare(&self, rules: &Rules, opened: bool) -> Prepared {
        let decision = rules.decision().expect("the rules decided").clone();
        let records = rules.records();
        let call = rules.call();
        let RulesDecision {
            events,
            mut writes,
            result,
            error,
            reclaim_pending,
            lock_handoffs,
            expire_at,
        } = decision;
        // A batch for a run that does not exist is refused whole.
        if let Some(WorldResult::EventBatch(batch)) = &result
            && let Some(Err(error)) = batch
                .results
                .iter()
                .find(|item| matches!(item, Err(error) if error.sentinel == "run_not_found"))
        {
            return Prepared {
                commit: StoreCommit::default(),
                answer: Err(error.clone()),
                reclaim_pending: None,
                lock_handoffs: Vec::new(),
                committed: None,
                opened,
            };
        }
        let tick = self.name_lock_tick(call, records, &mut writes);
        let mut answer = match (result, error) {
            (_, Some(mut error)) => {
                match error.sentinel.as_str() {
                    "too_early" => error.lock_tick = error.lock_tick.or(tick),
                    "in_band_superseded" => {
                        if let Some(record) =
                            call_run(call).and_then(|run_id| run_of(records, run_id))
                        {
                            error.seq = Some(record.event_count);
                            error.seq_in_band = Some(record.seq_in_band);
                        }
                    }
                    _ => {}
                }
                Err(error)
            }
            (Some(mut result), None) => {
                if let WorldResult::Event(event) = &mut result
                    && tick.is_some()
                {
                    event.lock_tick = tick;
                }
                Ok(result)
            }
            (None, None) => Err(errors::internal(format!(
                "the World rules answered {} with nothing",
                call.method()
            ))),
        };
        if let Err(error) = &answer
            && error.sentinel == "run_already_started"
            && self.caller == Caller::Client
            && let RulesCall::EventsCreate(input) = call
            && let Some(record) = run_of(records, &input.run_id)
        {
            // A run_started of a started run appends nothing, and answers
            // with the run, as the Workflow SDK's Worlds do.
            answer = Ok(WorldResult::Event(Box::new(EventResult {
                run: Some(record.run.clone()),
                allocated: input.options.in_band.then_some(0),
                max_events: Some(rules::max_events_for(
                    &record.run,
                    self.config.limits.max_events,
                )),
                ..empty_event_result()
            })));
        }
        let expire = expire_at.and_then(|at| {
            call_run(call).map(|run_id| RunExpiry {
                run_id: run_id.clone(),
                at,
            })
        });
        let committed = (self.caller == Caller::Delivery && self.follow == Follow::Call)
            .then(|| left(records, &events, &writes))
            .flatten();
        // Only a write that ended a run names its release: a reclaim
        // continues one, and an expiry's own retry recovers what it left.
        let ends_run = self.follow == Follow::Call
            && !matches!(call, RulesCall::RunsReclaim(_) | RulesCall::RunsExpire(_));
        Prepared {
            commit: StoreCommit {
                events,
                writes,
                conditions: self.conditions.clone(),
                expire,
                reclaim: reclaim_pending.clone().filter(|_| ends_run),
            },
            answer,
            reclaim_pending,
            lock_handoffs,
            committed,
            opened,
        }
    }

    /// The reads the answer needs after the decision: the payloads of the
    /// entities a client's answer holds, a delivery's started run's input,
    /// and the events after a client's of a run it found started.
    fn finishing_reads(&self, rules: &Rules, prepared: &Prepared) -> Vec<RulesRead> {
        if self.follow != Follow::Call {
            return Vec::new();
        }
        let mut reads = Vec::new();
        let mut add = |read: RulesRead| {
            if !reads.contains(&read) {
                reads.push(read);
            }
        };
        let results: Vec<&EventResult> = match &prepared.answer {
            Ok(WorldResult::Event(result)) => vec![result],
            Ok(WorldResult::EventBatch(batch)) => batch.results.iter().flatten().collect(),
            _ => Vec::new(),
        };
        match self.caller {
            Caller::Client => {
                // An entity's payloads are read when the Store read its
                // record without them: a run or step the call created
                // holds the payloads of its event, as does a hook it
                // created. A hook may hold no metadata, so one is read
                // unless its record held some.
                let records = rules.records();
                for result in &results {
                    if let Some(run) = &result.run
                        && run_of(records, &run.run_id)
                            .is_some_and(|record| record.run.input.is_none())
                    {
                        add(RulesRead::RunPayloads {
                            run_id: run.run_id.clone(),
                        });
                    }
                    if let Some(step) = &result.step {
                        let read = RulesRead::Step {
                            run_id: step.run_id.clone(),
                            step_id: step.step_id.clone(),
                        };
                        if let Some(RulesRecord::Step { step: stored }) = records.get(&read)
                            && stored.input.is_none()
                        {
                            add(RulesRead::StepPayloads {
                                run_id: step.run_id.clone(),
                                step_id: step.step_id.clone(),
                            });
                        }
                    }
                    if let Some(hook) = &result.hook {
                        let read = RulesRead::Hook {
                            hook_id: hook.hook_id.clone(),
                        };
                        let created = matches!(
                            rules.call(),
                            RulesCall::EventsCreate(input)
                                if input.event.kind.event_type() == EventType::HookCreated
                        );
                        let held = matches!(
                            records.get(&read),
                            Some(RulesRecord::Hook { hook: stored }) if stored.metadata.is_some()
                        );
                        if !created && !held {
                            add(RulesRead::HookPayloads {
                                hook_id: hook.hook_id.clone(),
                            });
                        }
                    }
                }
                if let (RulesCall::EventsCreate(input), Ok(WorldResult::Event(result))) =
                    (rules.call(), &prepared.answer)
                    && result.event.is_none()
                    && let Some(count) = input.options.event_count
                    && let Some(record) = run_of(rules.records(), &input.run_id)
                    && record.event_count > count
                {
                    add(RulesRead::Events {
                        run_id: input.run_id.clone(),
                        after: count,
                        before: record.event_count + 1,
                    });
                }
            }
            Caller::Delivery => {
                if let (RulesCall::EventsCreate(input), Ok(WorldResult::Event(result))) =
                    (rules.call(), &prepared.answer)
                    && input.event.kind.event_type() == EventType::RunStarted
                    && let Some(run) = &result.run
                    && run.input.is_none()
                {
                    add(RulesRead::RunPayloads {
                        run_id: run.run_id.clone(),
                    });
                }
            }
        }
        reads
    }

    /// Completes the answer with the records [`StoreCall::finishing_reads`]
    /// asked for.
    fn finish(&self, prepared: &mut Prepared, reads: &[RulesRead], records: Vec<RulesRecord>) {
        let found: Vec<(&RulesRead, RulesRecord)> = reads.iter().zip(records).collect();
        let fill = |result: &mut EventResult| {
            for (read, record) in &found {
                match (read, record) {
                    (RulesRead::RunPayloads { .. }, RulesRecord::Run { record }) => {
                        if let Some(run) = &mut result.run
                            && run.run_id == record.run.run_id
                        {
                            fill_run(run, &record.run);
                        }
                    }
                    (RulesRead::StepPayloads { .. }, RulesRecord::Step { step: stored }) => {
                        if let Some(step) = &mut result.step
                            && step.run_id == stored.run_id
                            && step.step_id == stored.step_id
                        {
                            if step.input.is_none() {
                                step.input = stored.input.clone();
                            }
                            if step.output.is_none() && step.status == Status::Completed {
                                step.output = stored.output.clone();
                            }
                            if step.error.is_none() {
                                step.error = stored.error.clone();
                            }
                        }
                    }
                    (RulesRead::HookPayloads { .. }, RulesRecord::Hook { hook: stored }) => {
                        if let Some(hook) = &mut result.hook
                            && hook.hook_id == stored.hook_id
                            && hook.run_id == stored.run_id
                        {
                            if hook.metadata.is_none() {
                                hook.metadata = stored.metadata.clone();
                            }
                            hook.resume_context = stored.resume_context.clone();
                        }
                    }
                    (RulesRead::Events { .. }, RulesRecord::Events { events })
                        if result.event.is_none() =>
                    {
                        result.events = events.clone();
                    }
                    _ => {}
                }
            }
        };
        match &mut prepared.answer {
            Ok(WorldResult::Event(result)) => fill(result),
            Ok(WorldResult::EventBatch(batch)) => {
                for result in batch.results.iter_mut().flatten() {
                    fill(result);
                }
            }
            _ => {}
        }
    }

    /// Moves on once a decision committed: continues a release it left, or
    /// answers.
    fn after_commit(&mut self, prepared: Prepared) {
        let Prepared {
            answer,
            reclaim_pending,
            lock_handoffs,
            committed,
            ..
        } = prepared;
        match self.follow.clone() {
            Follow::Call => {
                self.committed = committed;
                self.lock_handoffs.extend(lock_handoffs);
                if let (RulesCall::RunsExpire(_), Ok(WorldResult::RunExpired(result))) =
                    (&self.call, &answer)
                {
                    self.answer = Some(Ok(WorldResult::RunExpired(merge_expired(
                        self.answer.take(),
                        result.clone(),
                    ))));
                } else {
                    self.answer = Some(answer.clone());
                }
                match reclaim_pending {
                    Some(run_id) if answer.is_ok() || self.is_expire() => {
                        self.follow = Follow::Reclaim { run_id, count: 0 };
                        let call = self.follow_call();
                        self.decide(call);
                    }
                    _ => self.done(),
                }
            }
            Follow::Reclaim { run_id, count } => {
                if let Err(error) = answer {
                    // The run's end committed; the World's recovery
                    // releases the rest. An expiry reports it.
                    if self.is_expire() {
                        self.answer = Some(Err(error));
                    }
                    return self.done();
                }
                let handoffs = match &mut self.answer {
                    Some(Ok(WorldResult::Event(result))) => &mut result.lock_handoffs,
                    Some(Ok(WorldResult::EventBatch(batch))) => match reclaim_target(batch) {
                        Some(result) => &mut result.lock_handoffs,
                        None => &mut self.lock_handoffs,
                    },
                    _ => &mut self.lock_handoffs,
                };
                handoffs.extend(lock_handoffs);
                let max = u64::from(self.config.limits.max_events) + 1;
                match reclaim_pending {
                    Some(pending) if pending == run_id && count + 1 < max => {
                        self.follow = Follow::Reclaim {
                            run_id,
                            count: count + 1,
                        };
                        let call = self.follow_call();
                        self.decide(call);
                    }
                    Some(pending) if pending == run_id => {
                        if self.is_expire() {
                            self.answer = Some(Err(errors::internal(format!(
                                "the release of run {run_id} did not end after {max} reclaims"
                            ))));
                        }
                        self.done();
                    }
                    _ if self.is_expire() => self.expire_again(),
                    _ => self.done(),
                }
            }
        }
    }

    /// Expires the run again after the release an expiry left, up to
    /// [`MAX_EXPIRE_ROUNDS`] times.
    fn expire_again(&mut self) {
        self.conflicts = 0;
        self.rounds += 1;
        if self.rounds > MAX_EXPIRE_ROUNDS {
            let RulesCall::RunsExpire(input) = &self.call else {
                unreachable!("only an expiry expires again")
            };
            self.answer = Some(Err(errors::internal(format!(
                "the expiry of run {} left its release unfinished after {MAX_EXPIRE_ROUNDS} rounds",
                input.run_id
            ))));
            return self.done();
        }
        self.follow = Follow::Call;
        let call = self.call.clone();
        self.decide(call);
    }

    fn is_expire(&self) -> bool {
        matches!(self.call, RulesCall::RunsExpire(_))
    }

    fn follow_call(&self) -> RulesCall {
        match &self.follow {
            Follow::Call => self.call.clone(),
            Follow::Reclaim { run_id, .. } => reclaim(run_id),
        }
    }

    /// Answers the call with what it has.
    fn done(&mut self) {
        let result = self
            .answer
            .take()
            .unwrap_or_else(|| Err(errors::internal("the call was not answered".into())));
        self.stage = Stage::Done(Box::new(Answered {
            result,
            lock_handoffs: std::mem::take(&mut self.lock_handoffs),
        }));
    }

    /// Answers the call with a Store's failure.
    fn fail(&mut self, error: WorldError) {
        match self.follow {
            // A failed release leaves the rest to the World's recovery.
            Follow::Reclaim { .. } if !self.is_expire() => self.done(),
            _ => {
                self.answer = Some(Err(error));
                self.done();
            }
        }
    }

    /// The refusal of a write to a run retention deleted, when the Store
    /// answered the call's run with [`RulesRecord::Swept`].
    fn swept(&self, rules: &Rules, records: &[RulesRecord]) -> Option<WorldError> {
        let RulesNext::Read { reads } = rules.next() else {
            return None;
        };
        let (run_id, event) = match rules.call() {
            RulesCall::EventsCreate(input) => (&input.run_id, Some(&input.event)),
            RulesCall::EventsCreateBatch(input) => (&input.run_id, input.events.first()),
            _ => return None,
        };
        let swept = reads.iter().zip(records).any(|(read, record)| {
            matches!(record, RulesRecord::Swept)
                && matches!(read, RulesRead::Run { run_id: id } | RulesRead::RunAnyTag { run_id: id } if id == run_id)
        });
        if !swept {
            return None;
        }
        let expired = event.is_some_and(|event| match &event.kind {
            EventKind::RunStarted(_) | EventKind::HookReceived(_) => true,
            EventKind::StepStarted(data) => !(!data.step_name.is_empty() && data.input.is_some()),
            _ => false,
        });
        Some(if expired {
            errors::run_expired(format!("Workflow run \"{run_id}\" expired"))
        } else {
            errors::entity_conflict(format!("Run {run_id} was deleted by retention"))
        })
    }

    /// Names the tick that serves the queue of each lock key a lock write
    /// left calls of its run's deployment waiting on, when the write asks
    /// for ticks, adding its record to the writes, and returns the first.
    fn name_lock_tick(
        &self,
        call: &RulesCall,
        records: &BTreeMap<RulesRead, RulesRecord>,
        writes: &mut Vec<RulesWrite>,
    ) -> Option<LockTickRef> {
        let RulesCall::EventsCreate(input) = call else {
            return None;
        };
        let asks = match &input.event.kind {
            EventKind::LockCreated(data) => data.lock_ticks,
            EventKind::LockAcquired(data) => data.lock_ticks,
            _ => false,
        };
        if !asks {
            return None;
        }
        let deployment_id = run_of(records, &input.run_id)?.run.deployment_id.clone();
        let mut tick = None;
        let mut named = Vec::new();
        for write in writes.iter() {
            let RulesWrite::PutLockKey { key, tag, state } = write else {
                continue;
            };
            if !rules::has_waiters(state, &deployment_id) {
                continue;
            }
            let id = lock_tick_id(tag, &deployment_id, key);
            tick.get_or_insert(LockTickRef {
                id: id.clone(),
                at: Timestamp(rules::next_tick_at(state, self.now.0)),
            });
            named.push(RulesWrite::PutLockTick {
                id,
                key: key.clone(),
                tag: tag.clone(),
                deployment_id: deployment_id.clone(),
            });
        }
        writes.extend(named);
        tick
    }
}

/// The ID of the tick that serves `key`'s queue in `tag` for
/// `deployment_id`: [`LOCK_TICK_PREFIX`] and the first 20 bytes of the
/// SHA-256 of the three, each but the last followed by a zero byte, in hex.
pub fn lock_tick_id(tag: &str, deployment_id: &str, key: &str) -> String {
    let digest = Sha256::new()
        .chain_update(tag.as_bytes())
        .chain_update([0])
        .chain_update(deployment_id.as_bytes())
        .chain_update([0])
        .chain_update(key.as_bytes())
        .finalize();
    let mut id = String::from(LOCK_TICK_PREFIX);
    for byte in &digest[..20] {
        id.push_str(&format!("{byte:02x}"));
    }
    id
}

/// The run a call writes to.
fn call_run(call: &RulesCall) -> Option<&RunId> {
    match call {
        RulesCall::EventsCreate(input) => Some(&input.run_id),
        RulesCall::EventsCreateBatch(input) => Some(&input.run_id),
        RulesCall::RunsReclaim(input) => Some(&input.run_id),
        RulesCall::RunsDeleteData(input) => Some(&input.run_id),
        RulesCall::RunsExpire(input) => Some(&input.run_id),
        RulesCall::LocksTick(_) => None,
    }
}

/// The record of a run the rules read.
fn run_of<'a>(
    records: &'a BTreeMap<RulesRead, RulesRecord>,
    run_id: &RunId,
) -> Option<&'a RunRecord> {
    let read = |read: RulesRead| match records.get(&read) {
        Some(RulesRecord::Run { record }) => Some(record.as_ref()),
        _ => None,
    };
    read(RulesRead::Run {
        run_id: run_id.clone(),
    })
    .or_else(|| {
        read(RulesRead::RunAnyTag {
            run_id: run_id.clone(),
        })
    })
}

/// The records a decision leaves of what the rules read of runs and steps:
/// what they read, with its writes applied. `None` when it wrote something
/// those records cannot follow, such as a purge.
fn left(
    records: &BTreeMap<RulesRead, RulesRecord>,
    events: &[Event],
    writes: &[RulesWrite],
) -> Option<Committed> {
    let mut left: BTreeMap<RulesRead, RulesRecord> = records
        .iter()
        .filter(|(read, _)| matches!(read, RulesRead::Run { .. } | RulesRead::Step { .. }))
        .map(|(read, record)| (read.clone(), record.clone()))
        .collect();
    for write in writes {
        match write {
            RulesWrite::PutRun { record } => {
                left.insert(
                    RulesRead::Run {
                        run_id: record.run.run_id.clone(),
                    },
                    RulesRecord::Run {
                        record: Box::new(without_run_payloads(record)),
                    },
                );
            }
            RulesWrite::PutStep { step } => {
                let mut step = step.clone();
                step.input = None;
                step.output = None;
                step.error = None;
                left.insert(
                    RulesRead::Step {
                        run_id: step.run_id.clone(),
                        step_id: step.step_id.clone(),
                    },
                    RulesRecord::Step { step },
                );
            }
            RulesWrite::PurgeRun { .. }
            | RulesWrite::PurgeStepWrite { .. }
            | RulesWrite::DeleteRun { .. } => return None,
            _ => {}
        }
    }
    for event in events {
        let slot = event.event_id.slot()?;
        if let Some(RulesRecord::Run { record }) = left.get_mut(&RulesRead::Run {
            run_id: event.run_id.clone(),
        }) {
            record.event_count = record.event_count.max(slot);
        }
    }
    // A run the rules did not read, or found none of, is not held.
    left.retain(|_, record| !matches!(record, RulesRecord::None));
    left.retain(|read, _| match read {
        RulesRead::Step { run_id, .. } => left_has_run(records, writes, run_id),
        _ => true,
    });
    Some(Committed { records: left })
}

fn left_has_run(
    records: &BTreeMap<RulesRead, RulesRecord>,
    writes: &[RulesWrite],
    run_id: &RunId,
) -> bool {
    run_of(records, run_id).is_some()
        || writes.iter().any(
            |write| matches!(write, RulesWrite::PutRun { record } if record.run.run_id == *run_id),
        )
}

fn without_run_payloads(record: &RunRecord) -> RunRecord {
    let mut record = record.clone();
    record.run.input = None;
    record.run.output = None;
    record.run.error = None;
    if let Some(start_hook) = &mut record.run.start_hook {
        start_hook.metadata = None;
    }
    record
}

/// Sets the payloads a run's answer left out from its stored record.
fn fill_run(run: &mut Run, stored: &Run) {
    if run.input.is_none() {
        run.input = stored.input.clone();
    }
    if run.output.is_none() && run.status == Status::Completed {
        run.output = stored.output.clone();
    }
    if run.error.is_none() && run.status == Status::Failed {
        run.error = stored.error.clone();
    }
    if let (Some(start_hook), Some(stored)) = (&mut run.start_hook, &stored.start_hook)
        && start_hook.metadata.is_none()
    {
        start_hook.metadata = stored.metadata.clone();
    }
}

/// The result of a batch the slots a release handed on belong to: that of
/// the event that ended the run, or else the batch's last appended event.
fn reclaim_target(batch: &mut EventBatchResult) -> Option<&mut EventResult> {
    let mut target = None;
    for (i, item) in batch.results.iter().enumerate() {
        let Ok(result) = item else { continue };
        target = Some(i);
        let ended = result.event.as_ref().is_some_and(|event| {
            matches!(
                event.kind.event_type(),
                EventType::RunCompleted | EventType::RunFailed | EventType::RunCancelled
            )
        });
        if ended {
            break;
        }
    }
    target.and_then(|i| batch.results[i].as_mut().ok())
}

/// Adds an expiry round's result to those before it.
fn merge_expired(
    before: Option<Result<WorldResult, WorldError>>,
    round: RunExpireResult,
) -> RunExpireResult {
    match before {
        Some(Ok(WorldResult::RunExpired(before))) => RunExpireResult {
            purged: before.purged || round.purged,
            hooks_deleted: before.hooks_deleted + round.hooks_deleted,
            deleted: before.deleted || round.deleted,
            ..round
        },
        _ => round,
    }
}

fn reclaim(run_id: &RunId) -> RulesCall {
    RulesCall::RunsReclaim(RunsReclaimParams {
        run_id: run_id.clone(),
    })
}

fn empty_event_result() -> EventResult {
    EventResult {
        event: None,
        events: Vec::new(),
        has_more: false,
        run: None,
        step: None,
        hook: None,
        wait: None,
        step_created: false,
        allocated: None,
        max_events: None,
        lock_handoffs: Vec::new(),
        lock_tick: None,
    }
}
