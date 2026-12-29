//! An in-memory World for the World rules' tests: the records the machine
//! reads and writes, and the event log. It answers the calls the rules
//! don't decide (`runs.get`, `events.list`, `events.get`) itself.

use std::collections::BTreeMap;

use workflow_sdk_rs_core::protocol::entities::{Hook, Step, Wait};
use workflow_sdk_rs_core::protocol::event::{Event, EventKind};
use workflow_sdk_rs_core::protocol::ids::EventId;
use workflow_sdk_rs_core::protocol::rules::{
    HookDisposal, HookResume, LockCallRecord, LockKeyState, LockTickRecord, RateKeyState,
    RulesAnswer, RulesCall, RulesDecision, RulesLimits, RulesNext, RulesRead, RulesRecord,
    RulesStart, RulesWrite, RunRecord, StartHookRejection, TokenOwner,
};
use workflow_sdk_rs_core::protocol::store::{
    CallNext, CallStart, StoreAnswer, StoreCommit, StoreCondition, StoreConfig,
};
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::world::LockHandoff;
use workflow_sdk_rs_core::protocol::world::{
    EventListResponse, EventLogSnapshot, WorldCall, WorldError, WorldResult,
};
use workflow_sdk_rs_core::rules::{self, Rules, errors};
use workflow_sdk_rs_core::session::CallSession;

/// The most events a run records.
pub const MAX_EVENTS: u32 = 25_000;

/// An in-memory World: the records the rules read and write, and the
/// event log.
pub struct Store {
    /// What the World is configured with.
    pub limits: RulesLimits,
    /// The lock ticks the World named, by ID.
    pub lock_ticks: BTreeMap<String, LockTickRecord>,
    pub runs: BTreeMap<String, RunRecord>,
    pub events: BTreeMap<(String, u64), Event>,
    pub steps: BTreeMap<(String, String), Step>,
    pub waits: BTreeMap<(String, String), Wait>,
    pub hooks: BTreeMap<String, Hook>,
    pub tokens: BTreeMap<String, TokenOwner>,
    pub disposals: BTreeMap<String, HookDisposal>,
    pub resumes: BTreeMap<(String, String), HookResume>,
    pub rejections: BTreeMap<String, StartHookRejection>,
    pub lock_keys: BTreeMap<(String, String), LockKeyState>,
    pub lock_calls: BTreeMap<(String, String), LockCallRecord>,
    pub rate_keys: BTreeMap<String, RateKeyState>,
}

impl Default for Store {
    fn default() -> Self {
        Store {
            limits: RulesLimits {
                max_events: MAX_EVENTS,
                hook_retention_days: 30.0,
                max_lock_waiters: None,
                max_lock_concurrency: None,
                max_run_end_records: None,
                data_retention_ms: None,
                metadata_retention_ms: None,
            },
            lock_ticks: BTreeMap::new(),
            runs: BTreeMap::new(),
            events: BTreeMap::new(),
            steps: BTreeMap::new(),
            waits: BTreeMap::new(),
            hooks: BTreeMap::new(),
            tokens: BTreeMap::new(),
            disposals: BTreeMap::new(),
            resumes: BTreeMap::new(),
            rejections: BTreeMap::new(),
            lock_keys: BTreeMap::new(),
            lock_calls: BTreeMap::new(),
            rate_keys: BTreeMap::new(),
        }
    }
}

impl Store {
    /// Answers a World call: the calls the rules decide through the
    /// machine, committing its decision, and the reads itself.
    pub fn call(&mut self, now: Timestamp, call: WorldCall) -> Result<WorldResult, WorldError> {
        let call = match call {
            WorldCall::EventsCreate(input) => RulesCall::EventsCreate(input),
            WorldCall::EventsCreateBatch(input) => RulesCall::EventsCreateBatch(input),
            WorldCall::RunsGet(input) => {
                return self
                    .runs
                    .get(&input.run_id.0)
                    .map(|record| WorldResult::Run(Box::new(record.run.clone())))
                    .ok_or_else(|| errors::run_not_found(&input.run_id.0));
            }
            WorldCall::EventsGet(input) => {
                let event = input
                    .event_id
                    .slot()
                    .and_then(|slot| self.events.get(&(input.run_id.0.clone(), slot)));
                return event
                    .map(|event| {
                        WorldResult::Event(Box::new(
                            workflow_sdk_rs_core::protocol::world::EventResult {
                                event: Some(event.clone()),
                                events: Vec::new(),
                                has_more: false,
                                cursor: None,
                                run: None,
                                step: None,
                                hook: None,
                                wait: None,
                                step_created: false,
                                allocated: None,
                                max_events: None,
                                lock_handoffs: Vec::new(),
                                lock_tick: None,
                            },
                        ))
                    })
                    .ok_or_else(|| {
                        errors::world_error(
                            404,
                            "",
                            format!("Event {} in run {} not found", input.event_id, input.run_id),
                        )
                    });
            }
            WorldCall::EventsList(input) => {
                let run_id = input.run_id.0;
                let record = self.runs.get(&run_id);
                let from = input
                    .pagination
                    .cursor
                    .as_deref()
                    .and_then(|cursor| {
                        let id = cursor
                            .strip_prefix("key:")
                            .unwrap_or_else(|| cursor.split_once('|').map_or(cursor, |(_, id)| id));
                        EventId::from(id).slot()
                    })
                    .unwrap_or(0);
                let limit = input.pagination.limit.unwrap_or(MAX_EVENTS) as usize;
                let rest: Vec<Event> = self
                    .events
                    .range((run_id.clone(), from + 1)..(run_id.clone(), u64::MAX))
                    .map(|(_, event)| event.clone())
                    .collect();
                let has_more = rest.len() > limit;
                let data: Vec<Event> = rest.into_iter().take(limit).collect();
                return Ok(WorldResult::Events(EventListResponse {
                    cursor: data.last().map(|event| format!("key:{}", event.event_id)),
                    data,
                    has_more,
                    snapshot: Some(EventLogSnapshot {
                        seq: record.map_or(0, |record| record.event_count),
                        seq_in_band: record.map_or(rules::IN_BAND_SEQ_AT_RUN_CREATION, |record| {
                            record.seq_in_band
                        }),
                    }),
                    max_events: record.map(|record| rules::max_events_for(&record.run, MAX_EVENTS)),
                }));
            }
            other => return Err(errors::unimplemented(other.method())),
        };
        self.session(now, call).0
    }

    /// Decides a call in a call session, answering its reads and commits,
    /// and returns its answer and the slots its releases handed on.
    pub fn session(
        &mut self,
        now: Timestamp,
        call: RulesCall,
    ) -> (Result<WorldResult, WorldError>, Vec<LockHandoff>) {
        let mut session = CallSession::start(CallStart {
            protocol_version: workflow_sdk_rs_core::PROTOCOL_VERSION,
            call,
            now,
            store: StoreConfig {
                tag: None,
                limits: self.limits.clone(),
                conditions: true,
            },
        });
        loop {
            let answer = match session.next() {
                CallNext::Read { reads } => StoreAnswer::Records {
                    records: reads.iter().map(|read| self.read(read)).collect(),
                },
                CallNext::Commit { commit } => self.commit_store(commit),
                CallNext::Done {
                    result,
                    lock_handoffs,
                } => return (result, lock_handoffs),
            };
            session.send(answer).expect("the session takes the answer");
        }
    }

    /// Commits a session's write: refuses it when a condition fails.
    pub fn commit_store(&mut self, commit: StoreCommit) -> StoreAnswer {
        for condition in &commit.conditions {
            let StoreCondition::Run {
                run_id,
                event_count,
                seq_in_band,
            } = condition;
            match self.runs.get(&run_id.0) {
                Some(record)
                    if record.event_count == *event_count && record.seq_in_band == *seq_in_band => {
                }
                _ => return StoreAnswer::Conflict,
            }
        }
        for event in commit.events {
            self.append(event);
        }
        for write in commit.writes {
            self.write(write);
        }
        StoreAnswer::Committed
    }

    /// Runs the machine for a call and commits its decision.
    pub fn decide(&mut self, now: Timestamp, call: RulesCall) -> RulesDecision {
        let decision = self.decide_only(now, call);
        self.commit(&decision);
        decision
    }

    /// Runs the machine for a call against the records as they are, without
    /// committing.
    pub fn decide_only(&self, now: Timestamp, call: RulesCall) -> RulesDecision {
        let mut machine = Rules::start(RulesStart {
            call,
            now,
            limits: self.limits.clone(),
            tag: None,
        });
        loop {
            match machine.next() {
                RulesNext::Read { reads } => {
                    let answers = reads.iter().map(|read| self.read(read)).collect();
                    machine.send(RulesAnswer { answers }).unwrap();
                }
                RulesNext::Done { .. } => {
                    return machine.into_decision().expect("the machine decided");
                }
            }
        }
    }

    /// Commits a decision: its events, then its writes in order.
    pub fn commit(&mut self, decision: &RulesDecision) {
        for event in &decision.events {
            self.append(event.clone());
        }
        for write in &decision.writes {
            self.write(write.clone());
        }
    }

    /// Answers one of the machine's reads.
    pub fn read(&self, read: &RulesRead) -> RulesRecord {
        let some = |record: Option<RulesRecord>| record.unwrap_or(RulesRecord::None);
        match read {
            RulesRead::Run { run_id }
            | RulesRead::RunAnyTag { run_id }
            | RulesRead::RunPayloads { run_id } => {
                some(self.runs.get(&run_id.0).map(|record| RulesRecord::Run {
                    record: Box::new(record.clone()),
                }))
            }
            RulesRead::LastSlot { run_id } => some(
                self.slots(&run_id.0)
                    .last()
                    .map(|(slot, _)| RulesRecord::Slot { slot: *slot }),
            ),
            RulesRead::Step { run_id, step_id } | RulesRead::StepPayloads { run_id, step_id } => {
                some(
                    self.steps
                        .get(&(run_id.0.clone(), step_id.0.clone()))
                        .map(|step| RulesRecord::Step {
                            step: Box::new(step.clone()),
                        }),
                )
            }
            RulesRead::Wait {
                run_id,
                correlation_id,
            } => some(
                self.waits
                    .get(&(run_id.0.clone(), correlation_id.clone()))
                    .map(|wait| RulesRecord::Wait { wait: wait.clone() }),
            ),
            RulesRead::Hook { hook_id } | RulesRead::HookPayloads { hook_id } => {
                some(self.hooks.get(&hook_id.0).map(|hook| RulesRecord::Hook {
                    hook: Box::new(hook.clone()),
                }))
            }
            RulesRead::RunHooks { run_id } => RulesRecord::Hooks {
                hooks: self
                    .hooks
                    .values()
                    .filter(|hook| hook.run_id == *run_id)
                    .cloned()
                    .collect(),
            },
            RulesRead::Token { token } => {
                some(self.tokens.get(token).map(|owner| RulesRecord::Token {
                    owner: owner.clone(),
                }))
            }
            RulesRead::Disposal { hook_id } => some(self.disposals.get(&hook_id.0).map(
                |disposal| RulesRecord::Disposal {
                    disposal: disposal.clone(),
                },
            )),
            RulesRead::Resume { run_id, resume_id } => some(
                self.resumes
                    .get(&(run_id.0.clone(), resume_id.clone()))
                    .map(|resume| RulesRecord::Resume {
                        resume: resume.clone(),
                    }),
            ),
            RulesRead::StartHookRejection { run_id } => {
                some(self.rejections.get(&run_id.0).map(|rejection| {
                    RulesRecord::StartHookRejection {
                        rejection: rejection.clone(),
                    }
                }))
            }
            RulesRead::EventAt { run_id, slot } => some(
                self.events
                    .get(&(run_id.0.clone(), *slot))
                    .map(event_record),
            ),
            RulesRead::FindEvent {
                run_id,
                correlation_id,
                event_type,
            } => some(
                self.slots(&run_id.0)
                    .into_iter()
                    .map(|(_, event)| event)
                    .find(|event| {
                        event.correlation_id == *correlation_id
                            && event.kind.event_type() == *event_type
                    })
                    .map(event_record),
            ),
            RulesRead::CorrelationAfter {
                run_id,
                correlation_id,
                after,
            } => some(
                self.slots(&run_id.0)
                    .into_iter()
                    .find(|(slot, event)| *slot > *after && event.correlation_id == *correlation_id)
                    .map(|(slot, _)| RulesRecord::Slot { slot }),
            ),
            RulesRead::Events {
                run_id,
                after,
                before,
            } => RulesRecord::Events {
                events: self
                    .slots(&run_id.0)
                    .into_iter()
                    .filter(|(slot, _)| slot > after && slot < before)
                    .map(|(_, event)| event.clone())
                    .collect(),
            },
            RulesRead::LockKey { key, tag } => some(
                self.lock_keys
                    .get(&(key.clone(), tag.clone()))
                    .map(|state| RulesRecord::LockKey {
                        state: state.clone(),
                    }),
            ),
            RulesRead::LockCall {
                run_id,
                correlation_id,
            } => some(
                self.lock_calls
                    .get(&(run_id.0.clone(), correlation_id.clone()))
                    .map(|call| RulesRecord::LockCall { call: call.clone() }),
            ),
            RulesRead::RunLockCalls { run_id } => RulesRecord::LockCalls {
                calls: self
                    .lock_calls
                    .values()
                    .filter(|call| call.run_id == *run_id)
                    .cloned()
                    .collect(),
            },
            RulesRead::RateKey { key } => some(
                self.rate_keys
                    .get(key)
                    .map(|state| RulesRecord::RateKey { state: *state }),
            ),
            RulesRead::LockTick { id } => some(
                self.lock_ticks
                    .get(id)
                    .map(|tick| RulesRecord::LockTick { tick: tick.clone() }),
            ),
        }
    }

    fn slots(&self, run_id: &str) -> Vec<(u64, &Event)> {
        self.events
            .range((run_id.to_owned(), 0)..(run_id.to_owned(), u64::MAX))
            .map(|((_, slot), event)| (*slot, event))
            .collect()
    }

    fn append(&mut self, event: Event) {
        let slot = event.event_id.slot().expect("a slot-numbered event");
        let run_id = event.run_id.0.clone();
        self.events.insert((run_id.clone(), slot), event);
        if let Some(record) = self.runs.get_mut(&run_id) {
            record.event_count = record.event_count.max(slot);
        }
    }

    fn write(&mut self, write: RulesWrite) {
        match write {
            RulesWrite::PutRun { record } => {
                self.runs.insert(record.run.run_id.0.clone(), *record);
            }
            RulesWrite::PutStep { step } => {
                self.steps
                    .insert((step.run_id.0.clone(), step.step_id.0.clone()), *step);
            }
            RulesWrite::PutWait {
                correlation_id,
                wait,
            } => {
                self.waits
                    .insert((wait.run_id.0.clone(), correlation_id), wait);
            }
            RulesWrite::DeleteRunWaits { run_id } => {
                self.waits.retain(|(run, _), _| *run != run_id.0);
            }
            RulesWrite::PutHook { hook } => {
                self.hooks.insert(hook.hook_id.0.clone(), *hook);
            }
            RulesWrite::DeleteHook { hook_id } => {
                self.hooks.remove(&hook_id.0);
            }
            RulesWrite::PutToken { token, owner } => {
                self.tokens.insert(token, owner);
            }
            RulesWrite::DeleteToken { token } => {
                self.tokens.remove(&token);
            }
            RulesWrite::PutDisposal { hook_id, disposal } => {
                self.disposals.insert(hook_id.0, disposal);
            }
            RulesWrite::PutResume {
                run_id,
                resume_id,
                resume,
            } => {
                self.resumes.insert((run_id.0, resume_id), resume);
            }
            RulesWrite::PutStartHookRejection { run_id, rejection } => {
                self.rejections.insert(run_id.0, rejection);
            }
            RulesWrite::PutLockKey { key, tag, state } => {
                self.lock_keys.insert((key, tag), state);
            }
            RulesWrite::PutLockCall { call } => {
                self.lock_calls
                    .insert((call.run_id.0.clone(), call.correlation_id.clone()), call);
            }
            RulesWrite::PutRateKey { key, state } => {
                self.rate_keys.insert(key, state);
            }
            RulesWrite::PurgeRun { run_id, .. } => {
                for ((run, _), step) in &mut self.steps {
                    if *run == run_id.0 {
                        step.input = None;
                        step.output = None;
                        step.error = None;
                    }
                }
                for hook in self.hooks.values_mut() {
                    if hook.run_id == run_id {
                        hook.metadata = None;
                    }
                }
                for ((run, _), event) in &mut self.events {
                    if *run == run_id.0 {
                        scrub(event);
                    }
                }
            }
            RulesWrite::PurgeStepWrite {
                run_id,
                step_id,
                slot,
            } => {
                if let Some(step) = self.steps.get_mut(&(run_id.0.clone(), step_id.0)) {
                    step.output = None;
                    step.error = None;
                }
                if let Some(event) = self.events.get_mut(&(run_id.0, slot)) {
                    scrub(event);
                }
            }
            RulesWrite::PutLockTick { id, key, tag, .. } => {
                self.lock_ticks
                    .entry(id)
                    .or_insert(LockTickRecord { key, tag });
            }
            RulesWrite::DeleteRun { run_id } => {
                let run = run_id.0.as_str();
                self.runs.remove(run);
                self.events.retain(|(of, _), _| of != run);
                self.steps.retain(|(of, _), _| of != run);
                self.waits.retain(|(of, _), _| of != run);
                self.hooks.retain(|_, hook| hook.run_id != run_id);
                self.tokens.retain(|_, owner| owner.run_id != run_id);
                self.disposals
                    .retain(|_, disposal| disposal.run_id != run_id);
                self.resumes.retain(|(of, _), _| of != run);
                self.rejections.remove(run);
                self.lock_calls.retain(|(of, _), _| of != run);
            }
        }
    }
}

fn event_record(event: &Event) -> RulesRecord {
    RulesRecord::Event {
        event: Box::new(event.clone()),
    }
}

/// Deletes an event's payloads.
fn scrub(event: &mut Event) {
    match &mut event.kind {
        EventKind::RunCreated(data) | EventKind::RunStarted(Some(data)) => {
            data.input = Default::default();
            if let Some(start_hook) = &mut data.start_hook {
                start_hook.metadata = None;
            }
        }
        EventKind::RunCompleted(data) => data.output = None,
        EventKind::RunFailed(data) => data.error = None,
        EventKind::StepCreated(data) => data.input = Default::default(),
        EventKind::StepStarted(data) => data.input = None,
        EventKind::StepCompleted(data)
        | EventKind::StepFailed(data)
        | EventKind::StepRetrying(data) => {
            data.result = None;
            data.error = None;
        }
        EventKind::HookCreated(data) => data.metadata = None,
        EventKind::HookReceived(data) => data.payload = None,
        _ => {}
    }
}
