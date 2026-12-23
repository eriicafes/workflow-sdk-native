//! The World vectors in `spec/vectors/world` and `spec/vectors/world-local`,
//! played through the World rules machine with an in-memory record store.
//!
//! The store answers the machine's reads, commits its decisions, and answers
//! the calls the rules don't decide (`runs.get`, `events.list`, `events.get`)
//! itself. The rules are world-local's, so the World vectors, whose
//! reference is world-sim, are played up to the calls where world-local
//! answers otherwise, as the Rust SDK's Local World plays them.

use std::collections::BTreeMap;
use std::fs;

use serde::Deserialize;
use serde_json::Value;
use workflow_native_core::protocol::entities::{Hook, Step, Wait};
use workflow_native_core::protocol::event::{Event, EventKind};
use workflow_native_core::protocol::ids::EventId;
use workflow_native_core::protocol::rules::{
    HookDisposal, HookResume, LockCallRecord, LockKeyState, RateKeyState, RulesAnswer, RulesCall,
    RulesLimits, RulesNext, RulesRead, RulesRecord, RulesStart, RulesWrite, RunRecord,
    StartHookRejection, TokenOwner,
};
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_core::protocol::world::{
    EventLogSnapshot, EventsPage, WorldCall, WorldError, WorldResult,
};
use workflow_native_core::rules::{self, Rules, errors};

#[derive(Deserialize)]
struct Vector {
    name: String,
    script: Vec<Entry>,
}

#[derive(Deserialize)]
struct Entry {
    now: Timestamp,
    call: WorldCall,
    result: Value,
}

const MAX_EVENTS: u32 = 25_000;

#[test]
fn world_vectors() {
    play(
        concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/world"),
        Reference::WorldSim,
    );
}

#[test]
fn world_local_vectors() {
    play(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../spec/vectors/world-local"
        ),
        Reference::WorldLocal,
    );
}

/// A batch decides each event against the writes of those before it, and
/// fences once.
#[test]
fn a_batch_sees_its_own_writes() {
    use workflow_native_core::protocol::world::EventsCreateBatchInput;

    let mut store = Store::default();
    let run_id = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX";
    let now = Timestamp(1742984105076);
    let create = |event: Value| -> WorldCall {
        serde_json::from_value(serde_json::json!({
            "method": "events.create",
            "input": {"runId": run_id, "event": event, "options": {"inBand": true, "expectedSeqInBand": 1}}
        }))
        .unwrap()
    };
    store
        .call(
            now,
            create(serde_json::json!({
                "eventType": "run_created", "specVersion": 9,
                "data": {"deploymentId": "dpl_1", "workflowName": "order", "input": "ZGV2bFtbMV0sMTAwXQ=="}
            })),
        )
        .unwrap();
    let events: Vec<_> = [
        serde_json::json!({"eventType": "run_started", "specVersion": 9, "data": null}),
        serde_json::json!({"eventType": "step_created", "specVersion": 9, "correlationId": "step_1",
            "data": {"stepName": "a", "input": "ZGV2bFtbMV0sMTAwXQ=="}}),
        serde_json::json!({"eventType": "step_created", "specVersion": 9, "correlationId": "step_1",
            "data": {"stepName": "a", "input": "ZGV2bFtbMV0sMTAwXQ=="}}),
        serde_json::json!({"eventType": "wait_created", "specVersion": 9, "correlationId": "wait_1",
            "data": {"resumeAt": 1742984106076_i64}}),
    ]
    .into_iter()
    .map(|event| serde_json::from_value(event).unwrap())
    .collect();
    let batch = WorldCall::EventsCreateBatch(EventsCreateBatchInput {
        run_id: run_id.into(),
        in_band: true,
        expected_seq_in_band: Some(1),
        event_count: Some(1),
        events,
    });
    let Ok(WorldResult::EventBatch(result)) = store.call(now, batch.clone()) else {
        panic!("a batch result");
    };
    assert_eq!(result.allocated, Some(3));
    let outcomes: Vec<_> = result
        .results
        .iter()
        .map(|result| match result {
            Ok(result) => Ok(result.event.event_id.slot()),
            Err(error) => Err(error.sentinel.clone()),
        })
        .collect();
    assert_eq!(
        outcomes,
        [
            Ok(Some(2)),
            Ok(Some(3)),
            Err("entity_conflict".into()),
            Ok(Some(4))
        ]
    );
    assert_eq!(store.runs[run_id].seq_in_band, 4);
    // The same batch again is fenced out whole.
    let error = store.call(now, batch).unwrap_err();
    assert_eq!(error.sentinel, "in_band_superseded");
}

/// The World a directory's vectors were generated from.
#[derive(Clone, Copy, PartialEq)]
enum Reference {
    /// world-sim, which world-local's rules answer otherwise in places
    /// (`diverges`, `normalize`).
    WorldSim,
    /// world-local itself, answered exactly.
    WorldLocal,
}

/// Plays every vector of a directory against a new store each.
fn play(dir: &str, reference: Reference) {
    let mut failures = Vec::new();
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        let mut store = Store::default();
        for (i, entry) in vector.script.into_iter().enumerate() {
            let mut answer = match store.call(entry.now, entry.call) {
                Ok(result) => serde_json::json!({ "ok": result }),
                Err(error) => serde_json::json!({ "err": error }),
            };
            if reference == Reference::WorldSim && diverges(&vector.name, i) {
                break;
            }
            let mut want = entry.result;
            if reference == Reference::WorldSim {
                normalize(&mut want);
                normalize(&mut answer);
            }
            if let Err(path) = covers(&want, &answer, String::new()) {
                failures.push(format!(
                    "{} [{i}]: {path} differs\nwant: {}\ngot:  {}",
                    vector.name, want, answer
                ));
                break;
            }
        }
        count += 1;
    }
    assert!(count > 0);
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

/// An in-memory World: the records the rules read and write, and the
/// event log.
#[derive(Default)]
struct Store {
    runs: BTreeMap<String, RunRecord>,
    events: BTreeMap<(String, u64), Event>,
    steps: BTreeMap<(String, String), Step>,
    waits: BTreeMap<(String, String), Wait>,
    hooks: BTreeMap<String, Hook>,
    tokens: BTreeMap<String, TokenOwner>,
    disposals: BTreeMap<String, HookDisposal>,
    resumes: BTreeMap<(String, String), HookResume>,
    rejections: BTreeMap<String, StartHookRejection>,
    lock_keys: BTreeMap<(String, String), LockKeyState>,
    lock_calls: BTreeMap<(String, String), LockCallRecord>,
    rate_keys: BTreeMap<String, RateKeyState>,
}

impl Store {
    fn call(&mut self, now: Timestamp, call: WorldCall) -> Result<WorldResult, WorldError> {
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
                            workflow_native_core::protocol::world::EventResult {
                                event: event.clone(),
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
                return Ok(WorldResult::Events(EventsPage {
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
        let mut machine = Rules::start(RulesStart {
            call,
            now,
            limits: RulesLimits {
                max_events: MAX_EVENTS,
                hook_retention_days: 30.0,
            },
            tag: None,
        });
        loop {
            match machine.next() {
                RulesNext::Read { reads } => {
                    let answers = reads.iter().map(|read| self.read(read)).collect();
                    machine.send(RulesAnswer { answers }).unwrap();
                }
                RulesNext::Done { decision } => {
                    for event in decision.events {
                        self.append(event);
                    }
                    for write in decision.writes {
                        self.write(write);
                    }
                    return match decision.error {
                        Some(error) => Err(error),
                        None => Ok(decision.result.expect("a decision answers")),
                    };
                }
            }
        }
    }

    fn read(&self, read: &RulesRead) -> RulesRecord {
        let some = |record: Option<RulesRecord>| record.unwrap_or(RulesRecord::None);
        match read {
            RulesRead::Run { run_id } | RulesRead::RunAnyTag { run_id } => {
                some(self.runs.get(&run_id.0).map(|record| RulesRecord::Run {
                    record: Box::new(record.clone()),
                }))
            }
            RulesRead::LastSlot { run_id } => some(
                self.slots(&run_id.0)
                    .last()
                    .map(|(slot, _)| RulesRecord::Slot { slot: *slot }),
            ),
            RulesRead::Step { run_id, step_id } => some(
                self.steps
                    .get(&(run_id.0.clone(), step_id.0.clone()))
                    .map(|step| RulesRecord::Step {
                        step: Box::new(step.clone()),
                    }),
            ),
            RulesRead::Wait {
                run_id,
                correlation_id,
            } => some(
                self.waits
                    .get(&(run_id.0.clone(), correlation_id.clone()))
                    .map(|wait| RulesRecord::Wait { wait: wait.clone() }),
            ),
            RulesRead::Hook { hook_id } => {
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
            RulesWrite::PurgeRun { run_id } => {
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

/// The calls where world-local's rules answer otherwise than world-sim,
/// which the vectors pin. The Rust SDK's Local World names why.
fn diverges(vector: &str, call: usize) -> bool {
    matches!(
        (vector, call),
        ("an in-band write is stamped with its occurredAt", 1)
            | ("calls on a run that does not exist", 1)
            | ("a step running when its run ended may still finish", 7)
            | ("a hook is created, receives and is disposed", 4)
            | ("a log is read a page at a time", 5)
            | (
                "a hook whose token another run holds records hook_conflict",
                5
            )
    )
}

/// Removes what world-local and world-sim report differently, as the Rust
/// SDK's Local World vector test does.
fn normalize(value: &mut Value) {
    match value {
        Value::Object(fields) => {
            fields.remove("maxEvents");
            fields.remove("resumeId");
            fields.remove("cursor");
            if let (Some(Value::String(wait_id)), Some(Value::String(run_id))) =
                (fields.get("waitId"), fields.get("runId"))
                && let Some(rest) = wait_id.strip_prefix(&format!("{run_id}-"))
            {
                let wait_id = format!("{run_id}:{rest}");
                fields.insert("waitId".into(), Value::String(wait_id));
            }
            fields.values_mut().for_each(normalize);
        }
        Value::Array(items) => items.iter_mut().for_each(normalize),
        _ => {}
    }
}

/// Reports where `got` differs from `want`, other than in fields one of them
/// leaves out and the other holds at its default.
fn covers(want: &Value, got: &Value, path: String) -> Result<(), String> {
    match (want, got) {
        (Value::Object(want), Value::Object(got)) => {
            for (key, item) in want {
                let at = format!("{path}.{key}");
                match got.get(key) {
                    Some(other) => covers(item, other, at)?,
                    None if is_default(item) => {}
                    None => return Err(at),
                }
            }
            let extra = got
                .iter()
                .find(|(key, item)| !want.contains_key(*key) && !is_default(item));
            match extra.map(|(key, _)| key) {
                Some(key) => Err(format!("{path}.{key}")),
                None => Ok(()),
            }
        }
        (Value::Array(want), Value::Array(got)) if want.len() == got.len() => want
            .iter()
            .zip(got)
            .enumerate()
            .try_for_each(|(i, (item, other))| covers(item, other, format!("{path}[{i}]"))),
        _ if want == got => Ok(()),
        _ => Err(path),
    }
}

fn is_default(value: &Value) -> bool {
    match value {
        Value::Null | Value::Bool(false) => true,
        Value::Object(map) => map.is_empty(),
        Value::Array(list) => list.is_empty(),
        Value::String(text) => text.is_empty(),
        _ => false,
    }
}
