//! The records the World rules read for each kind of write, and the rounds
//! they take: a run's common writes are decided in one round of reads, and
//! each reads only the records its decision checks.

#[allow(dead_code)]
mod memory_world;

use serde_json::{Value, json};
use workflow_sdk_rs_core::protocol::rules::{
    Lookup, RulesAnswer, RulesCall, RulesDecision, RulesNext, RulesStart,
};
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::world::WorldCall;
use workflow_sdk_rs_core::rules::Rules;

use memory_world::MemoryWorld;

const T0: i64 = 1_742_984_105_076;
const RUN: &str = "wrun_01JQ8Z5K3M0000000000000001";

/// What deciding one write read.
struct Reads {
    rounds: usize,
    reads: Vec<String>,
}

#[test]
fn common_writes_take_one_round_of_the_records_they_check() {
    let mut store = MemoryWorld::default();
    let mut table = Vec::new();
    let mut write = |store: &mut MemoryWorld, name: &str, event: Value, in_band: bool| {
        let (decision, reads) = decide(store, event, in_band);
        assert!(decision.error.is_none(), "{name}: {:?}", decision.error);
        store.commit(&decision);
        table.push((name.to_owned(), reads));
    };
    write(
        &mut store,
        "run_created",
        json!({"eventType": "run_created", "specVersion": 11, "data": {
            "workflowName": "order", "deploymentId": "dpl_1", "input": "ZGV2bFsxXQ=="}}),
        false,
    );
    write(
        &mut store,
        "run_started",
        json!({"eventType": "run_started", "specVersion": 11}),
        true,
    );
    write(
        &mut store,
        "step_created",
        json!({"eventType": "step_created", "correlationId": "step_1", "specVersion": 11,
            "data": {"stepName": "charge", "input": "ZGV2bFsxXQ=="}}),
        true,
    );
    write(
        &mut store,
        "step_started",
        json!({"eventType": "step_started", "correlationId": "step_1", "specVersion": 11,
            "data": {"stepName": "charge", "attempt": 1}}),
        true,
    );
    write(
        &mut store,
        "step_completed",
        json!({"eventType": "step_completed", "correlationId": "step_1", "specVersion": 11,
            "data": {"stepName": "charge", "result": "ZGV2bFsyXQ=="}}),
        true,
    );
    write(
        &mut store,
        "step_started (inline)",
        json!({"eventType": "step_started", "correlationId": "step_2", "specVersion": 11,
            "data": {"stepName": "charge", "input": "ZGV2bFsxXQ==", "inline": true}}),
        true,
    );
    write(
        &mut store,
        "step_retrying",
        json!({"eventType": "step_retrying", "correlationId": "step_2", "specVersion": 11,
            "data": {"stepName": "charge", "error": "ZGV2bFsyXQ=="}}),
        true,
    );
    write(
        &mut store,
        "wait_created",
        json!({"eventType": "wait_created", "correlationId": "wait_1", "specVersion": 11,
            "data": {"resumeAt": T0 + 1000}}),
        true,
    );
    write(
        &mut store,
        "wait_completed",
        json!({"eventType": "wait_completed", "correlationId": "wait_1", "specVersion": 11}),
        true,
    );
    write(
        &mut store,
        "hook_created",
        json!({"eventType": "hook_created", "correlationId": "hook_1", "specVersion": 11,
            "data": {"token": "token_1"}}),
        true,
    );
    write(
        &mut store,
        "hook_received",
        json!({"eventType": "hook_received", "correlationId": "hook_1", "specVersion": 11,
            "data": {"token": "token_1", "payload": "ZGV2bFsyXQ=="}}),
        false,
    );
    write(
        &mut store,
        "hook_disposed",
        json!({"eventType": "hook_disposed", "correlationId": "hook_1", "specVersion": 11}),
        true,
    );
    write(
        &mut store,
        "run_completed",
        json!({"eventType": "run_completed", "specVersion": 11, "data": {"output": "ZGV2bFs3XQ=="}}),
        true,
    );

    for (name, reads) in &table {
        eprintln!(
            "{name:24} {} round(s): {}",
            reads.rounds,
            reads.reads.join(", ")
        );
    }
    // A hook_disposed reads its hook's token once it has read the hook.
    let expected: &[(&str, usize, &[&str])] = &[
        ("run_created", 1, &["RunAnyTag"]),
        ("run_started", 1, &["Run", "Events"]),
        ("step_created", 1, &["Run", "Step"]),
        ("step_started", 1, &["Run", "Step"]),
        ("step_completed", 1, &["Run", "Step"]),
        ("step_started (inline)", 1, &["Run", "Step"]),
        ("step_retrying", 1, &["Run", "Step"]),
        ("wait_created", 1, &["Run", "Wait"]),
        ("wait_completed", 1, &["Run", "Wait"]),
        (
            "hook_created",
            1,
            &["Run", "Token", "Disposal", "FindEvent"],
        ),
        ("hook_received", 1, &["Run", "Disposal", "Hook"]),
        ("hook_disposed", 2, &["Run", "Disposal", "Hook", "Token"]),
        ("run_completed", 1, &["Run", "RunLockCalls", "RunHooks"]),
    ];
    assert_eq!(table.len(), expected.len());
    for ((name, reads), (want_name, rounds, want)) in table.iter().zip(expected) {
        assert_eq!(name, want_name);
        assert_eq!(reads.rounds, *rounds, "{name} takes {rounds} round(s)");
        assert_eq!(reads.reads, *want, "{name} reads what it checks");
    }
}

#[test]
fn an_in_band_batch_takes_one_round_of_the_records_its_events_check() {
    let mut store = MemoryWorld::default();
    for event in [
        json!({"eventType": "run_created", "specVersion": 11, "data": {
            "workflowName": "order", "deploymentId": "dpl_1", "input": "ZGV2bFsxXQ=="}}),
        json!({"eventType": "run_started", "specVersion": 11}),
        json!({"eventType": "step_started", "correlationId": "step_1", "specVersion": 11,
            "data": {"stepName": "charge", "input": "ZGV2bFsxXQ==", "inline": true}}),
    ] {
        let in_band = store.runs.contains_key(RUN);
        let (decision, _) = decide(&store, event, in_band);
        store.commit(&decision);
    }
    // An inline step's result, the next step's start and a sleep.
    let call: WorldCall = serde_json::from_value(json!({"method": "events.createBatch", "input": {
    "runId": RUN, "inBand": true, "expectedSeqInBand": store.runs[RUN].seq_in_band,
    "events": [
        {"eventType": "step_completed", "correlationId": "step_1", "specVersion": 11,
            "data": {"stepName": "charge", "result": "ZGV2bFsyXQ=="}},
        {"eventType": "step_started", "correlationId": "step_2", "specVersion": 11,
            "data": {"stepName": "charge", "input": "ZGV2bFsxXQ==", "inline": true}},
        {"eventType": "wait_created", "correlationId": "wait_1", "specVersion": 11,
            "data": {"resumeAt": T0 + 1000}},
    ]}}))
    .unwrap();
    let WorldCall::EventsCreateBatch(input) = call else {
        unreachable!()
    };
    let (decision, reads) = run(&store, RulesCall::EventsCreateBatch(input));
    assert!(decision.error.is_none(), "{:?}", decision.error);
    assert_eq!(reads.rounds, 1);
    assert_eq!(reads.reads, ["Run", "Step", "Step", "Wait"]);
}

/// Decides one write at the run's in-band count, recording its reads.
fn decide(store: &MemoryWorld, event: Value, in_band: bool) -> (RulesDecision, Reads) {
    let options = match store.runs.get(RUN) {
        Some(record) if in_band => json!({"inBand": true, "expectedSeqInBand": record.seq_in_band}),
        _ => json!({}),
    };
    let call: WorldCall = serde_json::from_value(json!({"method": "events.create", "input": {
        "runId": RUN, "event": event, "options": options}}))
    .unwrap();
    let WorldCall::EventsCreate(input) = call else {
        unreachable!()
    };
    run(store, RulesCall::EventsCreate(input))
}

/// Decides a call, recording its reads.
fn run(store: &MemoryWorld, call: RulesCall) -> (RulesDecision, Reads) {
    let mut machine = Rules::start(RulesStart {
        call,
        now: Timestamp(T0),
        limits: store.limits.clone(),
        tag: None,
    });
    let mut reads = Reads {
        rounds: 0,
        reads: Vec::new(),
    };
    loop {
        match machine.next() {
            RulesNext::Read { reads: round } => {
                reads.rounds += 1;
                reads.reads.extend(round.iter().map(read_kind));
                let answers = round.iter().map(|read| store.read(read)).collect();
                machine.send(RulesAnswer { answers }).unwrap();
            }
            RulesNext::Done { .. } => {
                return (machine.into_decision().expect("the machine decided"), reads);
            }
        }
    }
}

fn read_kind(read: &Lookup) -> String {
    let debug = format!("{read:?}");
    debug
        .split([' ', '{', '('])
        .next()
        .unwrap_or_default()
        .to_owned()
}
