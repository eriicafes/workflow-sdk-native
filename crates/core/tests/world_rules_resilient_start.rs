//! A resilient start: a run_started carrying the run's creation data
//! creates the run at the World's clock, as a run_created does, and starts
//! it no earlier than its creation, whenever its writer decided it.

#[allow(dead_code)]
mod memory_world;

use serde_json::json;
use workflow_sdk_rs_core::protocol::rules::{
    RulesAnswer, RulesCall, RulesDecision, RulesNext, RulesStart,
};
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::world::{WorldCall, WorldResult};
use workflow_sdk_rs_core::rules::Rules;

use memory_world::MemoryWorld;

const T0: i64 = 1_742_984_105_076;
const RUN: &str = "wrun_01JQ8Z5K3M0000000000000001";

#[test]
fn an_in_band_run_started_creates_its_run_at_the_worlds_clock() {
    for occurred_at in [T0 - 60_000, T0 + 60_000] {
        let store = MemoryWorld::default();
        let decision = decide(&store, occurred_at);
        assert!(decision.error.is_none(), "{:?}", decision.error);
        let created = &decision.events[0];
        let started = &decision.events[1];
        assert_eq!(
            created.created_at,
            Timestamp(T0),
            "run_created at {occurred_at}"
        );
        assert_eq!(
            started.created_at,
            Timestamp(occurred_at),
            "run_started at {occurred_at}"
        );
        let Some(WorldResult::Event(result)) = &decision.result else {
            panic!("answered {:?}", decision.result);
        };
        let run = result.run.as_ref().expect("the started run");
        assert_eq!(
            run.created_at,
            Timestamp(T0),
            "run created, occurred at {occurred_at}"
        );
        assert_eq!(
            run.started_at,
            Some(Timestamp(occurred_at.max(T0))),
            "run started, occurred at {occurred_at}"
        );
    }
}

/// Decides an in-band run_started carrying the run's creation data, which
/// its writer decided at occurred_at, with the World's clock at T0.
fn decide(store: &MemoryWorld, occurred_at: i64) -> RulesDecision {
    let call: WorldCall = serde_json::from_value(json!({"method": "events.create", "input": {
        "runId": RUN,
        "event": {"eventType": "run_started", "specVersion": 11, "occurredAt": occurred_at,
            "data": {"workflowName": "order", "deploymentId": "dpl_1", "input": "ZGV2bFsxXQ=="}},
        "options": {"inBand": true, "expectedSeqInBand": 1}}}))
    .unwrap();
    let WorldCall::EventsCreate(input) = call else {
        unreachable!()
    };
    let mut machine = Rules::start(RulesStart {
        call: RulesCall::EventsCreate(input),
        now: Timestamp(T0),
        limits: store.limits.clone(),
        tag: None,
    });
    loop {
        match machine.next() {
            RulesNext::Read { reads } => {
                let answers = reads.iter().map(|read| store.read(read)).collect();
                machine.send(RulesAnswer { answers }).unwrap();
            }
            RulesNext::Done { .. } => return machine.into_decision().expect("the machine decided"),
        }
    }
}
