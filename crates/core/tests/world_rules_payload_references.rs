//! A World may send the World rules payload references in place of its
//! payloads: the rules put each reference wherever its payload belongs, in
//! the events they append, the records they write and the result.

#[allow(dead_code)]
mod rules_store;

use serde_json::{Value, json};
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::rules::{RulesCall, RulesDecision};
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_core::protocol::world::WorldCall;

use rules_store::Store;

const T0: i64 = 1_742_984_105_076;
const RUN: &str = "wrun_01JQ8Z5K3M0000000000000001";

#[test]
fn references_move_where_their_payloads_belong() {
    // Spec 8 moves a lazy step_started's input to a step_created it
    // appends before it; later specs keep it on the step_started.
    for (spec, carrier) in [(8, "step_created"), (11, "step_started")] {
        let reference = |index| json!(base64(Payload::reference(index).as_bytes()));
        let mut store = Store::default();

        let created = decide(
            &store,
            json!({"eventType": "run_created", "specVersion": spec, "data": {
                "workflowName": "order", "deploymentId": "dpl_1", "input": reference(0)}}),
        );
        assert!(created.error.is_none(), "{:?}", created.error);
        // The event, the run and the result hold the run's input.
        assert_eq!(references(&created), [0, 0, 0, 0]);
        store.commit(&created);
        store.commit(&decide(
            &store,
            json!({"eventType": "run_started", "specVersion": spec}),
        ));

        // A step's first step_started creates its step with its input.
        let started = decide(
            &store,
            json!({"eventType": "step_started", "correlationId": "step_1", "specVersion": spec,
                "data": {"stepName": "charge", "input": reference(1), "inline": spec >= 11}}),
        );
        assert!(started.error.is_none(), "spec {spec}: {:?}", started.error);
        let events = serde_json::to_value(&started.events).unwrap();
        let carried: Vec<_> = events
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["data"]["input"] == reference(1))
            .map(|event| event["eventType"].clone())
            .collect();
        assert_eq!(carried, [json!(carrier)], "spec {spec}: {events}");
        let writes = serde_json::to_value(&started.writes).unwrap();
        assert!(
            writes
                .as_array()
                .unwrap()
                .iter()
                .any(|write| write["step"]["input"] == reference(1)),
            "spec {spec}: {writes}"
        );
        store.commit(&started);

        let completed = decide(
            &store,
            json!({"eventType": "step_completed", "correlationId": "step_1", "specVersion": spec,
                "data": {"stepName": "charge", "result": reference(2)}}),
        );
        assert!(
            completed.error.is_none(),
            "spec {spec}: {:?}",
            completed.error
        );
        // The decision also holds the records it read, with their own
        // references.
        let found = references(&completed);
        assert!(found.contains(&2), "spec {spec}: {found:?}");
        assert!(
            found.iter().all(|index| *index <= 2),
            "spec {spec}: {found:?}"
        );
    }
}

/// Decides one write, in band once the run exists.
fn decide(store: &Store, event: Value) -> RulesDecision {
    let mut input = json!({"runId": RUN, "event": event});
    if let Some(record) = store.runs.get(RUN) {
        input["options"] = json!({"inBand": true, "expectedSeqInBand": record.seq_in_band});
    }
    let call: WorldCall =
        serde_json::from_value(json!({"method": "events.create", "input": input})).unwrap();
    let WorldCall::EventsCreate(input) = call else {
        unreachable!()
    };
    store.decide_only(Timestamp(T0), RulesCall::EventsCreate(input))
}

/// The indexes of the references a decision holds, in the order its JSON
/// holds them.
fn references(decision: &RulesDecision) -> Vec<u32> {
    fn walk(value: &Value, found: &mut Vec<u32>) {
        match value {
            Value::String(text) => {
                if let Some(index) =
                    unbase64(text).and_then(|bytes| Payload::from(bytes).reference_index())
                {
                    found.push(index);
                }
            }
            Value::Array(items) => items.iter().for_each(|item| walk(item, found)),
            Value::Object(fields) => fields.values().for_each(|item| walk(item, found)),
            _ => {}
        }
    }
    let mut found = Vec::new();
    walk(&serde_json::to_value(decision).unwrap(), &mut found);
    found
}

fn base64(bytes: &[u8]) -> String {
    serde_json::from_value(serde_json::to_value(Payload::from(bytes.to_vec())).unwrap()).unwrap()
}

fn unbase64(text: &str) -> Option<Vec<u8>> {
    serde_json::from_value::<Payload>(json!(text))
        .ok()
        .map(|payload| payload.as_bytes().to_vec())
}
