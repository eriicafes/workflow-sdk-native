//! The tests' reference World: it answers the World vectors in
//! `spec/vectors/world` and `spec/vectors/world-client` as the Workflow
//! SDK's world-sim does, and the core, driven against it, writes one event
//! at a time, since it serves no `events.createBatch`.

mod sim_world;

use std::fs;

use serde::Deserialize;
use serde_json::Value;
use sim_world::SimWorld;
use workflow_native_core::delivery::Delivery;
use workflow_native_protocol::client::ClientCall;
use workflow_native_protocol::event::EventType;
use workflow_native_protocol::queue::QueueResult;
use workflow_native_protocol::time::Timestamp;
use workflow_native_protocol::worker::{
    Command, DeliveryOutcome, DeliveryStart, HostInput, HostMessage, Next, WorkflowYield,
};
use workflow_native_protocol::world::RunsGetEncryptionKeyInput;
use workflow_native_protocol::world::{EventsCreateInput, EventsListInput, WorldCall, WorldResult};

#[derive(Deserialize)]
struct Vector {
    name: String,
    script: Vec<Entry>,
}

#[derive(Deserialize)]
struct Entry {
    now: Timestamp,
    call: Option<WorldCall>,
    client: Option<ClientCall>,
    result: Value,
}

#[test]
fn world_vectors() {
    play(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/world"
    ));
}

#[test]
fn world_client_vectors() {
    play(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/world-client"
    ));
}

#[test]
fn steps_scheduled_together_are_written_one_at_a_time() {
    let mut world = SimWorld::new();
    let mut start: DeliveryStart = serde_json::from_value(serde_json::json!({
        "protocolVersion": 0,
        "message": { "runId": "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX" },
        "meta": {
            "queueName": "__wkf_workflow_order",
            "messageId": "msg_1",
            "attempt": 1,
            "deliveryCount": 1,
            "createdAt": 1742984105076u64
        },
        "now": 1742984115076u64,
        "entropy": "BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=",
        "registry": { "workflows": ["order"], "steps": [{ "name": "charge" }] },
        "limits": { "maxInlineSteps": 0 }
    }))
    .unwrap();
    start.capabilities = world.capabilities();
    let run_id = start.invoke().unwrap().run_id.clone();
    let now = start.now;
    let created: EventsCreateInput = serde_json::from_value(serde_json::json!({
        "runId": run_id,
        "event": {
            "eventType": "run_created",
            "specVersion": 9,
            "data": {"workflowName": "order", "input": "ZGV2bFtbMV0sMTAwXQ=="},
        },
    }))
    .unwrap();
    world
        .call(now, WorldCall::EventsCreate(Box::new(created)))
        .unwrap();

    let mut delivery = Delivery::start(start);
    let mut writes = Vec::new();
    let outcome = loop {
        match delivery.next() {
            Next::Effects { effects } => {
                for effect in effects {
                    let result = match effect.call {
                        WorldCall::RunsGetEncryptionKey(RunsGetEncryptionKeyInput { .. }) => {
                            Ok(WorldResult::EncryptionKey(None))
                        }
                        WorldCall::QueueBatch(batch) => Ok(WorldResult::QueuedBatch(
                            batch
                                .items
                                .iter()
                                .map(|_| Ok(QueueResult::default()))
                                .collect(),
                        )),
                        call => {
                            if let WorldCall::EventsCreateBatch(_) = call {
                                panic!("the core sent events.createBatch to world-sim");
                            }
                            if let WorldCall::EventsCreate(input) = &call {
                                writes.push(input.event.kind.event_type());
                            }
                            world.call(now, call)
                        }
                    };
                    let input = HostInput::EffectCompleted {
                        id: effect.id,
                        result,
                    };
                    delivery.send(HostMessage { now, input }).unwrap();
                }
            }
            Next::Activate(_) => {
                for _ in 0..2 {
                    let schedule = serde_json::json!({ "type": "scheduleStep", "name": "charge", "input": "W1s3XV0=" });
                    let command: Command = serde_json::from_value(schedule).unwrap();
                    delivery.command(command).unwrap();
                }
                let input = HostInput::Yield {
                    result: WorkflowYield::Blocked,
                };
                delivery.send(HostMessage { now, input }).unwrap();
            }
            Next::Done { outcome, .. } => break outcome,
            other => panic!("unexpected {other:?}"),
        }
    };

    assert_eq!(outcome, DeliveryOutcome::Ack);
    assert_eq!(
        writes,
        [
            EventType::RunStarted,
            EventType::StepCreated,
            EventType::StepCreated
        ]
    );
    let list = EventsListInput {
        run_id,
        ..Default::default()
    };
    let Ok(WorldResult::Events(page)) = world.call(now, WorldCall::EventsList(list)) else {
        panic!("events.list failed");
    };
    let types: Vec<_> = page
        .data
        .iter()
        .map(|event| event.kind.event_type())
        .collect();
    assert_eq!(
        types,
        [
            EventType::RunCreated,
            EventType::RunStarted,
            EventType::StepCreated,
            EventType::StepCreated
        ]
    );
}

// Plays every vector of a directory against a new world-sim each.
fn play(dir: &str) {
    let mut failures = Vec::new();
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        let mut world = SimWorld::new();
        for (i, entry) in vector.script.into_iter().enumerate() {
            let answer = match (entry.call, entry.client) {
                (Some(call), None) => match world.call(entry.now, call) {
                    Ok(result) => serde_json::json!({ "ok": result }),
                    Err(error) => serde_json::json!({ "err": error }),
                },
                (None, Some(call)) => match world.client_call(call) {
                    Ok(result) => serde_json::json!({ "ok": result }),
                    Err(error) => serde_json::json!({ "err": error }),
                },
                _ => panic!("{} [{i}]: an entry makes one call", vector.name),
            };
            if let Err(path) = covers(&entry.result, &answer, String::new()) {
                failures.push(format!(
                    "{} [{i}]: {path} differs\nwant: {}\ngot:  {}",
                    vector.name, entry.result, answer
                ));
                break;
            }
        }
        count += 1;
    }
    assert!(count > 0);
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

// Reports where `got` differs from `want`, other than in fields one of them
// leaves out and the other holds at its default.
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
