//! The core driven against world-sim, which serves no `events.createBatch`:
//! the World's own capabilities make the core write one event at a time.

use workflow_native_core::delivery::Delivery;
use workflow_native_protocol::event::EventType;
use workflow_native_protocol::queue::QueueResult;
use workflow_native_protocol::worker::{
    Command, DeliveryOutcome, DeliveryStart, HostInput, HostMessage, Next, WorkflowYield,
};
use workflow_native_protocol::world::RunsGetEncryptionKeyInput;
use workflow_native_protocol::world::{EventsCreateInput, EventsListInput, WorldCall, WorldResult};
use workflow_native_world_sim::SimWorld;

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
