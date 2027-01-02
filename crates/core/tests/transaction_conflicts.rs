//! Conflicts a World reports as it reads: each decides the write again from
//! fresh reads, as one on a commit does.

#[allow(dead_code)]
mod memory_world;

use std::sync::Arc;

use serde_json::json;
use workflow_sdk_rs_core::protocol::event::EventType;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::rules::{Lookup, Match, RulesCall};
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::transactions::{
    CallNext, CallStart, TransactionAnswer, TransactionsOptions,
};
use workflow_sdk_rs_core::protocol::worker::{Action, Answer, DeliveryStart, Feed, Host};
use workflow_sdk_rs_core::protocol::world::{WorldCall, WorldResult};
use workflow_sdk_rs_core::session::{CallSession, Session};

use memory_world::MemoryWorld;

const NOW: Timestamp = Timestamp(1_742_984_105_076);
const RUN: &str = "wrun_01JQ8Z5K3M0000000000000001";
const INPUT: &str = "ZGV2bFsxXQ==";

/// A World that answers every round of reads with a conflict the first time
/// it comes, and its run records without their payloads, which a write's
/// answer then reads after the decision.
#[derive(Default)]
struct Conflicting {
    store: MemoryWorld,
    conflicted: Vec<Vec<Lookup>>,
}

impl Conflicting {
    fn read(&mut self, reads: &[Lookup]) -> TransactionAnswer {
        if !self.conflicted.iter().any(|seen| seen == reads) {
            self.conflicted.push(reads.to_vec());
            return TransactionAnswer::Conflict;
        }
        let record = |read: &Lookup| {
            let mut record = self.store.read(read);
            if let (Lookup::Run { .. }, Match::Run { record }) = (read, &mut record) {
                record.run.input = None;
            }
            record
        };
        TransactionAnswer::Matches {
            matches: reads.iter().map(record).collect(),
        }
    }

    /// Checks that both a read of the rules and one of the answer's payloads
    /// conflicted.
    fn assert_both_stages(&self) {
        let conflicted = |wanted: fn(&Lookup) -> bool| {
            self.conflicted.iter().any(|reads| reads.iter().any(wanted))
        };
        assert!(conflicted(|read| matches!(read, Lookup::Run { .. })));
        assert!(conflicted(|read| matches!(
            read,
            Lookup::RunPayloads { .. }
        )));
    }

    fn count(&self, event_type: EventType) -> usize {
        let events = self.store.events.values();
        events
            .filter(|event| event.kind.event_type() == event_type)
            .count()
    }
}

/// A World with a run that hasn't started.
fn created() -> Conflicting {
    let mut world = Conflicting::default();
    let (result, _) = world.store.session(
        NOW,
        create(
            json!({"eventType": "run_created", "specVersion": 11, "data": {
            "workflowName": "order", "deploymentId": "dpl_1", "input": INPUT}}),
        ),
    );
    result.unwrap();
    world
}

fn create(event: serde_json::Value) -> RulesCall {
    serde_json::from_value(json!({
        "method": "events.create",
        "input": {"runId": RUN, "event": event}
    }))
    .unwrap()
}

fn cancel(world: &Conflicting) -> CallSession {
    CallSession::start(CallStart {
        protocol_version: workflow_sdk_rs_core::PROTOCOL_VERSION,
        call: create(json!({"eventType": "run_cancelled", "specVersion": 11})),
        now: NOW,
        transactions: config(world),
    })
}

fn config(world: &Conflicting) -> TransactionsOptions {
    TransactionsOptions {
        tag: None,
        limits: world.store.limits.clone(),
    }
}

#[test]
fn a_clients_write_is_decided_again_when_a_read_conflicts() {
    let mut world = created();
    let mut session = cancel(&world);
    let result = loop {
        let answer = match session.next() {
            CallNext::Read { lookups } => world.read(&lookups),
            CallNext::Commit { changes } => world.store.commit_store(changes),
            CallNext::Done { result, .. } => break result,
        };
        session.send(answer).unwrap();
    };
    world.assert_both_stages();
    let Ok(WorldResult::Event(result)) = result else {
        panic!("the run is cancelled: {result:?}");
    };
    assert!(result.run.unwrap().input.is_some(), "the run's input");
    assert_eq!(world.count(EventType::RunCancelled), 1);
}

#[test]
fn a_write_whose_reads_keep_conflicting_fails() {
    let mut session = cancel(&created());
    let mut conflicts = 0;
    let result = loop {
        match session.next() {
            CallNext::Done { result, .. } => break result,
            _ => session.send(TransactionAnswer::Conflict).unwrap(),
        }
        conflicts += 1;
    };
    assert_eq!(conflicts, 65);
    let error = result.unwrap_err();
    assert!(error.message.contains("conflicted 64 times"), "{error:?}");
}

#[test]
fn a_deliverys_write_is_decided_again_when_a_read_conflicts() {
    let mut world = created();
    let mut host: Host = serde_json::from_value(json!({
        "registry": {"workflows": ["order"], "steps": []},
        "capabilities": {"inBandFence": true},
        "methods": ["events.createBatch"]
    }))
    .unwrap();
    host.transactions = Some(config(&world));
    let mut start: DeliveryStart = serde_json::from_value(json!({
        "protocolVersion": workflow_sdk_rs_core::PROTOCOL_VERSION,
        "message": {"runId": RUN},
        "meta": {"queueName": "__wkf_workflow_order", "messageId": "msg_1", "attempt": 1,
            "deliveryCount": 1, "createdAt": NOW},
        "now": NOW,
        "entropy": ""
    }))
    .unwrap();
    start.entropy = Payload::from(vec![7; 32]);
    let (mut session, mut turn) = Session::start(Arc::new(host), start);
    while world.count(EventType::RunStarted) == 0 {
        let mut answers = Vec::new();
        for action in turn.actions {
            answers.push(match action {
                Action::WorldCall { id, call, .. } => Answer::WorldResult {
                    id,
                    result: match call {
                        WorldCall::RunsGetEncryptionKey(_) => Ok(WorldResult::EncryptionKey(None)),
                        call => world.store.call(NOW, call),
                    },
                },
                Action::Read { lookups } => Answer::Transaction {
                    answer: world.read(&lookups),
                },
                Action::Commit { changes } => Answer::Transaction {
                    answer: world.store.commit_store(changes),
                },
                Action::Done { outcome, .. } => panic!("the delivery ended: {outcome:?}"),
                _ => continue,
            });
        }
        assert!(!answers.is_empty(), "the delivery waits for nothing");
        turn = session.feed(Feed { now: NOW, answers }).unwrap();
    }
    world.assert_both_stages();
    assert_eq!(world.count(EventType::RunStarted), 1);
}
