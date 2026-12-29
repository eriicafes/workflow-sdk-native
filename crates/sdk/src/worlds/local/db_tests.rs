//! What world-local decides beyond the World vectors: locks, rate limits,
//! forced hook claims, run retention, tags and recovery after a restart.

use std::path::{Path, PathBuf};

use super::{Config, DATABASE_FILE_NAME, Storage};
use crate::worlds::StreamsCreateWriteSessionInput;
use serde_json::{Value, json};
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{WorldCall, WorldError, WorldResult};

const T0: i64 = 1_742_984_105_076;

#[test]
fn a_full_lock_queues_and_a_release_hands_its_slot_on() {
    let dir = data_dir("locks");
    let mut world = open(&dir, None);
    let a = start(&mut world, 1);
    let b = start(&mut world, 2);
    let lock = |run: &str, in_band: u64| {
        create(
            run,
            json!({"eventType": "lock_created", "correlationId": "lock_1", "specVersion": 11,
                   "data": {"key": "db", "concurrency": 1, "leaseTtlMs": 60000}}),
            Some(in_band),
        )
    };
    let held = ok(world.call(Timestamp(T0), lock(&a, 2)));
    assert_eq!(held["event"]["eventType"], "lock_acquired");
    assert_eq!(held["event"]["data"]["fencingToken"], 1);
    let queued = ok(world.call(Timestamp(T0), lock(&b, 2)));
    assert_eq!(queued["event"]["eventType"], "lock_created");
    assert!(queued["event"]["data"]["retryAt"].is_i64());

    let released = ok(world.call(
        Timestamp(T0 + 10),
        create(
            &a,
            json!({"eventType": "lock_released", "correlationId": "lock_1", "specVersion": 11,
                   "data": {"fencingToken": 1}}),
            Some(3),
        ),
    ));
    assert_eq!(released["event"]["data"]["released"], true);
    let handoffs = released["lockHandoffs"].as_array().unwrap();
    assert_eq!(handoffs.len(), 1);
    assert_eq!(handoffs[0]["runId"], b.as_str());
    assert_eq!(handoffs[0]["workflowName"], "order");

    let acquired = ok(world.call(
        Timestamp(T0 + 20),
        create(
            &b,
            json!({"eventType": "lock_acquired", "correlationId": "lock_1", "specVersion": 11,
                   "data": {"createdSlot": 3}}),
            Some(3),
        ),
    ));
    assert_eq!(acquired["event"]["eventType"], "lock_acquired");
    assert_eq!(acquired["event"]["data"]["fencingToken"], 2);
}

#[test]
fn a_run_that_ends_gives_its_locks_back() {
    let dir = data_dir("reclaim");
    let mut world = open(&dir, None);
    let a = start(&mut world, 1);
    let b = start(&mut world, 2);
    for run in [&a, &b] {
        world
            .call(
                Timestamp(T0),
                create(
                    run,
                    json!({"eventType": "lock_created", "correlationId": "lock_1", "specVersion": 11,
                           "data": {"key": "db", "concurrency": 1, "leaseTtlMs": 60000}}),
                    Some(2),
                ),
            )
            .unwrap();
    }
    let completed = ok(world.call(
        Timestamp(T0 + 10),
        create(
            &a,
            json!({"eventType": "run_completed", "specVersion": 11, "data": {"output": "ZGV2bFs3XQ=="}}),
            Some(3),
        ),
    ));
    assert_eq!(completed["lockHandoffs"][0]["runId"], b.as_str());
}

#[test]
fn lock_writes_are_in_band_on_spec_11_runs() {
    let dir = data_dir("lock-in-band");
    let mut world = open(&dir, None);
    let run = start(&mut world, 1);
    let refused = err(world.call(
        Timestamp(T0),
        create(
            &run,
            json!({"eventType": "lock_created", "correlationId": "lock_1", "specVersion": 11,
                   "data": {"key": "db", "concurrency": 1, "leaseTtlMs": 60000}}),
            None,
        ),
    ));
    assert_eq!(
        refused.code,
        workflow_sdk_rs_protocol::world::WorldErrorCode::InvalidArgument
    );
}

#[test]
fn a_batch_writes_its_events_in_one_transaction() {
    let dir = data_dir("batch");
    let mut world = open(&dir, None);
    let run = start(&mut world, 1);
    let step = |id: &str| {
        json!({"eventType": "step_created", "correlationId": id, "specVersion": 11,
               "data": {"stepName": "charge", "input": "ZGV2bFtbMV0sMTAwXQ=="}})
    };
    let batch = |expected: u64| -> WorldCall {
        serde_json::from_value(json!({"method": "events.createBatch", "input": {
            "runId": run, "inBand": true, "expectedSeqInBand": expected,
            "events": [step("step_1"), step("step_1"), step("step_2")]}}))
        .unwrap()
    };
    let written = ok(world.call(Timestamp(T0), batch(2)));
    assert_eq!(written["allocated"], 2);
    let results = written["results"].as_array().unwrap();
    assert_eq!(
        results[0]["ok"]["event"]["eventId"],
        "evnt_00000000000000000000000003"
    );
    assert_eq!(results[1]["err"]["sentinel"], "entity_conflict");
    assert_eq!(
        results[2]["ok"]["event"]["eventId"],
        "evnt_00000000000000000000000004"
    );
    // The run counts both slots, so the next in-band write expects 4.
    let superseded = err(world.call(Timestamp(T0), batch(2)));
    assert_eq!(superseded.sentinel, "in_band_superseded");
    let next = ok(world.call(
        Timestamp(T0),
        create(
            &run,
            json!({"eventType": "wait_created", "correlationId": "wait_1", "specVersion": 11,
                   "data": {"resumeAt": T0 + 1000}}),
            Some(4),
        ),
    ));
    assert_eq!(next["event"]["eventId"], "evnt_00000000000000000000000005");
}

#[test]
fn a_refused_outcome_refuses_the_rest_of_an_in_band_batch() {
    let dir = data_dir("batch_barrier");
    let mut world = open(&dir, None);
    let run = start(&mut world, 1);
    let event = |event_type: &str, id: &str, data: Value| json!({"eventType": event_type, "correlationId": id, "specVersion": 11, "data": data});
    let batch = |in_band: bool, events: Vec<Value>| -> WorldCall {
        let mut input = json!({"runId": run, "inBand": in_band, "events": events});
        if in_band {
            input["expectedSeqInBand"] = json!(2);
        }
        serde_json::from_value(json!({"method": "events.createBatch", "input": input})).unwrap()
    };
    let completed = |id: &str| event("step_completed", id, json!({"result": "ZGV2bFsxXQ=="}));
    let created = |id: &str| {
        event(
            "step_created",
            id,
            json!({"stepName": "charge", "input": "ZGV2bFtbMV0sMTAwXQ=="}),
        )
    };

    // Out of band, a refused event refuses only the later events of its
    // correlation ID.
    let written = ok(world.call(
        Timestamp(T0),
        batch(
            false,
            vec![completed("step_1"), completed("step_1"), created("step_2")],
        ),
    ));
    let results = written["results"].as_array().unwrap();
    assert!(results[0]["err"].is_object());
    assert_eq!(results[1]["err"]["sentinel"], "batch-earlier-item-failed");
    assert!(results[2]["ok"].is_object());

    // In band, a refused outcome refuses every later event.
    let written = ok(world.call(
        Timestamp(T0),
        batch(true, vec![completed("step_3"), created("step_4")]),
    ));
    let results = written["results"].as_array().unwrap();
    assert!(results[0]["err"].is_object());
    assert_eq!(
        results[1]["err"]["sentinel"],
        "batch-earlier-position-failed"
    );
    assert_eq!(written["allocated"], 0);
}

#[test]
fn a_rate_limit_reserves_slots_a_period_apart() {
    let dir = data_dir("rates");
    let mut world = open(&dir, None);
    let a = start(&mut world, 1);
    let b = start(&mut world, 2);
    let rate = |run: &str| {
        create(
            run,
            json!({"eventType": "rate_created", "correlationId": "rate_1", "specVersion": 11,
                   "data": {"key": "api", "limit": 1, "periodMs": 1000, "expiresAt": T0 + 60_000}}),
            Some(2),
        )
    };
    let now = ok(world.call(Timestamp(T0), rate(&a)));
    assert_eq!(now["event"]["eventType"], "rate_acquired");
    let later = ok(world.call(Timestamp(T0), rate(&b)));
    assert_eq!(later["event"]["eventType"], "rate_created");
    assert_eq!(later["event"]["data"]["acquireAt"], T0 + 1000);

    let early = err(world.call(
        Timestamp(T0 + 500),
        create(
            &b,
            json!({"eventType": "rate_acquired", "correlationId": "rate_1", "specVersion": 11,
                   "data": {"createdSlot": 3}}),
            Some(3),
        ),
    ));
    assert_eq!(
        early.code,
        workflow_sdk_rs_protocol::world::WorldErrorCode::TooEarly
    );
    let acquired = ok(world.call(
        Timestamp(T0 + 1000),
        create(
            &b,
            json!({"eventType": "rate_acquired", "correlationId": "rate_1", "specVersion": 11,
                   "data": {"createdSlot": 3}}),
            Some(3),
        ),
    ));
    assert_eq!(acquired["event"]["data"]["acquireAt"], T0 + 1000);
}

#[test]
fn a_forced_hook_takes_the_token_from_its_holder() {
    let dir = data_dir("force");
    let mut world = open(&dir, None);
    let a = start(&mut world, 1);
    let b = start(&mut world, 2);
    let hook = |run: &str, hook_id: &str, force: bool| {
        create(
            run,
            json!({"eventType": "hook_created", "correlationId": hook_id, "specVersion": 11,
                   "data": {"token": "tok_1", "force": force}}),
            Some(2),
        )
    };
    world
        .call(Timestamp(T0), hook(&a, "hook_a", false))
        .unwrap();
    let claimed = ok(world.call(Timestamp(T0 + 5), hook(&b, "hook_b", true)));
    assert_eq!(claimed["hook"]["claimedFrom"]["runId"], a.as_str());
    assert_eq!(claimed["hook"]["claimedFrom"]["hookId"], "hook_a");

    let log = ok(world.call(
        Timestamp(T0 + 5),
        serde_json::from_value(json!({"method": "events.list", "input": {"runId": a}})).unwrap(),
    ));
    let last = log["data"].as_array().unwrap().last().unwrap().clone();
    assert_eq!(last["eventType"], "hook_disposed");
    assert_eq!(last["data"]["forceClaimedBy"]["runId"], b.as_str());

    // A resume of the disposed hook is sent to the token's new holder.
    let redirected = err(world.call(
        Timestamp(T0 + 6),
        create(
            &a,
            json!({"eventType": "hook_received", "correlationId": "hook_a", "specVersion": 11,
                   "data": {"token": "tok_1", "payload": "ZGV2bFszXQ=="}}),
            None,
        ),
    ));
    assert_eq!(redirected.sentinel, "hook_force_claimed");
    assert_eq!(redirected.token.as_deref(), Some("tok_1"));
    assert_eq!(redirected.conflicting_run_id, Some(b.clone().into()));
    assert_eq!(
        redirected.claimed_by_hook_id,
        Some(Box::new("hook_b".into()))
    );

    // One without the token is redirected by the token the log names.
    let redirected = err(world.call(
        Timestamp(T0 + 6),
        create(
            &a,
            json!({"eventType": "hook_received", "correlationId": "hook_a", "specVersion": 11,
                   "data": {"payload": "ZGV2bFszXQ=="}}),
            None,
        ),
    ));
    assert_eq!(redirected.token.as_deref(), Some("tok_1"));
    assert_eq!(
        redirected.claimed_by_hook_id,
        Some(Box::new("hook_b".into()))
    );

    let holder = world.hook_by_token("tok_1").unwrap().unwrap();
    assert_eq!(holder.hook_id.0, "hook_b");
    assert_eq!(holder.resume_context.workflow_name, "order");
}

#[test]
fn a_run_retained_for_zero_loses_its_data_when_it_ends() {
    let dir = data_dir("retention");
    let mut world = open(&dir, None);
    let run = start(&mut world, 1);
    world
        .call(
            Timestamp(T0),
            create(
                &run,
                json!({"eventType": "attr_set", "specVersion": 11, "data": {
                    "changes": [{"key": "$retention", "value": "0"}],
                    "writer": {"type": "workflow"}, "allowReservedAttributes": true}}),
                Some(2),
            ),
        )
        .unwrap();
    let completed = ok(world.call(
        Timestamp(T0 + 10),
        create(
            &run,
            json!({"eventType": "run_completed", "specVersion": 11, "data": {"output": "ZGV2bFs3XQ=="}}),
            Some(3),
        ),
    ));
    assert!(completed["run"]["expiredAt"].is_i64(), "{completed}");
    assert!(completed["run"].get("output").is_none_or(Value::is_null));
    world
        .call(
            Timestamp(T0 + 20),
            serde_json::from_value(json!({"method": "streams.writeMulti", "input": {
                "runId": run, "name": format!("{run}-out"), "chunks": ["YQ=="]}}))
            .unwrap(),
        )
        .unwrap();
    let db = rusqlite::Connection::open(dir.join(DATABASE_FILE_NAME)).unwrap();
    // The purge saved what the run wrote, its 13 bytes of input and 7 of
    // output, as world-local's usage reads it.
    let saved: (i64, i64, i64, i64) = db
        .query_row(
            "SELECT run_bytes, step_bytes, hook_bytes, stream_bytes FROM run_usage_purged WHERE run_id = ?",
            [&run],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(saved, (20, 0, 0, 0));
    let eof: bool = db
        .query_row(
            "SELECT eof FROM stream_chunks WHERE run_id = ?",
            [&run],
            |row| row.get(0),
        )
        .unwrap();
    assert!(eof);
}

#[test]
fn delete_data_many_deletes_each_finished_runs_data() {
    let dir = data_dir("delete-data");
    let mut world = open(&dir, None);
    let running = start(&mut world, 1);
    let ended = start(&mut world, 2);
    ok(world.call(
        Timestamp(T0 + 10),
        create(
            &ended,
            json!({"eventType": "run_completed", "specVersion": 11, "data": {"output": "ZGV2bFs3XQ=="}}),
            Some(2),
        ),
    ));
    let writer = StreamsCreateWriteSessionInput {
        run_id: RunId(ended.clone()),
        name: "out".into(),
        writer_id: "wrtr_1".into(),
    };
    let chunks = [b"a".to_vec().into()];
    let write = |world: &mut Storage| {
        world
            .write_dedupe(Timestamp(T0), &writer, 0, &chunks)
            .unwrap()
    };
    assert!(!write(&mut world));
    assert!(write(&mut world));
    let delete = |world: &mut Storage, at: i64| {
        let call = serde_json::from_value(json!({"method": "runs.deleteDataMany", "input": {
            "runIds": [running, ended, "wrun_a/b"]}}))
        .unwrap();
        serde_json::to_value(world.client_call(Timestamp(at), call).unwrap()).unwrap()
    };
    let first = delete(&mut world, T0 + 20);
    assert_eq!(
        first["deletedData"],
        json!({
            "summary": {"requested": 3, "deleted": 1, "alreadyDeleted": 0, "skipped": 1,
                "notCreated": 0, "notFound": 1, "failed": 0},
            "results": [
                {"runId": running, "outcome": "skipped", "reason": "run_not_terminal",
                    "status": "running"},
                {"runId": ended, "outcome": "deleted"},
                {"runId": "wrun_a/b", "outcome": "not_found"}
            ]
        })
    );
    let run = ok(world.call(
        Timestamp(T0 + 30),
        serde_json::from_value(json!({"method": "runs.get", "input": {"runId": ended}})).unwrap(),
    ));
    assert_eq!(run["expiredAt"], json!(T0 + 20));
    assert!(run.get("output").is_none_or(Value::is_null), "{run}");
    let db = rusqlite::Connection::open(dir.join(DATABASE_FILE_NAME)).unwrap();
    let saved: i64 = db
        .query_row(
            "SELECT run_bytes FROM run_usage_purged WHERE run_id = ?",
            [&ended],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(saved, 20);
    let writers: i64 = db
        .query_row("SELECT count(*) FROM stream_writers", [], |row| row.get(0))
        .unwrap();
    assert_eq!(writers, 0);
    assert!(
        !write(&mut world),
        "a deleted run's stream drops its writes"
    );

    let again = delete(&mut world, T0 + 40);
    assert_eq!(
        again["deletedData"]["results"][1],
        json!({"runId": ended, "outcome": "already_deleted"})
    );
    let run = ok(world.call(
        Timestamp(T0 + 50),
        serde_json::from_value(json!({"method": "runs.get", "input": {"runId": ended}})).unwrap(),
    ));
    assert_eq!(run["expiredAt"], json!(T0 + 20));
}

#[test]
fn tagged_worlds_keep_to_their_runs() {
    let dir = data_dir("tags");
    let mut tagged = open(&dir, Some("test"));
    let run = start(&mut tagged, 1);
    let mut untagged = open(&dir, None);
    let missing = err(untagged.call(
        Timestamp(T0),
        serde_json::from_value(json!({"method": "runs.get", "input": {"runId": run}})).unwrap(),
    ));
    assert_eq!(missing.sentinel, "run_not_found");
    assert!(untagged.recovery(Timestamp(T0)).unwrap().is_empty());
    let recovered = open(&dir, Some("test")).recovery(Timestamp(T0)).unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(recovered[0].message.invoke().unwrap().run_id.0, run);
}

#[test]
fn reopening_wakes_runs_and_their_open_waits() {
    let dir = data_dir("recovery");
    let mut world = open(&dir, None);
    let run = start(&mut world, 1);
    world
        .call(
            Timestamp(T0),
            create(
                &run,
                json!({"eventType": "step_started", "correlationId": "step_1", "specVersion": 11,
                       "data": {"stepName": "charge", "attempt": 1, "inline": true, "input": "ZGV2bFtbN11d"}}),
                Some(2),
            ),
        )
        .unwrap();
    world
        .call(
            Timestamp(T0),
            create(
                &run,
                json!({"eventType": "wait_created", "correlationId": "wait_1", "specVersion": 11,
                       "data": {"resumeAt": T0 + 5_000}}),
                Some(3),
            ),
        )
        .unwrap();
    drop(world);

    let mut world = open_at(&dir, None, T0 + 1_000);
    let messages = world.recovery(Timestamp(T0 + 1_000)).unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0].queue_name, "__wkf_workflow_order");
    assert!(messages[0].message.invoke().unwrap().recovery);
    assert_eq!(messages[1].opts.delay_seconds, Some(4.0));
    assert_eq!(
        messages[1].opts.idempotency_key,
        format!("recovery-wait:{run}:{run}-wait_1:{}", T0 + 5_000)
    );
    // A single-orchestrator run's inline start carries no owner: its
    // recovered orchestrator starts the step again itself.
    let log = ok(world.call(
        Timestamp(T0 + 1_000),
        serde_json::from_value(json!({"method": "events.list", "input": {"runId": run}})).unwrap(),
    ));
    let last = log["data"].as_array().unwrap().last().unwrap().clone();
    assert_eq!(last["eventType"], "wait_created");
}

#[test]
fn reopening_releases_steps_an_earlier_process_owned() {
    let dir = data_dir("owned");
    let config = |now| {
        Storage::open(
            &Config {
                spec_version: Some(8),
                data_dir: Some(dir.clone()),
                ..Config::default()
            },
            Timestamp(now),
        )
        .unwrap()
    };
    let mut world = config(T0);
    let run = start(&mut world, 1);
    for event in [
        (json!({"eventType": "step_created", "correlationId": "step_1", "specVersion": 8,
                "data": {"stepName": "charge", "input": "ZGV2bFtbN11d"}})),
        (json!({"eventType": "step_started", "correlationId": "step_1", "specVersion": 8,
                "data": {"attempt": 1}})),
    ] {
        world
            .call(Timestamp(T0), create(&run, event, None))
            .unwrap();
    }
    drop(world);
    // The Workflow SDK stamps a spec 8 inline start with its queue
    // message; the protocol's events don't carry the stamp.
    let db = rusqlite::Connection::open(dir.join(DATABASE_FILE_NAME)).unwrap();
    db.execute(
        "UPDATE events SET doc = json_set(doc, '$.eventData.ownerMessageId', 'msg_1')
         WHERE run_id = ? AND event_type = 'step_started' AND correlation_id = 'step_1'",
        [&run],
    )
    .unwrap();
    drop(db);

    let mut world = config(T0 + 1_000);
    world.recovery(Timestamp(T0 + 1_000)).unwrap();
    let log = ok(world.call(
        Timestamp(T0 + 1_000),
        serde_json::from_value(json!({"method": "events.list", "input": {"runId": run}})).unwrap(),
    ));
    let last = log["data"].as_array().unwrap().last().unwrap().clone();
    assert_eq!(last["eventType"], "step_retrying");
    assert_eq!(last["correlationId"], "step_1");
    assert_eq!(last["data"]["stepName"], "charge");

    // Released once: a second restart leaves it queue-owned.
    let mut world = config(T0 + 2_000);
    world.recovery(Timestamp(T0 + 2_000)).unwrap();
    let log = ok(world.call(
        Timestamp(T0 + 2_000),
        serde_json::from_value(json!({"method": "events.list", "input": {"runId": run}})).unwrap(),
    ));
    assert_eq!(log["data"].as_array().unwrap().len(), 5);
}

#[test]
fn a_database_from_a_newer_release_is_refused() {
    let dir = data_dir("newer");
    drop(open(&dir, None));
    let db = rusqlite::Connection::open(dir.join(DATABASE_FILE_NAME)).unwrap();
    db.execute_batch("PRAGMA user_version = 999").unwrap();
    drop(db);
    let refused = Storage::open(
        &Config {
            data_dir: Some(dir),
            ..Config::default()
        },
        Timestamp(T0),
    )
    .err()
    .unwrap();
    assert!(refused.to_string().contains("newer than"), "{refused}");
}

/// The Local World serves no `events.createBatch`: its capabilities make the
/// core write one event at a time.
#[test]
fn steps_scheduled_together_are_written_one_at_a_time() {
    use workflow_sdk_rs_core::session::Session;
    use workflow_sdk_rs_protocol::event::EventType;
    use workflow_sdk_rs_protocol::queue::QueueResult;
    use workflow_sdk_rs_protocol::worker::{
        Action, Answer, Command, DeliveryOutcome, DeliveryStart, Feed, Host, ReplayResult,
    };
    use workflow_sdk_rs_protocol::world::{
        EventsCreateInput, EventsListInput, RunsGetEncryptionKeyInput,
    };

    let dir = data_dir("core");
    let mut world = open(&dir, None);
    let mut host: Host = serde_json::from_value(serde_json::json!({
        "registry": { "workflows": ["order"], "steps": [{ "name": "charge" }] }
    }))
    .unwrap();
    let start: DeliveryStart = serde_json::from_value(serde_json::json!({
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
        "limits": { "maxInlineSteps": 0 }
    }))
    .unwrap();
    host.capabilities = Some(world.capabilities().into());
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

    let (mut session, turn) = Session::start(std::sync::Arc::new(host), start);
    let mut actions: std::collections::VecDeque<Action> = turn.actions.into();
    let mut writes = Vec::new();
    let outcome = loop {
        let Some(action) = actions.pop_front() else {
            panic!("the session asked for nothing");
        };
        let answer = match action {
            Action::WorldCall { id, call, .. } => {
                let result = match call {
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
                            panic!("the core sent events.createBatch to the Local World");
                        }
                        if let WorldCall::EventsCreate(input) = &call {
                            writes.push(input.event.kind.event_type());
                        }
                        world.call(now, call)
                    }
                };
                Answer::WorldResult { id, result }
            }
            Action::Replay { .. } => {
                for _ in 0..2 {
                    let step = serde_json::json!({ "type": "step", "stepName": "charge", "input": "ZGV2bFtbN11d" });
                    let command: Command = serde_json::from_value(step).unwrap();
                    session.command(command).unwrap();
                }
                Answer::Replayed {
                    result: ReplayResult::Suspended {
                        observed_hooks: None,
                    },
                }
            }
            // The World answers a read before its deadline.
            Action::Timer { .. } => continue,
            Action::Done { outcome, .. } => break outcome,
            other => panic!("unexpected {other:?}"),
        };
        let turn = session
            .feed(Feed {
                now,
                answers: vec![answer],
            })
            .unwrap();
        actions.extend(turn.actions);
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

/// Creates and starts a run, `wrun_` and a ULID of `T0` ending in `n`.
fn start(world: &mut Storage, n: u8) -> String {
    let run = format!("wrun_{}{:0>16}", ulid_time(T0), n);
    world
        .call(
            Timestamp(T0),
            create(
                &run,
                json!({"eventType": "run_created", "specVersion": 11, "data": {
                    "workflowName": "order", "deploymentId": "dpl_1",
                    "input": "ZGV2bFtbMV0sMTAwXQ=="}}),
                None,
            ),
        )
        .unwrap();
    world
        .call(
            Timestamp(T0),
            create(
                &run,
                json!({"eventType": "run_started", "specVersion": 11, "data": null}),
                Some(1),
            ),
        )
        .unwrap();
    run
}

fn create(run: &str, event: Value, in_band: Option<u64>) -> WorldCall {
    let options = match in_band {
        Some(count) => json!({"inBand": true, "expectedSeqInBand": count}),
        None => json!({}),
    };
    serde_json::from_value(json!({"method": "events.create", "input": {
        "runId": run, "event": event, "options": options}}))
    .unwrap()
}

fn ok(result: Result<WorldResult, WorldError>) -> Value {
    let value = serde_json::to_value(result.unwrap()).unwrap();
    let Value::Object(mut fields) = value else {
        panic!("{value}");
    };
    // A result is `{ "<kind>": ... }`.
    fields.values_mut().next().unwrap().take()
}

fn err(result: Result<WorldResult, WorldError>) -> WorldError {
    match result {
        Ok(result) => panic!("expected a refusal, got {result:?}"),
        Err(error) => error,
    }
}

fn open(dir: &Path, tag: Option<&str>) -> Storage {
    open_at(dir, tag, T0)
}

fn open_at(dir: &Path, tag: Option<&str>, now: i64) -> Storage {
    let config = Config {
        tag: tag.map(Into::into),
        data_dir: Some(dir.to_owned()),
        ..Config::default()
    };
    Storage::open(&config, Timestamp(now)).unwrap()
}

fn data_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("world-local-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// The first ten characters of a ULID of the time `millis`.
fn ulid_time(mut millis: i64) -> String {
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let mut out = [b'0'; 10];
    for slot in out.iter_mut().rev() {
        *slot = ALPHABET[(millis % 32) as usize];
        millis /= 32;
    }
    String::from_utf8(out.to_vec()).unwrap()
}
