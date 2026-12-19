//! Wire shapes: events serialize as the Workflow SDK stores them, and every
//! message round-trips through JSON and CBOR.

use std::fmt::Debug;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;
use workflow_native_protocol::entities::{AttributeChange, StartHook};
use workflow_native_protocol::event::{
    Event, EventKind, HookCreatedData, LockAcquiredData, LockCreatedData, LockFailedData,
    LockReleasedData, RateAcquiredData, RateCreatedData, RateFailedData, RunCreatedData,
    StepCreatedData, StepResultData, StepTelemetry,
};
use workflow_native_protocol::ids::{EventId, HookId, RunId, StepId, WaitId};
use workflow_native_protocol::payload::{EncodedValue, Payload};
use workflow_native_protocol::queue::{
    HookResumeInput, QueueMessage, RunDispatchContext, RunInput, StepDispatchInput,
};
use workflow_native_protocol::time::{Millis, Timestamp};
use workflow_native_protocol::worker::{
    Activation, Command, CommandReply, DeliveryOutcome, DeliveryStart, HostInput, HostMessage,
    InlinePolicy, Job, Next, ParentNotice, RegisteredStep, Registry, RunInfo, StepCommand,
    StepCompletion, StepOutcome, WorkflowYield,
};
use workflow_native_protocol::world::{
    EventPage, EventResult, EventsCreateInput, EventsCreateOptions, LockHandoff, LockTickRef,
    WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use workflow_native_protocol::{PROTOCOL_VERSION, SPEC_VERSION};

fn round_trip<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: &T) {
    let text = serde_json::to_string(value).unwrap();
    let from_json: T = serde_json::from_str(&text).unwrap();
    assert_eq!(&from_json, value, "JSON: {text}");

    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).unwrap();
    let from_cbor: T = ciborium::from_reader(bytes.as_slice()).unwrap();
    assert_eq!(&from_cbor, value, "CBOR");
}

fn step_created_event() -> Event {
    Event {
        run_id: RunId::from("wrun_01JAAAAAAAAAAAAAAAAAAAAAAA"),
        event_id: EventId::for_slot(2),
        kind: EventKind::StepCreated(StepCreatedData {
            step_name: "sendEmail".into(),
            input: Payload(b"devl[1]".to_vec()),
            ..Default::default()
        }),
        correlation_id: "step_01JAAAAAAAAAAAAAAAAAAAAAAA".into(),
        created_at: Timestamp(1_760_000_000_000),
        occurred_at: None,
        resume_id: None,
        spec_version: SPEC_VERSION,
        consumed_through: None,
    }
}

#[test]
fn events_carry_their_type_and_data_side_by_side() {
    let value = serde_json::to_value(step_created_event()).unwrap();
    assert_eq!(
        value,
        json!({
            "runId": "wrun_01JAAAAAAAAAAAAAAAAAAAAAAA",
            "eventId": "evnt_00000000000000000000000002",
            "eventType": "step_created",
            "data": {"stepName": "sendEmail", "input": "ZGV2bFsxXQ==", "inline": false},
            "correlationId": "step_01JAAAAAAAAAAAAAAAAAAAAAAA",
            "createdAt": 1_760_000_000_000_i64,
            "specVersion": 9,
        })
    );
}

#[test]
fn payloads_are_byte_strings_in_cbor() {
    let mut bytes = Vec::new();
    ciborium::into_writer(&Payload(vec![1, 2, 3]), &mut bytes).unwrap();
    // Major type 2, a byte string, of length 3.
    assert_eq!(bytes, [0x43, 1, 2, 3]);
}

#[test]
fn events_without_data_read_as_their_type() {
    let started: Event = serde_json::from_value(json!({
        "runId": "wrun_01J",
        "eventId": "evnt_00000000000000000000000002",
        "eventType": "run_started",
        "createdAt": 0,
        "specVersion": 9,
    }))
    .unwrap();
    assert_eq!(started.kind, EventKind::RunStarted(None));

    let noop: Event = serde_json::from_value(json!({
        "runId": "wrun_01J",
        "eventId": "evnt_00000000000000000000000003",
        "eventType": "noop",
        "createdAt": 0,
        "specVersion": 9,
    }))
    .unwrap();
    assert_eq!(noop.kind, EventKind::Noop);
}

#[test]
fn hook_data_without_is_webhook_reads_as_a_webhook() {
    let data: HookCreatedData = serde_json::from_value(json!({"token": "abc"})).unwrap();
    assert!(data.is_webhook);
}

#[test]
fn step_telemetry_sits_beside_the_result() {
    let data = StepResultData {
        attempt: 1,
        result: Some(Payload(vec![0])),
        telemetry: StepTelemetry {
            ttfs: Some(0.5),
            optimizations: vec!["inline".into()],
            ..Default::default()
        },
        ..Default::default()
    };
    let value = serde_json::to_value(&data).unwrap();
    assert_eq!(
        value,
        json!({"attempt": 1, "result": "AA==", "ttfs": 0.5, "optimizations": ["inline"]})
    );
    round_trip(&data);
}

#[test]
fn events_round_trip() {
    round_trip(&step_created_event());
    round_trip(&Event {
        consumed_through: Some(1),
        ..step_created_event()
    });
    let mut created = step_created_event();
    created.kind = EventKind::RunCreated(RunCreatedData {
        workflow_name: "onboard".into(),
        input: Payload(b"devl[]".to_vec()),
        execution_context: [(
            "features".to_owned(),
            workflow_native_protocol::value::Value::Object(
                [(
                    "encryption".to_owned(),
                    workflow_native_protocol::value::Value::Bool(false),
                )]
                .into(),
            ),
        )]
        .into(),
        ..Default::default()
    });
    created.correlation_id.clear();
    round_trip(&created);
    round_trip(&WorldResult::Events(EventPage {
        data: vec![created],
        cursor: None,
        in_band_count: Some(3),
        max_events: Some(5000),
    }));
}

#[test]
fn world_calls_name_their_rpc_method() {
    let call = WorldCall::EventsCreate(EventsCreateInput {
        run_id: RunId::from("wrun_01J"),
        event: workflow_native_protocol::event::NewEvent {
            kind: EventKind::WaitCompleted(None),
            correlation_id: "wait_01J".into(),
            occurred_at: Some(Timestamp(5)),
            spec_version: SPEC_VERSION,
        },
        options: EventsCreateOptions {
            in_band_count: Some(3),
            ..Default::default()
        },
    });
    let value = serde_json::to_value(&call).unwrap();
    assert_eq!(value["method"], "events.create");
    assert_eq!(value["input"]["event"]["eventType"], "wait_completed");
    assert_eq!(value["input"]["options"]["inBandCount"], 3);
    round_trip(&call);
    round_trip(&workflow_native_protocol::worker::CommandReply::Call {
        call: Box::new(call),
    });
    let get = WorldCall::EventsGet {
        run_id: RunId::from("wrun_01J"),
        event_id: EventId::from("evnt_01J"),
    };
    assert_eq!(
        serde_json::to_value(&get).unwrap(),
        json!({"method": "events.get", "input": {"runId": "wrun_01J", "eventId": "evnt_01J"}})
    );
    round_trip(&get);
}

#[test]
fn worker_messages_round_trip() {
    let run = RunInfo {
        run_id: RunId::from("wrun_01J"),
        workflow_name: "onboard".into(),
        deployment_id: String::new(),
        started_at: Timestamp(10),
        root_run_id: RunId::from("wrun_01R"),
    };
    round_trip(&DeliveryStart {
        protocol_version: PROTOCOL_VERSION,
        lock_tick: None,
        message: QueueMessage {
            run_id: run.run_id.clone(),
            workflow_name: run.workflow_name.clone(),
            hook_input: Some(HookResumeInput {
                resume_id: "01JQ8Z5K9M4N5P6Q7R8S9T0RES".into(),
                hook_id: HookId::from("hook_01J"),
                token: "t".into(),
                payload: Payload(b"devl[5]".to_vec()),
                payload_digest: "d5".into(),
                deployment_id: Some("dpl_a".into()),
            }),
            run_input: Some(RunInput {
                input: Payload(b"devl[[1]]".to_vec()),
                deployment_id: "dpl_a".into(),
                workflow_name: "onboard".into(),
                spec_version: SPEC_VERSION,
                attributes: [("region".to_string(), "eu".to_string())].into(),
                allow_reserved_attributes: true,
                start_hook: Some(StartHook {
                    token: "onboard-1".into(),
                    hook_id: None,
                    token_retention_until: None,
                    metadata: None,
                }),
                environment: "production".into(),
                ..Default::default()
            }),
            step_created_event_id: Some(EventId::from("evnt_01J")),
            step_input: Some(StepDispatchInput {
                input: Payload(b"devl[[7]]".to_vec()),
            }),
            run_context: Some(RunDispatchContext {
                deployment_id: "dpl_a".into(),
                spec_version: SPEC_VERSION,
                started_at: Some(Timestamp(15)),
                root_run_id: "wrun_01R".into(),
            }),
            ..Default::default()
        },
        now: Timestamp(20),
        entropy: Payload(vec![7; 32]),
        deployment_id: String::new(),
        environment: "production".into(),
        capabilities: Default::default(),
        registry: Registry {
            workflows: vec!["onboard".into()],
            steps: vec![RegisteredStep {
                name: "sendEmail".into(),
                max_retries: Some(0),
            }],
        },
        limits: Default::default(),
    });
    round_trip(&Next::Activate(Activation {
        run: run.clone(),
        jobs: vec![
            Job::StartWorkflow {
                at: Timestamp(10),
                input: EncodedValue(b"[]".to_vec()),
            },
            Job::ResolveStep {
                at: Timestamp(15),
                step_id: StepId::from("step_01J"),
                result: Ok(EncodedValue(b"[1]".to_vec())),
            },
            Job::HookCreated {
                at: Timestamp(15),
                hook_id: HookId::from("hook_01J"),
            },
            Job::HookReceived {
                at: Timestamp(16),
                hook_id: HookId::from("hook_01J"),
                payload: EncodedValue(b"[2]".to_vec()),
            },
        ],
    }));
    round_trip(&Command::ScheduleStep {
        name: "sendEmail".into(),
        input: EncodedValue(b"[]".to_vec()),
        inline: InlinePolicy::Never,
        input_error: None,
    });
    round_trip(&Command::ScheduleStep {
        name: "sendEmail".into(),
        input: EncodedValue(Vec::new()),
        inline: InlinePolicy::Auto,
        input_error: Some(EncodedValue(b"[1]".to_vec())),
    });
    round_trip(&CommandReply::HookCreated {
        hook_id: HookId::from("hook_01J"),
        token: "tok".into(),
    });
    round_trip(&Command::Random { count: 2 });
    round_trip(&Command::Ulid);
    round_trip(&CommandReply::Ulid {
        ulid: "01JQ8Z5K3M4N5P6Q7R8S9T0VWX".into(),
    });
    round_trip(&Command::AwaitHookCreation {
        hook_id: HookId::from("hook_01J"),
    });
    round_trip(&Command::SetAttributes {
        changes: vec![
            AttributeChange {
                key: "phase".into(),
                value: Some("init".into()),
            },
            AttributeChange {
                key: "old".into(),
                value: None,
            },
        ],
        allow_reserved_attributes: true,
    });
    round_trip(&CommandReply::AttributesScheduled {
        attributes_id: "attr_01J".into(),
    });
    round_trip(&CommandReply::Rejected {
        message: "Attribute key must not be empty".into(),
    });
    round_trip(&Job::AttributesSet {
        attributes_id: "attr_01J".into(),
    });
    round_trip(&CommandReply::Random {
        values: vec![0.25, 0.8125],
    });
    round_trip(&HostMessage {
        now: Timestamp(30),
        input: HostInput::EffectCompleted {
            id: workflow_native_protocol::worker::EffectId(1),
            result: Err(WorldError {
                code: WorldErrorCode::Conflict,
                message: "superseded".into(),
                sentinel: "in_band_superseded".into(),
                conflicting_run_id: None,
                retry_after: None,
                step_id: None,
                name: Some("InBandSupersededError".into()),
                retry_at: None,
                lock_tick: None,
                lock_handoffs: Vec::new(),
            }),
        },
    });
    round_trip(&HostMessage {
        now: Timestamp(31),
        input: HostInput::EffectCompleted {
            id: workflow_native_protocol::worker::EffectId(2),
            result: Ok(WorldResult::Done),
        },
    });
    round_trip(&HostInput::Yield {
        result: WorkflowYield::Blocked,
    });
    round_trip(&HostInput::StepsCompleted {
        completed: vec![StepCompletion {
            step_id: StepId::from("step_01J"),
            outcome: StepOutcome::Failed {
                error: EncodedValue(b"{}".to_vec()),
                message: "boom".into(),
                fatal: false,
                retry_after: Some(Timestamp(40)),
            },
        }],
    });
    round_trip(&Next::AwaitSteps {
        start: vec![],
        until: None,
    });
    round_trip(&Next::AwaitSteps {
        start: vec![],
        until: Some(Timestamp(1)),
    });
    round_trip(&StepCommand {
        step_id: StepId::from("step_01J"),
        command: Command::SetAttributes {
            changes: vec![],
            allow_reserved_attributes: false,
        },
    });
    round_trip(&Next::Done {
        outcome: DeliveryOutcome::Redeliver {
            after: Millis(1000),
        },
        notify_parent: None,
        refusal: Some("created in another environment".into()),
    });
    round_trip(&Next::Done {
        outcome: DeliveryOutcome::Ack,
        notify_parent: Some(ParentNotice {
            parent_run_id: RunId::from("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX"),
            token: "wkf_child_run_completion:wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX".into(),
            payload: EncodedValue(br#"[{"runId":1,"status":2},"wrun_01J","completed"]"#.to_vec()),
        }),
        refusal: None,
    });
}

#[test]
fn variant_fields_are_camel_case() {
    let outcome = StepOutcome::Failed {
        error: EncodedValue(b"[1]".to_vec()),
        message: "boom".into(),
        fatal: false,
        retry_after: Some(Timestamp(40)),
    };
    assert_eq!(
        serde_json::to_value(&outcome).unwrap(),
        json!({"type": "failed", "error": "WzFd", "message": "boom", "fatal": false, "retryAfter": 40})
    );
    let job = Job::FireWait {
        at: Timestamp(1),
        wait_id: WaitId("wait_1".into()),
    };
    assert_eq!(
        serde_json::to_value(&job).unwrap(),
        json!({"type": "fireWait", "at": 1, "waitId": "wait_1"})
    );
}

#[test]
fn results_are_tagged_ok_or_err() {
    let ok = HostInput::EffectCompleted {
        id: workflow_native_protocol::worker::EffectId(1),
        result: Ok(WorldResult::Done),
    };
    assert_eq!(
        serde_json::to_value(&ok).unwrap(),
        json!({"type": "effectCompleted", "id": 1, "result": {"ok": "done"}})
    );
    let batch = WorldResult::QueuedBatch(vec![Err(WorldError {
        code: WorldErrorCode::Conflict,
        message: "taken".into(),
        sentinel: String::new(),
        conflicting_run_id: None,
        retry_after: None,
        step_id: None,
        name: None,
        retry_at: None,
        lock_tick: None,
        lock_handoffs: Vec::new(),
    })]);
    assert_eq!(
        serde_json::to_value(&batch).unwrap(),
        json!({"queuedBatch": [{"err": {"code": "conflict", "message": "taken"}}]})
    );
    round_trip(&batch);
}

#[test]
fn times_read_from_whole_floats() {
    use workflow_native_protocol::time::{Millis, Timestamp};

    let mut float = Vec::new();
    ciborium::into_writer(&1_742_984_115_076.0_f64, &mut float).unwrap();
    let read: Timestamp = ciborium::from_reader(float.as_slice()).unwrap();
    assert_eq!(read, Timestamp(1_742_984_115_076));
    let read: Millis = serde_json::from_str("1500.0").unwrap();
    assert_eq!(read, Millis(1500));

    assert!(serde_json::from_str::<Timestamp>("1.5").is_err());
    assert!(serde_json::from_str::<Millis>("-1").is_err());
    assert!(serde_json::from_str::<Timestamp>("\"1\"").is_err());
}

#[test]
fn rate_limits_and_locks_round_trip() {
    let at = Timestamp(1_000);
    let kinds = [
        EventKind::RateCreated(RateCreatedData {
            key: "api".into(),
            limit: 5,
            period_ms: 60_000,
            expires_at: Timestamp(61_000),
            burst: Some(2),
            acquire_at: Some(at),
            ..Default::default()
        }),
        EventKind::RateAcquired(RateAcquiredData {
            key: Some("api".into()),
            ..Default::default()
        }),
        EventKind::RateFailed(RateFailedData {
            key: "api".into(),
            limit: 5,
            period_ms: 60_000,
            ..Default::default()
        }),
        EventKind::LockCreated(LockCreatedData {
            key: "db".into(),
            concurrency: 1,
            lease_ttl_ms: 60_000,
            retry_at: Some(at),
            creator_message_id: "msg_1".into(),
            ..Default::default()
        }),
        EventKind::LockAcquired(LockAcquiredData {
            fencing_token: Some(3),
            lease_expires_at: Some(Timestamp(61_000)),
            ..Default::default()
        }),
        EventKind::LockReleased(LockReleasedData {
            fencing_token: 3,
            acquired_slot: Some(0),
            released: Some(true),
            lease_expired: Some(false),
        }),
        EventKind::LockFailed(LockFailedData {
            reason: "max_concurrency".into(),
            ..Default::default()
        }),
    ];
    for kind in kinds {
        let mut event = step_created_event();
        event.correlation_id = "lock_01J".into();
        event.kind = kind;
        round_trip(&event);
    }
    round_trip(&Command::RateLimit {
        key: "api".into(),
        limit: 5,
        period_ms: 60_000,
        expires_at: Timestamp(61_000),
        burst: None,
        allow_reserved_key: false,
    });
    round_trip(&Command::Lock {
        key: "db".into(),
        concurrency: 2,
        lease_ttl_ms: 60_000,
        allow_reserved_key: true,
    });
    round_trip(&Command::ReleaseLock {
        lock_id: "lock_01J".into(),
    });
    round_trip(&CommandReply::RateScheduled {
        rate_id: "rate_01J".into(),
    });
    round_trip(&CommandReply::LockScheduled {
        lock_id: "lock_01J".into(),
    });
    round_trip(&Job::RateAcquired {
        at,
        rate_id: "rate_01J".into(),
    });
    round_trip(&Job::RateFailed {
        at,
        rate_id: "rate_01J".into(),
        acquire_at: Some(Timestamp(5_000)),
    });
    round_trip(&Job::LockAcquired {
        at,
        lock_id: "lock_01J".into(),
        fencing_token: 3,
        lease_expires_at: Timestamp(61_000),
    });
    round_trip(&Job::LockFailed {
        at,
        lock_id: "lock_01J".into(),
        reason: "max_concurrency".into(),
        max_concurrency: Some(4),
    });
    round_trip(&Job::LockReleased {
        at,
        lock_id: "lock_01J".into(),
        released: true,
        lease_expired: false,
    });
    let handoff = LockHandoff {
        run_id: RunId("wrun_2".into()),
        correlation_id: "lock_01K".into(),
        fencing_token: 4,
        workflow_name: Some("sync".into()),
        deployment_id: None,
    };
    round_trip(&EventResult {
        event: step_created_event(),
        events: Vec::new(),
        more_events: false,
        run: None,
        step: None,
        hook: None,
        wait: None,
        step_created: false,
        in_band_count: 2,
        max_events: None,
        lock_handoffs: vec![handoff.clone()],
        lock_tick: Some(LockTickRef {
            id: "tick_1".into(),
            at,
        }),
    });
    round_trip(&WorldError {
        code: WorldErrorCode::TooEarly,
        message: "not yet".into(),
        sentinel: String::new(),
        conflicting_run_id: None,
        retry_after: None,
        step_id: None,
        name: None,
        retry_at: Some(Timestamp(9_000)),
        lock_tick: None,
        lock_handoffs: vec![handoff],
    });
    // A lock call without concurrency or lease takes the SDK's defaults.
    let lock: Command = serde_json::from_value(json!({"type": "lock", "key": "db"})).unwrap();
    assert_eq!(
        lock,
        Command::Lock {
            key: "db".into(),
            concurrency: 1,
            lease_ttl_ms: 3_600_000,
            allow_reserved_key: false,
        }
    );
}

#[test]
fn lock_ticks_round_trip() {
    use workflow_native_protocol::queue::LockTickMessage;
    use workflow_native_protocol::world::LockTickResult;
    let tick = LockTickMessage {
        id: "q:db".into(),
        deployment_id: "dpl_a".into(),
    };
    round_trip(&WorldCall::QueueLockTick {
        tick: tick.clone(),
        not_before: Timestamp(15_000),
        idempotency_key: "lock-tick:q:db:15000".into(),
    });
    round_trip(&WorldCall::LocksTick(tick.clone()));
    round_trip(&WorldResult::LockTick(LockTickResult {
        lock_handoffs: vec![LockHandoff {
            run_id: RunId("wrun_2".into()),
            correlation_id: "lock_01K".into(),
            fencing_token: 4,
            workflow_name: None,
            deployment_id: Some("dpl_b".into()),
        }],
        next: Some(LockTickRef {
            id: "q:db".into(),
            at: Timestamp(20_000),
        }),
    }));
    // A tick's delivery carries no run message.
    let start: DeliveryStart = serde_json::from_value(json!({
        "protocolVersion": PROTOCOL_VERSION,
        "lockTick": {"id": "q:db", "deploymentId": "dpl_a"},
        "now": 1,
        "entropy": "",
        "registry": {"workflows": [], "steps": []},
    }))
    .unwrap();
    assert_eq!(start.lock_tick, Some(tick));
    round_trip(&start);
}

#[test]
fn waits_round_trip() {
    use workflow_native_protocol::worker::{HostInput, HostMessage, Limits, Next};
    round_trip(&Next::Wait {
        until: Timestamp(12_015),
    });
    for log_grew in [false, true] {
        round_trip(&HostMessage {
            now: Timestamp(12_015),
            input: HostInput::Woke { log_grew },
        });
    }
    round_trip(&Limits {
        rate_wait: Some(Millis(0)),
        ..Default::default()
    });
    let woke: HostInput = serde_json::from_value(json!({"type": "woke"})).unwrap();
    assert_eq!(woke, HostInput::Woke { log_grew: false });
}
