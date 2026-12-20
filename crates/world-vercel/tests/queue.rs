//! The World's queue: messages encoded as the SDK's CBOR transport encodes
//! them, the requests of Vercel Queues as `@vercel/queue` sends them, and its
//! answers and pushes. The hex below is `cbor-x`'s `encode` of the same
//! objects.

use workflow_native_protocol::entities::StartHook;
use workflow_native_protocol::ids::{RunId, StepId};
use workflow_native_protocol::payload::Payload as Bytes;
use workflow_native_protocol::queue::{
    HealthCheckPayload, LockTickPayload, QueueInput, QueueOptions, QueuePayload, QueueResult,
    ReplayDivergence, RunDispatchContext, RunInput, StepDispatchInput, WaitContinuation,
    WorkflowInvokePayload, lock_tick_queue_name, queue_workflow_name, workflow_queue_name,
};
use workflow_native_protocol::time::{Millis, Timestamp};
use workflow_native_world_vercel::queue::*;
use workflow_native_world_vercel::{Method, Response};

const NOW: Timestamp = Timestamp(1_742_984_105_076);
const RUN: &str = "wrun_41ARZ3NDEK0GV4RRFFQ69G5FAV";

#[test]
fn names() {
    assert_eq!(
        lock_tick_queue_name("__acme_wkf_workflow_sum"),
        "__acme_wkf_workflow_$lock-ticks"
    );
    assert_eq!(
        topic("__wkf_workflow_$lock-ticks"),
        "__wkf_workflow_-lock-ticks"
    );
    assert_eq!(topic("__wkf_workflow_a/b.c"), "__wkf_workflow_a-b-c");
    assert_eq!(queue_workflow_name("__wkf_workflow_sum"), Some("sum"));
    assert_eq!(queue_workflow_name("__acme_wkf_workflow_sum"), Some("sum"));
    assert_eq!(queue_workflow_name("__wkf_workflow_$lock-ticks"), None);
    assert_eq!(queue_workflow_name("__Acme_wkf_workflow_sum"), None);
    assert_eq!(queue_workflow_name("__wkf_step_sum"), None);
    assert!(is_lock_tick_queue("__acme_wkf_workflow_$lock-ticks"));
    assert!(is_flow_queue(&workflow_queue_name(
        "__acme_wkf_workflow_",
        "sum"
    )));
}

#[test]
fn step_message_encodes_as_cbor_x() {
    let message = WorkflowInvokePayload {
        run_id: RunId(RUN.into()),
        step_id: Some(StepId("step_1".into())),
        step_name: "add".into(),
        step_input: Some(StepDispatchInput {
            input: Bytes(vec![1, 2, 3]),
        }),
        run_context: Some(RunDispatchContext {
            deployment_id: "dpl_1".into(),
            spec_version: 9,
            started_at: Some(NOW),
            root_run_id: RUN.into(),
        }),
        ..WorkflowInvokePayload::default()
    };
    let envelope = Envelope {
        payload: QueuePayload::Invoke(Box::new(message.clone())),
        queue_name: "__wkf_workflow_sum".into(),
        deployment_id: Some("dpl_1".into()),
    };
    assert_eq!(
        hex(&envelope.encode()),
        "b90003677061796c6f6164b900056572756e4964781f7772756e5f343141525a334e44454b304756345252464651363947354641566673746570496466737465705f3168737465704e616d65636164646973746570496e707574b9000165696e707574d840430102036a72756e436f6e74657874b900046c6465706c6f796d656e7449646564706c5f316b7370656356657273696f6e0969737461727465644174fb42795d1f2cc7400069726f6f7452756e4964781f7772756e5f343141525a334e44454b304756345252464651363947354641566971756575654e616d65725f5f776b665f776f726b666c6f775f73756d6c6465706c6f796d656e7449646564706c5f31"
    );
    let decoded = Envelope::decode(&envelope.encode()).unwrap();
    let QueuePayload::Invoke(read) = decoded.payload else {
        panic!("a run's message");
    };
    assert_eq!(*read, message);
    assert_eq!(decoded.deployment_id.as_deref(), Some("dpl_1"));
}

#[test]
fn first_message_encodes_as_cbor_x() {
    let message = WorkflowInvokePayload {
        run_id: RunId(RUN.into()),
        run_spec_version: 9,
        complete_waits: vec!["wait_1".into()],
        wait_continuation: Some(WaitContinuation {
            correlation_id: "wait_1".into(),
            attempt: 2,
            resume_at_ms: Some(NOW),
            hop_at_ms: Some(Timestamp(1_742_980_000_000)),
        }),
        run_input: Some(RunInput {
            input: Bytes(vec![100, 101]),
            deployment_id: "dpl_1".into(),
            workflow_name: "sum".into(),
            spec_version: 9,
            start_hook: Some(StartHook {
                token: "tok".into(),
                hook_id: None,
                token_retention_until: Some(Timestamp(1_742_984_105_000)),
                metadata: Some(Bytes(vec![9])),
            }),
            ..RunInput::default()
        }),
        trace_carrier: Some([("traceparent".to_owned(), "00-1-2-01".to_owned())].into()),
        replay_divergence: Some(ReplayDivergence {
            event_id: String::new(),
            count: 2,
        }),
        ..WorkflowInvokePayload::default()
    };
    let envelope = Envelope {
        payload: QueuePayload::Invoke(Box::new(message.clone())),
        queue_name: "__wkf_workflow_sum".into(),
        deployment_id: None,
    };
    assert_eq!(
        hex(&envelope.encode()),
        "b90002677061796c6f6164b900076572756e4964781f7772756e5f343141525a334e44454b304756345252464651363947354641566e72756e5370656356657273696f6e096c747261636543617272696572b900016b7472616365706172656e746930302d312d322d3031707265706c6179446976657267656e6365b90002676576656e7449646065636f756e74027077616974436f6e74696e756174696f6eb900046d636f7272656c6174696f6e496466776169745f3167617474656d7074026a726573756d6541744d73fb42795d1f2cc7400067686f7041744d73fb42795d1b429000006d636f6d706c65746557616974738166776169745f316872756e496e707574b9000565696e707574d8404264656c6465706c6f796d656e7449646564706c5f316c776f726b666c6f774e616d656373756d6b7370656356657273696f6e09697374617274486f6f6bb9000365746f6b656e63746f6b73746f6b656e526574656e74696f6e556e74696cc11a67e3d3a9686d65746164617461d84041096971756575654e616d65725f5f776b665f776f726b666c6f775f73756d"
    );
    let QueuePayload::Invoke(read) = Envelope::decode(&envelope.encode()).unwrap().payload else {
        panic!("a run's message");
    };
    assert_eq!(*read, message);
}

#[test]
fn lock_ticks_and_health_checks_encode_as_cbor_x() {
    let tick = Envelope {
        payload: QueuePayload::LockTick(LockTickPayload {
            id: "lock:a".into(),
            deployment_id: "dpl_1".into(),
            ..LockTickPayload::default()
        }),
        queue_name: "__wkf_workflow_$lock-ticks".into(),
        deployment_id: Some("dpl_1".into()),
    };
    assert_eq!(
        hex(&tick.encode()),
        "b90003677061796c6f6164b900036a5f5f6c6f636b5469636bf5626964666c6f636b3a616c6465706c6f796d656e7449646564706c5f316971756575654e616d65781a5f5f776b665f776f726b666c6f775f246c6f636b2d7469636b736c6465706c6f796d656e7449646564706c5f31"
    );
    assert_eq!(Envelope::decode(&tick.encode()).unwrap(), tick);
    let check = Envelope {
        payload: QueuePayload::HealthCheck(HealthCheckPayload {
            correlation_id: "c1".into(),
            probe_run_id: Some("wrun_1".into()),
            ..HealthCheckPayload::default()
        }),
        queue_name: "__wkf_workflow_health_check".into(),
        deployment_id: None,
    };
    assert_eq!(
        hex(&check.encode()),
        "b90002677061796c6f6164b900036d5f5f6865616c7468436865636bf56d636f7272656c6174696f6e49646263316a70726f626552756e4964667772756e5f316971756575654e616d65781b5f5f776b665f776f726b666c6f775f6865616c74685f636865636b"
    );
    assert_eq!(Envelope::decode(&check.encode()).unwrap(), check);
}

#[test]
fn json_messages_decode() {
    // The SDK's JSON transport, of runs before spec 3.
    let body = br#"{"payload":{"runId":"wrun_1","requestedAt":"2025-03-26T10:15:05.076Z","runSpecVersion":2},"queueName":"__wkf_workflow_sum"}"#;
    let envelope = Envelope::decode(body).unwrap();
    assert_eq!(queue_workflow_name(&envelope.queue_name), Some("sum"));
    let QueuePayload::Invoke(message) = envelope.payload else {
        panic!("a run's message");
    };
    assert_eq!(message.run_id.as_str(), "wrun_1");
    assert_eq!(message.run_spec_version, 2);
}

#[test]
fn concurrency_keys() {
    let queue = "__wkf_workflow_sum";
    let orchestrator = |spec| WorkflowInvokePayload {
        run_id: RunId(RUN.into()),
        run_spec_version: spec,
        ..WorkflowInvokePayload::default()
    };
    let key = |message: WorkflowInvokePayload| {
        concurrency_key(queue, &QueuePayload::Invoke(Box::new(message)))
    };
    assert_eq!(key(orchestrator(9)).as_deref(), Some(RUN));
    assert_eq!(key(orchestrator(8)), None);
    assert_eq!(key(orchestrator(0)), None);
    let step = WorkflowInvokePayload {
        step_id: Some(StepId("step_1".into())),
        ..orchestrator(9)
    };
    assert_eq!(key(step), None);
    let hop = WorkflowInvokePayload {
        wait_continuation: Some(WaitContinuation {
            correlation_id: "wait_1".into(),
            resume_at_ms: Some(NOW),
            ..WaitContinuation::default()
        }),
        ..orchestrator(9)
    };
    assert_eq!(key(hop), None);
    let tick = QueuePayload::LockTick(LockTickPayload {
        id: "t".into(),
        deployment_id: "d".into(),
        ..LockTickPayload::default()
    });
    assert_eq!(
        concurrency_key("__wkf_workflow_$lock-ticks", &tick).as_deref(),
        Some("lock-tick:t")
    );
    assert_eq!(concurrency_key("other", &tick), None);
}

#[test]
fn lifetimes() {
    // resolveMessageLifetime.
    assert_eq!(lifetime(0.0, None, MAX_DELAY_SECONDS), (0, None));
    assert_eq!(lifetime(1.2, None, MAX_DELAY_SECONDS), (2, None));
    assert_eq!(
        lifetime(48.0 * 3600.0, None, MAX_DELAY_SECONDS),
        (MAX_DELAY_SECONDS, None)
    );
    assert_eq!(lifetime(5.0, Some(1.0), MAX_DELAY_SECONDS), (0, Some(60)));
    assert_eq!(
        lifetime(10.0 * 3600.0, Some(5.0 * 3600.0), MAX_DELAY_SECONDS),
        (4 * 3600, Some(5 * 3600))
    );
    assert_eq!(
        lifetime(0.0, Some(30.0 * 86_400.0), MAX_DELAY_SECONDS),
        (0, Some(7 * 86_400))
    );
}

#[test]
fn retry_backoff() {
    // getHandlerErrorRetryAfterSeconds.
    assert_eq!(retry_seconds(1, None, 0.0), 1);
    assert_eq!(retry_seconds(4, None, 0.0), 8);
    assert_eq!(retry_seconds(4, None, 0.99), 6);
    assert_eq!(retry_seconds(40, None, 0.0), 900);
    assert_eq!(retry_seconds(1, Some(Millis(120_500)), 0.0), 121);
}

#[test]
fn rotations() {
    let delivery = |created: i64, handoffs| Delivery {
        created_at: Some(Timestamp(created)),
        handoff_count: handoffs,
        ..Delivery::default()
    };
    let hour = 3_600_000;
    assert_eq!(rotation(&delivery(NOW.0, 0), NOW), None);
    assert_eq!(
        rotation(&delivery(NOW.0 - 20 * hour, 0), NOW),
        Some("expiry")
    );
    assert_eq!(
        rotation(&delivery(NOW.0, 9_900), NOW),
        Some("handoff-bound")
    );
    let continued = continuation(&WorkflowInvokePayload {
        run_id: RunId(RUN.into()),
        recovery: true,
        complete_waits: vec!["wait_1".into()],
        run_input: Some(RunInput {
            spec_version: 9,
            ..RunInput::default()
        }),
        ..WorkflowInvokePayload::default()
    })
    .unwrap();
    assert_eq!(continued.run_spec_version, 9);
    assert_eq!(continued.complete_waits, vec!["wait_1".to_owned()]);
    assert!(!continued.recovery && continued.run_input.is_none());
}

#[test]
fn sends() {
    let queue = queue(Route::Direct);
    let message = QueueInput {
        queue_name: "__wkf_workflow_sum".into(),
        message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
            run_id: RunId(RUN.into()),
            step_id: Some(StepId("step_1".into())),
            ..WorkflowInvokePayload::default()
        })),
        opts: QueueOptions {
            idempotency_key: "step_1".into(),
            delay_seconds: Some(1.5),
            ..QueueOptions::default()
        },
    };
    let outgoing = queue.message(&message);
    assert_eq!(outgoing.region, "iad1");
    assert_eq!(outgoing.deployment_id, "dpl_self");
    let request = queue.send_request(&outgoing, NOW);
    assert_eq!(request.method, Method::Post);
    assert_eq!(
        request.url,
        "https://iad1.vercel-queue.com/api/v3/topic/__wkf_workflow_sum"
    );
    for (name, value) in [
        ("authorization", "Bearer oidc"),
        ("content-type", "application/cbor"),
        ("vqs-idempotency-key", "step_1"),
        ("vqs-delay-seconds", "2"),
        ("vqs-deployment-id", "dpl_self"),
        ("vqs-client-ts", "2025-03-26T10:15:05.076Z"),
        ("x-vercel-workflow-run-id", RUN),
        ("x-vercel-workflow-step-id", "step_1"),
    ] {
        assert_eq!(request.header(name), Some(value), "{name}");
    }
    assert_eq!(request.header("vqs-experimental-concurrency-key"), None);

    let proxied = queue_with(Route::Proxy("https://api.vercel.com/v1/workflow".into()));
    let request = proxied.send_request(&proxied.message(&message), NOW);
    assert_eq!(
        request.url,
        "https://api.vercel.com/v1/workflow/queues-proxy/api/v3/topic/__wkf_workflow_sum"
    );
    assert_eq!(request.header("x-vercel-queue-region"), Some("iad1"));

    assert_eq!(
        read_send(&json(201, r#"{"messageId":"msg_1"}"#), NOW).unwrap(),
        "msg_1"
    );
    assert_eq!(read_send(&json(202, ""), NOW).unwrap(), "");
    let refused = read_send(
        &Response {
            status: 502,
            headers: vec![("Vqs-Error-Code".into(), "consumer_discovery_failed".into())],
            body: Vec::new(),
        },
        NOW,
    )
    .unwrap_err();
    assert_eq!(refused.error("dpl_1").sentinel, "deployment_unavailable");
    assert_eq!(refused.retry_delay(0, Millis(0)), Some(Millis(100)));
    assert_eq!(refused.retry_delay(1, Millis(7)), Some(Millis(507)));
    let throttled = SendFailure {
        status: Some(429),
        code: String::new(),
        retry_after: Some(Millis(2_000)),
        message: String::new(),
    };
    assert_eq!(throttled.retry_delay(0, Millis(0)), Some(Millis(2_000)));
    let refused = SendFailure {
        status: Some(400),
        ..throttled
    };
    assert_eq!(refused.retry_delay(0, Millis(0)), None);
}

#[test]
fn batches() {
    let queue = queue(Route::Direct);
    let message = |id: &str| QueueInput {
        queue_name: "__wkf_workflow_sum".into(),
        message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
            run_id: RunId(RUN.into()),
            ..WorkflowInvokePayload::default()
        })),
        opts: QueueOptions {
            idempotency_key: id.into(),
            ..QueueOptions::default()
        },
    };
    let items = [queue.message(&message("a")), queue.message(&message("b"))];
    let request = queue.batch_request(&items, "b0", NOW);
    assert_eq!(
        request.url,
        "https://iad1.vercel-queue.com/api/v3/topic/__wkf_workflow_sum/batch"
    );
    assert_eq!(
        request.header("content-type"),
        Some("multipart/mixed; boundary=b0")
    );
    let body = String::from_utf8_lossy(&request.body);
    assert!(body.starts_with("--b0\r\nx-vercel-workflow-run-id: "));
    assert!(body.contains("Vqs-Idempotency-Key: a\r\n"));
    assert!(body.ends_with("\r\n--b0--\r\n"));
    let results = read_batch(
        &json(
            200,
            r#"{"results":[{"status":"sent","messageId":"m1"},{"status":"failed","statusCode":400,"error":"bad","retryable":false}]}"#,
        ),
        2,
        "dpl_1",
        NOW,
    )
    .unwrap();
    assert_eq!(
        results[0],
        Ok(QueueResult {
            message_id: "m1".into()
        })
    );
    assert!(results[1].is_err());
    assert!(read_batch(&json(200, r#"{"results":[]}"#), 2, "dpl_1", NOW).is_err());
}

#[test]
fn binary_pushes() {
    let headers = vec![
        ("ce-type".to_owned(), "com.vercel.queue.v2beta".to_owned()),
        ("ce-vqsqueuename".into(), "__wkf_workflow_sum".into()),
        ("ce-vqsconsumergroup".into(), "default".into()),
        ("ce-vqsmessageid".into(), "msg_1".into()),
        ("ce-vqsreceipthandle".into(), "rh 1".into()),
        ("ce-vqsdeliverycount".into(), "5".into()),
        ("ce-vqsexperimentalhandoffcount".into(), "2".into()),
        ("ce-vqscreatedat".into(), "2025-03-26T10:15:05.076Z".into()),
        ("ce-vqsregion".into(), "fra1".into()),
    ];
    let delivery = read_push(&headers, b"body", "iad1").unwrap();
    assert_eq!(delivery.attempt(), 3);
    assert_eq!(delivery.created_at, Some(NOW));
    assert_eq!(delivery.region, "fra1");
    assert_eq!(delivery.body, b"body");
    assert!(!delivery.needs_receive());

    let queue = queue(Route::Direct);
    let ack = queue.ack_request(&delivery, 3, NOW);
    assert_eq!(ack.method, Method::Delete);
    assert_eq!(
        ack.url,
        "https://fra1.vercel-queue.com/api/v3/topic/__wkf_workflow_sum/consumer/default/lease/rh%201"
    );
    assert_eq!(ack.header("vqs-experimental-if-coalesced"), Some("3"));
    let handoff = queue.visibility_request(&delivery, 30, true, NOW);
    assert_eq!(handoff.method, Method::Patch);
    assert_eq!(handoff.header("vqs-experimental-handoff"), Some("1"));
    assert_eq!(handoff.body, br#"{"visibilityTimeoutSeconds":0}"#);
    let hide = queue.visibility_request(&delivery, 5_000, false, NOW);
    assert_eq!(hide.body, br#"{"visibilityTimeoutSeconds":900}"#);

    assert_eq!(read_ack(&json(204, "")).unwrap(), Ack::Done);
    assert_eq!(read_ack(&json(404, "")).unwrap(), Ack::Done);
    let coalesced = Response {
        status: 409,
        headers: vec![
            (
                "Vqs-Error-Code".into(),
                "concurrency_coalesced_pending".into(),
            ),
            ("Vqs-Experimental-Coalesced".into(), "4".into()),
        ],
        body: Vec::new(),
    };
    assert_eq!(read_ack(&coalesced).unwrap(), Ack::Coalesced(4));
    let in_body = Response {
        headers: vec![(
            "Vqs-Error-Code".into(),
            "concurrency_coalesced_pending".into(),
        )],
        body: br#"{"coalescedCount":2}"#.to_vec(),
        ..coalesced
    };
    assert_eq!(read_ack(&in_body).unwrap(), Ack::Coalesced(2));
    assert!(read_ack(&json(500, "")).is_err());
}

#[test]
fn structured_pushes_are_received_by_id() {
    let headers = vec![(
        "content-type".to_owned(),
        "application/cloudevents+json".to_owned(),
    )];
    let body = br#"{"type":"com.vercel.queue.v1beta","data":{"queueName":"__wkf_workflow_sum","consumerGroup":"default","messageId":"msg_1"}}"#;
    let delivery = read_push(&headers, body, "iad1").unwrap();
    assert!(delivery.needs_receive());
    assert_eq!(delivery.region, "iad1");
    let queue = queue(Route::Direct);
    let request = queue.receive_request(&delivery, NOW);
    assert_eq!(
        request.url,
        "https://iad1.vercel-queue.com/api/v3/topic/__wkf_workflow_sum/consumer/default/id/msg_1"
    );
    assert_eq!(request.header("accept"), Some("multipart/mixed"));
    assert_eq!(
        request.header("vqs-visibility-timeout-seconds"),
        Some("300")
    );
    let answer = Response {
        status: 200,
        headers: vec![("Content-Type".into(), "multipart/mixed; boundary=xyz".into())],
        body: b"--xyz\r\nVqs-Receipt-Handle: rh\r\nVqs-Message-Id: msg_1\r\nVqs-Timestamp: 2025-03-26T10:15:05.076Z\r\nVqs-Delivery-Count: 1\r\n\r\npayload\r\n--xyz--\r\n".to_vec(),
    };
    let received = read_received(delivery.clone(), &answer, NOW)
        .unwrap()
        .unwrap();
    assert_eq!(received.receipt_handle, "rh");
    assert_eq!(received.body, b"payload");
    assert_eq!(received.delivery_count, 1);
    assert_eq!(
        read_received(delivery.clone(), &json(410, ""), NOW).unwrap(),
        None
    );
    assert!(read_push(&[], b"{}", "iad1").is_err());
}

fn queue(route: Route) -> Queue {
    queue_with(route)
}

fn queue_with(route: Route) -> Queue {
    Queue {
        route,
        headers: vec![("Authorization".into(), "Bearer oidc".into())],
        deployment_id: "dpl_self".into(),
        region: "iad1".into(),
        max_delay: MAX_DELAY_SECONDS,
    }
}

fn json(status: u16, body: &str) -> Response {
    Response {
        status,
        headers: vec![("Content-Type".into(), "application/json".into())],
        body: body.as_bytes().to_vec(),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
