//! The Vercel World client against responses shaped as the World sends
//! them, and the requests it builds against the SDK's own encoding.

use ciborium::value::Value;
use serde_json::json;
use workflow_native_protocol::client::{ClientCall, ClientResult, DeleteDataOutcome};
use workflow_native_protocol::time::{Millis, Timestamp};
use workflow_native_protocol::world::{WorldCall, WorldErrorCode, WorldResult};
use workflow_native_world_vercel::{
    ClientOperation, Config, Failure, FailureKind, Method, Operation, Outcome, Project, Request,
    Response, Step, hook_request, read_hook, read_stream_close, stream_close_request,
};

const NOW: Timestamp = Timestamp(1_742_984_105_076);
const RUN: &str = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX";

#[test]
fn frame_matches_the_sdk() {
    // The frame world-vercel writes for this step_created, with the
    // `inline: false` the protocol's step_created always carries.
    let call = call(json!({"method": "events.create", "input": {
        "runId": RUN,
        "event": {
            "eventType": "step_created", "specVersion": 9, "correlationId": "step_1",
            "occurredAt": 1_700_000_000_000_i64,
            "data": {"stepName": "a", "input": "AQID"},
        },
        "options": {"eventCount": 5, "inBandCount": 3},
    }}));
    let mut operation = Operation::new(&config(), call);
    let request = sent(operation.start(NOW));
    assert_eq!(request.method, Method::Post);
    assert_eq!(
        request.url,
        format!("https://api.vercel.com/v1/workflow/v5/runs/{RUN}/events/step_created")
    );
    assert_eq!(
        request.header("content-type"),
        Some("application/octet-stream")
    );
    assert_eq!(
        request.header("x-request-time"),
        Some(NOW.0.to_string().as_str())
    );
    let expected = concat!(
        "0000009b",
        "b9000a",
        "696576656e7454797065",
        "6c737465705f63726561746564",
        "6b7370656356657273696f6e",
        "09",
        "6d636f7272656c6174696f6e4964",
        "66737465705f31",
        "6a6f636375727265644174",
        "c11a6553f100",
        "7172656d6f74655265664265686176696f72",
        "646c617a79",
        "68737465704e616d65",
        "6161",
        "676d6178536c6f74",
        "05",
        "66696e42616e64",
        "f5",
        "716578706563746564536571496e42616e64",
        "03",
        "66696e6c696e65",
        "f4",
        "00000003",
        "010203",
    );
    assert_eq!(hex::encode(&request.body), expected);
}

#[test]
fn proxy_headers() {
    let request = sent(Operation::new(&config(), runs_get()).start(NOW));
    assert_eq!(
        request.url,
        format!("https://api.vercel.com/v1/workflow/v2/runs/{RUN}?remoteRefBehavior=resolve")
    );
    assert_eq!(request.header("authorization"), Some("Bearer token"));
    assert_eq!(request.header("x-vercel-environment"), Some("production"));
    assert_eq!(request.header("x-vercel-project-id"), Some("prj_1"));
    assert_eq!(request.header("x-vercel-team-id"), Some("team_1"));
    assert_eq!(request.header("accept"), Some("application/cbor"));
    let direct = Config::direct("", None, Some("oidc"), 9);
    assert_eq!(direct.base_url, "https://vercel-workflow.com/api");
    let request = sent(Operation::new(&direct, runs_get()).start(NOW));
    assert_eq!(request.header("authorization"), Some("Bearer oidc"));
    assert_eq!(
        request.header("x-vercel-trusted-oidc-idp-token"),
        Some("oidc")
    );
}

#[test]
fn runs_get_reads_the_in_band_count() {
    let mut operation = Operation::new(&config(), runs_get());
    operation.start(NOW);
    let run = map(vec![
        ("runId", text(RUN)),
        ("status", text("running")),
        ("workflowName", text("wf")),
        ("deploymentId", text("dpl_1")),
        ("specVersion", Value::Integer(9.into())),
        (
            "input",
            Value::Tag(64, Box::new(Value::Bytes(b"devl".to_vec()))),
        ),
        ("attributes", map(vec![])),
        ("createdAt", date(1_742_984_105.076)),
        ("updatedAt", text("2025-03-26T10:15:05.076Z")),
        ("startedAt", Value::Null),
    ]);
    let count = sent(operation.receive(NOW, cbor_response(200, &run)));
    assert_eq!(
        count.url,
        format!(
            "https://api.vercel.com/v1/workflow/v5/runs/{RUN}/events?limit=1&sortOrder=asc&remoteRefBehavior=lazy"
        )
    );
    let page = frames_response(&[], &end(false, None, Some((4, 2))));
    let Step::Done(Ok(WorldResult::Run(run))) = operation.receive(NOW, page) else {
        panic!("expected a run");
    };
    assert_eq!(run.in_band_count, 2);
    assert_eq!(run.created_at, NOW);
    assert_eq!(run.updated_at, NOW);
    assert_eq!(
        run.input.as_ref().map(|p| p.0.as_slice()),
        Some(&b"devl"[..])
    );
    assert_eq!(run.started_at, None);
}

#[test]
fn runs_get_not_found() {
    let mut operation = Operation::new(&config(), runs_get());
    operation.start(NOW);
    let response = json_response(404, json!({"code": "not-found", "message": "nope"}));
    let error = failed(operation.receive(NOW, response));
    assert_eq!(error.code, WorldErrorCode::NotFound);
    assert_eq!(error.sentinel, "run_not_found");
    assert_eq!(error.message, format!("Workflow run \"{RUN}\" not found"));
}

#[test]
fn reads_retry_server_failures() {
    let mut operation = Operation::new(&config(), runs_get());
    operation.start(NOW);
    for wait in [500, 1000, 2000, 4000, 8000] {
        let step = operation.receive(NOW, json_response(502, json!({})));
        assert_eq!(step, Step::Sleep(Millis(wait)));
        sent(operation.wake(NOW));
    }
    let error = failed(operation.receive(NOW, json_response(502, json!({}))));
    assert_eq!(error.code, WorldErrorCode::Internal);
}

#[test]
fn list_reads_frames() {
    let call = call(
        json!({"method": "events.list", "input": {"runId": RUN, "pagination": {"cursor": "eid:evnt_1", "limit": 2}}}),
    );
    let mut operation = Operation::new(&config(), call);
    let request = sent(operation.start(NOW));
    assert_eq!(
        request.url,
        format!(
            "https://api.vercel.com/v1/workflow/v5/runs/{RUN}/events?cursor=eid%3Aevnt_1&limit=2&sortOrder=asc&remoteRefBehavior=resolve"
        )
    );
    let mut response = frames_response(
        &[(step_created_meta("evnt_2"), b"devl".to_vec())],
        &end(true, Some("eid:evnt_2"), None),
    );
    response
        .headers
        .push(("x-wf-snapshot-seq".into(), "7".into()));
    response
        .headers
        .push(("x-wf-snapshot-seq-in-band".into(), "3".into()));
    response
        .headers
        .push(("x-wf-max-events".into(), "25000".into()));
    let Step::Done(Ok(WorldResult::Events(page))) = operation.receive(NOW, response) else {
        panic!("expected a page");
    };
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.cursor.as_deref(), Some("eid:evnt_2"));
    assert_eq!(page.snapshot.map(|s| s.in_band_count), Some(3));
    assert_eq!(page.max_events, Some(25_000));
    let event = serde_json::to_value(&page.data[0]).unwrap();
    assert_eq!(event["data"]["input"], "ZGV2bA==");
    assert_eq!(event["createdAt"], NOW.0);
}

#[test]
fn full_log_resumes_a_cut_stream() {
    let call = call(json!({"method": "events.list", "input": {"runId": RUN}}));
    let mut operation = Operation::new(&config(), call);
    let request = sent(operation.start(NOW));
    assert!(
        request
            .url
            .ends_with("/events?returnAll=true&sortOrder=asc&remoteRefBehavior=resolve")
    );
    let mut cut = frames_response(
        &[(step_created_meta("evnt_1"), b"devl".to_vec())],
        &end(false, None, None),
    );
    let length = cut.body.len();
    cut.body.truncate(length - 3);
    let resumed = sent(operation.receive(NOW, cut));
    assert!(resumed.url.contains("cursor=eid%3Aevnt_1"));
    let rest = frames_response(
        &[(step_created_meta("evnt_2"), b"devl".to_vec())],
        &end(false, None, Some((2, 1))),
    );
    let Step::Done(Ok(WorldResult::Events(page))) = operation.receive(NOW, rest) else {
        panic!("expected a page");
    };
    let ids: Vec<String> = page.data.iter().map(|e| e.event_id.to_string()).collect();
    assert_eq!(ids, ["evnt_1", "evnt_2"]);
    assert_eq!(page.cursor, None);
    assert_eq!(page.snapshot.map(|s| s.in_band_count), Some(1));
}

#[test]
fn in_band_write_counts_its_slot() {
    let mut operation = Operation::new(&config(), step_created(Some(3)));
    operation.start(NOW);
    let body = map(vec![
        ("event", event_entity("evnt_4")),
        ("stepCreated", Value::Bool(true)),
        ("events", Value::Array(vec![event_entity("evnt_3")])),
        ("cursor", text("eid:evnt_4")),
        ("hasMore", Value::Bool(true)),
    ]);
    let Step::Done(Ok(WorldResult::Event(result))) =
        operation.receive(NOW, cbor_response(200, &body))
    else {
        panic!("expected an event");
    };
    assert_eq!(result.in_band_count, 4);
    assert!(result.step_created);
    assert!(result.more_events);
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.event.event_id.to_string(), "evnt_4");
}

#[test]
fn out_of_band_write_reads_the_count() {
    let mut operation = Operation::new(&config(), step_created(None));
    operation.start(NOW);
    let body = map(vec![("event", event_entity("evnt_4"))]);
    let count = sent(operation.receive(NOW, cbor_response(200, &body)));
    assert_eq!(count.method, Method::Get);
    let Step::Done(Ok(WorldResult::Event(result))) =
        operation.receive(NOW, frames_response(&[], &end(false, None, Some((9, 5)))))
    else {
        panic!("expected an event");
    };
    assert_eq!(result.in_band_count, 5);
}

#[test]
fn superseded_write() {
    let mut operation = Operation::new(&config(), step_created(Some(3)));
    operation.start(NOW);
    let body = map(vec![
        ("code", text("in-band-superseded")),
        ("message", text("superseded")),
        ("seq", Value::Integer(9.into())),
        ("seqInBand", Value::Integer(5.into())),
    ]);
    let error = failed(operation.receive(NOW, cbor_response(412, &body)));
    assert_eq!(error.code, WorldErrorCode::Conflict);
    assert_eq!(error.sentinel, "in_band_superseded");
    assert_eq!(error.name.as_deref(), Some("InBandSupersededError"));
    assert_eq!(error.message, "superseded");
}

#[test]
fn writes_retry_transient_failures_out_of_band_only() {
    let mut operation = Operation::new(&config(), step_created(None));
    operation.start(NOW);
    for wait in [100, 200] {
        let outcome = Outcome::Failed(Failure {
            kind: FailureKind::Transport,
            message: "reset".into(),
        });
        assert_eq!(operation.receive(NOW, outcome), Step::Sleep(Millis(wait)));
        sent(operation.wake(NOW));
    }
    let error = failed(operation.receive(NOW, json_response(500, json!({}))));
    assert_eq!(error.message, "v4 createEvent failed: HTTP 500");

    let mut operation = Operation::new(&config(), step_created(Some(3)));
    operation.start(NOW);
    let error = failed(operation.receive(NOW, json_response(503, json!({"code": "busy"}))));
    assert_eq!(error.sentinel, "busy");
}

#[test]
fn writes_wait_out_throttling() {
    let mut operation = Operation::new(&config(), step_created(Some(3)));
    operation.start(NOW);
    let mut throttled = json_response(429, json!({}));
    throttled.headers.push(("retry-after".into(), "20".into()));
    assert_eq!(
        operation.receive(NOW, throttled.clone()),
        Step::Sleep(Millis(20_000))
    );
    sent(operation.wake(NOW));
    // A second 20-second wait would pass the 30-second budget.
    let error = failed(operation.receive(NOW, throttled));
    assert_eq!(error.code, WorldErrorCode::ResourceExhausted);
    assert_eq!(error.sentinel, "throttled");
    assert_eq!(error.retry_after, Some(Millis(20_000)));
}

#[test]
fn lock_not_granted() {
    let call = call(json!({"method": "events.create", "input": {
        "runId": RUN,
        "event": {"eventType": "lock_acquired", "specVersion": 11, "correlationId": "lock_1",
                  "data": {"createdSlot": 4}},
    }}));
    let mut operation = Operation::new(&config(), call);
    let request = sent(operation.start(NOW));
    assert!(request.body.windows(15).any(|w| w == b"lockCreatedSlot"));
    let mut response = json_response(
        425,
        json!({
            "code": "lock-not-granted",
            "details": {"retryAt": "2025-03-26T10:15:05.076Z", "lockTick": {"id": "tick_1", "at": 5}},
            "lockHandoffs": [{"runId": "wrun_2", "correlationId": "lock_2", "fencingToken": 3}, {"runId": 1}],
        }),
    );
    response.headers.push(("retry-after".into(), "2".into()));
    let error = failed(operation.receive(NOW, response));
    assert_eq!(error.code, WorldErrorCode::TooEarly);
    assert_eq!(error.retry_after, Some(Millis(2000)));
    assert_eq!(error.retry_at, Some(NOW));
    assert_eq!(
        error.lock_tick.as_ref().map(|t| t.id.as_str()),
        Some("tick_1")
    );
    assert_eq!(error.lock_handoffs.len(), 1);
}

#[test]
fn run_already_started() {
    let call = call(json!({"method": "events.create", "input": {
        "runId": RUN, "event": {"eventType": "run_started", "specVersion": 9, "data": {
            "workflowName": "wf", "input": "ZGV2bA==", "deploymentId": "dpl_1"}},
    }}));
    let mut operation = Operation::new(&config(), call);
    let request = sent(operation.start(NOW));
    assert!(
        request
            .url
            .ends_with("/v5/runs/wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX/events/run_started")
    );
    let meta = meta_of(&request.body);
    assert_eq!(
        field(&meta, "executorSpecVersion"),
        Some(&Value::Integer(9.into()))
    );
    assert_eq!(field(&meta, "skipPreload"), Some(&Value::Bool(true)));
    assert_eq!(field(&meta, "remoteRefBehavior"), Some(&text("resolve")));
    let error = failed(operation.receive(
        NOW,
        json_response(409, json!({"code": "run-already-started"})),
    ));
    assert_eq!(error.sentinel, "run_already_started");
}

#[test]
fn hook_not_found() {
    let call = call(json!({"method": "events.create", "input": {
        "runId": RUN,
        "event": {"eventType": "hook_disposed", "specVersion": 9, "correlationId": "hook_1"},
    }}));
    let mut operation = Operation::new(&config(), call);
    operation.start(NOW);
    let error =
        failed(operation.receive(NOW, json_response(404, json!({"code": "hook-not-found"}))));
    assert_eq!(error.sentinel, "hook_not_found");
}

#[test]
fn batch() {
    let batch_call = call(json!({"method": "events.createBatch", "input": {
        "runId": RUN, "inBandCount": 3, "eventCount": 6,
        "events": [
            {"eventType": "step_created", "specVersion": 9, "correlationId": "step_1",
             "data": {"stepName": "a", "workflowName": "wf", "input": "AQID"}},
            {"eventType": "step_created", "specVersion": 9, "correlationId": "step_2",
             "data": {"stepName": "b", "input": "AQID"}},
        ],
    }}));
    let mut operation = Operation::new(&config(), batch_call);
    let request = sent(operation.start(NOW));
    assert!(request.url.ends_with("/events/batch"));
    // The second frame takes the workflow the first names.
    let second = &request.body[frame_length(&request.body)..];
    let meta = meta_of(second);
    assert_eq!(field(&meta, "workflowName"), Some(&text("wf")));
    assert_eq!(
        field(&meta, "expectedSeqInBand"),
        Some(&Value::Integer(3.into()))
    );
    assert_eq!(field(&meta, "maxSlot"), Some(&Value::Integer(6.into())));

    let ok = map(vec![
        ("status", Value::Integer(200.into())),
        ("event", event_entity("evnt_4")),
    ]);
    let conflict = map(vec![
        ("status", Value::Integer(409.into())),
        ("error", text("entity-conflict")),
        ("message", text("exists")),
    ]);
    let body = map(vec![("results", Value::Array(vec![ok, conflict]))]);
    let Step::Done(Ok(WorldResult::EventBatch(batch))) =
        operation.receive(NOW, cbor_response(200, &body))
    else {
        panic!("expected a batch");
    };
    assert_eq!(batch.results[0].as_ref().unwrap().in_band_count, 4);
    assert_eq!(
        batch.results[1].as_ref().unwrap_err().sentinel,
        "entity_conflict"
    );

    let refused = call(
        json!({"method": "events.createBatch", "input": {"runId": RUN, "events": [
            {"eventType": "hook_received", "specVersion": 9, "correlationId": "hook_1", "data": {}},
        ]}}),
    );
    let error = failed(Operation::new(&config(), refused).start(NOW));
    assert_eq!(error.code, WorldErrorCode::InvalidArgument);
}

#[test]
fn lock_ticks() {
    let tick =
        call(json!({"method": "locks.tick", "input": {"id": "lock:a", "deploymentId": "dpl_1"}}));
    let mut operation = Operation::new(&config(), tick);
    let request = sent(operation.start(NOW));
    assert_eq!(request.method, Method::Post);
    assert_eq!(
        request.url,
        "https://api.vercel.com/v1/workflow/v5/lock-ticks"
    );
    assert_eq!(request.header("content-type"), Some("application/cbor"));
    let body: Value = ciborium::de::from_reader(request.body.as_slice()).unwrap();
    assert_eq!(field(&body, "id"), Some(&text("lock:a")));
    assert_eq!(field(&body, "deploymentId"), Some(&text("dpl_1")));
    let answer = map(vec![
        (
            "lockHandoffs",
            Value::Array(vec![map(vec![
                ("runId", text(RUN)),
                ("correlationId", text("lock_1")),
                ("fencingToken", Value::Integer(3.into())),
            ])]),
        ),
        ("next", map(vec![("at", Value::Integer(5_000.into()))])),
    ]);
    let Step::Done(Ok(WorldResult::LockTick(result))) =
        operation.receive(NOW, cbor_response(200, &answer))
    else {
        panic!("a lock tick result");
    };
    assert_eq!(result.lock_handoffs.len(), 1);
    assert_eq!(result.lock_handoffs[0].fencing_token, 3);
    let next = result.next.unwrap();
    assert_eq!((next.id.as_str(), next.at), ("lock:a", Timestamp(5_000)));
}

#[test]
fn stream_writes_send_pages_of_chunks() {
    let chunks: Vec<String> = (0..1001)
        .map(|i| if i == 0 { "AQI=".into() } else { "".into() })
        .collect();
    let write = call(json!({"method": "streams.writeMulti", "input": {
        "runId": RUN, "name": "out/1", "chunks": chunks,
    }}));
    let mut operation = Operation::new(&config(), write);
    let first = sent(operation.start(NOW));
    assert_eq!(first.method, Method::Put);
    assert_eq!(
        first.url,
        format!("https://api.vercel.com/v1/workflow/v2/runs/{RUN}/stream/out%2F1")
    );
    assert_eq!(first.header("x-stream-multi"), Some("true"));
    // Each chunk is its big-endian u32 length and its bytes.
    assert_eq!(&first.body[..6], &[0, 0, 0, 2, 1, 2]);
    assert_eq!(first.body.len(), 6 + 999 * 4);
    let second = sent(operation.receive(NOW, json_response(200, json!({}))));
    assert_eq!(second.body, vec![0, 0, 0, 0]);
    assert!(matches!(
        operation.receive(NOW, json_response(200, json!({}))),
        Step::Done(Ok(WorldResult::Done))
    ));
    let close = stream_close_request(&config(), RUN, "out/1", NOW);
    assert_eq!(close.method, Method::Put);
    assert_eq!(close.header("x-stream-done"), Some("true"));
    assert!(read_stream_close(&json_response(200, json!({})), NOW).is_ok());
}

#[test]
fn hooks_by_token() {
    let request = hook_request(&config(), "tok en", NOW);
    assert_eq!(request.method, Method::Get);
    assert_eq!(
        request.url,
        "https://api.vercel.com/v1/workflow/v2/hooks/by-token?token=tok%20en"
    );
    let hook = json_response(
        200,
        json!({"runId": RUN, "hookId": "hook_1", "token": "tok en", "ownerId": "o",
               "projectId": "p", "environment": "production", "createdAt": "2025-03-26T10:15:05.076Z",
               "specVersion": 9}),
    );
    let read = read_hook("tok en", &hook, NOW).unwrap();
    assert_eq!(read.hook_id.as_str(), "hook_1");
    assert_eq!(read.created_at, NOW);
    let missing = read_hook("tok en", &json_response(404, json!({})), NOW).unwrap_err();
    assert_eq!(missing.code, WorldErrorCode::NotFound);
}

#[test]
fn other_calls_are_unimplemented() {
    let call = call(
        json!({"method": "runs.getEncryptionKey", "input": {"runId": RUN, "deploymentId": "dpl_1"}}),
    );
    let error = failed(Operation::new(&config(), call).start(NOW));
    assert_eq!(error.code, WorldErrorCode::Unimplemented);
}

#[test]
fn runs_list_reads_each_runs_in_band_count() {
    let call = client(json!({"method": "runs.list", "input": {
        "workflowName": "wf", "status": ["running"],
        "pagination": {"limit": 2, "sortOrder": "asc"}, "resolveData": "none",
    }}));
    let mut operation = ClientOperation::new(&config(), call);
    let request = sent(operation.start(NOW));
    assert_eq!(
        request.url,
        "https://api.vercel.com/v1/workflow/v2/runs?workflowName=wf&status=running&limit=2&sortOrder=asc&remoteRefBehavior=lazy"
    );
    assert_eq!(request.header("accept"), Some("application/cbor"));
    let run = map(vec![
        ("runId", text(RUN)),
        ("status", text("running")),
        ("workflowName", text("wf")),
        ("deploymentId", text("dpl_1")),
        ("specVersion", Value::Integer(9.into())),
        ("inputRef", map(vec![("key", text("k"))])),
        ("createdAt", date(1_742_984_105.076)),
        ("updatedAt", date(1_742_984_105.076)),
    ]);
    let page = map(vec![
        ("data", Value::Array(vec![run])),
        ("cursor", text("next")),
        ("hasMore", Value::Bool(true)),
    ]);
    let count = sent(operation.receive(NOW, cbor_response(200, &page)));
    assert!(count.url.ends_with(&format!(
        "/v5/runs/{RUN}/events?limit=1&sortOrder=asc&remoteRefBehavior=lazy"
    )));
    let counted = frames_response(&[], &end(false, None, Some((4, 2))));
    let Step::Done(Ok(ClientResult::Runs(page))) = operation.receive(NOW, counted) else {
        panic!("expected a page of runs");
    };
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].in_band_count, 2);
    assert_eq!(page.data[0].input, None);
    assert_eq!(page.cursor.as_deref(), Some("next"));
    assert!(page.has_more);
}

#[test]
fn runs_list_refuses_several_statuses() {
    let call = client(json!({"method": "runs.list", "input": {"status": ["running", "pending"]}}));
    let error = failed(ClientOperation::new(&config(), call).start(NOW));
    assert_eq!(error.code, WorldErrorCode::InvalidArgument);
    assert_eq!(error.sentinel, "INVALID_ARGUMENT");
    assert_eq!(
        error.message,
        "listWorkflowRuns: status does not support an array of statuses on world-vercel yet; pass a single status"
    );
}

#[test]
fn events_list_pages_in_its_order_without_data() {
    let call = call(json!({"method": "events.list", "input": {
        "runId": RUN, "pagination": {"limit": 1, "sortOrder": "desc"}, "resolveData": "none",
    }}));
    let mut operation = Operation::new(&config(), call);
    let request = sent(operation.start(NOW));
    assert_eq!(
        request.url,
        format!(
            "https://api.vercel.com/v1/workflow/v5/runs/{RUN}/events?limit=1&sortOrder=desc&remoteRefBehavior=lazy"
        )
    );
    let response = frames_response(
        &[(step_created_meta("evnt_2"), b"devl".to_vec())],
        &end(false, Some("eid:evnt_2"), Some((7, 3))),
    );
    let Step::Done(Ok(WorldResult::Events(page))) = operation.receive(NOW, response) else {
        panic!("expected a page");
    };
    assert_eq!(page.cursor.as_deref(), Some("eid:evnt_2"));
    assert!(!page.has_more);
    let snapshot = page.snapshot.expect("a snapshot");
    assert_eq!((snapshot.event_count, snapshot.in_band_count), (7, 3));
    let event = serde_json::to_value(&page.data[0]).unwrap();
    assert_eq!(event["data"], json!({"stepName": "a", "inline": false}));
}

#[test]
fn events_by_correlation_id_keep_the_run() {
    let call = client(json!({"method": "events.listByCorrelationId", "input": {
        "runId": RUN, "correlationId": "step_1",
    }}));
    let mut operation = ClientOperation::new(&config(), call);
    let request = sent(operation.start(NOW));
    assert_eq!(
        request.url,
        format!(
            "https://api.vercel.com/v1/workflow/v4/events?correlationId=step_1&runId={RUN}&remoteRefBehavior=resolve"
        )
    );
    let mut other = step_created_meta("evnt_3");
    if let Value::Map(entries) = &mut other {
        entries[0].1 = text("wrun_other");
    }
    let response = frames_response(
        &[
            (step_created_meta("evnt_2"), b"devl".to_vec()),
            (other, b"devl".to_vec()),
        ],
        &end(false, Some("eid:evnt_3"), None),
    );
    let Step::Done(Ok(ClientResult::CorrelatedEvents(page))) = operation.receive(NOW, response)
    else {
        panic!("expected a page");
    };
    let ids: Vec<String> = page.data.iter().map(|e| e.event_id.to_string()).collect();
    assert_eq!(ids, ["evnt_2"]);
    assert_eq!(page.cursor.as_deref(), Some("eid:evnt_3"));
}

#[test]
fn set_attributes() {
    let call = client(json!({"method": "runs.setAttributes", "input": {
        "runId": RUN, "changes": [{"key": "team", "value": "a"}],
    }}));
    let mut operation = ClientOperation::new(&config(), call.clone());
    let request = sent(operation.start(NOW));
    assert_eq!(request.method, Method::Post);
    assert_eq!(
        request.url,
        format!("https://api.vercel.com/v1/workflow/v2/runs/{RUN}/attributes")
    );
    assert_eq!(request.header("content-type"), Some("application/cbor"));
    let body: Value = ciborium::de::from_reader(request.body.as_slice()).unwrap();
    assert_eq!(
        body,
        map(vec![(
            "changes",
            Value::Array(vec![map(vec![("key", text("team")), ("value", text("a"))])])
        )])
    );
    let answer = map(vec![("attributes", map(vec![("team", text("a"))]))]);
    let Step::Done(Ok(ClientResult::Attributes(attributes))) =
        operation.receive(NOW, cbor_response(200, &answer))
    else {
        panic!("expected attributes");
    };
    assert_eq!(attributes.get("team").map(String::as_str), Some("a"));

    let mut operation = ClientOperation::new(&config(), call);
    operation.start(NOW);
    let error = failed(operation.receive(NOW, json_response(404, json!({}))));
    assert_eq!(error.sentinel, "run_not_found");
}

#[test]
fn delete_data_maps_purge_outcomes() {
    let other = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY";
    let call = client(json!({"method": "runs.deleteDataMany", "input": {"runIds": [RUN, other]}}));
    let mut operation = ClientOperation::new(&config(), call);
    let request = sent(operation.start(NOW));
    assert_eq!(
        request.url,
        "https://api.vercel.com/v1/workflow/v4/runs/purge"
    );
    let count = |n: u64| Value::Integer(n.into());
    let answer = map(vec![
        (
            "summary",
            map(vec![
                ("requested", count(2)),
                ("purged", count(1)),
                ("alreadyPurged", count(0)),
                ("skipped", count(1)),
                ("notCreated", count(0)),
                ("notFound", count(0)),
                ("failed", count(0)),
            ]),
        ),
        (
            "results",
            Value::Array(vec![
                map(vec![
                    ("runId", text(other)),
                    ("outcome", text("skipped")),
                    ("reason", text("run_not_terminal")),
                    ("status", text("running")),
                ]),
                map(vec![("runId", text(RUN)), ("outcome", text("purged"))]),
            ]),
        ),
    ]);
    let Step::Done(Ok(ClientResult::DeletedData(result))) =
        operation.receive(NOW, cbor_response(200, &answer))
    else {
        panic!("expected a result");
    };
    assert_eq!(result.summary.deleted, 1);
    assert_eq!(result.summary.skipped, 1);
    assert_eq!(result.results[0].run_id.as_str(), RUN);
    assert_eq!(result.results[0].outcome, DeleteDataOutcome::Deleted);
    assert_eq!(result.results[1].outcome, DeleteDataOutcome::Skipped);

    let call = client(json!({"method": "runs.deleteDataMany", "input": {"runIds": [RUN, RUN]}}));
    let error = failed(ClientOperation::new(&config(), call).start(NOW));
    assert_eq!(error.code, WorldErrorCode::InvalidArgument);
}

#[test]
fn streams() {
    let call = client(json!({"method": "streams.getChunks", "input": {
        "runId": RUN, "name": "out", "limit": 10, "cursor": "c1",
    }}));
    let mut operation = ClientOperation::new(&config(), call);
    let request = sent(operation.start(NOW));
    assert_eq!(
        request.url,
        format!(
            "https://api.vercel.com/v1/workflow/v2/runs/{RUN}/streams/out/chunks?limit=10&cursor=c1"
        )
    );
    let chunk = map(vec![
        ("index", Value::Integer(4.into())),
        ("data", Value::Bytes(b"hi".to_vec())),
    ]);
    let page = map(vec![
        ("data", Value::Array(vec![chunk])),
        ("cursor", Value::Null),
        ("hasMore", Value::Bool(false)),
        ("done", Value::Bool(true)),
    ]);
    let Step::Done(Ok(ClientResult::StreamChunks(page))) =
        operation.receive(NOW, cbor_response(200, &page))
    else {
        panic!("expected chunks");
    };
    assert_eq!(page.data[0].index, 4);
    assert_eq!(page.data[0].data.0, b"hi");
    assert!(page.done && page.cursor.is_none());

    let call = client(json!({"method": "streams.getChunks", "input": {
        "runId": RUN, "name": "out", "startIndex": -1,
    }}));
    let error = failed(ClientOperation::new(&config(), call).start(NOW));
    assert_eq!(error.code, WorldErrorCode::Unimplemented);

    let call = client(json!({"method": "streams.list", "input": {"runId": RUN}}));
    let mut operation = ClientOperation::new(&config(), call);
    let request = sent(operation.start(NOW));
    assert!(request.url.ends_with(&format!("/v2/runs/{RUN}/streams")));
    let Step::Done(Ok(ClientResult::StreamNames(names))) =
        operation.receive(NOW, json_response(200, json!(["out"])))
    else {
        panic!("expected names");
    };
    assert_eq!(names, ["out"]);

    let call = client(json!({"method": "streams.close", "input": {"runId": RUN, "name": "out"}}));
    let mut operation = ClientOperation::new(&config(), call);
    let request = sent(operation.start(NOW));
    assert_eq!(request.method, Method::Put);
    assert_eq!(request.header("x-stream-done"), Some("true"));
    assert_eq!(
        request.url,
        stream_close_request(&config(), RUN, "out", NOW).url
    );
    let step = operation.receive(NOW, json_response(503, json!({})));
    assert_eq!(step, Step::Sleep(Millis(500)));
}

#[test]
fn analytics() {
    let call = client(json!({"method": "analytics.runs.list", "input": {
        "status": "completed", "startTime": 0, "endTime": 1000,
        "attributes": {"team": "a"}, "pagination": {"limit": 5},
    }}));
    let request = sent(ClientOperation::new(&config(), call).start(NOW));
    assert_eq!(
        request.url,
        "https://api.vercel.com/v1/workflow/v2/analytics/runs?status=completed&startTime=1970-01-01T00%3A00%3A00.000Z&endTime=1970-01-01T00%3A00%3A01.000Z&attributes=%7B%22team%22%3A%22a%22%7D&limit=5"
    );

    let call = client(json!({"method": "analytics.steps.list", "input": {"runId": "wrun_1"}}));
    let error = failed(ClientOperation::new(&config(), call).start(NOW));
    assert_eq!(error.sentinel, "INVALID_ARGUMENT");
    assert!(
        error
            .message
            .starts_with("analytics.steps.list: runId must be")
    );

    let call = client(json!({"method": "analytics.waits.list", "input": {
        "runId": RUN, "pagination": {"limit": 1001},
    }}));
    let error = failed(ClientOperation::new(&config(), call).start(NOW));
    assert_eq!(
        error.message,
        "analytics.waits.list: pagination.limit must be an integer between 1 and 1000 (received 1001)"
    );

    let call = client(json!({"method": "analytics.runs.get", "input": {"runId": RUN}}));
    let mut operation = ClientOperation::new(&config(), call);
    sent(operation.start(NOW));
    let run = map(vec![
        ("runId", text(RUN)),
        ("status", text("completed")),
        ("workflowName", text("wf")),
        ("deploymentId", text("dpl_1")),
        ("createdAt", text("2025-03-26T10:15:05.076Z")),
        ("updatedAt", text("2025-03-26T10:15:05.076Z")),
    ]);
    let Step::Done(Ok(ClientResult::AnalyticsRun(run))) =
        operation.receive(NOW, cbor_response(200, &run))
    else {
        panic!("expected a run");
    };
    assert_eq!(run.created_at, NOW);
}

fn config() -> Config {
    let project = Project {
        project_id: "prj_1".into(),
        team_id: "team_1".into(),
        environment: String::new(),
    };
    Config::proxy("", &project, "token", 9)
}

fn call(value: serde_json::Value) -> WorldCall {
    serde_json::from_value(value).expect("a World call")
}

fn client(value: serde_json::Value) -> ClientCall {
    serde_json::from_value(value).expect("a client call")
}

fn runs_get() -> WorldCall {
    call(json!({"method": "runs.get", "input": {"runId": RUN}}))
}

fn step_created(in_band: Option<u64>) -> WorldCall {
    let mut options = json!({});
    if let Some(count) = in_band {
        options["inBandCount"] = count.into();
    }
    call(json!({"method": "events.create", "input": {
        "runId": RUN,
        "event": {"eventType": "step_created", "specVersion": 9, "correlationId": "step_1",
                  "data": {"stepName": "a", "input": "AQID"}},
        "options": options,
    }}))
}

fn sent<T: std::fmt::Debug>(step: Step<T>) -> Request {
    match step {
        Step::Send(request) => request,
        other => panic!("expected a request, got {other:?}"),
    }
}

fn failed<T: std::fmt::Debug>(step: Step<T>) -> workflow_native_protocol::world::WorldError {
    match step {
        Step::Done(Err(error)) => error,
        other => panic!("expected an error, got {other:?}"),
    }
}

fn event_entity(id: &str) -> Value {
    let mut meta = step_created_meta(id);
    if let Value::Map(entries) = &mut meta {
        for (key, value) in entries.iter_mut() {
            if key.as_text() == Some("eventData")
                && let Value::Map(data) = value
            {
                data.push((text("input"), Value::Bytes(b"devl".to_vec())));
            }
        }
    }
    meta
}

fn step_created_meta(id: &str) -> Value {
    map(vec![
        ("runId", text(RUN)),
        ("eventId", text(id)),
        ("eventType", text("step_created")),
        ("correlationId", text("step_1")),
        ("createdAt", date(1_742_984_105.076)),
        ("specVersion", Value::Integer(9.into())),
        ("eventData", map(vec![("stepName", text("a"))])),
    ])
}

fn end(has_more: bool, next: Option<&str>, snapshot: Option<(u64, u64)>) -> Value {
    let mut entries = vec![
        ("_end", Value::Integer(1.into())),
        ("hasMore", Value::Bool(has_more)),
    ];
    if let Some(next) = next {
        entries.push(("next", text(next)));
    }
    if let Some((seq, in_band)) = snapshot {
        entries.push((
            "snapshot",
            map(vec![
                ("seq", Value::Integer(seq.into())),
                ("seqInBand", Value::Integer(in_band.into())),
            ]),
        ));
    }
    map(entries)
}

fn frames_response(events: &[(Value, Vec<u8>)], end: &Value) -> Response {
    let mut body = Vec::new();
    for (meta, payload) in events {
        frame(meta, payload, &mut body);
    }
    frame(end, &[], &mut body);
    Response {
        status: 200,
        headers: vec![(
            "Content-Type".into(),
            "application/vnd.workflow.v4-frames".into(),
        )],
        body,
    }
}

fn frame(meta: &Value, body: &[u8], out: &mut Vec<u8>) {
    let mut encoded = Vec::new();
    ciborium::ser::into_writer(meta, &mut encoded).unwrap();
    out.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
    out.extend_from_slice(&encoded);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(body);
}

fn frame_length(body: &[u8]) -> usize {
    let meta = u32::from_be_bytes(body[..4].try_into().unwrap()) as usize;
    let payload = u32::from_be_bytes(body[4 + meta..8 + meta].try_into().unwrap()) as usize;
    8 + meta + payload
}

fn meta_of(body: &[u8]) -> Value {
    let length = u32::from_be_bytes(body[..4].try_into().unwrap()) as usize;
    ciborium::de::from_reader(&body[4..4 + length]).unwrap()
}

fn field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    value
        .as_map()?
        .iter()
        .find(|(key, _)| key.as_text() == Some(name))
        .map(|(_, v)| v)
}

fn cbor_response(status: u16, body: &Value) -> Response {
    let mut bytes = Vec::new();
    ciborium::ser::into_writer(body, &mut bytes).unwrap();
    Response {
        status,
        headers: vec![("content-type".into(), "application/cbor".into())],
        body: bytes,
    }
}

fn json_response(status: u16, body: serde_json::Value) -> Response {
    Response {
        status,
        headers: vec![("content-type".into(), "application/json".into())],
        body: serde_json::to_vec(&body).unwrap(),
    }
}

fn map(entries: Vec<(&str, Value)>) -> Value {
    Value::Map(
        entries
            .into_iter()
            .map(|(key, value)| (text(key), value))
            .collect(),
    )
}

fn text(value: &str) -> Value {
    Value::Text(value.into())
}

fn date(seconds: f64) -> Value {
    Value::Tag(1, Box::new(Value::Float(seconds)))
}
