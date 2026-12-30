//! The World calls against a scripted API answering as Vercel's workflow API
//! does, and the requests they send against the SDK's own encoding.

use ciborium::value::Value;
use serde_json::json;
use workflow_sdk_rs_protocol::time::{Millis, Timestamp};
use workflow_sdk_rs_protocol::world::{WorldCall, WorldErrorCode, WorldResult};

use super::{Operation, RequestConfig};
use crate::worlds::vercel::backend::{Method, find};
use crate::worlds::vercel::errors::refusal;
use crate::worlds::vercel::testing::{
    Api, RUN, Reply, cbor_response, date, end, event_entity, field, frames_response, json_response,
    map, step_created_meta, text,
};

const NOW: Timestamp = Timestamp(1_742_984_105_076);

#[tokio::test]
async fn frame_matches_the_sdk() {
    // The frame world-vercel writes for this step_created, with the
    // `inline: false` the protocol's step_created always carries.
    let api = Api::start().await;
    api.reply(cbor_response(
        200,
        &map(vec![("event", event_entity("evnt_1"))]),
    ));
    api.call(json!({"method": "events.create", "input": {
        "runId": RUN,
        "event": {
            "eventType": "step_created", "specVersion": 9, "correlationId": "step_1",
            "occurredAt": 1_700_000_000_000_i64,
            "data": {"stepName": "a", "input": "AQID"},
        },
        "options": {"eventCount": 5, "inBand": true, "expectedSeqInBand": 3},
    }}))
    .await
    .unwrap();
    let request = api.request();
    assert_eq!(request.method, Method::Post);
    assert_eq!(
        request.url,
        format!("/v1/workflow/v5/runs/{RUN}/events/step_created")
    );
    assert_eq!(
        request.header("content-type"),
        Some("application/octet-stream")
    );
    assert!(request.header("x-request-time").is_some());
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

#[tokio::test]
async fn proxy_headers() {
    let api = Api::start().await;
    api.reply(cbor_response(200, &run()));
    api.call(runs_get()).await.unwrap();
    let request = api.request();
    assert_eq!(
        request.url,
        format!("/v1/workflow/v2/runs/{RUN}?remoteRefBehavior=resolve")
    );
    assert_eq!(request.header("authorization"), Some("Bearer token"));
    assert_eq!(request.header("x-vercel-environment"), Some("production"));
    assert_eq!(request.header("x-vercel-project-id"), Some("prj_1"));
    assert_eq!(request.header("x-vercel-team-id"), Some("team_1"));
    assert_eq!(request.header("accept"), Some("application/cbor"));
    let direct = RequestConfig::direct("", None, Some("oidc"), 9);
    assert_eq!(direct.base_url, "https://vercel-workflow.com/api");
    assert_eq!(find(&direct.headers, "authorization"), Some("Bearer oidc"));
    assert_eq!(
        find(&direct.headers, "x-vercel-trusted-oidc-idp-token"),
        Some("oidc")
    );
}

#[tokio::test]
async fn runs_get_reads_the_run() {
    let api = Api::start().await;
    api.reply(cbor_response(200, &run()));
    let Ok(WorldResult::Run(run)) = api.call(runs_get()).await else {
        panic!("expected a run");
    };
    assert_eq!(run.created_at, NOW);
    assert_eq!(run.updated_at, NOW);
    assert_eq!(run.input.as_ref().map(|p| p.as_bytes()), Some(&b"devl"[..]));
    assert_eq!(run.started_at, None);
}

#[tokio::test]
async fn runs_get_not_found() {
    let api = Api::start().await;
    api.reply(json_response(
        404,
        json!({"code": "not-found", "message": "nope"}),
    ));
    let error = api.call(runs_get()).await.unwrap_err();
    assert_eq!(error.code, WorldErrorCode::NotFound);
    assert_eq!(error.sentinel, "run_not_found");
    assert_eq!(error.message, format!("Workflow run \"{RUN}\" not found"));
}

#[tokio::test]
async fn reads_retry_server_failures() {
    let api = Api::start().await;
    api.reply(json_response(502, json!({})));
    api.reply(Reply::Close);
    api.reply(cbor_response(200, &run()));
    assert!(api.call(runs_get()).await.is_ok());
    assert_eq!(api.requests().len(), 3);

    let mut operation = operation(runs_get());
    let fault = operation.refused(refusal(&json_response(502, json!({})), "GET /v2/runs", NOW));
    for wait in [500, 1000, 2000, 4000, 8000] {
        assert_eq!(operation.decide(NOW, &fault), Some(wait));
    }
    assert_eq!(operation.decide(NOW, &fault), None);
    assert_eq!(fault.error.code, WorldErrorCode::Internal);
}

#[tokio::test]
async fn list_reads_frames() {
    let api = Api::start().await;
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
    api.reply(response);
    let Ok(WorldResult::Events(page)) = api
        .call(json!({"method": "events.list", "input": {"runId": RUN, "pagination": {"cursor": "eid:evnt_1", "limit": 2}}}))
        .await
    else {
        panic!("expected a page");
    };
    assert_eq!(
        api.request().url,
        format!(
            "/v1/workflow/v5/runs/{RUN}/events?cursor=eid%3Aevnt_1&limit=2&sortOrder=asc&remoteRefBehavior=resolve"
        )
    );
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.cursor.as_deref(), Some("eid:evnt_2"));
    assert_eq!(page.snapshot.map(|s| s.seq_in_band), Some(3));
    assert_eq!(page.max_events, Some(25_000));
    let event = serde_json::to_value(&page.data[0]).unwrap();
    assert_eq!(event["data"]["input"], "ZGV2bA==");
    assert_eq!(event["createdAt"], NOW.0);
}

#[tokio::test]
async fn full_log_resumes_a_cut_stream() {
    let api = Api::start().await;
    let mut cut = frames_response(
        &[(step_created_meta("evnt_1"), b"devl".to_vec())],
        &end(false, None, None),
    );
    let length = cut.body.len();
    cut.body.truncate(length - 3);
    api.reply(cut);
    api.reply(frames_response(
        &[(step_created_meta("evnt_2"), b"devl".to_vec())],
        &end(false, None, Some((2, 1))),
    ));
    let Ok(WorldResult::Events(page)) = api
        .call(json!({"method": "events.list", "input": {"runId": RUN}}))
        .await
    else {
        panic!("expected a page");
    };
    let requests = api.requests();
    assert!(
        requests[0]
            .url
            .ends_with("/events?returnAll=true&sortOrder=asc&remoteRefBehavior=resolve")
    );
    assert!(requests[1].url.contains("cursor=eid%3Aevnt_1"));
    let ids: Vec<String> = page.data.iter().map(|e| e.event_id.to_string()).collect();
    assert_eq!(ids, ["evnt_1", "evnt_2"]);
    assert_eq!(page.cursor, None);
    assert_eq!(page.snapshot.map(|s| s.seq_in_band), Some(1));
}

#[tokio::test]
async fn replay_reads_leave_step_inputs_out() {
    let api = Api::start().await;
    let list = json!({"method": "events.list", "input": {"runId": RUN, "resolveData": "skip-step-inputs"}});
    let page = || {
        frames_response(
            &[(step_created_meta("evnt_1"), b"devl".to_vec())],
            &end(false, Some("eid:evnt_1"), Some((1, 1))),
        )
    };
    api.reply(page());
    // A backend that doesn't know the value refuses it, and is asked for the
    // inputs until it may have been upgraded.
    api.reply(json_response(
        400,
        json!({"error": "validation-error", "message": "Invalid query"}),
    ));
    api.reply(page());
    api.reply(page());
    for _ in 0..3 {
        api.call(list.clone()).await.unwrap();
    }
    let asked: Vec<String> = api
        .requests()
        .iter()
        .map(|request| request.url.rsplit('=').next().unwrap().to_owned())
        .collect();
    assert_eq!(
        asked,
        ["skip-step-inputs", "skip-step-inputs", "resolve", "resolve"]
    );
}

#[tokio::test]
async fn events_list_pages_in_its_order_without_data() {
    let api = Api::start().await;
    api.reply(frames_response(
        &[(step_created_meta("evnt_2"), b"devl".to_vec())],
        &end(false, Some("eid:evnt_2"), Some((7, 3))),
    ));
    let Ok(WorldResult::Events(page)) = api
        .call(json!({"method": "events.list", "input": {
            "runId": RUN, "pagination": {"limit": 1, "sortOrder": "desc"}, "resolveData": "none",
        }}))
        .await
    else {
        panic!("expected a page");
    };
    assert_eq!(
        api.request().url,
        format!("/v1/workflow/v5/runs/{RUN}/events?limit=1&sortOrder=desc&remoteRefBehavior=lazy")
    );
    assert_eq!(page.cursor.as_deref(), Some("eid:evnt_2"));
    assert!(!page.has_more);
    let snapshot = page.snapshot.expect("a snapshot");
    assert_eq!((snapshot.seq, snapshot.seq_in_band), (7, 3));
    let event = serde_json::to_value(&page.data[0]).unwrap();
    assert_eq!(event["data"], json!({"stepName": "a", "inline": false}));
}

#[tokio::test]
async fn in_band_write_reports_its_allocation() {
    let api = Api::start().await;
    api.reply(cbor_response(
        200,
        &map(vec![
            ("event", event_entity("evnt_4")),
            ("stepCreated", Value::Bool(true)),
            ("events", Value::Array(vec![event_entity("evnt_3")])),
            ("cursor", text("eid:evnt_4")),
            ("hasMore", Value::Bool(true)),
            ("allocated", Value::Integer(1.into())),
        ]),
    ));
    let Ok(WorldResult::Event(result)) = api.call(step_created(Some(3))).await else {
        panic!("expected an event");
    };
    assert_eq!(result.allocated, Some(1));
    assert!(result.step_created);
    assert!(result.has_more);
    assert_eq!(result.events.len(), 1);
    assert_eq!(result.event.unwrap().event_id.to_string(), "evnt_4");
}

#[tokio::test]
async fn write_without_allocation_leaves_it_out() {
    let api = Api::start().await;
    api.reply(cbor_response(
        200,
        &map(vec![("event", event_entity("evnt_4"))]),
    ));
    let Ok(WorldResult::Event(result)) = api.call(step_created(None)).await else {
        panic!("expected an event");
    };
    assert_eq!(result.allocated, None);
}

#[tokio::test]
async fn superseded_write() {
    let api = Api::start().await;
    api.reply(cbor_response(
        412,
        &map(vec![
            ("code", text("in-band-superseded")),
            ("message", text("superseded")),
            ("seq", Value::Integer(9.into())),
            ("seqInBand", Value::Integer(5.into())),
        ]),
    ));
    let error = api.call(step_created(Some(3))).await.unwrap_err();
    assert_eq!(error.code, WorldErrorCode::Conflict);
    assert_eq!(error.sentinel, "in_band_superseded");
    assert_eq!(error.name.as_deref(), Some("InBandSupersededError"));
    assert_eq!(error.message, "superseded");
}

#[tokio::test]
async fn writes_retry_transient_failures_out_of_band_only() {
    let api = Api::start().await;
    api.reply(Reply::Close);
    api.reply(Reply::Close);
    api.reply(json_response(500, json!({})));
    let error = api.call(step_created(None)).await.unwrap_err();
    assert_eq!(error.message, "v4 createEvent failed: HTTP 500");
    assert_eq!(api.requests().len(), 3);

    let api = Api::start().await;
    api.reply(json_response(503, json!({"code": "busy"})));
    let error = api.call(step_created(Some(3))).await.unwrap_err();
    assert_eq!(error.sentinel, "busy");
    assert_eq!(api.requests().len(), 1);
}

#[test]
fn writes_wait_out_throttling() {
    let mut operation = operation(step_created(Some(3)));
    let mut throttled = json_response(429, json!({}));
    throttled.headers.push(("retry-after".into(), "20".into()));
    let fault = operation.refused(refusal(&throttled, "v4 createEvent", NOW));
    assert_eq!(operation.decide(NOW, &fault), Some(20_000));
    // A second 20-second wait would pass the 30-second budget.
    assert_eq!(operation.decide(NOW, &fault), None);
    assert_eq!(fault.error.code, WorldErrorCode::ResourceExhausted);
    assert_eq!(fault.error.sentinel, "throttled");
    assert_eq!(fault.error.retry_after, Some(Millis(20_000)));
}

#[tokio::test]
async fn lock_not_granted() {
    let api = Api::start().await;
    let mut response = json_response(
        425,
        json!({
            "code": "lock-not-granted",
            "details": {"retryAt": "2025-03-26T10:15:05.076Z", "lockTick": {"id": "tick_1", "at": 5}},
            "lockHandoffs": [{"runId": "wrun_2", "correlationId": "lock_2", "fencingToken": 3}, {"runId": 1}],
        }),
    );
    response.headers.push(("retry-after".into(), "2".into()));
    api.reply(response);
    let error = api
        .call(json!({"method": "events.create", "input": {
            "runId": RUN,
            "event": {"eventType": "lock_acquired", "specVersion": 11, "correlationId": "lock_1",
                      "data": {"createdSlot": 4}},
        }}))
        .await
        .unwrap_err();
    assert!(
        api.request()
            .body
            .windows(15)
            .any(|w| w == b"lockCreatedSlot")
    );
    assert_eq!(error.code, WorldErrorCode::TooEarly);
    assert_eq!(error.retry_after, Some(Millis(2000)));
    assert_eq!(error.retry_at, Some(NOW));
    assert_eq!(
        error.lock_tick.as_ref().map(|t| t.id.as_str()),
        Some("tick_1")
    );
    assert_eq!(error.lock_handoffs.len(), 1);
}

#[tokio::test]
async fn run_already_started() {
    let api = Api::start().await;
    api.reply(json_response(409, json!({"code": "run-already-started"})));
    let error = api
        .call(json!({"method": "events.create", "input": {
            "runId": RUN, "event": {"eventType": "run_started", "specVersion": 9, "data": {
                "workflowName": "wf", "input": "ZGV2bA==", "deploymentId": "dpl_1"}},
        }}))
        .await
        .unwrap_err();
    assert_eq!(error.sentinel, "run_already_started");
    let request = api.request();
    assert!(
        request
            .url
            .ends_with("/v5/runs/wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX/events/run_started")
    );
    let meta = meta_of(&request.body);
    assert_eq!(
        field(&meta, "executorSpecVersion"),
        Some(&Value::Integer(11.into()))
    );
    assert_eq!(field(&meta, "skipPreload"), Some(&Value::Bool(true)));
    assert_eq!(field(&meta, "remoteRefBehavior"), Some(&text("resolve")));
}

#[tokio::test]
async fn hook_not_found() {
    let api = Api::start().await;
    api.reply(json_response(404, json!({"code": "hook-not-found"})));
    let error = api
        .call(json!({"method": "events.create", "input": {
            "runId": RUN,
            "event": {"eventType": "hook_disposed", "specVersion": 9, "correlationId": "hook_1"},
        }}))
        .await
        .unwrap_err();
    assert_eq!(error.sentinel, "hook_not_found");
}

/// A delivery to a hook another run took the token of names the token and
/// the run and hook that took it.
#[tokio::test]
async fn hook_force_claimed() {
    let api = Api::start().await;
    api.reply(json_response(
        409,
        json!({"code": "hook-force-claimed", "claimedBy": {"runId": "wrun_b", "hookId": "hook_b"}}),
    ));
    let error = api
        .call(json!({"method": "events.create", "input": {
            "runId": RUN,
            "event": {"eventType": "hook_received", "specVersion": 11, "correlationId": "hook_1",
                      "data": {"token": "tok_1", "payload": "AQID"}},
        }}))
        .await
        .unwrap_err();
    assert_eq!(error.sentinel, "hook_force_claimed");
    assert_eq!(error.token.as_deref(), Some("tok_1"));
    assert_eq!(error.conflicting_run_id, Some("wrun_b".into()));
    assert_eq!(error.claimed_by_hook_id, Some(Box::new("hook_b".into())));
}

#[tokio::test]
async fn batch() {
    let api = Api::start().await;
    let ok = map(vec![
        ("status", Value::Integer(200.into())),
        ("event", event_entity("evnt_4")),
    ]);
    let conflict = map(vec![
        ("status", Value::Integer(409.into())),
        ("error", text("entity-conflict")),
        ("message", text("exists")),
    ]);
    api.reply(cbor_response(
        200,
        &map(vec![("results", Value::Array(vec![ok, conflict]))]),
    ));
    let Ok(WorldResult::EventBatch(batch)) = api
        .call(json!({"method": "events.createBatch", "input": {
            "runId": RUN, "inBand": true, "expectedSeqInBand": 3, "eventCount": 6,
            "events": [
                {"eventType": "step_created", "specVersion": 9, "correlationId": "step_1",
                 "data": {"stepName": "a", "workflowName": "wf", "input": "AQID"}},
                {"eventType": "step_created", "specVersion": 9, "correlationId": "step_2",
                 "data": {"stepName": "b", "input": "AQID"}},
            ],
        }}))
        .await
    else {
        panic!("expected a batch");
    };
    assert!(batch.results[0].is_ok());
    assert_eq!(
        batch.results[1].as_ref().unwrap_err().sentinel,
        "entity_conflict"
    );
    let request = api.request();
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

    let error = api
        .call(
            json!({"method": "events.createBatch", "input": {"runId": RUN, "events": [
                {"eventType": "hook_received", "specVersion": 9, "correlationId": "hook_1", "data": {}},
            ]}}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, WorldErrorCode::InvalidArgument);
    assert_eq!(api.requests().len(), 1);
}

#[tokio::test]
async fn lock_ticks() {
    let api = Api::start().await;
    api.reply(cbor_response(
        200,
        &map(vec![
            (
                "lockHandoffs",
                Value::Array(vec![map(vec![
                    ("runId", text(RUN)),
                    ("correlationId", text("lock_1")),
                    ("fencingToken", Value::Integer(3.into())),
                ])]),
            ),
            ("next", map(vec![("at", Value::Integer(5_000.into()))])),
        ]),
    ));
    let Ok(WorldResult::LockTick(result)) = api
        .call(json!({"method": "locks.tick", "input": {"id": "lock:a", "deploymentId": "dpl_1"}}))
        .await
    else {
        panic!("a lock tick result");
    };
    let request = api.request();
    assert_eq!(request.method, Method::Post);
    assert_eq!(request.url, "/v1/workflow/v5/lock-ticks");
    assert_eq!(request.header("content-type"), Some("application/cbor"));
    let body: Value = ciborium::de::from_reader(request.body.as_slice()).unwrap();
    assert_eq!(field(&body, "id"), Some(&text("lock:a")));
    assert_eq!(field(&body, "deploymentId"), Some(&text("dpl_1")));
    assert_eq!(result.lock_handoffs.len(), 1);
    assert_eq!(result.lock_handoffs[0].fencing_token, 3);
    let next = result.next.unwrap();
    assert_eq!((next.id.as_str(), next.at), ("lock:a", Timestamp(5_000)));
}

#[tokio::test]
async fn stream_writes_send_pages_of_chunks() {
    let api = Api::start().await;
    api.reply(json_response(200, json!({})));
    api.reply(json_response(200, json!({})));
    let chunks: Vec<String> = (0..1001)
        .map(|i| if i == 0 { "AQI=".into() } else { "".into() })
        .collect();
    let result = api
        .call(json!({"method": "streams.writeMulti", "input": {
            "runId": RUN, "name": "out/1", "chunks": chunks,
        }}))
        .await;
    assert!(matches!(result, Ok(WorldResult::Done)));
    let requests = api.requests();
    let first = &requests[0];
    assert_eq!(first.method, Method::Put);
    assert_eq!(
        first.url,
        format!("/v1/workflow/v2/runs/{RUN}/stream/out%2F1")
    );
    assert_eq!(first.header("x-stream-multi"), Some("true"));
    // Each chunk is its big-endian u32 length and its bytes.
    assert_eq!(&first.body[..6], &[0, 0, 0, 2, 1, 2]);
    assert_eq!(first.body.len(), 6 + 999 * 4);
    assert_eq!(requests[1].body, vec![0, 0, 0, 0]);
    assert_eq!(requests.len(), 2);
}

#[tokio::test]
async fn hooks_by_token() {
    let api = Api::start().await;
    api.reply(json_response(
        200,
        json!({"runId": RUN, "hookId": "hook_1", "token": "tok en", "ownerId": "o",
               "projectId": "p", "environment": "production", "createdAt": "2025-03-26T10:15:05.076Z",
               "specVersion": 9}),
    ));
    api.reply(json_response(404, json!({})));
    let hook = api.world.hook_of_token("tok en").await.unwrap();
    assert_eq!(hook.hook_id.as_str(), "hook_1");
    assert_eq!(hook.created_at, NOW);
    let request = &api.requests()[0];
    assert_eq!(request.method, Method::Get);
    assert_eq!(request.url, "/v1/workflow/v2/hooks/by-token?token=tok%20en");
    let missing = api.world.hook_of_token("tok en").await.unwrap_err();
    assert_eq!(missing.code, WorldErrorCode::NotFound);
}

#[tokio::test]
async fn other_calls_are_unimplemented() {
    let api = Api::start().await;
    let error = api
        .call(
            json!({"method": "runs.getEncryptionKey", "input": {"runId": RUN, "deploymentId": "dpl_1"}}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, WorldErrorCode::Unimplemented);
    assert!(api.requests().is_empty());
}

fn operation(call: serde_json::Value) -> Operation {
    let call: WorldCall = serde_json::from_value(call).expect("a World call");
    let project = super::ProjectConfig {
        project_id: "prj_1".into(),
        team_id: "team_1".into(),
        ..Default::default()
    };
    Operation::new(
        RequestConfig::proxy("", &project, Some("token"), 9),
        call,
        NOW,
    )
}

fn runs_get() -> serde_json::Value {
    json!({"method": "runs.get", "input": {"runId": RUN}})
}

fn step_created(in_band: Option<u64>) -> serde_json::Value {
    let mut options = json!({});
    if let Some(count) = in_band {
        options["inBand"] = true.into();
        options["expectedSeqInBand"] = count.into();
    }
    json!({"method": "events.create", "input": {
        "runId": RUN,
        "event": {"eventType": "step_created", "specVersion": 9, "correlationId": "step_1",
                  "data": {"stepName": "a", "input": "AQID"}},
        "options": options,
    }})
}

/// A run as `runs.get` answers it.
fn run() -> Value {
    map(vec![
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
    ])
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
