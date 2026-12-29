//! The client calls against a scripted API answering as Vercel's workflow
//! API does.

use ciborium::value::Value;
use serde_json::json;
use workflow_sdk_rs_protocol::client::{ClientResult, DeleteDataOutcome};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::WorldErrorCode;

use crate::worlds::vercel::backend::Method;
use crate::worlds::vercel::testing::{
    Api, RUN, cbor_response, date, end, frames_response, json_response, map, step_created_meta,
    text,
};

const NOW: Timestamp = Timestamp(1_742_984_105_076);

#[tokio::test]
async fn runs_list_reads_a_page() {
    let api = Api::start().await;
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
    api.reply(cbor_response(
        200,
        &map(vec![
            ("data", Value::Array(vec![run])),
            ("cursor", text("next")),
            ("hasMore", Value::Bool(true)),
        ]),
    ));
    let Ok(ClientResult::Runs(page)) = api
        .client(json!({"method": "runs.list", "input": {
            "workflowName": "wf", "status": ["running"],
            "pagination": {"limit": 2, "sortOrder": "asc"}, "resolveData": "none",
        }}))
        .await
    else {
        panic!("expected a page of runs");
    };
    let request = api.request();
    assert_eq!(
        request.url,
        "/v1/workflow/v2/runs?workflowName=wf&status=running&limit=2&sortOrder=asc&remoteRefBehavior=lazy"
    );
    assert_eq!(request.header("accept"), Some("application/cbor"));
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].input, None);
    assert_eq!(page.cursor.as_deref(), Some("next"));
    assert!(page.has_more);
}

#[tokio::test]
async fn runs_list_refuses_several_statuses() {
    let api = Api::start().await;
    let error = api
        .client(json!({"method": "runs.list", "input": {"status": ["running", "pending"]}}))
        .await
        .unwrap_err();
    assert_eq!(error.code, WorldErrorCode::InvalidArgument);
    assert_eq!(error.sentinel, "INVALID_ARGUMENT");
    assert_eq!(
        error.message,
        "listWorkflowRuns: status does not support an array of statuses on world-vercel yet; pass a single status"
    );
    assert!(api.requests().is_empty());
}

#[tokio::test]
async fn events_by_correlation_id_keep_the_run() {
    let api = Api::start().await;
    let mut other = step_created_meta("evnt_3");
    if let Value::Map(entries) = &mut other {
        entries[0].1 = text("wrun_other");
    }
    api.reply(frames_response(
        &[
            (step_created_meta("evnt_2"), b"devl".to_vec()),
            (other, b"devl".to_vec()),
        ],
        &end(false, Some("eid:evnt_3"), None),
    ));
    let Ok(ClientResult::CorrelatedEvents(page)) = api
        .client(json!({"method": "events.listByCorrelationId", "input": {
            "runId": RUN, "correlationId": "step_1",
        }}))
        .await
    else {
        panic!("expected a page");
    };
    assert_eq!(
        api.request().url,
        format!(
            "/v1/workflow/v4/events?correlationId=step_1&runId={RUN}&remoteRefBehavior=resolve"
        )
    );
    let ids: Vec<String> = page.data.iter().map(|e| e.event_id.to_string()).collect();
    assert_eq!(ids, ["evnt_2"]);
    assert_eq!(page.cursor.as_deref(), Some("eid:evnt_3"));
}

#[tokio::test]
async fn set_attributes() {
    let call = json!({"method": "runs.setAttributes", "input": {
        "runId": RUN, "changes": [{"key": "team", "value": "a"}],
    }});
    let api = Api::start().await;
    api.reply(cbor_response(
        200,
        &map(vec![("attributes", map(vec![("team", text("a"))]))]),
    ));
    let Ok(ClientResult::Attributes(attributes)) = api.client(call.clone()).await else {
        panic!("expected attributes");
    };
    assert_eq!(attributes.get("team").map(String::as_str), Some("a"));
    let request = api.request();
    assert_eq!(request.method, Method::Post);
    assert_eq!(
        request.url,
        format!("/v1/workflow/v2/runs/{RUN}/attributes")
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

    api.reply(json_response(404, json!({})));
    let error = api.client(call).await.unwrap_err();
    assert_eq!(error.sentinel, "run_not_found");
}

#[tokio::test]
async fn delete_data_maps_purge_outcomes() {
    let other = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY";
    let count = |n: u64| Value::Integer(n.into());
    let api = Api::start().await;
    api.reply(cbor_response(
        200,
        &map(vec![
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
        ]),
    ));
    let Ok(ClientResult::DeletedData(result)) = api
        .client(json!({"method": "runs.deleteDataMany", "input": {"runIds": [RUN, other]}}))
        .await
    else {
        panic!("expected a result");
    };
    assert_eq!(api.request().url, "/v1/workflow/v4/runs/purge");
    assert_eq!(result.summary.deleted, 1);
    assert_eq!(result.summary.skipped, 1);
    assert_eq!(result.results[0].run_id.as_str(), RUN);
    assert_eq!(result.results[0].outcome, DeleteDataOutcome::Deleted);
    assert_eq!(result.results[1].outcome, DeleteDataOutcome::Skipped);

    let error = api
        .client(json!({"method": "runs.deleteDataMany", "input": {"runIds": [RUN, RUN]}}))
        .await
        .unwrap_err();
    assert_eq!(error.code, WorldErrorCode::InvalidArgument);
}

#[tokio::test]
async fn streams() {
    let api = Api::start().await;
    let chunk = map(vec![
        ("index", Value::Integer(4.into())),
        ("data", Value::Bytes(b"hi".to_vec())),
    ]);
    api.reply(cbor_response(
        200,
        &map(vec![
            ("data", Value::Array(vec![chunk])),
            ("cursor", Value::Null),
            ("hasMore", Value::Bool(false)),
            ("done", Value::Bool(true)),
        ]),
    ));
    let Ok(ClientResult::StreamChunks(page)) = api
        .client(json!({"method": "streams.getChunks", "input": {
            "runId": RUN, "name": "out", "limit": 10, "cursor": "c1",
        }}))
        .await
    else {
        panic!("expected chunks");
    };
    assert_eq!(
        api.request().url,
        format!("/v1/workflow/v2/runs/{RUN}/streams/out/chunks?limit=10&cursor=c1")
    );
    assert_eq!(page.data[0].index, 4);
    assert_eq!(page.data[0].data.as_bytes(), b"hi");
    assert!(page.done && page.cursor.is_none());

    let error = api
        .client(json!({"method": "streams.getChunks", "input": {
            "runId": RUN, "name": "out", "startIndex": -1,
        }}))
        .await
        .unwrap_err();
    assert_eq!(error.code, WorldErrorCode::Unimplemented);

    let api = Api::start().await;
    api.reply(json_response(200, json!(["out"])));
    let Ok(ClientResult::StreamNames(names)) = api
        .client(json!({"method": "streams.list", "input": {"runId": RUN}}))
        .await
    else {
        panic!("expected names");
    };
    assert!(
        api.request()
            .url
            .ends_with(&format!("/v2/runs/{RUN}/streams"))
    );
    assert_eq!(names, ["out"]);

    // A close that meets a server failure is sent again.
    let api = Api::start().await;
    api.reply(json_response(503, json!({})));
    api.reply(json_response(200, json!({})));
    api.client(json!({"method": "streams.close", "input": {"runId": RUN, "name": "out"}}))
        .await
        .unwrap();
    let requests = api.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].method, Method::Put);
    assert_eq!(requests[0].header("x-stream-done"), Some("true"));
    assert_eq!(
        requests[0].url,
        format!("/v1/workflow/v2/runs/{RUN}/stream/out")
    );
}

#[tokio::test]
async fn analytics() {
    let api = Api::start().await;
    api.reply(json_response(400, json!({})));
    let _ = api
        .client(json!({"method": "analytics.runs.list", "input": {
            "status": "completed", "startTime": 0, "endTime": 1000,
            "attributes": {"team": "a"}, "pagination": {"limit": 5},
        }}))
        .await;
    assert_eq!(
        api.request().url,
        "/v1/workflow/v2/analytics/runs?status=completed&startTime=1970-01-01T00%3A00%3A00.000Z&endTime=1970-01-01T00%3A00%3A01.000Z&attributes=%7B%22team%22%3A%22a%22%7D&limit=5"
    );

    let error = api
        .client(json!({"method": "analytics.steps.list", "input": {"runId": "wrun_1"}}))
        .await
        .unwrap_err();
    assert_eq!(error.sentinel, "INVALID_ARGUMENT");
    assert!(
        error
            .message
            .starts_with("analytics.steps.list: runId must be")
    );

    let error = api
        .client(json!({"method": "analytics.waits.list", "input": {
            "runId": RUN, "pagination": {"limit": 1001},
        }}))
        .await
        .unwrap_err();
    assert_eq!(
        error.message,
        "analytics.waits.list: pagination.limit must be an integer between 1 and 1000 (received 1001)"
    );

    let api = Api::start().await;
    api.reply(cbor_response(
        200,
        &map(vec![
            ("runId", text(RUN)),
            ("status", text("completed")),
            ("workflowName", text("wf")),
            ("deploymentId", text("dpl_1")),
            ("createdAt", text("2025-03-26T10:15:05.076Z")),
            ("updatedAt", text("2025-03-26T10:15:05.076Z")),
        ]),
    ));
    let Ok(ClientResult::AnalyticsRun(run)) = api
        .client(json!({"method": "analytics.runs.get", "input": {"runId": RUN}}))
        .await
    else {
        panic!("expected a run");
    };
    assert_eq!(run.created_at, NOW);
}

#[tokio::test]
async fn analytics_are_served_through_the_world_and_its_rpc() {
    use crate::worlds::{AnalyticsRunsGetInput, World};

    let run = || {
        cbor_response(
            200,
            &map(vec![
                ("runId", text(RUN)),
                ("status", text("completed")),
                ("workflowName", text("wf")),
                ("deploymentId", text("dpl_1")),
                ("createdAt", text("2025-03-26T10:15:05.076Z")),
                ("updatedAt", text("2025-03-26T10:15:05.076Z")),
            ]),
        )
    };
    let api = Api::start().await;
    assert!(api.world.features().analytics);
    api.reply(run());
    let analytics = api.world.analytics().expect("the World serves analytics");
    let read = analytics
        .runs()
        .get(AnalyticsRunsGetInput { run_id: RUN.into() })
        .await
        .unwrap();
    assert_eq!(read.created_at, NOW);

    // The RPC serves them too.
    api.reply(run());
    let call = map(vec![("runId", text(RUN))]);
    let mut body = Vec::new();
    ciborium::into_writer(&call, &mut body).unwrap();
    let request = http::Request::post("/rpc/analytics.runs.get")
        .header("content-type", "application/cbor")
        .body(bytes::Bytes::from(body))
        .unwrap();
    let mut response = crate::rpc::Server::new(api.world.clone())
        .handle(request)
        .await;
    let body = futures_util::StreamExt::next(response.body_mut()).await;
    let answer: Value = ciborium::from_reader(body.unwrap().unwrap().as_ref()).unwrap();
    let Value::Map(answer) = answer else {
        panic!("{answer:?}");
    };
    let output = answer
        .iter()
        .find(|(key, _)| key == &text("output"))
        .map(|(_, output)| output);
    assert!(output.is_some(), "{answer:?}");
}
