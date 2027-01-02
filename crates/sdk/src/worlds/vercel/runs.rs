//! The World's runs, and the optional members as `@workflow/world-vercel`
//! serves them: `runs.getMany` reads each distinct run once,
//! `runs.waitForTerminalStatus` long-polls `GET /v2/runs/{id}/status`, and
//! `runs.cancelMany` cancels up to 500 runs with `POST /v4/runs/cancel`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;

use ciborium::value::Value;
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::world::WorldErrorCode;

use super::VercelWorld;
use super::backend::{Method, Request, component};
use super::errors::{self, refusal};
use super::storage::{body_value, entity};
use crate::runtime::now;
use crate::wire::cbor_x::{self, field, normalize, take_field};
use crate::worlds::{
    BULK_CANCEL_MAX_RUN_IDS, BoxFuture, BulkCancelWorkflowRunsResult, DeleteRunsDataResult,
    PaginatedResponse, ResolveData, Run, Runs, RunsCancelManyInput, RunsDeleteDataManyInput,
    RunsGetInput, RunsGetManyInput, RunsListInput, RunsSetAttributesInput,
    RunsWaitForTerminalStatusInput, WorldError,
};

/// The headroom kept between the wait the server is asked to hold and the
/// request's own timeout, so the wait ends as a response.
const WAIT_TIMEOUT_HEADROOM_MS: u64 = 10_000;

/// How long a long poll the backend could not hold is not tried again
/// against the same base URL.
const LONG_POLL_UNSUPPORTED_TTL_MS: i64 = 5 * 60 * 1000;

/// The longest cancel reason, in characters.
const CANCEL_REASON_MAX_LENGTH: usize = 512;

/// Until when the long poll is not tried, by base URL: one process may
/// hold Worlds of backends on different versions.
static LONG_POLL_UNSUPPORTED: Mutex<BTreeMap<String, i64>> = Mutex::new(BTreeMap::new());

/// Why a long poll failed.
enum PollError {
    /// The backend answered with this status.
    Status(u16, WorldError),
    /// No response came.
    Failed(WorldError),
    /// The answer did not decode.
    Other(WorldError),
}

impl PollError {
    /// Whether the long poll is not usable against this backend, rather
    /// than something the caller needs to see: a missing route
    /// (404, 405, 501), or a hold that did not survive (504, a timeout or
    /// a lost connection).
    fn unusable(&self) -> bool {
        match self {
            PollError::Status(status, _) => matches!(status, 404 | 405 | 501 | 504),
            PollError::Failed(_) => true,
            PollError::Other(_) => false,
        }
    }

    fn error(self) -> WorldError {
        match self {
            PollError::Status(_, error) | PollError::Failed(error) | PollError::Other(error) => {
                error
            }
        }
    }
}

impl Runs for VercelWorld {
    fn get(&self, input: RunsGetInput) -> BoxFuture<'_, Result<Run, WorldError>> {
        Box::pin(self.get_run(input))
    }

    fn list(
        &self,
        input: RunsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Run>, WorldError>> {
        Box::pin(self.list_runs(input))
    }

    fn get_many(
        &self,
        input: RunsGetManyInput,
    ) -> BoxFuture<'_, Result<Vec<Option<Run>>, WorldError>> {
        self.get_runs(input)
    }

    fn wait_for_terminal_status(
        &self,
        input: RunsWaitForTerminalStatusInput,
    ) -> BoxFuture<'_, Result<Run, WorldError>> {
        self.wait_run(input)
    }

    fn cancel_many(
        &self,
        input: RunsCancelManyInput,
    ) -> BoxFuture<'_, Result<BulkCancelWorkflowRunsResult, WorldError>> {
        self.cancel_runs(input)
    }

    fn set_attributes(
        &self,
        input: RunsSetAttributesInput,
    ) -> BoxFuture<'_, Result<BTreeMap<String, String>, WorldError>> {
        Box::pin(self.set_run_attributes(input))
    }

    fn delete_data_many(
        &self,
        input: RunsDeleteDataManyInput,
    ) -> BoxFuture<'_, Result<DeleteRunsDataResult, WorldError>> {
        Box::pin(self.delete_runs_data(input))
    }
}

impl VercelWorld {
    /// `runs.getMany`: reads each distinct run once, concurrently, and
    /// answers one per ID in their order, `None` for a run that does not
    /// exist.
    pub(super) fn get_runs(
        &self,
        input: RunsGetManyInput,
    ) -> BoxFuture<'_, Result<Vec<Option<Run>>, WorldError>> {
        Box::pin(async move {
            let unique: Vec<RunId> = {
                let mut seen = BTreeSet::new();
                input
                    .run_ids
                    .iter()
                    .filter(|id| seen.insert(*id))
                    .cloned()
                    .collect()
            };
            let reads = unique
                .iter()
                .map(|id| self.plain_read(id, input.resolve_data));
            let mut by_id = HashMap::new();
            for (id, read) in unique
                .iter()
                .zip(futures_util::future::join_all(reads).await)
            {
                match read {
                    Ok(run) => {
                        by_id.insert(id, run);
                    }
                    Err(error) if error.code == WorldErrorCode::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
            Ok(input
                .run_ids
                .iter()
                .map(|id| by_id.get(id).cloned())
                .collect())
        })
    }

    /// `runs.waitForTerminalStatus`: asks the backend to hold the read
    /// until the run ends or the wait passes, the wait clamped under the
    /// request timeout. A wait of zero, or a backend that could not hold
    /// one in the last five minutes, reads the run at once. A backend
    /// without the route, or one that drops the hold, is read the plain
    /// way, which fails as `runs.get` does for a run that does not exist.
    pub(super) fn wait_run(
        &self,
        input: RunsWaitForTerminalStatusInput,
    ) -> BoxFuture<'_, Result<Run, WorldError>> {
        Box::pin(async move {
            let budget = (self.inner.request_timeout.as_millis() as u64)
                .saturating_sub(WAIT_TIMEOUT_HEADROOM_MS);
            let wait_ms = (input.timeout.as_millis() as u64).min(budget);
            let base_url = self.request_config().base_url;
            let suppressed = LONG_POLL_UNSUPPORTED
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(&base_url)
                .is_some_and(|until| now().0 < *until);
            if wait_ms == 0 || suppressed {
                return self.plain_read(&input.run_id, input.resolve_data).await;
            }
            match self
                .long_poll(&input.run_id, input.resolve_data, wait_ms)
                .await
            {
                Ok(run) => Ok(run),
                Err(error) if error.unusable() => {
                    let run = self.plain_read(&input.run_id, input.resolve_data).await?;
                    LONG_POLL_UNSUPPORTED
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(base_url, now().0 + LONG_POLL_UNSUPPORTED_TTL_MS);
                    Ok(run)
                }
                Err(error) => Err(error.error()),
            }
        })
    }

    /// Reads a run with `runs.get`, without its payloads unless
    /// `resolve_data` asks for them.
    async fn plain_read(&self, id: &RunId, resolve_data: ResolveData) -> Result<Run, WorldError> {
        let input = RunsGetInput {
            run_id: id.clone(),
            resolve_data,
        };
        self.get_run(input).await
    }

    /// One `GET /v2/runs/{id}/status` holding for `wait_ms`.
    async fn long_poll(
        &self,
        id: &RunId,
        resolve_data: ResolveData,
        wait_ms: u64,
    ) -> Result<Run, PollError> {
        let config = self.request_config();
        let lazy = resolve_data.is_none();
        let mut headers = config.headers.clone();
        headers.push(("Accept".into(), "application/cbor".into()));
        headers.push(("X-Request-Time".into(), now().0.to_string()));
        let request = Request {
            method: Method::Get,
            url: format!(
                "{}/v2/runs/{}/status?remoteRefBehavior={}&waitMs={wait_ms}",
                config.base_url,
                component(id.as_str()),
                if lazy { "lazy" } else { "resolve" },
            ),
            headers,
            body: Vec::new(),
        };
        let response = match self.send(&request).await {
            Ok(response) => response,
            Err(failure) => {
                let error = errors::failure(failure.kind, &failure.message);
                return Err(PollError::Failed(error));
            }
        };
        if !(200..300).contains(&response.status) {
            let error = refusal(&response, "GET /v2/runs/status", now()).error;
            return Err(PollError::Status(response.status, error));
        }
        let mut value = normalize(body_value(&response).map_err(PollError::Other)?);
        if lazy {
            // A lazy read carries references in place of the payloads.
            for name in [
                "input",
                "output",
                "inputRef",
                "outputRef",
                "dynamicWorkflowCode",
            ] {
                take_field(&mut value, name);
            }
        }
        let mut run: Run = entity(value, "run").map_err(PollError::Other)?;
        if lazy {
            run.strip_data();
        }
        Ok(run)
    }

    /// `runs.cancelMany`: `POST /v4/runs/cancel` with 1 to 500 distinct run
    /// IDs. The backend answers one result per run, which are returned in
    /// the order the IDs were given; an answer that is not exactly one per
    /// ID fails.
    pub(super) fn cancel_runs(
        &self,
        input: RunsCancelManyInput,
    ) -> BoxFuture<'_, Result<BulkCancelWorkflowRunsResult, WorldError>> {
        Box::pin(async move {
            let ids = input.run_ids;
            if ids.is_empty() || ids.len() > BULK_CANCEL_MAX_RUN_IDS {
                return Err(errors::invalid(format!(
                    "runIds must hold from 1 to {BULK_CANCEL_MAX_RUN_IDS} IDs"
                )));
            }
            if ids.iter().collect::<BTreeSet<_>>().len() != ids.len() {
                return Err(errors::invalid("runIds must not contain duplicates".into()));
            }
            if let Some(reason) = &input.cancel_reason
                && reason.chars().count() > CANCEL_REASON_MAX_LENGTH
            {
                return Err(errors::invalid(format!(
                    "cancelReason must be at most {CANCEL_REASON_MAX_LENGTH} characters"
                )));
            }
            let text = |text: &str| Value::Text(text.to_owned());
            let mut body = vec![(
                text("runIds"),
                Value::Array(ids.iter().map(|id| text(id.as_str())).collect()),
            )];
            if let Some(reason) = &input.cancel_reason {
                body.push((text("cancelReason"), text(reason)));
            }
            let mut bytes = Vec::new();
            cbor_x::encode(&Value::Map(body), &mut bytes);
            let config = self.request_config();
            let mut headers = config.headers.clone();
            headers.push(("Accept".into(), "application/cbor".into()));
            headers.push(("Content-Type".into(), "application/cbor".into()));
            headers.push(("X-Request-Time".into(), now().0.to_string()));
            let request = Request {
                method: Method::Post,
                url: format!("{}/v4/runs/cancel", config.base_url),
                headers,
                body: bytes,
            };
            let response = self
                .send(&request)
                .await
                .map_err(|failure| errors::failure(failure.kind, &failure.message))?;
            if !(200..300).contains(&response.status) {
                return Err(refusal(&response, "POST /v4/runs/cancel", now()).error);
            }
            let value = normalize(body_value(&response)?);
            if field(&value, "results").is_none() {
                return Err(errors::world_error(
                    "SCHEMA_VALIDATION",
                    "bulk cancel response has no results".into(),
                ));
            }
            let answer: BulkCancelWorkflowRunsResult = value.deserialized().map_err(|error| {
                errors::world_error(
                    "SCHEMA_VALIDATION",
                    format!("invalid bulk cancel response: {error}"),
                )
            })?;
            let count = answer.results.len();
            let mut by_id: HashMap<RunId, _> = answer
                .results
                .into_iter()
                .map(|result| (result.run_id.clone(), result))
                .collect();
            let bijection = by_id.len() == count
                && count == ids.len()
                && ids.iter().all(|id| by_id.contains_key(id));
            if !bijection {
                return Err(errors::world_error(
                    "",
                    format!(
                        "Bulk cancel response did not contain exactly one result per requested run ID (requested {}, received {count}).",
                        ids.len()
                    ),
                ));
            }
            let results = ids
                .iter()
                .map(|id| by_id.remove(id).expect("checked above"))
                .collect();
            Ok(BulkCancelWorkflowRunsResult {
                summary: answer.summary,
                results,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ciborium::value::Value;
    use serde_json::json;
    use workflow_sdk_rs_protocol::client::ResolveData;
    use workflow_sdk_rs_protocol::ids::RunId;
    use workflow_sdk_rs_protocol::status::Status;
    use workflow_sdk_rs_protocol::world::WorldErrorCode;

    use crate::worlds::vercel::backend::Method;
    use crate::worlds::vercel::testing::{
        Api, RUN, Reply, cbor_response, date, json_response, map, text,
    };
    use crate::worlds::{
        CancelOutcome, RunsCancelManyInput, RunsGetManyInput, RunsWaitForTerminalStatusInput,
        Storage,
    };

    fn run(id: &str, status: &str) -> Value {
        map(vec![
            ("runId", text(id)),
            ("status", text(status)),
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

    const OTHER: &str = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWY";

    #[tokio::test]
    async fn get_many_reads_each_run_once_in_order() {
        let api = Api::start().await;
        api.reply(cbor_response(200, &run(RUN, "running")));
        let runs = api
            .world
            .runs()
            .get_many(RunsGetManyInput {
                run_ids: vec![RunId(RUN.into()), RunId(RUN.into())],
                resolve_data: ResolveData::None,
            })
            .await
            .unwrap();
        assert_eq!(runs.len(), 2);
        let first = runs[0].as_ref().unwrap();
        assert_eq!(first.run_id.as_str(), RUN);
        assert!(first.input.is_none());
        assert_eq!(runs[1].as_ref().unwrap().run_id.as_str(), RUN);
        assert_eq!(api.requests().len(), 1);

        api.reply(json_response(404, json!({"message": "not found"})));
        let runs = api
            .world
            .runs()
            .get_many(RunsGetManyInput {
                run_ids: vec![RunId(OTHER.into())],
                resolve_data: ResolveData::All,
            })
            .await
            .unwrap();
        assert_eq!(runs, vec![None]);
    }

    #[tokio::test]
    async fn wait_long_polls_the_status_route() {
        let api = Api::start().await;
        api.reply(cbor_response(200, &run(RUN, "completed")));
        let run = api
            .world
            .runs()
            .wait_for_terminal_status(RunsWaitForTerminalStatusInput {
                run_id: RunId(RUN.into()),
                timeout: Duration::from_secs(120),
                resolve_data: ResolveData::None,
            })
            .await
            .unwrap();
        assert_eq!(run.status, Status::Completed);
        assert!(run.input.is_none());
        let request = api.request();
        assert_eq!(request.method, Method::Get);
        assert!(
            request.url.ends_with(&format!(
                "/v2/runs/{RUN}/status?remoteRefBehavior=lazy&waitMs=50000"
            )),
            "{}",
            request.url
        );
    }

    #[tokio::test]
    async fn a_backend_without_the_route_is_read_plainly_and_not_polled_again() {
        let api = Api::start().await;
        api.reply(json_response(404, json!({"message": "no route"})));
        api.reply(cbor_response(200, &run(RUN, "running")));
        api.reply(cbor_response(200, &run(RUN, "running")));
        let wait = || RunsWaitForTerminalStatusInput {
            run_id: RunId(RUN.into()),
            timeout: Duration::from_secs(1),
            resolve_data: ResolveData::All,
        };
        let run = api
            .world
            .runs()
            .wait_for_terminal_status(wait())
            .await
            .unwrap();
        assert_eq!(run.status, Status::Running);
        assert!(run.input.is_some());
        api.world
            .runs()
            .wait_for_terminal_status(wait())
            .await
            .unwrap();
        let urls: Vec<String> = api.requests().into_iter().map(|r| r.url).collect();
        assert!(urls[0].contains("/status?remoteRefBehavior=resolve&waitMs=1000"));
        assert!(urls[1].ends_with(&format!("/v2/runs/{RUN}?remoteRefBehavior=resolve")));
        assert!(!urls[2].contains("/status"), "{urls:?}");
    }

    #[tokio::test]
    async fn a_missing_run_fails_the_wait_as_not_found() {
        let api = Api::start().await;
        api.reply(Reply::Close);
        api.reply(json_response(404, json!({"message": "not found"})));
        let error = api
            .world
            .runs()
            .wait_for_terminal_status(RunsWaitForTerminalStatusInput {
                run_id: RunId(RUN.into()),
                timeout: Duration::from_secs(1),
                resolve_data: ResolveData::None,
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, WorldErrorCode::NotFound);
    }

    #[tokio::test]
    async fn cancel_many_posts_the_ids_and_orders_the_results() {
        let api = Api::start().await;
        api.reply(json_response(
            200,
            json!({
                "summary": {"requested": 2, "cancelled": 1, "alreadyCancelled": 0,
                            "notCancellable": 0, "notFound": 1, "failed": 0},
                "results": [
                    {"runId": OTHER, "outcome": "not_found"},
                    {"runId": RUN, "outcome": "cancelled"},
                ],
            }),
        ));
        let result = api
            .world
            .runs()
            .cancel_many(RunsCancelManyInput {
                run_ids: vec![RunId(RUN.into()), RunId(OTHER.into())],
                cancel_reason: Some("cleanup".into()),
            })
            .await
            .unwrap();
        assert_eq!(result.results[0].run_id.as_str(), RUN);
        assert_eq!(result.results[0].outcome, CancelOutcome::Cancelled);
        assert_eq!(result.results[1].outcome, CancelOutcome::NotFound);
        assert_eq!(result.summary.cancelled, 1);
        let request = api.request();
        assert_eq!(request.method, Method::Post);
        assert!(request.url.ends_with("/v4/runs/cancel"));
        let body: Value = ciborium::de::from_reader(request.body.as_slice()).unwrap();
        assert_eq!(
            body,
            map(vec![
                ("runIds", Value::Array(vec![text(RUN), text(OTHER)])),
                ("cancelReason", text("cleanup")),
            ])
        );
    }

    #[tokio::test]
    async fn cancel_many_refuses_bad_input_and_answers_that_miss_a_run() {
        let api = Api::start().await;
        let runs = api.world.runs();
        for ids in [vec![], vec![RunId(RUN.into()), RunId(RUN.into())]] {
            let input = RunsCancelManyInput {
                run_ids: ids,
                cancel_reason: None,
            };
            let error = runs.cancel_many(input).await.unwrap_err();
            assert_eq!(error.code, WorldErrorCode::InvalidArgument);
        }
        api.reply(json_response(
            200,
            json!({
                "summary": {"requested": 2, "cancelled": 1, "alreadyCancelled": 0,
                            "notCancellable": 0, "notFound": 0, "failed": 0},
                "results": [{"runId": RUN, "outcome": "cancelled"}],
            }),
        ));
        let error = runs
            .cancel_many(RunsCancelManyInput {
                run_ids: vec![RunId(RUN.into()), RunId(OTHER.into())],
                cancel_reason: None,
            })
            .await
            .unwrap_err();
        assert!(error.message.contains("exactly one result"), "{error:?}");
    }
}
