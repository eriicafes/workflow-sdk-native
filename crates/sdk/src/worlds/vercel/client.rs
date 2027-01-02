//! The client calls of Vercel's World: the reads and admin writes of
//! `@workflow/world-vercel`'s `runs`, `steps`, `events`, `hooks`, `streams`
//! and `analytics`, over the same HTTP wire.
//!
//! Reads retry server failures and lost connections as the SDK's HTTP
//! agent does; writes are not retried, except a stream's close.
//!
//! `streams.getChunks` answers at once: Vercel's World does not hold a read
//! open, so a reader that asked to wait reads again. It reads from the
//! start or after a cursor only.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ciborium::value::Value;
use serde::Serialize;
use serde::de::DeserializeOwned;
use workflow_sdk_rs_protocol::client::DeleteDataSummary;
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::EventLogSnapshot;

use super::VercelWorld;
use super::backend::{Method, Request, Response, component, form};
use super::errors::{self, refusal};
use super::storage::{
    RequestConfig, body_value, entity, hook_entity, is_frames, read_frames, snapshot_headers,
};
use crate::runtime::now;
use crate::wire::cbor_x::{self, field, normalize, set_field, take_field, uint};
use crate::wire::format_iso;
use crate::worlds::{
    Analytics, AnalyticsAttributeKey, AnalyticsAttributes, AnalyticsAttributesListInput,
    AnalyticsEvent, AnalyticsEvents, AnalyticsEventsGetInput, AnalyticsEventsGetManyInput,
    AnalyticsEventsListByCorrelationIdInput, AnalyticsEventsListInput, AnalyticsHook,
    AnalyticsHooks, AnalyticsHooksGetInput, AnalyticsHooksListInput, AnalyticsRun, AnalyticsRuns,
    AnalyticsRunsGetInput, AnalyticsRunsListInput, AnalyticsStep, AnalyticsSteps,
    AnalyticsStepsGetInput, AnalyticsStepsListInput, AnalyticsWait, AnalyticsWaits,
    AnalyticsWaitsGetInput, AnalyticsWaitsListInput, BoxFuture, DeleteRunDataResult,
    DeleteRunsDataResult, Event, EventsListByCorrelationIdInput, Hook, Hooks, HooksGetByTokenInput,
    HooksGetInput, HooksListInput, PaginatedResponse, PaginationOptions, ResolveData, Run,
    RunsDeleteDataManyInput, RunsGetInput, RunsListInput, RunsSetAttributesInput, Step, Steps,
    StepsGetInput, StepsListInput, StreamChunksResponse, StreamInfoResponse, StreamWriteSession,
    Streamer, Streams, StreamsCloseInput, StreamsCreateWriteSessionInput, StreamsGetChunksInput,
    StreamsGetInfoInput, StreamsListInput, StreamsWriteMultiInput, WorldError,
};

/// The most run IDs one `runs.deleteDataMany` takes.
const DELETE_RUNS_DATA_MAX_RUN_IDS: usize = 100;

/// The largest page of the analytics lists that span runs.
const ANALYTICS_PAGE_LIMIT: u32 = 100;

/// The largest page of the analytics lists of one run.
const ANALYTICS_RUN_SCOPED_PAGE_LIMIT: u32 = 1000;

/// The most events one `analytics.events.getMany` reads.
const ANALYTICS_EVENTS_GET_MANY_LIMIT: usize = 100;

/// The most attribute pairs `analytics.runs.list` filters by.
const ANALYTICS_MAX_ATTRIBUTE_FILTERS: usize = 8;

/// The longest attribute key, in characters.
const ATTRIBUTE_KEY_MAX_LENGTH: usize = 256;

/// The longest attribute value, in UTF-8 bytes.
const ATTRIBUTE_VALUE_MAX_BYTES: usize = 256;

impl Steps for VercelWorld {
    fn get(&self, input: StepsGetInput) -> BoxFuture<'_, Result<Step, WorldError>> {
        Box::pin(async move {
            let strip = input.resolve_data.is_none();
            let mut query = Query::default();
            query.set("remoteRefBehavior", ref_behavior(input.resolve_data));
            let exchange = Exchange::get(
                format!(
                    "/v2/runs/{}/steps/{}{}",
                    component(input.run_id.as_str()),
                    component(input.step_id.as_str()),
                    query.string()
                ),
                "GET /v2/runs/steps",
            );
            Ok(self
                .exchange(exchange, |response| step(value_of(response)?, strip))
                .await?)
        })
    }

    fn list(
        &self,
        input: StepsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Step>, WorldError>> {
        Box::pin(async move {
            let strip = input.resolve_data.is_none();
            let mut query = Query::default();
            query.opt("cursor", nonempty(input.pagination.cursor.clone()));
            query.limit(input.pagination.limit);
            query.sort(&input.pagination);
            query.set("remoteRefBehavior", ref_behavior(input.resolve_data));
            let exchange = Exchange::get(
                format!(
                    "/v2/runs/{}/steps{}",
                    component(input.run_id.as_str()),
                    query.string()
                ),
                "GET /v2/runs/steps",
            );
            Ok(self
                .exchange(exchange, |response| {
                    page(value_of(response)?, |item| step(item, strip))
                })
                .await?)
        })
    }
}

impl Hooks for VercelWorld {
    fn get(&self, input: HooksGetInput) -> BoxFuture<'_, Result<Hook, WorldError>> {
        Box::pin(async move {
            let strip = input.resolve_data.is_none();
            let path = format!("/v2/hooks/{}", component(input.hook_id.as_str()));
            let exchange = Exchange::get(path, "GET /v2/hooks");
            Ok(self
                .exchange(exchange, |response| hook(value_of(response)?, strip))
                .await?)
        })
    }

    fn get_by_token(&self, input: HooksGetByTokenInput) -> BoxFuture<'_, Result<Hook, WorldError>> {
        Box::pin(async move {
            let mut hook = self.hook_of_token(&input.token).await?;
            if hook.resume_context.workflow_name.is_empty() {
                let run = self
                    .get_run(RunsGetInput {
                        run_id: hook.run_id.clone(),
                        resolve_data: ResolveData::None,
                    })
                    .await?;
                hook.resume_context.workflow_name = run.workflow_name;
                hook.resume_context.deployment_id = run.deployment_id;
                hook.resume_context.run_spec_version = run.spec_version;
            }
            if input.resolve_data.is_none() {
                hook.strip_data();
            }
            Ok(hook)
        })
    }

    fn list(
        &self,
        input: HooksListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Hook>, WorldError>> {
        Box::pin(async move {
            let strip = input.resolve_data.is_none();
            let mut query = Query::default();
            query.limit(input.pagination.limit);
            query.opt("cursor", nonempty(input.pagination.cursor.clone()));
            query.sort(&input.pagination);
            query.set("remoteRefBehavior", ref_behavior(input.resolve_data));
            query.opt(
                "runId",
                input
                    .run_id
                    .map(|run| run.as_str().to_owned())
                    .filter(|run| !run.is_empty()),
            );
            let exchange = Exchange::get(format!("/v2/hooks{}", query.string()), "GET /v2/hooks");
            Ok(self
                .exchange(exchange, |response| {
                    page(value_of(response)?, |item| hook(item, strip))
                })
                .await?)
        })
    }
}

impl Streamer for VercelWorld {
    fn streams(&self) -> &dyn Streams {
        self
    }
}

impl Streams for VercelWorld {
    fn write_multi(&self, input: StreamsWriteMultiInput) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move { self.write_stream(input).await })
    }

    fn close(&self, input: StreamsCloseInput) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            let exchange = Exchange {
                method: Method::Put,
                path: stream_path(input.run_id.as_str(), "stream", &input.name, ""),
                header: Some(("X-Stream-Done", "true")),
                body: None,
                operation: "PUT /v2/runs/stream",
            };
            Ok(self.exchange(exchange, |_| Ok(())).await?)
        })
    }

    fn get_chunks(
        &self,
        input: StreamsGetChunksInput,
    ) -> BoxFuture<'_, Result<StreamChunksResponse, WorldError>> {
        Box::pin(async move {
            let cursor = nonempty(input.cursor);
            if cursor.is_none() && input.start_index.is_some_and(|index| index != 0) {
                return Err(WorldError {
                    message: "streams.getChunks from a startIndex is not supported by world-vercel; read from the start or after a cursor".into(),
                    ..errors::unimplemented("streams.getChunks")
                });
            }
            let mut query = Query::default();
            query.opt("limit", input.limit.filter(|limit| *limit > 0));
            query.opt("cursor", cursor);
            let exchange = Exchange::get(
                stream_path(
                    input.run_id.as_str(),
                    "streams",
                    &input.name,
                    &format!("/chunks{}", query.string()),
                ),
                "GET /v2/runs/streams",
            );
            Ok(self
                .exchange(exchange, |response| parse(value_of(response)?, "chunks"))
                .await?)
        })
    }

    fn get_info(
        &self,
        input: StreamsGetInfoInput,
    ) -> BoxFuture<'_, Result<StreamInfoResponse, WorldError>> {
        Box::pin(async move {
            let path = stream_path(input.run_id.as_str(), "streams", &input.name, "/info");
            let exchange = Exchange::get(path, "GET /v2/runs/streams");
            Ok(self
                .exchange(exchange, |response| {
                    parse(value_of(response)?, "stream info")
                })
                .await?)
        })
    }

    fn list(&self, input: StreamsListInput) -> BoxFuture<'_, Result<Vec<String>, WorldError>> {
        Box::pin(async move {
            let path = format!("/v2/runs/{}/streams", component(input.run_id.as_str()));
            let exchange = Exchange {
                header: None,
                ..Exchange::get(path, "GET /v2/runs/streams")
            };
            let read = |response: &Response| {
                let names = body_value(response).map_err(|error| {
                    errors::stream_error(
                        response.status,
                        format!("Failed to parse stream list response: {}", error.message),
                    )
                })?;
                parse(names, "stream list")
            };
            self.exchange(exchange, read)
                .await
                .map_err(|fault| match fault.status {
                    Some(status) => {
                        errors::stream_error(status, format!("Failed to list streams: {status}"))
                    }
                    None => fault.error,
                })
        })
    }

    fn create_write_session(
        &self,
        input: StreamsCreateWriteSessionInput,
    ) -> BoxFuture<'_, Result<Option<Box<dyn StreamWriteSession>>, WorldError>> {
        Box::pin(async move { Ok(self.write_session(input)) })
    }
}

impl Analytics for VercelWorld {
    fn runs(&self) -> &dyn AnalyticsRuns {
        self
    }

    fn attributes(&self) -> &dyn AnalyticsAttributes {
        self
    }

    fn steps(&self) -> &dyn AnalyticsSteps {
        self
    }

    fn events(&self) -> &dyn AnalyticsEvents {
        self
    }

    fn hooks(&self) -> &dyn AnalyticsHooks {
        self
    }

    fn waits(&self) -> &dyn AnalyticsWaits {
        self
    }
}

impl AnalyticsRuns for VercelWorld {
    fn get(&self, input: AnalyticsRunsGetInput) -> BoxFuture<'_, Result<AnalyticsRun, WorldError>> {
        Box::pin(async move {
            check_run_id("analytics.runs.get", input.run_id.as_str())?;
            self.analyze(
                format!("/v2/analytics/runs/{}", component(input.run_id.as_str())),
                "analytics run",
            )
            .await
        })
    }

    fn list(
        &self,
        input: AnalyticsRunsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsRun>, WorldError>> {
        Box::pin(async move {
            let query = analytics_runs_query(input)?;
            self.analyze(
                format!("/v2/analytics/runs{}", query.string()),
                "analytics runs",
            )
            .await
        })
    }
}

impl AnalyticsAttributes for VercelWorld {
    fn list(
        &self,
        input: AnalyticsAttributesListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsAttributeKey>, WorldError>> {
        Box::pin(async move {
            let query = attributes_query(input)?;
            self.analyze(
                format!("/v2/analytics/attributes{}", query.string()),
                "analytics attributes",
            )
            .await
        })
    }
}

impl AnalyticsSteps for VercelWorld {
    fn get(
        &self,
        input: AnalyticsStepsGetInput,
    ) -> BoxFuture<'_, Result<AnalyticsStep, WorldError>> {
        Box::pin(async move {
            let method = "analytics.steps.get";
            check_run_id(method, input.run_id.as_str())?;
            check_id(method, "stepId", &["step"], input.step_id.as_str())?;
            self.analyze(
                format!(
                    "/v2/analytics/runs/{}/steps/{}",
                    component(input.run_id.as_str()),
                    component(input.step_id.as_str())
                ),
                "analytics step",
            )
            .await
        })
    }

    fn list(
        &self,
        input: AnalyticsStepsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsStep>, WorldError>> {
        Box::pin(async move {
            let method = "analytics.steps.list";
            check_run_id(method, input.run_id.as_str())?;
            let mut query = Query::default();
            query.pagination(method, &input.pagination, ANALYTICS_RUN_SCOPED_PAGE_LIMIT)?;
            self.analyze(
                format!(
                    "/v2/analytics/runs/{}/steps{}",
                    component(input.run_id.as_str()),
                    query.string()
                ),
                "analytics steps",
            )
            .await
        })
    }
}

impl AnalyticsEvents for VercelWorld {
    fn get(
        &self,
        input: AnalyticsEventsGetInput,
    ) -> BoxFuture<'_, Result<AnalyticsEvent, WorldError>> {
        Box::pin(async move {
            let method = "analytics.events.get";
            check_run_id(method, input.run_id.as_str())?;
            check_id(method, "eventId", &["evnt"], input.event_id.as_str())?;
            self.analyze(
                format!(
                    "/v2/analytics/runs/{}/events/{}",
                    component(input.run_id.as_str()),
                    component(input.event_id.as_str())
                ),
                "analytics event",
            )
            .await
        })
    }

    fn get_many(
        &self,
        input: AnalyticsEventsGetManyInput,
    ) -> BoxFuture<'_, Result<Vec<AnalyticsEvent>, WorldError>> {
        Box::pin(async move {
            let method = "analytics.events.getMany";
            check_run_id(method, input.run_id.as_str())?;
            let mut seen = BTreeSet::new();
            let ids: Vec<&str> = input
                .event_ids
                .iter()
                .map(|id| id.as_str())
                .filter(|id| seen.insert(*id))
                .collect();
            if ids.is_empty() {
                return Err(errors::invalid_argument(
                    method,
                    "eventIds",
                    "must contain at least one id",
                ));
            }
            if ids.len() > ANALYTICS_EVENTS_GET_MANY_LIMIT {
                return Err(errors::invalid_argument(
                    method,
                    "eventIds",
                    &format!(
                        "must contain at most {ANALYTICS_EVENTS_GET_MANY_LIMIT} unique ids (received {})",
                        ids.len()
                    ),
                ));
            }
            for id in &ids {
                check_id(method, "eventId", &["evnt"], id)?;
            }
            let body = Value::Map(vec![(
                text("eventIds"),
                Value::Array(ids.into_iter().map(text).collect()),
            )]);
            let path = format!(
                "/v2/analytics/runs/{}/events/get-many",
                component(input.run_id.as_str())
            );
            let exchange = Exchange::post(path, body, "GET /v2/analytics");
            Ok(self
                .exchange(exchange, |response| {
                    parse(value_of(response)?, "analytics events")
                })
                .await?)
        })
    }

    fn list(
        &self,
        input: AnalyticsEventsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsEvent>, WorldError>> {
        Box::pin(async move {
            let method = "analytics.events.list";
            check_run_id(method, input.run_id.as_str())?;
            let mut query = Query::default();
            query.opt(
                "eventType",
                input.event_type.map(|kind| kind.as_str().to_owned()),
            );
            if let Some(correlation_id) = input.correlation_id {
                check_correlation_id(method, &correlation_id)?;
                query.set("correlationId", correlation_id);
            }
            query.pagination(method, &input.pagination, ANALYTICS_RUN_SCOPED_PAGE_LIMIT)?;
            self.analyze(
                format!(
                    "/v2/analytics/runs/{}/events{}",
                    component(input.run_id.as_str()),
                    query.string()
                ),
                "analytics events",
            )
            .await
        })
    }

    fn list_by_correlation_id(
        &self,
        input: AnalyticsEventsListByCorrelationIdInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsEvent>, WorldError>> {
        Box::pin(async move {
            let method = "analytics.events.listByCorrelationId";
            check_run_id(method, input.run_id.as_str())?;
            check_correlation_id(method, &input.correlation_id)?;
            let mut query = Query::default();
            query.set("correlationId", input.correlation_id);
            query.pagination(method, &input.pagination, ANALYTICS_RUN_SCOPED_PAGE_LIMIT)?;
            self.analyze(
                format!(
                    "/v2/analytics/runs/{}/events{}",
                    component(input.run_id.as_str()),
                    query.string()
                ),
                "analytics events",
            )
            .await
        })
    }
}

impl AnalyticsHooks for VercelWorld {
    fn get(
        &self,
        input: AnalyticsHooksGetInput,
    ) -> BoxFuture<'_, Result<AnalyticsHook, WorldError>> {
        Box::pin(async move {
            let method = "analytics.hooks.get";
            check_id(method, "hookId", &["hook"], input.hook_id.as_str())?;
            let mut query = Query::default();
            if let Some(run_id) = input.run_id {
                check_run_id(method, run_id.as_str())?;
                query.set("runId", run_id.as_str().to_owned());
            }
            self.analyze(
                format!(
                    "/v2/analytics/hooks/{}{}",
                    component(input.hook_id.as_str()),
                    query.string()
                ),
                "analytics hook",
            )
            .await
        })
    }

    fn list(
        &self,
        input: AnalyticsHooksListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsHook>, WorldError>> {
        Box::pin(async move {
            let method = "analytics.hooks.list";
            check_run_id(method, input.run_id.as_str())?;
            let mut query = Query::default();
            query.set("runId", input.run_id.as_str().to_owned());
            query.pagination(method, &input.pagination, ANALYTICS_PAGE_LIMIT)?;
            self.analyze(
                format!("/v2/analytics/hooks{}", query.string()),
                "analytics hooks",
            )
            .await
        })
    }
}

impl AnalyticsWaits for VercelWorld {
    fn get(
        &self,
        input: AnalyticsWaitsGetInput,
    ) -> BoxFuture<'_, Result<AnalyticsWait, WorldError>> {
        Box::pin(async move {
            let method = "analytics.waits.get";
            check_run_id(method, input.run_id.as_str())?;
            check_id(method, "waitId", &["wait"], &input.wait_id)?;
            self.analyze(
                format!(
                    "/v2/analytics/runs/{}/waits/{}",
                    component(input.run_id.as_str()),
                    component(&input.wait_id)
                ),
                "analytics wait",
            )
            .await
        })
    }

    fn list(
        &self,
        input: AnalyticsWaitsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsWait>, WorldError>> {
        Box::pin(async move {
            let method = "analytics.waits.list";
            check_run_id(method, input.run_id.as_str())?;
            let mut query = Query::default();
            query.opt("status", input.status.as_ref().map(name_of));
            query.pagination(method, &input.pagination, ANALYTICS_RUN_SCOPED_PAGE_LIMIT)?;
            self.analyze(
                format!(
                    "/v2/analytics/runs/{}/waits{}",
                    component(input.run_id.as_str()),
                    query.string()
                ),
                "analytics waits",
            )
            .await
        })
    }
}

/// A request of a client call.
struct Exchange {
    method: Method,
    /// The path and query.
    path: String,
    /// The header that says what the call asks for.
    header: Option<(&'static str, &'static str)>,
    body: Option<Value>,
    /// The call's name in errors.
    operation: &'static str,
}

/// An exchange that failed, with the API's status when it answered.
struct Fault {
    error: WorldError,
    status: Option<u16>,
    /// `Retry-After` in seconds.
    retry_after: Option<f64>,
}

impl From<Box<Fault>> for WorldError {
    fn from(fault: Box<Fault>) -> Self {
        fault.error
    }
}

impl Exchange {
    /// A read that answers CBOR.
    fn get(path: String, operation: &'static str) -> Self {
        Exchange {
            method: Method::Get,
            path,
            header: Some(("Accept", "application/cbor")),
            body: None,
            operation,
        }
    }

    /// A write of `body` that answers CBOR.
    fn post(path: String, body: Value, operation: &'static str) -> Self {
        Exchange {
            method: Method::Post,
            body: Some(body),
            ..Exchange::get(path, operation)
        }
    }

    fn request(&self, config: &RequestConfig, now: Timestamp) -> Request {
        let mut headers = config.headers.clone();
        if let Some((name, value)) = self.header {
            headers.push((name.into(), value.into()));
        }
        let mut body = Vec::new();
        if let Some(value) = &self.body {
            headers.push(("Content-Type".into(), "application/cbor".into()));
            cbor_x::encode(value, &mut body);
        }
        headers.push(("X-Request-Time".into(), now.0.to_string()));
        Request {
            method: self.method,
            url: format!("{}{}", config.base_url, self.path),
            headers,
            body,
        }
    }

    /// How long to wait before sending the request again after `retries`
    /// others, or `None` to give up.
    fn backoff(&self, fault: &Fault, retries: u32) -> Option<Duration> {
        let retried = match (self.method, fault.status) {
            (Method::Put, Some(429)) => true,
            (Method::Get | Method::Put, Some(status)) => matches!(status, 500 | 502 | 503 | 504),
            (Method::Get | Method::Put, None) => fault.error.sentinel == "TRANSPORT",
            _ => false,
        };
        if !retried || retries >= 5 {
            return None;
        }
        let wait = match fault.retry_after {
            Some(seconds) if seconds > 0.0 => (seconds * 1000.0) as u64,
            _ => 500 << retries,
        };
        Some(Duration::from_millis(wait.min(30_000)))
    }
}

impl VercelWorld {
    /// Sends an exchange's request, retrying it as the SDK does, and reads
    /// the response with `read`.
    async fn exchange<T>(
        &self,
        exchange: Exchange,
        read: impl Fn(&Response) -> Result<T, WorldError>,
    ) -> Result<T, Box<Fault>> {
        let config = self.request_config();
        let mut retries = 0;
        loop {
            let failed = |error| Fault {
                error,
                status: None,
                retry_after: None,
            };
            let fault = match self.send(&exchange.request(&config, now())).await {
                Ok(response) if (200..300).contains(&response.status) => match read(&response) {
                    Ok(answer) => return Ok(answer),
                    Err(error) => failed(error),
                },
                Ok(response) => {
                    let refused = refusal(&response, exchange.operation, now());
                    Fault {
                        error: refused.error,
                        status: Some(refused.status),
                        retry_after: refused.retry_after,
                    }
                }
                Err(failure) => failed(errors::failure(failure.kind, &failure.message)),
            };
            match exchange.backoff(&fault, retries) {
                Some(wait) => tokio::time::sleep(wait).await,
                None => return Err(Box::new(fault)),
            }
            retries += 1;
        }
    }

    /// Reads an analytics route, whose answer needs only decoding.
    async fn analyze<T: DeserializeOwned>(
        &self,
        path: String,
        what: &'static str,
    ) -> Result<T, WorldError> {
        let exchange = Exchange::get(path, "GET /v2/analytics");
        Ok(self
            .exchange(exchange, |response| parse(value_of(response)?, what))
            .await?)
    }

    /// `runs.list`.
    pub(super) async fn list_runs(
        &self,
        input: RunsListInput,
    ) -> Result<PaginatedResponse<Run>, WorldError> {
        let strip = input.resolve_data.is_none();
        let mut query = Query::default();
        query.opt(
            "workflowName",
            input.workflow_name.filter(|n| !n.is_empty()),
        );
        match input.status.as_deref() {
            None => {}
            Some([status]) => query.set("status", name_of(status)),
            Some(_) => {
                return Err(errors::invalid_argument(
                    "listWorkflowRuns",
                    "status",
                    "does not support an array of statuses on world-vercel yet; pass a single status",
                ));
            }
        }
        query.limit(input.pagination.limit);
        query.opt("cursor", nonempty(input.pagination.cursor.clone()));
        query.sort(&input.pagination);
        query.set("remoteRefBehavior", ref_behavior(input.resolve_data));
        let exchange = Exchange::get(format!("/v2/runs{}", query.string()), "GET /v2/runs");
        let read = |response: &Response| {
            page(body_value(response)?, |run| {
                let mut run: Run = entity(normalize(run), "run")?;
                if strip {
                    run.strip_data();
                }
                Ok(run)
            })
        };
        Ok(self.exchange(exchange, read).await?)
    }

    /// `runs.setAttributes`.
    pub(super) async fn set_run_attributes(
        &self,
        input: RunsSetAttributesInput,
    ) -> Result<BTreeMap<String, String>, WorldError> {
        let mut body = vec![(text("changes"), serialized(&input.changes)?)];
        if input.allow_reserved_attributes {
            body.push((text("allowReservedAttributes"), Value::Bool(true)));
        }
        let run_id = input.run_id.as_str();
        let path = format!("/v2/runs/{}/attributes", component(run_id));
        let exchange = Exchange::post(path, Value::Map(body), "POST /v2/runs/attributes");
        let read = |response: &Response| {
            let attributes = field(&value_of(response)?, "attributes")
                .cloned()
                .ok_or_else(|| schema("set attributes: response has no attributes"))?;
            parse(attributes, "attributes")
        };
        self.exchange(exchange, read)
            .await
            .map_err(|fault| match fault.status {
                Some(404) => errors::run_not_found(run_id),
                _ => fault.error,
            })
    }

    /// `runs.deleteDataMany`.
    pub(super) async fn delete_runs_data(
        &self,
        input: RunsDeleteDataManyInput,
    ) -> Result<DeleteRunsDataResult, WorldError> {
        let ids = input.run_ids;
        if ids.is_empty() || ids.len() > DELETE_RUNS_DATA_MAX_RUN_IDS {
            return Err(errors::invalid(format!(
                "runIds must hold from 1 to {DELETE_RUNS_DATA_MAX_RUN_IDS} IDs"
            )));
        }
        if ids.iter().collect::<BTreeSet<_>>().len() != ids.len() {
            return Err(errors::invalid("runIds must not contain duplicates".into()));
        }
        let body = Value::Map(vec![(
            text("runIds"),
            Value::Array(ids.iter().map(|id| text(id.as_str())).collect()),
        )]);
        let exchange = Exchange::post("/v4/runs/purge".into(), body, "POST /v4/runs/purge");
        Ok(self
            .exchange(exchange, |response| deleted_data(value_of(response)?, &ids))
            .await?)
    }

    /// `events.listByCorrelationId`.
    pub(super) async fn list_correlated_events(
        &self,
        input: EventsListByCorrelationIdInput,
    ) -> Result<PaginatedResponse<Event>, WorldError> {
        let strip = input.resolve_data.is_none();
        let mut query = Query::default();
        query.set("correlationId", input.correlation_id);
        query.set("runId", input.run_id.as_str().to_owned());
        query.opt("cursor", nonempty(input.pagination.cursor.clone()));
        query.opt("limit", input.pagination.limit);
        query.sort(&input.pagination);
        query.set("remoteRefBehavior", ref_behavior(input.resolve_data));
        let exchange = Exchange {
            header: None,
            ..Exchange::get(
                format!("/v4/events{}", query.string()),
                "v4 listEventsByCorrelationId",
            )
        };
        let read = |response: &Response| correlated_events(response, &input.run_id, strip);
        Ok(self.exchange(exchange, read).await?)
    }
}

/// Reads a response's CBOR or JSON body.
fn value_of(response: &Response) -> Result<Value, WorldError> {
    Ok(normalize(body_value(response)?))
}

/// Reads a page of one correlation ID's events.
fn correlated_events(
    response: &Response,
    run_id: &RunId,
    strip: bool,
) -> Result<PaginatedResponse<Event>, WorldError> {
    if !is_frames(response) {
        return Err(schema(
            "v4 listEventsByCorrelationId: unexpected content type",
        ));
    }
    let (mut data, end) = read_frames(&response.body)?;
    let end = end.ok_or_else(|| {
        errors::world_error(
            "TRANSPORT",
            "v4 listEventsByCorrelationId: event stream ended before its end frame".into(),
        )
    })?;
    // The run ID scopes the query; an older World ignores it.
    data.retain(|event| event.run_id == *run_id);
    if strip {
        data.iter_mut().for_each(Event::strip_data);
    }
    Ok(PaginatedResponse {
        data,
        cursor: nonempty(
            field(&end, "next")
                .and_then(Value::as_text)
                .map(str::to_owned),
        ),
        has_more: field(&end, "hasMore") == Some(&Value::Bool(true)),
        page_info: None,
    })
}

/// The log's counts from the `x-wf-snapshot-*` headers.
pub(crate) fn snapshot_counts(response: &Response) -> Option<EventLogSnapshot> {
    let seq_in_band = snapshot_headers(response)?;
    let seq = response.header("x-wf-snapshot-seq")?.parse().ok()?;
    Some(EventLogSnapshot { seq, seq_in_band })
}

/// The answer of `runs.deleteDataMany`, the World's purge outcomes in the
/// SDK's words.
fn deleted_data(mut value: Value, ids: &[RunId]) -> Result<DeleteRunsDataResult, WorldError> {
    let Some(Value::Array(items)) = take_field(&mut value, "results") else {
        return Err(schema("delete-data response has no results"));
    };
    let mut results = Vec::with_capacity(items.len());
    for mut item in items {
        let outcome = match field(&item, "outcome").and_then(Value::as_text) {
            Some("purged") => Some("deleted"),
            Some("already_purged") => Some("already_deleted"),
            _ => None,
        };
        if let Some(outcome) = outcome {
            set_field(&mut item, "outcome", text(outcome));
        }
        results.push(parse::<DeleteRunDataResult>(item, "delete-data result")?);
    }
    let requested: BTreeSet<&RunId> = ids.iter().collect();
    let answered: BTreeSet<&RunId> = results.iter().map(|result| &result.run_id).collect();
    if answered.len() != results.len() || results.len() != ids.len() || answered != requested {
        return Err(errors::world_error(
            "",
            format!(
                "Delete-data response did not contain exactly one result per requested run ID (requested {}, received {}).",
                ids.len(),
                results.len()
            ),
        ));
    }
    let summary = field(&value, "summary").cloned().unwrap_or(Value::Null);
    let count = |name: &str| uint(field(&summary, name)).and_then(|n| u32::try_from(n).ok());
    let summary = DeleteDataSummary {
        requested: count("requested").ok_or_else(|| schema("delete-data summary"))?,
        deleted: count("purged").ok_or_else(|| schema("delete-data summary"))?,
        already_deleted: count("alreadyPurged").ok_or_else(|| schema("delete-data summary"))?,
        skipped: count("skipped").ok_or_else(|| schema("delete-data summary"))?,
        not_created: count("notCreated").ok_or_else(|| schema("delete-data summary"))?,
        not_found: count("notFound").ok_or_else(|| schema("delete-data summary"))?,
        failed: count("failed").ok_or_else(|| schema("delete-data summary"))?,
    };
    let mut by_id: Vec<Option<DeleteRunDataResult>> = results.into_iter().map(Some).collect();
    let results = ids
        .iter()
        .map(|id| {
            by_id
                .iter_mut()
                .find(|result| result.as_ref().is_some_and(|r| &r.run_id == id))
                .and_then(Option::take)
                .expect("every requested run has a result")
        })
        .collect();
    Ok(DeleteRunsDataResult { summary, results })
}

fn step(value: Value, strip: bool) -> Result<Step, WorldError> {
    let mut step: Step = entity(normalize(value), "step")?;
    if strip {
        step.strip_data();
    }
    Ok(step)
}

fn hook(value: Value, strip: bool) -> Result<Hook, WorldError> {
    let mut hook = hook_entity(normalize(value))?;
    if strip {
        hook.strip_data();
    }
    Ok(hook)
}

/// Reads a page whose items need more than decoding.
fn page<T>(
    value: Value,
    item: impl Fn(Value) -> Result<T, WorldError>,
) -> Result<PaginatedResponse<T>, WorldError> {
    let (items, cursor, has_more) = page_parts(value)?;
    Ok(PaginatedResponse {
        data: items.into_iter().map(item).collect::<Result<_, _>>()?,
        cursor,
        has_more,
        page_info: None,
    })
}

/// A page's items, cursor and `hasMore`.
fn page_parts(mut value: Value) -> Result<(Vec<Value>, Option<String>, bool), WorldError> {
    let Some(Value::Array(items)) = take_field(&mut value, "data") else {
        return Err(schema("page has no data"));
    };
    let cursor = field(&value, "cursor")
        .and_then(Value::as_text)
        .map(str::to_owned);
    let has_more = field(&value, "hasMore") == Some(&Value::Bool(true));
    Ok((items, cursor, has_more))
}

/// The query of `analytics.runs.list`.
fn analytics_runs_query(input: AnalyticsRunsListInput) -> Result<Query, WorldError> {
    let method = "analytics.runs.list";
    check_window(method, input.start_time, input.end_time)?;
    let mut query = Query::default();
    query.opt("workflowName", input.workflow_name);
    query.opt("status", input.status.as_ref().map(name_of));
    if let (Some(start), Some(end)) = (input.start_time, input.end_time) {
        query.set("startTime", format_iso(start.0));
        query.set("endTime", format_iso(end.0));
    }
    if !input.attributes.is_empty() {
        check_attribute_filters(method, &input.attributes)?;
        let json =
            serde_json::to_string(&input.attributes).map_err(|error| schema(&error.to_string()))?;
        query.set("attributes", json);
    }
    query.pagination(method, &input.pagination, ANALYTICS_PAGE_LIMIT)?;
    Ok(query)
}

/// The query of `analytics.attributes.list`.
fn attributes_query(input: AnalyticsAttributesListInput) -> Result<Query, WorldError> {
    let method = "analytics.attributes.list";
    check_window(method, input.start_time, input.end_time)?;
    let mut query = Query::default();
    query.opt("workflowName", input.workflow_name);
    if let (Some(start), Some(end)) = (input.start_time, input.end_time) {
        query.set("startTime", format_iso(start.0));
        query.set("endTime", format_iso(end.0));
    }
    query.pagination(method, &input.pagination, ANALYTICS_PAGE_LIMIT)?;
    Ok(query)
}

/// `assertDateWindow`: both ends or neither, in order.
fn check_window(
    method: &str,
    start: Option<Timestamp>,
    end: Option<Timestamp>,
) -> Result<(), WorldError> {
    match (start, end) {
        (None, None) => Ok(()),
        (None, Some(_)) => Err(errors::invalid_argument(
            method,
            "startTime",
            "is required when endTime is provided; supply both or neither",
        )),
        (Some(_), None) => Err(errors::invalid_argument(
            method,
            "endTime",
            "is required when startTime is provided; supply both or neither",
        )),
        (Some(start), Some(end)) if start > end => Err(errors::invalid_argument(
            method,
            "startTime",
            &format!(
                "must be before or equal to endTime (received startTime={:?}, endTime={:?})",
                format_iso(start.0),
                format_iso(end.0)
            ),
        )),
        _ => Ok(()),
    }
}

/// `assertAttributeFilters`.
fn check_attribute_filters(
    method: &str,
    attributes: &BTreeMap<String, String>,
) -> Result<(), WorldError> {
    if attributes.len() > ANALYTICS_MAX_ATTRIBUTE_FILTERS {
        return Err(errors::invalid_argument(
            method,
            "attributes",
            &format!(
                "may filter by at most {ANALYTICS_MAX_ATTRIBUTE_FILTERS} pairs (received {})",
                attributes.len()
            ),
        ));
    }
    for (key, value) in attributes {
        let length = key.encode_utf16().count();
        if length == 0 || length > ATTRIBUTE_KEY_MAX_LENGTH {
            return Err(errors::invalid_argument(
                method,
                "attributes",
                &format!(
                    "key must be 1 to {ATTRIBUTE_KEY_MAX_LENGTH} characters, received {length} in {key:?}"
                ),
            ));
        }
        if value.len() > ATTRIBUTE_VALUE_MAX_BYTES {
            return Err(errors::invalid_argument(
                method,
                "attributes",
                &format!(
                    "value for {key:?} must be at most {ATTRIBUTE_VALUE_MAX_BYTES} UTF-8 bytes (received {})",
                    value.len()
                ),
            ));
        }
    }
    Ok(())
}

fn check_run_id(method: &str, run_id: &str) -> Result<(), WorldError> {
    if is_id(run_id, &["wrun"]) {
        return Ok(());
    }
    Err(errors::invalid_argument(
        method,
        "runId",
        &format!("must be a workflow run id ('wrun_' followed by a ULID), received {run_id:?}"),
    ))
}

fn check_correlation_id(method: &str, id: &str) -> Result<(), WorldError> {
    if is_id(id, &["step", "hook", "wait", "attr"]) {
        return Ok(());
    }
    Err(errors::invalid_argument(
        method,
        "correlationId",
        &format!("must be a step, hook, wait, or attribute id, received {id:?}"),
    ))
}

/// Checks an ID of one prefix: `stepId`, `eventId`, `hookId` or `waitId`.
fn check_id(method: &str, name: &str, prefixes: &[&str], id: &str) -> Result<(), WorldError> {
    if is_id(id, prefixes) {
        return Ok(());
    }
    let (kind, prefix) = match name {
        "stepId" => ("step", "step_"),
        "eventId" => ("event", "evnt_"),
        "hookId" => ("hook", "hook_"),
        _ => ("wait", "wait_"),
    };
    Err(errors::invalid_argument(
        method,
        name,
        &format!("must be a {kind} id ('{prefix}' followed by a ULID), received {id:?}"),
    ))
}

/// Whether `id` is one of the prefixes, `_`, and a ULID.
fn is_id(id: &str, prefixes: &[&str]) -> bool {
    let Some((prefix, ulid)) = id.split_once('_') else {
        return false;
    };
    let crockford = |b: u8| b.is_ascii_digit() || (b.is_ascii_uppercase() && !b"ILOU".contains(&b));
    prefixes.contains(&prefix)
        && ulid.len() == 26
        && (b'0'..=b'7').contains(&ulid.as_bytes()[0])
        && ulid.bytes().all(crockford)
}

fn stream_path(run_id: &str, route: &str, name: &str, rest: &str) -> String {
    format!(
        "/v2/runs/{}/{route}/{}{rest}",
        component(run_id),
        component(name)
    )
}

/// A query in the order its parameters are set, as `URLSearchParams`
/// writes it.
#[derive(Default)]
struct Query(Vec<(&'static str, String)>);

impl Query {
    fn set(&mut self, name: &'static str, value: String) {
        self.0.push((name, value));
    }

    fn opt(&mut self, name: &'static str, value: Option<impl ToString>) {
        if let Some(value) = value {
            self.set(name, value.to_string());
        }
    }

    /// A limit the SDK sends only when it is set and not 0.
    fn limit(&mut self, limit: Option<u32>) {
        self.opt("limit", limit.filter(|limit| *limit > 0));
    }

    fn sort(&mut self, pagination: &PaginationOptions) {
        self.opt("sortOrder", pagination.sort_order.as_ref().map(name_of));
    }

    /// `appendPagination` of the analytics calls.
    fn pagination(
        &mut self,
        method: &str,
        pagination: &PaginationOptions,
        max: u32,
    ) -> Result<(), WorldError> {
        if let Some(limit) = pagination.limit {
            if limit < 1 || limit > max {
                return Err(errors::invalid_argument(
                    method,
                    "pagination.limit",
                    &format!("must be an integer between 1 and {max} (received {limit})"),
                ));
            }
            self.set("limit", limit.to_string());
        }
        self.opt("cursor", nonempty(pagination.cursor.clone()));
        self.sort(pagination);
        Ok(())
    }

    fn string(&self) -> String {
        if self.0.is_empty() {
            return String::new();
        }
        let pairs: Vec<String> = self
            .0
            .iter()
            .map(|(name, value)| format!("{name}={}", form(value)))
            .collect();
        format!("?{}", pairs.join("&"))
    }
}

/// How the backend returns the payloads a read asks for, step inputs
/// included.
pub(crate) fn ref_behavior(resolve: ResolveData) -> String {
    if resolve.is_none() { "lazy" } else { "resolve" }.to_owned()
}

/// A value's name on the wire, such as a status's.
pub(crate) fn name_of(value: &impl Serialize) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(name)) => name,
        _ => String::new(),
    }
}

fn nonempty(text: Option<String>) -> Option<String> {
    text.filter(|text| !text.is_empty())
}

fn text(text: &str) -> Value {
    Value::Text(text.to_owned())
}

fn serialized(value: &impl Serialize) -> Result<Value, WorldError> {
    Value::serialized(value).map_err(|error| schema(&error.to_string()))
}

fn parse<T: DeserializeOwned>(value: Value, what: &str) -> Result<T, WorldError> {
    value
        .deserialized()
        .map_err(|error| schema(&format!("invalid {what}: {error}")))
}

fn schema(message: &str) -> WorldError {
    errors::world_error("SCHEMA_VALIDATION", message.to_owned())
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;
