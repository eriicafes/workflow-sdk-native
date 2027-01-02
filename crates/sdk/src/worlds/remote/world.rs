//! [`RemoteWorld`]: a World served by a World Remote server.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use ciborium::value::Value;
use serde::Serialize;
use serde::de::DeserializeOwned;
use workflow_sdk_rs_core::protocol::client::StreamChunk;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::queue::{QueueBatchInput, QueueInput, QueueResult};
use workflow_sdk_rs_core::protocol::world::{
    Features, RunsGetEncryptionKeyInput, Spec, WorldErrorCode,
};

use super::events_feed;
use super::stream_writer::StreamWriter;
use crate::reader::{index_cursor, index_of_cursor};
use crate::rpc::{Client, transport};
use crate::wire::{
    self, FrameReader, drop_empty, fill, flag, from_wire, get, int, integer, map, set, take, text,
    to_wire,
};
use crate::worlds::urls::configured_public_url;
use crate::worlds::{
    Analytics, AnalyticsAttributeKey, AnalyticsAttributes, AnalyticsAttributesListInput,
    AnalyticsEvent, AnalyticsEvents, AnalyticsEventsGetInput, AnalyticsEventsGetManyInput,
    AnalyticsEventsListByCorrelationIdInput, AnalyticsEventsListInput, AnalyticsHook,
    AnalyticsHooks, AnalyticsHooksGetInput, AnalyticsHooksListInput, AnalyticsRun, AnalyticsRuns,
    AnalyticsRunsGetInput, AnalyticsRunsListInput, AnalyticsStep, AnalyticsSteps,
    AnalyticsStepsGetInput, AnalyticsStepsListInput, AnalyticsWait, AnalyticsWaits,
    AnalyticsWaitsGetInput, AnalyticsWaitsListInput, BoxFuture, BulkCancelWorkflowRunsResult,
    DeleteRunsDataResult, Event, EventBatchResult, EventFeed, EventListResponse, EventResult,
    Events, EventsCreateBatchInput, EventsCreateInput, EventsGetInput,
    EventsListByCorrelationIdInput, EventsListInput, EventsSubscribeInput, Hook, Hooks,
    HooksGetByTokenInput, HooksGetInput, HooksListInput, LockTickResult, LocksTickInput,
    PaginatedResponse, Queue, QueueBatchResult, ResolveData, Run, Runs, RunsCancelManyInput,
    RunsDeleteDataManyInput, RunsGetInput, RunsGetManyInput, RunsListInput, RunsSetAttributesInput,
    RunsWaitForTerminalStatusInput, Step, Steps, StepsGetInput, StepsListInput, Storage,
    StreamChunksResponse, StreamInfoResponse, StreamWriteSession, Streamer, Streams,
    StreamsCloseInput, StreamsCreateWriteSessionInput, StreamsGetChunksInput, StreamsGetInfoInput,
    StreamsListInput, StreamsWriteMultiInput, World, WorldCapabilities, WorldError, WorldLocks,
    get_runs_each, queue_each, unsupported, world_error,
};

/// The app a [`RemoteWorld`] runs in.
#[derive(Clone, Debug, Default)]
pub struct Config {
    /// The deployment this process runs, such as its image tag or commit,
    /// which the runs it starts record. `None` reads
    /// `WORKFLOW_REMOTE_DEPLOYMENT_ID`, and without either the World reports
    /// the server's deployment.
    pub deployment_id: Option<String>,
    /// The app's absolute public URL, its origin and any base path, which
    /// webhook URLs are made under. `None` reads `WORKFLOW_PUBLIC_URL`.
    /// [`flow`](super::flow()) requires one of them; an app that runs no
    /// workflows needs neither.
    pub public_url: Option<String>,
}

/// A World served by a World Remote server over HTTP, such as one
/// [`serve`](super) serves.
///
/// The server pushes its runs' deliveries to the app's flow route, which
/// [`flow`](super::flow()) serves.
#[derive(Clone)]
pub struct RemoteWorld {
    inner: Arc<Inner>,
}

struct Inner {
    client: Client,
    deployment_id: Option<String>,
    public_url: Option<String>,
    spec: Spec,
    /// When the server last declined a stream socket.
    declined: crate::stream_socket::Declined,
}

impl RemoteWorld {
    /// Connects to the server `client` calls and makes the handshake. A
    /// public URL that is not an absolute `http` or `https` URL is
    /// refused.
    pub async fn connect(client: Client, config: Config) -> Result<Self, WorldError> {
        if client.url().is_empty() {
            return Err(world_error(
                WorldErrorCode::InvalidArgument,
                "the server's URL and WORKFLOW_REMOTE_URL are not set",
            ));
        }
        let public_url = configured_public_url(config.public_url.as_deref())
            .map_err(|error| world_error(WorldErrorCode::InvalidArgument, error.to_string()))?;
        let mut spec: Spec = read(client.call("world.spec", Value::Null).await?)?;
        // 0 is no limit.
        spec.features.max_queue_delay_ms = spec.features.max_queue_delay_ms.filter(|ms| *ms > 0);
        Ok(RemoteWorld {
            inner: Arc::new(Inner {
                client,
                deployment_id: config
                    .deployment_id
                    .or_else(|| std::env::var("WORKFLOW_REMOTE_DEPLOYMENT_ID").ok())
                    .filter(|id| !id.is_empty()),
                public_url,
                spec,
                declined: Default::default(),
            }),
        })
    }

    /// The Workflow SDK spec version of the runs the server's World
    /// creates.
    pub fn spec_version(&self) -> u32 {
        self.inner.spec.spec_version
    }

    pub(super) fn has_public_url(&self) -> bool {
        self.inner.public_url.is_some()
    }

    /// The token the World sends.
    pub(crate) fn token(&self) -> Option<&str> {
        self.inner.client.bearer()
    }

    /// Calls a method that answers text.
    async fn text(&self, method: &str, input: Value) -> Result<String, WorldError> {
        match self.rpc(method, input).await? {
            Value::Text(text) => Ok(text),
            _ => Err(transport(format!("{method} answered no text"))),
        }
    }

    /// Calls a method.
    async fn rpc(&self, method: &str, input: Value) -> Result<Value, WorldError> {
        self.inner.client.call(method, input).await
    }

    /// Calls a method and reads its answer, whose missing fields `fill`
    /// fills.
    async fn ask<T: DeserializeOwned>(
        &self,
        method: &str,
        input: &impl Serialize,
        fill: impl Fn(Value) -> Value,
    ) -> Result<T, WorldError> {
        read(fill(self.rpc(method, to_wire(input)).await?))
    }

    /// Reads a stream's chunks: through the stream read route when the call
    /// waits, and with `streams.getChunks` otherwise.
    async fn read_chunks(
        &self,
        mut input: StreamsGetChunksInput,
    ) -> Result<StreamChunksResponse, WorldError> {
        let start = match input.cursor.as_deref() {
            Some(cursor) => index_of_cursor(cursor),
            None => Some(input.start_index.unwrap_or(0)),
        };
        let wait = input.wait.map_or(0, |wait| wait.0);
        if let Some(start) = start {
            if wait > 0 {
                return self
                    .read_stream(
                        &input.run_id.0,
                        &input.name,
                        start,
                        input.limit,
                        Duration::from_millis(wait),
                    )
                    .await;
            }
            input.cursor = None;
            input.start_index = Some(start);
        }
        self.ask("streams.getChunks", &input, fill_chunks).await
    }

    /// Reads a stream's chunks from `start` through the stream read route,
    /// until some arrive, the stream ends or `wait` passes.
    async fn read_stream(
        &self,
        run_id: &str,
        name: &str,
        start: i64,
        limit: Option<u32>,
        wait: Duration,
    ) -> Result<StreamChunksResponse, WorldError> {
        let request = self.inner.client.read_stream(run_id, name, start);
        let deadline = tokio::time::Instant::now() + wait;
        let mut read = StreamRead::new(start);
        let page = |read: &StreamRead| {
            let mut data = read.chunks.clone();
            let mut next = read.next;
            // The next read reads what is past the limit again.
            let past = limit.and_then(|limit| data.get(limit as usize));
            let has_more = past.is_some();
            if let Some(past) = past {
                next = past.index as i64;
                data.truncate(limit.unwrap_or_default() as usize);
            }
            StreamChunksResponse {
                data,
                cursor: Some(index_cursor(next)),
                has_more,
                done: read.end == Some(End::End),
            }
        };
        let mut response = match tokio::time::timeout_at(deadline, request.send()).await {
            Ok(Ok(response)) if response.status().is_success() => response,
            Ok(Ok(response)) => {
                return Err(transport(format!(
                    "stream read answered {}",
                    response.status()
                )));
            }
            Ok(Err(error)) => return Err(transport(error.to_string())),
            Err(_) => return Ok(page(&read)),
        };
        loop {
            match tokio::time::timeout_at(deadline, response.chunk()).await {
                Ok(Ok(Some(bytes))) => {
                    read.push(&bytes)?;
                    if !read.chunks.is_empty() || read.end.is_some() {
                        return Ok(page(&read));
                    }
                }
                // A body cut off: the next read starts after its chunks.
                Ok(Ok(None)) | Ok(Err(_)) | Err(_) => return Ok(page(&read)),
            }
        }
    }
}

impl World for RemoteWorld {
    fn capabilities(&self) -> WorldCapabilities {
        self.inner.spec.capabilities.clone()
    }

    fn spec_version(&self) -> u32 {
        self.inner.spec.spec_version
    }

    fn get_environment(&self) -> String {
        self.inner.spec.environment.clone()
    }

    /// The configured public URL, else
    /// [`default_public_url`](crate::worlds::default_public_url)'s.
    fn public_url(&self) -> String {
        self.inner
            .public_url
            .clone()
            .unwrap_or_else(crate::worlds::default_public_url)
    }

    /// Asks the server for a run ID in `region` when its World tags run IDs
    /// with regions.
    fn create_run_id<'a>(&'a self, region: &'a str) -> BoxFuture<'a, Result<String, WorldError>> {
        Box::pin(async move {
            if !self.inner.spec.features.regional_run_ids {
                return Ok(format!("wrun_{}", crate::client::ulid()));
            }
            let input = map(vec![("region", Value::Text(region.to_owned()))]);
            self.text("world.createRunId", input).await
        })
    }

    /// Asks the server to tag `id` when its World tags run IDs with regions.
    fn tag_run_id<'a>(
        &'a self,
        id: String,
        region: &'a str,
    ) -> BoxFuture<'a, Result<String, WorldError>> {
        Box::pin(async move {
            if !self.inner.spec.features.regional_run_ids {
                return Ok(id);
            }
            let input = map(vec![
                ("region", Value::Text(region.to_owned())),
                ("runId", Value::Text(id)),
            ]);
            self.text("world.createRunId", input).await
        })
    }

    /// Asks the server for the latest deployment its World resolves.
    fn resolve_latest_deployment_id(&self) -> Option<BoxFuture<'_, Result<String, WorldError>>> {
        Some(Box::pin(
            self.text("world.resolveLatestDeploymentId", Value::Null),
        ))
    }

    /// The features the server listed.
    fn features(&self) -> Features {
        self.inner.spec.features.clone()
    }

    fn locks(&self) -> Option<&dyn WorldLocks> {
        self.inner.spec.capabilities.lock_ticks.then_some(self as _)
    }

    fn analytics(&self) -> Option<&dyn Analytics> {
        self.inner.spec.features.analytics.then_some(self as _)
    }

    fn get_encryption_key_for_run(
        &self,
        input: RunsGetEncryptionKeyInput,
    ) -> BoxFuture<'_, Result<Option<Payload>, WorldError>> {
        Box::pin(async move {
            let input = map(vec![
                ("runId", Value::Text(input.run_id.0)),
                ("deploymentId", Value::Text(input.deployment_id)),
            ]);
            match self.rpc("runs.getEncryptionKey", input).await? {
                Value::Bytes(key) if !key.is_empty() => Ok(Some(Payload::from(key))),
                _ => Ok(None),
            }
        })
    }
}

impl Queue for RemoteWorld {
    fn get_deployment_id(&self) -> String {
        self.inner
            .deployment_id
            .clone()
            .unwrap_or_else(|| self.inner.spec.deployment_id.clone())
    }

    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>> {
        Box::pin(async move { Ok(queued(&self.rpc("queue.queue", to_wire(&input)).await?)) })
    }

    /// On the server, and one message at a time when its World queues no
    /// batches.
    fn queue_batch(
        &self,
        input: QueueBatchInput,
    ) -> BoxFuture<'_, Result<Vec<QueueBatchResult>, WorldError>> {
        Box::pin(async move {
            match self.rpc("queue.queueBatch", to_wire(&input)).await {
                Ok(Value::Array(results)) => Ok(results.iter().map(queued_in_batch).collect()),
                Ok(_) => Ok(Vec::new()),
                Err(error) if error.code == WorldErrorCode::Unimplemented => {
                    Ok(queue_each(self, input).await)
                }
                Err(error) => Err(error),
            }
        })
    }
}

impl Storage for RemoteWorld {
    fn runs(&self) -> &dyn Runs {
        self
    }

    fn steps(&self) -> &dyn Steps {
        self
    }

    fn events(&self) -> &dyn Events {
        self
    }

    fn hooks(&self) -> &dyn Hooks {
        self
    }
}

impl Runs for RemoteWorld {
    fn get(&self, input: RunsGetInput) -> BoxFuture<'_, Result<Run, WorldError>> {
        Box::pin(async move { self.ask("runs.get", &input, fill_run).await })
    }

    fn list(
        &self,
        input: RunsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Run>, WorldError>> {
        Box::pin(async move {
            if input.status.as_ref().is_some_and(Vec::is_empty) {
                return Ok(PaginatedResponse::default());
            }
            self.ask("runs.list", &input, |page| fill_page(page, fill_run))
                .await
        })
    }

    /// On the server when it lists the member, and otherwise each run with
    /// `runs.get`.
    fn get_many(
        &self,
        input: RunsGetManyInput,
    ) -> BoxFuture<'_, Result<Vec<Option<Run>>, WorldError>> {
        Box::pin(async move {
            if !self.inner.spec.features.get_many {
                return get_runs_each(self, input).await;
            }
            let wire = map(vec![
                (
                    "runIds",
                    Value::Array(
                        input
                            .run_ids
                            .iter()
                            .map(|id| Value::Text(id.0.clone()))
                            .collect(),
                    ),
                ),
                ("resolveData", Value::Text(resolve_name(input.resolve_data))),
            ]);
            match self.rpc("runs.getMany", wire).await {
                Ok(Value::Array(items)) => items
                    .into_iter()
                    .map(|item| match item {
                        Value::Null => Ok(None),
                        item => read(fill_run(item)).map(Some),
                    })
                    .collect(),
                Ok(_) => Err(transport("runs.getMany answered no list")),
                Err(error) => Err(error),
            }
        })
    }

    /// On the server, called again while the run goes on and the timeout has
    /// not passed, since a server holds each call for 30 seconds at most.
    fn wait_for_terminal_status(
        &self,
        input: RunsWaitForTerminalStatusInput,
    ) -> BoxFuture<'_, Result<Run, WorldError>> {
        Box::pin(async move {
            let deadline = tokio::time::Instant::now() + input.timeout;
            loop {
                let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                let wire = map(vec![
                    ("runId", Value::Text(input.run_id.0.clone())),
                    (
                        "timeout",
                        Value::Integer((left.min(MAX_CALL_WAIT).as_nanos() as u64).into()),
                    ),
                    ("resolveData", Value::Text(resolve_name(input.resolve_data))),
                ]);
                let run: Run = read(fill_run(
                    self.rpc("runs.waitForTerminalStatus", wire).await?,
                ))?;
                if run.status.is_terminal() || tokio::time::Instant::now() >= deadline {
                    return Ok(run);
                }
            }
        })
    }

    /// On the server when it lists the member, which answers as its World
    /// does. Unsupported otherwise, as on a World without it.
    fn cancel_many(
        &self,
        input: RunsCancelManyInput,
    ) -> BoxFuture<'_, Result<BulkCancelWorkflowRunsResult, WorldError>> {
        Box::pin(async move {
            if !self.inner.spec.features.cancel_many {
                return Err(unsupported("runs.cancelMany"));
            }
            read(self.rpc("runs.cancelMany", to_wire(&input)).await?)
        })
    }

    fn set_attributes(
        &self,
        input: RunsSetAttributesInput,
    ) -> BoxFuture<'_, Result<BTreeMap<String, String>, WorldError>> {
        Box::pin(async move {
            let mut output = self.rpc("runs.setAttributes", to_wire(&input)).await?;
            let attributes = take(&mut output, "attributes");
            read(attributes.unwrap_or_else(|| map(Vec::new())))
        })
    }

    fn delete_data_many(
        &self,
        input: RunsDeleteDataManyInput,
    ) -> BoxFuture<'_, Result<DeleteRunsDataResult, WorldError>> {
        Box::pin(async move {
            self.ask("runs.deleteDataMany", &input, |output| output)
                .await
        })
    }
}

impl Steps for RemoteWorld {
    fn get(&self, input: StepsGetInput) -> BoxFuture<'_, Result<Step, WorldError>> {
        Box::pin(async move { self.ask("steps.get", &input, fill_step).await })
    }

    fn list(
        &self,
        input: StepsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Step>, WorldError>> {
        Box::pin(async move {
            self.ask("steps.list", &input, |page| fill_page(page, fill_step))
                .await
        })
    }
}

impl Events for RemoteWorld {
    fn create(&self, input: EventsCreateInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
        Box::pin(async move { self.ask("events.create", &input, fill_result).await })
    }

    fn create_batch(
        &self,
        input: EventsCreateBatchInput,
    ) -> BoxFuture<'_, Result<EventBatchResult, WorldError>> {
        Box::pin(
            async move { batch_result(self.rpc("events.createBatch", to_wire(&input)).await?) },
        )
    }

    fn get(&self, input: EventsGetInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
        Box::pin(async move {
            let EventsGetInput { run_id, event_id } = input;
            let input = map(vec![
                ("runId", Value::Text(run_id.0)),
                ("eventId", Value::Text(event_id.0)),
            ]);
            let event = read(fill_event(self.rpc("events.get", input).await?))?;
            Ok(EventResult {
                event,
                events: Vec::new(),
                has_more: false,
                cursor: None,
                run: None,
                step: None,
                hook: None,
                wait: None,
                step_created: false,
                allocated: None,
                max_events: None,
                lock_handoffs: Vec::new(),
                lock_tick: None,
            })
        })
    }

    fn list(&self, input: EventsListInput) -> BoxFuture<'_, Result<EventListResponse, WorldError>> {
        Box::pin(async move {
            self.ask("events.list", &input, |page| fill_page(page, fill_event))
                .await
        })
    }

    fn list_by_correlation_id(
        &self,
        input: EventsListByCorrelationIdInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Event>, WorldError>> {
        Box::pin(async move {
            self.ask("events.listByCorrelationId", &input, |page| {
                fill_page(page, fill_event)
            })
            .await
        })
    }

    /// The server's event feed of the run, when it lists `eventsFeed`, and no
    /// feed otherwise.
    fn subscribe(
        &self,
        input: EventsSubscribeInput,
    ) -> BoxFuture<'_, Result<Option<EventFeed>, WorldError>> {
        Box::pin(async move {
            if !self.inner.spec.features.events_feed {
                return Ok(None);
            }
            let response = self
                .inner
                .client
                .subscribe(&input.run_id.0, input.after_slot)
                .send()
                .await
                .map_err(|error| transport(format!("event feed: {error}")))?;
            if !response.status().is_success() {
                return Err(transport(format!(
                    "event feed answered {}",
                    response.status()
                )));
            }
            Ok(Some(events_feed::event_feed(response)))
        })
    }
}

impl Hooks for RemoteWorld {
    fn get(&self, input: HooksGetInput) -> BoxFuture<'_, Result<Hook, WorldError>> {
        Box::pin(async move { self.ask("hooks.get", &input, fill_hook).await })
    }

    fn get_by_token(&self, input: HooksGetByTokenInput) -> BoxFuture<'_, Result<Hook, WorldError>> {
        Box::pin(async move {
            let mut hook: Hook = self.ask("hooks.getByToken", &input, fill_hook).await?;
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
            self.ask("hooks.list", &input, |page| fill_page(page, fill_hook))
                .await
        })
    }
}

impl Streamer for RemoteWorld {
    fn streams(&self) -> &dyn Streams {
        self
    }
}

impl Streams for RemoteWorld {
    fn write_multi(&self, input: StreamsWriteMultiInput) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            let StreamsWriteMultiInput {
                run_id,
                name,
                chunks,
            } = input;
            let chunks = chunks
                .into_iter()
                .map(|chunk| Value::Bytes(chunk.0.to_vec()))
                .collect();
            let input = map(vec![
                ("runId", Value::Text(run_id.0)),
                ("name", Value::Text(name)),
                ("chunks", Value::Array(chunks)),
            ]);
            self.rpc("streams.writeMulti", input).await?;
            Ok(())
        })
    }

    fn close(&self, input: StreamsCloseInput) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            self.rpc("streams.close", to_wire(&input)).await?;
            Ok(())
        })
    }

    fn get_chunks(
        &self,
        input: StreamsGetChunksInput,
    ) -> BoxFuture<'_, Result<StreamChunksResponse, WorldError>> {
        Box::pin(self.read_chunks(input))
    }

    fn get_info(
        &self,
        input: StreamsGetInfoInput,
    ) -> BoxFuture<'_, Result<StreamInfoResponse, WorldError>> {
        Box::pin(async move { self.ask("streams.getInfo", &input, |output| output).await })
    }

    fn list(&self, input: StreamsListInput) -> BoxFuture<'_, Result<Vec<String>, WorldError>> {
        Box::pin(async move { self.ask("streams.list", &input, list).await })
    }

    fn create_write_session(
        &self,
        input: StreamsCreateWriteSessionInput,
    ) -> BoxFuture<'_, Result<Option<Box<dyn StreamWriteSession>>, WorldError>> {
        Box::pin(async move { Ok(Some(self.write_session(input))) })
    }
}

impl WorldLocks for RemoteWorld {
    fn tick(&self, input: LocksTickInput) -> BoxFuture<'_, Result<LockTickResult, WorldError>> {
        Box::pin(async move { self.ask("locks.tick", &input, |output| output).await })
    }
}

impl Analytics for RemoteWorld {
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

impl AnalyticsRuns for RemoteWorld {
    fn get(&self, input: AnalyticsRunsGetInput) -> BoxFuture<'_, Result<AnalyticsRun, WorldError>> {
        Box::pin(async move {
            self.ask("analytics.runs.get", &input, |output| output)
                .await
        })
    }

    fn list(
        &self,
        input: AnalyticsRunsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsRun>, WorldError>> {
        Box::pin(async move {
            let mut input = to_wire(&input);
            if let Some(status) = take(&mut input, "status") {
                set(&mut input, "status", Value::Array(vec![status]));
            }
            read(page(self.rpc("analytics.runs.list", input).await?))
        })
    }
}

impl AnalyticsAttributes for RemoteWorld {
    fn list(
        &self,
        input: AnalyticsAttributesListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsAttributeKey>, WorldError>> {
        Box::pin(async move { self.ask("analytics.attributes.list", &input, page).await })
    }
}

impl AnalyticsSteps for RemoteWorld {
    fn get(
        &self,
        input: AnalyticsStepsGetInput,
    ) -> BoxFuture<'_, Result<AnalyticsStep, WorldError>> {
        Box::pin(async move {
            self.ask("analytics.steps.get", &input, |output| output)
                .await
        })
    }

    fn list(
        &self,
        input: AnalyticsStepsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsStep>, WorldError>> {
        Box::pin(async move { self.ask("analytics.steps.list", &input, page).await })
    }
}

impl AnalyticsEvents for RemoteWorld {
    fn get(
        &self,
        input: AnalyticsEventsGetInput,
    ) -> BoxFuture<'_, Result<AnalyticsEvent, WorldError>> {
        Box::pin(async move {
            self.ask("analytics.events.get", &input, |output| output)
                .await
        })
    }

    fn get_many(
        &self,
        input: AnalyticsEventsGetManyInput,
    ) -> BoxFuture<'_, Result<Vec<AnalyticsEvent>, WorldError>> {
        Box::pin(async move { self.ask("analytics.events.getMany", &input, list).await })
    }

    fn list(
        &self,
        input: AnalyticsEventsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsEvent>, WorldError>> {
        Box::pin(async move { self.ask("analytics.events.list", &input, page).await })
    }

    fn list_by_correlation_id(
        &self,
        input: AnalyticsEventsListByCorrelationIdInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsEvent>, WorldError>> {
        Box::pin(async move {
            self.ask("analytics.events.listByCorrelationId", &input, page)
                .await
        })
    }
}

impl AnalyticsHooks for RemoteWorld {
    fn get(
        &self,
        input: AnalyticsHooksGetInput,
    ) -> BoxFuture<'_, Result<AnalyticsHook, WorldError>> {
        Box::pin(async move {
            self.ask("analytics.hooks.get", &input, |output| output)
                .await
        })
    }

    fn list(
        &self,
        input: AnalyticsHooksListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsHook>, WorldError>> {
        Box::pin(async move { self.ask("analytics.hooks.list", &input, page).await })
    }
}

impl AnalyticsWaits for RemoteWorld {
    fn get(
        &self,
        input: AnalyticsWaitsGetInput,
    ) -> BoxFuture<'_, Result<AnalyticsWait, WorldError>> {
        Box::pin(async move {
            self.ask("analytics.waits.get", &input, |output| output)
                .await
        })
    }

    fn list(
        &self,
        input: AnalyticsWaitsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<AnalyticsWait>, WorldError>> {
        Box::pin(async move { self.ask("analytics.waits.list", &input, page).await })
    }
}

impl RemoteWorld {
    /// Returns a writer that sends a stream's writes over the server's
    /// stream socket, writing through the RPC while the socket opens and
    /// when it is declined or fails, and that settles the writes whose
    /// outcome is unknown. For five minutes after the server declined a
    /// socket, writes go through the RPC alone.
    fn write_session(&self, input: StreamsCreateWriteSessionInput) -> Box<dyn StreamWriteSession> {
        let client = self.inner.client.clone();
        let url = (!self.inner.declined.active())
            .then(|| client.write_session_url(&input.run_id.0, &input.name, &input.writer_id))
            .flatten();
        let writer = StreamWriter::new(self.clone(), client.clone(), input);
        let declining = self.inner.clone();
        crate::stream_socket::open(crate::stream_socket::SocketOptions {
            url,
            headers: Box::new(move || client.socket_headers()),
            fallback: Box::new(writer),
            reply_timeout: None,
            on_decline: Some(Arc::new(move || {
                declining
                    .declined
                    .note(crate::stream_socket::STREAM_SOCKET_PAUSE)
            })),
        })
    }
}

/// The longest one `runs.waitForTerminalStatus` call asks the server to
/// hold.
const MAX_CALL_WAIT: Duration = Duration::from_secs(30);

fn resolve_name(resolve: ResolveData) -> String {
    if resolve.is_none() { "none" } else { "all" }.to_owned()
}

/// How a stream read ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum End {
    /// The stream is closed and every chunk was sent.
    End,
    /// The read failed.
    Error,
}

/// A stream read's frames, read as they arrive.
pub(crate) struct StreamRead {
    reader: FrameReader,
    /// The index of the next chunk.
    pub(crate) next: i64,
    /// The chunks read.
    pub(crate) chunks: Vec<StreamChunk>,
    /// How the read ended, once it has.
    pub(crate) end: Option<End>,
}

impl StreamRead {
    /// Returns a read from `start`.
    pub(crate) fn new(start: i64) -> Self {
        StreamRead {
            reader: FrameReader::default(),
            next: start,
            chunks: Vec::new(),
            end: None,
        }
    }

    /// Reads bytes of the body. An error frame fails with its error.
    pub(crate) fn push(&mut self, bytes: &[u8]) -> Result<(), WorldError> {
        let frames = self.reader.push(bytes).map_err(transport)?;
        for frame in frames {
            match frame.kind() {
                "chunks" => {
                    let index = integer(&frame.meta, "index").unwrap_or(self.next.into()) as i64;
                    let chunks = wire::split_chunks(&frame.body).map_err(transport)?;
                    for (offset, chunk) in chunks.into_iter().enumerate() {
                        self.chunks.push(StreamChunk {
                            index: (index + offset as i64) as u64,
                            data: Payload::from(chunk),
                        });
                        self.next = index + offset as i64 + 1;
                    }
                }
                "end" => self.end = Some(End::End),
                "error" => {
                    self.end = Some(End::Error);
                    let error = get(&frame.meta, "error").cloned().unwrap_or(Value::Null);
                    return Err(wire::world_error_from(&error));
                }
                _ => {}
            }
        }
        Ok(())
    }
}

/// Reads `queue.queue`'s result.
fn queued(output: &Value) -> QueueResult {
    QueueResult {
        message_id: text(output, "messageId").unwrap_or_default().to_owned(),
    }
}

/// Reads one message's result of `queue.queueBatch`.
fn queued_in_batch(result: &Value) -> QueueBatchResult {
    match text(result, "error") {
        Some(error) if !error.is_empty() => {
            let code = if flag(result, "retryable") {
                WorldErrorCode::Internal
            } else {
                WorldErrorCode::InvalidArgument
            };
            Err(world_error(code, error))
        }
        _ => Ok(queued(result)),
    }
}

/// Reads `events.createBatch`'s result.
fn batch_result(output: Value) -> Result<EventBatchResult, WorldError> {
    let items = match get(&output, "results") {
        Some(Value::Array(items)) => items.clone(),
        _ => Vec::new(),
    };
    let mut results = Vec::new();
    for item in items {
        let status = integer(&item, "status").unwrap_or(200);
        if status == 200 {
            let mut item = item;
            take(&mut item, "status");
            results.push(read(fill_result(item)));
        } else if let Some(failure) = get(&item, "failure") {
            results.push(Err(wire::world_error_from(failure)));
        } else {
            results.push(Err(transport(
                "events.createBatch answered a failed event without its failure",
            )));
        }
    }
    let events = match get(&output, "events") {
        Some(Value::Array(events)) => events.iter().cloned().map(fill_event).collect(),
        _ => Vec::new(),
    };
    Ok(EventBatchResult {
        results,
        events: read(Value::Array(events))?,
        has_more: flag(&output, "hasMore"),
        allocated: integer(&output, "allocated").map(|n| n as u64),
    })
}

/// Fills an event write's result. A `run_started` of a running run is
/// answered with the run alone, which the core reads as such.
fn fill_result(mut value: Value) -> Value {
    for (key, fill_record) in [
        ("event", fill_event as fn(Value) -> Value),
        ("run", fill_run),
        ("step", fill_step),
        ("hook", fill_hook),
        ("wait", fill_wait),
    ] {
        if let Some(record) = take(&mut value, key) {
            set(&mut value, key, fill_record(record));
        }
    }
    if let Some(Value::Array(events)) = take(&mut value, "events") {
        set(
            &mut value,
            "events",
            Value::Array(events.into_iter().map(fill_event).collect()),
        );
    }
    value
}

/// Fills a page's missing fields, and those of its records.
fn fill_page(mut value: Value, fill_record: fn(Value) -> Value) -> Value {
    let data = match take(&mut value, "data") {
        Some(Value::Array(items)) => items.into_iter().map(fill_record).collect(),
        _ => Vec::new(),
    };
    set(&mut value, "data", Value::Array(data));
    fill(&mut value, "hasMore", Value::Bool(false));
    drop_empty(&mut value, &["cursor"]);
    value
}

fn page(value: Value) -> Value {
    fill_page(value, |record| record)
}

fn fill_chunks(mut output: Value) -> Value {
    fill(&mut output, "hasMore", Value::Bool(false));
    fill(&mut output, "done", Value::Bool(false));
    fill(&mut output, "data", Value::Array(Vec::new()));
    drop_empty(&mut output, &["cursor"]);
    output
}

fn list(value: Value) -> Value {
    if value.is_null() {
        Value::Array(Vec::new())
    } else {
        value
    }
}

// A missing field is its type's zero value.

fn fill_run(mut run: Value) -> Value {
    zero(
        &mut run,
        &["runId", "workflowName"],
        &["specVersion", "createdAt", "updatedAt"],
    );
    fill(&mut run, "status", Value::Text("pending".into()));
    drop_empty(&mut run, &["input", "output", "error"]);
    run
}

fn fill_step(mut step: Value) -> Value {
    zero(
        &mut step,
        &["runId", "stepId", "stepName"],
        &["attempt", "specVersion", "createdAt", "updatedAt"],
    );
    fill(&mut step, "status", Value::Text("pending".into()));
    drop_empty(&mut step, &["input", "output", "error"]);
    step
}

fn fill_hook(mut hook: Value) -> Value {
    zero(
        &mut hook,
        &["runId", "hookId", "token"],
        &["specVersion", "createdAt"],
    );
    fill(&mut hook, "isWebhook", Value::Bool(false));
    let mut context = take(&mut hook, "resumeContext").unwrap_or(Value::Map(Vec::new()));
    zero(&mut context, &["workflowName"], &["runSpecVersion"]);
    set(&mut hook, "resumeContext", context);
    drop_empty(&mut hook, &["metadata"]);
    hook
}

pub(super) fn fill_event(mut event: Value) -> Value {
    zero(
        &mut event,
        &["runId", "eventId"],
        &["createdAt", "specVersion"],
    );
    drop_empty(&mut event, &["resumeId"]);
    event
}

fn fill_wait(mut wait: Value) -> Value {
    zero(
        &mut wait,
        &["waitId", "runId"],
        &["createdAt", "updatedAt", "specVersion"],
    );
    fill(&mut wait, "status", Value::Text("waiting".into()));
    wait
}

fn zero(value: &mut Value, texts: &[&str], numbers: &[&str]) {
    for key in texts {
        fill(value, key, Value::Text(String::new()));
    }
    for key in numbers {
        fill(value, key, int(0));
    }
}

pub(super) fn read<T: DeserializeOwned>(value: Value) -> Result<T, WorldError> {
    from_wire(value)
        .map_err(|error| transport(format!("the server's answer does not decode: {error}")))
}
