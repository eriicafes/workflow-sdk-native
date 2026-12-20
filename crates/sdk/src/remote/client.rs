//! [`RemoteWorld`]: a World served by a World Remote server.

use std::sync::Arc;
use std::time::Duration;

use ciborium::value::Value;
use serde::de::DeserializeOwned;
use workflow_native_core::protocol::client::{
    ClientCall, ClientFeatures, ClientResult, Page, StreamChunk, StreamChunksPage,
    StreamsGetChunksInput,
};
use workflow_native_core::protocol::entities::Hook;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::queue::QueueResult;
use workflow_native_core::protocol::time::Millis;
use workflow_native_core::protocol::world::{
    Capabilities, EventBatchResult, EventPage, EventResult, WorldCall, WorldError, WorldErrorCode,
    WorldResult,
};

use crate::wire::delivery;
use crate::wire::{
    self, FrameReader, drop_empty, fill, flag, from_wire, get, incoming, int, integer, map, set,
    take, text, to_wire,
};
use crate::world::{BoxFuture, World, unsupported, world_error};

/// How [`RemoteWorld::connect`] reaches the server.
#[derive(Clone, Debug, Default)]
pub struct Config {
    /// The server's base URL, such as `https://app.example.com/v1/workflow`.
    pub url: String,
    /// Sent as a bearer token with every request, and required of the
    /// deliveries [`queue`](super::queue()) serves.
    pub token: Option<String>,
    /// Sent with every request, such as a session cookie or a signature.
    pub headers: http::HeaderMap,
    /// The HTTP client, such as one with a proxy or client certificate.
    /// Without one, a default client is used.
    pub client: Option<reqwest::Client>,
    /// The deployment this process runs, such as its image tag or commit,
    /// which the runs it starts record. Without one, the World reports the
    /// server's deployment.
    pub deployment_id: Option<String>,
}

impl Config {
    /// Returns the config `WORKFLOW_REMOTE_URL`, `WORKFLOW_REMOTE_TOKEN`
    /// and `WORKFLOW_REMOTE_DEPLOYMENT_ID` give.
    pub fn from_env() -> Self {
        let var = |name| {
            std::env::var(name)
                .ok()
                .filter(|value: &String| !value.is_empty())
        };
        Config {
            url: var("WORKFLOW_REMOTE_URL").unwrap_or_default(),
            token: var("WORKFLOW_REMOTE_TOKEN"),
            deployment_id: var("WORKFLOW_REMOTE_DEPLOYMENT_ID"),
            ..Default::default()
        }
    }
}

/// A World served by a World Remote server over HTTP, such as one
/// [`handler`] serves.
///
/// The server pushes its runs' deliveries to the app's flow route, which
/// [`queue`](super::queue()) serves.
///
/// [`handler`]: crate::server::handler
#[derive(Clone)]
pub struct RemoteWorld {
    inner: Arc<Inner>,
}

struct Inner {
    transport: Transport,
    deployment_id: Option<String>,
    spec: Spec,
}

/// How requests reach the server.
struct Transport {
    base: String,
    token: Option<String>,
    headers: http::HeaderMap,
    http: reqwest::Client,
}

/// What the handshake said.
struct Spec {
    spec_version: u32,
    deployment_id: String,
    capabilities: Capabilities,
    features: ClientFeatures,
    stream_read: bool,
}

impl RemoteWorld {
    /// Connects to the server `config` names and makes the handshake.
    pub async fn connect(config: Config) -> Result<Self, WorldError> {
        if config.url.is_empty() {
            return Err(world_error(
                WorldErrorCode::InvalidArgument,
                "the server's URL is not set",
            ));
        }
        let transport = Transport {
            base: config.url.trim_end_matches('/').to_owned(),
            token: config.token,
            headers: config.headers,
            http: config.client.unwrap_or_default(),
        };
        let output = transport.rpc("world.spec", Value::Null).await?;
        let capabilities = get(&output, "capabilities").cloned().unwrap_or(Value::Null);
        let features = get(&output, "features").cloned().unwrap_or(Value::Null);
        let max_delay = integer(&features, "maxQueueDelayMs").unwrap_or(0);
        let spec = Spec {
            spec_version: integer(&output, "specVersion").unwrap_or(0) as u32,
            deployment_id: text(&output, "deploymentId").unwrap_or_default().to_owned(),
            capabilities: Capabilities {
                in_band_fence: flag(&capabilities, "inBandFence"),
                batch: true,
                deployment_affinity: flag(&capabilities, "deploymentAffinity"),
                hook_retention: get(&capabilities, "hookRetention")
                    .is_some_and(|retention| flag(retention, "active")),
                hook_force_claim: flag(&capabilities, "hookForceClaim"),
                lock_ticks: false,
                max_queue_delay: (max_delay > 0).then_some(Millis(max_delay as u64)),
            },
            features: ClientFeatures {
                analytics: flag(&features, "analytics"),
                set_attributes: flag(&features, "setAttributes"),
                delete_data: flag(&features, "deleteData"),
            },
            stream_read: flag(&features, "streamRead"),
        };
        Ok(RemoteWorld {
            inner: Arc::new(Inner {
                transport,
                deployment_id: config.deployment_id.filter(|id| !id.is_empty()),
                spec,
            }),
        })
    }

    /// Connects with the config [`Config::from_env`] reads.
    pub async fn from_env() -> Result<Self, WorldError> {
        if std::env::var("WORKFLOW_REMOTE_URL")
            .unwrap_or_default()
            .is_empty()
        {
            return Err(world_error(
                WorldErrorCode::InvalidArgument,
                "WORKFLOW_REMOTE_URL is not set",
            ));
        }
        Self::connect(Config::from_env()).await
    }

    /// The Workflow SDK spec version of the runs the server's World
    /// creates.
    pub fn spec_version(&self) -> u32 {
        self.inner.spec.spec_version
    }

    /// The token the World sends.
    pub(crate) fn token(&self) -> Option<&str> {
        self.inner.transport.token.as_deref()
    }

    /// Calls a method.
    async fn rpc(&self, method: &str, input: Value) -> Result<Value, WorldError> {
        self.inner.transport.rpc(method, input).await
    }

    async fn world_call(&self, call: WorldCall) -> Result<WorldResult, WorldError> {
        match call {
            WorldCall::RunsGet { run_id } => {
                let output = self
                    .rpc("runs.get", map(vec![("runId", Value::Text(run_id.0))]))
                    .await?;
                Ok(WorldResult::Run(Box::new(read(fill_run(output))?)))
            }
            WorldCall::EventsList(input) => {
                let mut pagination = map(Vec::new());
                if let Some(cursor) = input.cursor {
                    set(&mut pagination, "cursor", Value::Text(cursor));
                }
                if let Some(limit) = input.limit {
                    set(&mut pagination, "limit", int(i64::from(limit)));
                }
                let input = map(vec![
                    ("runId", Value::Text(input.run_id.0)),
                    ("pagination", pagination),
                ]);
                let mut output = fill_page(self.rpc("events.list", input).await?, fill_event);
                let has_more = flag(&output, "hasMore");
                let snapshot = take(&mut output, "snapshot");
                let mut page: EventPage = read(map(vec![
                    (
                        "data",
                        get(&output, "data")
                            .cloned()
                            .unwrap_or(Value::Array(vec![])),
                    ),
                    (
                        "maxEvents",
                        get(&output, "maxEvents").cloned().unwrap_or(Value::Null),
                    ),
                ]))?;
                page.cursor = text(&output, "cursor")
                    .filter(|cursor| has_more && !cursor.is_empty())
                    .map(str::to_owned);
                page.in_band_count = snapshot
                    .as_ref()
                    .and_then(|snapshot| integer(snapshot, "inBandCount"))
                    .map(|count| count as u64);
                Ok(WorldResult::Events(page))
            }
            WorldCall::EventsGet { run_id, event_id } => {
                let input = map(vec![
                    ("runId", Value::Text(run_id.0)),
                    ("eventId", Value::Text(event_id.0)),
                ]);
                let event = read(fill_event(self.rpc("events.get", input).await?))?;
                Ok(WorldResult::Event(Box::new(EventResult {
                    event,
                    events: Vec::new(),
                    more_events: false,
                    run: None,
                    step: None,
                    hook: None,
                    wait: None,
                    step_created: false,
                    in_band_count: 0,
                    max_events: None,
                    lock_handoffs: Vec::new(),
                    lock_tick: None,
                })))
            }
            WorldCall::EventsCreateRun(input) => {
                let output = self.rpc("events.createRun", to_wire(&input)).await?;
                Ok(WorldResult::Event(Box::new(event_result(output)?)))
            }
            WorldCall::EventsCreate(input) => {
                let output = self.rpc("events.create", to_wire(&input)).await?;
                Ok(WorldResult::Event(Box::new(event_result(output)?)))
            }
            WorldCall::EventsCreateBatch(input) => {
                let output = self.rpc("events.createBatch", to_wire(&input)).await?;
                Ok(WorldResult::EventBatch(batch_result(output)?))
            }
            WorldCall::Queue(message) => {
                let output = self
                    .rpc("queue.queue", delivery::queue_input(&message))
                    .await?;
                Ok(WorldResult::Queued(QueueResult {
                    message_id: text(&output, "messageId").unwrap_or_default().to_owned(),
                }))
            }
            WorldCall::QueueBatch { items } => {
                let items = items.iter().map(delivery::queue_input).collect();
                let output = self
                    .rpc(
                        "queue.queueBatch",
                        map(vec![("items", Value::Array(items))]),
                    )
                    .await?;
                let results = match output {
                    Value::Array(results) => results,
                    _ => Vec::new(),
                };
                Ok(WorldResult::QueuedBatch(
                    results
                        .iter()
                        .map(|result| match text(result, "error") {
                            Some(error) if !error.is_empty() => {
                                let code = if flag(result, "retryable") {
                                    WorldErrorCode::Internal
                                } else {
                                    WorldErrorCode::InvalidArgument
                                };
                                Err(world_error(code, error))
                            }
                            _ => Ok(QueueResult {
                                message_id: text(result, "messageId")
                                    .unwrap_or_default()
                                    .to_owned(),
                            }),
                        })
                        .collect(),
                ))
            }
            WorldCall::EncryptionKey {
                run_id,
                deployment_id,
            } => {
                let input = map(vec![
                    ("runId", Value::Text(run_id.0)),
                    ("deploymentId", Value::Text(deployment_id)),
                ]);
                Ok(WorldResult::EncryptionKey(
                    match self.rpc("runs.encryptionKey", input).await? {
                        Value::Bytes(key) if !key.is_empty() => Some(Payload(key)),
                        _ => None,
                    },
                ))
            }
            WorldCall::StreamsWrite {
                run_id,
                name,
                chunks,
            } => {
                let chunks = chunks
                    .into_iter()
                    .map(|chunk| Value::Bytes(chunk.0))
                    .collect();
                let input = map(vec![
                    ("runId", Value::Text(run_id.0)),
                    ("name", Value::Text(name)),
                    ("chunks", Value::Array(chunks)),
                ]);
                self.rpc("streams.writeMulti", input).await?;
                Ok(WorldResult::Done)
            }
            call @ (WorldCall::QueueLockTick { .. } | WorldCall::LocksTick(_)) => {
                Err(unsupported(world_method(&call)))
            }
        }
    }

    async fn client_rpc(&self, call: ClientCall) -> Result<ClientResult, WorldError> {
        if call.is_analytics() && !self.inner.spec.features.analytics {
            return Err(unsupported(call.method()));
        }
        match call {
            ClientCall::RunsList(input) if input.status.as_ref().is_some_and(Vec::is_empty) => {
                Ok(ClientResult::Runs(Page::default()))
            }
            ClientCall::RunsSetAttributes(input) => {
                let run_id = input.run_id.clone();
                let call = ClientCall::RunsSetAttributes(input);
                let (method, input) = split(&call);
                self.rpc(method, input).await?;
                let output = self
                    .rpc("runs.get", map(vec![("runId", Value::Text(run_id.0))]))
                    .await?;
                let run: workflow_native_core::protocol::entities::Run = read(fill_run(output))?;
                Ok(ClientResult::Attributes(run.attributes))
            }
            ClientCall::StreamsGetChunks(input) => self.get_chunks(input).await,
            call => {
                let (method, input) = split(&call);
                let output = self.rpc(method, input).await?;
                client_result(&call, output)
            }
        }
    }

    /// Reads a stream's chunks: through the stream read route when the call
    /// waits and the server serves it, and with `streams.getChunks`
    /// otherwise.
    async fn get_chunks(
        &self,
        mut input: StreamsGetChunksInput,
    ) -> Result<ClientResult, WorldError> {
        let start = match input
            .cursor
            .as_deref()
            .map(|cursor| cursor.strip_prefix(INDEX_CURSOR))
        {
            Some(Some(index)) => index.parse::<i64>().ok(),
            Some(None) => None,
            None => Some(input.start_index.unwrap_or(0)),
        };
        let wait = input.wait.map_or(0, |wait| wait.0);
        if let Some(start) = start {
            if wait > 0 && self.inner.spec.stream_read {
                return self
                    .read_stream(
                        &input.run_id.0,
                        &input.name,
                        start,
                        Duration::from_millis(wait),
                    )
                    .await
                    .map(ClientResult::StreamChunks);
            }
            input.cursor = None;
            input.start_index = Some(start);
        }
        let call = ClientCall::StreamsGetChunks(input);
        let (method, input) = split(&call);
        let output = self.rpc(method, input).await?;
        client_result(&call, output)
    }

    /// Reads a stream's chunks from `start` through the stream read route,
    /// until some arrive, the stream ends or `wait` passes.
    async fn read_stream(
        &self,
        run_id: &str,
        name: &str,
        start: i64,
        wait: Duration,
    ) -> Result<StreamChunksPage, WorldError> {
        let url = format!(
            "{}/runs/{}/streams/{}?startIndex={start}",
            self.inner.transport.base,
            encode_segment(run_id),
            encode_segment(name)
        );
        let request = self.inner.transport.request(reqwest::Method::GET, url);
        let deadline = tokio::time::Instant::now() + wait;
        let mut read = StreamRead::new(start);
        let page = |read: &StreamRead| StreamChunksPage {
            data: read.chunks.clone(),
            cursor: Some(format!("{INDEX_CURSOR}{}", read.next)),
            has_more: false,
            done: read.end == Some(End::End),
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
    fn capabilities(&self) -> Capabilities {
        self.inner.spec.capabilities.clone()
    }

    fn deployment_id(&self) -> String {
        self.inner
            .deployment_id
            .clone()
            .unwrap_or_else(|| self.inner.spec.deployment_id.clone())
    }

    fn call(&self, call: WorldCall) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
        Box::pin(self.world_call(call))
    }

    fn client_call(&self, call: ClientCall) -> BoxFuture<'_, Result<ClientResult, WorldError>> {
        Box::pin(self.client_rpc(call))
    }

    fn client_features(&self) -> ClientFeatures {
        self.inner.spec.features
    }

    fn hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Hook, WorldError>> {
        Box::pin(async move {
            let output = self
                .rpc(
                    "hooks.getByToken",
                    map(vec![("token", Value::Text(token.to_owned()))]),
                )
                .await?;
            read(fill_hook(output))
        })
    }
}

/// The cursor of a read through the stream read route: the index of the
/// next chunk.
const INDEX_CURSOR: &str = "index:";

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
                            data: Payload(chunk),
                        });
                        self.next = index + offset as i64 + 1;
                    }
                }
                "end" => self.end = Some(End::End),
                "error" => {
                    self.end = Some(End::Error);
                    let error = get(&frame.meta, "error").cloned().unwrap_or(Value::Null);
                    return Err(wire::world_error_of(&error));
                }
                _ => {}
            }
        }
        Ok(())
    }
}

impl Transport {
    /// Returns a request with the token and headers.
    fn request(&self, method: reqwest::Method, url: String) -> reqwest::RequestBuilder {
        let mut request = self.http.request(method, url).headers(self.headers.clone());
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        request
    }

    /// Makes an RPC request.
    async fn rpc(&self, method: &str, input: Value) -> Result<Value, WorldError> {
        let body = map(vec![
            ("method", Value::Text(method.to_owned())),
            ("input", input),
            ("rpcVersion", Value::Integer(wire::RPC_VERSION.into())),
        ]);
        let response = self
            .request(reqwest::Method::POST, format!("{}/rpc", self.base))
            .header(http::header::CONTENT_TYPE, wire::CONTENT_TYPE)
            .body(wire::encode(&body))
            .send()
            .await
            .map_err(|error| transport(format!("{method}: {error}")))?;
        let status = response.status();
        if status != http::StatusCode::OK {
            return Err(transport(format!("{method}: the server answered {status}")));
        }
        let body = response
            .bytes()
            .await
            .map_err(|error| transport(format!("{method}: {error}")))?;
        let mut answer =
            wire::decode(&body).map_err(|error| transport(format!("{method}: {error}")))?;
        if let Some(error) = take(&mut answer, "error").filter(|error| !error.is_null()) {
            return Err(wire::world_error_of(&error));
        }
        Ok(incoming(
            take(&mut answer, "output").unwrap_or(Value::Null),
            None,
        ))
    }
}

/// Splits a client call into its method and wire input.
fn split(call: &ClientCall) -> (&'static str, Value) {
    let mut value = to_wire(call);
    (
        call.method(),
        take(&mut value, "input").unwrap_or(Value::Null),
    )
}

/// Reads a client call's output.
fn client_result(call: &ClientCall, output: Value) -> Result<ClientResult, WorldError> {
    Ok(match call {
        ClientCall::RunsList(_) => ClientResult::Runs(read(fill_page(output, fill_run))?),
        ClientCall::RunsSetAttributes(_) => ClientResult::Attributes(Default::default()),
        ClientCall::RunsDeleteDataMany(_) => ClientResult::DeletedData(read(output)?),
        ClientCall::StepsGet(_) => ClientResult::Step(Box::new(read(fill_step(output))?)),
        ClientCall::StepsList(_) => ClientResult::Steps(read(fill_page(output, fill_step))?),
        ClientCall::EventsList(_) => ClientResult::Events(read(fill_page(output, fill_event))?),
        ClientCall::EventsListByCorrelationId(_) => {
            ClientResult::CorrelatedEvents(read(fill_page(output, fill_event))?)
        }
        ClientCall::HooksGet(_) => ClientResult::Hook(Box::new(read(fill_hook(output))?)),
        ClientCall::HooksList(_) => ClientResult::Hooks(read(fill_page(output, fill_hook))?),
        ClientCall::StreamsClose(_) => ClientResult::Done,
        ClientCall::StreamsGetChunks(_) => {
            let mut output = output;
            fill(&mut output, "hasMore", Value::Bool(false));
            fill(&mut output, "done", Value::Bool(false));
            fill(&mut output, "data", Value::Array(Vec::new()));
            drop_empty(&mut output, &["cursor"]);
            ClientResult::StreamChunks(read(output)?)
        }
        ClientCall::StreamsGetInfo(_) => ClientResult::StreamInfo(read(output)?),
        ClientCall::StreamsList(_) => ClientResult::StreamNames(read(list(output))?),
        ClientCall::AnalyticsRunsGet(_) => ClientResult::AnalyticsRun(Box::new(read(output)?)),
        ClientCall::AnalyticsRunsList(_) => ClientResult::AnalyticsRuns(read(page(output))?),
        ClientCall::AnalyticsAttributesList(_) => {
            ClientResult::AnalyticsAttributes(read(page(output))?)
        }
        ClientCall::AnalyticsStepsGet(_) => ClientResult::AnalyticsStep(Box::new(read(output)?)),
        ClientCall::AnalyticsStepsList(_) => ClientResult::AnalyticsSteps(read(page(output))?),
        ClientCall::AnalyticsEventsGet(_) => ClientResult::AnalyticsEvent(Box::new(read(output)?)),
        ClientCall::AnalyticsEventsGetMany(_) => {
            ClientResult::AnalyticsEventsByIds(read(list(output))?)
        }
        ClientCall::AnalyticsEventsList(_) | ClientCall::AnalyticsEventsListByCorrelationId(_) => {
            ClientResult::AnalyticsEvents(read(page(output))?)
        }
        ClientCall::AnalyticsHooksGet(_) => ClientResult::AnalyticsHook(Box::new(read(output)?)),
        ClientCall::AnalyticsHooksList(_) => ClientResult::AnalyticsHooks(read(page(output))?),
        ClientCall::AnalyticsWaitsGet(_) => ClientResult::AnalyticsWait(Box::new(read(output)?)),
        ClientCall::AnalyticsWaitsList(_) => ClientResult::AnalyticsWaits(read(page(output))?),
    })
}

/// Reads an event write's result. A `run_started` of a running run, which
/// the server answers with the run alone, is `run_already_started`.
fn event_result(output: Value) -> Result<EventResult, WorldError> {
    let mut output = output;
    if get(&output, "event").is_none() {
        let mut error = world_error(WorldErrorCode::Conflict, "the run has already started");
        error.sentinel = "run_already_started".into();
        error.name = Some("EntityConflictError".into());
        return Err(error);
    }
    take(&mut output, "allocated");
    if let Some(more) = take(&mut output, "hasMore") {
        set(&mut output, "moreEvents", more);
    }
    read(fill_result(output))
}

/// Reads `events.createBatch`'s result.
fn batch_result(output: Value) -> Result<EventBatchResult, WorldError> {
    let in_band_count = integer(&output, "inBandCount").unwrap_or(0) as i64;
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
            fill(&mut item, "inBandCount", int(in_band_count));
            results.push(event_result(item));
        } else if let Some(failure) = get(&item, "failure") {
            results.push(Err(wire::world_error_of(failure)));
        } else {
            results.push(Err(wire::world_error_of(&map(vec![
                ("code", get(&item, "error").cloned().unwrap_or(Value::Null)),
                (
                    "message",
                    get(&item, "message").cloned().unwrap_or(Value::Null),
                ),
            ]))));
        }
    }
    let events = match get(&output, "events") {
        Some(Value::Array(events)) => events.iter().cloned().map(fill_event).collect(),
        _ => Vec::new(),
    };
    Ok(EventBatchResult {
        results,
        events: read(Value::Array(events))?,
        more_events: flag(&output, "hasMore"),
    })
}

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
    fill(&mut value, "inBandCount", int(0));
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
        &["inBandCount", "specVersion", "createdAt", "updatedAt"],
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

fn fill_event(mut event: Value) -> Value {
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

fn read<T: DeserializeOwned>(value: Value) -> Result<T, WorldError> {
    from_wire(value)
        .map_err(|error| transport(format!("the server's answer does not decode: {error}")))
}

fn transport(message: impl Into<String>) -> WorldError {
    world_error(
        WorldErrorCode::Internal,
        format!("world-remote: {}", message.into()),
    )
}

fn world_method(call: &WorldCall) -> &'static str {
    match call {
        WorldCall::QueueLockTick { .. } => "queue.lockTick",
        WorldCall::LocksTick(_) => "locks.tick",
        _ => "",
    }
}

/// Percent-encodes a URL path segment.
fn encode_segment(segment: &str) -> String {
    let mut out = String::new();
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}
