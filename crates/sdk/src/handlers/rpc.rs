//! The RPC.

use bytes::Bytes;
use ciborium::value::Value;
use http::{StatusCode, header};
use serde::de::DeserializeOwned;
use std::sync::Arc;
use std::time::Duration;
use workflow_native_core::protocol::SPEC_VERSION;
use workflow_native_core::protocol::client::{
    ClientCall, ClientResult, StreamChunksPage, StreamsGetChunksInput,
};
use workflow_native_core::protocol::entities::{self, Hook};
use workflow_native_core::protocol::event::{
    EventKind, EventType, NewEvent, RunCancelledData, RunCreatedData,
};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::queue::{
    QueueBatchInput, QueueInput, QueueOptions, QueuePayload, WorkflowInvokePayload,
    workflow_queue_name,
};
use workflow_native_core::protocol::status::Status;
use workflow_native_core::protocol::time::Millis;
use workflow_native_core::protocol::world::{EventsCreateOptions, Spec};

use super::usage;
use crate::DeploymentId;
use crate::client::{Client, queue_prefix};
use crate::start::start_deployment_id;
use crate::wire::{
    self, Failure, drop_empty, flag, from_wire, get, incoming, int, integer, invalid, map, set,
    take, text, to_wire,
};
use crate::worlds::{
    EventResult, EventsCreateBatchInput, EventsCreateInput, EventsGetInput, EventsListInput,
    HooksGetByTokenInput, LockTickParams, Pagination, ResolveData, RunsGetEncryptionKeyInput,
    RunsGetInput, StreamsWriteMultiInput, World, WorldError, WorldErrorCode, unsupported,
    world_error,
};

/// The longest a request is held for `runs.waitForTerminalStatus` or
/// `streams.getChunks`.
pub(crate) const MAX_WAIT: Duration = Duration::from_secs(30);

/// How often a wait reads again when the World answers at once.
pub(crate) const POLL: Duration = Duration::from_millis(100);

/// The largest RPC request body.
pub(crate) const MAX_BODY: usize = 8 << 20;

/// What the handlers serve.
pub(crate) struct Server {
    pub(crate) world: Arc<dyn World>,
    pub(crate) manifest: Option<Value>,
    /// Whether stream reads and the stream socket are served beside the
    /// RPC, which `world.spec` announces as `streamRead`.
    stream_read: bool,
}

impl Server {
    /// Returns the server of `world`, serving `manifest` at
    /// `client.manifest` when there is one.
    pub(crate) fn new(world: Arc<dyn World>, manifest: Option<Value>, stream_read: bool) -> Self {
        Server {
            world,
            manifest,
            stream_read,
        }
    }
}

impl Server {
    pub(crate) fn stream_read(&self) -> bool {
        self.stream_read
    }

    pub(crate) fn client(&self) -> Client {
        Client::from_arc(self.world.clone())
    }

    /// Answers an RPC request.
    async fn dispatch(&self, method: &str, input: Value) -> Result<Value, Failure> {
        let world = &self.world;
        match method {
            "world.spec" => Ok(self.spec()),
            "world.getDeploymentId" => Ok(Value::Text(world.deployment_id())),
            "runs.get" => {
                let input = incoming(input, None);
                let run_id = run_id(&input)?;
                let mut run = self.run(&run_id).await?;
                if resolve_none(&input) {
                    run.strip_data();
                }
                Ok(to_wire(&run))
            }
            "runs.list" => {
                let mut input = incoming(input, None);
                drop_empty(&mut input, &["workflowName", "status"]);
                self.client_call("runs.list", input).await
            }
            "runs.waitForTerminalStatus" => {
                let input = incoming(input, None);
                let run_id = run_id(&input)?;
                let timeout = integer(&input, "timeout").unwrap_or(0).max(0) as u64;
                let deadline =
                    tokio::time::Instant::now() + Duration::from_millis(timeout).min(MAX_WAIT);
                let mut run = loop {
                    let run = self.run(&run_id).await?;
                    if is_terminal(run.status) || tokio::time::Instant::now() >= deadline {
                        break run;
                    }
                    tokio::time::sleep_until((tokio::time::Instant::now() + POLL).min(deadline))
                        .await;
                };
                if resolve_none(&input) {
                    run.strip_data();
                }
                Ok(to_wire(&run))
            }
            "runs.setAttributes" => {
                let input = incoming(input, None);
                self.client_call("runs.setAttributes", input).await?;
                Ok(empty())
            }
            "runs.deleteDataMany"
            | "steps.get"
            | "steps.list"
            | "hooks.get"
            | "streams.getInfo"
            | "streams.list" => self.client_call(method, incoming(input, None)).await,
            "runs.getEncryptionKey" => {
                let input = incoming(input, None);
                let key = RunsGetEncryptionKeyInput {
                    run_id: run_id(&input)?,
                    deployment_id: text(&input, "deploymentId").unwrap_or_default().to_owned(),
                };
                match world.runs().get_encryption_key(key).await {
                    Ok(Some(key)) => Ok(Value::Bytes(key.0.to_vec())),
                    Ok(_) => Ok(Value::Null),
                    Err(error) if error.code == WorldErrorCode::Unimplemented => Ok(Value::Null),
                    Err(error) => Err(error.into()),
                }
            }
            "events.create" => {
                let mut input = incoming(input, None);
                let resolve = get(&input, "options").is_some_and(resolve_none);
                if let Some(options) = get(&input, "options").cloned() {
                    set(&mut input, "options", event_options(options));
                }
                if let Some(mut event) = take(&mut input, "event") {
                    // A run_created creates its run at the World's spec
                    // version unless it names one, and under a new ID when
                    // it names none.
                    if text(&event, "eventType") == Some("run_created") {
                        if integer(&event, "specVersion").unwrap_or(0) == 0 {
                            set(
                                &mut event,
                                "specVersion",
                                int(i64::from(world.spec_version())),
                            );
                        }
                        if text(&input, "runId").is_none_or(str::is_empty) {
                            set(
                                &mut input,
                                "runId",
                                Value::Text(world.create_run_id("").await?),
                            );
                        }
                    }
                    set(&mut input, "event", event_write(event));
                }
                let input: EventsCreateInput = decode(input)?;
                let run_id = input.run_id.clone();
                let result = world.events().create(input).await;
                self.event_answer(&run_id, result, resolve).await
            }
            "events.createBatch" => self.create_batch(incoming(input, None)).await,
            "events.get" => {
                let input = incoming(input, None);
                let get = EventsGetInput {
                    run_id: run_id(&input)?,
                    event_id: text(&input, "eventId").unwrap_or_default().into(),
                };
                let mut event = world.events().get(get).await?.event;
                if resolve_none(&input) {
                    event.strip_data();
                }
                Ok(to_wire(&event))
            }
            "events.list" => {
                let mut input = incoming(input, None);
                drop_empty(&mut input, &["runId"]);
                let input = decode(list_input(input))?;
                Ok(to_wire(&world.events().list(input).await?))
            }
            "events.listByCorrelationId" | "hooks.list" => {
                let mut input = incoming(input, None);
                drop_empty(&mut input, &["runId"]);
                self.client_call(method, input).await
            }
            "hooks.getByToken" => {
                let input = incoming(input, None);
                let token = text(&input, "token").unwrap_or_default();
                let mut hook = self.hook(token).await?;
                if resolve_none(&input) {
                    hook.strip_data();
                }
                Ok(to_wire(&hook))
            }
            "queue.queue" => {
                let input: QueueInput = decode(incoming(input, None))?;
                let result = world.queue(input).await?;
                Ok(map(vec![("messageId", Value::Text(result.message_id))]))
            }
            "queue.queueBatch" => self.queue_batch(decode(incoming(input, None))?).await,
            "locks.tick" => {
                let input: LockTickParams = decode(incoming(input, None))?;
                let locks = world.locks().ok_or_else(|| unsupported("locks.tick"))?;
                Ok(to_wire(&locks.tick(input).await?))
            }
            "streams.write"
            | "streams.writeMulti"
            | "client.streams.write"
            | "client.streams.writeMulti" => {
                let input = incoming(input, None);
                let chunks = match get(&input, "chunks") {
                    Some(Value::Array(chunks)) => chunks.clone(),
                    _ => get(&input, "chunk").cloned().into_iter().collect(),
                };
                let chunks = chunks
                    .into_iter()
                    .map(|chunk| match chunk {
                        Value::Bytes(bytes) => Ok(Payload::from(bytes)),
                        _ => Err(invalid("a chunk is not bytes")),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let write = StreamsWriteMultiInput {
                    run_id: run_id(&input)?,
                    name: text(&input, "name").unwrap_or_default().to_owned(),
                    chunks,
                };
                world.streams().write_multi(write).await?;
                Ok(empty())
            }
            "streams.close" | "client.streams.close" => {
                self.client_call("streams.close", incoming(input, None))
                    .await?;
                Ok(empty())
            }
            "streams.getChunks" => {
                let input: StreamsGetChunksInput = decode(chunks_input(incoming(input, None)))?;
                let page = get_chunks(world.as_ref(), input).await?;
                Ok(to_wire(&page))
            }
            "analytics.usage.getRun" => {
                let input = incoming(input, None);
                usage::run_usage(world.as_ref(), &run_id(&input)?).await
            }
            method if method.starts_with("analytics.") => {
                if !world.features().analytics {
                    return Err(unsupported(method).into());
                }
                self.client_call(method, incoming(input, None)).await
            }
            "client.runs.create" => self.create_run(incoming(input, None)).await,
            "client.runs.cancel" => {
                let input = incoming(input, None);
                let reason = text(&input, "reason").unwrap_or_default().to_owned();
                let event = NewEvent {
                    kind: EventKind::RunCancelled((!reason.is_empty()).then_some(
                        RunCancelledData {
                            cancel_reason: reason,
                        },
                    )),
                    correlation_id: String::new(),
                    occurred_at: None,
                    consumed_through: None,
                    spec_version: SPEC_VERSION,
                };
                let create = EventsCreateInput {
                    run_id: run_id(&input)?,
                    event,
                    options: EventsCreateOptions::default(),
                };
                world.events().create(create).await?;
                Ok(empty())
            }
            "client.runs.wake" => {
                let input = incoming(input, None);
                let run_id = run_id(&input)?;
                let listed: Vec<String> = match get(&input, "correlationIds") {
                    Some(value) => from_wire(value.clone()).map_err(invalid)?,
                    None => Vec::new(),
                };
                let woken = self.wake(&run_id, &listed).await?;
                Ok(int(woken as i64))
            }
            "client.runs.newId" => {
                let input = incoming(input, None);
                let region = text(&input, "region").unwrap_or_default();
                Ok(Value::Text(world.create_run_id(region).await?))
            }
            "client.runs.startDeployment" => {
                let input = incoming(input, None);
                let deployment = if flag(&input, "latest") {
                    DeploymentId::Latest
                } else {
                    DeploymentId::Id(text(&input, "deploymentId").unwrap_or_default().to_owned())
                };
                let deployment = start_deployment_id(&**world, deployment).await?;
                Ok(Value::Text(deployment))
            }
            "client.hooks.resume" => {
                let input = incoming(input, None);
                let token = text(&input, "token").unwrap_or_default();
                let hook = self.hook(token).await?;
                let data = match get(&input, "data") {
                    Some(Value::Bytes(bytes)) => Payload::from(bytes.as_slice()),
                    _ => return Err(invalid("client.hooks.resume needs data")),
                };
                let resume_id = text(&input, "resumeId")
                    .filter(|id| !id.is_empty())
                    .map(str::to_owned);
                self.client().resume(&hook, data, resume_id).await?;
                Ok(empty())
            }
            "client.manifest" => self.manifest.clone().ok_or_else(|| {
                let mut error = unsupported("client.manifest");
                error.message = "the server has no manifest".into();
                error.into()
            }),
            _ => Err(invalid(format!("unknown method {method:?}"))),
        }
    }

    /// The handshake.
    fn spec(&self) -> Value {
        let mut features = self.world.features();
        features.create_batch = true;
        features.usage = true;
        features.manifest = self.manifest.is_some();
        features.stream_read = self.stream_read;
        to_wire(&Spec {
            rpc_version: wire::RPC_VERSION as u32,
            spec_version: self.world.spec_version(),
            deployment_id: self.world.deployment_id(),
            capabilities: self.world.capabilities(),
            features,
        })
    }

    /// Makes a client call from its RPC input, and answers its result.
    async fn client_call(&self, method: &str, input: Value) -> Result<Value, Failure> {
        let input = list_input(input);
        let call: ClientCall = decode(map(vec![
            ("method", Value::Text(method.to_owned())),
            ("input", input),
        ]))?;
        let result = match crate::worlds::client_call(self.world.as_ref(), call).await {
            Err(error) if error.code == WorldErrorCode::NotFound && method == "hooks.get" => {
                return Err(Failure {
                    error: Box::new(
                        WorldErrorCode::NotFound.into_error("hook_not_found", error.message),
                    ),
                    details: None,
                    also: Vec::new(),
                });
            }
            result => result?,
        };
        Ok(client_output(result))
    }

    /// Reads a run.
    pub(crate) async fn run(&self, run_id: &RunId) -> Result<entities::Run, Failure> {
        let input = RunsGetInput {
            run_id: run_id.clone(),
        };
        Ok(self.world.runs().get(input).await?)
    }

    /// Looks a hook up by its token.
    pub(crate) async fn hook(&self, token: &str) -> Result<Hook, Failure> {
        let input = HooksGetByTokenInput {
            token: token.to_owned(),
            ..HooksGetByTokenInput::default()
        };
        self.world
            .hooks()
            .get_by_token(input)
            .await
            .map_err(|error| match error.code {
                WorldErrorCode::NotFound => hook_not_found(token, error.message),
                _ => error.into(),
            })
    }

    /// Answers an event write: the event and the entity it changed, or for
    /// a `run_started` of a running run, the run alone.
    async fn event_answer(
        &self,
        run_id: &RunId,
        result: Result<EventResult, WorldError>,
        resolve_none: bool,
    ) -> Result<Value, Failure> {
        match result {
            Ok(mut result) => {
                if resolve_none {
                    strip_result(&mut result);
                }
                Ok(event_result(&result))
            }
            Err(error) if error.sentinel == "run_already_started" => {
                let run = self.run(run_id).await?;
                Ok(map(vec![("run", to_wire(&run)), ("allocated", int(0))]))
            }
            Err(error) => Err(self.detailed(run_id, error).await),
        }
    }

    /// Adds the details of an error that has some.
    async fn detailed(&self, run_id: &RunId, error: WorldError) -> Failure {
        let details = match error.sentinel.as_str() {
            "run_expired" => match self.run(run_id).await {
                Ok(run) => Some(map(vec![
                    ("runId", Value::Text(run.run_id.0.clone())),
                    ("runStatus", to_wire(&run.status)),
                    (
                        "expiredAt",
                        run.expired_at.map_or(Value::Null, |at| wire::time(at.0)),
                    ),
                ])),
                Err(_) => None,
            },
            "too_early" => error.retry_after.map(|after| {
                map(vec![(
                    "retryAfter",
                    Value::Integer(
                        (u128::from(after.0) * 1_000_000)
                            .min(u64::MAX as u128)
                            .try_into()
                            .unwrap_or(u64::MAX.into()),
                    ),
                )])
            }),
            "hook_conflict" => error
                .conflicting_run_id
                .as_ref()
                .map(|run| map(vec![("runId", Value::Text(run.0.clone()))])),
            _ => None,
        };
        Failure {
            error: Box::new(error),
            details,
            also: Vec::new(),
        }
    }

    /// `events.createBatch`: the World's batch, or one write at a time on a
    /// World without batches.
    async fn create_batch(&self, mut input: Value) -> Result<Value, Failure> {
        let run_id = run_id(&input)?;
        if let Some(Value::Array(events)) = take(&mut input, "events") {
            let events = events.into_iter().map(event_write).collect();
            set(&mut input, "events", Value::Array(events));
        }
        let input: EventsCreateBatchInput = decode(input)?;
        if self.world.features().create_batch {
            let batch = self.world.events().create_batch(input).await?;
            let results = batch
                .results
                .into_iter()
                .map(|item| match item {
                    Ok(result) => batch_item(&result),
                    Err(error) => batch_failure(Failure::from(error)),
                })
                .collect();
            let mut value = map(vec![("results", Value::Array(results))]);
            if let Some(allocated) = batch.allocated {
                set(&mut value, "allocated", int(allocated as i64));
            }
            if !batch.events.is_empty() {
                set(&mut value, "events", to_wire(&batch.events));
                set(&mut value, "hasMore", Value::Bool(batch.has_more));
            }
            return Ok(value);
        }
        // One write at a time: the batch's fence goes with its first write.
        let mut results = Vec::new();
        let mut allocated = 0;
        for (index, event) in input.events.into_iter().enumerate() {
            let options = if index == 0 {
                EventsCreateOptions {
                    event_count: input.event_count,
                    in_band: input.in_band,
                    expected_seq_in_band: input.expected_seq_in_band,
                    ..EventsCreateOptions::default()
                }
            } else {
                EventsCreateOptions::default()
            };
            let create = EventsCreateInput {
                run_id: run_id.clone(),
                event,
                options,
            };
            match self.world.events().create(create).await {
                Ok(result) => {
                    allocated += result.allocated.unwrap_or(1);
                    results.push(batch_item(&result));
                }
                Err(error) if error.sentinel == "in_band_superseded" => return Err(error.into()),
                Err(error) => results.push(batch_failure(Failure::from(error))),
            }
        }
        Ok(map(vec![
            ("results", Value::Array(results)),
            ("allocated", int(allocated as i64)),
        ]))
    }

    /// `queue.queueBatch`: the World's batch, or one message at a time on a
    /// World without one.
    async fn queue_batch(&self, input: QueueBatchInput) -> Result<Value, Failure> {
        let results = self.world.queue_batch(input).await?;
        Ok(Value::Array(
            results
                .into_iter()
                .map(|result| match result {
                    Ok(queued) => map(vec![("messageId", Value::Text(queued.message_id))]),
                    Err(error) => {
                        let retryable = matches!(
                            error.code,
                            WorldErrorCode::Internal
                                | WorldErrorCode::DeadlineExceeded
                                | WorldErrorCode::ResourceExhausted
                                | WorldErrorCode::Cancelled
                        );
                        map(vec![
                            ("messageId", Value::Text(String::new())),
                            ("error", Value::Text(error.message.clone())),
                            ("retryable", Value::Bool(retryable)),
                        ])
                    }
                })
                .collect(),
        ))
    }

    /// `client.runs.create`: creates the run and queues its first
    /// delivery.
    async fn create_run(&self, mut input: Value) -> Result<Value, Failure> {
        let latest = flag(&input, "latest");
        take(&mut input, "latest");
        let run_id = match text(&input, "runId") {
            Some(id) if !id.is_empty() => RunId(id.to_owned()),
            _ => RunId(self.world.create_run_id("").await?),
        };
        take(&mut input, "runId");
        let mut data: RunCreatedData = decode(input)?;
        if data.deployment_id.is_empty() || latest {
            let deployment = if latest {
                DeploymentId::Latest
            } else {
                DeploymentId::Current
            };
            data.deployment_id = start_deployment_id(&*self.world, deployment).await?;
        }
        self.client().create_run(run_id.clone(), data, None).await?;
        Ok(Value::Text(run_id.0))
    }

    /// `client.runs.wake`: queues the run's orchestrator to complete the
    /// listed pending waits, or every one, and returns how many it wakes.
    async fn wake(&self, run_id: &RunId, listed: &[String]) -> Result<usize, Failure> {
        let mut created = Vec::new();
        let mut completed = Vec::new();
        let mut cursor = None;
        loop {
            let input = EventsListInput {
                run_id: run_id.clone(),
                pagination: Pagination {
                    cursor: cursor.take(),
                    ..Pagination::default()
                },
                resolve_data: ResolveData::None,
            };
            let page = self.world.events().list(input).await?;
            for event in &page.data {
                match event.kind.event_type() {
                    EventType::WaitCreated => created.push(event.correlation_id.clone()),
                    EventType::WaitCompleted => completed.push(event.correlation_id.clone()),
                    _ => {}
                }
            }
            match page.cursor {
                Some(next) if page.has_more => cursor = Some(next),
                _ => break,
            }
        }
        let selected: Vec<String> = created
            .into_iter()
            .filter(|wait| !completed.contains(wait))
            .filter(|wait| listed.is_empty() || listed.contains(wait))
            .collect();
        let run = self.run(run_id).await?;
        if selected.is_empty() && is_terminal(run.status) {
            return Ok(0);
        }
        let mut opts = QueueOptions {
            spec_version: Some(run.spec_version).filter(|spec| *spec > 0),
            ..QueueOptions::default()
        };
        if self.world.capabilities().deployment_affinity {
            opts.deployment_id = run.deployment_id.clone();
        }
        let message = QueueInput {
            queue_name: workflow_queue_name(&queue_prefix(), &run.workflow_name),
            message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                run_id: run_id.clone(),
                run_spec_version: run.spec_version,
                complete_waits: selected.clone(),
                ..WorkflowInvokePayload::default()
            })),
            opts,
        };
        self.world.queue(message).await?;
        Ok(selected.len())
    }
}

/// Answers `POST /rpc`.
pub(crate) async fn handle(
    server: &Server,
    request: http::Request<Bytes>,
) -> http::Response<Bytes> {
    if request.method() != http::Method::POST {
        return http::Response::builder()
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .header(header::ALLOW, "POST")
            .body(Bytes::new())
            .expect("a valid response");
    }
    if request.body().len() > MAX_BODY {
        return http::Response::builder()
            .status(StatusCode::PAYLOAD_TOO_LARGE)
            .body(Bytes::from_static(
                b"workflow: RPC request body is too large",
            ))
            .expect("a valid response");
    }
    let media_type = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(|value| value.trim().to_ascii_lowercase());
    if media_type.as_deref() != Some(wire::CONTENT_TYPE) {
        return http::Response::builder()
            .status(StatusCode::UNSUPPORTED_MEDIA_TYPE)
            .body(Bytes::from_static(
                b"workflow: Content-Type must be application/cbor",
            ))
            .expect("a valid response");
    }
    let answer = match answer(server, request.body()).await {
        Ok(output) => map(vec![("output", output)]),
        Err(failure) => map(vec![("error", wire::rpc_error(&failure))]),
    };
    http::Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, wire::CONTENT_TYPE)
        .body(Bytes::from(wire::encode(&answer)))
        .expect("a valid response")
}

/// Reads a page of a stream's chunks, holding the call up to its `wait`,
/// at most 30 seconds, while there is no chunk and the stream is open. A
/// World that answers at once is read again until the wait passes.
pub(crate) async fn get_chunks(
    world: &dyn World,
    mut input: StreamsGetChunksInput,
) -> Result<StreamChunksPage, WorldError> {
    let wait = input
        .wait
        .map_or(Duration::ZERO, |wait| Duration::from_millis(wait.0))
        .min(MAX_WAIT);
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        input.wait = (!left.is_zero()).then_some(Millis(left.as_millis() as u64));
        let page = world.streams().get_chunks(input.clone()).await?;
        let now = tokio::time::Instant::now();
        if !page.data.is_empty() || page.done || now >= deadline {
            return Ok(page);
        }
        tokio::time::sleep_until((now + POLL).min(deadline)).await;
    }
}

async fn answer(server: &Server, body: &[u8]) -> Result<Value, Failure> {
    let mut request = wire::decode(body).map_err(invalid)?;
    let method = match take(&mut request, "method") {
        Some(Value::Text(method)) if !method.is_empty() => method,
        _ => return Err(invalid("missing method")),
    };
    match integer(&request, "rpcVersion") {
        Some(version) if version != i128::from(wire::RPC_VERSION) => {
            return Err(invalid(format!(
                "RPC version does not match server: client={version} server={}",
                wire::RPC_VERSION
            )));
        }
        _ => {}
    }
    let input = match take(&mut request, "input") {
        Some(Value::Null) | None => Value::Map(Vec::new()),
        Some(input) => input,
    };
    server.dispatch(&method, input).await
}

/// Reads a client call's result as the RPC answers it.
fn client_output(result: ClientResult) -> Value {
    match result {
        ClientResult::Runs(page) => to_wire(&page),
        ClientResult::Attributes(attributes) => to_wire(&attributes),
        ClientResult::DeletedData(result) => to_wire(&result),
        ClientResult::Step(step) => to_wire(&step),
        ClientResult::Steps(page) => to_wire(&page),
        ClientResult::CorrelatedEvents(page) => to_wire(&page),
        ClientResult::Hook(hook) => to_wire(&hook),
        ClientResult::Hooks(page) => to_wire(&page),
        ClientResult::StreamChunks(page) => to_wire(&page),
        ClientResult::StreamInfo(info) => to_wire(&info),
        ClientResult::StreamNames(names) => to_wire(&names),
        ClientResult::AnalyticsRun(run) => to_wire(&run),
        ClientResult::AnalyticsRuns(page) => to_wire(&page),
        ClientResult::AnalyticsAttributes(page) => to_wire(&page),
        ClientResult::AnalyticsStep(step) => to_wire(&step),
        ClientResult::AnalyticsSteps(page) => to_wire(&page),
        ClientResult::AnalyticsEvent(event) => to_wire(&event),
        ClientResult::AnalyticsEventsByIds(events) => to_wire(&events),
        ClientResult::AnalyticsEvents(page) => to_wire(&page),
        ClientResult::AnalyticsHook(hook) => to_wire(&hook),
        ClientResult::AnalyticsHooks(page) => to_wire(&page),
        ClientResult::AnalyticsWait(wait) => to_wire(&wait),
        ClientResult::AnalyticsWaits(page) => to_wire(&page),
        ClientResult::Done => empty(),
    }
}

/// An event write's result as the RPC answers it: what the World returned,
/// with `hasMore` only beside the events it returns.
fn event_result(result: &EventResult) -> Value {
    let mut value = to_wire(result);
    take(&mut value, "hasMore");
    if !result.events.is_empty() {
        set(&mut value, "hasMore", Value::Bool(result.has_more));
    }
    value
}

/// A batch item that was written.
fn batch_item(result: &EventResult) -> Value {
    let mut value = map(vec![
        ("status", int(200)),
        ("event", to_wire(&result.event)),
    ]);
    if let Some(run) = &result.run {
        set(&mut value, "run", to_wire(run));
    }
    if let Some(step) = &result.step {
        set(&mut value, "step", to_wire(step));
    }
    if let Some(wait) = &result.wait {
        set(&mut value, "wait", to_wire(wait));
    }
    if let Some(hook) = &result.hook {
        set(&mut value, "hook", to_wire(hook));
    }
    value
}

/// A batch item that was refused: the status and code a single write
/// would have failed with, and the error, which Rust clients read.
fn batch_failure(failure: Failure) -> Value {
    let error = wire::rpc_error(&failure);
    let code = text(&error, "code").unwrap_or("internal").to_owned();
    map(vec![
        ("status", int(i64::from(wire::status(&failure.error)))),
        ("error", Value::Text(code)),
        ("message", Value::Text(failure.error.message.clone())),
        ("failure", error),
    ])
}

/// Leaves out the payloads of an event write's result.
fn strip_result(result: &mut EventResult) {
    result.event.strip_data();
    for event in &mut result.events {
        event.strip_data();
    }
    if let Some(run) = &mut result.run {
        run.strip_data();
    }
    if let Some(step) = &mut result.step {
        step.strip_data();
    }
    if let Some(hook) = &mut result.hook {
        hook.strip_data();
    }
}

/// Reads an event write, whose missing spec version is the current one.
fn event_write(mut event: Value) -> Value {
    if integer(&event, "specVersion").unwrap_or(0) == 0 {
        set(&mut event, "specVersion", int(i64::from(SPEC_VERSION)));
    }
    event
}

/// Reads an event write's options, dropping what is empty.
fn event_options(mut options: Value) -> Value {
    drop_empty(
        &mut options,
        &[
            "resumeId",
            "resumePayloadDigest",
            "sinceCursor",
            "resolveData",
        ],
    );
    options
}

/// Reads `streams.getChunks`'s input: an empty cursor is none, and `limit`
/// 0 the World's default.
fn chunks_input(mut input: Value) -> Value {
    drop_empty(&mut input, &["cursor", "limit", "wait"]);
    input
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T, Failure> {
    from_wire(value).map_err(|error| invalid(format!("decode input: {error}")))
}

fn run_id(input: &Value) -> Result<RunId, Failure> {
    match text(input, "runId") {
        Some(id) => Ok(RunId(id.to_owned())),
        None => Err(invalid("missing runId")),
    }
}

fn resolve_none(input: &Value) -> bool {
    text(input, "resolveData") == Some("none")
}

fn is_terminal(status: Status) -> bool {
    matches!(
        status,
        Status::Completed | Status::Failed | Status::Cancelled
    )
}

fn empty() -> Value {
    Value::Map(Vec::new())
}

fn hook_not_found(token: &str, message: String) -> Failure {
    Failure {
        error: Box::new(WorldErrorCode::NotFound.into_error("hook_not_found", message)),
        details: Some(map(vec![("token", Value::Text(token.to_owned()))])),
        also: Vec::new(),
    }
}

/// Builds World errors with a sentinel.
trait IntoError {
    fn into_error(
        self,
        sentinel: &str,
        message: String,
    ) -> workflow_native_core::protocol::world::WorldError;
}

impl IntoError for WorldErrorCode {
    fn into_error(
        self,
        sentinel: &str,
        message: String,
    ) -> workflow_native_core::protocol::world::WorldError {
        workflow_native_core::protocol::world::WorldError {
            sentinel: sentinel.to_owned(),
            ..world_error(self, message)
        }
    }
}

/// Drops a list call's empty pagination fields and `resolveData`.
fn list_input(mut input: Value) -> Value {
    if let Some(mut pagination) = take(&mut input, "pagination") {
        drop_empty(&mut pagination, &["cursor", "limit", "sortOrder"]);
        set(&mut input, "pagination", pagination);
    }
    drop_empty(&mut input, &["resolveData"]);
    input
}
