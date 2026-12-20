//! The server: a World's RPC, stream reads, stream socket and webhooks.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::response::Response;
use axum::routing::{self, any, post};
use ciborium::value::Value;
use http::{HeaderMap, StatusCode, header};
use serde::de::DeserializeOwned;
use workflow_native_core::protocol::SPEC_VERSION;
use workflow_native_core::protocol::client::{ClientCall, ClientResult, StreamsGetChunksInput};
use workflow_native_core::protocol::entities::{self, Hook};
use workflow_native_core::protocol::event::{
    EventKind, EventType, NewEvent, RunCancelledData, RunCreatedData,
};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::queue::QueueMessage;
use workflow_native_core::protocol::status::Status;
use workflow_native_core::protocol::world::{
    Capabilities, EventResult, EventsCreateBatchInput, EventsCreateInput, EventsCreateOptions,
    EventsCreateRunInput, WorldCall, WorldError, WorldErrorCode, WorldResult,
};

use super::wire::{
    self, Failure, drop_empty, flag, from_wire, get, incoming, int, integer, invalid, map, set,
    take, text, to_wire,
};
use super::{RemoteOptions, delivery, streams, usage, webhook};
use crate::client::Client;
use crate::world::{BoxFuture, Received, World, unsupported, world_error};
use workflow_native_core::protocol::client::ClientFeatures;

/// The longest a request is held for `runs.waitForTerminalStatus` or
/// `streams.getChunks`.
pub(crate) const MAX_WAIT: Duration = Duration::from_secs(30);

/// How often a wait reads again when the World answers at once.
pub(crate) const POLL: Duration = Duration::from_millis(100);

/// The largest RPC request body.
const MAX_BODY: usize = 8 << 20;

/// What the routes serve.
pub(crate) struct Server {
    pub(crate) world: Arc<dyn World>,
    token: Option<String>,
    manifest: Option<Value>,
}

/// Returns the routes that serve `world` over World Remote: `POST /rpc`,
/// `GET /runs/{runId}/streams/{name}`,
/// `GET /websockets/v1/runs/{runId}/streams/{name}` and
/// `/webhooks/{token}`. Mount them under the prefix clients use as their
/// base URL, such as `/v1/workflow`.
pub fn router(world: impl World, options: RemoteOptions) -> Router {
    let world: Arc<dyn World> = if options.deployment_affinity {
        Arc::new(Affine(world))
    } else {
        Arc::new(world)
    };
    let server = Arc::new(Server {
        world,
        token: options.token,
        manifest: options.manifest.as_ref().map(super::Manifest::to_wire),
    });
    Router::new()
        .route("/rpc", post(rpc))
        .route("/runs/{run_id}/streams/{name}", routing::get(streams::read))
        .route(
            "/websockets/v1/runs/{run_id}/streams/{name}",
            routing::get(streams::socket),
        )
        .route("/webhooks/{token}", any(webhook::serve))
        .with_state(server)
}

impl Server {
    /// Refuses a request without the server's token, or `None` for one the
    /// server serves.
    pub(crate) fn refuse(&self, headers: &HeaderMap) -> Option<Response> {
        let token = self.token.as_deref()?;
        let sent = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "));
        if !token.is_empty() && sent.is_some_and(|sent| same(sent, token)) {
            return None;
        }
        Some(
            Response::builder()
                .status(StatusCode::UNAUTHORIZED)
                .header(header::WWW_AUTHENTICATE, "Bearer")
                .body(Body::from("unauthorized"))
                .expect("a valid response"),
        )
    }

    pub(crate) fn client(&self) -> Client {
        Client::from_arc(self.world.clone())
    }

    /// Answers an RPC request.
    async fn dispatch(&self, method: &str, input: Value) -> Result<Value, Failure> {
        let world = &self.world;
        match method {
            "world.spec" => Ok(self.spec()),
            "world.deploymentId" => Ok(Value::Text(world.deployment_id())),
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
            "runs.encryptionKey" => {
                let input = incoming(input, None);
                let call = WorldCall::EncryptionKey {
                    run_id: run_id(&input)?,
                    deployment_id: text(&input, "deploymentId").unwrap_or_default().to_owned(),
                };
                match world.call(call).await {
                    Ok(WorldResult::EncryptionKey(Some(key))) => Ok(Value::Bytes(key.0)),
                    Ok(_) => Ok(Value::Null),
                    Err(error) if error.code == WorldErrorCode::Unimplemented => Ok(Value::Null),
                    Err(error) => Err(error.into()),
                }
            }
            "events.createRun" => {
                let mut input = incoming(input, None);
                if text(&input, "runId").is_none_or(str::is_empty) {
                    set(&mut input, "runId", Value::Text(world.create_run_id()));
                }
                let input: EventsCreateRunInput = decode(input)?;
                let run_id = input.run_id.clone();
                let result = world.call(WorldCall::EventsCreateRun(input)).await;
                self.event_answer(&run_id, result, false).await
            }
            "events.create" => {
                let mut input = incoming(input, None);
                let resolve = get(&input, "options").is_some_and(resolve_none);
                if let Some(options) = get(&input, "options").cloned() {
                    set(&mut input, "options", event_options(options));
                }
                if let Some(event) = take(&mut input, "event") {
                    set(&mut input, "event", event_write(event));
                }
                let input: EventsCreateInput = decode(input)?;
                let run_id = input.run_id.clone();
                let result = world.call(WorldCall::EventsCreate(input)).await;
                self.event_answer(&run_id, result, resolve).await
            }
            "events.createBatch" => self.create_batch(incoming(input, None)).await,
            "events.get" => {
                let input = incoming(input, None);
                let call = WorldCall::EventsGet {
                    run_id: run_id(&input)?,
                    event_id: text(&input, "eventId").unwrap_or_default().into(),
                };
                match world.call(call).await? {
                    WorldResult::Event(result) => {
                        let mut event = result.event;
                        if resolve_none(&input) {
                            event.strip_data();
                        }
                        Ok(to_wire(&event))
                    }
                    other => Err(unexpected("events.get", &other)),
                }
            }
            "events.list" | "events.listByCorrelationId" | "hooks.list" => {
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
                let message = delivery::queue_message(input).map_err(invalid)?;
                match world.call(WorldCall::Queue(Box::new(message))).await? {
                    WorldResult::Queued(result) => {
                        Ok(map(vec![("messageId", Value::Text(result.message_id))]))
                    }
                    other => Err(unexpected("queue.queue", &other)),
                }
            }
            "queue.queueBatch" => self.queue_batch(input).await,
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
                        Value::Bytes(bytes) => Ok(Payload(bytes)),
                        _ => Err(invalid("a chunk is not bytes")),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let call = WorldCall::StreamsWrite {
                    run_id: run_id(&input)?,
                    name: text(&input, "name").unwrap_or_default().to_owned(),
                    chunks,
                };
                world.call(call).await?;
                Ok(empty())
            }
            "streams.close" | "client.streams.close" => {
                self.client_call("streams.close", incoming(input, None))
                    .await?;
                Ok(empty())
            }
            "streams.getChunks" => {
                let input: StreamsGetChunksInput = decode(chunks_input(incoming(input, None)))?;
                let page = streams::get_chunks(world.as_ref(), input).await?;
                Ok(to_wire(&page))
            }
            "analytics.usage.getRun" => {
                let input = incoming(input, None);
                usage::run_usage(world.as_ref(), &run_id(&input)?).await
            }
            method if method.starts_with("analytics.") => {
                if !world.client_features().analytics {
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
                    spec_version: SPEC_VERSION,
                };
                let create = EventsCreateInput {
                    run_id: run_id(&input)?,
                    event,
                    options: EventsCreateOptions::default(),
                };
                world.call(WorldCall::EventsCreate(create)).await?;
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
            "client.runs.newId" => Ok(Value::Text(world.create_run_id())),
            "client.runs.startDeployment" => {
                let input = incoming(input, None);
                let named = text(&input, "deploymentId").unwrap_or_default();
                let deployment = if world.capabilities().deployment_affinity && !named.is_empty() {
                    named.to_owned()
                } else {
                    world.deployment_id()
                };
                Ok(Value::Text(deployment))
            }
            "client.hooks.resume" => {
                let input = incoming(input, None);
                let token = text(&input, "token").unwrap_or_default();
                let hook = self.hook(token).await?;
                let data = match get(&input, "data") {
                    Some(Value::Bytes(bytes)) => Payload(bytes.clone()),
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
        let capabilities = self.world.capabilities();
        let features = self.world.client_features();
        let mut flags = map(Vec::new());
        if capabilities.hook_retention {
            set(
                &mut flags,
                "hookRetention",
                map(vec![("active", Value::Bool(true))]),
            );
        }
        for (name, on) in [
            ("inBandFence", capabilities.in_band_fence),
            ("hookForceClaim", capabilities.hook_force_claim),
            ("deploymentAffinity", capabilities.deployment_affinity),
        ] {
            if on {
                set(&mut flags, name, Value::Bool(true));
            }
        }
        let max_delay = capabilities.max_queue_delay.map_or(0, |delay| delay.0);
        map(vec![
            ("rpcVersion", Value::Integer(wire::RPC_VERSION.into())),
            ("specVersion", Value::Integer(SPEC_VERSION.into())),
            ("deploymentId", Value::Text(self.world.deployment_id())),
            ("capabilities", flags),
            (
                "features",
                map(vec![
                    ("analytics", Value::Bool(features.analytics)),
                    ("usage", Value::Bool(true)),
                    ("setAttributes", Value::Bool(features.set_attributes)),
                    ("deleteData", Value::Bool(features.delete_data)),
                    ("regionalRunIds", Value::Bool(false)),
                    ("manifest", Value::Bool(self.manifest.is_some())),
                    ("streamRead", Value::Bool(true)),
                    ("maxQueueDelayMs", Value::Integer(max_delay.into())),
                ]),
            ),
        ])
    }

    /// Makes a client call from its RPC input, and answers its result.
    async fn client_call(&self, method: &str, mut input: Value) -> Result<Value, Failure> {
        if let Some(mut pagination) = take(&mut input, "pagination") {
            drop_empty(&mut pagination, &["cursor", "limit", "sortOrder"]);
            set(&mut input, "pagination", pagination);
        }
        drop_empty(&mut input, &["resolveData"]);
        let call: ClientCall = decode(map(vec![
            ("method", Value::Text(method.to_owned())),
            ("input", input),
        ]))?;
        let result = match self.world.client_call(call).await {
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
        let call = WorldCall::RunsGet {
            run_id: run_id.clone(),
        };
        match self.world.call(call).await? {
            WorldResult::Run(run) => Ok(*run),
            other => Err(unexpected("runs.get", &other)),
        }
    }

    /// Looks a hook up by its token.
    pub(crate) async fn hook(&self, token: &str) -> Result<Hook, Failure> {
        self.world
            .hook_by_token(token)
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
        result: Result<WorldResult, workflow_native_core::protocol::world::WorldError>,
        resolve_none: bool,
    ) -> Result<Value, Failure> {
        match result {
            Ok(WorldResult::Event(result)) => {
                let mut result = *result;
                if resolve_none {
                    strip_result(&mut result);
                }
                Ok(event_result(&result))
            }
            Ok(other) => Err(unexpected("events.create", &other)),
            Err(error) if error.sentinel == "run_already_started" => {
                let run = self.run(run_id).await?;
                Ok(map(vec![
                    ("run", to_wire(&run)),
                    ("allocated", int(0)),
                    ("inBandCount", int(run.in_band_count as i64)),
                ]))
            }
            Err(error) => Err(self.detailed(run_id, error).await),
        }
    }

    /// Adds the details of an error that has some.
    async fn detailed(
        &self,
        run_id: &RunId,
        error: workflow_native_core::protocol::world::WorldError,
    ) -> Failure {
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
        if self.world.capabilities().batch {
            let batch = match self.world.call(WorldCall::EventsCreateBatch(input)).await? {
                WorldResult::EventBatch(batch) => batch,
                other => return Err(unexpected("events.createBatch", &other)),
            };
            let mut results = Vec::new();
            let mut in_band_count = 0;
            let mut allocated = 0;
            for item in batch.results {
                match item {
                    Ok(result) => {
                        in_band_count = result.in_band_count;
                        allocated += 1;
                        results.push(batch_item(&result));
                    }
                    Err(error) => results.push(batch_failure(Failure::from(error))),
                }
            }
            let mut value = map(vec![
                ("results", Value::Array(results)),
                ("inBandCount", int(in_band_count as i64)),
                ("allocated", int(allocated)),
            ]);
            if !batch.events.is_empty() {
                set(&mut value, "events", to_wire(&batch.events));
                set(&mut value, "hasMore", Value::Bool(batch.more_events));
            }
            return Ok(value);
        }
        // One write at a time: the batch's fence goes with its first write.
        let mut results = Vec::new();
        let mut in_band_count = 0;
        let mut allocated = 0;
        for (index, event) in input.events.into_iter().enumerate() {
            let options = if index == 0 {
                EventsCreateOptions {
                    event_count: input.event_count,
                    in_band_count: input.in_band_count,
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
            match self.world.call(WorldCall::EventsCreate(create)).await {
                Ok(WorldResult::Event(result)) => {
                    in_band_count = result.in_band_count;
                    allocated += 1;
                    results.push(batch_item(&result));
                }
                Ok(other) => return Err(unexpected("events.create", &other)),
                Err(error) if error.sentinel == "in_band_superseded" => return Err(error.into()),
                Err(error) => results.push(batch_failure(Failure::from(error))),
            }
        }
        Ok(map(vec![
            ("results", Value::Array(results)),
            ("inBandCount", int(in_band_count as i64)),
            ("allocated", int(allocated)),
        ]))
    }

    /// `queue.queueBatch`: the World's batch, or one message at a time on a
    /// World without one.
    async fn queue_batch(&self, input: Value) -> Result<Value, Failure> {
        let items = match get(&input, "items") {
            Some(Value::Array(items)) => items.clone(),
            None | Some(Value::Null) => Vec::new(),
            _ => return Err(invalid("items is not a list")),
        };
        let messages = items
            .into_iter()
            .map(delivery::queue_message)
            .collect::<Result<Vec<QueueMessage>, String>>()
            .map_err(invalid)?;
        let results = match self
            .world
            .call(WorldCall::QueueBatch {
                items: messages.clone(),
            })
            .await
        {
            Ok(WorldResult::QueuedBatch(results)) => results,
            Ok(other) => return Err(unexpected("queue.queueBatch", &other)),
            Err(error) if error.code == WorldErrorCode::Unimplemented => {
                let mut results = Vec::new();
                for message in messages {
                    results.push(
                        match self.world.call(WorldCall::Queue(Box::new(message))).await {
                            Ok(WorldResult::Queued(result)) => Ok(result),
                            Ok(other) => Err(world_error(
                                WorldErrorCode::Internal,
                                format!("queue.queue answered {other:?}"),
                            )),
                            Err(error) => Err(error),
                        },
                    );
                }
                results
            }
            Err(error) => return Err(error.into()),
        };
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
        take(&mut input, "fromRunStarted");
        let run_id = match text(&input, "runId") {
            Some(id) if !id.is_empty() => RunId(id.to_owned()),
            _ => RunId(self.world.create_run_id()),
        };
        take(&mut input, "runId");
        let mut data: RunCreatedData = decode(input)?;
        if data.deployment_id.is_empty()
            || (latest && !self.world.capabilities().deployment_affinity)
        {
            data.deployment_id = self.world.deployment_id();
        }
        self.client().create_run(run_id.clone(), data).await?;
        Ok(Value::Text(run_id.0))
    }

    /// `client.runs.wake`: queues the run's orchestrator to complete the
    /// listed pending waits, or every one, and returns how many it wakes.
    async fn wake(&self, run_id: &RunId, listed: &[String]) -> Result<usize, Failure> {
        let mut created = Vec::new();
        let mut completed = Vec::new();
        let mut cursor = None;
        loop {
            let call =
                ClientCall::EventsList(workflow_native_core::protocol::client::EventsListQuery {
                    run_id: run_id.clone(),
                    pagination: workflow_native_core::protocol::client::Pagination {
                        cursor: cursor.take(),
                        ..Default::default()
                    },
                    resolve_data: workflow_native_core::protocol::client::ResolveData::None,
                });
            let page = match self.world.client_call(call).await? {
                ClientResult::Events(page) => page,
                _ => {
                    return Err(world_error(
                        WorldErrorCode::Internal,
                        "events.list answered no events",
                    )
                    .into());
                }
            };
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
        let mut message = QueueMessage {
            run_id: run_id.clone(),
            workflow_name: run.workflow_name.clone(),
            run_spec_version: SPEC_VERSION,
            complete_waits: selected.clone(),
            ..QueueMessage::default()
        };
        if self.world.capabilities().deployment_affinity {
            message.deployment_id = run.deployment_id.clone();
        }
        self.world.call(WorldCall::Queue(Box::new(message))).await?;
        Ok(selected.len())
    }
}

/// `POST /rpc`.
async fn rpc(State(server): State<Arc<Server>>, headers: HeaderMap, body: Body) -> Response {
    if let Some(refusal) = server.refuse(&headers) {
        return refusal;
    }
    let media_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(|value| value.trim().to_ascii_lowercase());
    if media_type.as_deref() != Some(wire::CONTENT_TYPE) {
        return Response::builder()
            .status(StatusCode::UNSUPPORTED_MEDIA_TYPE)
            .body(Body::from(
                "workflow: Content-Type must be application/cbor",
            ))
            .expect("a valid response");
    }
    let answer = match answer(&server, body).await {
        Ok(output) => map(vec![("output", output)]),
        Err(failure) => map(vec![("error", wire::rpc_error(&failure))]),
    };
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, wire::CONTENT_TYPE)
        .body(Body::from(wire::encode(&answer)))
        .expect("a valid response")
}

async fn answer(server: &Server, body: Body) -> Result<Value, Failure> {
    let body = axum::body::to_bytes(body, MAX_BODY)
        .await
        .map_err(|error| invalid(error.to_string()))?;
    let mut request = wire::decode(&body).map_err(invalid)?;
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
        ClientResult::Events(page) => to_wire(&page),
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
/// with the positions the write allocated, and `hasMore` for the events
/// it returns.
fn event_result(result: &EventResult) -> Value {
    let mut value = to_wire(result);
    take(&mut value, "moreEvents");
    set(&mut value, "allocated", int(1));
    if !result.events.is_empty() {
        set(&mut value, "hasMore", Value::Bool(result.more_events));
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

fn unexpected(method: &str, result: &WorldResult) -> Failure {
    world_error(
        WorldErrorCode::Internal,
        format!("{method} answered {result:?}"),
    )
    .into()
}

/// Compares secrets in time that does not depend on where they differ.
pub(crate) fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let mut difference = a.len() ^ b.len();
    for (index, byte) in a.iter().enumerate() {
        difference |= usize::from(byte ^ b.get(index).copied().unwrap_or(!byte));
    }
    difference == 0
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

/// A World that declares deployment affinity, for
/// [`RemoteOptions::deployment_affinity`].
struct Affine<W>(W);

impl<W: World> World for Affine<W> {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            deployment_affinity: true,
            ..self.0.capabilities()
        }
    }

    fn deployment_id(&self) -> String {
        self.0.deployment_id()
    }

    fn environment(&self) -> String {
        self.0.environment()
    }

    fn create_run_id(&self) -> String {
        self.0.create_run_id()
    }

    fn call(&self, call: WorldCall) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
        self.0.call(call)
    }

    fn client_call(&self, call: ClientCall) -> BoxFuture<'_, Result<ClientResult, WorldError>> {
        self.0.client_call(call)
    }

    fn client_features(&self) -> ClientFeatures {
        self.0.client_features()
    }

    fn hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Hook, WorldError>> {
        self.0.hook_by_token(token)
    }

    fn receive(&self) -> BoxFuture<'_, Option<Received>> {
        self.0.receive()
    }
}
