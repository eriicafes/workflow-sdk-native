//! World Remote's optional members, `runs.getMany`, `runs.cancelMany` and
//! the event feed: a server lists each only when its World has it, and a
//! client chooses by what the server listed.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::Request;
use axum::middleware::Next;
use axum::response::Response;
use ciborium::value::Value;
use futures_util::StreamExt;
use tokio::net::TcpListener;
use workflow::rpc;
use workflow::worlds::local::LocalWorld;
use workflow::worlds::remote::{self, Config, Middleware, RemoteWorld, ServeOptions};
use workflow::worlds::{
    BoxFuture, BulkCancelWorkflowRunResult, BulkCancelWorkflowRunsResult, CancelOutcome,
    CancelSummary, DeleteRunsDataResult, EventBatchResult, EventFeed, EventListResponse,
    EventResult, EventsCreateBatchInput, EventsCreateInput, EventsGetInput,
    EventsListByCorrelationIdInput, EventsListInput, EventsSubscribeInput, Executor, Features,
    Hooks, PaginatedResponse, Payload, Queue, QueueBatchInput, QueueBatchResult,
    QueueHandlerResult, QueueInput, QueueMeta, QueuePayload, QueueResult, Run, Runs,
    RunsCancelManyInput, RunsDeleteDataManyInput, RunsGetEncryptionKeyInput, RunsGetInput,
    RunsGetManyInput, RunsListInput, RunsSetAttributesInput, RunsWaitForTerminalStatusInput,
    Runtime, Steps, Storage, Streamer, Streams, StreamsCreateWriteSessionInput, World,
    WorldCapabilities, WorldError, WorldErrorCode, create_stream_write_session, unsupported,
};
use workflow_sdk_rs_core::protocol::entities::AttributeChange;
use workflow_sdk_rs_core::protocol::event::{CreateEventRequest, Event, EventKind};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::world::EventsCreateOptions;

#[tokio::test]
async fn listed_batches_go_in_one_call_and_notify_each_parent_once() {
    let server = Server::start(Mode::Batches).await;
    let world = server.connect().await;
    assert!(world.features().get_many && world.features().cancel_many);
    let child = server.create_run(Some("wrun_parent")).await;
    let missing = RunId("wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV".into());

    server.calls.lock().unwrap().clear();
    let runs = world
        .runs()
        .get_many(RunsGetManyInput {
            run_ids: vec![child.clone(), missing.clone()],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(runs[0].as_ref().unwrap().run_id, child);
    assert!(runs[1].is_none());
    assert_eq!(server.taken(), ["runs.getMany"]);

    let result = workflow::with_world(
        world.clone(),
        workflow::cancel_runs([child.0.clone(), missing.0.clone()], Default::default()),
    )
    .await
    .unwrap();
    assert_eq!(result.results[0].outcome, CancelOutcome::Cancelled);
    assert_eq!(result.results[1].outcome, CancelOutcome::NotFound);
    let calls = server.taken();
    assert_eq!(count(&calls, "runs.cancelMany"), 1, "{calls:?}");
    assert_eq!(count(&calls, "events.create"), 0, "{calls:?}");
    // The client resumes the parent's completion hook, once.
    assert_eq!(count(&calls, "hooks.getByToken"), 1, "{calls:?}");
}

#[tokio::test]
async fn unlisted_batches_fall_back_without_their_calls() {
    let server = Server::start(Mode::Plain).await;
    let world = server.connect().await;
    assert!(!world.features().get_many && !world.features().cancel_many);
    let one = server.create_run(Some("wrun_parent")).await;
    let two = server.create_run(None).await;

    server.calls.lock().unwrap().clear();
    let runs = world
        .runs()
        .get_many(RunsGetManyInput {
            run_ids: vec![one.clone(), two.clone()],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(runs.len(), 2);
    assert_eq!(server.taken(), ["runs.get", "runs.get"]);

    let result = workflow::with_world(
        world.clone(),
        workflow::cancel_runs([one.0.clone(), two.0.clone()], Default::default()),
    )
    .await
    .unwrap();
    assert_eq!(result.summary.cancelled, 2);
    let calls = server.taken();
    assert_eq!(count(&calls, "runs.cancelMany"), 0, "{calls:?}");
    // Each run's run_cancelled is written on its own, and the parent of
    // the one a workflow started is notified once.
    assert_eq!(count(&calls, "events.create"), 2, "{calls:?}");
    assert_eq!(count(&calls, "hooks.getByToken"), 1, "{calls:?}");
}

#[tokio::test]
async fn a_listed_member_the_server_refuses_fails() {
    let server = Server::start(Mode::Refuses).await;
    let world = server.connect().await;
    let run = server.create_run(None).await;
    server.calls.lock().unwrap().clear();
    let error = world
        .runs()
        .get_many(RunsGetManyInput {
            run_ids: vec![run.clone()],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, WorldErrorCode::Unimplemented, "{error:?}");
    workflow::with_world(
        world.clone(),
        workflow::cancel_runs([run.0.clone()], Default::default()),
    )
    .await
    .unwrap_err();
    // Neither falls back.
    assert_eq!(server.taken(), ["runs.getMany", "runs.cancelMany"]);
}

#[tokio::test]
async fn the_feed_pushes_a_runs_events_in_slot_order() {
    let server = Server::start(Mode::Plain).await;
    let world = server.connect().await;
    assert!(world.features().events_feed);
    let run = server.create_run(None).await;
    let mut feed = world
        .events()
        .subscribe(EventsSubscribeInput {
            run_id: run.clone(),
            after_slot: 1,
        })
        .await
        .unwrap()
        .expect("the server lists the feed");
    for kind in [EventKind::RunStarted(None), EventKind::RunCancelled(None)] {
        let event = CreateEventRequest {
            kind,
            correlation_id: String::new(),
            occurred_at: None,
            consumed_through: None,
            spec_version: workflow_sdk_rs_core::protocol::SPEC_VERSION,
        };
        world
            .events()
            .create(EventsCreateInput {
                run_id: run.clone(),
                event,
                options: EventsCreateOptions::default(),
            })
            .await
            .unwrap();
    }
    let mut fed = Vec::new();
    while fed.len() < 2 {
        let event = feed.next().await.unwrap().unwrap();
        assert_eq!(event.run_id, run);
        fed.push((
            event.event_id.slot().unwrap(),
            event.kind.event_type().as_str(),
        ));
    }
    assert_eq!(fed, [(2, "run_started"), (3, "run_cancelled")]);
}

#[tokio::test]
async fn a_server_world_without_a_feed_lists_none() {
    let server = Server::start(Mode::NoFeed).await;
    let world = server.connect().await;
    assert!(!world.features().events_feed);
    let run = server.create_run(None).await;
    server.calls.lock().unwrap().clear();
    let feed = world
        .events()
        .subscribe(EventsSubscribeInput {
            run_id: run,
            after_slot: 0,
        })
        .await
        .unwrap();
    assert!(feed.is_none());
    assert!(server.taken().is_empty());
}

#[tokio::test]
async fn writers_open_no_socket_for_a_while_after_one_is_declined() {
    let server = Server::start(Mode::NoSocket).await;
    let world: Arc<dyn World> = Arc::new(server.connect().await);
    let run_id = server.create_run(None).await;
    server.calls.lock().unwrap().clear();
    let mut calls = Vec::new();
    for writer in ["wrtr_1", "wrtr_2"] {
        let input = StreamsCreateWriteSessionInput {
            run_id: run_id.clone(),
            name: "out".into(),
            writer_id: writer.into(),
        };
        let mut session = create_stream_write_session(world.clone(), input)
            .await
            .unwrap();
        // The refusal answers the socket opening in the background. It is
        // sent as soon as the server is asked, on the test's one thread, so
        // it arrives before calls that follow it are answered.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !server
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call == "streams.writeSession")
            && writer == "wrtr_1"
        {
            assert!(
                std::time::Instant::now() < deadline,
                "no socket was asked for"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        for _ in 0..20 {
            let input = RunsGetInput {
                run_id: run_id.clone(),
                ..RunsGetInput::default()
            };
            world.runs().get(input).await.unwrap();
        }
        session
            .write(vec![Payload::from(b"a".to_vec())])
            .await
            .unwrap();
        calls.extend(server.taken());
    }
    assert_eq!(count(&calls, "streams.writeSession"), 1, "{calls:?}");
    assert_eq!(count(&calls, "streams.writeMulti"), 2, "{calls:?}");
}

#[tokio::test]
async fn calls_the_world_lacks_are_unsupported() {
    let server = rpc::Server::new(Served {
        inner: LocalWorld::open_temp(Idle),
        mode: Mode::Bare,
    });
    for (method, code) in [
        ("runs.getMany", "unimplemented"),
        ("runs.cancelMany", "unimplemented"),
        ("analytics.runs.list", "unimplemented"),
        ("events.createBatch", "unimplemented"),
        ("runs.unknown", "invalid_argument"),
    ] {
        let mut input = Vec::new();
        let ids = Value::Array(vec![Value::Text("wrun_1".into())]);
        ciborium::into_writer(
            &Value::Map(vec![(Value::Text("runIds".into()), ids)]),
            &mut input,
        )
        .unwrap();
        let request = http::Request::post(format!("/rpc/{method}"))
            .header("content-type", "application/cbor")
            .body(input.into())
            .unwrap();
        let mut response = server.handle(request).await;
        let body = response.body_mut().next().await.unwrap().unwrap();
        let answer: Value = ciborium::from_reader(body.as_ref()).unwrap();
        let field = |value: &Value, key: &str| {
            value
                .as_map()
                .and_then(|entries| entries.iter().find(|(name, _)| name.as_text() == Some(key)))
                .map(|(_, value)| value.clone())
        };
        let error = field(&answer, "error").expect(method);
        assert_eq!(
            field(&error, "code"),
            Some(Value::Text(code.into())),
            "{method}"
        );
    }
}

#[tokio::test]
async fn a_server_leaves_out_the_capabilities_the_rpc_cannot_carry() {
    let world = Server::start(Mode::Plain).await.connect().await;
    let capabilities = world.capabilities();
    assert!(capabilities.max_concurrency);
    assert!(!capabilities.invoke);
    assert!(!capabilities.experimental_queue_hold);
    assert!(!capabilities.dynamic_workflow_code);
    assert!(!capabilities.resolved_hook_resume);
}

#[tokio::test]
async fn set_attributes_returns_the_attributes_in_one_call() {
    let server = Server::start(Mode::Plain).await;
    let world = server.connect().await;
    let run_id = server.create_run(None).await;
    server.calls.lock().unwrap().clear();
    let attributes = world
        .runs()
        .set_attributes(RunsSetAttributesInput {
            run_id,
            changes: vec![AttributeChange {
                key: "owner".into(),
                value: Some("ada".into()),
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        attributes,
        BTreeMap::from([("owner".to_owned(), "ada".to_owned())])
    );
    assert_eq!(server.taken(), ["runs.setAttributes"]);
}

#[tokio::test]
async fn the_feed_skips_pings_and_ends_with_the_server() {
    let ping = frame("ping", Vec::new());
    let end = frame("end", Vec::new());
    let body = [events_frame(&[3, 4]), ping, events_frame(&[5]), end].concat();
    let world = scripted(body).await;
    let feed = subscribe(&world).await;
    let items: Vec<_> = feed.collect().await;
    let slots: Vec<_> = items
        .into_iter()
        .map(|item| item.unwrap().event_id.slot().unwrap())
        .collect();
    assert_eq!(slots, [3, 4, 5]);
}

#[tokio::test]
async fn a_cut_off_feed_ends_with_an_error() {
    let mut body = [events_frame(&[3]), events_frame(&[4])].concat();
    body.truncate(body.len() - 10);
    let world = scripted(body).await;
    let mut feed = subscribe(&world).await;
    assert_eq!(feed.next().await.unwrap().unwrap().event_id.slot(), Some(3));
    let error = feed.next().await.unwrap().unwrap_err();
    assert!(error.message.contains("cut off"), "{error:?}");
    assert!(feed.next().await.is_none());
}

/// How the served World answers the optional members.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// The Local World as it is: no batches, and its feed.
    Plain,
    /// Batch reads and cancels.
    Batches,
    /// Lists batches and refuses them.
    Refuses,
    /// No feed.
    NoFeed,
    /// Declines the stream socket.
    NoSocket,
    /// No batches, feed or analytics.
    Bare,
}

/// A served World and the RPC methods and routes it was called with.
struct Server {
    base: String,
    calls: Arc<Mutex<Vec<String>>>,
}

impl Server {
    async fn start(mode: Mode) -> Server {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = calls.clone();
        let record: Middleware = Arc::new(move |request: Request, next: Next| {
            let recorded = recorded.clone();
            Box::pin(async move {
                let method = request.uri().path().trim_start_matches("/rpc/");
                recorded.lock().unwrap().push(method.to_owned());
                if mode == Mode::NoSocket && method == "streams.writeSession" {
                    let mut refusal = Response::new(Body::empty());
                    *refusal.status_mut() = http::StatusCode::NOT_FOUND;
                    return refusal;
                }
                next.run(request).await
            })
        });
        let world = Served {
            inner: LocalWorld::open_temp(Idle),
            mode,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let options = ServeOptions {
            token: None,
            middleware: vec![record],
        };
        let app = axum::Router::new().nest("/base", remote::serve(world, options));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Server {
            base: format!("http://{address}/base"),
            calls,
        }
    }

    async fn connect(&self) -> RemoteWorld {
        connect(&self.base).await
    }

    /// Creates a run, started by `parent` when there is one.
    async fn create_run(&self, parent: Option<&str>) -> RunId {
        let world = self.connect().await;
        let mut context = BTreeMap::new();
        if let Some(parent) = parent {
            context.insert(
                "completionParentRunId".to_owned(),
                workflow_sdk_rs_core::protocol::event::JsonValue::String(parent.to_owned()),
            );
        }
        let created =
            EventKind::RunCreated(workflow_sdk_rs_core::protocol::event::RunCreatedData {
                workflow_name: "wf".into(),
                execution_context: context,
                ..Default::default()
            });
        // An empty run ID asks the server for a new one.
        let created = world
            .events()
            .create(EventsCreateInput {
                run_id: RunId(String::new()),
                event: CreateEventRequest {
                    kind: created,
                    correlation_id: String::new(),
                    occurred_at: None,
                    consumed_through: None,
                    spec_version: workflow_sdk_rs_core::protocol::SPEC_VERSION,
                },
                options: EventsCreateOptions::default(),
            })
            .await
            .unwrap();
        created.run.expect("the run is created").run_id
    }

    /// Returns the calls made since the last time, and forgets them.
    fn taken(&self) -> Vec<String> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
}

fn count(calls: &[String], method: &str) -> usize {
    calls.iter().filter(|call| *call == method).count()
}

/// A Remote World of a server that lists the feed and answers every feed
/// with `body`.
async fn scripted(body: Vec<u8>) -> RemoteWorld {
    let spec = Value::Map(vec![(
        Value::Text("output".into()),
        Value::Map(vec![
            (Value::Text("rpcVersion".into()), Value::Integer(1.into())),
            (Value::Text("specVersion".into()), Value::Integer(9.into())),
            (
                Value::Text("features".into()),
                Value::Map(vec![(Value::Text("eventsFeed".into()), Value::Bool(true))]),
            ),
        ]),
    )]);
    let mut spec_bytes = Vec::new();
    ciborium::into_writer(&spec, &mut spec_bytes).unwrap();
    let app = axum::Router::new()
        .route(
            "/rpc/world.spec",
            axum::routing::post(move || async move {
                Response::builder()
                    .header("content-type", "application/cbor")
                    .body(Body::from(spec_bytes))
                    .unwrap()
            }),
        )
        .route(
            "/rpc/events.subscribe",
            axum::routing::get(move || async move { Body::from(body) }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    connect(&format!("http://{address}")).await
}

async fn connect(base: &str) -> RemoteWorld {
    RemoteWorld::connect(rpc::Client::new(base), Config::default())
        .await
        .unwrap()
}

async fn subscribe(world: &RemoteWorld) -> EventFeed {
    world
        .events()
        .subscribe(EventsSubscribeInput {
            run_id: RunId("wrun_1".into()),
            after_slot: 2,
        })
        .await
        .unwrap()
        .expect("the server lists the feed")
}

/// A frame of the feed.
fn frame(kind: &str, body: Vec<u8>) -> Vec<u8> {
    let mut meta = Vec::new();
    ciborium::into_writer(
        &Value::Map(vec![(Value::Text("type".into()), Value::Text(kind.into()))]),
        &mut meta,
    )
    .unwrap();
    let mut bytes = (meta.len() as u32).to_be_bytes().to_vec();
    bytes.extend_from_slice(&meta);
    bytes.extend_from_slice(&(body.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&body);
    bytes
}

/// An `events` frame of run_cancelled events at `slots`.
fn events_frame(slots: &[u64]) -> Vec<u8> {
    let events: Vec<Value> = slots
        .iter()
        .map(|slot| {
            Value::Map(vec![
                (Value::Text("runId".into()), Value::Text("wrun_1".into())),
                (
                    Value::Text("eventId".into()),
                    Value::Text(workflow_sdk_rs_core::protocol::ids::EventId::for_slot(*slot).0),
                ),
                (
                    Value::Text("eventType".into()),
                    Value::Text("run_cancelled".into()),
                ),
                (
                    Value::Text("createdAt".into()),
                    Value::Tag(0, Box::new(Value::Text("2025-03-26T10:15:05.076Z".into()))),
                ),
                (Value::Text("specVersion".into()), Value::Integer(9.into())),
            ])
        })
        .collect();
    let mut body = Vec::new();
    ciborium::into_writer(&Value::Array(events), &mut body).unwrap();
    frame("events", body)
}

/// Executes no delivery, so runs stay as the calls left them.
struct Idle;

impl Executor for Idle {
    fn execute<'a>(
        &'a self,
        _: &'a Runtime,
        _: QueuePayload,
        _: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, workflow::Error>> {
        Box::pin(std::future::pending())
    }
}

/// The Local World with its optional members as its mode makes them.
#[derive(Clone)]
struct Served {
    inner: LocalWorld,
    mode: Mode,
}

impl World for Served {
    fn get_encryption_key_for_run(
        &self,
        input: RunsGetEncryptionKeyInput,
    ) -> BoxFuture<'_, Result<Option<Payload>, WorldError>> {
        self.inner.get_encryption_key_for_run(input)
    }

    fn capabilities(&self) -> WorldCapabilities {
        WorldCapabilities {
            invoke: true,
            experimental_queue_hold: true,
            dynamic_workflow_code: true,
            resolved_hook_resume: true,
            ..self.inner.capabilities()
        }
    }

    fn features(&self) -> Features {
        let batches = matches!(self.mode, Mode::Batches | Mode::Refuses);
        Features {
            get_many: batches,
            cancel_many: batches,
            events_feed: !matches!(self.mode, Mode::NoFeed | Mode::Bare),
            analytics: self.mode != Mode::Bare,
            create_batch: self.mode != Mode::Bare,
            ..self.inner.features()
        }
    }

    fn spec_version(&self) -> u32 {
        self.inner.spec_version()
    }
}

impl Storage for Served {
    fn runs(&self) -> &dyn Runs {
        self
    }

    fn steps(&self) -> &dyn Steps {
        self.inner.steps()
    }

    fn events(&self) -> &dyn workflow::worlds::Events {
        self
    }

    fn hooks(&self) -> &dyn Hooks {
        self.inner.hooks()
    }
}

impl Queue for Served {
    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>> {
        self.inner.queue(input)
    }

    fn queue_batch(
        &self,
        input: QueueBatchInput,
    ) -> BoxFuture<'_, Result<Vec<QueueBatchResult>, WorldError>> {
        self.inner.queue_batch(input)
    }
}

impl Streamer for Served {
    fn streams(&self) -> &dyn Streams {
        self.inner.streams()
    }
}

impl Runs for Served {
    fn get(&self, input: RunsGetInput) -> BoxFuture<'_, Result<Run, WorldError>> {
        self.inner.runs().get(input)
    }

    fn list(
        &self,
        input: RunsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Run>, WorldError>> {
        self.inner.runs().list(input)
    }

    fn get_many(
        &self,
        input: RunsGetManyInput,
    ) -> BoxFuture<'_, Result<Vec<Option<Run>>, WorldError>> {
        Box::pin(async move {
            match self.mode {
                Mode::Refuses => Err(unsupported("runs.getMany")),
                _ => workflow::worlds::get_runs_each(self.inner.runs(), input).await,
            }
        })
    }

    fn wait_for_terminal_status(
        &self,
        input: RunsWaitForTerminalStatusInput,
    ) -> BoxFuture<'_, Result<Run, WorldError>> {
        self.inner.runs().wait_for_terminal_status(input)
    }

    /// Writes each run's `run_cancelled`, and nothing else.
    fn cancel_many(
        &self,
        input: RunsCancelManyInput,
    ) -> BoxFuture<'_, Result<BulkCancelWorkflowRunsResult, WorldError>> {
        Box::pin(async move {
            if self.mode != Mode::Batches {
                return Err(unsupported("runs.cancelMany"));
            }
            let mut results = Vec::new();
            for run_id in input.run_ids {
                let event = CreateEventRequest {
                    kind: EventKind::RunCancelled(None),
                    correlation_id: String::new(),
                    occurred_at: None,
                    consumed_through: None,
                    spec_version: workflow_sdk_rs_core::protocol::SPEC_VERSION,
                };
                let create = EventsCreateInput {
                    run_id: run_id.clone(),
                    event,
                    options: EventsCreateOptions::default(),
                };
                let outcome = match self.inner.events().create(create).await {
                    Ok(_) => CancelOutcome::Cancelled,
                    Err(_) => CancelOutcome::NotFound,
                };
                results.push(BulkCancelWorkflowRunResult::new(run_id, outcome));
            }
            Ok(BulkCancelWorkflowRunsResult {
                summary: CancelSummary::of(&results),
                results,
            })
        })
    }

    fn set_attributes(
        &self,
        input: RunsSetAttributesInput,
    ) -> BoxFuture<'_, Result<BTreeMap<String, String>, WorldError>> {
        self.inner.runs().set_attributes(input)
    }

    fn delete_data_many(
        &self,
        input: RunsDeleteDataManyInput,
    ) -> BoxFuture<'_, Result<DeleteRunsDataResult, WorldError>> {
        self.inner.runs().delete_data_many(input)
    }
}

impl workflow::worlds::Events for Served {
    fn create(&self, input: EventsCreateInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
        self.inner.events().create(input)
    }

    fn create_batch(
        &self,
        input: EventsCreateBatchInput,
    ) -> BoxFuture<'_, Result<EventBatchResult, WorldError>> {
        self.inner.events().create_batch(input)
    }

    fn get(&self, input: EventsGetInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
        self.inner.events().get(input)
    }

    fn list(&self, input: EventsListInput) -> BoxFuture<'_, Result<EventListResponse, WorldError>> {
        self.inner.events().list(input)
    }

    fn list_by_correlation_id(
        &self,
        input: EventsListByCorrelationIdInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Event>, WorldError>> {
        self.inner.events().list_by_correlation_id(input)
    }

    fn subscribe(
        &self,
        input: EventsSubscribeInput,
    ) -> BoxFuture<'_, Result<Option<EventFeed>, WorldError>> {
        if self.mode == Mode::NoFeed {
            return Box::pin(std::future::ready(Ok(None)));
        }
        self.inner.events().subscribe(input)
    }
}
