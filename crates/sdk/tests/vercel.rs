//! Workflows run end to end on Vercel's World against an in-process fake
//! of Vercel's workflow API and of Vercel Queues: the fake stores runs in a
//! Local World, reading the frames the World writes and answering as
//! the workflow server does, and pushes each queued message to
//! `VercelWorld::handle` as Vercel Queues pushes it to the flow route.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use workflow_sdk_rs_core::protocol::world::{EventsGetInput, RunsGetInput};

use bytes::Bytes;
use ciborium::value::Value;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use workflow::worlds::local::LocalWorld;
use workflow::worlds::vercel::{Config, Environment, FlowHandler, VercelWorld};
use workflow::worlds::{HooksGetByTokenInput, StepsListInput, Storage};
use workflow::{Registry, StartOptions, step, workflow};
use workflow_sdk_rs_core::protocol::event::{CreateEventRequest, EventType};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::queue::HealthCheckPayload;
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::world::{
    EventsCreateInput, EventsCreateOptions, EventsListInput, WorldError, WorldErrorCode,
};

#[step]
async fn add(a: u32, b: u32) -> u32 {
    a + b
}

#[workflow]
async fn sum(a: u32, b: u32) -> u32 {
    let total = add(a, b).await;
    let (one, two) = workflow::future::join(add(total, 1), add(total, 2)).await;
    one + two
}

#[step(max_retries = 2)]
async fn flaky(failures: u32) -> Result<String, workflow::Error> {
    let attempt = workflow::get_step_metadata().expect("in a step").attempt;
    if attempt <= failures {
        Err(workflow::Error::new(format!("attempt {attempt}")))
    } else {
        Ok(format!("ok on attempt {attempt}"))
    }
}

#[workflow]
async fn retries(failures: u32) -> Result<String, workflow::Error> {
    flaky(failures).await
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Approval {
    approved: bool,
    by: String,
}

#[workflow]
async fn approve(request: String) -> Result<String, workflow::Error> {
    let hook = workflow::create_hook_with::<Approval>(
        workflow::HookOptions::new().token(format!("approval:{request}")),
    );
    let approval = hook.await?;
    workflow::sleep(Duration::from_millis(300)).await;
    Ok(format!(
        "{request} approved={} by {}",
        approval.approved, approval.by
    ))
}

/// Released once the hook of [`interrupted`] is resumed.
static RESUMED: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);

/// Runs until the hook is resumed.
#[step]
async fn slowly(text: String) -> String {
    RESUMED.acquire().await.unwrap().forget();
    text
}

#[workflow]
async fn interrupted(request: String) -> Result<String, workflow::Error> {
    let hook = workflow::create_hook_with::<Approval>(
        workflow::HookOptions::new().token(format!("interrupt:{request}")),
    );
    let text = slowly(request).await;
    let approval = hook.await?;
    Ok(format!("{text} by {}", approval.by))
}

#[tokio::test(flavor = "multi_thread")]
async fn steps_run_and_join() {
    let fake = Fake::start().await;
    let run = workflow::start_on(&fake.world, sum, (2, 3)).await.unwrap();
    assert_eq!(timeout(run.return_value()).await.unwrap(), 13);
    let id = run.run_id().to_owned();
    assert!(id.starts_with("wrun_"), "{id}");
    // Its region is in its ID, as the Workflow SDK mints run IDs on Vercel.
    assert_eq!(region_of(&id), Some("cdg1"));
    // Its payloads are encrypted with the run's key.
    let stored = fake.run(&id).await;
    assert!(!stored.encryption_public_key.is_empty());
    fake.settle().await;
    fake.check();
    // The flow route's responses name the steps it ran inline.
    let steps = fake
        .state
        .store
        .steps()
        .list(StepsListInput {
            run_id: RunId(id),
            ..StepsListInput::default()
        })
        .await
        .unwrap();
    let ran: BTreeSet<String> = steps.data.into_iter().map(|step| step.step_id.0).collect();
    let named: BTreeSet<String> = lock(&fake.state.step_ids).concat().into_iter().collect();
    assert_eq!(ran.len(), 3);
    assert_eq!(named, ran);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_latest_deployment_is_resolved_by_vercels_api() {
    use workflow::worlds::World;
    let fake = Fake::start().await;
    let resolve = fake
        .world
        .resolve_latest_deployment_id()
        .expect("Vercel resolves it");
    assert_eq!(resolve.await.unwrap(), "dpl_latest");
    fake.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_started_in_a_region_are_tagged_with_it() {
    let fake = Fake::start().await;
    let run = workflow::with_world(fake.world.clone(), async {
        workflow::start_with(sum, (1, 1), StartOptions::new().region("iad1")).await
    })
    .await
    .unwrap();
    assert_eq!(region_of(run.run_id()), Some("iad1"));
    let unknown = workflow::with_world(fake.world.clone(), async {
        workflow::start_with(sum, (1, 1), StartOptions::new().region("nowhere")).await
    })
    .await
    .unwrap();
    assert_eq!(region_of(unknown.run_id()), Some("cdg1"));
    timeout(run.return_value()).await.unwrap();
    timeout(unknown.return_value()).await.unwrap();
    fake.settle().await;
    fake.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn remote_worlds_ask_their_server_for_regional_run_ids() {
    use workflow::worlds::World;
    let fake = Fake::start().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = axum::Router::new().nest(
        "/v1/workflow",
        workflow::worlds::remote::serve(
            fake.world.clone(),
            workflow::worlds::remote::ServeOptions {
                token: None,
                ..Default::default()
            },
        ),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let remote = workflow::worlds::remote::RemoteWorld::connect(
        workflow::rpc::Client::new(format!("http://{address}/v1/workflow")),
        Default::default(),
    )
    .await
    .unwrap();
    let id = remote.create_run_id("iad1").await.unwrap();
    assert_eq!(region_of(&id), Some("iad1"));

    // A child run's derived ID is tagged as the server's World tags it.
    let derived = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX".to_owned();
    let tagged = remote.tag_run_id(derived.clone(), "iad1").await.unwrap();
    assert_eq!(region_of(&tagged), Some("iad1"));
    let served = fake.world.tag_run_id(derived, "iad1").await.unwrap();
    assert_eq!(tagged, served);
    assert_eq!(remote.get_environment(), "preview");
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_steps_retry_through_the_queue() {
    let fake = Fake::start().await;
    let run = workflow::start_on(&fake.world, retries, 1).await.unwrap();
    assert_eq!(
        timeout(run.return_value()).await.unwrap(),
        "ok on attempt 2"
    );
    fake.settle().await;
    let stats = lock(&fake.state.stats);
    assert!(stats.structured >= 1, "{stats:?}");
    drop(stats);
    fake.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn hooks_resume_and_waits_wake() {
    let fake = Fake::start().await;
    let run = workflow::start_on(&fake.world, approve, "r1".to_owned())
        .await
        .unwrap();
    let approval = Approval {
        approved: true,
        by: "ada".into(),
    };
    timeout(async {
        while workflow::with_world(
            fake.world.clone(),
            workflow::resume_hook("approval:r1", &approval),
        )
        .await
        .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(
        timeout(run.return_value()).await.unwrap(),
        "r1 approved=true by ada"
    );
    fake.settle().await;
    fake.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_coalesced_into_a_delivery_run_it_again() {
    let fake = Fake::start().await;
    let run = workflow::start_on(&fake.world, interrupted, "r2".to_owned())
        .await
        .unwrap();
    let approval = Approval {
        approved: true,
        by: "ada".into(),
    };
    // The hook is resumed while the run's delivery runs its slow step, so
    // the resume's message is coalesced into the delivery, whose
    // acknowledgment Vercel Queues refuses until it runs again.
    timeout(async {
        while workflow::with_world(
            fake.world.clone(),
            workflow::resume_hook("interrupt:r2", &approval),
        )
        .await
        .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    RESUMED.add_permits(1);
    assert_eq!(timeout(run.return_value()).await.unwrap(), "r2 by ada");
    fake.settle().await;
    assert!(lock(&fake.state.stats).coalesced >= 1);
    fake.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn health_checks_answer_on_their_stream() {
    let fake = Fake::start().await;
    let check = HealthCheckPayload {
        correlation_id: "hc_1".into(),
        ..HealthCheckPayload::default()
    };
    let mut body = Vec::new();
    ciborium::ser::into_writer(
        &map(vec![
            (
                "payload",
                map(vec![
                    ("__healthCheck", Value::Bool(true)),
                    ("correlationId", Value::Text(check.correlation_id.clone())),
                ]),
            ),
            ("queueName", Value::Text("__wkf_workflow_health".into())),
        ]),
        &mut body,
    )
    .unwrap();
    fake.state
        .enqueue("__wkf_workflow_health", body, None, None, 0);
    let stream = timeout(async {
        loop {
            if let Some(stream) = fake.stream(&check.stream_run_id(), &check.stream_name())
                && stream.closed
            {
                return stream;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let text = String::from_utf8(stream.chunks.concat()).unwrap();
    assert!(
        text.starts_with("{\"healthy\":true,\"correlationId\":\"hc_1\""),
        "{text}"
    );
    fake.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_pushes_are_refused() {
    let fake = Fake::start().await;
    let request = http::Request::post("/.well-known/workflow/v1/flow")
        .body(Bytes::from_static(b"{}"))
        .unwrap();
    let response = fake.flow.handle(request).await;
    assert_eq!(response.status(), 400);
    let request = http::Request::get("/.well-known/workflow/v1/flow")
        .body(Bytes::new())
        .unwrap();
    assert_eq!(fake.flow.handle(request).await.status(), 405);
}

#[tokio::test(flavor = "multi_thread")]
async fn resumes_are_sealed_to_the_runs_public_key() {
    let fake = Fake::start().await;
    let run = workflow::start_on(&fake.world, approve, "r3".to_owned())
        .await
        .unwrap();
    let approval = Approval {
        approved: true,
        by: "ada".into(),
    };
    timeout(async {
        while workflow::with_world(
            fake.world.clone(),
            workflow::resume_hook("approval:r3", &approval),
        )
        .await
        .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(
        timeout(run.return_value()).await.unwrap(),
        "r3 approved=true by ada"
    );
    let input = EventsListInput {
        run_id: RunId(run.run_id().to_owned()),
        ..Default::default()
    };
    let events = fake.state.store.events().list(input).await.unwrap().data;
    let payload = events
        .iter()
        .find_map(|event| match &event.kind {
            workflow_sdk_rs_core::protocol::event::EventKind::HookReceived(data) => {
                data.payload.clone()
            }
            _ => None,
        })
        .expect("the hook was resumed");
    assert_eq!(&payload.0[..4], b"encp");
    fake.settle().await;
    fake.check();
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_writers_outside_a_run_seal_their_frames() {
    let fake = Fake::start().await;
    let run = workflow::start_on(&fake.world, approve, "r9".to_owned())
        .await
        .unwrap();
    let notes = run.writer("notes").await.unwrap();
    for note in ["first", "second"] {
        notes.write_value(note).await.unwrap();
    }
    notes.close().await.unwrap();
    // The frames are sealed to the run's public key.
    let stream = fake
        .stream(run.run_id(), notes.name())
        .expect("the stream is stored");
    assert!(stream.closed);
    for chunk in &stream.chunks {
        assert_eq!(&chunk[4..8], b"encp");
    }
    let approval = Approval {
        approved: true,
        by: "ada".into(),
    };
    timeout(async {
        while workflow::with_world(
            fake.world.clone(),
            workflow::resume_hook("approval:r9", &approval),
        )
        .await
        .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    timeout(run.return_value()).await.unwrap();
    fake.settle().await;
    // The fake serves no stream sockets, so the writer wrote over HTTP.
    let problems = lock(&fake.state.problems);
    assert!(
        problems
            .iter()
            .all(|problem| problem.starts_with("unexpected GET /api/websockets/")),
        "{problems:#?}"
    );
}

/// Returns the name of a stream passed in its arguments, without reading it.
#[workflow]
async fn names_stream(notes: workflow::ReadableStream<String>) -> String {
    notes.name().unwrap_or_default().to_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_in_start_arguments_are_sealed_to_the_run() {
    let fake = Fake::start().await;
    let source = futures_util::stream::iter(
        ["first", "second"].map(|note| Ok::<_, workflow::Error>(note.to_owned())),
    );
    let notes = workflow::ReadableStream::from_stream(source);
    let run = workflow::start_on(&fake.world, names_stream, notes.clone())
        .await
        .unwrap();
    timeout(notes.piped()).await.unwrap();
    let name = notes.name().unwrap();
    assert_eq!(timeout(run.return_value()).await.unwrap(), name);
    // The frames are sealed to the run's public key, and the stream closed.
    let stream = fake
        .stream(run.run_id(), name)
        .expect("the stream is stored");
    assert!(stream.closed);
    assert_eq!(stream.chunks.len(), 2);
    for chunk in &stream.chunks {
        assert_eq!(&chunk[4..8], b"encp");
    }
    fake.settle().await;
    // The fake serves no stream sockets, so the pipe wrote over HTTP.
    let problems = lock(&fake.state.problems);
    assert!(
        problems
            .iter()
            .all(|problem| problem.starts_with("unexpected GET /api/websockets/")),
        "{problems:#?}"
    );
}

/// Reads the notes of a stream passed in its arguments.
#[step]
async fn read_notes(
    notes: workflow::ReadableStream<String>,
) -> Result<Vec<String>, workflow::Error> {
    notes.get_reader()?.read_all().await
}

#[workflow]
async fn reads_notes(
    notes: workflow::ReadableStream<String>,
) -> Result<Vec<String>, workflow::Error> {
    read_notes(notes).await
}

/// Passes a stream of its arguments to a child that reads it.
#[workflow]
async fn lends_notes(
    notes: workflow::ReadableStream<String>,
) -> Result<Vec<String>, workflow::Error> {
    workflow::start(reads_notes, notes)
        .await?
        .return_value()
        .await
}

/// Returns a handle of the stream `notes` of the run `run_id`.
#[step]
async fn notes_of(run_id: String) -> Result<workflow::ReadableStream<String>, workflow::Error> {
    workflow::get_run::<()>(run_id)?.readable(workflow::ReadOptions::new().namespace("notes"))
}

/// Reads another run's notes through a handle a step returned.
#[workflow]
async fn borrows_notes(run_id: String) -> Result<Vec<String>, workflow::Error> {
    read_notes(notes_of(run_id).await?).await
}

impl Fake {
    /// The streams stored for runs other than `except`.
    fn streams_except(&self, except: &[&str]) -> Vec<((String, String), Stream)> {
        lock(&self.state.streams)
            .iter()
            .filter(|((run, _), _)| !except.contains(&run.as_str()))
            .map(|(key, stream)| (key.clone(), stream.clone()))
            .collect()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn copied_streams_are_sealed_to_the_run_they_are_copied_into() {
    let fake = Fake::start().await;
    let source = workflow::start_on(&fake.world, approve, "r11".to_owned())
        .await
        .unwrap();
    let notes = source.writer("notes").await.unwrap();
    for note in ["first", "second"] {
        notes.write_value(note).await.unwrap();
    }
    notes.close().await.unwrap();
    let handle = source
        .readable::<String>(workflow::ReadOptions::new().namespace("notes"))
        .unwrap();
    let run = workflow::start_on(&fake.world, reads_notes, handle.clone())
        .await
        .unwrap();
    assert_eq!(
        timeout(run.return_value()).await.unwrap(),
        ["first", "second"]
    );
    timeout(handle.piped()).await.unwrap();
    // The copy is the started run's, sealed to its public key.
    let copies = fake.streams_except(&[source.run_id()]);
    assert_eq!(copies.len(), 1, "{copies:?}");
    let ((copy_run, _), copy) = &copies[0];
    assert_eq!(copy_run, run.run_id());
    assert!(copy.closed);
    assert_eq!(copy.chunks.len(), 2);
    for chunk in &copy.chunks {
        assert_eq!(&chunk[4..8], b"encp");
    }
    let source_chunks = fake.stream(source.run_id(), notes.name()).unwrap().chunks;
    assert_ne!(source_chunks, copy.chunks);
    // A step that returns a handle of the stream returns a copy in its run,
    // sealed to it.
    let borrower = workflow::start_on(&fake.world, borrows_notes, source.run_id().to_owned())
        .await
        .unwrap();
    assert_eq!(
        timeout(borrower.return_value()).await.unwrap(),
        ["first", "second"]
    );
    let borrowed = fake.streams_except(&[source.run_id(), run.run_id()]);
    assert_eq!(borrowed.len(), 1, "{borrowed:?}");
    assert_eq!(borrowed[0].0.0, borrower.run_id());
    for chunk in &borrowed[0].1.chunks {
        assert_eq!(&chunk[4..8], b"encp");
    }
    let approval = Approval {
        approved: true,
        by: "ada".into(),
    };
    timeout(async {
        while workflow::with_world(
            fake.world.clone(),
            workflow::resume_hook("approval:r11", &approval),
        )
        .await
        .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    timeout(source.return_value()).await.unwrap();

    // A child run workflow code starts gets its copy sealed to it.
    let lent = workflow::ReadableStream::from_stream(futures_util::stream::iter(
        ["third", "fourth"].map(|note| Ok::<_, workflow::Error>(note.to_owned())),
    ));
    let parent = workflow::start_on(&fake.world, lends_notes, lent)
        .await
        .unwrap();
    assert_eq!(
        timeout(parent.return_value()).await.unwrap(),
        ["third", "fourth"]
    );
    let children = fake.streams_except(&[
        source.run_id(),
        run.run_id(),
        borrower.run_id(),
        parent.run_id(),
    ]);
    assert_eq!(children.len(), 1, "{children:?}");
    let (_, copy) = &children[0];
    assert!(copy.closed);
    for chunk in &copy.chunks {
        assert_eq!(&chunk[4..8], b"encp");
    }
    fake.settle().await;
}

/// A run's whole wait, bounded.
async fn timeout<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), future)
        .await
        .expect("the run finishes in time")
}

/// The fake's milliseconds per second of a queue delay or visibility
/// timeout, so retries and timers come quickly.
const SCALE_MS: u64 = 50;

/// How long the fake delays a message sent with a delay of `seconds`. The
/// first second is real: a wait's timer due before its wait can be coalesced
/// into a delivery that still counts on it, and the run never wakes.
fn send_delay(seconds: u64) -> Duration {
    let real = seconds.min(1);
    Duration::from_millis(real * 1000 + (seconds - real) * SCALE_MS)
}

/// A fake of Vercel's workflow API and Vercel Queues, with a World and its
/// flow route.
struct Fake {
    state: Arc<State>,
    flow: FlowHandler,
    world: VercelWorld,
}

impl Fake {
    async fn start() -> Fake {
        let state = Arc::new(State::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(serve(listener, state.clone()));
        let world = VercelWorld::new_in(
            Config {
                queue_url: Some(format!("{base}/queue")),
                ..Config::default()
            },
            Environment {
                api_url: base.clone(),
                server_url: base.clone(),
                project_id: "prj_test".into(),
                deployment_id: "dpl_test".into(),
                environment: "preview".into(),
                region: "cdg1".into(),
                inside_vercel: true,
                deployment_key: Some([7; 32]),
                ..Environment::default()
            },
        )
        .unwrap();
        let request = http::Request::get("/")
            .header("x-vercel-oidc-token", "oidc-1")
            .body(())
            .unwrap();
        world.use_request(request.headers());
        let flow = workflow::worlds::vercel::flow(world.clone(), Registry::registered());
        state
            .pusher
            .set(flow.clone())
            .unwrap_or_else(|_| unreachable!());
        tokio::spawn(dispatch(state.clone()));
        Fake { state, flow, world }
    }

    async fn run(&self, id: &str) -> workflow::worlds::Run {
        let input = RunsGetInput {
            run_id: RunId(id.to_owned()),
            ..Default::default()
        };
        self.state.store.runs().get(input).await.unwrap()
    }

    fn stream(&self, run_id: &str, name: &str) -> Option<Stream> {
        lock(&self.state.streams)
            .get(&(run_id.to_owned(), name.to_owned()))
            .cloned()
    }

    /// Waits until every queued message is settled and every push answered.
    async fn settle(&self) {
        timeout(async {
            loop {
                {
                    let queue = lock(&self.state.queue);
                    if queue.messages.is_empty() && queue.pushing == 0 {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    }

    /// Fails on anything the fake saw go wrong: a request it could not
    /// read, or a delivery the World left unsettled.
    fn check(&self) {
        let problems = lock(&self.state.problems);
        assert!(problems.is_empty(), "{problems:#?}");
    }
}

struct State {
    store: LocalWorld,
    streams: Mutex<BTreeMap<(String, String), Stream>>,
    queue: Mutex<Vqs>,
    problems: Mutex<Vec<String>>,
    stats: Mutex<Stats>,
    pusher: OnceLock<FlowHandler>,
    /// The steps each push's response named.
    step_ids: Mutex<Vec<Vec<String>>>,
}

impl State {
    fn new() -> State {
        State {
            store: LocalWorld::open_temp(Registry::registered()),
            streams: Mutex::default(),
            queue: Mutex::default(),
            problems: Mutex::default(),
            stats: Mutex::default(),
            pusher: OnceLock::new(),
            step_ids: Mutex::default(),
        }
    }
}

/// What the fake's queue did.
#[derive(Debug, Default)]
struct Stats {
    /// Messages claimed by ID after a structured push.
    structured: u32,
    /// Acknowledgments refused for messages coalesced into the delivery.
    coalesced: u32,
    /// Visibility changes, handoffs included.
    visibility: u32,
}

#[derive(Clone, Debug, Default)]
struct Stream {
    chunks: Vec<Vec<u8>>,
    closed: bool,
}

/// Vercel Queues: messages by ID, at most one of a concurrency key leased
/// at a time, the others of the key due by then coalesced into it.
#[derive(Default)]
struct Vqs {
    messages: BTreeMap<u64, Message>,
    next_id: u64,
    idempotency: BTreeMap<String, u64>,
    pushes: u64,
    /// The pushes not answered yet.
    pushing: u32,
}

struct Message {
    topic: String,
    body: Vec<u8>,
    due: Instant,
    key: Option<String>,
    delivery_count: u32,
    handoff_count: u32,
    lease: Option<String>,
}

impl State {
    /// Stores a sent message; a repeated idempotency key keeps the first.
    fn enqueue(
        &self,
        topic: &str,
        body: Vec<u8>,
        idempotency: Option<String>,
        key: Option<String>,
        delay: u64,
    ) -> u64 {
        let mut queue = lock(&self.queue);
        if let Some(key) = &idempotency
            && let Some(id) = queue.idempotency.get(key)
        {
            return *id;
        }
        queue.next_id += 1;
        let id = queue.next_id;
        if let Some(key) = idempotency {
            queue.idempotency.insert(key, id);
        }
        queue.messages.insert(
            id,
            Message {
                topic: topic.to_owned(),
                body,
                due: Instant::now() + send_delay(delay),
                key,
                delivery_count: 0,
                handoff_count: 0,
                lease: None,
            },
        );
        id
    }

    fn problem(&self, problem: String) {
        lock(&self.problems).push(problem);
    }
}

/// Pushes each due message to the World, as Vercel Queues pushes to the
/// flow route: every other push in binary mode with its lease, the rest
/// as a structured CloudEvent the World receives by ID.
async fn dispatch(state: Arc<State>) {
    loop {
        let mut pushes = Vec::new();
        {
            let mut queue = lock(&state.queue);
            let now = Instant::now();
            let leased: BTreeSet<String> = queue
                .messages
                .values()
                .filter(|message| message.lease.is_some())
                .filter_map(|message| message.key.clone())
                .collect();
            let mut taken = leased;
            let due: Vec<u64> = queue
                .messages
                .iter()
                .filter(|(_, message)| message.lease.is_none() && message.due <= now)
                .map(|(id, _)| *id)
                .collect();
            for id in due {
                let key = queue.messages[&id].key.clone();
                if let Some(key) = &key
                    && !taken.insert(key.clone())
                {
                    continue;
                }
                queue.pushes += 1;
                queue.pushing += 1;
                let binary = queue.pushes % 2 == 1;
                let handle = format!("lease-{id}-{}", queue.pushes);
                let message = queue.messages.get_mut(&id).unwrap();
                message.lease = Some(handle.clone());
                message.delivery_count += 1;
                pushes.push(push(id, message, &handle, binary));
            }
        }
        for (id, handle, request) in pushes {
            let state = state.clone();
            tokio::spawn(async move {
                let flow = state.pusher.get().unwrap();
                let response = flow.handle(request).await;
                if let Some(ids) = response
                    .headers()
                    .get("x-vercel-internal-workflow-step-ids")
                {
                    let ids = serde_json::from_slice(ids.as_bytes()).unwrap();
                    lock(&state.step_ids).push(ids);
                }
                if response.status() != 200 {
                    state.problem(format!(
                        "push of message {id} answered {}: {:?}",
                        response.status(),
                        response.body()
                    ));
                }
                let mut queue = lock(&state.queue);
                queue.pushing -= 1;
                if let Some(message) = queue.messages.get_mut(&id)
                    && message.lease.as_deref() == Some(&handle)
                {
                    state.problem(format!("message {id} was left unsettled"));
                    message.lease = None;
                    message.due = Instant::now() + Duration::from_secs(1);
                }
            });
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn push(
    id: u64,
    message: &Message,
    handle: &str,
    binary: bool,
) -> (u64, String, http::Request<Bytes>) {
    let request = http::Request::post("/.well-known/workflow/v1/flow");
    let request = if binary {
        request
            .header("ce-type", "com.vercel.queue.v2beta")
            .header("ce-vqsqueuename", &message.topic)
            .header("ce-vqsconsumergroup", "default")
            .header("ce-vqsmessageid", id.to_string())
            .header("ce-vqsreceipthandle", handle)
            .header("ce-vqsdeliverycount", message.delivery_count.to_string())
            .header(
                "ce-vqsexperimentalhandoffcount",
                message.handoff_count.to_string(),
            )
            .header("ce-vqsregion", "cdg1")
            .header("x-vercel-oidc-token", "oidc-2")
            .body(Bytes::from(message.body.clone()))
    } else {
        let event = format!(
            "{{\"type\":\"com.vercel.queue.v1beta\",\"data\":{{\"queueName\":\"{}\",\"consumerGroup\":\"default\",\"messageId\":\"{id}\"}}}}",
            message.topic
        );
        request
            .header("content-type", "application/cloudevents+json")
            .body(Bytes::from(event))
    };
    (id, handle.to_owned(), request.unwrap())
}

/// A request the fake received.
struct HttpRequest {
    method: String,
    path: String,
    query: BTreeMap<String, String>,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl HttpRequest {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

/// A response the fake sends.
struct HttpResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl HttpResponse {
    fn new(status: u16, content_type: &str, body: Vec<u8>) -> Self {
        HttpResponse {
            status,
            headers: vec![("content-type".into(), content_type.into())],
            body,
        }
    }

    fn cbor(value: &Value) -> Self {
        let mut body = Vec::new();
        ciborium::ser::into_writer(value, &mut body).unwrap();
        Self::new(200, "application/cbor", body)
    }

    fn json(status: u16, body: String) -> Self {
        Self::new(status, "application/json", body.into_bytes())
    }

    fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

/// Serves HTTP/1.1 with keep-alive, enough for reqwest.
async fn serve(listener: TcpListener, state: Arc<State>) {
    loop {
        let (socket, _) = listener.accept().await.unwrap();
        let state = state.clone();
        tokio::spawn(async move {
            let (read, mut write) = socket.into_split();
            let mut reader = BufReader::new(read);
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                    return;
                }
                let mut parts = line.split_whitespace();
                let method = parts.next().unwrap_or_default().to_owned();
                let target = parts.next().unwrap_or_default().to_owned();
                let mut headers = Vec::new();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).await.unwrap();
                    let line = line.trim_end();
                    if line.is_empty() {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':') {
                        headers.push((name.trim().to_lowercase(), value.trim().to_owned()));
                    }
                }
                let length = headers
                    .iter()
                    .find(|(name, _)| name == "content-length")
                    .map(|(_, value)| value.parse::<usize>().unwrap())
                    .unwrap_or(0);
                let mut body = vec![0; length];
                reader.read_exact(&mut body).await.unwrap();
                let (path, query) = target.split_once('?').unwrap_or((&target, ""));
                let request = HttpRequest {
                    method,
                    path: path.to_owned(),
                    query: query
                        .split('&')
                        .filter_map(|pair| pair.split_once('='))
                        .map(|(k, v)| (decode(k), decode(v)))
                        .collect(),
                    headers,
                    body,
                };
                let response = route(&state, request).await;
                let mut head = format!("HTTP/1.1 {} X\r\n", response.status);
                for (name, value) in &response.headers {
                    head.push_str(&format!("{name}: {value}\r\n"));
                }
                head.push_str(&format!("content-length: {}\r\n\r\n", response.body.len()));
                write.write_all(head.as_bytes()).await.unwrap();
                write.write_all(&response.body).await.unwrap();
            }
        });
    }
}

async fn route(state: &State, request: HttpRequest) -> HttpResponse {
    let segments: Vec<String> = request.path.split('/').skip(1).map(decode).collect();
    let segments: Vec<&str> = segments.iter().map(String::as_str).collect();
    let answer = match (request.method.as_str(), segments.as_slice()) {
        (_, ["api", ..])
            if request.header("authorization") != Some("Bearer oidc-2")
                && request.header("authorization") != Some("Bearer oidc-1") =>
        {
            Some(HttpResponse::json(
                401,
                "{\"code\":\"unauthorized\"}".into(),
            ))
        }
        ("POST", ["api", "v4" | "v5", "runs", run, "events", "batch"]) => {
            Some(create_batch(state, run, &request).await)
        }
        ("POST", ["api", "v4" | "v5", "runs", run, "events", _]) => {
            Some(create(state, run, &request).await)
        }
        ("GET", ["api", "v4" | "v5", "runs", run, "events"]) => {
            Some(list(state, run, &request).await)
        }
        ("GET", ["api", "v4" | "v5", "runs", run, "events", event]) => {
            Some(get_event(state, run, event).await)
        }
        ("GET", ["api", "v2", "runs", run]) => Some(get_run(state, run).await),
        ("GET", ["api", "v2", "runs", run, "status"]) => Some(wait_run(state, run, &request).await),
        ("PUT", ["api", "v2", "runs", run, "stream", name]) => {
            Some(write_stream(state, run, name, &request))
        }
        ("GET", ["api", "v2", "runs", run, "streams", name, "chunks"]) => {
            Some(read_stream(state, run, name, &request))
        }
        ("GET", ["api", "v2", "runs", run, "streams", name, "info"]) => {
            Some(stream_info(state, run, name))
        }
        ("GET", ["api", "v2", "hooks", "by-token"]) => Some(hook(state, &request).await),
        // The runs' live event feed is declined, so a delivery reads the
        // log's tail instead.
        ("GET", ["api", "websockets", "v1", "runs", _]) => {
            Some(HttpResponse::json(404, "{}".into()))
        }
        ("GET", ["v1", "workflow", "resolve-latest-deployment", "dpl_test"])
            if request.header("authorization") == Some("Bearer oidc-1") =>
        {
            Some(HttpResponse::json(200, "{\"id\":\"dpl_latest\"}".into()))
        }
        ("POST", ["queue", "topic", topic]) => Some(send(state, topic, &request)),
        ("POST", ["queue", "topic", _, "consumer", "default", "id", id]) => {
            Some(receive(state, id))
        }
        ("DELETE", ["queue", "topic", _, "consumer", "default", "lease", handle]) => {
            Some(ack(state, handle, &request))
        }
        ("PATCH", ["queue", "topic", _, "consumer", "default", "lease", handle]) => {
            Some(visibility(state, handle, &request))
        }
        _ => None,
    };
    answer.unwrap_or_else(|| {
        state.problem(format!("unexpected {} {}", request.method, request.path));
        HttpResponse::json(404, "{}".into())
    })
}

/// An event write: its frame read back into the event the World sent.
async fn create(state: &State, run: &str, request: &HttpRequest) -> HttpResponse {
    let frames = frames(&request.body);
    let Some((meta, body)) = frames.into_iter().next() else {
        return HttpResponse::json(400, "{\"message\":\"no frame\"}".into());
    };
    let (event, options) = event_of(meta, body);
    let input = EventsCreateInput {
        run_id: RunId(run.to_owned()),
        event,
        options,
    };
    match state.store.events().create(input).await {
        Ok(result) => HttpResponse::cbor(&Value::serialized(&result).unwrap()),
        Err(error) => refusal(&error),
    }
}

/// A batch of event writes, each written as the World writes it, a fenced
/// batch's events taking consecutive slots.
async fn create_batch(state: &State, run: &str, request: &HttpRequest) -> HttpResponse {
    let mut results = Vec::new();
    for (index, (meta, body)) in frames(&request.body).into_iter().enumerate() {
        let (event, mut options) = event_of(meta, body);
        options.expected_seq_in_band = options
            .expected_seq_in_band
            .map(|count| count + index as u64);
        let input = EventsCreateInput {
            run_id: RunId(run.to_owned()),
            event,
            options,
        };
        let item = match state.store.events().create(input).await {
            Ok(result) => {
                let mut item = Value::serialized(&result).unwrap();
                if let Value::Map(entries) = &mut item {
                    entries.push((Value::Text("status".into()), Value::Integer(200.into())));
                }
                item
            }
            Err(error) => {
                let (status, code) = status_of(&error);
                if status == 412 {
                    return refusal(&error);
                }
                map(vec![
                    ("status", Value::Integer(status.into())),
                    ("error", Value::Text(code)),
                    ("message", Value::Text(error.message)),
                ])
            }
        };
        results.push(item);
    }
    HttpResponse::cbor(&map(vec![("results", Value::Array(results))]))
}

async fn list(state: &State, run: &str, request: &HttpRequest) -> HttpResponse {
    let input = EventsListInput {
        run_id: RunId(run.to_owned()),
        pagination: workflow_sdk_rs_core::protocol::client::PaginationOptions {
            cursor: request.query.get("cursor").cloned(),
            limit: request
                .query
                .get("limit")
                .map(|limit| limit.parse().unwrap()),
            ..Default::default()
        },
        ..Default::default()
    };
    let page = match state.store.events().list(input).await {
        Ok(page) => page,
        Err(error) => return refusal(&error),
    };
    let mut body = Vec::new();
    for event in &page.data {
        frame(&Value::serialized(event).unwrap(), &[], &mut body);
    }
    let snapshot = page.snapshot.unwrap_or_default();
    let mut end = vec![
        ("_end", Value::Bool(true)),
        ("hasMore", Value::Bool(page.has_more)),
        (
            "snapshot",
            map(vec![
                ("seq", Value::Integer(snapshot.seq.into())),
                ("seqInBand", Value::Integer(snapshot.seq_in_band.into())),
            ]),
        ),
    ];
    if let Some(cursor) = page.cursor.filter(|_| page.has_more) {
        end.push(("next", Value::Text(cursor)));
    }
    frame(&map(end), &[], &mut body);
    HttpResponse::new(200, "application/vnd.workflow.v4-frames", body)
}

async fn get_event(state: &State, run: &str, event: &str) -> HttpResponse {
    let input = EventsGetInput {
        run_id: RunId(run.to_owned()),
        event_id: serde_json::from_value(serde_json::Value::String(event.to_owned())).unwrap(),
    };
    match state.store.events().get(input).await {
        Ok(result) => {
            let mut body = Vec::new();
            frame(&Value::serialized(&result.event).unwrap(), &[], &mut body);
            HttpResponse::new(200, "application/vnd.workflow.v4-frames", body)
        }
        Err(error) => refusal(&error),
    }
}

async fn get_run(state: &State, run: &str) -> HttpResponse {
    let input = RunsGetInput {
        run_id: RunId(run.to_owned()),
        ..Default::default()
    };
    match state.store.runs().get(input).await {
        Ok(run) => HttpResponse::cbor(&Value::serialized(&run).unwrap()),
        Err(error) => refusal(&error),
    }
}

/// The long poll of a run's status: held until the run ends or `waitMs`
/// passes.
async fn wait_run(state: &State, run: &str, request: &HttpRequest) -> HttpResponse {
    let wait = request
        .query
        .get("waitMs")
        .and_then(|ms| ms.parse().ok())
        .unwrap_or(0);
    let lazy = request.query.get("remoteRefBehavior").map(String::as_str) == Some("lazy");
    let input = workflow::worlds::RunsWaitForTerminalStatusInput {
        run_id: RunId(run.to_owned()),
        timeout: Duration::from_millis(wait),
        resolve_data: if lazy {
            workflow::worlds::ResolveData::None
        } else {
            workflow::worlds::ResolveData::All
        },
    };
    match state.store.runs().wait_for_terminal_status(input).await {
        Ok(run) => HttpResponse::cbor(&Value::serialized(&run).unwrap()),
        Err(error) => refusal(&error),
    }
}

async fn hook(state: &State, request: &HttpRequest) -> HttpResponse {
    let token = request.query.get("token").cloned().unwrap_or_default();
    match state
        .store
        .hooks()
        .get_by_token(HooksGetByTokenInput {
            token,
            ..Default::default()
        })
        .await
    {
        Ok(hook) => HttpResponse::cbor(&Value::serialized(&hook).unwrap()),
        Err(_) => HttpResponse::json(404, "{\"code\":\"not_found\"}".into()),
    }
}

/// A stream write: chunks, each after its 4-byte length, or the close.
fn write_stream(state: &State, run: &str, name: &str, request: &HttpRequest) -> HttpResponse {
    let mut streams = lock(&state.streams);
    let stream = streams
        .entry((run.to_owned(), name.to_owned()))
        .or_default();
    if request.header("x-stream-done") == Some("true") {
        stream.closed = true;
    } else {
        assert_eq!(request.header("x-stream-multi"), Some("true"));
        let mut body = request.body.as_slice();
        while body.len() >= 4 {
            let length = u32::from_be_bytes(body[..4].try_into().unwrap()) as usize;
            stream.chunks.push(body[4..4 + length].to_vec());
            body = &body[4 + length..];
        }
    }
    HttpResponse::json(200, "{}".into())
}

/// A page of a stream's chunks, after the index its cursor names: every
/// chunk written.
fn read_stream(state: &State, run: &str, name: &str, request: &HttpRequest) -> HttpResponse {
    let streams = lock(&state.streams);
    let stream = streams
        .get(&(run.to_owned(), name.to_owned()))
        .cloned()
        .unwrap_or_default();
    let from: usize = request
        .query
        .get("cursor")
        .and_then(|cursor| cursor.parse().ok())
        .unwrap_or(0);
    let data = stream.chunks[from.min(stream.chunks.len())..]
        .iter()
        .enumerate()
        .map(
            |(offset, chunk)| workflow_sdk_rs_core::protocol::client::StreamChunk {
                index: (from + offset) as u64,
                data: chunk.clone().into(),
            },
        )
        .collect();
    let page = workflow_sdk_rs_core::protocol::client::StreamChunksResponse {
        data,
        cursor: Some(stream.chunks.len().to_string()),
        has_more: false,
        done: stream.closed,
    };
    HttpResponse::cbor(&Value::serialized(&page).unwrap())
}

/// A stream's last index and whether it is closed.
fn stream_info(state: &State, run: &str, name: &str) -> HttpResponse {
    let streams = lock(&state.streams);
    let stream = streams
        .get(&(run.to_owned(), name.to_owned()))
        .cloned()
        .unwrap_or_default();
    let info = workflow_sdk_rs_core::protocol::client::StreamInfoResponse {
        tail_index: stream.chunks.len() as i64 - 1,
        done: stream.closed,
    };
    HttpResponse::cbor(&Value::serialized(&info).unwrap())
}

fn send(state: &State, topic: &str, request: &HttpRequest) -> HttpResponse {
    if request.header("authorization") != Some("Bearer oidc-1")
        && request.header("authorization") != Some("Bearer oidc-2")
    {
        state.problem(format!("a send to {topic} is not authorized"));
    }
    let message = ciborium::de::from_reader::<Value, _>(request.body.as_slice());
    let sent = message.is_ok_and(|message| {
        field(&message, "queueName").is_some_and(Value::is_text)
            && field(&message, "payload").is_some_and(Value::is_map)
    });
    if !sent {
        state.problem(format!("a send to {topic} does not decode"));
    }
    let id = state.enqueue(
        topic,
        request.body.clone(),
        request.header("vqs-idempotency-key").map(str::to_owned),
        request
            .header("vqs-experimental-concurrency-key")
            .map(str::to_owned),
        request
            .header("vqs-delay-seconds")
            .map(|delay| delay.parse().unwrap())
            .unwrap_or(0),
    );
    HttpResponse::json(201, format!("{{\"messageId\":\"{id}\"}}"))
}

/// Claims a structured push's message: its lease and body, as one part.
fn receive(state: &State, id: &str) -> HttpResponse {
    let queue = lock(&state.queue);
    let Some(message) = id.parse().ok().and_then(|id: u64| queue.messages.get(&id)) else {
        return HttpResponse::json(404, "{}".into());
    };
    lock(&state.stats).structured += 1;
    let boundary = "part";
    let mut body = format!(
        "--{boundary}\r\ncontent-type: application/x-workflow-cbor\r\nvqs-message-id: {id}\r\nvqs-receipt-handle: {}\r\nvqs-delivery-count: {}\r\nvqs-experimental-handoff-count: {}\r\n\r\n",
        message.lease.clone().unwrap_or_default(),
        message.delivery_count,
        message.handoff_count,
    )
    .into_bytes();
    body.extend_from_slice(&message.body);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    HttpResponse::new(200, &format!("multipart/mixed; boundary={boundary}"), body)
}

/// Acknowledges a leased message, refused while more messages of its key
/// are due than the acknowledgment says its run covered.
fn ack(state: &State, handle: &str, request: &HttpRequest) -> HttpResponse {
    let mut queue = lock(&state.queue);
    let Some(id) = leased(&queue, handle) else {
        return HttpResponse::json(404, "{}".into());
    };
    let now = Instant::now();
    let key = queue.messages[&id].key.clone();
    let coalesced: Vec<u64> = match &key {
        Some(key) => queue
            .messages
            .iter()
            .filter(|(other, message)| {
                **other != id && message.key.as_ref() == Some(key) && message.due <= now
            })
            .map(|(other, _)| *other)
            .collect(),
        None => Vec::new(),
    };
    let covered: usize = request
        .header("vqs-experimental-if-coalesced")
        .map(|count| count.parse().unwrap())
        .unwrap_or(0);
    if coalesced.len() > covered {
        lock(&state.stats).coalesced += 1;
        return HttpResponse::json(409, "{}".into())
            .header("vqs-error-code", "concurrency_coalesced_pending")
            .header("vqs-experimental-coalesced", &coalesced.len().to_string());
    }
    queue.messages.remove(&id);
    for other in coalesced {
        queue.messages.remove(&other);
    }
    HttpResponse::json(204, String::new())
}

/// Delivers a leased message again: after its visibility timeout, or at
/// once on a handoff.
fn visibility(state: &State, handle: &str, request: &HttpRequest) -> HttpResponse {
    let mut queue = lock(&state.queue);
    let Some(id) = leased(&queue, handle) else {
        return HttpResponse::json(404, "{}".into());
    };
    let body: serde_json::Value = serde_json::from_slice(&request.body).unwrap();
    let seconds = body["visibilityTimeoutSeconds"].as_u64().unwrap();
    lock(&state.stats).visibility += 1;
    let message = queue.messages.get_mut(&id).unwrap();
    message.lease = None;
    message.due = Instant::now() + Duration::from_millis(seconds * SCALE_MS);
    let mut response = HttpResponse::json(200, "{}".into());
    if request.header("vqs-experimental-handoff") == Some("1") {
        message.handoff_count += 1;
        response = response.header("vqs-experimental-handoff", "accepted");
    }
    response
}

fn leased(queue: &Vqs, handle: &str) -> Option<u64> {
    queue
        .messages
        .iter()
        .find(|(_, message)| message.lease.as_deref() == Some(handle))
        .map(|(id, _)| *id)
}

/// Reads an event frame back into the event and options the World wrote:
/// the meta's event fields, its data fields under their data names, and
/// the body as the payload field.
fn event_of(meta: Value, body: Vec<u8>) -> (CreateEventRequest, EventsCreateOptions) {
    let mut event = Vec::new();
    let mut data = Vec::new();
    let mut options = EventsCreateOptions::default();
    let mut event_type = None;
    for (key, value) in meta.into_map().unwrap() {
        let key = key.into_text().unwrap();
        let value = dates(value);
        match key.as_str() {
            "eventType" => {
                event_type = Some(
                    serde_json::from_value::<EventType>(value.as_text().unwrap().to_owned().into())
                        .unwrap(),
                );
                event.push((key, value));
            }
            "specVersion" | "correlationId" | "occurredAt" => event.push((key, value)),
            "maxSlot" => options.event_count = value.as_integer().map(|n| n.try_into().unwrap()),
            "inBand" => options.in_band = value.as_bool() == Some(true),
            "expectedSeqInBand" => {
                options.expected_seq_in_band = value.as_integer().map(|n| n.try_into().unwrap())
            }
            "resumeId" => options.resume_id = value.into_text().ok(),
            "resumePayloadDigest" => options.resume_payload_digest = value.into_text().ok(),
            "stepCreatedAt" => {
                options.step_created_at =
                    value.as_integer().map(|n| Timestamp(n.try_into().unwrap()))
            }
            "executorSpecVersion"
            | "remoteRefBehavior"
            | "eventsRemoteRefBehavior"
            | "skipPreload" => {}
            "hookToken" => data.push(("token".to_owned(), value)),
            "hookTokenRetentionUntil" => data.push(("tokenRetentionUntil".to_owned(), value)),
            "hookIsWebhook" => data.push(("isWebhook".to_owned(), value)),
            "hookIsSystem" => data.push(("isSystem".to_owned(), value)),
            "hookForce" => data.push(("force".to_owned(), value)),
            _ => data.push((key, value)),
        }
    }
    let field = match event_type.unwrap() {
        EventType::RunCreated
        | EventType::RunStarted
        | EventType::StepCreated
        | EventType::StepStarted => Some("input"),
        EventType::RunCompleted => Some("output"),
        EventType::RunFailed | EventType::StepFailed | EventType::StepRetrying => Some("error"),
        EventType::StepCompleted => Some("result"),
        EventType::HookCreated => Some("metadata"),
        EventType::HookReceived => Some("payload"),
        _ => None,
    };
    if let Some(field) = field
        && !body.is_empty()
    {
        data.push((field.to_owned(), Value::Bytes(body)));
    }
    if !data.is_empty() {
        event.push((
            "data".to_owned(),
            Value::Map(
                data.into_iter()
                    .map(|(key, value)| (Value::Text(key), value))
                    .collect(),
            ),
        ));
    }
    let event = Value::Map(
        event
            .into_iter()
            .map(|(key, value)| (Value::Text(key), value))
            .collect(),
    );
    match event.deserialized() {
        Ok(event) => (event, options),
        Err(error) => panic!("the frame of {event:?} is no event: {error}"),
    }
}

/// Converts CBOR tag 1 dates, in seconds, to Unix milliseconds.
fn dates(value: Value) -> Value {
    match value {
        Value::Tag(1, inner) => match *inner {
            Value::Integer(seconds) => {
                Value::Integer((i128::from(seconds) * 1000).try_into().unwrap())
            }
            Value::Float(seconds) => Value::Integer(((seconds * 1000.0).round() as i64).into()),
            other => other,
        },
        Value::Map(entries) => Value::Map(
            entries
                .into_iter()
                .map(|(key, value)| (key, dates(value)))
                .collect(),
        ),
        other => other,
    }
}

/// The status and code the workflow server answers a refusal with.
fn status_of(error: &WorldError) -> (u16, String) {
    let status = match error.sentinel.as_str() {
        "in_band_superseded" => return (412, "in-band-superseded".into()),
        "run_already_started" => return (409, "run-already-started".into()),
        "run_expired" => 410,
        "too_early" => 425,
        _ => match error.code {
            WorldErrorCode::NotFound => 404,
            WorldErrorCode::InvalidArgument => 400,
            WorldErrorCode::Conflict => 409,
            WorldErrorCode::TooEarly => 425,
            _ => 500,
        },
    };
    (status, error.sentinel.clone())
}

fn refusal(error: &WorldError) -> HttpResponse {
    let (status, code) = status_of(error);
    let body = serde_json::json!({"code": code, "message": error.message});
    let mut response = HttpResponse::json(status, body.to_string());
    if let Some(after) = error.retry_after {
        response = response.header("retry-after", &after.0.div_ceil(1000).to_string());
    }
    response
}

/// Reads a frame stream: each frame's CBOR meta and its body, both after
/// their 4-byte lengths.
fn frames(mut body: &[u8]) -> Vec<(Value, Vec<u8>)> {
    let mut frames = Vec::new();
    while !body.is_empty() {
        let length = u32::from_be_bytes(body[..4].try_into().unwrap()) as usize;
        let meta: Value = ciborium::de::from_reader(&body[4..4 + length]).unwrap();
        body = &body[4 + length..];
        let length = u32::from_be_bytes(body[..4].try_into().unwrap()) as usize;
        frames.push((meta, body[4..4 + length].to_vec()));
        body = &body[4 + length..];
    }
    frames
}

fn frame(meta: &Value, body: &[u8], out: &mut Vec<u8>) {
    let mut encoded = Vec::new();
    ciborium::ser::into_writer(meta, &mut encoded).unwrap();
    out.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
    out.extend_from_slice(&encoded);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(body);
}

fn map(entries: Vec<(&str, Value)>) -> Value {
    Value::Map(
        entries
            .into_iter()
            .map(|(key, value)| (Value::Text(key.into()), value))
            .collect(),
    )
}

/// Reads a field of a map.
fn field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    value
        .as_map()?
        .iter()
        .find(|(key, _)| key.as_text() == Some(name))
        .map(|(_, item)| item)
}

fn decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' if index + 2 < bytes.len() => {
                out.push(u8::from_str_radix(&text[index + 1..index + 3], 16).unwrap());
                index += 3;
            }
            b'+' => {
                out.push(b' ');
                index += 1;
            }
            byte => {
                out.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(out).unwrap()
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The region a run ID is tagged with, as Vercel's World tags it: the
/// region ID in the bits after the ULID's time, of a ULID whose top bit is
/// set.
fn region_of(run_id: &str) -> Option<&'static str> {
    const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let ulid = run_id.strip_prefix("wrun_")?;
    let mut value: u128 = 0;
    for byte in ulid.bytes() {
        let digit = ALPHABET.iter().position(|known| *known == byte)? as u128;
        value = (value << 5) | digit;
    }
    let bytes = value.to_be_bytes();
    if bytes[0] & 0x80 == 0 {
        return None;
    }
    match (bytes[6] & 0xfc) >> 2 {
        1 => Some("iad1"),
        9 => Some("cdg1"),
        _ => None,
    }
}
