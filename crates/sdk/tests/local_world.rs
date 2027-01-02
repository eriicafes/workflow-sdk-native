//! The Local World's settings, signals and lifecycle: where it delivers,
//! its flow route and URLs, its analytics toggle and recovery switch, the commit signal that wakes
//! `runs.waitForTerminalStatus` and the live feed of `events.subscribe`,
//! recovery on a run's own queue namespace, and `World::close`.

#![cfg(not(feature = "client"))]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use tokio::net::TcpListener;
use workflow::worlds::local::{self, Config, LocalWorld};
use workflow::worlds::{
    BoxFuture, EventsListInput, EventsSubscribeInput, Executor, QueueHandlerResult, QueueMeta,
    QueuePayload, ResolveData, RunsWaitForTerminalStatusInput, Runtime, Storage, Streamer,
    StreamsCreateWriteSessionInput, World,
};
use workflow::{Registry, StartOptions, workflow};
use workflow_sdk_rs_core::protocol::event::EventType;
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::status::Status;

/// Waits on the hook `token`.
#[workflow]
async fn held(token: String) -> Result<bool, workflow::Error> {
    workflow::create_hook_with::<bool>(workflow::HookOptions::new().token(token)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn waits_and_feeds_wake_on_the_worlds_writes() {
    let world = LocalWorld::open_temp(Registry::registered());
    let run = workflow::start_on(&world, held, "signal:1".to_owned())
        .await
        .unwrap();
    let id = RunId(run.run_id().to_owned());
    let mut feed = world
        .events()
        .subscribe(EventsSubscribeInput {
            run_id: id.clone(),
            after_slot: 0,
        })
        .await
        .unwrap()
        .unwrap();
    // The feed delivers the log in order, then waits for its next write.
    let mut slot = 0;
    let mut types = Vec::new();
    while !types.contains(&EventType::HookCreated) {
        let event = feed.next().await.unwrap().unwrap();
        slot += 1;
        assert_eq!(event.event_id.slot(), Some(slot));
        types.push(event.kind.event_type());
    }

    let waiter = {
        let world = world.clone();
        let id = id.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            let run = world
                .runs()
                .wait_for_terminal_status(RunsWaitForTerminalStatusInput {
                    run_id: id,
                    timeout: Duration::from_secs(120),
                    resolve_data: ResolveData::All,
                })
                .await
                .unwrap();
            (run, started.elapsed())
        })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    workflow::with_world(world.clone(), workflow::resume_hook("signal:1", &true))
        .await
        .unwrap();
    let (ended, waited) = waiter.await.unwrap();
    assert_eq!(ended.status, Status::Completed);
    assert!(ended.output.is_some());
    assert!(waited < Duration::from_secs(60), "{waited:?}");

    // The feed ends at the resume, which its own wake delivers.
    while let Ok(event) = feed.next().await.unwrap() {
        assert_ne!(event.kind.event_type(), EventType::HookReceived);
    }
    assert!(feed.next().await.is_none());
    World::close(&world).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_world_without_an_executor_posts_to_the_flow_route() {
    let dir = data_dir("flow-route");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let world = LocalWorld::open(Config {
        data_dir: Some(dir.clone()),
        base_url: Some(format!("http://{}/app/", listener.local_addr().unwrap())),
        public_url: Some("https://app.example.com/base/".into()),
        ..Config::default()
    })
    .unwrap();
    assert_eq!(world.public_url(), "https://app.example.com/base");
    let app = axum::Router::new().nest(
        "/app",
        local::handler(world.clone(), Registry::registered()),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let run = workflow::start_on(&world, held, "flow:1".to_owned())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while workflow::with_world(world.clone(), workflow::resume_hook("flow:1", &true))
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(run.return_value().await.unwrap());
    })
    .await
    .unwrap();
    World::close(&world).await.unwrap();

    let file = dir.join("queue-auth-key");
    assert_eq!(std::fs::read_to_string(&file).unwrap().trim().len(), 43);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&file).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_executor_is_used_before_a_base_url() {
    let executor = Idle::default();
    let world = LocalWorld::open(Config {
        data_dir: Some(data_dir("executor-first")),
        executor: Some(Arc::new(executor.clone())),
        base_url: Some("http://127.0.0.1:9".into()),
        ..Config::default()
    })
    .unwrap();
    workflow::start_on(&world, held, "executor:1".to_owned())
        .await
        .unwrap();
    for _ in 0..3000 {
        if !executor.queues().is_empty() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the executor got no delivery");
}

#[tokio::test(flavor = "multi_thread")]
async fn urls_that_are_not_absolute_are_refused() {
    let open = |base_url: Option<&str>, public_url: Option<&str>| {
        LocalWorld::open(Config {
            data_dir: Some(data_dir("bad-urls")),
            base_url: base_url.map(str::to_owned),
            public_url: public_url.map(str::to_owned),
            ..Config::default()
        })
    };
    assert!(open(Some("app.example.com"), None).is_err());
    assert!(open(None, Some("app.example.com")).is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_flow_route_serves_only_deliveries_with_the_queue_key() {
    let dir = data_dir("queue-key");
    let world = LocalWorld::open(Config {
        data_dir: Some(dir.clone()),
        ..Config::default()
    })
    .unwrap();
    let flow = local::flow(world.clone(), Done);
    let post = |key: &str| {
        let request = http::Request::post("/.well-known/workflow/v1/flow")
            .header("x-vqs-queue-name", "__wkf_workflow_held")
            .header("x-vqs-message-id", "msg_1")
            .header("x-workflow-auth", key)
            .body(bytes::Bytes::from_static(br#"{"runId":"wrun_1"}"#))
            .unwrap();
        flow.handle(request)
    };
    for key in ["", &"a".repeat(43)] {
        let response = post(key).await;
        assert_eq!(response.status(), 401, "{key:?}");
        assert_eq!(response.headers()["x-workflow-auth-refused"], "1");
        let body: serde_json::Value = serde_json::from_slice(response.body()).unwrap();
        assert_eq!(body["code"], "QUEUE_AUTH_REFUSED");
    }
    let file = dir.join("queue-auth-key");
    let key = std::fs::read_to_string(&file).unwrap();
    assert_eq!(post(key.trim()).await.status(), 200);

    // Another process of the app wrote its own key later.
    let newer = "b".repeat(43);
    std::fs::write(&file, &newer).unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(post(&newer).await.status(), 200);

    let health = http::Request::get("/.well-known/workflow/v1/flow?__health")
        .body(bytes::Bytes::new())
        .unwrap();
    assert_eq!(flow.handle(health).await.status(), 200);
    let get = http::Request::get("/.well-known/workflow/v1/flow")
        .body(bytes::Bytes::new())
        .unwrap();
    assert_eq!(flow.handle(get).await.status(), 405);
}

#[tokio::test(flavor = "multi_thread")]
async fn analytics_can_be_turned_off() {
    let dir = data_dir("analytics");
    let world = LocalWorld::open(Config {
        analytics: Some(false),
        executor: Some(Arc::new(Registry::registered())),
        data_dir: Some(dir.clone()),
        ..Config::default()
    })
    .unwrap();
    assert!(!world.features().analytics);
    assert!(world.analytics().is_none());
    assert!(world.capabilities().max_concurrency);
    assert!(!world.capabilities().batch_outcome_barrier);
    World::close(&world).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn recovery_can_be_skipped_and_uses_the_runs_queue_namespace() {
    let dir = data_dir("recovery");
    let world = LocalWorld::open(Config {
        data_dir: Some(dir.clone()),
        executor: Some(Arc::new(Idle::default())),
        ..Config::default()
    })
    .unwrap();
    let run = workflow::with_world(world.clone(), async {
        workflow::start_with(
            held,
            "recovery:1".to_owned(),
            StartOptions::new().namespace("tenant-a"),
        )
        .await
    })
    .await
    .unwrap();
    // Its delivery never ends, so it is dropped rather than closed.
    drop(world);

    let skipped = Idle::default();
    let world = LocalWorld::open(Config {
        recover_active_runs: Some(false),
        executor: Some(Arc::new(skipped.clone())),
        data_dir: Some(dir.clone()),
        ..Config::default()
    })
    .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(skipped.queues().len(), 0);
    drop(world);

    let recovered = Idle::default();
    let world = LocalWorld::open(Config {
        data_dir: Some(dir.clone()),
        executor: Some(Arc::new(recovered.clone())),
        ..Config::default()
    })
    .unwrap();
    for _ in 0..3000 {
        if !recovered.queues().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let queues = recovered.queues();
    assert!(!queues.is_empty());
    assert!(
        queues[0].starts_with("__tenant-a_wkf_workflow_"),
        "{queues:?} for {}",
        run.run_id()
    );
    drop(world);
}

#[tokio::test(flavor = "multi_thread")]
async fn close_waits_for_running_deliveries_and_refuses_later_messages() {
    let world = LocalWorld::open_temp(Registry::registered());
    let run = workflow::start_on(&world, held, "close:1".to_owned())
        .await
        .unwrap();
    let id = RunId(run.run_id().to_owned());
    // Once the hook exists the run has nothing in flight.
    loop {
        let input = EventsListInput {
            run_id: id.clone(),
            ..Default::default()
        };
        let events = world.events().list(input).await.unwrap().data;
        if events
            .iter()
            .any(|event| event.kind.event_type() == EventType::HookCreated)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    World::close(&world).await.unwrap();
    let Err(error) = workflow::start_on(&world, held, "close:2".to_owned()).await else {
        panic!("a closed World queues nothing");
    };
    assert!(error.to_string().contains("closed"), "{error}");
}

#[tokio::test]
async fn a_temporary_worlds_directory_lasts_while_it_is_used() {
    let world = LocalWorld::open_temp(Registry::registered());
    let dir = world.data_dir().to_owned();
    let session = world
        .streams()
        .create_write_session(StreamsCreateWriteSessionInput {
            run_id: RunId("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX".into()),
            name: "out".into(),
            writer_id: "wrtr_1".into(),
        });
    let mut session = session.await.unwrap().unwrap();
    drop(world);
    assert!(dir.exists());
    session.write(vec![b"a".to_vec().into()]).await.unwrap();
    drop(session);
    assert!(!dir.exists());
}

fn data_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "workflow-sdk-rs-local-world-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// Records the queues of the deliveries it is handed and never ends them.
#[derive(Clone, Default)]
struct Idle {
    queues: Arc<std::sync::Mutex<Vec<String>>>,
}

impl Idle {
    fn queues(&self) -> Vec<String> {
        self.queues.lock().unwrap().clone()
    }
}

impl Executor for Idle {
    fn execute<'a>(
        &'a self,
        _: &'a Runtime,
        _: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, workflow::Error>> {
        self.queues.lock().unwrap().push(meta.queue_name);
        Box::pin(std::future::pending())
    }
}

/// Acknowledges every delivery.
struct Done;

impl Executor for Done {
    fn execute<'a>(
        &'a self,
        _: &'a Runtime,
        _: QueuePayload,
        _: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, workflow::Error>> {
        Box::pin(std::future::ready(Ok(QueueHandlerResult::default())))
    }
}

#[test]
fn an_empty_registry_is_refused() {
    let opened = LocalWorld::open(Config {
        data_dir: Some(data_dir("empty-registry")),
        executor: Some(Arc::new(Registry::new())),
        ..Config::default()
    });
    let error = opened.err().unwrap();
    assert!(error.to_string().contains("no workflows or steps"));
}

#[tokio::test]
#[should_panic(expected = "no workflows or steps are registered")]
async fn a_flow_route_refuses_an_empty_registry() {
    local::flow(
        LocalWorld::open_temp(Registry::registered()),
        Registry::new(),
    );
}
