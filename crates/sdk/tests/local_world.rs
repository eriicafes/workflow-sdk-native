//! The Local World's settings, signals and lifecycle: its base URL,
//! analytics toggle and recovery switch, the commit signal that wakes
//! `runs.waitForTerminalStatus` and the live feed of `events.subscribe`,
//! recovery on a run's own queue namespace, and `World::close`.

#![cfg(not(feature = "client"))]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use workflow::worlds::local::{Config, LocalWorld};
use workflow::worlds::{
    BoxFuture, EventsListInput, EventsSubscribeInput, Executor, QueueHandlerResult, QueueMeta,
    QueuePayload, ResolveData, RunsWaitForTerminalStatusInput, Runtime, Storage, World,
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
                    timeout: Duration::from_secs(30),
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
    assert!(waited < Duration::from_secs(10), "{waited:?}");

    // The resume and the run's end reach the feed.
    loop {
        let event = feed.next().await.unwrap().unwrap();
        slot += 1;
        assert_eq!(event.event_id.slot(), Some(slot));
        if event.kind.event_type() == EventType::RunCompleted {
            break;
        }
    }
    World::close(&world).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn the_base_url_is_configured_else_read_from_the_environment() {
    let dir = data_dir("base-url");
    let config = Config {
        base_url: Some("https://app.example.com/base/".into()),
        ..Config::new(&dir)
    };
    let world = LocalWorld::open_with(config, Registry::new()).unwrap();
    assert_eq!(world.base_url(), "https://app.example.com/base");
    World::close(&world).await.unwrap();

    let bad = Config {
        base_url: Some("app.example.com".into()),
        ..Config::new(&dir)
    };
    assert!(LocalWorld::open_with(bad, Registry::new()).is_err());

    // Without one, the variable is read when the URL is asked for.
    let world = LocalWorld::open_with(Config::new(&dir), Registry::new()).unwrap();
    // SAFETY: no other test of this binary reads or writes the variable.
    unsafe { std::env::set_var("WORKFLOW_LOCAL_BASE_URL", "http://localhost:4100/") };
    assert_eq!(world.base_url(), "http://localhost:4100");
    unsafe { std::env::remove_var("WORKFLOW_LOCAL_BASE_URL") };
    assert!(world.base_url().starts_with("http://localhost:"));
    World::close(&world).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn analytics_can_be_turned_off() {
    let dir = data_dir("analytics");
    let world = LocalWorld::open_with(
        Config {
            analytics: false,
            ..Config::new(&dir)
        },
        Registry::new(),
    )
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
    let world = LocalWorld::open(&dir, Idle::default()).unwrap();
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
    let world = LocalWorld::open_with(
        Config {
            recover_active_runs: false,
            ..Config::new(&dir)
        },
        skipped.clone(),
    )
    .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(skipped.queues().len(), 0);
    drop(world);

    let recovered = Idle::default();
    let world = LocalWorld::open(&dir, recovered.clone()).unwrap();
    for _ in 0..100 {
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
