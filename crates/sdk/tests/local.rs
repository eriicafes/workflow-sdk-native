//! Workflows run on the Local World and survive reopening its data
//! directory.

#![cfg(not(feature = "client"))]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use workflow::worlds::local::{Config, LocalWorld};
use workflow::worlds::{
    BoxFuture, Executor, QueueHandlerResult, QueueMeta, QueuePayload, Runtime,
    SPEC_VERSION_MAX_SUPPORTED, SPEC_VERSION_MIN_SUPPORTED,
};
use workflow::{Registry, StartOptions, WorkflowRunStatus, step, workflow};

#[step]
async fn shout(text: String) -> String {
    text.to_uppercase()
}

#[workflow]
async fn greet(name: String) -> String {
    let loud = shout(format!("hello {name}")).await;
    workflow::sleep(Duration::from_millis(50)).await;
    format!("{loud}!")
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_are_stored_in_the_data_directory() {
    let dir = data_dir("stored");
    let world = LocalWorld::open(Config {
        data_dir: Some(dir.clone()),
        executor: Some(Arc::new(Registry::registered())),
        ..Config::default()
    })
    .unwrap();
    let run = workflow::start_on(&world, greet, "ada".to_owned())
        .await
        .unwrap();
    assert_eq!(run.return_value().await.unwrap(), "HELLO ADA!");
    workflow::worlds::World::close(&world).await.unwrap();
    drop(world);

    let reopened = LocalWorld::open(Config {
        data_dir: Some(dir.clone()),
        executor: Some(Arc::new(Registry::registered())),
        ..Config::default()
    })
    .unwrap();
    let run = workflow::with_world(reopened.clone(), async {
        workflow::get_run::<String>(run.run_id())
    })
    .await
    .unwrap();
    assert_eq!(run.status().await.unwrap(), WorkflowRunStatus::Completed);
    assert_eq!(run.return_value().await.unwrap(), "HELLO ADA!");

    let db = rusqlite::Connection::open(dir.join("world.db")).unwrap();
    let (status, doc): (String, String) = db
        .query_row(
            "SELECT status, doc FROM runs WHERE run_id = ?",
            [run.run_id()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(status, "completed");
    assert!(
        doc.contains(r#""createdAt":{"__type":"Date","value":""#),
        "{doc}"
    );
    let steps: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM steps WHERE run_id = ?",
            [run.run_id()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(steps, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_started_on_the_latest_deployment_start_on_the_current_one() {
    use workflow::worlds::{Queue, RunsGetInput, Storage};
    use workflow::{DeploymentId, StartOptions};
    use workflow_sdk_rs_core::protocol::ids::RunId;

    let dir = data_dir("latest");
    let world = LocalWorld::open(Config {
        data_dir: Some(dir.clone()),
        executor: Some(Arc::new(Registry::registered())),
        ..Config::default()
    })
    .unwrap();
    let run = workflow::with_world(world.clone(), async {
        workflow::start_with(
            greet,
            "di".to_owned(),
            StartOptions::new().deployment_id(DeploymentId::Latest),
        )
        .await
    })
    .await
    .unwrap();
    assert_eq!(run.return_value().await.unwrap(), "HELLO DI!");
    let stored = world
        .runs()
        .get(RunsGetInput {
            run_id: RunId(run.run_id().to_owned()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(stored.deployment_id, world.get_deployment_id());
    workflow::worlds::World::close(&world).await.unwrap();
}

/// A run whose creation failed while its message was queued is created from
/// the message.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_is_created_from_its_first_message() {
    use workflow::worlds::{Queue, QueueInput, RunsGetInput, Storage};
    use workflow_sdk_rs_core::protocol::ids::RunId;
    use workflow_sdk_rs_core::protocol::queue::{QueueOptions, RunInput, WorkflowInvokePayload};

    let dir = data_dir("resilient");
    let world = LocalWorld::open(Config {
        data_dir: Some(dir.clone()),
        executor: Some(Arc::new(Registry::registered())),
        ..Config::default()
    })
    .unwrap();
    let started = workflow::start_on(&world, greet, "eve".to_owned())
        .await
        .unwrap();
    let run_id = RunId(started.run_id().to_owned());
    let input = RunsGetInput {
        run_id: run_id.clone(),
        ..Default::default()
    };
    let run = world.runs().get(input).await.unwrap();

    // The same start of a run the World doesn't have.
    let run_id = RunId(format!("{}0000", &run_id.0[..run_id.0.len() - 4]));
    let message = WorkflowInvokePayload {
        run_id: run_id.clone(),
        run_input: Some(RunInput {
            input: run.input.unwrap(),
            deployment_id: world.get_deployment_id(),
            workflow_name: run.workflow_name.clone(),
            spec_version: run.spec_version,
            ..RunInput::default()
        }),
        ..WorkflowInvokePayload::default()
    };
    let queued = QueueInput {
        queue_name: format!("__wkf_workflow_{}", run.workflow_name),
        message: QueuePayload::Invoke(Box::new(message)),
        opts: QueueOptions::default(),
    };
    world.queue(queued).await.unwrap();
    let created = workflow::with_world(world.clone(), async {
        workflow::get_run::<String>(&run_id.0)
    })
    .await
    .unwrap();
    let output = async {
        loop {
            match created.return_value().await {
                Ok(output) => break output,
                Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    };
    let output = tokio::time::timeout(Duration::from_secs(30), output).await;
    assert_eq!(output.unwrap(), "HELLO EVE!");
    workflow::worlds::World::close(&world).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn start_options_are_set_on_the_created_run() {
    use workflow::worlds::{HooksGetByTokenInput, RunsGetInput, Storage};
    use workflow::{RunRetention, StartHookOptions, StartOptions};
    use workflow_sdk_rs_core::protocol::ids::RunId;

    let dir = data_dir("options");
    let world = LocalWorld::open(Config {
        data_dir: Some(dir.clone()),
        executor: Some(Arc::new(Idle)),
        ..Config::default()
    })
    .unwrap();
    let source = "wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let run = workflow::with_world(world.clone(), async {
        workflow::start_with(
            greet,
            "ed".to_owned(),
            StartOptions::new()
                .attributes([("customer", "c_1")])
                .retention(RunRetention::None)
                .hook(StartHookOptions::new("approval:ed").metadata(&"note"))
                .replayed_from_run_id(source)
                .compress_arguments(false),
        )
        .await
    })
    .await
    .unwrap();
    let stored = world
        .runs()
        .get(RunsGetInput {
            run_id: RunId(run.run_id().to_owned()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        stored.attributes.get("customer").map(String::as_str),
        Some("c_1")
    );
    assert_eq!(
        stored.attributes.get("$retention").map(String::as_str),
        Some("0")
    );
    let replayed = stored.execution_context.get("replayedFromRunId");
    assert_eq!(
        replayed,
        Some(&workflow_sdk_rs_core::protocol::event::JsonValue::String(
            source.into()
        ))
    );
    use workflow_sdk_rs_core::protocol::event::JsonValue;
    assert_eq!(
        stored.execution_context.get("workflowCoreVersion"),
        Some(&JsonValue::String(
            workflow_sdk_rs_core::protocol::WORKFLOW_CORE_VERSION.into()
        ))
    );
    assert!(matches!(
        stored.execution_context.get("traceCarrier"),
        Some(JsonValue::Object(_))
    ));
    let hook = world
        .hooks()
        .get_by_token(HooksGetByTokenInput {
            token: "approval:ed".into(),
            ..HooksGetByTokenInput::default()
        })
        .await
        .unwrap();
    assert_eq!(hook.run_id.0, run.run_id());
    let missing = world
        .hooks()
        .get_by_token(HooksGetByTokenInput {
            token: "approval:nobody".into(),
            ..HooksGetByTokenInput::default()
        })
        .await
        .expect_err("no hook holds the token");
    assert_eq!(missing.sentinel, "hook_not_found");

    // Another run cannot claim the token.
    let options = StartOptions::new().region("ignored").hook("approval:ed");
    let taken = workflow::with_world(world.clone(), async {
        workflow::start_with(greet, "fi".to_owned(), options).await
    })
    .await;
    let taken = taken.err().expect("the token is taken").to_string();
    assert!(taken.contains(run.run_id()), "{taken}");

    // A run takes the spec version it names, which gates its options.
    let stamped = workflow::with_world(world.clone(), async {
        workflow::start_with(
            greet,
            "gu".to_owned(),
            StartOptions::new()
                .spec_version(9)
                .attributes([("customer", "c_2")]),
        )
        .await
    })
    .await
    .unwrap();
    let stored = world
        .runs()
        .get(RunsGetInput {
            run_id: RunId(stamped.run_id().to_owned()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(stored.spec_version, 9);

    let reserved = workflow::with_world(world.clone(), async {
        workflow::start_with(
            greet,
            "x".to_owned(),
            StartOptions::new().attributes([("$own", "x")]),
        )
        .await
    })
    .await;
    assert_eq!(
        reserved
            .err()
            .map(|error| error.name().to_owned())
            .as_deref(),
        Some("AttributeValidationError")
    );

    for invalid in [
        workflow::with_world(world.clone(), async {
            workflow::start_with(greet, "x".to_owned(), StartOptions::new().hook("")).await
        })
        .await,
        workflow::with_world(world.clone(), async {
            workflow::start_with(
                greet,
                "x".to_owned(),
                StartOptions::new().replayed_from_run_id("run_1"),
            )
            .await
        })
        .await,
        workflow::with_world(world.clone(), async {
            workflow::start_with(greet, "x".to_owned(), StartOptions::new().spec_version(8)).await
        })
        .await,
        workflow::with_world(world.clone(), async {
            workflow::start_with(greet, "x".to_owned(), StartOptions::new().spec_version(12)).await
        })
        .await,
    ] {
        let error = invalid.err().expect("refused");
        assert!(
            error.to_string().contains("invalid start options"),
            "{error}"
        );
    }
    // Its delivery never ends, so it is dropped rather than closed.
    drop(world);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_rpc_and_webhook_handlers_answer_on_http_types() {
    use bytes::Bytes;
    use ciborium::value::Value;
    use futures_util::StreamExt;

    let dir = data_dir("handlers");
    let world = LocalWorld::open(Config {
        data_dir: Some(dir.clone()),
        executor: Some(Arc::new(Registry::registered())),
        ..Config::default()
    })
    .unwrap();
    let rpc = workflow::rpc::Server::new(world.clone());
    let request = http::Request::post("/v1/workflow/rpc/world.getDeploymentId")
        .header("content-type", "application/cbor")
        .body(Bytes::new())
        .unwrap();
    let mut response = rpc.handle(request).await;
    assert_eq!(response.status(), 200);
    let body = response.body_mut().next().await.unwrap().unwrap();
    let answer: Value = ciborium::from_reader(body.as_ref()).unwrap();
    let output = match answer {
        Value::Map(entries) => entries
            .into_iter()
            .find(|(key, _)| key == &Value::Text("output".into()))
            .map(|(_, value)| value),
        _ => None,
    };
    let deployment = workflow::worlds::Queue::get_deployment_id(&world);
    assert_eq!(output, Some(Value::Text(deployment)));
    let get = http::Request::get("/v1/workflow/rpc/runs.get")
        .body(Bytes::new())
        .unwrap();
    assert_eq!(rpc.handle(get).await.status(), 405);
    let json = http::Request::post("/v1/workflow/rpc/runs.get")
        .header("content-type", "application/json")
        .body(Bytes::from_static(b"{}"))
        .unwrap();
    assert_eq!(rpc.handle(json).await.status(), 415);
    let elsewhere = http::Request::post("/v1/workflow/runs.get")
        .body(Bytes::new())
        .unwrap();
    assert_eq!(rpc.handle(elsewhere).await.status(), 404);

    let webhook = workflow::worlds::local::webhook(world.clone());
    let request = http::Request::post("/app/.well-known/workflow/v1/webhook/tok%5Fmissing")
        .body(Bytes::from_static(b"hello"))
        .unwrap();
    assert_eq!(webhook.handle(request).await.status(), 404);
    let request = http::Request::post("/somewhere/else")
        .body(Bytes::new())
        .unwrap();
    assert_eq!(webhook.handle(request).await.status(), 404);
    workflow::worlds::World::close(&world).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_of_every_supported_version_run_and_recover() {
    for version in SPEC_VERSION_MIN_SUPPORTED..=SPEC_VERSION_MAX_SUPPORTED {
        let dir = data_dir(&format!("recovered-{version}"));
        let open = |executor: Arc<dyn Executor>| {
            LocalWorld::open(Config {
                data_dir: Some(dir.clone()),
                executor: Some(executor),
                ..Config::default()
            })
            .unwrap()
        };
        let start = |name: &'static str| {
            let options = StartOptions::new().spec_version(version);
            workflow::start_with(greet, name.to_owned(), options)
        };
        let world = open(Arc::new(Idle));
        let left = workflow::with_world(world.clone(), async { start("bo").await })
            .await
            .unwrap();
        // Its delivery never ends, so it is dropped rather than closed.
        drop(world);

        let world = open(Arc::new(Registry::registered()));
        workflow::with_world(world.clone(), async {
            let recovered = workflow::get_run::<String>(left.run_id()).unwrap();
            let run = start("ada").await.unwrap();
            for (run, want) in [
                (recovered.return_value(), "HELLO BO!"),
                (run.return_value(), "HELLO ADA!"),
            ] {
                let value = tokio::time::timeout(Duration::from_secs(20), run).await;
                assert_eq!(value.expect("the run ends").unwrap(), want, "{version}");
            }
        })
        .await;
        workflow::worlds::World::close(&world).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn client_calls_read_the_data_directory() {
    use workflow::worlds::{
        RunsListInput, Storage, Streamer, StreamsGetChunksInput, StreamsWriteMultiInput, World,
    };
    use workflow_sdk_rs_core::protocol::ids::RunId;

    let dir = data_dir("client");
    let world = LocalWorld::open(Config {
        data_dir: Some(dir.clone()),
        executor: Some(Arc::new(Registry::registered())),
        ..Config::default()
    })
    .unwrap();
    let run = workflow::start_on(&world, greet, "cy".to_owned())
        .await
        .unwrap();
    run.return_value().await.unwrap();
    let page = world.runs().list(RunsListInput::default()).await.unwrap();
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].run_id.as_str(), run.run_id());
    assert!(world.features().analytics);

    // A read that waits sees a chunk written while it waits.
    let read = StreamsGetChunksInput {
        run_id: RunId(run.run_id().to_owned()),
        name: "out".into(),
        wait: Some(workflow_sdk_rs_core::protocol::time::Millis(30_000)),
        ..Default::default()
    };
    let waiting = tokio::spawn({
        let world = world.clone();
        async move { world.streams().get_chunks(read).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    world
        .streams()
        .write_multi(StreamsWriteMultiInput {
            run_id: RunId(run.run_id().to_owned()),
            name: "out".into(),
            chunks: vec![b"hi".to_vec().into()],
        })
        .await
        .unwrap();
    let page = waiting.await.unwrap().unwrap();
    assert_eq!(page.data.len(), 1);
    assert_eq!(page.data[0].data.as_bytes(), b"hi");
    workflow::worlds::World::close(&world).await.unwrap();
}

#[step]
async fn enter(name: String, token: u64) -> String {
    tokio::time::sleep(Duration::from_millis(30)).await;
    format!("{name}:{token}")
}

#[workflow]
async fn exclusive(name: String) -> Result<(String, bool, bool), workflow::Error> {
    let slot = workflow::lock("exclusive", workflow::LockOptions::new()).await?;
    let entered = enter(name, slot.fencing_token()).await;
    let release = slot.release().await;
    Ok((entered, release.released, release.lease_expired))
}

#[workflow]
async fn relock() -> Result<Vec<u64>, workflow::Error> {
    let options = workflow::LockOptions::default;
    let first = {
        let slot = workflow::lock("relock", options()).await?;
        enter("first".to_owned(), slot.fencing_token()).await;
        slot.fencing_token()
    };
    let second = workflow::with_lock("relock", options(), async |slot| {
        enter("second".to_owned(), slot.fencing_token()).await;
        Ok::<_, workflow::Error>(slot.fencing_token())
    })
    .await?;
    let third = workflow::lock("relock", options()).await?;
    Ok(vec![first, second, third.fencing_token()])
}

#[workflow]
async fn too_many() -> Result<(), workflow::Error> {
    let options = workflow::LockOptions::new().concurrency(0);
    workflow::lock("too-many", options).await.map(|_| ())
}

#[workflow]
async fn limited(calls: u32) -> Result<u32, workflow::Error> {
    let mut passed = 0;
    for _ in 0..calls {
        // Shorter than the period, so the second call is refused, and long
        // enough that a busy machine reaches the World within the first.
        let options = workflow::RateLimitOptions::new("limited", 1, Duration::from_secs(60))
            .max_wait(Duration::from_secs(30));
        match workflow::rate_limit(options).await {
            Ok(()) => passed += 1,
            Err(error) if workflow::RateLimitMaxWaitError::is(&error) => break,
            Err(error) => return Err(error),
        }
    }
    Ok(passed)
}

#[tokio::test(flavor = "multi_thread")]
async fn locks_hand_their_slot_to_one_run_at_a_time() {
    let world = LocalWorld::open(Config {
        data_dir: Some(data_dir("locks")),
        executor: Some(Arc::new(Registry::registered())),
        ..Config::default()
    })
    .unwrap();
    let (a, b) = workflow::future::join(
        async {
            workflow::start_on(&world, exclusive, "a".to_owned())
                .await
                .unwrap()
                .return_value()
                .await
        },
        async {
            workflow::start_on(&world, exclusive, "b".to_owned())
                .await
                .unwrap()
                .return_value()
                .await
        },
    )
    .await;
    let (a, b) = (a.unwrap(), b.unwrap());
    assert!(a.1 && !a.2 && b.1 && !b.2, "{a:?} {b:?}");
    let token = |entered: &str| entered.split(':').nth(1).unwrap().parse::<u64>().unwrap();
    assert_ne!(token(&a.0), token(&b.0));
    let error = workflow::start_on(&world, too_many, ())
        .await
        .unwrap()
        .return_value()
        .await
        .unwrap_err();
    assert!(error.message().contains("concurrency"), "{error:?}");
    workflow::worlds::World::close(&world).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn dropped_and_scoped_slots_are_released() {
    let world = LocalWorld::open(Config {
        data_dir: Some(data_dir("relock")),
        executor: Some(Arc::new(Registry::registered())),
        ..Config::default()
    })
    .unwrap();
    let run = workflow::start_on(&world, relock, ()).await.unwrap();
    let tokens = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("each slot is released before the next lock call")
        .unwrap();
    assert!(
        tokens.windows(2).all(|pair| pair[0] < pair[1]),
        "{tokens:?}"
    );
    workflow::worlds::World::close(&world).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_older_than_locks_are_refused_them() {
    let config = workflow::worlds::local::Config {
        data_dir: Some(data_dir("old-spec")),
        ..workflow::worlds::local::Config::default()
    };
    let world = LocalWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .unwrap();
    let run = workflow::with_world(world.clone(), async {
        let options = StartOptions::new().spec_version(10);
        workflow::start_with(exclusive, "a".to_owned(), options).await
    })
    .await
    .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("the run fails")
        .unwrap_err();
    assert!(
        error
            .message()
            .contains("experimental_lock() needs a run at spec version 11"),
        "{error:?}"
    );
    workflow::worlds::World::close(&world).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn rate_limits_refuse_calls_past_their_longest_wait() {
    let world = LocalWorld::open(Config {
        data_dir: Some(data_dir("rates")),
        executor: Some(Arc::new(Registry::registered())),
        ..Config::default()
    })
    .unwrap();
    let run = workflow::start_on(&world, limited, 3).await.unwrap();
    assert_eq!(run.return_value().await.unwrap(), 1);
    workflow::worlds::World::close(&world).await.unwrap();
}

/// Runs until the test resumes its hook.
#[workflow]
async fn greet_once_told() -> Result<String, workflow::Error> {
    let hook = workflow::create_hook_with::<String>(
        workflow::HookOptions::new().token("optional:name".to_owned()),
    );
    Ok(format!("hello {}", hook.await?))
}

#[tokio::test(flavor = "multi_thread")]
async fn optional_world_members_are_served() {
    use futures_util::StreamExt;
    use workflow::worlds::{
        EventsSubscribeInput, ResolveData, RunsCancelManyInput, RunsGetManyInput,
        RunsWaitForTerminalStatusInput, Storage, World, WorldErrorCode,
    };
    use workflow_sdk_rs_core::protocol::ids::RunId;
    use workflow_sdk_rs_core::protocol::status::Status;

    let world = LocalWorld::open_temp(Registry::registered());
    let run = workflow::start_on(&world, greet_once_told, ())
        .await
        .unwrap();
    let id = RunId(run.run_id().to_owned());

    // A wait that times out returns the run as it is.
    let wait = |timeout| RunsWaitForTerminalStatusInput {
        run_id: id.clone(),
        timeout,
        resolve_data: ResolveData::None,
    };
    let going = world
        .runs()
        .wait_for_terminal_status(wait(Duration::ZERO))
        .await
        .unwrap();
    assert!(!going.status.is_terminal());
    // The hook exists once the run's first delivery creates it.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while let Err(error) = workflow::with_world(
        world.clone(),
        workflow::resume_hook("optional:name", &"ada".to_owned()),
    )
    .await
    {
        assert!(std::time::Instant::now() < deadline, "{error:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ended = world
        .runs()
        .wait_for_terminal_status(wait(Duration::from_secs(30)))
        .await
        .unwrap();
    assert_eq!(ended.status, Status::Completed);
    assert_eq!(ended.output, None);

    let runs = world
        .runs()
        .get_many(RunsGetManyInput {
            run_ids: vec![RunId("wrun_missing".into()), id.clone()],
            resolve_data: ResolveData::All,
        })
        .await
        .unwrap();
    assert!(world.features().get_many);
    assert_eq!(runs.len(), 2);
    assert!(runs[0].is_none());
    assert!(runs[1].as_ref().unwrap().output.is_some());

    let error = world
        .runs()
        .cancel_many(RunsCancelManyInput {
            run_ids: vec![id.clone()],
            cancel_reason: None,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, WorldErrorCode::Unimplemented);
    // The live feed replays the log after the slot, then follows it.
    let mut feed = world
        .events()
        .subscribe(EventsSubscribeInput {
            run_id: id,
            after_slot: 1,
        })
        .await
        .unwrap()
        .expect("the Local World has a live feed");
    let second = feed.next().await.unwrap().unwrap();
    assert_eq!(second.event_id.slot(), Some(2));
    assert!(world.public_url().starts_with("http"));
    World::start(&world).await.unwrap();
}

fn data_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "workflow-sdk-rs-local-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

/// Executes no delivery, leaving the World's messages queued.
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

#[tokio::test(flavor = "multi_thread")]
async fn health_checks_are_answered_through_the_queue() {
    let world = LocalWorld::open_temp(Registry::registered());
    let result = workflow::health_check(
        &world,
        workflow::HealthCheckOptions {
            timeout: Some(Duration::from_secs(60)),
            ..Default::default()
        },
    )
    .await;
    assert!(result.healthy, "{result:?}");
    assert_eq!(result.error, None);
    assert_eq!(result.format, Some(workflow::HealthCheckFormat::Json));
    assert_eq!(
        result.spec_version,
        Some(workflow::worlds::World::spec_version(&world))
    );
    assert!(result.latency_ms.is_some());

    let refused = workflow::health_check(
        &world,
        workflow::HealthCheckOptions {
            namespace: Some("Not-A-Namespace".to_owned()),
            ..Default::default()
        },
    )
    .await;
    assert!(!refused.healthy);
    assert!(refused.error.unwrap().contains("invalid queue namespace"));
}

/// Each task's free functions use the World it is scoped to, the innermost
/// one, and a spawned task inherits none.
#[tokio::test(flavor = "multi_thread")]
async fn with_world_scopes_the_free_functions() {
    use workflow::worlds::{RunsGetInput, Storage};
    use workflow_sdk_rs_core::protocol::ids::RunId;

    let outer = LocalWorld::open_temp(Registry::registered());
    let inner = LocalWorld::open_temp(Registry::registered());
    let started = |world: &LocalWorld, id: &str| {
        let input = RunsGetInput {
            run_id: RunId(id.to_owned()),
            ..Default::default()
        };
        let world = world.clone();
        async move { world.runs().get(input).await.is_ok() }
    };
    workflow::with_world(outer.clone(), async {
        let run = workflow::with_world(inner.clone(), async {
            greet.start("in".to_owned()).await.unwrap()
        })
        .await;
        run.return_value().await.unwrap();
        assert!(started(&inner, run.run_id()).await);
        assert!(!started(&outer, run.run_id()).await);

        let run = greet.start("out".to_owned()).await.unwrap();
        run.return_value().await.unwrap();
        assert!(started(&outer, run.run_id()).await);

        let spawned = tokio::spawn(async { workflow::get_run::<String>("wrun_1").is_err() });
        assert!(spawned.await.unwrap());
    })
    .await;
}
