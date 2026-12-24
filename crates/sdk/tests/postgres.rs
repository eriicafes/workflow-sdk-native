//! Workflows run on the Postgres World, delivered by Graphile Worker. They
//! run on the database `DATABASE_URL` names, each test in schemas of its
//! own, and are skipped when it names none.

#![cfg(all(feature = "postgres", not(feature = "client")))]

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sqlx::Row;
use workflow::worlds::postgres::{Config, PostgresWorld};
use workflow::worlds::{
    BoxFuture, Executor, QueueHandlerResult, QueueInput, QueueMeta, QueueOptions, QueuePayload,
    Runtime, World,
};
use workflow::{Client, Registry, RunStatus, step, workflow};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::queue::WorkflowInvokePayload;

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

static FLAKY_CALLS: AtomicU32 = AtomicU32::new(0);

/// Fails its first attempt.
#[step]
async fn flaky(name: String) -> Result<String, workflow::Error> {
    let attempt = workflow::step::metadata().map_or(1, |metadata| metadata.attempt);
    FLAKY_CALLS.fetch_add(1, Ordering::Relaxed);
    if attempt < 2 {
        return Err(workflow::retry_after(
            workflow::Error::new("not yet"),
            Duration::from_millis(100),
        ));
    }
    Ok(format!("{name} on attempt {attempt}"))
}

#[workflow]
async fn retried(name: String) -> Result<String, workflow::Error> {
    flaky(name).await
}

#[step]
async fn enter(name: String, token: u64) -> String {
    tokio::time::sleep(Duration::from_millis(30)).await;
    format!("{name}:{token}")
}

#[workflow]
async fn exclusive(name: String) -> Result<(String, bool, bool), workflow::Error> {
    let slot = workflow::lock("exclusive", workflow::LockOptions::default()).await?;
    let entered = enter(name, slot.fencing_token()).await;
    let release = slot.release().await;
    Ok((entered, release.released, release.lease_expired))
}

#[workflow]
async fn limited(calls: u32) -> Result<u32, workflow::Error> {
    let mut passed = 0;
    for _ in 0..calls {
        let mut options = workflow::RateLimitOptions::new("limited", 1, Duration::from_secs(60));
        options.max_wait = Some(Duration::from_secs(1));
        match workflow::rate_limit(options).await {
            Ok(()) => passed += 1,
            Err(error) if error.name() == "RateLimitMaxWaitError" => break,
            Err(error) => return Err(error),
        }
    }
    Ok(passed)
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_are_delivered_by_graphile_worker() {
    let Some(config) = config("delivered") else {
        return;
    };
    let schema = config.schema.clone();
    let world = PostgresWorld::open(config, Registry::registered())
        .await
        .unwrap();
    let client = Client::new(world.clone());
    let run = client.start(greet, "ada".to_owned()).await.unwrap();
    assert_eq!(
        timeout(run.result()).await.unwrap(),
        "HELLO ADA!".to_owned()
    );
    assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
    let row = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT status::text, (SELECT count(*) FROM {schema}.workflow_steps WHERE run_id = r.id), (SELECT count(*) FROM {schema}.workflow_events WHERE run_id = r.id) FROM {schema}.workflow_runs r WHERE id = '{}'",
        run.id()
    )))
    .fetch_one(world.pool())
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>(0), "completed");
    assert_eq!(row.get::<i64, _>(1), 1);
    assert!(row.get::<i64, _>(2) >= 6);
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_are_jobs_in_world_postgres_shape() {
    let Some(config) = config("shape") else {
        return;
    };
    let graphile = config.graphile_schema.clone();
    let world = PostgresWorld::open(
        Config {
            skip_workers: true,
            ..config
        },
        Registry::registered(),
    )
    .await
    .unwrap();
    let run = Client::new(world.clone())
        .start(greet, "bo".to_owned())
        .await
        .unwrap();
    let row = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT t.identifier, j.payload, j.key, j.max_attempts FROM {graphile}._private_jobs j JOIN {graphile}._private_tasks t ON t.id = j.task_id"
    )))
    .fetch_one(world.pool())
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>(0), "workflow_flows");
    let payload: serde_json::Value = row.get::<sqlx::types::Json<_>, _>(1).0;
    assert!(
        payload["id"].as_str().unwrap().ends_with("greet"),
        "{payload}"
    );
    assert_eq!(payload["prefix"], "__wkf_workflow_");
    assert_eq!(payload["attempt"], 1);
    let message_id = payload["messageId"].as_str().unwrap();
    assert!(message_id.starts_with("msg_"), "{payload}");
    assert_eq!(row.get::<Option<String>, _>(2).as_deref(), Some(message_id));
    assert_eq!(row.get::<i16, _>(3), 73);
    use base64::Engine;
    let data = base64::engine::general_purpose::STANDARD
        .decode(payload["data"].as_str().unwrap())
        .unwrap();
    let message: serde_json::Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(message["runId"], run.id());
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_deliveries_and_steps_are_retried() {
    let Some(config) = config("retried") else {
        return;
    };
    let executor = FailFirst::new();
    let attempts = executor.attempts.clone();
    let world = PostgresWorld::open(config, executor).await.unwrap();
    let client = Client::new(world.clone());
    let run = client.start(retried, "cy".to_owned()).await.unwrap();
    assert_eq!(
        timeout(run.result()).await.unwrap(),
        "cy on attempt 2".to_owned()
    );
    // The first delivery failed, and Graphile Worker retried its job as
    // the message's second attempt.
    let attempts = attempts.lock().unwrap().clone();
    assert_eq!(attempts[..2], [(1, 1), (2, 2)], "{attempts:?}");
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn delayed_messages_wait_until_due() {
    let Some(config) = config("delayed") else {
        return;
    };
    let (executor, mut delivered) = Recorder::new();
    let world = PostgresWorld::open(config, executor).await.unwrap();
    let sent = Instant::now();
    for (key, delay) in [("now", 0.0), ("later", 1.5)] {
        world
            .queue(QueueInput {
                queue_name: "__wkf_workflow_greet".into(),
                message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                    run_id: RunId(format!("wrun_{key}")),
                    ..WorkflowInvokePayload::default()
                })),
                opts: QueueOptions {
                    delay_seconds: Some(delay),
                    idempotency_key: key.into(),
                    ..QueueOptions::default()
                },
            })
            .await
            .unwrap();
    }
    let first = timeout(delivered.recv()).await.unwrap();
    let second = timeout(delivered.recv()).await.unwrap();
    assert_eq!(first.0.as_str(), "wrun_now");
    assert_eq!(second.0.as_str(), "wrun_later");
    assert!(second.1.duration_since(sent) >= Duration::from_millis(1400));
    assert_eq!(second.2.queue_name, "__wkf_workflow_greet");
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_workers_share_the_runs_and_their_locks() {
    let Some(config) = config("shared") else {
        return;
    };
    let one = PostgresWorld::open(config.clone(), Registry::registered())
        .await
        .unwrap();
    let two = PostgresWorld::open(config, Registry::registered())
        .await
        .unwrap();
    let mut runs = Vec::new();
    for i in 0..6 {
        let world = if i % 2 == 0 { &one } else { &two };
        runs.push(
            Client::new(world.clone())
                .start(exclusive, format!("r{i}"))
                .await
                .unwrap(),
        );
    }
    let mut tokens = Vec::new();
    for run in runs {
        let (entered, released, expired) = timeout(run.result()).await.unwrap();
        assert!(released && !expired);
        tokens.push(entered.split(':').nth(1).unwrap().parse::<u64>().unwrap());
    }
    tokens.sort_unstable();
    tokens.dedup();
    assert_eq!(tokens.len(), 6, "each run held the lock with its own token");

    let runs: Vec<_> = futures_util::future::join_all((0..8).map(|i| {
        let world = if i % 2 == 0 { one.clone() } else { two.clone() };
        async move {
            Client::new(world)
                .start(greet, format!("p{i}"))
                .await
                .unwrap()
        }
    }))
    .await;
    for (i, run) in runs.into_iter().enumerate() {
        assert_eq!(timeout(run.result()).await.unwrap(), format!("HELLO P{i}!"));
    }
    one.close().await;
    two.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rate_limits_refuse_calls_past_their_longest_wait() {
    let Some(config) = config("rates") else {
        return;
    };
    let world = PostgresWorld::open(config, Registry::registered())
        .await
        .unwrap();
    let run = Client::new(world.clone()).start(limited, 3).await.unwrap();
    assert_eq!(timeout(run.result()).await.unwrap(), 1);
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn opening_queues_runs_that_have_not_ended() {
    let Some(config) = config("recovered") else {
        return;
    };
    let graphile = config.graphile_schema.clone();
    let idle = PostgresWorld::open(
        Config {
            skip_workers: true,
            ..config.clone()
        },
        Registry::registered(),
    )
    .await
    .unwrap();
    let run = Client::new(idle.clone())
        .start(greet, "di".to_owned())
        .await
        .unwrap();
    // The run's job is lost.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {graphile}._private_jobs"
    )))
    .execute(idle.pool())
    .await
    .unwrap();

    let world = PostgresWorld::open(config, Registry::registered())
        .await
        .unwrap();
    let run = Client::new(world.clone()).run::<String>(run.id());
    assert_eq!(timeout(run.result()).await.unwrap(), "HELLO DI!");
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_sweep_deletes_the_data_of_ended_runs() {
    let Some(config) = config("swept") else {
        return;
    };
    let schema = config.schema.clone();
    let world = PostgresWorld::open(
        Config {
            data_retention: Some(Duration::from_millis(1)),
            ..config
        },
        Registry::registered(),
    )
    .await
    .unwrap();
    let client = Client::new(world.clone());
    let run = client.start(greet, "ed".to_owned()).await.unwrap();
    assert_eq!(timeout(run.result()).await.unwrap(), "HELLO ED!");
    tokio::time::sleep(Duration::from_millis(20)).await;
    world.sweep().await.unwrap();
    // A run is deleted only once its ID's window has closed, a day after
    // it was created: the storage's tests cover that.
    let row = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT expired_at IS NOT NULL, input_cbor IS NULL AND output_cbor IS NULL, (SELECT count(*) FROM {schema}.workflow_steps s WHERE s.run_id = r.id AND (s.input_cbor IS NOT NULL OR s.output_cbor IS NOT NULL)) FROM {schema}.workflow_runs r WHERE id = '{}'",
        run.id()
    )))
    .fetch_one(world.pool())
    .await
    .unwrap();
    assert_eq!(
        (
            row.get::<bool, _>(0),
            row.get::<bool, _>(1),
            row.get::<i64, _>(2)
        ),
        (true, true, 0)
    );
    assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
    world.close().await;
}

/// A configuration on the database `DATABASE_URL` names, in schemas no
/// other test uses, or `None` when it names none.
fn config(name: &str) -> Option<Config> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let url = std::env::var("DATABASE_URL")
        .ok()
        .filter(|url| !url.trim().is_empty());
    let Some(url) = url else {
        eprintln!("DATABASE_URL is not set: skipping the Postgres World's tests");
        return None;
    };
    let id = format!(
        "{}_{}_{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    Some(Config {
        connection_string: url,
        max_pool_size: 10,
        schema: format!("wt_{id}"),
        graphile_schema: format!("gw_{id}"),
        worker_concurrency: 8,
        poll_interval: Duration::from_millis(100),
        shutdown_grace: Duration::from_millis(500),
        ..Config::default()
    })
}

async fn timeout<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(60), future)
        .await
        .expect("timed out")
}

/// Fails its first delivery, then executes the registered workflows,
/// recording each delivery's attempt and delivery count.
struct FailFirst {
    registry: Registry,
    failed: std::sync::atomic::AtomicBool,
    attempts: Arc<Mutex<Vec<(u32, u32)>>>,
}

impl FailFirst {
    fn new() -> Self {
        FailFirst {
            registry: Registry::registered(),
            failed: Default::default(),
            attempts: Default::default(),
        }
    }
}

impl Executor for FailFirst {
    fn execute<'a>(
        &'a self,
        runtime: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, workflow::Error>> {
        self.attempts
            .lock()
            .unwrap()
            .push((meta.attempt, meta.delivery_count));
        if !self.failed.swap(true, Ordering::Relaxed) {
            return Box::pin(std::future::ready(Err(workflow::Error::new(
                "the first delivery fails",
            ))));
        }
        self.registry.execute(runtime, message, meta)
    }
}

/// Records each delivery's run, when it arrived and its meta.
struct Recorder {
    sender: tokio::sync::mpsc::UnboundedSender<(String, Instant, QueueMeta)>,
}

impl Recorder {
    fn new() -> (
        Self,
        tokio::sync::mpsc::UnboundedReceiver<(String, Instant, QueueMeta)>,
    ) {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        (Recorder { sender }, receiver)
    }
}

impl Executor for Recorder {
    fn execute<'a>(
        &'a self,
        _: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, workflow::Error>> {
        let run_id = message
            .invoke()
            .map(|message| message.run_id.0.clone())
            .unwrap_or_default();
        let _ = self.sender.send((run_id, Instant::now(), meta));
        Box::pin(std::future::ready(Ok(QueueHandlerResult::default())))
    }
}
