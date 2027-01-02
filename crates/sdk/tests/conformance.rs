//! The World conformance suite, `workflow::worlds::testing`, played
//! against the Local World and, when `DATABASE_URL` names a database, the
//! Postgres World, as a third-party World's tests play it.

#![cfg(all(feature = "testing", not(feature = "client")))]

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use workflow::worlds::local::{Config, LocalWorld};
use workflow::worlds::testing::{
    Divergences, Vectors, world_streams, world_transactions, world_vectors,
};
use workflow::worlds::{
    BoxFuture, Executor, QueueHandlerResult, QueueMeta, QueuePayload, Runtime, World as _,
};

/// Acknowledges every delivery: the vectors' queue calls only queue.
struct Ack;

impl Executor for Ack {
    fn execute<'a>(
        &'a self,
        _: &'a Runtime,
        _: QueuePayload,
        _: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, workflow::Error>> {
        Box::pin(std::future::ready(Ok(QueueHandlerResult::default())))
    }
}

fn vectors() -> Vectors {
    Vectors::locate()
        .unwrap()
        .expect("this checkout's spec/vectors")
}

/// The calls the Local World answers otherwise than the vectors' reference
/// (world-sim for `spec/vectors/world`, world-local for
/// `spec/vectors/world-local`), and why.
fn local_divergences() -> Divergences {
    Divergences::new()
        .call(
            "calls the reference World does not serve",
            0,
            "the World serves no locks namespace, so it refuses locks.tick with the `unsupported` sentinel",
        )
        .call(
            "world-local runs no lock ticks: a waiting call names no tick and locks.tick is not served",
            4,
            "the World serves no locks namespace, so it refuses locks.tick with the `unsupported` sentinel",
        )
        .call(
            "a log is read a page at a time",
            10,
            "world-local answers an event that does not exist with not_found, where world-sim answers internal",
        )
        .call(
            "an in-band write is stamped with its occurredAt",
            1,
            "world-local sets the run's lifecycle times from the write's occurredAt",
        )
        .call(
            "calls on a run that does not exist",
            1,
            "world-local refuses a run_started of a run that does not exist",
        )
        .call(
            "run_started on a running run appends nothing",
            2,
            "world-local answers a run_started of a running run with its log",
        )
        .call(
            "a hook is created, receives and is disposed",
            4,
            "world-local answers a hook_received without its hook",
        )
        .call(
            "a hook whose token another run holds records hook_conflict",
            5,
            "world-local answers a hook_conflict without the run",
        )
}

#[tokio::test(flavor = "multi_thread")]
async fn the_local_world_conforms() {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let root = std::env::temp_dir().join(format!("world-conformance-{}", std::process::id()));
    let mut dirs: Vec<PathBuf> = Vec::new();
    let played = world_vectors(&vectors(), &local_divergences(), |clock| {
        let dir = root.join(NEXT.fetch_add(1, Ordering::Relaxed).to_string());
        let _ = std::fs::remove_dir_all(&dir);
        dirs.push(dir.clone());
        let config = Config {
            clock,
            recover_active_runs: Some(false),
            data_dir: Some(dir),
            ..Config::default()
        };
        std::future::ready(
            LocalWorld::open(Config {
                executor: Some(Arc::new(Ack)),
                ..config
            })
            .unwrap(),
        )
    })
    .await;
    let _ = std::fs::remove_dir_all(&root);
    let played = played.unwrap();
    assert_eq!(played, dirs.len());
    assert!(played > 40, "{played}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_world_that_answers_otherwise_fails() {
    // A divergence the Local World does not have, and a vector that does
    // not exist, both fail the suite.
    let divergences = local_divergences()
        .call(
            "calls on a run that does not exist",
            0,
            "listed though the World answers it",
        )
        .call("no such vector", 0, "a typo");
    let root = std::env::temp_dir().join(format!("world-conformance-fail-{}", std::process::id()));
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let failures = world_vectors(&vectors(), &divergences, |clock| {
        let dir = root.join(NEXT.fetch_add(1, Ordering::Relaxed).to_string());
        let config = Config {
            clock,
            recover_active_runs: Some(false),
            data_dir: Some(dir),
            ..Config::default()
        };
        std::future::ready(
            LocalWorld::open(Config {
                executor: Some(Arc::new(Ack)),
                ..config
            })
            .unwrap(),
        )
    })
    .await
    .unwrap_err();
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(failures.messages.len(), 2, "{failures}");
    assert!(
        failures.messages[0].contains("is listed as diverging"),
        "{failures}"
    );
    assert!(
        failures.messages[1].contains("\"no such vector\""),
        "{failures}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_local_worlds_streams_and_transactions_conform() {
    let dir = std::env::temp_dir().join(format!("world-streams-{}", std::process::id()));
    let world = LocalWorld::open(Config {
        data_dir: Some(dir.clone()),
        executor: Some(Arc::new(Ack)),
        ..Config::default()
    })
    .unwrap();
    let streams = world_streams(&world).await;
    let transactions = world_transactions(&world).await;
    world.close().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    streams.unwrap();
    transactions.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread")]
async fn the_postgres_worlds_streams_and_transactions_conform() {
    use workflow::worlds::postgres::{Config, PostgresWorld};

    let Some(url) = std::env::var("DATABASE_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
    else {
        eprintln!(
            "DATABASE_URL is not set: skipping the Postgres World's streams and transactions"
        );
        return;
    };
    let id = std::process::id();
    let config = Config {
        connection_string: Some(url.clone()),
        schema: Some(format!("ws_{id}")),
        graphile_schema: Some(format!("wsg_{id}")),
        skip_workers: true,
        ..Config::default()
    };
    let schemas = [config.schema.clone(), config.graphile_schema.clone()];
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(Ack)),
        ..config
    })
    .await
    .unwrap();
    let streams = world_streams(&world).await;
    let transactions = world_transactions(&world).await;
    world.close().await;
    let client = connect(&url).await;
    for schema in schemas.into_iter().flatten() {
        let sql = format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE");
        client.batch_execute(&sql).await.unwrap();
    }
    streams.unwrap();
    transactions.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread")]
async fn the_postgres_world_conforms() {
    use std::sync::Mutex;

    use workflow::worlds::postgres::{Config, PostgresWorld};

    let Some(url) = std::env::var("DATABASE_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
    else {
        eprintln!("DATABASE_URL is not set: skipping the Postgres World's conformance");
        return;
    };
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let schemas = Arc::new(Mutex::new(Vec::new()));
    let divergences = local_divergences().call(
        "world-local runs no lock ticks: a waiting call names no tick and locks.tick is not served",
        4,
        "the World runs lock ticks, and refuses a tick it did not name",
    );
    let played = world_vectors(&vectors(), &divergences, |clock| {
        let id = format!(
            "{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let config = Config {
            connection_string: Some(url.clone()),
            max_pool_size: Some(4),
            schema: Some(format!("wc_{id}")),
            graphile_schema: Some(format!("wcg_{id}")),
            skip_workers: true,
            clock,
            ..Config::default()
        };
        schemas
            .lock()
            .unwrap()
            .extend([config.schema.clone(), config.graphile_schema.clone()]);
        async move {
            PostgresWorld::open(Config {
                executor: Some(Arc::new(Ack)),
                ..config
            })
            .await
            .unwrap()
        }
    })
    .await;
    let client = connect(&url).await;
    let dropped: Vec<String> = schemas.lock().unwrap().drain(..).flatten().collect();
    for schema in dropped {
        let sql = format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE");
        client.batch_execute(&sql).await.unwrap();
    }
    assert!(played.unwrap() > 40);
}

/// A connection to the database, outside of a World's pool.
#[cfg(feature = "postgres")]
async fn connect(url: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    client
}
