//! The environment variables that say where the Local and Postgres Worlds
//! deliver. They are the whole process's, so one test sets them in turn. The
//! Postgres World's part runs on the database `DATABASE_URL` names.

#![cfg(not(feature = "client"))]

use std::time::Duration;

use tokio::net::TcpListener;
use workflow::worlds::local::{self, Config, LocalWorld};
use workflow::worlds::{
    BoxFuture, Executor, Queue, QueueHandlerResult, QueueInput, QueueMeta, QueueOptions,
    QueuePayload, Runtime, WorkflowInvokePayload, World,
};
use workflow_sdk_rs_core::protocol::ids::RunId;

const FLOW_ROUTE: &str = "/.well-known/workflow/v1/flow";

#[tokio::test(flavor = "multi_thread")]
async fn the_environment_says_where_worlds_deliver() {
    let (address, mut requests) = app().await;
    let port = address.port().to_string();

    // PORT is where the app listens, for deliveries and links alike.
    set("PORT", &port);
    let world = open_local("port");
    assert_eq!(world.public_url(), format!("http://localhost:{port}"));
    world.queue(message()).await.unwrap();
    assert_eq!(next(&mut requests).await, FLOW_ROUTE);
    World::close(&world).await.unwrap();
    unset("PORT");

    // The delivery's base URL is no public URL.
    set("WORKFLOW_LOCAL_BASE_URL", &format!("http://{address}/app/"));
    let world = open_local("base-url");
    assert_eq!(world.public_url(), "http://localhost:3000");
    world.queue(message()).await.unwrap();
    assert_eq!(next(&mut requests).await, format!("/app{FLOW_ROUTE}"));
    World::close(&world).await.unwrap();

    // Nor is the public URL where deliveries go.
    set("VERCEL_URL", "app.example.com");
    let world = open_local("public-url");
    assert_eq!(world.public_url(), "https://app.example.com");
    world.queue(message()).await.unwrap();
    assert_eq!(next(&mut requests).await, format!("/app{FLOW_ROUTE}"));
    World::close(&world).await.unwrap();

    set("WORKFLOW_PUBLIC_URL", "https://env.example.com/");
    let world = open_local("public-url-env");
    assert_eq!(world.public_url(), "https://env.example.com");
    let config = Config {
        data_dir: Some(world.data_dir().to_owned()),
        ..Config::default()
    };
    World::close(&world).await.unwrap();
    let world = LocalWorld::open(Config {
        public_url: Some("https://config.example.com".into()),
        ..config.clone()
    })
    .unwrap();
    assert_eq!(world.public_url(), "https://config.example.com");
    World::close(&world).await.unwrap();
    set("WORKFLOW_PUBLIC_URL", "env.example.com");
    assert!(LocalWorld::open(config).is_err());
    unset("WORKFLOW_PUBLIC_URL");
    unset("VERCEL_URL");

    set("WORKFLOW_QUEUE_AUTH", "off");
    let flow = local::flow(open_local("auth-off"), Done);
    let delivery = http::Request::post(FLOW_ROUTE)
        .header("x-vqs-queue-name", "__wkf_workflow_test")
        .header("x-vqs-message-id", "msg_1")
        .body(bytes::Bytes::from_static(br#"{"runId":"wrun_1"}"#))
        .unwrap();
    assert_eq!(flow.handle(delivery).await.status(), 200);
    unset("WORKFLOW_QUEUE_AUTH");

    #[cfg(feature = "postgres")]
    postgres(&mut requests).await;
    unset("WORKFLOW_LOCAL_BASE_URL");
}

#[cfg(feature = "postgres")]
async fn postgres(requests: &mut tokio::sync::mpsc::UnboundedReceiver<String>) {
    use std::sync::Arc;

    use workflow::worlds::postgres::{Config, PostgresWorld};

    if std::env::var("DATABASE_URL").is_ok_and(|url| !url.trim().is_empty()) {
        let id = std::process::id();
        let config = Config {
            schema: Some(format!("env_{id}")),
            graphile_schema: Some(format!("envg_{id}")),
            ..Config::default()
        };
        let graphile = config.graphile_schema.clone().unwrap();
        set("GRAPHILE_WORKER_SCHEMA", &graphile);
        let world = PostgresWorld::open(Config {
            graphile_schema: None,
            ..config.clone()
        })
        .await
        .unwrap();
        unset("GRAPHILE_WORKER_SCHEMA");
        let client = connect(&std::env::var("DATABASE_URL").unwrap()).await;
        let migrated: bool = client
            .query_one(
                "SELECT to_regclass($1) IS NOT NULL",
                &[&format!("{graphile}._private_jobs")],
            )
            .await
            .unwrap()
            .get(0);
        assert!(migrated);
        world.queue(message()).await.unwrap();
        assert_eq!(next(requests).await, format!("/app{FLOW_ROUTE}"));
        world.close().await;

        set("WORKFLOW_POSTGRES_SKIP_WORKERS", "1");
        let world = PostgresWorld::open(Config {
            executor: Some(Arc::new(Done)),
            ..config.clone()
        })
        .await
        .unwrap();
        assert!(world.worker_ids().await.is_empty());
        world.close().await;
        unset("WORKFLOW_POSTGRES_SKIP_WORKERS");

        set("WORKFLOW_POSTGRES_DATA_RETENTION_DAYS", "never");
        assert!(PostgresWorld::open(config).await.is_err());
        unset("WORKFLOW_POSTGRES_DATA_RETENTION_DAYS");
    }
}

/// An app whose routes answer 202 without a body, and the paths of the
/// requests it gets.
async fn app() -> (
    std::net::SocketAddr,
    tokio::sync::mpsc::UnboundedReceiver<String>,
) {
    let (sender, requests) = tokio::sync::mpsc::unbounded_channel();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
        let _ = sender.send(request.uri().path().to_owned());
        std::future::ready(http::StatusCode::ACCEPTED)
    });
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (address, requests)
}

/// The path of the next request, which is the only one for a while: a 202
/// acknowledges its delivery.
async fn next(requests: &mut tokio::sync::mpsc::UnboundedReceiver<String>) -> String {
    let path = tokio::time::timeout(Duration::from_secs(20), requests.recv())
        .await
        .expect("no delivery reached the app")
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(requests.try_recv().is_err());
    path
}

fn open_local(name: &str) -> LocalWorld {
    let dir = std::env::temp_dir().join(format!("workflow-env-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    LocalWorld::open(Config {
        data_dir: Some(dir),
        ..Config::default()
    })
    .unwrap()
}

fn message() -> QueueInput {
    QueueInput {
        queue_name: "__wkf_workflow_test".into(),
        message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
            run_id: RunId("wrun_1".into()),
            ..WorkflowInvokePayload::default()
        })),
        opts: QueueOptions::default(),
    }
}

fn set(name: &str, value: &str) {
    // SAFETY: this binary has one test, and nothing else in it writes the
    // environment.
    unsafe { std::env::set_var(name, value) }
}

fn unset(name: &str) {
    // SAFETY: as in `set`.
    unsafe { std::env::remove_var(name) }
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

/// A connection to the database, outside of a World's pool.
#[cfg(feature = "postgres")]
async fn connect(url: &str) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    client
}
