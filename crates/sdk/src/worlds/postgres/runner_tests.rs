//! The worker's jobs when their connection is lost, on the database
//! `DATABASE_URL` names; skipped when it names none.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_postgres::config::{Host, SslMode};

use super::{Runner, RunnerOptions};
use crate::worlds::postgres::config::Settings;
use crate::worlds::postgres::connection::Connector;
use crate::worlds::postgres::leases::{JobLocks, LockPolicy};
use crate::worlds::postgres::notify::Notifications;
use crate::worlds::postgres::queries::Queries;
use crate::worlds::postgres::testing::{database_url, schema};
use crate::worlds::postgres::{Config, PostgresWorld};

const TASK: &str = "flows";

/// How long a job may take to be delivered again: far less than the five
/// minutes after which its lock is stale.
const SOON: Duration = Duration::from_secs(20);

/// The queries a [`proxy`] cuts.
#[derive(Clone, Copy, Debug)]
struct Cut {
    /// What their SQL contains.
    sql: &'static str,
    /// Whether the server runs them, and only their answer is lost.
    runs: bool,
    /// How many are cut.
    times: u32,
}

/// A claim whose answer is lost has locked a job that no slot runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_claim_was_cut_off_is_delivered() {
    let cut = Cut {
        sql: "skip locked",
        runs: true,
        times: 1,
    };
    assert_eq!(deliveries(cut, true).await, Some(1));
}

/// A job that can't be failed stays locked by a slot that is done with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_failure_was_cut_off_is_delivered_again() {
    let cut = Cut {
        sql: "last_error = $2",
        runs: false,
        times: 1,
    };
    assert_eq!(deliveries(cut, false).await, Some(2));
}

/// So does one that can't be completed, once its retries are over.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_whose_completion_was_cut_off_is_delivered_again() {
    let cut = Cut {
        sql: "WITH acknowledged",
        runs: false,
        times: 4,
    };
    assert_eq!(deliveries(cut, true).await, Some(2));
}

/// Runs one job, whose first delivery ends well or not, on connections with
/// `cut`, until it is completed. Returns how often it was delivered.
async fn deliveries(cut: Cut, first_succeeds: bool) -> Option<u32> {
    let url = database_url()?;
    let config = Config {
        connection_string: Some(url.clone()),
        max_pool_size: Some(4),
        schema: Some(schema("runner")),
        graphile_schema: Some(schema("runner_jobs")),
        skip_workers: true,
        ..Config::default()
    };
    let world = PostgresWorld::connect(Settings::new(config).unwrap())
        .await
        .unwrap();
    let graphile = world.config().graphile_schema.clone();
    world
        .pool()
        .get()
        .await
        .unwrap()
        .batch_execute(&format!(
            "SELECT \"{graphile}\".add_job('{TASK}', '{{}}'::json)"
        ))
        .await
        .unwrap();

    let server: tokio_postgres::Config = url.parse().unwrap();
    let host = match &server.get_hosts()[0] {
        Host::Tcp(host) => host.clone(),
        host => panic!("the proxy needs a TCP host, not {host:?}"),
    };
    let port = server.get_ports().first().copied().unwrap_or(5432);
    let port = proxy(host, port, cut).await;
    let mut through_proxy = tokio_postgres::Config::new();
    through_proxy
        .host("127.0.0.1")
        .port(port)
        .ssl_mode(SslMode::Disable)
        .user(server.get_user().unwrap())
        .dbname(server.get_dbname().unwrap());
    if let Some(password) = server.get_password() {
        through_proxy.password(password);
    }
    let manager = deadpool_postgres::Manager::new(through_proxy, tokio_postgres::NoTls);
    let pool = deadpool_postgres::Pool::builder(manager)
        .max_size(4)
        .build()
        .unwrap();
    // Each query is one request with its SQL, for the proxy to see.
    let queries = Queries::new(pool.clone(), false);
    let delivered = Arc::new(AtomicU32::new(0));
    let counted = delivered.clone();
    let runner = Runner::start(
        RunnerOptions {
            queries: queries.clone(),
            graphile_schema: graphile.clone(),
            tasks: vec![TASK.to_owned()],
            concurrency: 2,
            poll_interval: Duration::from_millis(100),
            shutdown_grace: Duration::from_secs(1),
            lock_policy: LockPolicy::of(None),
            locks: JobLocks::new(queries, &graphile),
            notifications: Notifications::start(Connector::new(&url).unwrap()),
        },
        Arc::new(move |_| {
            let first = counted.fetch_add(1, Ordering::SeqCst) == 0;
            let result = if first && !first_succeeds {
                Err("failed".to_owned())
            } else {
                Ok(())
            };
            Box::pin(async move { result })
        }),
    )
    .await
    .unwrap();

    let jobs = format!("SELECT count(*) FROM \"{graphile}\"._private_jobs");
    let completed = tokio::time::timeout(SOON, async {
        while world
            .pool()
            .get()
            .await
            .unwrap()
            .query_one(&jobs, &[])
            .await
            .unwrap()
            .get::<_, i64>(0)
            > 0
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    runner.stop().await;
    pool.close();
    for schema in [&world.config().schema, &graphile] {
        let _ = world
            .pool()
            .get()
            .await
            .unwrap()
            .batch_execute(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
            .await;
    }
    world.close().await;
    let delivered = delivered.load(Ordering::SeqCst);
    assert!(completed.is_ok(), "stuck after {delivered} deliveries");
    Some(delivered)
}

/// Forwards connections to the server, except those `cut` closes. Returns
/// its port.
async fn proxy(host: String, port: u16, cut: Cut) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local = listener.local_addr().unwrap().port();
    let left = Arc::new(Mutex::new(cut.times));
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let server = TcpStream::connect((host.as_str(), port)).await.unwrap();
            tokio::spawn(forward(client, server, cut, left.clone()));
        }
    });
    local
}

async fn forward(mut client: TcpStream, mut server: TcpStream, cut: Cut, left: Arc<Mutex<u32>>) {
    let (mut sent, mut answer) = (vec![0; 65536], vec![0; 65536]);
    loop {
        tokio::select! {
            read = client.read(&mut sent) => {
                let Ok(size @ 1..) = read else { return };
                let request = &sent[..size];
                let matches = request
                    .windows(cut.sql.len())
                    .any(|window| window == cut.sql.as_bytes());
                if matches && take(&left) {
                    if !cut.runs {
                        return;
                    }
                    server.write_all(request).await.unwrap();
                    // The server ends its answer once the query committed.
                    while let Ok(size @ 1..) = server.read(&mut answer).await {
                        if answer[..size].ends_with(b"Z\0\0\0\x05I") {
                            break;
                        }
                    }
                    return;
                }
                if server.write_all(request).await.is_err() {
                    return;
                }
            }
            read = server.read(&mut answer) => {
                let Ok(size @ 1..) = read else { return };
                if client.write_all(&answer[..size]).await.is_err() {
                    return;
                }
            }
        }
    }
}

/// Counts one down, unless none is left.
fn take(left: &Mutex<u32>) -> bool {
    let mut left = left.lock().unwrap();
    let any = *left > 0;
    *left -= u32::from(any);
    any
}
