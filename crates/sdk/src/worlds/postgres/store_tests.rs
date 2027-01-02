//! The transactions of calls that are cancelled, of which none stays open on
//! a connection that goes back to the pool, and the records a transaction
//! reads and writes together.

use std::collections::VecDeque;
use std::time::Duration;

use deadpool_postgres::Pool;
use serde_json::json;
use tokio_postgres::Client;
use workflow_sdk_rs_protocol::entities::Step;
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::queue::{QueueInput, QueueOptions, QueuePayload};
use workflow_sdk_rs_protocol::rules::{Lookup, Match, Write};
use workflow_sdk_rs_protocol::transactions::{TransactionAnswer, TransactionRequest};
use workflow_sdk_rs_protocol::world::WorldCall;

use crate::worlds::postgres::config::Settings;
use crate::worlds::postgres::connection::Connector;
use crate::worlds::postgres::queries::Queries;
use crate::worlds::postgres::statement::Sql;
use crate::worlds::postgres::testing::{connect, database_url, drop_storage, open, schema, texts};
use crate::worlds::postgres::world::Storage;
use crate::worlds::postgres::{Config, PostgresWorld};
use crate::worlds::{Store, StoreTransaction};

/// A call cancelled while its first statement waits leaves nothing on its
/// connection: a message queued on it next is stored, whatever a later call
/// rolls back, and the run's lock is free.
#[tokio::test(flavor = "multi_thread")]
async fn a_message_queued_after_a_cancelled_call_is_kept() {
    let Some(url) = database_url() else {
        return;
    };
    let config = Config {
        connection_string: Some(url.clone()),
        max_pool_size: Some(1),
        schema: Some(schema("cancel")),
        graphile_schema: Some(schema("cancel_jobs")),
        skip_workers: true,
        ..Config::default()
    };
    let world = PostgresWorld::connect(Settings::new(config).unwrap())
        .await
        .unwrap();
    let config = world.config();
    let (schema, jobs) = (config.schema.clone(), config.graphile_schema.clone());
    let other = connect(&url).await;
    let pid = backend(world.pool()).await;

    let run = format!("wrun_{}", crate::client::ulid());
    let key = format!("{schema}:r:{run}");
    lock(&other, &key).await;
    let call = crate::worlds::call(&world, event(&run, "run_created"));
    cancel_while_waiting(call, &other, pid).await;
    unlock(&other, &key).await;

    let message = json!({ "runId": run });
    let input = QueueInput {
        queue_name: "__wkf_workflow_w".into(),
        message: serde_json::from_value::<QueuePayload>(message).unwrap(),
        opts: QueueOptions::default(),
    };
    world.jobs().queue(input, None).await.unwrap();
    // A call the rules refuse, which rolls its transaction back.
    let refused = crate::worlds::call(&world, event(&run, "step_started")).await;
    refused.unwrap_err();

    let stored: i64 = other
        .query_one(
            &format!("SELECT count(*) FROM \"{jobs}\"._private_jobs"),
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(stored, 1, "the queued message was lost");
    assert!(released(&other, pid).await, "a transaction stayed open");

    world.close().await;
    other
        .batch_execute(&format!(
            "DROP SCHEMA \"{schema}\" CASCADE; DROP SCHEMA \"{jobs}\" CASCADE"
        ))
        .await
        .unwrap();
}

/// A transaction dropped at any point ends, on a pool an app made too.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_transaction_does_not_stay_open() {
    let Some(url) = database_url() else {
        return;
    };
    let other = connect(&url).await;
    let key = schema("dropped");
    let wait = format!("SELECT pg_advisory_xact_lock(hashtextextended('{key}', 0))");
    let mut left_open = Vec::new();
    let held = format!("SELECT pg_advisory_xact_lock(hashtextextended('{key}_held', 0))");
    for case in ["begin", "between", "statement", "commit", "failing commit"] {
        let pool = Connector::new(&url).unwrap().pool(1).unwrap();
        let queries = Queries::new(pool.clone(), true);
        let pid = backend(&pool).await;
        lock(&other, &key).await;
        let mut session = queries.begin().await.unwrap();
        if case != "begin" {
            session.run(sql(&held)).await.unwrap();
        }
        match case {
            "between" => drop(session),
            "begin" | "statement" => {
                let wait = sql(&wait);
                let call = async move { session.run(wait).await };
                cancel_while_waiting(call, &other, pid).await;
            }
            "commit" => cancel_while_waiting(session.commit(sql(&wait)), &other, pid).await,
            _ => {
                let failing = format!("{wait};\nSELECT 1 / 0");
                cancel_while_waiting(session.commit(sql(&failing)), &other, pid).await;
            }
        }
        unlock(&other, &key).await;
        // The pool serves its next caller, outside of any transaction.
        for _ in 0..2 {
            let connection = pool.get().await.unwrap();
            let served = connection.simple_query("SELECT pg_backend_pid()").await;
            served.unwrap_or_else(|error| panic!("{case}: {error}"));
        }
        if !released(&other, pid).await {
            left_open.push(case);
        }
        pool.close();
    }
    assert!(left_open.is_empty(), "left open: {left_open:?}");
}

/// Transactions that end by themselves keep their connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_finished_transaction_keeps_its_connection() {
    let Some(url) = database_url() else {
        return;
    };
    let pool = Connector::new(&url).unwrap().pool(1).unwrap();
    let queries = Queries::new(pool.clone(), true);
    let pid = backend(&pool).await;
    let session = async || queries.begin().await.unwrap();
    drop(session().await);
    session().await.commit(sql("SELECT 1")).await.unwrap();
    session()
        .await
        .commit(sql("SELECT 1 / 0"))
        .await
        .unwrap_err();
    session().await.abort().await;
    let mut open = session().await;
    open.run(sql("SELECT 1")).await.unwrap();
    open.abort().await;
    assert_eq!(backend(&pool).await, pid);
    pool.close();
}

/// A round reads its steps together with its other records, each answered in
/// its place, and a commit writes its steps together, keeping the payloads
/// it leaves out.
#[tokio::test(flavor = "multi_thread")]
async fn steps_are_read_and_written_together() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "steps", Config::default()).await;
    let run = RunId("wrun_it's".into());
    let step = |id: &str, status: &str, input: Option<&str>| {
        let step: Step = serde_json::from_value(json!({
            "runId": run, "stepId": id, "stepName": "s", "status": status,
            "input": input, "attempt": 1, "specVersion": 9,
            "createdAt": 1000, "updatedAt": 2000,
        }))
        .unwrap();
        step
    };
    let put = |step: Step| Write::PutStep {
        step: Box::new(step),
    };
    let read = |id: &str| Lookup::Step {
        run_id: run.clone(),
        step_id: id.into(),
    };
    let first = vec![
        put(step("step_a", "running", Some("AQ=="))),
        put(step("step_b, c", "running", Some("Ag=="))),
    ];
    transact(&world, Vec::new(), first).await;
    let second = vec![
        put(step("step_a", "completed", None)),
        put(step("step_d", "pending", Some("Aw=="))),
        put(step("step_b, c", "completed", None)),
    ];
    let reads = vec![
        read("step_b, c"),
        Lookup::LastSlot {
            run_id: run.clone(),
        },
        read("step_d"),
        read("step_a"),
    ];
    let records = transact(&world, reads, second).await;
    let status = |record: &Match| match record {
        Match::Step { step } => format!("{} {:?}", step.step_id.0, step.status),
        Match::None => "none".to_owned(),
        record => panic!("unexpected {record:?}"),
    };
    let found: Vec<String> = records.iter().map(status).collect();
    assert_eq!(
        found,
        ["step_b, c Running", "none", "none", "step_a Running"]
    );
    let rows = "SELECT concat_ws(' ', step_id, status, right(encode(input_cbor, 'hex'), 2)) FROM workflow.workflow_steps ORDER BY step_id";
    assert_eq!(
        texts(&world, rows).await,
        [
            "step_a completed 01",
            "step_b, c completed 02",
            "step_d pending 03"
        ]
    );
    drop_storage(world).await;
}

/// Answers `lookups` and commits `writes` in one transaction of the Store.
async fn transact(world: &Storage, lookups: Vec<Lookup>, writes: Vec<Write>) -> Vec<Match> {
    struct Transaction {
        requests: VecDeque<TransactionRequest>,
        answers: Vec<TransactionAnswer>,
    }
    impl StoreTransaction for Transaction {
        fn request(&mut self) -> Option<TransactionRequest> {
            self.requests.pop_front()
        }

        fn answer(&mut self, answer: TransactionAnswer) {
            self.answers.push(answer);
        }
    }
    let changes = serde_json::from_value(json!({ "writes": writes })).unwrap();
    let mut tx = Transaction {
        requests: [
            TransactionRequest::Read { lookups },
            TransactionRequest::Commit { changes },
        ]
        .into(),
        answers: Vec::new(),
    };
    Store::serve(&world.db, &mut tx).await;
    match <[TransactionAnswer; 2]>::try_from(tx.answers) {
        Ok(
            [
                TransactionAnswer::Matches { matches },
                TransactionAnswer::Committed,
            ],
        ) => matches,
        answers => panic!("the transaction did not commit: {answers:?}"),
    }
}

/// The call that writes an event of `run`.
fn event(run: &str, event_type: &str) -> WorldCall {
    let event = match event_type {
        "run_created" => json!({
            "eventType": event_type, "specVersion": 9,
            "data": {"deploymentId": "d", "workflowName": "w", "input": "AQID"},
        }),
        _ => json!({"eventType": event_type, "specVersion": 9, "correlationId": "step_1"}),
    };
    serde_json::from_value(json!({
        "method": "events.create",
        "input": {"runId": RunId(run.into()), "event": event, "options": {}},
    }))
    .unwrap()
}

/// The statements of `text`.
fn sql(text: &str) -> Sql {
    let mut sql = Sql::new("workflow");
    sql.push(text);
    sql
}

/// The server process of the pool's one connection.
async fn backend(pool: &Pool) -> i32 {
    let connection = pool.get().await.unwrap();
    let row = connection.query_one("SELECT pg_backend_pid()", &[]).await;
    row.unwrap().get(0)
}

async fn lock(conn: &Client, key: &str) {
    let sql = "SELECT pg_advisory_lock(hashtextextended($1, 0))";
    conn.execute(sql, &[&key]).await.unwrap();
}

async fn unlock(conn: &Client, key: &str) {
    let sql = "SELECT pg_advisory_unlock(hashtextextended($1, 0))";
    conn.execute(sql, &[&key]).await.unwrap();
}

/// Drops `call` once the server process `pid` waits for a lock in it.
async fn cancel_while_waiting(call: impl Future<Output: std::fmt::Debug>, conn: &Client, pid: i32) {
    let waiting = until(
        conn,
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)",
        pid,
    );
    tokio::select! {
        result = call => panic!("the call didn't wait: {result:?}"),
        waiting = waiting => assert!(waiting, "the call never waited"),
    }
}

/// Whether the server process `pid` has no transaction open, and with it no
/// lock.
async fn released(conn: &Client, pid: i32) -> bool {
    until(
        conn,
        "SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND state LIKE 'idle in transaction%')
            AND NOT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND locktype = 'advisory')",
        pid,
    )
    .await
}

/// Whether a condition on a server process holds within a few seconds.
async fn until(conn: &Client, sql: &'static str, pid: i32) -> bool {
    for _ in 0..200 {
        let row = conn.query_one(sql, &[&pid]).await;
        if row.unwrap().get(0) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    false
}
