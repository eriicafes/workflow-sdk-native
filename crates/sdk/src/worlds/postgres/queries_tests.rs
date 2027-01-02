//! The World's queries without named prepared statements, and the retention
//! sweep's ticks.

use serde_json::json;
use time::{Duration, OffsetDateTime};

use crate::worlds::postgres::config::Settings;
use crate::worlds::postgres::statement::statement;
use crate::worlds::postgres::testing::{database_url, schema};
use crate::worlds::postgres::world::next_sweep;
use crate::worlds::postgres::{Config, PostgresWorld};

/// A World without workers whose pool has one connection, beside the one that
/// listens.
async fn world(name: &str, prepared_statements: bool) -> Option<PostgresWorld> {
    let url = database_url()?;
    let config = Config {
        connection_string: Some(url.clone()),
        direct_connection_string: Some(url),
        max_pool_size: Some(1),
        prepared_statements: Some(prepared_statements),
        schema: Some(schema(name)),
        graphile_schema: Some(schema("graphile")),
        skip_workers: true,
        ..Config::default()
    };
    Some(
        PostgresWorld::connect(Settings::new(config).unwrap())
            .await
            .unwrap(),
    )
}

async fn drop_world(world: PostgresWorld) {
    let config = world.config();
    for schema in [&config.schema, &config.graphile_schema] {
        let _ = world
            .pool()
            .get()
            .await
            .unwrap()
            .batch_execute(&format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"))
            .await;
    }
    world.close().await;
}

/// Without prepared statements a query leaves no named statement on its
/// connection, in a transaction or outside of one.
#[tokio::test(flavor = "multi_thread")]
async fn queries_without_prepared_statements_leave_none() {
    for prepared in [true, false] {
        let Some(world) = world("prepared", prepared).await else {
            return;
        };
        let row = world
            .queries()
            .fetch_one(
                statement("SELECT $1::int4, $2::jsonb->>'a'")
                    .bind(1)
                    .bind(&json!({"a": "b"})),
            )
            .await
            .unwrap();
        assert_eq!((row.get::<_, i32>(0), row.get::<_, &str>(1)), (1, "b"));
        let mut tx = world.queries().begin().await.unwrap();
        let one = tx.fetch_optional(statement("SELECT $1::text").bind("one"));
        assert_eq!(one.await.unwrap().unwrap().get::<_, &str>(0), "one");
        tx.abort().await;
        let named = "SELECT count(*) FROM pg_prepared_statements WHERE name <> ''";
        let named = world.queries().fetch_one(statement(named)).await.unwrap();
        assert_eq!(named.get::<_, i64>(0) > 0, prepared);
        drop_world(world).await;
    }
}

/// A statement prepared before a column changed its type runs after it, and a
/// transaction's runs on its next attempt.
#[tokio::test(flavor = "multi_thread")]
async fn statements_outlive_a_change_of_their_columns() {
    let Some(world) = world("altered", true).await else {
        return;
    };
    let table = format!("\"{}\".altered", world.config().schema);
    let execute = async |sql: String| {
        let connection = world.pool().get().await.unwrap();
        connection.batch_execute(&sql).await.unwrap();
    };
    let select = || statement(format!("SELECT a FROM {table}"));
    execute(format!(
        "CREATE TABLE {table} (a int4); INSERT INTO {table} VALUES (1)"
    ))
    .await;
    world.queries().fetch_one(select()).await.unwrap();

    execute(format!("ALTER TABLE {table} ALTER a TYPE text")).await;
    let row = world.queries().fetch_one(select()).await.unwrap();
    assert_eq!(row.get::<_, &str>(0), "1");

    execute(format!(
        "ALTER TABLE {table} ALTER a TYPE int8 USING a::int8"
    ))
    .await;
    let mut tx = world.queries().begin().await.unwrap();
    let error = tx.fetch_all(select()).await.unwrap_err();
    assert!(error.is_stale_plan(), "{error}");
    tx.abort().await;
    let mut tx = world.queries().begin().await.unwrap();
    let rows = tx.fetch_all(select()).await.unwrap();
    assert_eq!(rows[0].get::<_, i64>(0), 1);
    tx.abort().await;
    drop_world(world).await;
}

/// A tick adds one job, whichever process adds it first.
#[tokio::test(flavor = "multi_thread")]
async fn a_tick_adds_one_sweep() {
    let Some(world) = world("tick", true).await else {
        return;
    };
    let tick = OffsetDateTime::from_unix_timestamp(1_767_225_600).unwrap();
    let next = tick + Duration::minutes(5);
    for tick in [tick, tick, next, tick] {
        world.jobs().add_cron("sweep", tick).await.unwrap();
    }
    let graphile = &world.config().graphile_schema;
    let rows = world.pool().get().await.unwrap().query(&format!(
        "SELECT payload::text, max_attempts::int4, extract(epoch FROM run_at)::int8 FROM \"{graphile}\"._private_jobs ORDER BY run_at"
    ), &[])
    .await
    .unwrap();
    let jobs: Vec<(serde_json::Value, i32, i64)> = rows
        .iter()
        .map(|row| {
            let payload = row.get::<_, String>(0);
            (
                serde_json::from_str(&payload).unwrap(),
                row.get(1),
                row.get(2),
            )
        })
        .collect();
    let job = |ts: &str, at: OffsetDateTime| {
        let payload = serde_json::json!({"_cron": {"ts": ts, "backfilled": false}});
        (payload, 1, at.unix_timestamp())
    };
    assert_eq!(
        jobs,
        [
            job("2026-01-01T00:00:00.000Z", tick),
            job("2026-01-01T00:05:00.000Z", next)
        ]
    );
    drop_world(world).await;
}

#[test]
fn sweeps_run_every_5_minutes_on_the_clock() {
    let tick = OffsetDateTime::from_unix_timestamp(1_767_225_600).unwrap();
    let next = tick + Duration::minutes(5);
    assert_eq!(next_sweep(tick), next);
    assert_eq!(next_sweep(tick + Duration::milliseconds(1_500)), next);
    assert_eq!(next_sweep(next - Duration::milliseconds(1)), next);
}
