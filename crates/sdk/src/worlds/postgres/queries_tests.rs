//! The World's queries without named prepared statements, and the retention
//! sweep's ticks.

use sqlx::Row;
use time::{Duration, OffsetDateTime};

use crate::worlds::postgres::config::Settings;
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
        let _ = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"
        )))
        .execute(world.pool())
        .await;
    }
    world.close().await;
}

/// Without prepared statements a query runs in a transaction of its own, and
/// leaves no named statement on its connection.
#[tokio::test(flavor = "multi_thread")]
async fn queries_without_prepared_statements_run_in_a_transaction() {
    for prepared in [true, false] {
        let Some(world) = world("prepared", prepared).await else {
            return;
        };
        world
            .queries()
            .fetch_one(sqlx::query("SELECT $1::int").bind(1))
            .await
            .unwrap();
        // Postgres refuses a cursor outside a transaction block.
        let cursor = sqlx::query("DECLARE one CURSOR FOR SELECT 1");
        assert_eq!(world.queries().fetch_all(cursor).await.is_err(), prepared);
        let named = sqlx::raw_sql("SELECT count(*) FROM pg_prepared_statements WHERE name <> ''")
            .fetch_one(world.pool())
            .await
            .unwrap();
        assert_eq!(named.get::<i64, _>(0) > 0, prepared);
        drop_world(world).await;
    }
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
    let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT payload::text, max_attempts::int4, extract(epoch FROM run_at)::int8 FROM \"{graphile}\"._private_jobs ORDER BY run_at"
    )))
    .fetch_all(world.pool())
    .await
    .unwrap();
    let jobs: Vec<(serde_json::Value, i32, i64)> = rows
        .iter()
        .map(|row| {
            let payload = row.get::<String, _>(0);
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
