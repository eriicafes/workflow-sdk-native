//! The run delivery leases, job lock renewal and in-process dedup, on the
//! database `DATABASE_URL` names, each test in schemas of its own; the
//! database tests are skipped when it names none.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde_json::json;
use sqlx::Row;

use crate::worlds::postgres::leases::{
    Claim, Continuation, JobLocks, LeftJob, LeftKind, LockPolicy, RunLeases,
};
use crate::worlds::postgres::queue::{COMPLETED_IDEMPOTENCY_CACHE_LIMIT, Dedup};
use crate::worlds::postgres::{Config, PostgresWorld};

const TASK: &str = "workflow_flows";

/// A World without workers in schemas of its own, or `None` without
/// `DATABASE_URL`.
async fn world(name: &str) -> Option<PostgresWorld> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let url = std::env::var("DATABASE_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())?;
    let id = format!(
        "{}_{}_{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let config = Config {
        connection_string: url,
        max_pool_size: 4,
        schema: format!("lt_{id}"),
        graphile_schema: format!("lg_{id}"),
        skip_workers: true,
        ..Config::default()
    };
    Some(PostgresWorld::connect(config).await.unwrap())
}

fn leases(world: &PostgresWorld) -> RunLeases {
    let config = world.config();
    RunLeases::new(
        world.pool().clone(),
        &config.graphile_schema,
        &config.schema,
    )
}

fn locks(world: &PostgresWorld) -> JobLocks {
    let config = world.config();
    JobLocks::new(
        world.pool().clone(),
        &config.graphile_schema,
        &config.schema,
    )
}

/// Adds a job of the flows task, returning its ID.
async fn add_job(world: &PostgresWorld, key: &str) -> i64 {
    let graphile = &world.config().graphile_schema;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT (\"{graphile}\".add_job($1, $2::json, job_key => $3)).id"
    )))
    .bind(TASK)
    .bind(json!({ "key": key }))
    .bind(key)
    .fetch_one(world.pool())
    .await
    .unwrap()
    .get(0)
}

/// Locks a job for `worker`, as taken `ago` before now.
async fn lock_job(world: &PostgresWorld, job: i64, worker: &str, ago: Duration) {
    let graphile = &world.config().graphile_schema;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE \"{graphile}\"._private_jobs SET locked_by = $2, locked_at = now() - make_interval(secs => $3) WHERE id = $1"
    )))
    .bind(job)
    .bind(worker)
    .bind(ago.as_secs_f64())
    .execute(world.pool())
    .await
    .unwrap();
}

async fn delete_job(world: &PostgresWorld, job: i64) {
    let graphile = &world.config().graphile_schema;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM \"{graphile}\"._private_jobs WHERE id = $1"
    )))
    .bind(job)
    .execute(world.pool())
    .await
    .unwrap();
}

/// The keys of the jobs waiting, in order.
async fn job_keys(world: &PostgresWorld) -> Vec<String> {
    let graphile = &world.config().graphile_schema;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT key FROM \"{graphile}\"._private_jobs WHERE key IS NOT NULL ORDER BY key"
    )))
    .fetch_all(world.pool())
    .await
    .unwrap()
    .iter()
    .map(|row| row.get(0))
    .collect()
}

async fn owner(world: &PostgresWorld, run: &str) -> Option<i64> {
    let schema = &world.config().schema;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT owner_job_id FROM \"{schema}\".workflow_run_delivery_leases WHERE run_id = $1"
    )))
    .bind(run)
    .fetch_optional(world.pool())
    .await
    .unwrap()
    .map(|row| row.get(0))
}

fn left(key: &str) -> LeftJob {
    LeftJob {
        task: TASK.into(),
        payload: json!({ "key": key }),
        job_key: Some(key.into()),
        max_attempts: Some(3),
    }
}

async fn drop_world(world: PostgresWorld) {
    let config = world.config().clone();
    for schema in [&config.schema, &config.graphile_schema] {
        let _ = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA IF EXISTS \"{schema}\" CASCADE"
        )))
        .execute(world.pool())
        .await;
    }
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_has_one_owner_and_its_release_re_adds_what_was_left() {
    let Some(world) = world("owner").await else {
        return;
    };
    let leases = leases(&world);
    let first = add_job(&world, "first").await;
    let second = add_job(&world, "second").await;
    let third = add_job(&world, "third").await;
    lock_job(&world, first, "w1", Duration::ZERO).await;
    let claim = |job, key, kind| {
        let leases = leases.clone();
        async move {
            leases
                .claim("wrun_a", job, &left(key), kind, false)
                .await
                .unwrap()
        }
    };
    assert_eq!(claim(first, "first", LeftKind::Wake).await, Claim::Owner);
    assert_eq!(claim(first, "first", LeftKind::Wake).await, Claim::Owner);
    assert_eq!(claim(second, "wake", LeftKind::Wake).await, Claim::Left);
    assert_eq!(
        claim(third, "deferred", LeftKind::Deferred).await,
        Claim::Left
    );
    delete_job(&world, second).await;
    delete_job(&world, third).await;
    // The owner takes the wake left on its lease.
    let wake = leases.take_wake("wrun_a", first, "w1").await.unwrap();
    assert_eq!(wake.and_then(|wake| wake.job_key).as_deref(), Some("wake"));
    assert!(
        leases
            .take_wake("wrun_a", first, "w1")
            .await
            .unwrap()
            .is_none()
    );
    // Another worker cannot release it.
    leases.release("wrun_a", first, "w2").await.unwrap();
    assert_eq!(owner(&world, "wrun_a").await, Some(first));
    leases.release("wrun_a", first, "w1").await.unwrap();
    assert_eq!(owner(&world, "wrun_a").await, None);
    assert_eq!(job_keys(&world).await, ["deferred", "first"]);
    drop_world(world).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lease_whose_owner_is_gone_is_taken_or_recovered() {
    let Some(world) = world("orphans").await else {
        return;
    };
    let leases = leases(&world);
    let gone = add_job(&world, "gone").await;
    assert_eq!(
        leases
            .claim("wrun_b", gone, &left("gone"), LeftKind::Wake, false)
            .await
            .unwrap(),
        Claim::Owner
    );
    delete_job(&world, gone).await;
    let next = add_job(&world, "next").await;
    assert_eq!(
        leases
            .claim("wrun_b", next, &left("next"), LeftKind::Wake, false)
            .await
            .unwrap(),
        Claim::Owner
    );
    assert_eq!(owner(&world, "wrun_b").await, Some(next));

    let lost = add_job(&world, "lost").await;
    let waiting = add_job(&world, "waiting").await;
    leases
        .claim("wrun_c", lost, &left("lost"), LeftKind::Wake, false)
        .await
        .unwrap();
    leases
        .claim(
            "wrun_c",
            waiting,
            &left("waiting"),
            LeftKind::Deferred,
            false,
        )
        .await
        .unwrap();
    delete_job(&world, lost).await;
    delete_job(&world, waiting).await;
    assert_eq!(leases.recover_orphans().await.unwrap(), (1, 1));
    assert_eq!(owner(&world, "wrun_c").await, None);
    assert!(job_keys(&world).await.contains(&"waiting".to_owned()));
    drop_world(world).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_handoff_moves_the_lease_to_its_continuation() {
    let Some(world) = world("handoff").await else {
        return;
    };
    let leases = leases(&world);
    let job = add_job(&world, "current").await;
    lock_job(&world, job, "w1", Duration::ZERO).await;
    leases
        .claim("wrun_d", job, &left("current"), LeftKind::Wake, false)
        .await
        .unwrap();
    let continuation = Continuation {
        task: TASK.into(),
        payload: json!({ "key": "continued" }),
        job_key: Some("continued".into()),
        job_key_mode: "replace",
        max_attempts: 3,
        priority: None,
        run_at: None,
    };
    assert!(
        !leases
            .handoff("wrun_d", job, "w2", &continuation)
            .await
            .unwrap()
    );
    assert!(
        leases
            .handoff("wrun_d", job, "w1", &continuation)
            .await
            .unwrap()
    );
    let continued = owner(&world, "wrun_d").await.unwrap();
    assert_ne!(continued, job);
    assert!(job_keys(&world).await.contains(&"continued".to_owned()));
    drop_world(world).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn locks_are_renewed_swept_and_acknowledged_by_their_holder() {
    let Some(world) = world("locks").await else {
        return;
    };
    let locks = locks(&world);
    let job = add_job(&world, "locked").await;
    lock_job(&world, job, "w1", Duration::from_secs(3600)).await;
    assert!(!locks.renew(job, "w2").await.unwrap());
    assert!(locks.renew(job, "w1").await.unwrap());
    let tasks = [TASK.to_owned()];
    let policy = LockPolicy::All(Duration::from_secs(60));
    assert_eq!(
        locks.sweep(policy, &tasks).await.unwrap(),
        0,
        "just renewed"
    );
    lock_job(&world, job, "w1", Duration::from_secs(3600)).await;
    // Under the default policy only jobs owning a lease, of registered
    // workers, are swept.
    let runs = LockPolicy::RunLeases(Duration::from_secs(60));
    assert_eq!(locks.sweep(runs, &tasks).await.unwrap(), 0);
    locks.register(&["w1".to_owned()]).await.unwrap();
    leases(&world)
        .claim("wrun_e", job, &left("locked"), LeftKind::Wake, false)
        .await
        .unwrap();
    assert_eq!(locks.sweep(runs, &tasks).await.unwrap(), 1);
    assert!(
        !locks.acknowledge(job, "w1").await.unwrap(),
        "its lock was released"
    );
    lock_job(&world, job, "w2", Duration::ZERO).await;
    assert!(locks.acknowledge(job, "w2").await.unwrap());
    assert!(job_keys(&world).await.is_empty());
    locks.cleanup().await.unwrap();
    drop_world(world).await;
}

#[test]
fn lock_policies_follow_job_lock_stale_seconds() {
    assert_eq!(
        LockPolicy::of(None),
        LockPolicy::RunLeases(Duration::from_secs(300))
    );
    assert_eq!(LockPolicy::of(Some(0)), LockPolicy::Off);
    let all = LockPolicy::of(Some(8));
    assert_eq!(all, LockPolicy::All(Duration::from_secs(8)));
    assert_eq!(all.renew_interval(), Some(Duration::from_secs(2)));
    assert_eq!(all.sweep_interval(), Some(Duration::from_secs(4)));
    assert_eq!(LockPolicy::Off.renew_interval(), None);
}

#[test]
fn completed_keys_are_kept_up_to_the_cache_limit() {
    let dedup = Dedup::default();
    for index in 0..=COMPLETED_IDEMPOTENCY_CACHE_LIMIT {
        dedup.complete(&format!("key{index}"));
    }
    assert!(!dedup.completed("key0"), "the oldest is forgotten");
    assert!(dedup.completed("key1"));
    dedup.complete("key1");
    dedup.complete("another");
    assert!(dedup.completed("key1"), "completing again refreshes a key");
    assert!(!dedup.completed("key2"));
}
