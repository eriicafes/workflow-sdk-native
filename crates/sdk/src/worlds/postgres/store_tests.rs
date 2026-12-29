//! The lock ticks the storage decides.

use serde_json::Value;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::WorldCall;

use crate::worlds::postgres::Config;
use crate::worlds::postgres::testing::{database_url, drop_storage, open};
use crate::worlds::postgres::world::Storage;

/// The time the lock tests' runs were created at.
const LOCK_T0: i64 = 1_742_984_105_076;

/// The lease of the lock tests' calls.
const LOCK_LEASE_MS: i64 = 60_000;

/// An `events.create` of `event` on `run`, in band at `in_band` when given.
fn create_call(run: &str, event: Value, in_band: Option<u64>) -> WorldCall {
    let options = match in_band {
        Some(count) => serde_json::json!({"inBand": true, "expectedSeqInBand": count}),
        None => serde_json::json!({}),
    };
    serde_json::from_value(serde_json::json!({"method": "events.create", "input": {
        "runId": run, "event": event, "options": options}}))
    .unwrap()
}

/// Writes an in-band event of `run` at its in-band count.
async fn write_in_band(
    world: &Storage,
    run: &str,
    event: Value,
    at: i64,
) -> Result<workflow_sdk_rs_protocol::world::EventResult, workflow_sdk_rs_protocol::world::WorldError>
{
    let call = in_band_call(world, run, event).await;
    match world.call(Timestamp(at), call).await? {
        workflow_sdk_rs_protocol::world::WorldResult::Event(result) => Ok(*result),
        other => panic!("an event result, got {other:?}"),
    }
}

/// An in-band `events.create` of `event` on `run` at its in-band count.
async fn in_band_call(world: &Storage, run: &str, event: Value) -> WorldCall {
    let seq = world
        .db
        .run_record(run)
        .await
        .ok()
        .flatten()
        .expect("the run")
        .seq_in_band;
    create_call(run, event, Some(seq))
}

/// Starts run `n` of deployment `dpl_1`.
async fn start_lock_run(world: &Storage, n: u8) -> String {
    let run = format!("wrun_01JQ8Z5K3M{n:0>16}");
    world
        .call(
            Timestamp(LOCK_T0),
            create_call(
                &run,
                serde_json::json!({"eventType": "run_created", "specVersion": 11, "data": {
                    "workflowName": "order", "deploymentId": "dpl_1", "input": "ZGV2bFtbMV0sMTAwXQ=="}}),
                None,
            ),
        )
        .await
        .unwrap();
    write_in_band(
        world,
        &run,
        serde_json::json!({"eventType": "run_started", "specVersion": 11}),
        LOCK_T0,
    )
    .await
    .unwrap();
    run
}

/// A lock call of `run` on `key` that arms the ticks the World names.
async fn lock_call(
    world: &Storage,
    run: &str,
    key: &str,
    concurrency: u64,
) -> workflow_sdk_rs_protocol::world::EventResult {
    let event = serde_json::json!({"eventType": "lock_created", "correlationId": "lock_1",
        "specVersion": 11, "data": {"key": key, "concurrency": concurrency,
        "leaseTtlMs": LOCK_LEASE_MS, "lockTicks": true}});
    write_in_band(world, run, event, LOCK_T0).await.unwrap()
}

/// Completes `run` with the World rules alone: its end commits and its
/// release is left undone, as a process that stops between them leaves it.
async fn end_without_release(world: &Storage, run: &str, at: i64) {
    let WorldCall::EventsCreate(input) = in_band_call(
        world,
        run,
        serde_json::json!({"eventType": "run_completed", "specVersion": 11, "data": {"output": "ZGV2bFs3XQ=="}}),
    )
    .await
    else {
        unreachable!()
    };
    let decision = decide_once(
        world,
        Timestamp(at),
        workflow_sdk_rs_protocol::rules::RulesCall::EventsCreate(input),
    )
    .await;
    assert!(decision.error.is_none(), "{:?}", decision.error);
    assert!(decision.reclaim_pending.is_some());
}

/// Decides `call` with the World rules alone and commits their decision
/// on the World's Store, leaving out everything a session does after it:
/// releases, lock ticks and payloads.
async fn decide_once(
    world: &Storage,
    now: Timestamp,
    call: workflow_sdk_rs_protocol::rules::RulesCall,
) -> workflow_sdk_rs_protocol::rules::RulesDecision {
    use crate::worlds::Store as _;
    let mut once = Once {
        rules: workflow_sdk_rs_core::rules::Rules::start(
            workflow_sdk_rs_protocol::rules::RulesStart {
                call,
                now,
                limits: world.db.limits.clone(),
                tag: None,
            },
        ),
        committing: false,
    };
    world.db.serve(&mut once).await;
    once.rules.into_decision().expect("the rules decided")
}

/// The rules machine as a Store transaction that commits its decision.
struct Once {
    rules: workflow_sdk_rs_core::rules::Rules,
    committing: bool,
}

impl crate::worlds::StoreTransaction for Once {
    fn request(&mut self) -> Option<workflow_sdk_rs_protocol::store::StoreRequest> {
        use workflow_sdk_rs_protocol::rules::RulesNext;
        use workflow_sdk_rs_protocol::store::{StoreCommit, StoreRequest};
        if self.committing {
            return None;
        }
        match self.rules.next() {
            RulesNext::Read { reads } => Some(StoreRequest::Read {
                reads: reads.clone(),
            }),
            RulesNext::Done { decision } => {
                self.committing = true;
                Some(StoreRequest::Commit {
                    commit: StoreCommit {
                        events: decision.events.clone(),
                        writes: decision.writes.clone(),
                        ..StoreCommit::default()
                    },
                })
            }
        }
    }

    fn answer(&mut self, answer: workflow_sdk_rs_protocol::store::StoreAnswer) {
        use workflow_sdk_rs_protocol::store::StoreAnswer;
        match answer {
            StoreAnswer::Records { records } => self
                .rules
                .send(workflow_sdk_rs_protocol::rules::RulesAnswer { answers: records })
                .unwrap(),
            StoreAnswer::Committed => {}
            other => panic!("the Store answered {other:?}"),
        }
    }
}

/// Runs the tick `id` for `dpl_1` at `at`.
async fn tick(
    world: &Storage,
    id: &str,
    at: i64,
) -> Result<
    workflow_sdk_rs_protocol::world::LockTickResult,
    workflow_sdk_rs_protocol::world::WorldError,
> {
    let call = WorldCall::LocksTick(workflow_sdk_rs_protocol::world::LocksTickInput {
        id: id.into(),
        deployment_id: "dpl_1".into(),
    });
    match world.call(Timestamp(at), call).await? {
        workflow_sdk_rs_protocol::world::WorldResult::LockTick(result) => Ok(result),
        other => panic!("a lock tick result, got {other:?}"),
    }
}

/// How each lock call of `run` ended, by correlation ID.
async fn closed_calls(world: &Storage) -> Vec<(String, Option<String>)> {
    let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT run_id, closed_reason FROM {}.workflow_lock_calls ORDER BY run_id",
        crate::worlds::postgres::schema::ident(&world.db.schema)
    )))
    .fetch_all(&world.db.pool)
    .await
    .unwrap();
    rows.iter()
        .map(|row| (sqlx::Row::get(row, 0), sqlx::Row::get(row, 1)))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_call_is_answered_with_its_tick() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "tick_named", Config::default()).await;
    let a = start_lock_run(&world, 1).await;
    let b = start_lock_run(&world, 2).await;
    let held = lock_call(&world, &a, "db", 1).await;
    assert_eq!(
        held.event.as_ref().unwrap().kind.event_type().as_str(),
        "lock_acquired"
    );
    assert!(held.lock_tick.is_none(), "nobody waits");
    let waiting = lock_call(&world, &b, "db", 1).await;
    assert_eq!(
        waiting.event.as_ref().unwrap().kind.event_type().as_str(),
        "lock_created"
    );
    let named = waiting.lock_tick.expect("b waits");
    assert_eq!(
        named.id,
        workflow_sdk_rs_core::session::lock_tick_id("", "dpl_1", "db")
    );
    assert!(
        named.id.len() <= 256
            && named
                .id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b":_-".contains(&b)),
        "{}",
        named.id
    );
    // When a's lease runs out.
    assert_eq!(named.at, Timestamp(LOCK_T0 + LOCK_LEASE_MS));
    // A tick the World did not name is refused for good.
    let unknown = tick(&world, "lk:unknown", LOCK_T0).await.unwrap_err();
    assert_eq!(
        unknown.code,
        workflow_sdk_rs_protocol::world::WorldErrorCode::InvalidArgument
    );
    drop_storage(world).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tick_hands_on_the_slot_of_a_run_that_ended() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(
        &url,
        "tick_ended",
        Config {
            max_run_end_records: Some(0),
            ..Config::default()
        },
    )
    .await;
    let a = start_lock_run(&world, 1).await;
    let b = start_lock_run(&world, 2).await;
    lock_call(&world, &a, "db", 1).await;
    let id = lock_call(&world, &b, "db", 1).await.lock_tick.unwrap().id;
    end_without_release(&world, &a, LOCK_T0 + 10).await;

    // Nothing else is written: the tick finds a's run ended, closes its
    // call and hands its slot to b.
    let result = tick(&world, &id, LOCK_T0 + 20).await.unwrap();
    assert_eq!(result.lock_handoffs.len(), 1, "{result:?}");
    assert_eq!(result.lock_handoffs[0].run_id.0, b);
    assert_eq!(
        result.lock_handoffs[0].workflow_name.as_deref(),
        Some("order")
    );
    assert_eq!(
        closed_calls(&world).await,
        [(a, Some("reclaimed".to_owned())), (b, None)]
    );
    // b is handed the slot and hasn't claimed it: the tick names itself
    // again.
    assert!(result.next.is_some_and(|next| next.id == id));
    drop_storage(world).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tick_reclaims_a_lease_that_ran_out() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "tick_lease", Config::default()).await;
    let a = start_lock_run(&world, 1).await;
    let b = start_lock_run(&world, 2).await;
    lock_call(&world, &a, "db", 1).await;
    let id = lock_call(&world, &b, "db", 1).await.lock_tick.unwrap().id;

    // Before the lease runs out the tick hands nothing on, and names
    // itself again for when it does.
    let early = tick(&world, &id, LOCK_T0 + 1_000).await.unwrap();
    assert!(early.lock_handoffs.is_empty());
    assert_eq!(
        early.next.map(|next| next.at),
        Some(Timestamp(LOCK_T0 + LOCK_LEASE_MS))
    );
    let due = tick(&world, &id, LOCK_T0 + LOCK_LEASE_MS).await.unwrap();
    assert_eq!(due.lock_handoffs.len(), 1);
    assert_eq!(due.lock_handoffs[0].run_id.0, b);
    assert_eq!(due.lock_handoffs[0].fencing_token, 2);
    assert_eq!(
        closed_calls(&world).await,
        [(a, Some("expired".to_owned())), (b, None)]
    );
    drop_storage(world).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_processes_ticking_at_once_hand_a_slot_on_once() {
    let Some(url) = database_url() else {
        return;
    };
    let config = Config {
        max_run_end_records: Some(0),
        ..Config::default()
    };
    let world = open(&url, "tick_twice", config.clone()).await;
    let other = Storage::connect(&Config {
        connection_string: url.clone(),
        max_pool_size: 4,
        schema: world.db.schema.clone(),
        spec_version: 9,
        ..config
    })
    .await
    .unwrap();
    let a = start_lock_run(&world, 1).await;
    let b = start_lock_run(&world, 2).await;
    lock_call(&world, &a, "db", 1).await;
    let id = lock_call(&world, &b, "db", 1).await.lock_tick.unwrap().id;
    end_without_release(&world, &a, LOCK_T0 + 10).await;
    let (first, second) = tokio::join!(
        tick(&world, &id, LOCK_T0 + 20),
        tick(&other, &id, LOCK_T0 + 20)
    );
    let handoffs = first.unwrap().lock_handoffs.len() + second.unwrap().lock_handoffs.len();
    assert_eq!(handoffs, 1, "one of the two ticks hands the slot on");
    other.db.pool.close().await;
    drop_storage(world).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tick_past_max_run_end_records_goes_on_at_once() {
    let Some(url) = database_url() else {
        return;
    };
    const HOLDERS: u8 = 4;
    let world = open(
        &url,
        "tick_crowded",
        Config {
            max_run_end_records: Some(1),
            ..Config::default()
        },
    )
    .await;
    let mut holders = Vec::new();
    for n in 1..=HOLDERS {
        let run = start_lock_run(&world, n).await;
        lock_call(&world, &run, "db", u64::from(HOLDERS)).await;
        holders.push(run);
    }
    // As many waiters as holders, so calls stay queued while the ticks
    // close the holders' calls one by one.
    let mut waiters = Vec::new();
    let mut id = String::new();
    for n in 1..=HOLDERS {
        let run = start_lock_run(&world, 20 + n).await;
        id = lock_call(&world, &run, "db", u64::from(HOLDERS))
            .await
            .lock_tick
            .unwrap()
            .id;
        waiters.push(run);
    }
    for holder in &holders {
        end_without_release(&world, holder, LOCK_T0 + 10).await;
    }
    // One decision of the rules closes what fits its limit and names the
    // next tick at now.
    let at = Timestamp(LOCK_T0 + 20);
    let decision = decide_once(
        &world,
        at,
        workflow_sdk_rs_protocol::rules::RulesCall::LocksTick(
            workflow_sdk_rs_protocol::world::LocksTickInput {
                id: id.clone(),
                deployment_id: "dpl_1".into(),
            },
        ),
    )
    .await;
    let Some(workflow_sdk_rs_protocol::world::WorldResult::LockTick(first)) = decision.result
    else {
        panic!("a lock tick result");
    };
    assert_eq!(first.next.map(|next| next.at), Some(at));
    let closed = closed_calls(&world).await;
    assert!(
        closed.iter().filter(|(_, reason)| reason.is_some()).count() < usize::from(HOLDERS),
        "{closed:?}"
    );
    // The World's tick goes on straight away until every ended run's call
    // is closed.
    let result = tick(&world, &id, at.0).await.unwrap();
    let closed = closed_calls(&world).await;
    for holder in &holders {
        assert!(
            closed.contains(&(holder.clone(), Some("reclaimed".to_owned()))),
            "{closed:?}"
        );
    }
    let mut handed: Vec<_> = first
        .lock_handoffs
        .iter()
        .chain(&result.lock_handoffs)
        .map(|handoff| handoff.run_id.0.clone())
        .collect();
    handed.sort();
    assert_eq!(handed, waiters);
    assert!(
        result.next.as_ref().is_none_or(|next| next.at > at),
        "{result:?}"
    );
    drop_storage(world).await;
}
