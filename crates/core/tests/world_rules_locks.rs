//! The World rules' lock ticks and per-World limits, played through the
//! machine with the in-memory World: `locks.tick`, `maxLockWaiters`,
//! `maxLockConcurrency`, and `maxRunEndRecords` with `runs.reclaim`.

#[allow(dead_code)]
mod memory_world;

use serde_json::{Value, json};
use workflow_sdk_rs_core::protocol::event::EventKind;
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::rules::{
    LockEntryStatus, LockTickRecord, RulesCall, RulesDecision, RunsReclaimParams,
};
use workflow_sdk_rs_core::protocol::status::Status;
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::world::{
    EventResult, LocksTickInput, WorldCall, WorldErrorCode, WorldResult,
};

use memory_world::MemoryWorld;

const T0: i64 = 1_742_984_105_076;
const LEASE_MS: i64 = 60_000;
const TICK: &str = "lk:db";

#[test]
fn a_tick_expires_a_lease_and_hands_the_slot_to_the_queue_head() {
    let mut store = MemoryWorld::default();
    let a = start(&mut store, 1);
    let b = start(&mut store, 2);
    assert_eq!(
        lock(&mut store, &a, "db", 1, T0)
            .event
            .unwrap()
            .kind
            .event_type()
            .as_str(),
        "lock_acquired"
    );
    assert_eq!(
        lock(&mut store, &b, "db", 1, T0)
            .event
            .unwrap()
            .kind
            .event_type()
            .as_str(),
        "lock_created"
    );
    name_tick(&mut store);

    // Before the lease runs out the tick changes nothing and names itself
    // again for when it does.
    let early = store.decide(Timestamp(T0 + 1_000), tick("dpl_1"));
    assert!(early.writes.is_empty());
    let result = tick_result(&early);
    assert!(result.lock_handoffs.is_empty());
    let next = result.next.expect("b still waits");
    assert_eq!(next.id, TICK);
    assert_eq!(next.at, Timestamp(T0 + LEASE_MS));

    // Once it ran out, the tick closes a's call and hands its slot to b.
    let due = store.decide(Timestamp(T0 + LEASE_MS), tick("dpl_1"));
    let result = tick_result(&due);
    assert_eq!(result.lock_handoffs.len(), 1);
    assert_eq!(result.lock_handoffs[0].run_id.0, b);
    assert_eq!(result.lock_handoffs[0].fencing_token, 2);
    let closed = store.lock_calls[&(a.clone(), "lock_1".into())]
        .closed
        .clone()
        .expect("a's call ended");
    assert_eq!(closed.reason.as_str(), "expired");
    // b is granted and has not claimed: it still waits, so the tick names
    // itself again.
    assert!(result.next.is_some());
    // Another deployment has no calls waiting on the key.
    assert!(
        tick_result(&store.decide_only(Timestamp(T0 + LEASE_MS), tick("dpl_2")))
            .next
            .is_none()
    );
}

#[test]
fn a_tick_with_nobody_waiting_names_no_next_tick() {
    let mut store = MemoryWorld::default();
    let a = start(&mut store, 1);
    lock(&mut store, &a, "db", 1, T0);
    name_tick(&mut store);
    let decision = store.decide(Timestamp(T0 + 1_000), tick("dpl_1"));
    let result = tick_result(&decision);
    assert!(result.lock_handoffs.is_empty());
    assert!(result.next.is_none());
}

#[test]
fn a_tick_the_world_did_not_name_is_refused() {
    let store = MemoryWorld::default();
    let unknown = store.decide_only(Timestamp(T0), tick("dpl_1"));
    assert_eq!(
        unknown.error.expect("refused").code,
        WorldErrorCode::InvalidArgument
    );
    let malformed = store.decide_only(
        Timestamp(T0),
        RulesCall::LocksTick(LocksTickInput {
            id: "lk db".into(),
            deployment_id: "dpl_1".into(),
        }),
    );
    let error = malformed.error.expect("refused");
    assert_eq!(error.code, WorldErrorCode::InvalidArgument);
    assert!(malformed.writes.is_empty());
}

#[test]
fn a_tick_hands_on_the_slot_of_a_run_that_ended() {
    let mut store = MemoryWorld::default();
    // The run's end releases nothing itself, leaving its slot held.
    store.limits.max_run_end_records = Some(0);
    let a = start(&mut store, 1);
    let b = start(&mut store, 2);
    lock(&mut store, &a, "db", 1, T0);
    lock(&mut store, &b, "db", 1, T0);
    let (ended, decision) = end(&mut store, &a, T0 + 10);
    assert!(ended.lock_handoffs.is_empty());
    assert_eq!(decision.reclaim_pending, Some(RunId(a.clone())));
    name_tick(&mut store);

    let result = tick_result(&store.decide(Timestamp(T0 + 20), tick("dpl_1")));
    assert_eq!(result.lock_handoffs.len(), 1);
    assert_eq!(result.lock_handoffs[0].run_id.0, b);
    let closed = store.lock_calls[&(a.clone(), "lock_1".into())]
        .closed
        .clone()
        .expect("a's call ended");
    assert_eq!(closed.reason.as_str(), "reclaimed");

    // The reclaim then finds the call closed and has nothing left.
    let reclaim = store.decide(Timestamp(T0 + 30), reclaim_call(&a));
    assert_eq!(reclaim.result, Some(WorldResult::Done));
    assert!(reclaim.reclaim_pending.is_none());
    assert!(reclaim.lock_handoffs.is_empty());
}

#[test]
fn a_crowded_tick_closes_what_fits_and_drains_over_later_ticks() {
    let unbounded = drained_tick(None);
    for limit in [0, 1, 3, 4] {
        assert_eq!(drained_tick(Some(limit)), unbounded, "limit {limit}");
    }
}

/// Fills the key `db` with six holders of runs that end without releasing
/// their calls and six queued waiters, then ticks it at one time until the
/// tick names no next tick at now, with `limit` for the ticks. Checks that
/// each tick writes no more than the limit, and at least closes one call,
/// and returns the key, the calls, the slots handed on and the last next
/// tick.
fn drained_tick(limit: Option<u32>) -> Value {
    const SLOTS: u8 = 6;
    let mut store = MemoryWorld::default();
    store.limits.max_run_end_records = Some(0);
    let holders: Vec<String> = (1..=SLOTS).map(|n| start(&mut store, n)).collect();
    for holder in &holders {
        lock(&mut store, holder, "db", u64::from(SLOTS), T0);
    }
    for n in 1..=SLOTS {
        let waiter = start(&mut store, 20 + n);
        lock(&mut store, &waiter, "db", u64::from(SLOTS), T0);
    }
    for holder in &holders {
        let (_, decision) = end(&mut store, holder, T0 + 10);
        assert_eq!(decision.reclaim_pending, Some(RunId(holder.clone())));
    }
    name_tick(&mut store);
    store.limits.max_run_end_records = limit;

    let now = Timestamp(T0 + 20);
    let open = |store: &MemoryWorld| {
        store
            .lock_calls
            .values()
            .filter(|call| call.closed.is_none() && holders.contains(&call.run_id.0))
            .count()
    };
    let mut handoffs = Vec::new();
    let mut ticks = 0;
    let next = loop {
        let before = open(&store);
        let decision = store.decide(now, tick("dpl_1"));
        ticks += 1;
        if let Some(limit) = limit {
            assert!(
                decision.writes.len() <= (limit as usize).max(2),
                "{} writes over {limit}",
                decision.writes.len()
            );
        }
        assert!(open(&store) < before, "the tick closed a call");
        let result = tick_result(&decision);
        handoffs.extend(result.lock_handoffs);
        match result.next {
            Some(next) if next.at == now => {
                assert!(open(&store) > 0, "a tick at now while calls are left");
            }
            next => break next,
        }
    };
    assert_eq!(open(&store), 0);
    let expected_ticks = match limit {
        None => 1,
        Some(limit) => usize::from(SLOTS).div_ceil((limit as usize).saturating_sub(1).max(1)),
    };
    assert_eq!(ticks, expected_ticks);
    json!({
        "lockKey": serde_json::to_value(&store.lock_keys[&("db".into(), String::new())]).unwrap(),
        "lockCalls": serde_json::to_value(store.lock_calls.values().collect::<Vec<_>>()).unwrap(),
        "handoffs": serde_json::to_value(handoffs).unwrap(),
        "next": serde_json::to_value(next).unwrap(),
    })
}

#[test]
fn a_call_beyond_the_most_waiters_fails() {
    let mut store = MemoryWorld::default();
    store.limits.max_lock_waiters = Some(1);
    let a = start(&mut store, 1);
    let b = start(&mut store, 2);
    let c = start(&mut store, 3);
    lock(&mut store, &a, "db", 1, T0);
    assert_eq!(
        lock(&mut store, &b, "db", 1, T0)
            .event
            .unwrap()
            .kind
            .event_type()
            .as_str(),
        "lock_created"
    );
    let full = lock(&mut store, &c, "db", 1, T0);
    let EventKind::LockFailed(data) = full.event.clone().unwrap().kind else {
        panic!("lock_failed, got {:?}", full.event.as_ref().unwrap().kind);
    };
    assert_eq!(data.reason, "waitlist_full");
}

#[test]
fn a_call_asking_for_too_much_concurrency_fails_in_band() {
    let mut store = MemoryWorld::default();
    store.limits.max_lock_concurrency = Some(4);
    let a = start(&mut store, 1);
    let before = store.runs[&a].seq_in_band;
    let refused = lock(&mut store, &a, "db", 5, T0);
    let EventKind::LockFailed(data) = refused.event.clone().unwrap().kind else {
        panic!(
            "lock_failed, got {:?}",
            refused.event.as_ref().unwrap().kind
        );
    };
    assert_eq!(data.reason, "concurrency_too_high");
    assert_eq!(data.max_concurrency, Some(4));
    assert_eq!(data.concurrency, Some(5));
    assert_eq!(refused.allocated, Some(1));
    assert_eq!(store.runs[&a].seq_in_band, before + 1);
    // The key was never touched.
    assert!(store.lock_keys.is_empty());
    assert!(store.lock_calls.is_empty());
    // At the maximum, the call holds.
    let held = lock_as(&mut store, &a, "lock_2", "db", 4, T0);
    assert_eq!(
        held.event.as_ref().unwrap().kind.event_type().as_str(),
        "lock_acquired"
    );
}

#[test]
fn a_run_end_releases_what_fits_and_reclaims_the_rest() {
    // The same run ended with and without the limit leaves the same
    // records once every reclaim has run.
    let unbounded = ended_run_records(None);
    let bounded = ended_run_records(Some(3));
    assert_eq!(bounded, unbounded);
}

#[test]
fn a_reclaim_is_idempotent_and_survives_a_lost_race() {
    let mut store = MemoryWorld::default();
    store.limits.max_run_end_records = Some(2);
    let (a, waiters) = holder_with_waiters(&mut store, 3);
    hooks(&mut store, &a, 2);
    let (ended, decision) = end(&mut store, &a, T0 + 10);
    assert_eq!(decision.reclaim_pending, Some(RunId(a.clone())));

    // Two reclaims decide from the same records; one commits, the other
    // loses its race and decides again, from the records as they are now.
    let now = Timestamp(T0 + 20);
    let first = store.decide_only(now, reclaim_call(&a));
    let second = store.decide_only(now, reclaim_call(&a));
    assert_eq!(first, second);
    store.commit(&first);
    let mut handed: Vec<String> = ended
        .lock_handoffs
        .iter()
        .chain(&first.lock_handoffs)
        .map(|handoff| handoff.run_id.0.clone())
        .collect();
    let mut pending = first.reclaim_pending.clone();
    let mut rounds = 1;
    while pending.is_some() {
        let next = store.decide(now, reclaim_call(&a));
        assert!(next.writes.len() <= 2, "{:?}", next.writes);
        handed.extend(
            next.lock_handoffs
                .iter()
                .map(|handoff| handoff.run_id.0.clone()),
        );
        pending = next.reclaim_pending;
        rounds += 1;
        assert!(rounds < 20, "the reclaim makes progress");
    }
    // Every key's slot went to its waiter, once.
    handed.sort();
    let mut want = waiters.clone();
    want.sort();
    assert_eq!(handed, want);
    assert!(store.hooks.is_empty());
    assert!(store.tokens.is_empty());
    assert!(
        store
            .lock_calls
            .iter()
            .filter(|((run, _), _)| *run == a)
            .all(|(_, call)| call.closed.is_some())
    );
    // Called again once done, it writes nothing.
    let again = store.decide(now, reclaim_call(&a));
    assert!(again.writes.is_empty());
    assert!(again.reclaim_pending.is_none());
}

#[test]
fn a_reclaim_of_a_run_that_has_not_ended_is_refused() {
    let mut store = MemoryWorld::default();
    let a = start(&mut store, 1);
    let decision = store.decide(Timestamp(T0), reclaim_call(&a));
    assert_eq!(
        decision.error.expect("refused").code,
        WorldErrorCode::Conflict
    );
    let gone = store.decide(Timestamp(T0), reclaim_call("wrun_unknown"));
    assert_eq!(gone.result, Some(WorldResult::Done));
    assert!(gone.writes.is_empty());
}

#[test]
fn a_run_end_within_the_limit_writes_no_more_than_it() {
    let mut store = MemoryWorld::default();
    store.limits.max_run_end_records = Some(3);
    let (a, _) = holder_with_waiters(&mut store, 3);
    let written_before = store.decide_only(Timestamp(T0 + 10), end_call(&store, &a));
    // The run's own record, and its waits, outside the limit; two keys
    // (call and key state each) don't fit in three, so one is released.
    let releases = written_before
        .writes
        .iter()
        .filter(|write| {
            let write = serde_json::to_value(write).unwrap();
            matches!(
                write["type"].as_str(),
                Some("putLockKey" | "putLockCall" | "deleteHook" | "deleteToken")
            )
        })
        .count();
    assert_eq!(releases, 2);
    assert_eq!(written_before.reclaim_pending, Some(RunId(a)));
}

/// Ends a run holding three keys and two hooks with `limit`, reclaims until
/// nothing is left, and returns its lock keys, lock calls, hooks and
/// tokens.
fn ended_run_records(limit: Option<u32>) -> Value {
    let mut store = MemoryWorld::default();
    store.limits.max_run_end_records = limit;
    let (a, _) = holder_with_waiters(&mut store, 3);
    hooks(&mut store, &a, 2);
    let (_, mut decision) = end(&mut store, &a, T0 + 10);
    assert_eq!(decision.reclaim_pending.is_some(), limit.is_some());
    while decision.reclaim_pending.is_some() {
        decision = store.decide(Timestamp(T0 + 10), reclaim_call(&a));
    }
    let mut lock_keys = store.lock_keys.clone();
    for state in lock_keys.values_mut() {
        // Granted waiters hold the same grant either way.
        for entry in &mut state.entries {
            assert_ne!(entry.status, LockEntryStatus::Held);
        }
    }
    json!({
        "lockKeys": serde_json::to_value(lock_keys.into_iter().collect::<Vec<_>>()).unwrap(),
        "lockCalls": serde_json::to_value(store.lock_calls.values().collect::<Vec<_>>()).unwrap(),
        "hooks": store.hooks.len(),
        "tokens": store.tokens.len(),
    })
}

/// A run holding one slot on each of `keys` keys, each with a waiter of
/// another run. Returns the holder and the waiters.
fn holder_with_waiters(store: &mut MemoryWorld, keys: u8) -> (String, Vec<String>) {
    let a = start(store, 1);
    let mut waiters = Vec::new();
    for n in 0..keys {
        let key = format!("key_{n}");
        lock_as(store, &a, &format!("lock_{n}"), &key, 1, T0);
        let waiter = start(store, 10 + n);
        lock_as(store, &waiter, "lock_1", &key, 1, T0);
        waiters.push(waiter);
    }
    (a, waiters)
}

/// Gives a run `count` hooks.
fn hooks(store: &mut MemoryWorld, run: &str, count: u8) {
    for n in 0..count {
        let event = json!({"eventType": "hook_created", "correlationId": format!("hook_{n}"),
            "specVersion": 11, "data": {"token": format!("token_{run}_{n}")}});
        write(store, run, event, T0);
    }
}

/// Starts a spec 11 run of deployment `dpl_1`.
fn start(store: &mut MemoryWorld, n: u8) -> String {
    let run = format!("wrun_01JQ8Z5K3M{:0>16}", n);
    store
        .call(
            Timestamp(T0),
            create(
                &run,
                json!({"eventType": "run_created", "specVersion": 11, "data": {
                    "workflowName": "order", "deploymentId": "dpl_1",
                    "input": "ZGV2bFtbMV0sMTAwXQ=="}}),
                None,
            ),
        )
        .unwrap();
    write(
        store,
        &run,
        json!({"eventType": "run_started", "specVersion": 11, "data": null}),
        T0,
    );
    run
}

fn lock(store: &mut MemoryWorld, run: &str, key: &str, concurrency: u64, at: i64) -> EventResult {
    lock_as(store, run, "lock_1", key, concurrency, at)
}

fn lock_as(
    store: &mut MemoryWorld,
    run: &str,
    correlation_id: &str,
    key: &str,
    concurrency: u64,
    at: i64,
) -> EventResult {
    let event = json!({"eventType": "lock_created", "correlationId": correlation_id,
        "specVersion": 11,
        "data": {"key": key, "concurrency": concurrency, "leaseTtlMs": LEASE_MS}});
    write(store, run, event, at)
}

/// Completes a run, returning its result and its decision.
fn end(store: &mut MemoryWorld, run: &str, at: i64) -> (EventResult, RulesDecision) {
    let call = end_call(store, run);
    let decision = store.decide(Timestamp(at), call);
    assert!(decision.error.is_none(), "{:?}", decision.error);
    let Some(WorldResult::Event(result)) = decision.result.clone() else {
        panic!("an event result");
    };
    assert_eq!(store.runs[run].run.status, Status::Completed);
    (*result, decision)
}

fn end_call(store: &MemoryWorld, run: &str) -> RulesCall {
    let WorldCall::EventsCreate(input) = create(
        run,
        json!({"eventType": "run_completed", "specVersion": 11, "data": {"output": "ZGV2bFs3XQ=="}}),
        Some(store.runs[run].seq_in_band),
    ) else {
        unreachable!()
    };
    RulesCall::EventsCreate(input)
}

/// Writes an in-band event at the run's in-band count.
fn write(store: &mut MemoryWorld, run: &str, event: Value, at: i64) -> EventResult {
    let expected = store.runs[run].seq_in_band;
    match store.call(Timestamp(at), create(run, event, Some(expected))) {
        Ok(WorldResult::Event(result)) => *result,
        other => panic!("an event result, got {other:?}"),
    }
}

fn create(run: &str, event: Value, in_band: Option<u64>) -> WorldCall {
    let options = match in_band {
        Some(count) => json!({"inBand": true, "expectedSeqInBand": count}),
        None => json!({}),
    };
    serde_json::from_value(json!({"method": "events.create", "input": {
        "runId": run, "event": event, "options": options}}))
    .unwrap()
}

/// Records the tick `lk:db` for the key `db`, as a World does when it names
/// it.
fn name_tick(store: &mut MemoryWorld) {
    store.lock_ticks.insert(
        TICK.into(),
        LockTickRecord {
            key: "db".into(),
            tag: String::new(),
        },
    );
}

fn tick(deployment_id: &str) -> RulesCall {
    RulesCall::LocksTick(LocksTickInput {
        id: TICK.into(),
        deployment_id: deployment_id.into(),
    })
}

fn tick_result(decision: &RulesDecision) -> workflow_sdk_rs_core::protocol::world::LockTickResult {
    match &decision.result {
        Some(WorldResult::LockTick(result)) => result.clone(),
        other => panic!("a lock tick result, got {other:?} ({:?})", decision.error),
    }
}

fn reclaim_call(run: &str) -> RulesCall {
    RulesCall::RunsReclaim(RunsReclaimParams {
        run_id: RunId(run.into()),
    })
}
