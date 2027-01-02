//! The World rules' retention, played through the machine with the
//! in-memory World: `runs.deleteData` and its outcomes, the `expiredAt` a
//! run's end takes under `dataRetentionMs`, and `runs.expire`: the data
//! deletion it makes due, the deletion of a run under
//! `metadataRetentionMs`, and the deletion of hooks whose token retention
//! ended.

#[allow(dead_code)]
mod memory_world;

use serde_json::{Value, json};
use workflow_sdk_rs_core::protocol::client::{DeleteDataOutcome, DeleteRunDataResult};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::rules::{
    RulesCall, RulesDecision, RunExpireResult, RunsDeleteDataParams, RunsExpireParams,
    RunsReclaimParams, Write,
};
use workflow_sdk_rs_core::protocol::status::Status;
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::world::{EventResult, WorldCall, WorldErrorCode, WorldResult};
use workflow_sdk_rs_core::rules;

use memory_world::MemoryWorld;

const T0: i64 = 1_742_984_105_076;
const END: i64 = T0 + 10;
const MINUTE: i64 = 60_000;
const HOUR: i64 = 60 * MINUTE;
const DAY: i64 = 24 * HOUR;
/// When run creation starts refusing the IDs `start` gives runs, whose
/// time is `T0`, as too old.
const ID_REFUSED_FROM: i64 = T0 + DAY + 1;
const LEASE_MS: i64 = 60_000;

#[test]
fn delete_data_answers_each_outcome() {
    let mut store = MemoryWorld::default();
    let missing = format!("wrun_01JQ8Z5K3M{:0>16}", 9);
    let result = delete_data(&mut store, &missing, T0);
    assert_eq!(
        result,
        DeleteRunDataResult::new(RunId(missing), DeleteDataOutcome::NotFound)
    );
    // No run is stored under an unsafe ID.
    assert_eq!(
        delete_data(&mut store, "wrun_a/b", T0).outcome,
        DeleteDataOutcome::NotFound
    );

    let run = start(&mut store, 1);
    step(&mut store, &run);
    let skipped = delete_data(&mut store, &run, T0 + 1);
    assert_eq!(skipped.outcome, DeleteDataOutcome::Skipped);
    assert_eq!(skipped.reason.as_deref(), Some("run_not_terminal"));
    assert_eq!(skipped.status, Some(Status::Running));
    assert!(store.runs[&run].run.input.is_some());

    end(&mut store, &run, END);
    let decision = store.decide(Timestamp(T0 + 20), delete_data_call(&run));
    assert_eq!(outcome(&decision), DeleteDataOutcome::Deleted);
    assert!(decision.writes.contains(&Write::PurgeRun {
        run_id: RunId(run.clone()),
        purged_before: false,
    }));
    let record = &store.runs[&run];
    assert!(record.data_purged);
    assert_eq!(record.run.expired_at, Some(Timestamp(T0 + 20)));
    assert!(record.run.input.is_none() && record.run.output.is_none());
    assert!(store.steps[&(run.clone(), "step_1".into())].input.is_none());
    assert!(rules::ran_purge(&record.run, Timestamp(T0 + 20)));

    // Deleting again purges again, keeping the first expiredAt, without
    // rewriting the run.
    let again = store.decide(Timestamp(T0 + 30), delete_data_call(&run));
    assert_eq!(outcome(&again), DeleteDataOutcome::AlreadyDeleted);
    assert_eq!(
        again.writes,
        vec![Write::PurgeRun {
            run_id: RunId(run.clone()),
            purged_before: true,
        }]
    );
    assert_eq!(store.runs[&run].run.expired_at, Some(Timestamp(T0 + 20)));
}

#[test]
fn delete_data_of_a_zero_retention_run_is_already_deleted() {
    let mut store = MemoryWorld::default();
    let run = start_with(&mut store, 1, json!({"$retention": "0"}));
    end(&mut store, &run, END);
    assert!(store.runs[&run].data_purged);
    assert_eq!(
        delete_data(&mut store, &run, T0 + 20).outcome,
        DeleteDataOutcome::AlreadyDeleted
    );
}

#[test]
fn a_run_ending_under_data_retention_takes_its_expired_at() {
    let mut store = MemoryWorld::default();
    store.limits.data_retention_ms = Some(HOUR as u64);
    let run = start(&mut store, 1);
    let (ended, _) = end(&mut store, &run, END);
    let deadline = Timestamp(END + HOUR);
    assert_eq!(ended.run.expect("the ended run").expired_at, Some(deadline));
    let record = &store.runs[&run];
    assert_eq!(record.run.expired_at, Some(deadline));
    assert!(!record.data_purged);
    assert!(record.run.output.is_some());
    // A future expiredAt is a deadline: the data is still there.
    assert!(!rules::ran_purge(&record.run, Timestamp(END + 1)));

    // Zero retention still purges at the end, at the end.
    let zero = start_with(&mut store, 2, json!({"$retention": "0"}));
    end(&mut store, &zero, END);
    assert_eq!(store.runs[&zero].run.expired_at, Some(Timestamp(END)));
    assert!(store.runs[&zero].data_purged);
}

#[test]
fn expire_deletes_a_runs_data_once_its_expired_at_passed() {
    let mut store = MemoryWorld::default();
    store.limits.data_retention_ms = Some(HOUR as u64);
    let run = start(&mut store, 1);
    step(&mut store, &run);
    end(&mut store, &run, END);

    let early = store.decide(Timestamp(END + HOUR - 1), expire_call(&run));
    assert!(early.writes.is_empty());
    assert_eq!(
        expired(&early),
        RunExpireResult {
            next_at: Some(Timestamp(END + HOUR)),
            ..RunExpireResult::default()
        }
    );
    assert!(store.runs[&run].run.output.is_some());

    let due = store.decide(Timestamp(END + HOUR), expire_call(&run));
    assert_eq!(
        expired(&due),
        RunExpireResult {
            purged: true,
            ..RunExpireResult::default()
        }
    );
    assert_eq!(
        due.writes.last(),
        Some(&Write::PurgeRun {
            run_id: RunId(run.clone()),
            purged_before: false,
        })
    );
    let record = &store.runs[&run];
    assert!(record.data_purged);
    assert_eq!(record.run.expired_at, Some(Timestamp(END + HOUR)));
    assert!(record.run.output.is_none() && record.run.input.is_none());
    assert!(store.steps[&(run.clone(), "step_1".into())].input.is_none());

    // Once purged nothing is due.
    let again = store.decide(Timestamp(END + 2 * HOUR), expire_call(&run));
    assert!(again.writes.is_empty() && again.events.is_empty());
    assert_eq!(expired(&again), RunExpireResult::default());
}

#[test]
fn expire_has_nothing_due_for_a_run_that_has_not_ended_or_is_not_held() {
    let mut store = MemoryWorld::default();
    store.limits.data_retention_ms = Some(0);
    store.limits.metadata_retention_ms = Some(0);
    let run = start(&mut store, 1);
    let running = store.decide(Timestamp(T0 + HOUR), expire_call(&run));
    assert!(running.writes.is_empty() && running.error.is_none());
    assert_eq!(expired(&running), RunExpireResult::default());
    let missing = store.decide(
        Timestamp(T0),
        expire_call("wrun_01JQ8Z5K3M0000000000000009"),
    );
    assert!(missing.writes.is_empty() && missing.error.is_none());
    assert_eq!(expired(&missing), RunExpireResult::default());
}

#[test]
fn expire_deletes_a_run_once_its_metadata_retention_passed() {
    let mut store = MemoryWorld::default();
    store.limits.data_retention_ms = Some(HOUR as u64);
    store.limits.metadata_retention_ms = Some(DAY as u64);
    let run = start(&mut store, 1);
    step(&mut store, &run);
    lock(&mut store, &run, "lock_1", "db", T0);
    release(&mut store, &run, "lock_1", T0);
    hooks(&mut store, &run, 1, None);
    let other = start(&mut store, 2);
    end(&mut store, &run, END);

    let purge = store.decide(Timestamp(END + HOUR), expire_call(&run));
    assert_eq!(
        expired(&purge),
        RunExpireResult {
            purged: true,
            next_at: Some(Timestamp(END + DAY)),
            ..RunExpireResult::default()
        }
    );

    let due = store.decide(Timestamp(END + DAY), expire_call(&run));
    assert_eq!(
        expired(&due),
        RunExpireResult {
            deleted: true,
            ..RunExpireResult::default()
        }
    );
    assert_eq!(
        due.writes,
        vec![Write::DeleteRun {
            run_id: RunId(run.clone())
        }]
    );
    assert!(!store.runs.contains_key(&run));
    assert!(store.events.keys().all(|(of, _)| *of != run));
    assert!(store.steps.keys().all(|(of, _)| *of != run));
    assert!(store.lock_calls.keys().all(|(of, _)| *of != run));
    // The lock key's state stays, keeping its fencing tokens increasing.
    assert_eq!(store.lock_keys[&("db".into(), String::new())].last_token, 1);
    // Another run's records stay.
    assert!(store.runs.contains_key(&other));

    // A deleted run has nothing left.
    let again = store.decide(Timestamp(END + DAY + HOUR), expire_call(&run));
    assert!(again.writes.is_empty());
    assert_eq!(expired(&again), RunExpireResult::default());
}

#[test]
fn expire_deletes_a_retained_hook_once_its_token_retention_ended() {
    let mut store = MemoryWorld::default();
    let run = start(&mut store, 1);
    let until = T0 + HOUR;
    hooks(&mut store, &run, 1, Some(until));
    end(&mut store, &run, END);
    // The end keeps the hook for its token's retention.
    assert!(store.hooks.contains_key("hook_0"));
    assert!(store.tokens.contains_key(&token(&run, 0)));

    let early = store.decide(Timestamp(until - 1), expire_call(&run));
    assert!(early.writes.is_empty());
    assert_eq!(expired(&early).next_at, Some(Timestamp(until)));

    let due = store.decide(Timestamp(until), expire_call(&run));
    assert_eq!(
        expired(&due),
        RunExpireResult {
            hooks_deleted: 1,
            ..RunExpireResult::default()
        }
    );
    assert!(!store.hooks.contains_key("hook_0"));
    assert!(!store.tokens.contains_key(&token(&run, 0)));
    // The run stays: it has no metadata retention.
    assert!(store.runs.contains_key(&run));
    let again = store.decide(Timestamp(until + 1), expire_call(&run));
    assert!(again.writes.is_empty());
    assert_eq!(expired(&again), RunExpireResult::default());
}

#[test]
fn a_retained_hook_holds_its_runs_deletion_until_its_retention_ends() {
    let mut store = MemoryWorld::default();
    store.limits.metadata_retention_ms = Some(MINUTE as u64);
    let run = start(&mut store, 1);
    // Past the run ID's window, so the hook is what holds the deletion.
    let until = T0 + 2 * DAY;
    hooks(&mut store, &run, 1, Some(until));
    end(&mut store, &run, END);

    let held = store.decide(Timestamp(END + MINUTE), expire_call(&run));
    assert!(held.writes.is_empty());
    assert_eq!(expired(&held).next_at, Some(Timestamp(until)));

    let due = store.decide(Timestamp(until), expire_call(&run));
    assert_eq!(
        expired(&due),
        RunExpireResult {
            hooks_deleted: 1,
            deleted: true,
            ..RunExpireResult::default()
        }
    );
    assert!(!store.runs.contains_key(&run));
    assert!(store.hooks.is_empty() && store.tokens.is_empty());
}

#[test]
fn expire_releases_what_a_run_still_holds_before_deleting_it() {
    let mut store = MemoryWorld::default();
    // The end releases nothing itself; each later decision releases one
    // part.
    store.limits.max_run_end_records = Some(0);
    store.limits.metadata_retention_ms = Some(DAY as u64);
    let a = start(&mut store, 1);
    let b = start(&mut store, 2);
    lock(&mut store, &a, "lock_1", "db", T0);
    lock(&mut store, &a, "lock_2", "cache", T0);
    lock(&mut store, &b, "lock_1", "db", T0);
    let (_, ended) = end(&mut store, &a, END);
    assert_eq!(ended.reclaim_pending, Some(RunId(a.clone())));

    // The first expiry releases a's first call, handing its slot to b, and
    // leaves the rest to a reclaim.
    let first = store.decide(Timestamp(END + DAY), expire_call(&a));
    assert_eq!(
        expired(&first),
        RunExpireResult {
            next_at: Some(Timestamp(END + DAY)),
            ..RunExpireResult::default()
        }
    );
    assert_eq!(first.reclaim_pending, Some(RunId(a.clone())));
    assert_eq!(first.lock_handoffs.len(), 1);
    assert_eq!(first.lock_handoffs[0].run_id.0, b);
    assert!(store.runs.contains_key(&a));

    // Once the reclaim releases the rest, the next expiry deletes the run.
    let reclaim = store.decide(
        Timestamp(END + DAY),
        RulesCall::RunsReclaim(RunsReclaimParams {
            run_id: RunId(a.clone()),
        }),
    );
    assert!(reclaim.reclaim_pending.is_none());
    let delete = store.decide(Timestamp(END + DAY), expire_call(&a));
    assert_eq!(
        expired(&delete),
        RunExpireResult {
            deleted: true,
            ..RunExpireResult::default()
        }
    );
    assert!(!store.runs.contains_key(&a));
    for key in ["db", "cache"] {
        let state = &store.lock_keys[&(key.into(), String::new())];
        assert!(state.entries.iter().all(|entry| entry.run_id.0 != a));
    }
}

#[test]
fn expire_deletes_a_run_whose_release_fits_in_the_same_decision() {
    let mut store = MemoryWorld::default();
    store.limits.max_run_end_records = Some(0);
    store.limits.metadata_retention_ms = Some(DAY as u64);
    let a = start(&mut store, 1);
    let b = start(&mut store, 2);
    lock(&mut store, &a, "lock_1", "db", T0);
    lock(&mut store, &b, "lock_1", "db", T0);
    end(&mut store, &a, END);

    let decision = store.decide(Timestamp(END + DAY), expire_call(&a));
    assert_eq!(
        expired(&decision),
        RunExpireResult {
            deleted: true,
            ..RunExpireResult::default()
        }
    );
    assert!(decision.reclaim_pending.is_none());
    assert_eq!(decision.lock_handoffs[0].run_id.0, b);
    assert_eq!(
        decision.writes.last(),
        Some(&Write::DeleteRun {
            run_id: RunId(a.clone())
        })
    );
    assert!(!store.runs.contains_key(&a));
}

#[test]
fn a_short_metadata_retention_waits_for_the_run_ids_window() {
    let mut store = MemoryWorld::default();
    store.limits.metadata_retention_ms = Some(MINUTE as u64);
    let run = start(&mut store, 1);
    end(&mut store, &run, END);

    for at in [END + MINUTE, ID_REFUSED_FROM - 1] {
        let held = store.decide(Timestamp(at), expire_call(&run));
        assert!(held.writes.is_empty());
        assert_eq!(
            expired(&held),
            RunExpireResult {
                next_at: Some(Timestamp(ID_REFUSED_FROM)),
                ..RunExpireResult::default()
            }
        );
        // The ID is still one a run can be created with.
        assert!(store.runs.contains_key(&run));
    }

    let due = store.decide(Timestamp(ID_REFUSED_FROM), expire_call(&run));
    assert_eq!(
        expired(&due),
        RunExpireResult {
            deleted: true,
            ..RunExpireResult::default()
        }
    );
    assert!(!store.runs.contains_key(&run));
}

#[test]
fn a_runs_end_reports_the_first_time_expire_has_something_to_do() {
    struct Case {
        name: &'static str,
        data_retention: Option<i64>,
        metadata_retention: Option<i64>,
        attributes: Value,
        hook_until: Option<i64>,
        want: Option<i64>,
    }
    let cases = [
        Case {
            name: "no retention",
            data_retention: None,
            metadata_retention: None,
            attributes: json!({}),
            hook_until: None,
            want: None,
        },
        Case {
            name: "data retention",
            data_retention: Some(HOUR),
            metadata_retention: None,
            attributes: json!({}),
            hook_until: None,
            want: Some(END + HOUR),
        },
        Case {
            name: "data purged at the end",
            data_retention: Some(HOUR),
            metadata_retention: None,
            attributes: json!({"$retention": "0"}),
            hook_until: None,
            want: None,
        },
        Case {
            name: "data purged at the end, then the run deleted",
            data_retention: Some(HOUR),
            metadata_retention: Some(DAY),
            attributes: json!({"$retention": "0"}),
            hook_until: None,
            want: Some(END + DAY),
        },
        Case {
            name: "deletion held to the run ID's window",
            data_retention: None,
            metadata_retention: Some(MINUTE),
            attributes: json!({}),
            hook_until: None,
            want: Some(ID_REFUSED_FROM),
        },
        Case {
            name: "a retained hook's token retention",
            data_retention: None,
            metadata_retention: None,
            attributes: json!({}),
            hook_until: Some(T0 + HOUR),
            want: Some(T0 + HOUR),
        },
        Case {
            name: "deletion held to a retained hook",
            data_retention: None,
            metadata_retention: Some(MINUTE),
            attributes: json!({}),
            hook_until: Some(T0 + 2 * DAY),
            want: Some(T0 + 2 * DAY),
        },
        Case {
            name: "the earliest of data, hook and deletion",
            data_retention: Some(HOUR),
            metadata_retention: Some(MINUTE),
            attributes: json!({}),
            hook_until: Some(T0 + 2 * HOUR),
            want: Some(END + HOUR),
        },
        Case {
            name: "a hook whose retention ended with the run",
            data_retention: None,
            metadata_retention: None,
            attributes: json!({}),
            hook_until: Some(END),
            want: None,
        },
    ];
    for case in cases {
        let mut store = MemoryWorld::default();
        store.limits.data_retention_ms = case.data_retention.map(|ms| ms as u64);
        store.limits.metadata_retention_ms = case.metadata_retention.map(|ms| ms as u64);
        let run = start_with(&mut store, 1, case.attributes);
        if case.hook_until.is_some() {
            hooks(&mut store, &run, 1, case.hook_until);
        }
        let (_, ended) = end(&mut store, &run, END);
        assert_eq!(ended.expire_at, case.want.map(Timestamp), "{}", case.name);

        let first = store.decide(Timestamp(END), expire_call(&run));
        assert!(first.writes.is_empty(), "{}: {:?}", case.name, first.writes);
        assert_eq!(expired(&first).next_at, ended.expire_at, "{}", case.name);
    }
}

#[test]
fn a_runs_end_reports_its_expiry_once_its_release_has_ended() {
    let mut store = MemoryWorld::default();
    store.limits.max_run_end_records = Some(0);
    store.limits.metadata_retention_ms = Some(DAY as u64);
    let run = start(&mut store, 1);
    lock(&mut store, &run, "lock_1", "db", T0);
    let (_, ended) = end(&mut store, &run, END);
    assert_eq!(ended.reclaim_pending, Some(RunId(run.clone())));
    assert_eq!(ended.expire_at, Some(Timestamp(END + DAY)));

    let reclaim = store.decide(
        Timestamp(END),
        RulesCall::RunsReclaim(RunsReclaimParams {
            run_id: RunId(run.clone()),
        }),
    );
    assert!(reclaim.reclaim_pending.is_none());
    assert!(reclaim.expire_at.is_none());
    let first = store.decide(Timestamp(END), expire_call(&run));
    assert!(first.writes.is_empty());
    assert_eq!(expired(&first).next_at, ended.expire_at);
}

#[test]
fn a_batch_that_ends_its_run_reports_its_expiry() {
    let mut store = MemoryWorld::default();
    store.limits.data_retention_ms = Some(HOUR as u64);
    let run = start(&mut store, 1);
    let WorldCall::EventsCreateBatch(input) = serde_json::from_value(json!({
    "method": "events.createBatch", "input": {"runId": run, "events": [
        {"eventType": "step_created", "correlationId": "step_1", "specVersion": 11,
            "data": {"stepName": "charge", "input": "ZGV2bFtbMV0sMTAwXQ=="}},
        {"eventType": "run_completed", "specVersion": 11, "data": {"output": "ZGV2bFs3XQ=="}}
    ]}}))
    .unwrap() else {
        unreachable!()
    };
    let decision = store.decide(Timestamp(END), RulesCall::EventsCreateBatch(input));
    assert!(decision.error.is_none(), "{:?}", decision.error);
    assert_eq!(store.runs[&run].run.status, Status::Completed);
    assert_eq!(decision.expire_at, Some(Timestamp(END + HOUR)));
    let first = store.decide(Timestamp(END), expire_call(&run));
    assert_eq!(expired(&first).next_at, decision.expire_at);
}

#[test]
fn a_decision_that_ends_no_run_reports_no_expiry() {
    let mut store = MemoryWorld::default();
    store.limits.data_retention_ms = Some(HOUR as u64);
    let run = start(&mut store, 1);
    let decision = store.decide(
        Timestamp(T0),
        events_create(
            &run,
            json!({"eventType": "step_created", "correlationId": "step_1", "specVersion": 11,
                "data": {"stepName": "charge", "input": "ZGV2bFtbMV0sMTAwXQ=="}}),
            Some(store.runs[&run].seq_in_band),
        ),
    );
    assert!(decision.error.is_none(), "{:?}", decision.error);
    assert!(decision.expire_at.is_none());
    end(&mut store, &run, END);
    let again = store.decide(
        Timestamp(END + 1),
        events_create(
            &run,
            json!({"eventType": "run_cancelled", "specVersion": 11, "data": null}),
            None,
        ),
    );
    assert!(again.expire_at.is_none());
}

#[test]
fn a_deleted_run_is_not_created_again() {
    let mut store = MemoryWorld::default();
    store.limits.metadata_retention_ms = Some(MINUTE as u64);
    let run = start(&mut store, 1);
    end(&mut store, &run, END);
    store.decide(Timestamp(ID_REFUSED_FROM), expire_call(&run));
    assert!(!store.runs.contains_key(&run));

    for at in [ID_REFUSED_FROM, ID_REFUSED_FROM + DAY] {
        let at = Timestamp(at);
        let created = store.decide(at, events_create(&run, run_created(json!(null)), None));
        let error = created.error.expect("run_created refused");
        assert!(error.message.contains("in the past"), "{}", error.message);
        assert!(created.writes.is_empty());

        let resilient = store.decide(at, events_create(&run, run_started(json!(null)), None));
        let error = resilient.error.expect("run_started refused");
        assert_eq!(error.code, WorldErrorCode::Conflict);
        assert_eq!(error.sentinel, "run_expired");
        assert!(resilient.writes.is_empty());

        // A start({ hook }) candidate's queued copy is refused for good.
        let hook = json!({"token": "start-token"});
        for event in [run_created(hook.clone()), run_started(hook)] {
            let refused = store.decide(at, events_create(&run, event, None));
            let error = refused.error.expect("start hook refused");
            assert_eq!(error.sentinel, "START_HOOK_ADMISSION_REJECTED");
            assert!(refused.writes.is_empty());
        }
    }
    assert!(!store.runs.contains_key(&run));
    assert!(store.events.keys().all(|(of, _)| *of != run));
}

#[test]
fn a_run_id_without_a_time_is_never_created() {
    let mut store = MemoryWorld::default();
    for run in ["wrun_x", "wrun_00000000000000000000000001", "x"] {
        for event in [
            run_created(json!(null)),
            run_started(json!(null)),
            run_started(json!({"token": "start-token"})),
        ] {
            let decision = store.decide(Timestamp(T0), events_create(run, event, None));
            let error = decision.error.expect("refused");
            assert!(
                error.message.contains("is not a valid ULID"),
                "{}",
                error.message
            );
        }
        assert!(store.runs.is_empty() && store.events.is_empty());
    }
}

#[test]
fn late_writes_to_a_deleted_run_are_answered_as_for_a_missing_run() {
    let mut store = MemoryWorld::default();
    store.limits.metadata_retention_ms = Some(MINUTE as u64);
    let run = start(&mut store, 1);
    step(&mut store, &run);
    hooks(&mut store, &run, 1, None);
    let seq_in_band = store.runs[&run].seq_in_band;
    end(&mut store, &run, END);
    store.decide(Timestamp(ID_REFUSED_FROM), expire_call(&run));
    assert!(!store.runs.contains_key(&run));
    let missing = format!("wrun_01JQ8Z5K3M{:0>16}", 99);

    let at = Timestamp(ID_REFUSED_FROM);
    let writes = [
        json!({"eventType": "step_created", "correlationId": "step_2", "specVersion": 11,
            "data": {"stepName": "charge", "input": "ZGV2bFtbMV0sMTAwXQ=="}}),
        json!({"eventType": "step_started", "correlationId": "step_1", "specVersion": 11,
            "data": {"attempt": 2}}),
        json!({"eventType": "step_completed", "correlationId": "step_1", "specVersion": 11,
            "data": {"result": "ZGV2bFs4XQ=="}}),
        json!({"eventType": "step_failed", "correlationId": "step_1", "specVersion": 11,
            "data": {"error": "ZGV2bFsxXQ=="}}),
        json!({"eventType": "step_retrying", "correlationId": "step_1", "specVersion": 11,
            "data": {"error": "ZGV2bFsxXQ==", "retryAfter": ID_REFUSED_FROM + 1}}),
        json!({"eventType": "hook_created", "correlationId": "hook_1", "specVersion": 11,
            "data": {"token": "late-token"}}),
        json!({"eventType": "hook_received", "correlationId": "hook_0", "specVersion": 11,
            "data": {"token": token(&run, 0), "payload": "ZGV2bFs4XQ=="}}),
        json!({"eventType": "hook_disposed", "correlationId": "hook_0", "specVersion": 11,
            "data": null}),
        json!({"eventType": "wait_created", "correlationId": "wait_1", "specVersion": 11,
            "data": {"resumeAt": ID_REFUSED_FROM + 1}}),
        json!({"eventType": "wait_completed", "correlationId": "wait_1", "specVersion": 11,
            "data": null}),
        json!({"eventType": "attr_set", "specVersion": 11, "data": {
            "writer": {"type": "workflow"}, "changes": [{"key": "region", "value": "eu"}]}}),
        json!({"eventType": "run_started", "specVersion": 11, "data": null}),
        json!({"eventType": "run_completed", "specVersion": 11,
            "data": {"output": "ZGV2bFs3XQ=="}}),
        json!({"eventType": "run_failed", "specVersion": 11,
            "data": {"error": "ZGV2bFsxXQ==", "errorCode": "USER_ERROR"}}),
        json!({"eventType": "run_cancelled", "specVersion": 11, "data": null}),
        json!({"eventType": "lock_created", "correlationId": "lock_9", "specVersion": 11,
            "data": {"key": "db", "concurrency": 1, "leaseTtlMs": LEASE_MS}}),
    ];
    for event in writes {
        for in_band in [None, Some(seq_in_band)] {
            let deleted = store.decide_only(at, events_create(&run, event.clone(), in_band));
            let never = store.decide_only(at, events_create(&missing, event.clone(), in_band));
            let answer = |decision: &RulesDecision, id: &str| {
                serde_json::to_string(&(&decision.error, &decision.result, &decision.writes))
                    .unwrap()
                    .replace(id, "RUN")
            };
            assert_eq!(answer(&deleted, &run), answer(&never, &missing), "{event}");
            let run_level = matches!(
                event["eventType"].as_str(),
                Some("run_started" | "run_completed" | "run_failed" | "run_cancelled" | "attr_set")
            );
            if in_band.is_none() && run_level {
                let error = deleted.error.expect("refused");
                assert_eq!(error.sentinel, "run_not_found", "{event}");
            }
        }
    }
}

#[test]
fn concurrent_expiries_decide_the_same_and_the_second_commit_does_nothing() {
    let mut store = MemoryWorld::default();
    store.limits.data_retention_ms = Some(0);
    let run = start(&mut store, 1);
    end(&mut store, &run, END);
    let at = Timestamp(END + 1);
    let first = store.decide_only(at, expire_call(&run));
    let second = store.decide_only(at, expire_call(&run));
    assert_eq!(first, second);
    store.commit(&first);
    // The second read a run that has changed: the World decides it again,
    // and finds nothing due.
    let retried = store.decide(at, expire_call(&run));
    assert!(retried.writes.is_empty());
    assert_eq!(expired(&retried), RunExpireResult::default());
}

/// Starts a spec 11 run of deployment `dpl_1`.
fn start(store: &mut MemoryWorld, n: u8) -> String {
    start_with(store, n, json!({}))
}

fn start_with(store: &mut MemoryWorld, n: u8, attributes: Value) -> String {
    let run = format!("wrun_01JQ8Z5K3M{:0>16}", n);
    store
        .call(
            Timestamp(T0),
            create(
                &run,
                json!({"eventType": "run_created", "specVersion": 11, "data": {
                    "workflowName": "order", "deploymentId": "dpl_1",
                    "input": "ZGV2bFtbMV0sMTAwXQ==", "attributes": attributes,
                    "allowReservedAttributes": true}}),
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

/// Creates the step `step_1` with an input.
fn step(store: &mut MemoryWorld, run: &str) {
    write(
        store,
        run,
        json!({"eventType": "step_created", "correlationId": "step_1", "specVersion": 11,
            "data": {"stepName": "charge", "input": "ZGV2bFtbMV0sMTAwXQ=="}}),
        T0,
    );
}

/// Gives a run `count` hooks, retaining their tokens until `until`.
fn hooks(store: &mut MemoryWorld, run: &str, count: u8, until: Option<i64>) {
    for n in 0..count {
        let mut data = json!({"token": token(run, n)});
        if let Some(until) = until {
            data["tokenRetentionUntil"] = json!(until);
        }
        let event = json!({"eventType": "hook_created", "correlationId": format!("hook_{n}"),
            "specVersion": 11, "data": data});
        write(store, run, event, T0);
    }
}

fn token(run: &str, n: u8) -> String {
    format!("token_{run}_{n}")
}

fn lock(
    store: &mut MemoryWorld,
    run: &str,
    correlation_id: &str,
    key: &str,
    at: i64,
) -> EventResult {
    let event = json!({"eventType": "lock_created", "correlationId": correlation_id,
        "specVersion": 11,
        "data": {"key": key, "concurrency": 1, "leaseTtlMs": LEASE_MS}});
    write(store, run, event, at)
}

fn release(store: &mut MemoryWorld, run: &str, correlation_id: &str, at: i64) {
    let token = store.lock_keys[&("db".into(), String::new())]
        .entries
        .iter()
        .find(|entry| entry.run_id.0 == run && entry.correlation_id == correlation_id)
        .and_then(|entry| entry.fencing_token)
        .expect("the call holds the key");
    let event = json!({"eventType": "lock_released", "correlationId": correlation_id,
        "specVersion": 11, "data": {"fencingToken": token}});
    write(store, run, event, at);
}

/// Completes a run, returning its result and its decision.
fn end(store: &mut MemoryWorld, run: &str, at: i64) -> (EventResult, RulesDecision) {
    let WorldCall::EventsCreate(input) = create(
        run,
        json!({"eventType": "run_completed", "specVersion": 11, "data": {"output": "ZGV2bFs3XQ=="}}),
        Some(store.runs[run].seq_in_band),
    ) else {
        unreachable!()
    };
    let decision = store.decide(Timestamp(at), RulesCall::EventsCreate(input));
    assert!(decision.error.is_none(), "{:?}", decision.error);
    let Some(WorldResult::Event(result)) = decision.result.clone() else {
        panic!("an event result");
    };
    (*result, decision)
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

fn run_created(start_hook: Value) -> Value {
    json!({"eventType": "run_created", "specVersion": 11, "data": run_data(start_hook)})
}

/// A resilient start's `run_started`, carrying the run's creation data.
fn run_started(start_hook: Value) -> Value {
    json!({"eventType": "run_started", "specVersion": 11, "data": run_data(start_hook)})
}

fn run_data(start_hook: Value) -> Value {
    let mut data = json!({"workflowName": "order", "deploymentId": "dpl_1",
        "input": "ZGV2bFtbMV0sMTAwXQ=="});
    if !start_hook.is_null() {
        data["startHook"] = start_hook;
    }
    data
}

fn events_create(run: &str, event: Value, in_band: Option<u64>) -> RulesCall {
    let WorldCall::EventsCreate(input) = create(run, event, in_band) else {
        unreachable!()
    };
    RulesCall::EventsCreate(input)
}

fn delete_data_call(run: &str) -> RulesCall {
    RulesCall::RunsDeleteData(RunsDeleteDataParams {
        run_id: RunId(run.into()),
    })
}

fn delete_data(store: &mut MemoryWorld, run: &str, at: i64) -> DeleteRunDataResult {
    let decision = store.decide(Timestamp(at), delete_data_call(run));
    match decision.result {
        Some(WorldResult::RunDataDeleted(result)) => result,
        other => panic!("a deletion result, got {other:?} ({:?})", decision.error),
    }
}

fn outcome(decision: &RulesDecision) -> DeleteDataOutcome {
    match &decision.result {
        Some(WorldResult::RunDataDeleted(result)) => result.outcome,
        other => panic!("a deletion result, got {other:?}"),
    }
}

fn expire_call(run: &str) -> RulesCall {
    RulesCall::RunsExpire(RunsExpireParams {
        run_id: RunId(run.into()),
    })
}

fn expired(decision: &RulesDecision) -> RunExpireResult {
    match &decision.result {
        Some(WorldResult::RunExpired(result)) => result.clone(),
        other => panic!("an expiry result, got {other:?} ({:?})", decision.error),
    }
}
