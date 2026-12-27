//! Hooks: their payloads, their tokens' conflicts, and races they lose.
//!
//! A TypeScript fixture's `using hook` disposes of the hook at the end of
//! its block; these call `dispose` there.

use futures_util::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use workflow::{
    Error, Hook, HookOptions, WorkflowRunStatus, create_hook_with, future, get_run, resume_hook,
    sleep, step, workflow,
};

use super::steps::{Timed, timedDelayStep};
use super::{DAY, Result, fixtures, ms, secs};

fixtures! {
    workflows: [
        distributedAbortControllerWorkflow,
        hookAdoptOwnerResultWorkflow,
        hookClaimOnlyMutexWorkflow,
        hookCleanupTestWorkflow,
        hookDisposeTestWorkflow,
        hookGetConflictThenStepParallelWorkflow,
        hookGetConflictWithParallelStepWorkflow,
        hookGetConflictWithPriorStepWorkflow,
        hookGetConflictWorkflow,
        hookMinRetentionWorkflow,
        hookRaceAfterLostRaceWorkflow,
        hookRaceLoopAfterLostRacesWorkflow,
        hookRaceOncePromiseWorkflow,
        hookSignalOwnerWorkflow,
        hookSupersedeOwnerWorkflow,
        hookTokenReuseLoopWorkflow,
        hookWithSleepFinalStepWorkflow,
        hookWithSleepWorkflow,
        hookWorkflow,
    ],
    steps: [
        forwardPayloadToOwner,
        hookGetConflictStep,
        hookRaceReminderStep,
        processPayload,
        writeAbortSignal,
    ],
}

fn hook<T: serde::de::DeserializeOwned>(token: impl Into<String>) -> Hook<T> {
    create_hook_with(HookOptions::new().token(token))
}

/// A hook whose metadata is `{ customData }`.
fn hook_with_data<T: serde::de::DeserializeOwned>(token: &str, custom_data: &str) -> Hook<T> {
    let metadata = json!({ "customData": custom_data });
    create_hook_with(HookOptions::new().token(token).metadata(&metadata))
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Payload {
    message: String,
    custom_data: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    done: Option<bool>,
}

#[workflow]
async fn hookWorkflow(token: String, custom_data: String) -> Result<Vec<Payload>> {
    let mut hook = hook_with_data::<Payload>(&token, &custom_data);
    let mut payloads = Vec::new();
    loop {
        let payload = hook.next().await?;
        let done = payload.done == Some(true);
        payloads.push(payload);
        if done {
            hook.dispose();
            return Ok(payloads);
        }
    }
}

#[workflow]
async fn hookCleanupTestWorkflow(token: String, custom_data: String) -> Result<Value> {
    let mut hook = hook_with_data::<Payload>(&token, &custom_data);
    let payload = hook.next().await?;
    hook.dispose();
    Ok(json!({
        "message": payload.message,
        "customData": payload.custom_data,
        "hookCleanupTestData": "workflow_completed",
    }))
}

#[workflow]
async fn hookDisposeTestWorkflow(token: String, custom_data: String) -> Result<Value> {
    let mut hook = hook_with_data::<Payload>(&token, &custom_data);
    let payload = hook.next().await?;
    hook.dispose();
    sleep(secs(5)).await;
    Ok(json!({
        "message": payload.message,
        "customData": payload.custom_data,
        "disposed": true,
        "hookDisposeTestData": "workflow_completed",
    }))
}

/// What the `getConflict` fixtures return. A struct, since a missing owner
/// must read as JavaScript's null, which `None` is written as and a
/// `serde_json` null is not.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Conflict {
    token: String,
    custom_data: String,
    conflict_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    conflict_status: Option<WorkflowRunStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    step_result: Option<Value>,
    hook_get_conflict_test_data: String,
}

#[workflow]
async fn hookGetConflictWorkflow(token: String, custom_data: String) -> Result<Conflict> {
    let hook = hook_with_data::<Value>(&token, &custom_data);
    let conflict_run_id = hook.get_conflict().await?;
    let (conflict_status, outcome) = match &conflict_run_id {
        Some(run_id) => (
            Some(get_run::<Value>(run_id)?.status().await?),
            "hook_token_conflict_detected",
        ),
        None => (None, "hook_registered_without_payload"),
    };
    hook.dispose();
    Ok(Conflict {
        token,
        custom_data,
        conflict_run_id,
        conflict_status,
        step_result: None,
        hook_get_conflict_test_data: outcome.into(),
    })
}

#[step]
async fn hookGetConflictStep(custom_data: String) -> Value {
    json!({ "customData": custom_data, "hookGetConflictStepData": "step_completed" })
}

#[workflow]
async fn hookGetConflictWithPriorStepWorkflow(
    token: String,
    custom_data: String,
) -> Result<Conflict> {
    let hook = hook_with_data::<Value>(&token, &custom_data);
    let step = hookGetConflictStep(custom_data.clone());
    let conflict_run_id = hook.get_conflict().await?;
    let step_result = step.await;
    hook.dispose();
    Ok(Conflict {
        token,
        custom_data,
        conflict_run_id,
        conflict_status: None,
        step_result: Some(step_result),
        hook_get_conflict_test_data: "prior_step_completed_after_registration".into(),
    })
}

#[workflow]
async fn hookGetConflictWithParallelStepWorkflow(
    token: String,
    custom_data: String,
) -> Result<Conflict> {
    let hook = hook_with_data::<Value>(&token, &custom_data);
    let (step_result, conflict_run_id) = workflow::join!(
        hookGetConflictStep(custom_data.clone()),
        hook.get_conflict()
    );
    let conflict_run_id = conflict_run_id?;
    hook.dispose();
    Ok(Conflict {
        token,
        custom_data,
        conflict_run_id,
        conflict_status: None,
        step_result: Some(step_result),
        hook_get_conflict_test_data: "parallel_step_completed_with_registration".into(),
    })
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ParallelSteps {
    token: String,
    custom_data: String,
    step_a_result: Timed,
    step_b_result: Timed,
    hook_get_conflict_test_data: String,
}

#[workflow]
async fn hookGetConflictThenStepParallelWorkflow(
    token: String,
    custom_data: String,
) -> Result<ParallelSteps> {
    let hook = hook_with_data::<Value>(&token, &custom_data);
    let step_b = async {
        hook.get_conflict().await?;
        Ok::<_, Error>(timedDelayStep(100, "B".into()).await)
    };
    let (step_b_result, step_a_result) =
        workflow::join!(step_b, timedDelayStep(10_000, "A".into()));
    let step_b_result = step_b_result?;
    hook.dispose();
    Ok(ParallelSteps {
        token,
        custom_data,
        step_a_result,
        step_b_result,
        hook_get_conflict_test_data: "registration_then_step_runs_in_parallel".into(),
    })
}

#[workflow]
async fn hookMinRetentionWorkflow(token: String, min_retention_ms: u64) -> Result<Value> {
    let options = HookOptions::new()
        .token(token)
        .min_retention(ms(min_retention_ms));
    match create_hook_with::<Value>(options).get_conflict().await? {
        Some(run_id) => {
            let status = get_run::<Value>(&run_id)?.status().await?;
            Ok(json!({
                "role": "duplicate",
                "conflictRunId": run_id,
                "conflictStatus": status,
            }))
        }
        None => Ok(json!({ "role": "owner" })),
    }
}

#[workflow]
async fn hookClaimOnlyMutexWorkflow(token: String, hold_ms: u64) -> Result<Value> {
    let hook = hook::<Value>(token);
    let outcome = match hook.get_conflict().await? {
        Some(run_id) => json!({ "role": "duplicate", "conflictRunId": run_id }),
        None => {
            let work = timedDelayStep(hold_ms, "A".into()).await;
            json!({ "role": "owner", "workEndedAt": work.ended_at })
        }
    };
    hook.dispose();
    Ok(outcome)
}

#[workflow]
async fn hookAdoptOwnerResultWorkflow(token: String, marker: String) -> Result<Value> {
    let mut hook = hook::<Value>(token);
    let outcome = match hook.get_conflict().await? {
        Some(run_id) => {
            let adopted: Value = get_run(&run_id)?.return_value().await?;
            json!({ "role": "duplicate", "conflictRunId": run_id, "adopted": adopted })
        }
        None => {
            let payload = hook.next().await?;
            json!({ "role": "owner", "marker": marker, "value": payload["value"] })
        }
    };
    hook.dispose();
    Ok(outcome)
}

#[step]
async fn forwardPayloadToOwner(token: String, message: String) -> Result<()> {
    resume_hook(&token, &json!({ "message": message })).await
}

#[workflow]
async fn hookSignalOwnerWorkflow(token: String, message: String) -> Result<Value> {
    let mut hook = hook::<Value>(&token);
    let outcome = match hook.get_conflict().await? {
        Some(run_id) => {
            forwardPayloadToOwner(token, message).await?;
            json!({ "role": "duplicate", "forwardedTo": run_id })
        }
        None => {
            let payload = hook.next().await?;
            json!({ "role": "owner", "received": payload["message"] })
        }
    };
    hook.dispose();
    Ok(outcome)
}

#[workflow]
async fn hookSupersedeOwnerWorkflow(token: String) -> Result<Value> {
    for attempt in 0..5 {
        let mut hook = hook::<Value>(&token);
        match hook.get_conflict().await? {
            Some(run_id) => get_run::<Value>(run_id)?.cancel().await?,
            None => {
                let payload = hook.next().await?;
                hook.dispose();
                return Ok(json!({
                    "role": "owner",
                    "attempt": attempt,
                    "received": payload["message"],
                }));
            }
        }
        hook.dispose();
    }
    Err(Error::new(format!(
        "Could not claim {token} after cancelling the owner"
    )))
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Rounds {
    received: Vec<String>,
    conflict_round: Option<u32>,
}

#[workflow]
async fn hookTokenReuseLoopWorkflow(token: String, rounds: u32) -> Result<Rounds> {
    let mut received = Vec::new();
    for round in 0..rounds {
        let mut hook = hook::<Payload>(&token);
        if hook.get_conflict().await?.is_some() {
            return Ok(Rounds {
                received,
                conflict_round: Some(round),
            });
        }
        received.push(hook.next().await?.message);
        hook.dispose();
    }
    Ok(Rounds {
        received,
        conflict_round: None,
    })
}

#[derive(Serialize, Deserialize)]
struct Item {
    #[serde(rename = "type")]
    kind: String,
    id: Option<u64>,
    #[serde(default)]
    done: Option<bool>,
}

#[step]
async fn processPayload(payload: Item) -> Value {
    json!({ "processed": true, "type": payload.kind, "id": payload.id })
}

/// The sleep is dropped, which leaves its wait recorded beside the hook.
#[workflow]
async fn hookWithSleepWorkflow(token: String) -> Result<Vec<Value>> {
    let mut hook = hook::<Item>(token);
    drop(sleep(DAY));
    let mut results = Vec::new();
    loop {
        let payload = hook.next().await?;
        let done = payload.done == Some(true);
        results.push(processPayload(payload).await);
        if done {
            hook.dispose();
            return Ok(results);
        }
    }
}

#[workflow]
async fn hookWithSleepFinalStepWorkflow(token: String) -> Result<Value> {
    let mut hook = hook::<Item>(token);
    drop(sleep(DAY));
    let mut seen = Vec::new();
    loop {
        let payload = hook.next().await?;
        seen.extend(payload.id);
        if payload.done == Some(true) {
            let final_result = processPayload(payload).await;
            hook.dispose();
            return Ok(json!({ "seen": seen, "finalResult": final_result }));
        }
    }
}

#[derive(Deserialize)]
struct Text {
    value: String,
}

/// Waits for the hook's next value at most `wait`, and otherwise returns
/// `late`. A wait that loses takes no payload from the hook.
async fn value_or(hook: &mut Hook<Text>, wait: std::time::Duration, late: &str) -> Result<String> {
    workflow::select! {
        payload = hook.next() => Ok(payload?.value),
        () = sleep(wait) => Ok(late.to_owned()),
    }
}

#[workflow]
async fn hookRaceAfterLostRaceWorkflow(token: String) -> Result<Value> {
    let mut hook = hook::<Text>(token);
    let first = workflow::select! {
        payload = hook.next() => payload.map(|_| "hook")?,
        () = sleep(secs(1)) => "sleep",
    };
    let second = value_or(&mut hook, secs(30), "timeout").await?;
    hook.dispose();
    Ok(json!({ "first": first, "second": second }))
}

#[workflow]
async fn hookRaceLoopAfterLostRacesWorkflow(token: String) -> Result<Value> {
    let mut hook = hook::<Text>(token);
    let lost = [
        value_or(&mut hook, secs(1), "sleep").await?,
        value_or(&mut hook, secs(1), "sleep").await?,
    ];
    let delivered = value_or(&mut hook, secs(30), "timeout").await?;
    let next = value_or(&mut hook, secs(30), "timeout").await?;
    hook.dispose();
    Ok(json!({ "lost": lost, "delivered": delivered, "next": next }))
}

#[step]
async fn hookRaceReminderStep() {
    tokio::time::sleep(secs(5)).await;
}

/// Both races await one shared future of the hook's first payload.
#[workflow]
async fn hookRaceOncePromiseWorkflow(token: String) -> Result<Value> {
    let mut hook = hook::<Text>(token);
    let approval = async { hook.next().await.map(|payload| payload.value) }
        .boxed_local()
        .shared();
    let first = workflow::select! {
        value = approval.clone() => value?,
        () = sleep(secs(1)) => "timeout".into(),
    };
    hookRaceReminderStep().await;
    let second = workflow::select! {
        value = approval => value?,
        () = sleep(secs(30)) => "timeout".into(),
    };
    Ok(json!({ "first": first, "second": second }))
}

#[step]
async fn writeAbortSignal(reason: Option<String>, expired: bool) -> Result<()> {
    let writer = workflow::stream::writer("").await?;
    let message = json!({ "type": "abort", "reason": reason, "expired": expired });
    writer.write_value(&message).await?;
    writer.close().await
}

#[derive(Deserialize)]
struct AbortRequest {
    reason: Option<String>,
}

#[workflow]
async fn distributedAbortControllerWorkflow(
    id: String,
    ttl_ms: u64,
    grace_ms: u64,
) -> Result<Value> {
    let started_at = workflow::now();
    let mut hook = hook::<AbortRequest>(format!("distributed-abort:{id}"));
    let (reason, expired) = match future::timeout(ms(ttl_ms), hook.next()).await {
        Ok(payload) => (payload?.reason, false),
        Err(_) => (Some("Controller expired".to_owned()), true),
    };
    writeAbortSignal(reason.clone(), expired).await?;
    if expired {
        // The hook stays until the grace period after the TTL ends.
        let ends_at = started_at + ms(ttl_ms) + ms(grace_ms);
        if workflow::now() < ends_at {
            workflow::sleep_until(ends_at).await;
        }
    }
    Ok(json!({ "aborted": true, "reason": reason, "expired": expired }))
}
