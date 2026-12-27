//! Hooks that take over a token another hook holds.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use workflow::{HookConflictError, HookForceClaimedError, HookOptions, create_hook_with, workflow};

use super::{HOUR, Result, fixtures};

fixtures! {
    workflows: [
        hookForceClaimClaimerWorkflow,
        hookForceClaimCollectorWorkflow,
        hookForceClaimIteratingVictimWorkflow,
        hookForceClaimOwnHookWorkflow,
        hookForceClaimRetainedVictimWorkflow,
        hookForceClaimTolerantClaimerWorkflow,
        hookForceClaimVictimWorkflow,
        hookForceClaimVictimWorkflowForced,
    ],
    steps: [],
}

#[derive(Serialize, Deserialize)]
struct Message {
    message: String,
}

#[derive(Deserialize)]
struct Numbered {
    n: u64,
}

#[workflow]
async fn hookForceClaimVictimWorkflow(token: String) -> Result<Value> {
    wait_or_lose(HookOptions::new().token(token)).await
}

#[workflow]
async fn hookForceClaimVictimWorkflowForced(token: String) -> Result<Value> {
    wait_or_lose(HookOptions::new().token(token).force()).await
}

/// Waits for a payload, and reports the claim that took the token instead.
async fn wait_or_lose(options: HookOptions) -> Result<Value> {
    let mut hook = create_hook_with::<Message>(options);
    let outcome = match hook.next().await {
        Ok(payload) => json!({ "role": "owner", "received": payload.message }),
        Err(error) => match error.downcast_ref::<HookForceClaimedError>() {
            Some(claimed) => json!({
                "role": "force_claimed",
                "claimedByRunId": claimed.claimed_by_run_id,
                "claimedByHookId": claimed.claimed_by_hook_id,
                "token": claimed.token,
            }),
            None => return Err(error),
        },
    };
    hook.dispose();
    Ok(outcome)
}

#[derive(Serialize, Deserialize)]
struct Claimer {
    role: String,
    conflict: Option<String>,
    received: String,
}

#[workflow]
async fn hookForceClaimClaimerWorkflow(token: String) -> Result<Claimer> {
    let mut hook = create_hook_with::<Message>(HookOptions::new().token(token).force());
    let conflict = hook.get_conflict().await?;
    let payload = hook.next().await?;
    hook.dispose();
    Ok(Claimer {
        role: "claimer".into(),
        conflict,
        received: payload.message,
    })
}

#[workflow]
async fn hookForceClaimIteratingVictimWorkflow(token: String) -> Result<Value> {
    let mut hook = create_hook_with::<Numbered>(HookOptions::new().token(token));
    let mut received = Vec::new();
    loop {
        match hook.next().await {
            Ok(payload) => received.push(payload.n),
            Err(error) => match error.downcast_ref::<HookForceClaimedError>() {
                Some(claimed) => {
                    hook.dispose();
                    return Ok(json!({
                        "received": received,
                        "claimedByRunId": claimed.claimed_by_run_id,
                    }));
                }
                None => return Err(error),
            },
        }
    }
}

#[workflow]
async fn hookForceClaimCollectorWorkflow(token: String, count: usize) -> Result<Value> {
    let mut hook = create_hook_with::<Numbered>(HookOptions::new().token(token).force());
    let mut received = Vec::new();
    while received.len() < count {
        received.push(hook.next().await?.n);
    }
    hook.dispose();
    Ok(json!({ "received": received }))
}

#[workflow]
async fn hookForceClaimRetainedVictimWorkflow(token: String) -> Result<Value> {
    let options = HookOptions::new().token(token).min_retention(HOUR);
    let payload = create_hook_with::<Message>(options).next().await?;
    Ok(json!({ "received": payload.message }))
}

#[workflow]
async fn hookForceClaimOwnHookWorkflow(token: String) -> Result<Value> {
    let options = HookOptions::new().token(token);
    let mut first = create_hook_with::<Message>(options.clone());
    let mut second = create_hook_with::<Message>(options.force());
    let (first_outcome, payload) = workflow::join!(first.next(), second.next());
    let first_result = match first_outcome {
        Ok(payload) => json!({ "ok": true, "message": payload.message }),
        Err(error) => match error.downcast_ref::<HookForceClaimedError>() {
            Some(claimed) => json!({ "ok": false, "claimedByRunId": claimed.claimed_by_run_id }),
            None => return Err(error),
        },
    };
    let message = payload?.message;
    first.dispose();
    second.dispose();
    Ok(json!({ "first": first_result, "second": message }))
}

#[workflow]
async fn hookForceClaimTolerantClaimerWorkflow(token: String) -> Result<Value> {
    let mut hook = create_hook_with::<Message>(HookOptions::new().token(token).force());
    let outcome = match hook.next().await {
        Ok(payload) => json!({ "role": "claimer", "received": payload.message }),
        Err(error) => match error.downcast_ref::<HookConflictError>() {
            Some(conflict) => json!({
                "role": "refused",
                "conflictingRunId": conflict.conflicting_run_id,
            }),
            None => return Err(error),
        },
    };
    hook.dispose();
    Ok(outcome)
}
