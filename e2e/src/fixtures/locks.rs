//! Rate limits and locks.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use workflow::{
    LockLostError, LockOptions, LockRelease, RateLimitMaxWaitError, RateLimitOptions, future, lock,
    rate_limit, sleep, step, with_lock, workflow,
};

use super::{Result, date_now, fixtures, millis, ms, secs};

fixtures! {
    workflows: [
        lockAwaitUsingWorkflow,
        lockHoldWorkflow,
        lockKeepWorkflow,
        lockLeaseLostWorkflow,
        lockTwoInTurnWorkflow,
        rateLimitMaxWaitUncaughtWorkflow,
        rateLimitMaxWaitWorkflow,
        rateLimitParallelWorkflow,
        rateLimitSequentialWorkflow,
    ],
    steps: [lockNow, rateLimitNow],
}

/// The rate a test asks for.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Rate {
    limit: u64,
    period_ms: u64,
    burst: Option<u64>,
}

impl Rate {
    fn on(&self, key: &str) -> RateLimitOptions {
        let options = RateLimitOptions::new(key, self.limit, ms(self.period_ms));
        match self.burst {
            Some(burst) => options.burst(burst),
            None => options,
        }
    }
}

#[step]
async fn rateLimitNow() -> u64 {
    date_now()
}

#[workflow]
async fn rateLimitSequentialWorkflow(key: String, calls: u32, rate: Rate) -> Result<Value> {
    let started_at = rateLimitNow().await;
    let mut passed_at = Vec::new();
    for _ in 0..calls {
        rate_limit(rate.on(&key)).await?;
        passed_at.push(rateLimitNow().await);
    }
    Ok(json!({ "startedAt": started_at, "passedAt": passed_at }))
}

#[workflow]
async fn rateLimitParallelWorkflow(key: String, calls: u32, rate: Rate) -> Result<Value> {
    let started_at = rateLimitNow().await;
    let passed_at = future::try_join_all((0..calls).map(|_| async {
        rate_limit(rate.on(&key)).await?;
        Ok::<_, workflow::Error>(rateLimitNow().await)
    }))
    .await?;
    Ok(json!({ "startedAt": started_at, "passedAt": passed_at }))
}

#[workflow]
async fn rateLimitMaxWaitWorkflow(key: String, rate: Rate, max_wait_ms: u64) -> Result<Value> {
    rate_limit(rate.on(&key)).await?;
    let first_passed_at = rateLimitNow().await;
    let refused = rate_limit(rate.on(&key).max_wait(ms(max_wait_ms))).await;
    let rejected = refused.err().map(|error| {
        json!({
            "isRateLimitMaxWaitError": RateLimitMaxWaitError::is(&error),
            "name": error.name(),
            "key": error.downcast_ref::<RateLimitMaxWaitError>().map(|error| &error.key),
        })
    });
    let rejected_at = rateLimitNow().await;
    rate_limit(rate.on(&key)).await?;
    Ok(json!({
        "firstPassedAt": first_passed_at,
        "rejected": rejected,
        "rejectedAt": rejected_at,
        "thirdPassedAt": rateLimitNow().await,
    }))
}

#[workflow]
async fn rateLimitMaxWaitUncaughtWorkflow(
    key: String,
    rate: Rate,
    max_wait_ms: u64,
) -> Result<String> {
    rate_limit(rate.on(&key)).await?;
    rate_limit(rate.on(&key).max_wait(ms(max_wait_ms))).await?;
    Ok("unreachable".into())
}

#[step]
async fn lockNow() -> Result<u64> {
    Ok(date_now())
}

fn released(release: LockRelease) -> Value {
    json!({ "released": release.released, "leaseExpired": release.lease_expired })
}

#[workflow]
async fn lockHoldWorkflow(key: String, hold_ms: u64, concurrency: Option<u64>) -> Result<Value> {
    let requested_at = lockNow().await?;
    let options = LockOptions::new()
        .concurrency(concurrency.unwrap_or(1))
        .lease(secs(5 * 60));
    let slot = lock(key, options).await?;
    let (fencing_token, lease_expires_at) = (slot.fencing_token(), slot.lease_expires_at());
    let held_at = lockNow().await?;
    if hold_ms > 0 {
        sleep(ms(hold_ms)).await;
    }
    let releasing_at = lockNow().await?;
    let release = slot.release().await;
    Ok(json!({
        "requestedAt": requested_at,
        "heldAt": held_at,
        "releasingAt": releasing_at,
        "fencingToken": fencing_token,
        "leaseExpiresAt": millis(lease_expires_at),
        "released": released(release),
    }))
}

/// `with_lock` waits for the release as `await using` does, which dropping
/// the slot doesn't.
#[workflow]
async fn lockAwaitUsingWorkflow(key: String) -> Result<Value> {
    let fencing_token = with_lock(&key, LockOptions::new(), async |slot| {
        Ok::<_, workflow::Error>(slot.fencing_token())
    })
    .await?;
    let next = lock(&key, LockOptions::new()).await?;
    let next_fencing_token = next.fencing_token();
    next.release().await;
    Ok(json!({ "fencingToken": fencing_token, "nextFencingToken": next_fencing_token }))
}

/// Ends without giving its slot back, which dropping it would.
#[workflow]
async fn lockKeepWorkflow(key: String) -> Result<u64> {
    let slot = std::mem::ManuallyDrop::new(lock(key, LockOptions::new()).await?);
    Ok(slot.fencing_token())
}

/// The second call is made while the first slot is held: `join!` polls it
/// before the release.
#[workflow]
async fn lockTwoInTurnWorkflow(key: String) -> Result<Vec<u64>> {
    let first = lock(&key, LockOptions::new()).await?;
    let first_token = first.fencing_token();
    let (second, _) = workflow::join!(lock(&key, LockOptions::new()), first.release());
    let second = second?;
    let second_token = second.fencing_token();
    second.release().await;
    Ok(vec![first_token, second_token])
}

#[workflow]
async fn lockLeaseLostWorkflow(key: String) -> Result<Value> {
    let slot = lock(key, LockOptions::new().lease(secs(60))).await?;
    let (fencing_token, lease_expires_at) = (slot.fencing_token(), slot.lease_expires_at());
    sleep(secs(70)).await;
    let lost = match lockNow().await {
        Ok(_) => None,
        Err(error) => match error.downcast_ref::<LockLostError>() {
            Some(lost) => Some(json!({
                "name": error.name(),
                "isLockLost": true,
                "key": lost.key,
                "fencingToken": lost.fencing_token,
                "leaseExpiresAt": millis(lost.lease_expires_at),
            })),
            None => return Err(error),
        },
    };
    let release = slot.release().await;
    let reconciled_at = lockNow().await?;
    Ok(json!({
        "lost": lost,
        "released": released(release),
        "reconciledAt": reconciled_at,
        "fencingToken": fencing_token,
        "leaseExpiresAt": millis(lease_expires_at),
    }))
}
