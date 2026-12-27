//! Steps and sleeps run in order, together and against each other.

use futures_util::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use workflow::{FatalError, HookOptions, create_hook_with, future, sleep, step, workflow};

use super::steps::{Timed, add, delayMsStep, timedDelayStep};
use super::{DAY, Result, date_now, fixtures, ms, secs};

fixtures! {
    workflows: [
        addTenWorkflow,
        fetchWorkflow,
        nullByteWorkflow,
        parallelBranchesAdvanceIndependentlyWorkflow,
        parallelSleepWorkflow,
        promiseAllWorkflow,
        promiseAnyWorkflow,
        promiseRaceStressTestWorkflow,
        promiseRaceWorkflow,
        retainedInterleavingWorkflow,
        sleepInLoopWorkflow,
        sleepWinsRaceWorkflow,
        sleepWithSequentialStepsWorkflow,
        sleepingWorkflow,
        stepWinsRaceWorkflow,
    ],
    steps: [
        fetchJson,
        noopStep,
        nullByteStep,
        promiseRaceStressTestDelayStep,
        randomDelay,
        specificDelay,
        stepThatFails,
        unwrapValue,
    ],
}

#[workflow]
async fn addTenWorkflow(input: i64) -> i64 {
    let a = add(input, 2).await;
    let b = add(a, 3).await;
    add(b, 5).await
}

#[step]
async fn randomDelay(value: String) -> String {
    tokio::time::sleep(ms((workflow::random() * 3000.0) as u64)).await;
    value.to_uppercase()
}

#[workflow]
async fn promiseAllWorkflow() -> String {
    let (a, b, c) = workflow::join!(
        randomDelay("a".into()),
        randomDelay("b".into()),
        randomDelay("c".into()),
    );
    a + &b + &c
}

#[step]
async fn specificDelay(delay_ms: u64, value: String) -> Result<String> {
    tokio::time::sleep(ms(delay_ms)).await;
    Ok(value.to_uppercase())
}

#[workflow]
async fn promiseRaceWorkflow() -> Result<String> {
    future::race([
        specificDelay(10_000, "a".into()),
        specificDelay(100, "b".into()),
        specificDelay(20_000, "c".into()),
    ])
    .await
}

#[step]
async fn stepThatFails() -> Result<String> {
    Err(FatalError::msg("step failed").into())
}

#[workflow]
async fn promiseAnyWorkflow() -> Result<String> {
    let winner = future::any([
        stepThatFails().boxed_local(),
        specificDelay(100, "b".into()).boxed_local(),
        specificDelay(6_000, "c".into()).boxed_local(),
    ])
    .await?;
    Ok(winner)
}

#[step]
async fn promiseRaceStressTestDelayStep(delay_ms: u64, value: u64) -> u64 {
    tokio::time::sleep(ms(delay_ms)).await;
    value
}

#[workflow]
async fn promiseRaceStressTestWorkflow() -> Vec<u64> {
    let mut pending: Vec<_> = (0..5)
        .map(|i| Box::pin(promiseRaceStressTestDelayStep(5_000 * i, i)))
        .collect();
    let mut done = Vec::new();
    while !pending.is_empty() {
        let (value, index) = future::select_all(pending.iter_mut()).await;
        done.push(value);
        drop(pending.remove(index));
    }
    done
}

#[workflow]
async fn sleepingWorkflow(duration_ms: Option<u64>) -> Value {
    let start_time = date_now();
    sleep(ms(duration_ms.unwrap_or(10_000))).await;
    json!({ "startTime": start_time, "endTime": date_now() })
}

#[workflow]
async fn parallelSleepWorkflow() -> Value {
    let start_time = date_now();
    future::join_all((0..10).map(|_| sleep(secs(1)))).await;
    json!({ "startTime": start_time, "endTime": date_now() })
}

#[workflow]
async fn sleepWinsRaceWorkflow() -> Value {
    race_step_and_sleep(10_000, secs(1)).await
}

#[workflow]
async fn stepWinsRaceWorkflow() -> Value {
    race_step_and_sleep(1_000, secs(10)).await
}

async fn race_step_and_sleep(step_ms: u64, wait: std::time::Duration) -> Value {
    let start_time = date_now();
    let winner = workflow::select! {
        label = delayMsStep(step_ms, "step".into()) => label,
        () = sleep(wait) => "sleep".into(),
    };
    json!({ "winner": winner, "durationMs": date_now() - start_time })
}

#[derive(Serialize, Deserialize)]
struct Branches {
    chain: [Timed; 2],
    long: Timed,
}

#[workflow]
async fn parallelBranchesAdvanceIndependentlyWorkflow() -> Branches {
    let (chain, long) = workflow::join!(
        async {
            [
                timedDelayStep(500, "chain1".into()).await,
                timedDelayStep(500, "chain2".into()).await,
            ]
        },
        timedDelayStep(10_000, "long".into()),
    );
    Branches { chain, long }
}

#[derive(Serialize, Deserialize)]
struct ValueBox {
    value: i64,
}

#[step]
async fn unwrapValue(boxed: ValueBox) -> i64 {
    boxed.value
}

#[derive(Deserialize)]
struct Delta {
    delta: i64,
}

#[workflow]
async fn retainedInterleavingWorkflow(token: String) -> Result<Value> {
    let a = add(1, 2).await;
    let b = unwrapValue(ValueBox { value: a }).await;
    let (c, d) = workflow::join!(add(b, 10), add(b, 20));
    let (e, f) = workflow::join!(unwrapValue(ValueBox { value: c }), add(d, 1));
    let winner = workflow::select! {
        label = delayMsStep(100, "step".into()) => label,
        () = sleep(secs(30)) => "sleep".into(),
    };
    sleep(secs(1)).await;
    let mut hook = create_hook_with::<Delta>(HookOptions::new().token(token));
    let (payload, g) = workflow::join!(hook.next(), add(e + f, 100));
    let h = add(g, payload?.delta).await;
    hook.dispose();
    Ok(json!({
        "a": a, "b": b, "c": c, "d": d, "e": e, "f": f, "winner": winner, "g": g, "h": h,
    }))
}

#[step]
async fn nullByteStep() -> String {
    "null byte \0".into()
}

#[workflow]
async fn nullByteWorkflow() -> String {
    nullByteStep().await
}

#[step]
async fn noopStep(iteration: u64) -> Value {
    json!({ "iteration": iteration, "ts": date_now() })
}

#[workflow]
async fn sleepInLoopWorkflow() -> Value {
    let mut timestamps = Vec::new();
    for i in 0..3 {
        let result = noopStep(i).await;
        timestamps.push(result["ts"].as_u64().unwrap_or_default());
        if i < 2 {
            sleep(secs(3)).await;
        }
    }
    json!({ "totalElapsed": timestamps[2] - timestamps[0], "timestamps": timestamps })
}

/// The day's sleep, dropped, stays a recorded wait which must not hold the
/// steps up. Its flag, set once it fires, is never seen set.
#[workflow]
async fn sleepWithSequentialStepsWorkflow() -> Value {
    let mut should_cancel = false;
    let steps = async {
        let a = add(1, 2).await;
        let b = add(a, 3).await;
        (a, b, add(b, 4).await)
    };
    let timer = sleep(DAY);
    let mut steps = std::pin::pin!(steps);
    let (a, b, c) = match future::select(steps.as_mut(), timer).await {
        future::Either::Left((sums, _)) => sums,
        future::Either::Right(((), steps)) => {
            should_cancel = true;
            steps.await
        }
    };
    json!({ "a": a, "b": b, "c": c, "shouldCancel": should_cancel })
}

/// The step the Workflow SDK's `fetch` is.
#[step]
async fn fetchJson(url: String) -> std::result::Result<Value, String> {
    let response = reqwest::get(url).await.map_err(|error| error.to_string())?;
    response.json().await.map_err(|error| error.to_string())
}

#[workflow]
async fn fetchWorkflow() -> std::result::Result<Value, String> {
    fetchJson("https://jsonplaceholder.typicode.com/todos/1".into()).await
}
