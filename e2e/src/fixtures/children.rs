//! Runs workflows and steps start, and wait on.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use workflow::{
    FatalError, HookOptions, Run, StartOptions, WritableStream, create_hook, create_hook_with,
    future, get_run, get_writable, resume_hook, sleep, start_with, step, workflow,
};

use super::steps::doubleValue;
use super::streams::stepCloseOutputStream;
use super::{Result, fixtures, secs};

fixtures! {
    workflows: [
        awaitChildReturnValueWorkflow,
        awaitChildrenFanOutWorkflow,
        awaitStartHookedChildWorkflow,
        childWorkflow,
        childWorkflowWithHookSignal,
        fibonacciWorkflow,
        gatedChildWorkflow,
        slowChildWorkflow,
        spawnWorkflowFromStepWorkflow,
        startFromWorkflow,
        writableForwardedChildWorkflow,
        writableForwardedFromStepWorkflow,
        writableForwardedFromWorkflowWorkflow,
    ],
    steps: [
        awaitWorkflowResult,
        processAndSignalParent,
        spawnChildWorkflow,
        startChildWithStepWritable,
        startChildWithWorkflowWritable,
        writeBytesToWritable,
    ],
}

#[workflow]
async fn childWorkflow(value: i64) -> Value {
    json!({ "childResult": doubleValue(value).await, "originalValue": value })
}

#[step]
async fn spawnChildWorkflow(value: i64) -> Result<String> {
    Ok(childWorkflow.start(value).await?.run_id().to_owned())
}

#[step]
async fn awaitWorkflowResult(run_id: String) -> Result<Value> {
    get_run(run_id)?.return_value().await
}

#[workflow]
async fn spawnWorkflowFromStepWorkflow(input: i64) -> Result<Value> {
    let child_run_id = spawnChildWorkflow(input).await?;
    let child_result = awaitWorkflowResult(child_run_id.clone()).await?;
    Ok(json!({
        "parentInput": input,
        "childRunId": child_run_id,
        "childResult": child_result,
    }))
}

#[derive(Serialize, Deserialize)]
struct Processed {
    processed: i64,
}

#[step]
async fn processAndSignalParent(hook_token: String, value: i64) -> Result<Processed> {
    let processed = Processed {
        processed: value * 3,
    };
    resume_hook(&hook_token, &processed).await?;
    Ok(processed)
}

#[workflow]
async fn childWorkflowWithHookSignal(hook_token: String, value: i64) -> Result<Processed> {
    processAndSignalParent(hook_token, value).await
}

#[workflow]
async fn startFromWorkflow(input: i64) -> Result<Value> {
    let mut hook = create_hook::<Processed>();
    let child = childWorkflowWithHookSignal
        .start(hook.token().to_owned(), input)
        .await?;
    let signal = hook.next().await?;
    Ok(json!({
        "parentInput": input,
        "childRunId": child.run_id(),
        "signalFromChild": signal,
    }))
}

#[workflow]
async fn slowChildWorkflow(value: i64, fail: bool) -> Result<i64> {
    sleep(secs(2)).await;
    if fail {
        return Err(FatalError::msg(format!("slow child failed for {value}")).into());
    }
    Ok(doubleValue(value).await)
}

#[workflow]
async fn awaitChildReturnValueWorkflow(value: i64, fail: bool) -> Result<Value> {
    let child = slowChildWorkflow.start(value, fail).await?;
    Ok(match child.return_value().await {
        Ok(result) => json!({ "childRunId": child.run_id(), "childResult": result }),
        Err(error) => json!({
            "childRunId": child.run_id(),
            "childError": error.name(),
            "childErrorCause": error.cause().map(workflow::Error::message),
        }),
    })
}

#[workflow]
async fn gatedChildWorkflow(token: String, value: i64) -> Result<i64> {
    let mut hook = create_hook_with::<Value>(HookOptions::new().token(token));
    hook.next().await?;
    let doubled = doubleValue(value).await;
    hook.dispose();
    Ok(doubled)
}

#[workflow]
async fn awaitChildrenFanOutWorkflow(values: Vec<i64>, token_prefix: String) -> Result<Value> {
    let runs = future::try_join_all(
        values
            .into_iter()
            .enumerate()
            .map(|(i, value)| gatedChildWorkflow.start(format!("{token_prefix}:{i}"), value)),
    )
    .await?;
    let results = future::try_join_all(runs.iter().map(Run::return_value)).await?;
    let ids: Vec<&str> = runs.iter().map(Run::run_id).collect();
    Ok(json!({ "childRunIds": ids, "results": results }))
}

#[workflow]
async fn awaitStartHookedChildWorkflow(token: String, value: i64) -> Result<Value> {
    let options = StartOptions::new().hook(token.clone());
    let child = start_with(gatedChildWorkflow, (token, value), options).await?;
    let result = child.return_value().await?;
    Ok(json!({ "childRunId": child.run_id(), "childResult": result }))
}

#[workflow]
async fn fibonacciWorkflow(n: u32) -> Result<u64> {
    if n <= 1 {
        return Ok(n.into());
    }
    let (a, b) = workflow::try_join!(
        fibonacciWorkflow.start(n - 1),
        fibonacciWorkflow.start(n - 2)
    )?;
    let (a, b) = workflow::try_join!(a.return_value(), b.return_value())?;
    Ok(a + b)
}

#[step]
async fn writeBytesToWritable(writable: WritableStream, payload: String) -> Result<()> {
    writable.get_writer().await?.write(payload).await
}

#[workflow]
async fn writableForwardedChildWorkflow(
    parent_writable: WritableStream,
    payload: String,
) -> Result<String> {
    writeBytesToWritable(parent_writable, payload).await?;
    Ok("child-done".into())
}

#[step]
async fn startChildWithWorkflowWritable(
    parent_writable: WritableStream,
    payload: String,
) -> Result<String> {
    let child = writableForwardedChildWorkflow
        .start(parent_writable, payload)
        .await?;
    child.return_value().await?;
    Ok(child.run_id().to_owned())
}

#[workflow]
async fn writableForwardedFromWorkflowWorkflow(payload: String) -> Result<Value> {
    let writable = get_writable("")?;
    let child_run_id = startChildWithWorkflowWritable(writable.clone(), payload).await?;
    stepCloseOutputStream(writable).await?;
    Ok(json!({ "childRunId": child_run_id }))
}

#[step]
async fn startChildWithStepWritable(payload: String) -> Result<String> {
    let writable = get_writable("")?;
    let child = writableForwardedChildWorkflow
        .start(writable.clone(), payload)
        .await?;
    child.return_value().await?;
    writable.get_writer().await?.close().await?;
    Ok(child.run_id().to_owned())
}

#[workflow]
async fn writableForwardedFromStepWorkflow(payload: String) -> Result<Value> {
    Ok(json!({ "childRunId": startChildWithStepWritable(payload).await? }))
}
