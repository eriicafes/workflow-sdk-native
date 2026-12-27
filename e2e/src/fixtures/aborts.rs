//! Abort controllers and signals in workflows, their steps and clients.

use std::cell::RefCell;
use std::pin::pin;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use workflow::{
    AbortController, AbortSignal, Error, HookOptions, create_hook, create_hook_with, future,
    resume_hook, sleep, step, workflow,
};

use super::{Result, date_now, fixtures, ms, secs};

fixtures! {
    workflows: [
        abortAfterCompletionWorkflow,
        abortAlreadyAbortedWorkflow,
        abortAnyInStepWorkflow,
        abortAnyInWorkflowWorkflow,
        abortDeterministicBranchFromStepWorkflow,
        abortDeterministicBranchWorkflow,
        abortExternalSignalInFlightWorkflow,
        abortExternalSignalWorkflow,
        abortFetchInFlightWorkflow,
        abortFetchUncaughtWorkflow,
        abortFromStepWorkflow,
        abortHookOrderingWorkflow,
        abortListenerWorkflow,
        abortParallelWorkflow,
        abortReasonWorkflow,
        abortSurvivesReplayWorkflow,
        abortThrowIfAbortedMidFlightWorkflow,
        abortThrowIfAbortedWorkflow,
        abortTimeoutWorkflow,
        abortViaHookWorkflow,
        abortVoidSleepTimeoutWorkflow,
    ],
    steps: [
        abortFromStep,
        checkSignalState,
        fetchWithSignal,
        logStep,
        longStep,
        stepCombiningSignals,
        stepPollingThrowIfAborted,
        stepThatFetchesWithSignal,
        stepThatThrowsIfAborted,
        stepWaitingOnAbortListener,
    ],
}

/// Works for 30 seconds, looking at its signal every half second.
#[step]
async fn longStep(signal: AbortSignal, ready_hook_token: Option<String>) -> Result<String> {
    if let Some(token) = ready_hook_token {
        resume_hook(&token, &json!({ "ready": true })).await?;
    }
    for _ in 0..60 {
        if signal.is_aborted() {
            return Ok("aborted".into());
        }
        tokio::time::sleep(ms(500)).await;
    }
    Ok("completed".into())
}

#[derive(Serialize, Deserialize)]
struct SignalState {
    aborted: bool,
    /// The message of the reason, which is an error in Rust. JavaScript's
    /// string reasons read as errors with the string for a message.
    reason: Option<String>,
}

#[step]
async fn checkSignalState(signal: AbortSignal) -> SignalState {
    SignalState {
        aborted: signal.is_aborted(),
        reason: reason(&signal),
    }
}

fn reason(signal: &AbortSignal) -> Option<String> {
    signal.reason().map(|reason| reason.message().to_owned())
}

#[step]
async fn abortFromStep(controller: AbortController, delay_ms: u64) {
    tokio::time::sleep(ms(delay_ms)).await;
    controller.abort_with(Error::new("aborted from step"));
}

#[workflow]
async fn abortTimeoutWorkflow() -> Result<Value> {
    let controller = AbortController::new();
    workflow::select! {
        result = longStep(controller.signal(), None) =>
            Ok(json!({ "status": "completed", "result": result? })),
        () = sleep(secs(3)) => {
            controller.abort();
            Ok(json!({ "status": "timed out", "aborted": controller.signal().is_aborted() }))
        }
    }
}

#[workflow]
async fn abortParallelWorkflow() -> Result<Value> {
    let controller = AbortController::new();
    let steps = pin!(future::try_join_all([
        longStep(controller.signal(), None),
        longStep(controller.signal(), None),
        longStep(controller.signal(), None),
    ]));
    match future::select(steps, sleep(secs(3))).await {
        future::Either::Left((results, _)) => {
            Ok(json!({ "status": "completed", "results": results? }))
        }
        future::Either::Right(((), steps)) => {
            controller.abort();
            Ok(json!({ "status": "timed out", "results": steps.await? }))
        }
    }
}

#[workflow]
async fn abortFromStepWorkflow() -> Result<Value> {
    let controller = AbortController::new();
    let (long_step_result, ()) = workflow::join!(
        longStep(controller.signal(), None),
        abortFromStep(controller.clone(), 1_000),
    );
    let state = checkSignalState(controller.signal()).await;
    Ok(json!({
        "workflowAborted": controller.signal().is_aborted(),
        "stepSawAborted": state.aborted,
        "longStepResult": long_step_result?,
    }))
}

#[workflow]
async fn abortAlreadyAbortedWorkflow() -> SignalState {
    let controller = AbortController::new();
    controller.abort_with(Error::new("pre-aborted"));
    checkSignalState(controller.signal()).await
}

#[workflow]
async fn abortReasonWorkflow() -> SignalState {
    let controller = AbortController::new();
    workflow::select! {
        _ = longStep(controller.signal(), None) => {}
        () = sleep(secs(2)) => {
            controller.abort_with(Error::new("custom timeout reason"));
        }
    }
    checkSignalState(controller.signal()).await
}

#[workflow]
async fn abortAfterCompletionWorkflow() -> Value {
    let controller = AbortController::new();
    let state = checkSignalState(controller.signal()).await;
    controller.abort();
    json!({
        "stepSawAborted": state.aborted,
        "workflowAborted": controller.signal().is_aborted(),
    })
}

#[derive(Deserialize)]
struct CancelRequest {
    reason: String,
}

#[workflow]
async fn abortViaHookWorkflow(hook_token: String) -> Result<Value> {
    let mut cancel = create_hook_with::<CancelRequest>(HookOptions::new().token(hook_token));
    let controller = AbortController::new();
    let outcome = workflow::select! {
        result = longStep(controller.signal(), None) =>
            json!({ "status": "completed", "result": result? }),
        payload = cancel.next() => {
            let reason = payload?.reason;
            controller.abort_with(Error::new(&*reason));
            json!({ "status": "cancelled", "reason": reason })
        }
    };
    cancel.dispose();
    Ok(outcome)
}

#[workflow]
async fn abortExternalSignalWorkflow(signal: AbortSignal) -> SignalState {
    checkSignalState(signal).await
}

#[workflow]
async fn abortExternalSignalInFlightWorkflow(signal: AbortSignal) -> Result<Value> {
    let mut poll_ready = create_hook::<Value>();
    let mut listener_ready = create_hook::<Value>();
    workflow::try_join!(poll_ready.get_conflict(), listener_ready.get_conflict())?;
    let poll = longStep(signal.clone(), Some(poll_ready.token().to_owned()));
    let listener = stepWaitingOnAbortListener(signal, Some(listener_ready.token().to_owned()));
    workflow::try_join!(poll_ready.next(), listener_ready.next())?;
    let (poll_result, listener_result) = workflow::try_join!(poll, listener)?;
    poll_ready.dispose();
    listener_ready.dispose();
    Ok(json!({ "pollResult": poll_result, "listenerResult": listener_result }))
}

#[workflow]
async fn abortAnyInWorkflowWorkflow() -> Value {
    let c1 = AbortController::new();
    let c2 = AbortController::new();
    let combined = AbortSignal::any([c1.signal(), c2.signal()]);
    let before = combined.is_aborted();
    c2.abort_with(Error::new("via c2"));
    json!({
        "beforeCombinedAborted": before,
        "afterCombinedAborted": combined.is_aborted(),
        "afterCombinedReason": reason(&combined),
        "c1Aborted": c1.signal().is_aborted(),
    })
}

/// How a step learned of an abort.
#[derive(Serialize, Deserialize)]
struct Seen {
    saw: bool,
    via: String,
}

/// Waits for an abort 30 seconds at most.
async fn wait_for_abort(signal: &AbortSignal) -> Seen {
    tokio::select! {
        _ = signal.aborted() => Seen { saw: true, via: "listener".into() },
        () = tokio::time::sleep(secs(30)) => Seen {
            saw: signal.is_aborted(),
            via: "timeout".into(),
        },
    }
}

#[step]
async fn stepWaitingOnAbortListener(
    signal: AbortSignal,
    ready_hook_token: Option<String>,
) -> Result<Seen> {
    if let Some(token) = ready_hook_token {
        resume_hook(&token, &json!({ "ready": true })).await?;
    }
    Ok(wait_for_abort(&signal).await)
}

#[step]
async fn stepCombiningSignals(s1: AbortSignal, s2: AbortSignal) -> Seen {
    wait_for_abort(&AbortSignal::any([s1, s2])).await
}

#[workflow]
async fn abortAnyInStepWorkflow() -> Value {
    let c1 = AbortController::new();
    let c2 = AbortController::new();
    let (seen, ()) = workflow::join!(
        stepCombiningSignals(c1.signal(), c2.signal()),
        abortFromStep(c2.clone(), 1_000),
    );
    sleep(ms(100)).await;
    json!({
        "stepResult": seen,
        "c1Aborted": c1.signal().is_aborted(),
        "c2Aborted": c2.signal().is_aborted(),
    })
}

#[workflow]
async fn abortSurvivesReplayWorkflow() -> Value {
    let controller = AbortController::new();
    let before = checkSignalState(controller.signal()).await;
    sleep(secs(1)).await;
    controller.abort_with(Error::new("after-replay"));
    let after = checkSignalState(controller.signal()).await;
    json!({
        "beforeAborted": before.aborted,
        "afterAborted": after.aborted,
        "afterReason": after.reason,
    })
}

#[step]
async fn stepThatThrowsIfAborted(signal: AbortSignal) -> Result<String> {
    signal.throw_if_aborted()?;
    Ok("should not reach here".into())
}

/// How a step failed.
fn threw(error: &Error) -> Value {
    json!({ "threw": true, "message": error.message(), "isFatal": error.is_fatal() })
}

#[workflow]
async fn abortThrowIfAbortedWorkflow() -> Value {
    let controller = AbortController::new();
    controller.abort_with(Error::new("throw-test-reason"));
    match stepThatThrowsIfAborted(controller.signal()).await {
        Ok(_) => json!({ "threw": false }),
        Err(error) => threw(&error),
    }
}

#[step]
async fn stepPollingThrowIfAborted(signal: AbortSignal) -> Result<String> {
    for _ in 0..60 {
        signal.throw_if_aborted()?;
        tokio::time::sleep(ms(500)).await;
    }
    Ok("completed".into())
}

#[workflow]
async fn abortThrowIfAbortedMidFlightWorkflow() -> Value {
    let controller = AbortController::new();
    let polling = stepPollingThrowIfAborted(controller.signal());
    let aborting = abortFromStep(controller.clone(), 1_000);
    let outcome = workflow::try_join!(polling, async {
        aborting.await;
        Ok(())
    });
    match outcome {
        Ok((result, ())) => json!({ "threw": false, "result": result }),
        Err(error) => threw(&error),
    }
}

/// How a fetch ended.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fetched {
    ok: bool,
    aborted: bool,
    status: Option<u16>,
    error: Option<String>,
    elapsed_ms: u64,
}

/// Fetches from a server that takes 30 seconds to answer.
#[step]
async fn fetchWithSignal(signal: AbortSignal) -> Result<Fetched> {
    let started_at = date_now();
    let failed = |error: &dyn std::fmt::Display| Error::new(error.to_string());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|error| failed(&error))?;
    let address = listener.local_addr().map_err(|error| failed(&error))?;
    let slow = axum::routing::get(|| async {
        tokio::time::sleep(secs(30)).await;
        axum::Json(json!({ "delayed": true }))
    });
    let app = axum::Router::new().route("/delay", slow);
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .map_err(|error| failed(&error))?;
    let request = client.get(format!("http://{address}/delay")).send();
    let mut fetched = Fetched {
        ok: false,
        aborted: false,
        status: None,
        error: None,
        elapsed_ms: 0,
    };
    match signal.run(request).await {
        Ok(Ok(response)) => {
            fetched.ok = response.status().is_success();
            fetched.status = Some(response.status().as_u16());
        }
        Ok(Err(error)) => fetched.error = Some(error.to_string()),
        Err(_) => fetched.aborted = true,
    }
    server.abort();
    fetched.elapsed_ms = date_now() - started_at;
    Ok(fetched)
}

#[workflow]
async fn abortFetchInFlightWorkflow() -> Result<Value> {
    let controller = AbortController::new();
    let fetch = pin!(fetchWithSignal(controller.signal()));
    let (winner, fetched) = match future::select(fetch, sleep(secs(2))).await {
        future::Either::Left((fetched, _)) => ("fetch", fetched?),
        future::Either::Right(((), fetch)) => {
            controller.abort();
            ("timeout", fetch.await?)
        }
    };
    Ok(json!({ "winner": winner, "fetchResult": fetched }))
}

#[workflow]
async fn abortVoidSleepTimeoutWorkflow() -> Result<Fetched> {
    let controller = AbortController::new();
    let timer = async {
        sleep(secs(2)).await;
        controller.abort();
    };
    let ((), fetched) = workflow::join!(timer, fetchWithSignal(controller.signal()));
    fetched
}

#[step]
async fn stepThatFetchesWithSignal(signal: AbortSignal) -> Result<u16> {
    let request = reqwest::get("https://example.com");
    let response = signal.run(request).await?;
    let response = response.map_err(|error| Error::new(error.to_string()))?;
    Ok(response.status().as_u16())
}

#[workflow]
async fn abortFetchUncaughtWorkflow() -> Value {
    let controller = AbortController::new();
    controller.abort();
    match stepThatFetchesWithSignal(controller.signal()).await {
        Ok(_) => json!({ "threw": false }),
        Err(error) => threw(&error),
    }
}

#[workflow]
async fn abortDeterministicBranchWorkflow() -> Value {
    let controller = AbortController::new();
    let result = if controller.signal().is_aborted() {
        "was aborted"
    } else {
        controller.abort_with(Error::new("test"));
        "just aborted"
    };
    let state = checkSignalState(controller.signal()).await;
    json!({ "result": result, "aborted": state.aborted, "reason": state.reason })
}

#[workflow]
async fn abortListenerWorkflow() -> Result<Value> {
    let controller = AbortController::new();
    let (seen, ()) = workflow::join!(
        stepWaitingOnAbortListener(controller.signal(), None),
        abortFromStep(controller.clone(), 1_000),
    );
    Ok(json!({ "stepResult": seen? }))
}

#[workflow]
async fn abortDeterministicBranchFromStepWorkflow() -> Value {
    let controller = AbortController::new();
    let before = controller.signal().is_aborted();
    let before_branch = if before {
        "unexpected-aborted"
    } else {
        "pre-abort"
    };
    abortFromStep(controller.clone(), 0).await;
    sleep(secs(1)).await;
    let after = controller.signal().is_aborted();
    let after_branch = if after {
        "post-abort"
    } else {
        "unexpected-not-aborted"
    };
    json!({
        "beforeAborted": before,
        "beforeBranch": before_branch,
        "afterAborted": after,
        "afterBranch": after_branch,
    })
}

#[step]
async fn logStep(entry: String) -> String {
    entry
}

/// Rust has no listeners a call to `abort` runs: what waits on
/// [`AbortSignal::aborted`] is ready once `abort` returns, so the workflow
/// awaits it there. The variant decides whether the hook or the abort is
/// polled first.
#[workflow]
async fn abortHookOrderingWorkflow(hook_token: String, variant: String) -> Result<Vec<String>> {
    let controller = AbortController::new();
    let signal = controller.signal();
    let mut hook = create_hook_with::<Value>(HookOptions::new().token(hook_token));
    let log = RefCell::new(Vec::<String>::new());
    let on_hook = async {
        let payload = hook.next().await?;
        let value = payload["value"].as_str().unwrap_or_default().to_owned();
        log.borrow_mut().push(format!("hook-resolved:{value}"));
        // The hook's future stays pending so that the race below ends with
        // the workflow's own.
        std::future::pending::<Result<()>>().await
    };
    let main = async {
        let on_abort = async {
            signal.aborted().await;
            log.borrow_mut().push("abort-listener".into());
        };
        if variant.ends_with("-hook-first") {
            logStep("waiting".into()).await;
        }
        controller.abort();
        on_abort.await;
        log.borrow_mut().push("after-abort".into());
        sleep(secs(10)).await;
        Result::Ok(())
    };
    if variant.starts_with("hook-first") {
        workflow::select! { ended = on_hook => ended?, ended = main => ended? };
    } else {
        workflow::select! { ended = main => ended?, ended = on_hook => ended? };
    }
    hook.dispose();
    Ok(log.into_inner())
}
