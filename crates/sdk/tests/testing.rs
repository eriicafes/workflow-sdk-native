//! The test helpers of `workflow::worlds::testing`: runs to completion on a
//! temporary Local World, waiting for sleeps and hooks, resuming hooks and
//! webhooks, reading the event log, and virtual time on a paused Tokio
//! clock.

#![cfg(all(feature = "testing", not(feature = "client")))]

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use workflow::worlds::testing::{
    TestWorld, WaitForHookOptions, WaitOptions, events, wait_for_hook, wait_for_hook_with,
    wait_for_sleep, wait_for_sleep_with,
};
use workflow::{StopSleepOptions, WorkflowRunStatus, step, workflow};
use workflow_sdk_rs_core::protocol::event::EventType;

const DAY: Duration = Duration::from_secs(86_400);

#[step]
async fn invoice(customer: String) -> String {
    format!("invoice for {customer}")
}

#[workflow]
async fn monthly(customer: String) -> Result<u32, workflow::Error> {
    invoice(customer.clone()).await;
    workflow::sleep(30 * DAY).await;
    invoice(customer).await;
    Ok(2)
}

#[workflow]
async fn add(a: u32, b: u32) -> u32 {
    a + b
}

#[derive(Serialize, Deserialize)]
struct Approval {
    approved: bool,
}

#[workflow]
async fn review(order: String) -> Result<bool, workflow::Error> {
    let approval = workflow::create_hook_with::<Approval>(
        workflow::HookOptions::new().token(format!("approve:{order}")),
    )
    .await?;
    Ok(approval.approved)
}

#[workflow]
async fn two_sleeps() -> Result<(), workflow::Error> {
    workflow::sleep(DAY).await;
    workflow::sleep(DAY).await;
    Ok(())
}

#[workflow]
async fn callback() -> Result<String, workflow::Error> {
    let request = workflow::create_hook_with::<workflow::devalue::Request>(
        workflow::HookOptions::new().is_webhook(true),
    )
    .await?;
    Ok(format!("{} {}", request.method, request.url))
}

/// Drops a lock call before its slot arrives, and returns whether the next
/// lock call after the slot's lease fails with a `LockLostError`.
#[workflow]
async fn abandoned_lock() -> Result<bool, workflow::Error> {
    let options = workflow::LockOptions::new().lease(Duration::from_secs(60));
    let mut call = Box::pin(workflow::lock("abandoned", options));
    std::future::poll_fn(|cx| {
        assert!(call.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(call);
    workflow::sleep(DAY).await;
    match workflow::lock("another", workflow::LockOptions::new()).await {
        Ok(_) => Ok(false),
        Err(error) => Ok(workflow::LockLostError::is(&error)),
    }
}

static ATTEMPTS: AtomicU32 = AtomicU32::new(0);

/// Fails its first two attempts, each retried after an hour.
#[step]
async fn unreliable() -> Result<SystemTime, workflow::Error> {
    if ATTEMPTS.fetch_add(1, Ordering::SeqCst) < 2 {
        return Err(workflow::RetryableError::new(
            workflow::Error::new("not yet"),
            Duration::from_secs(3_600),
        )
        .into());
    }
    Ok(workflow::now())
}

#[workflow]
async fn patient() -> Result<(SystemTime, SystemTime), workflow::Error> {
    let started = workflow::now();
    let done = unreliable().await?;
    Ok((started, done))
}

/// How many times [`varies`] ran: each run of its body adds a step of
/// another argument, which no replay repeats.
static VARIED: AtomicU32 = AtomicU32::new(0);

#[step]
async fn echo(value: u32) -> u32 {
    value
}

#[workflow]
async fn varies() -> u32 {
    let seen = VARIED.fetch_add(1, Ordering::SeqCst);
    echo(seen).await
}

#[workflow]
async fn steady(values: Vec<u32>) -> u32 {
    let mut total = 0;
    for value in values {
        total += echo(value).await;
        workflow::sleep(Duration::from_millis(1)).await;
    }
    total
}

#[tokio::test(flavor = "multi_thread")]
async fn completed_runs_are_replayed_once_more() {
    let world = TestWorld::new();
    assert_eq!(world.run(steady, vec![1, 2, 3]).await.unwrap(), 6);
    let error = world.run(varies, ()).await.unwrap_err();
    assert!(
        error
            .message()
            .contains("the workflow is not deterministic"),
        "{error:?}"
    );
    assert!(error.message().contains("command 1"), "{error:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_replay_check_can_be_turned_off() {
    let world = TestWorld::new().replay_check(false);
    world.run(varies, ()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_completes_in_process() {
    let world = TestWorld::new();
    assert_eq!(world.run(add, (2, 3)).await.unwrap(), 5);
    let run = world.start(add, (4, 5)).await.unwrap();
    assert_eq!(run.return_value().await.unwrap(), 9);
    assert_eq!(run.status().await.unwrap(), WorkflowRunStatus::Completed);
    world.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pending_sleep_is_found_and_woken() {
    let world = TestWorld::new();
    let run = world.start(monthly, "c_1".to_owned()).await.unwrap();
    let sleep = wait_for_sleep(&run).await.unwrap();
    let woken = run
        .wake_up_with(StopSleepOptions::new().correlation_ids([sleep]))
        .await
        .unwrap();
    assert_eq!(woken.stopped_count, 1);
    assert_eq!(run.return_value().await.unwrap(), 2);

    // The log holds both invoices around the completed sleep.
    let types: Vec<EventType> = events(&run)
        .await
        .unwrap()
        .iter()
        .map(|event| event.kind.event_type())
        .collect();
    let at = |kind| types.iter().position(|t| *t == kind).unwrap();
    assert!(at(EventType::WaitCreated) < at(EventType::WaitCompleted));
    assert_eq!(
        types
            .iter()
            .filter(|t| **t == EventType::StepCompleted)
            .count(),
        2
    );
    assert_eq!(types.last(), Some(&EventType::RunCompleted));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sleep_being_woken_is_skipped_for_the_next() {
    let world = TestWorld::new();
    let run = world.start(two_sleeps, ()).await.unwrap();
    let first = wait_for_sleep(&run).await.unwrap();
    run.wake_up_with(StopSleepOptions::new().correlation_ids([first.clone()]))
        .await
        .unwrap();
    let second = wait_for_sleep(&run).await.unwrap();
    assert_ne!(first, second);
    run.wake_up().await.unwrap();
    run.return_value().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pending_hook_is_found_and_resumed() {
    let world = TestWorld::new();
    let run = world.start(review, "42".to_owned()).await.unwrap();
    let hook = wait_for_hook(&run).await.unwrap();
    assert_eq!(hook.token, "approve:42");
    let same = wait_for_hook_with(&run, WaitForHookOptions::new().token("approve:42"))
        .await
        .unwrap();
    assert_eq!(same.hook_id, hook.hook_id);
    world
        .resume_hook(&hook.token, &Approval { approved: true })
        .await
        .unwrap();
    assert!(run.return_value().await.unwrap());
}

/// Sums the first three payloads sent to its hook, read as a stream.
#[workflow]
async fn scans(order: String) -> Result<u32, workflow::Error> {
    use futures_util::{StreamExt, TryStreamExt};
    let hook = workflow::create_hook_with::<u32>(
        workflow::HookOptions::new().token(format!("scans:{order}")),
    );
    let received: Vec<u32> = hook.take(3).try_collect().await?;
    Ok(received.into_iter().sum())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hook_is_a_stream_of_its_payloads() {
    let world = TestWorld::new();
    let run = world.start(scans, "9".to_owned()).await.unwrap();
    let hook = wait_for_hook(&run).await.unwrap();
    for scan in [1_u32, 2, 4] {
        world.resume_hook(&hook.token, &scan).await.unwrap();
    }
    assert_eq!(run.return_value().await.unwrap(), 7);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_wait_helpers_time_out() {
    let world = TestWorld::new();
    let run = world.start(review, "7".to_owned()).await.unwrap();
    wait_for_hook(&run).await.unwrap();
    let quick = WaitOptions::new()
        .timeout(Duration::from_millis(200))
        .poll_interval(Duration::from_millis(20));
    let error = wait_for_sleep_with(&run, quick).await.unwrap_err();
    assert!(error.to_string().contains("no pending sleep"), "{error}");
    let error = wait_for_hook_with(
        &run,
        WaitForHookOptions::new().token("approve:other").wait(quick),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("\"approve:other\""), "{error}");
    run.cancel().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_webhook_is_sent_a_request() {
    let world = TestWorld::new();
    let run = world.start(callback, ()).await.unwrap();
    let hook = wait_for_hook(&run).await.unwrap();
    assert!(hook.is_webhook);
    let request = http::Request::post("/ignored?ref=1")
        .header("content-type", "text/plain")
        .body(Bytes::from_static(b"paid"))
        .unwrap();
    let response = world.resume_webhook(&hook.token, request).await;
    assert_eq!(response.status(), 202);
    let answer = run.return_value().await.unwrap();
    assert!(
        answer.starts_with("POST ")
            && answer.ends_with(&format!(
                "/.well-known/workflow/v1/webhook/{}?ref=1",
                hook.token
            )),
        "{answer}"
    );
    let missing = http::Request::post("/").body(Bytes::new()).unwrap();
    let response = world.resume_webhook("tok_missing", missing).await;
    assert_eq!(response.status(), 404);
}

#[tokio::test(start_paused = true)]
async fn a_month_long_sleep_ends_on_a_paused_clock() {
    let world = TestWorld::new();
    let started = workflow::now();
    let run = world.start(monthly, "c_2".to_owned()).await.unwrap();
    // The paused clock moves to the run's timer while the test sleeps.
    tokio::time::sleep(30 * DAY + Duration::from_secs(60)).await;
    assert_eq!(run.status().await.unwrap(), WorkflowRunStatus::Completed);
    assert_eq!(run.return_value().await.unwrap(), 2);
    let elapsed = workflow::now().duration_since(started).unwrap();
    assert!(elapsed >= 30 * DAY, "{elapsed:?}");
    // The run's own times are a month apart.
    let created = run.created_at().await.unwrap();
    let completed = run.completed_at().await.unwrap().unwrap();
    assert!(completed.duration_since(created).unwrap() >= 30 * DAY);
}

#[tokio::test(start_paused = true)]
async fn retry_delays_pass_on_a_paused_clock() {
    let world = TestWorld::new();
    let run = world.start(patient, ()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(3 * 3_600)).await;
    let (started, done) = run.return_value().await.unwrap();
    // Two retries an hour apart, in the step's own reading of the time.
    let waited = done.duration_since(started).unwrap();
    assert!(waited >= Duration::from_secs(2 * 3_600), "{waited:?}");
    assert_eq!(ATTEMPTS.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn a_slot_that_arrives_after_its_call_was_dropped_is_held() {
    let world = TestWorld::new();
    let run = world.start(abandoned_lock, ()).await.unwrap();
    assert!(run.return_value().await.unwrap());
}
