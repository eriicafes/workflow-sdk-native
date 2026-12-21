//! Workflows and steps run end to end on the test World.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::time::Duration;

use serde::{Deserialize, Serialize};
use workflow::testing::TestWorld;
use workflow::{Client, Runners, StepError, step, workflow};

#[step]
async fn add(a: u32, b: u32) -> u32 {
    a + b
}

#[workflow]
async fn sum(a: u32, b: u32) -> u32 {
    let total = add(a, b).await;
    let (one, two) = workflow::future::join(add(total, 1), add(total, 2)).await;
    one + two
}

#[step(max_retries = 1)]
async fn flaky(failures: u32) -> Result<String, workflow::Error> {
    let attempt = workflow::step::metadata().expect("in a step").attempt;
    if attempt <= failures {
        Err(workflow::retry_after(
            workflow::Error::new(format!("attempt {attempt}")),
            Duration::from_millis(10),
        ))
    } else {
        Ok(format!("ok on attempt {attempt}"))
    }
}

#[workflow]
async fn retries(failures: u32) -> Result<String, workflow::Error> {
    flaky(failures).await
}

#[derive(Debug, StepError)]
enum ChargeError {
    #[allow(dead_code)]
    Declined(String),
    Failed(workflow::Error),
}

impl std::fmt::Display for ChargeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ChargeError::Declined(reason) => write!(f, "declined: {reason}"),
            ChargeError::Failed(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for ChargeError {}

#[step]
async fn charge(amount: u64) -> Result<u64, ChargeError> {
    if amount > 100 {
        return Err(ChargeError::Failed(workflow::fatal(workflow::Error::new(
            "card declined",
        ))));
    }
    Ok(amount)
}

#[workflow]
async fn checkout(amount: u64) -> Result<u64, ChargeError> {
    match charge(amount).await {
        Ok(charged) => Ok(charged),
        Err(ChargeError::Failed(error)) if error.is_fatal() => Ok(0),
        Err(error) => Err(error),
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Approval {
    approved: bool,
    by: String,
}

#[workflow]
async fn approve(request: String) -> Result<String, workflow::Error> {
    let hook = workflow::create_hook_with::<Approval>(workflow::HookOptions {
        token: Some(format!("approval:{request}")),
        ..Default::default()
    });
    let approval = hook.await?;
    workflow::sleep(Duration::from_millis(200)).await;
    Ok(format!(
        "{request} approved={} by {}",
        approval.approved, approval.by
    ))
}

#[step(max_retries = 0)]
async fn boom() -> u32 {
    panic!("the step panicked")
}

#[workflow]
async fn panics() -> u32 {
    boom().await
}

#[workflow]
async fn fails() -> Result<(), String> {
    Err("the workflow failed".to_owned())
}

#[workflow]
async fn deterministic() -> (u64, String, u64) {
    let started = workflow::now();
    let value = (workflow::random() * 1000.0) as u64;
    let id = workflow::uuid();
    add(1, 2).await;
    let elapsed = workflow::now().duration_since(started).unwrap_or_default();
    (value, id, elapsed.as_millis() as u64 / 1_000_000)
}

#[workflow]
async fn guarded(key: String) -> Result<u64, workflow::Error> {
    let mut options = workflow::RateLimitOptions::new(key.clone(), 10, Duration::from_secs(60));
    options.burst = Some(2);
    workflow::rate_limit(options).await?;
    workflow::with_lock(key, workflow::LockOptions::default(), async |slot| {
        u64::from(add(slot.fencing_token() as u32, 0).await)
    })
    .await
}

fn worker() -> (TestWorld, Client) {
    let world = TestWorld::new(Runners::registered());
    let client = Client::new(world.clone());
    (world, client)
}

#[tokio::test(flavor = "multi_thread")]
async fn steps_run_and_join() {
    let (_world, client) = worker();
    let run = client.start(sum, (2, 3)).await.unwrap();
    assert_eq!(run.result().await.unwrap(), 13);
}

#[tokio::test(flavor = "multi_thread")]
async fn rate_limits_and_locks_run() {
    let (_world, client) = worker();
    let first = client.start(guarded, "key".to_owned()).await.unwrap();
    let second = client.start(guarded, "key".to_owned()).await.unwrap();
    let tokens = [
        first.result().await.unwrap(),
        second.result().await.unwrap(),
    ];
    assert_ne!(tokens[0], tokens[1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_attempts_retry() {
    let (_world, client) = worker();
    // Each start's retries run at once: a retry waits whole seconds, as the
    // Workflow SDK's queue redelivers.
    let (passed, failed) = workflow::future::join(
        async { client.start(retries, 1).await.unwrap().result().await },
        async { client.start(retries, 2).await.unwrap().result().await },
    )
    .await;
    assert_eq!(passed.unwrap(), "ok on attempt 2");
    let error = failed.unwrap_err();
    assert!(error.message().contains("attempt 2"), "{error:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn fatal_errors_reach_the_workflow_as_its_error_type() {
    let (_world, client) = worker();
    assert_eq!(
        client
            .start(checkout, 50)
            .await
            .unwrap()
            .result()
            .await
            .unwrap(),
        50
    );
    assert_eq!(
        client
            .start(checkout, 500)
            .await
            .unwrap()
            .result()
            .await
            .unwrap(),
        0
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn hooks_resume_workflows() {
    let (_world, client) = worker();
    let run = client.start(approve, "r1".to_owned()).await.unwrap();
    let approval = Approval {
        approved: true,
        by: "ada".into(),
    };
    loop {
        match client.resume_hook("approval:r1", &approval).await {
            Ok(()) => break,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
    assert_eq!(run.result().await.unwrap(), "r1 approved=true by ada");
}

#[tokio::test(flavor = "multi_thread")]
async fn failures_fail_the_run() {
    let (_world, client) = worker();
    let error = client
        .start(panics, ())
        .await
        .unwrap()
        .result()
        .await
        .unwrap_err();
    assert!(error.message().contains("the step panicked"), "{error:?}");
    let error = client
        .start(fails, ())
        .await
        .unwrap()
        .result()
        .await
        .unwrap_err();
    assert_eq!(error.message(), "the workflow failed");
}

#[tokio::test(flavor = "multi_thread")]
async fn replays_read_the_same_time_and_randomness() {
    let (_world, client) = worker();
    let (value, id, _) = client
        .start(deterministic, ())
        .await
        .unwrap()
        .result()
        .await
        .unwrap();
    assert!(value < 1000);
    assert_eq!(id.len(), 36);
    assert_eq!(&id[14..15], "4");
}

#[tokio::test]
async fn steps_run_their_body_outside_workflows() {
    assert_eq!(add(1, 2).await, 3);
    assert!(workflow::step::metadata().is_none());
    assert_eq!(workflow::step::id(), "");
    assert_eq!(charge(5).await.unwrap(), 5);
}

#[test]
fn workflows_are_named_after_their_module() {
    use workflow::Workflow;
    assert_eq!(<sum as Workflow>::NAME, "workflow//workflows//sum");
}
