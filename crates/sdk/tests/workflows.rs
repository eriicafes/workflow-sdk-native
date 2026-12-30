//! Workflows and steps run end to end on the test World.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};
mod support;

use support::AppendOnlyWorld;
use workflow::{Registry, StartOptions, StepError, step, workflow};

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
    let attempt = workflow::get_step_metadata().expect("in a step").attempt;
    if attempt <= failures {
        Err(workflow::RetryableError::new(
            workflow::Error::new(format!("attempt {attempt}")),
            Duration::from_millis(10),
        )
        .into())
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
        return Err(ChargeError::Failed(
            workflow::FatalError::new(workflow::Error::new("card declined")).into(),
        ));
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
    let hook = workflow::create_hook_with::<Approval>(
        workflow::HookOptions::new().token(format!("approval:{request}")),
    );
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
    let options =
        workflow::RateLimitOptions::new(key.clone(), 10, Duration::from_secs(60)).burst(2);
    workflow::rate_limit(options).await?;
    workflow::with_lock(key, workflow::LockOptions::new(), async |slot| {
        Ok(u64::from(add(slot.fencing_token() as u32, 0).await))
    })
    .await
}

#[workflow]
async fn refused_calls() -> Vec<String> {
    let lock = workflow::lock("$reserved", workflow::LockOptions::new()).await;
    let rate = workflow::rate_limit(workflow::RateLimitOptions::new(
        String::new(),
        1,
        Duration::from_secs(1),
    ))
    .await;
    [lock.map(|_| ()), rate]
        .into_iter()
        .map(|refused| {
            let error = refused.unwrap_err();
            format!("{}: {}", error.name(), error.message())
        })
        .collect()
}

#[workflow]
async fn parent(values: Vec<u32>) -> Result<(u32, Vec<String>), workflow::Error> {
    let mut runs = Vec::new();
    for value in values {
        runs.push(workflow::start(sum, (value, value)).await?);
    }
    let ids = runs.iter().map(|run| run.run_id().to_owned()).collect();
    runs[0].status().await?;
    // Children awaited together are read together.
    let totals = workflow::future::join_all(runs.iter().map(|run| run.return_value())).await;
    let mut total = 0;
    for result in totals {
        total += result?;
    }
    Ok((total, ids))
}

/// Released once a child of [`awaits_a_child_then_a_hook`] may end.
static CHILD_ENDS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);

#[step]
async fn child_ends() -> u32 {
    CHILD_ENDS.acquire().await.unwrap().forget();
    7
}

#[workflow]
async fn held_child() -> u32 {
    child_ends().await
}

#[workflow]
async fn awaits_a_child_then_a_hook() -> Result<u32, workflow::Error> {
    let child = workflow::start(held_child, ()).await?;
    let value = child.return_value().await?;
    let hook = workflow::create_hook_with::<u32>(
        workflow::HookOptions::new().token("after-child".to_owned()),
    );
    Ok(value + hook.await?)
}

/// Starts a child, then calls a step, then awaits both with the step
/// first: the child's start is recorded at its call, before the step, and
/// the children started in a `try_join_all` start in argument order.
#[workflow]
async fn starts_at_the_call() -> Result<(u32, u32, Vec<u32>), workflow::Error> {
    let child = workflow::start(sum, (1, 1));
    let added = add(10, 20);
    let (added, child) = workflow::future::join(added, child).await;
    let child = child?.return_value().await?;
    let starts = workflow::future::try_join_all([sum.start(2, 2), sum.start(3, 3)]).await?;
    let mut totals = Vec::new();
    for run in starts {
        totals.push(run.return_value().await?);
    }
    Ok((added, child, totals))
}

#[workflow]
async fn hooked_children() -> Result<String, workflow::Error> {
    let first = workflow::start_with(held, (), StartOptions::new().hook("child:1")).await?;
    // The running child holds the token, so the second start is refused
    // without a retry.
    match workflow::start_with(sum, (2, 2), StartOptions::new().hook("child:1")).await {
        Ok(_) => Err(workflow::Error::new("the token was claimed twice")),
        Err(error) => {
            release("release:child:1".to_owned()).await?;
            first.return_value().await?;
            let conflict = error
                .downcast_ref::<workflow::HookConflictError>()
                .ok_or_else(|| workflow::Error::new(format!("not a conflict: {error:?}")))?;
            Ok(format!("{}:{}", error.name(), conflict.token))
        }
    }
}

/// Runs until its release hook is resumed, so it holds its start hook's
/// token until then.
#[workflow]
async fn held() -> Result<(), workflow::Error> {
    workflow::create_hook_with::<bool>(
        workflow::HookOptions::new().token("release:child:1".to_owned()),
    )
    .await?;
    Ok(())
}

/// Resumes the hook `token`, waiting for its workflow to create it.
#[step]
async fn release(token: String) -> Result<(), workflow::Error> {
    let mut attempts = 0;
    loop {
        match workflow::resume_hook(&token, &true).await {
            Ok(()) => return Ok(()),
            Err(error) if attempts == 1500 => return Err(error),
            Err(_) => {
                attempts += 1;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
}

#[workflow]
async fn failing_parent() -> Result<(), workflow::Error> {
    let run = workflow::start(fails, ()).await?;
    match run.return_value().await {
        Ok(()) => Err(workflow::Error::new("the child did not fail")),
        Err(error) if workflow::WorkflowRunFailedError::is(&error) => {
            let cause = error.cause().map_or("", |cause| cause.message());
            Err(workflow::Error::new(format!("child: {cause}")))
        }
        Err(error) => Err(error),
    }
}

#[step]
async fn start_sum(value: u32) -> Result<String, workflow::Error> {
    Ok(workflow::start(sum, (value, 0)).await?.run_id().to_owned())
}

#[workflow]
async fn awaits_other_run(value: u32) -> Result<u32, workflow::Error> {
    // A run started in a step is not this run's child: a step waits for it.
    let id = start_sum(value).await?;
    workflow::get_run::<u32>(id)?.return_value().await
}

#[derive(Serialize)]
struct Progress {
    done: u32,
}

#[step]
async fn report(total: u32) -> Result<(), workflow::Error> {
    let progress = workflow::stream::writer("progress").await?;
    for done in 1..=total {
        progress.write_value(&Progress { done }).await?;
    }
    let log = workflow::stream::writer("").await?;
    log.write(b"started".to_vec()).await?;
    log.flush().await?;
    // The step's return closes `progress` and stores its chunks.
    log.close().await
}

#[workflow]
async fn reports(total: u32) -> Result<(), workflow::Error> {
    report(total).await
}

#[workflow]
async fn writes_in_workflow() -> Result<(), workflow::Error> {
    workflow::stream::writer("").await.map(|_| ())
}

/// Starts a child that never ends by itself and reports how its wait
/// ended.
#[workflow]
async fn awaits_cancelled_child() -> Result<String, workflow::Error> {
    let child = workflow::start(waits_forever, ()).await?;
    match child.return_value().await {
        Ok(()) => Err(workflow::Error::new("the child returned")),
        Err(error) => Ok(error.name().to_owned()),
    }
}

/// Waits on a hook nobody resumes.
#[workflow]
async fn waits_forever() -> Result<(), workflow::Error> {
    workflow::create_hook_with::<bool>(workflow::HookOptions::new().token("forever".to_owned()))
        .await?;
    Ok(())
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Cart {
    items: Vec<String>,
}

#[step]
async fn add_frozen_item(cart: workflow::Frozen<Cart>, item: String) -> workflow::Frozen<Cart> {
    let mut cart = cart.into_inner();
    cart.items.push(item);
    workflow::Frozen::new(cart)
}

#[step]
async fn add_plain_item(cart: Cart, item: String) -> Cart {
    let mut cart = cart;
    cart.items.push(item);
    cart
}

#[workflow]
async fn fill_cart(items: Vec<String>, freeze: bool) -> Cart {
    if freeze {
        let mut cart = workflow::Frozen::new(Cart::default());
        for item in items {
            cart = add_frozen_item(cart, item).await;
        }
        return cart.into_inner();
    }
    let mut cart = Cart::default();
    for item in items {
        cart = add_plain_item(cart, item).await;
    }
    cart
}

/// Fills a cart freezing a new copy of it before each step: each copy is a
/// new value, however equal to the one the step returned.
#[workflow]
async fn fill_refrozen_cart(items: Vec<String>) -> Cart {
    let mut cart = workflow::Frozen::new(Cart::default());
    for item in items {
        let copy = workflow::Frozen::new((*cart).clone());
        cart = add_frozen_item(copy, item).await;
    }
    cart.into_inner()
}

/// Waits with a Tokio timer, out of `#[workflow]`'s sight.
async fn tokio_pause() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

#[workflow]
async fn uses_tokio() -> u32 {
    tokio_pause().await;
    1
}

/// A future another thread wakes: at once, while workflow code polls it,
/// or once `when` returns.
struct WokenElsewhere {
    when: Option<fn()>,
    polled: bool,
}

impl std::future::Future for WokenElsewhere {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.polled {
            return std::task::Poll::Ready(());
        }
        self.polled = true;
        let waker = cx.waker().clone();
        let when = self.when;
        let thread = std::thread::spawn(move || {
            if let Some(when) = when {
                when();
                waker.wake();
                WOKEN.store(true, Ordering::SeqCst);
            } else {
                waker.wake();
            }
        });
        if when.is_none() {
            thread.join().unwrap();
        }
        std::task::Poll::Pending
    }
}

/// Whether [`slow_add`] runs, and whether a thread woke the future beside it.
static ADDING: AtomicBool = AtomicBool::new(false);
static WOKEN: AtomicBool = AtomicBool::new(false);

/// Adds once a thread woke the workflow's future, so the wake comes while
/// the step runs.
#[step]
async fn slow_add(a: u32, b: u32) -> u32 {
    ADDING.store(true, Ordering::SeqCst);
    while !WOKEN.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    a + b
}

/// Waits until [`slow_add`] runs.
fn adding() {
    while !ADDING.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn half_a_second() {
    std::thread::sleep(Duration::from_millis(500));
}

/// When [`woken_elsewhere`] wakes its future.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
enum Wake {
    /// At once, while workflow code polls it.
    AtOnce,
    /// While a step runs beside it.
    BesideStep,
    /// After the delivery ended: nothing else is outstanding.
    AfterDelivery,
}

#[workflow]
async fn woken_elsewhere(wake: Wake) -> u32 {
    match wake {
        Wake::AtOnce => {}
        Wake::BesideStep => {
            let (total, ()) = workflow::join!(
                slow_add(1, 2),
                WokenElsewhere {
                    when: Some(adding),
                    polled: false
                }
            );
            return total;
        }
        Wake::AfterDelivery => {
            WokenElsewhere {
                when: Some(half_a_second),
                polled: false,
            }
            .await;
            return 2;
        }
    }
    WokenElsewhere {
        when: None,
        polled: false,
    }
    .await;
    1
}

fn worker() -> AppendOnlyWorld {
    AppendOnlyWorld::new(Registry::registered())
}

#[tokio::test(flavor = "multi_thread")]
async fn steps_run_and_join() {
    let world = worker();
    let run = workflow::start_on(&world, sum, (2, 3)).await.unwrap();
    assert_eq!(run.return_value().await.unwrap(), 13);
}

#[tokio::test(flavor = "multi_thread")]
async fn rate_limits_and_locks_run() {
    let world = worker();
    let first = workflow::start_on(&world, guarded, "key".to_owned())
        .await
        .unwrap();
    let second = workflow::start_on(&world, guarded, "key".to_owned())
        .await
        .unwrap();
    let tokens = [
        first.return_value().await.unwrap(),
        second.return_value().await.unwrap(),
    ];
    assert_ne!(tokens[0], tokens[1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_attempts_retry() {
    let world = worker();
    // Each start's retries run at once: a retry waits whole seconds, as the
    // Workflow SDK's queue redelivers.
    let (passed, failed) = workflow::future::join(
        async {
            workflow::start_on(&world, retries, 1)
                .await
                .unwrap()
                .return_value()
                .await
        },
        async {
            workflow::start_on(&world, retries, 2)
                .await
                .unwrap()
                .return_value()
                .await
        },
    )
    .await;
    assert_eq!(passed.unwrap(), "ok on attempt 2");
    let error = failed.unwrap_err();
    assert!(error.message().contains("attempt 2"), "{error:?}");
}

/// A value that can't be serialized.
#[derive(Deserialize)]
struct Unserializable;

impl Serialize for Unserializable {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("no serialized form"))
    }
}

#[step]
async fn unserializable() -> Result<Unserializable, workflow::Error> {
    Ok(Unserializable)
}

#[workflow]
async fn catches_unserializable() -> (String, String) {
    match unserializable().await {
        Ok(_) => Default::default(),
        Err(error) => (error.name().to_owned(), error.message().to_owned()),
    }
}

/// A step whose return value can't be serialized fails without a retry, as
/// the Workflow SDK's `SerializationError` is fatal.
#[tokio::test(flavor = "multi_thread")]
async fn a_serialization_error_is_not_retried() {
    let world = worker();
    let run = workflow::start_on(&world, catches_unserializable, ())
        .await
        .unwrap();
    let (name, message) = run.return_value().await.unwrap();
    assert_eq!(name, "SerializationError");
    assert_eq!(message, "Failed to serialize step return value");
}

#[tokio::test(flavor = "multi_thread")]
async fn fatal_errors_reach_the_workflow_as_its_error_type() {
    let world = worker();
    assert_eq!(
        workflow::start_on(&world, checkout, 50)
            .await
            .unwrap()
            .return_value()
            .await
            .unwrap(),
        50
    );
    assert_eq!(
        workflow::start_on(&world, checkout, 500)
            .await
            .unwrap()
            .return_value()
            .await
            .unwrap(),
        0
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn hooks_resume_workflows() {
    let world = worker();
    let run = workflow::start_on(&world, approve, "r1".to_owned())
        .await
        .unwrap();
    let approval = Approval {
        approved: true,
        by: "ada".into(),
    };
    loop {
        match workflow::with_world(
            world.clone(),
            workflow::resume_hook("approval:r1", &approval),
        )
        .await
        {
            Ok(()) => break,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
    assert_eq!(run.return_value().await.unwrap(), "r1 approved=true by ada");
}

#[tokio::test(flavor = "multi_thread")]
async fn workflows_start_and_await_child_runs() {
    use workflow::worlds::{RunsGetInput, Storage};
    use workflow_sdk_rs_core::protocol::event::JsonValue;
    use workflow_sdk_rs_core::protocol::ids::RunId;

    let world = worker();
    let run = workflow::start_on(&world, parent, vec![1, 2, 3])
        .await
        .unwrap();
    let (total, ids) = run.return_value().await.unwrap();
    // sum(v, v) is 4v + 3 for each child.
    assert_eq!(total, 4 * 6 + 9);
    for id in ids {
        let child = world
            .runs()
            .get(RunsGetInput {
                run_id: RunId(id),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(child.attributes["$parentRunId"], run.run_id());
        assert_eq!(child.attributes["$rootRunId"], run.run_id());
        assert_eq!(
            child.execution_context.get("completionParentRunId"),
            Some(&JsonValue::String(run.run_id().to_owned()))
        );
    }

    // The parent replays to the same children.
    let again = workflow::start_on(&world, parent, vec![5]).await.unwrap();
    assert_eq!(again.return_value().await.unwrap().0, 23);
}

/// A child that ends while its parent reads the children's statuses resumes
/// the parent below the read's outcome, which the parent took ahead of its
/// write. The parent's next delivery replays the log to the same commands.
#[tokio::test(flavor = "multi_thread")]
async fn a_child_that_ends_during_the_read_of_its_status_replays() {
    let world = worker();
    world.hold_step(workflow_sdk_rs_core::protocol::worker::READ_FINISHED_RUNS_STEP);
    let run = workflow::start_on(&world, awaits_a_child_then_a_hook, ())
        .await
        .unwrap();
    world.held().await;
    CHILD_ENDS.add_permits(1);
    let resume = async {
        while workflow::with_world(world.clone(), workflow::resume_hook("after-child", &3u32))
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), resume)
        .await
        .unwrap();
    assert_eq!(run.return_value().await.unwrap(), 10);
}

#[tokio::test(flavor = "multi_thread")]
async fn child_starts_are_recorded_at_the_call() {
    use workflow::worlds::{EventsListInput, Storage};
    use workflow_sdk_rs_core::protocol::event::EventKind;
    use workflow_sdk_rs_core::protocol::ids::RunId;

    let world = worker();
    let run = workflow::start_on(&world, starts_at_the_call, ())
        .await
        .unwrap();
    let (added, child, totals) = run.return_value().await.unwrap();
    assert_eq!((added, child, totals), (30, 7, vec![11, 15]));
    let events = world
        .events()
        .list(EventsListInput {
            run_id: RunId(run.run_id().to_owned()),
            ..Default::default()
        })
        .await
        .unwrap()
        .data;
    let created: Vec<&str> = events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::StepCreated(data) => Some(data.step_name.as_str()),
            EventKind::StepStarted(data) if data.attempt <= 1 => Some(data.step_name.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(
        created.first().copied(),
        Some("step//workflow//start_child"),
        "{created:?}"
    );
    assert!(created[1].ends_with("//add"), "{created:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn child_start_hooks_are_refused_once_taken() {
    let world = worker();
    let run = workflow::start_on(&world, hooked_children, ())
        .await
        .unwrap();
    assert_eq!(
        run.return_value().await.unwrap(),
        "HookConflictError:child:1"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_child_fails_its_wait() {
    let world = worker();
    let error = workflow::start_on(&world, failing_parent, ())
        .await
        .unwrap()
        .return_value()
        .await
        .unwrap_err();
    assert!(workflow::WorkflowRunFailedError::is(&error), "{error:?}");
    assert_eq!(
        error.cause().unwrap().message(),
        "child: the workflow failed"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cancelling_a_child_over_rpc_ends_its_parents_wait() {
    use workflow::worlds::{EventsListInput, HooksGetByTokenInput, Storage};
    use workflow_sdk_rs_core::protocol::event::EventType;
    use workflow_sdk_rs_core::protocol::ids::RunId;

    let world = worker();
    let run = workflow::start_on(&world, awaits_cancelled_child, ())
        .await
        .unwrap();
    let child = loop {
        let input = HooksGetByTokenInput {
            token: "forever".to_owned(),
            ..Default::default()
        };
        match world.hooks().get_by_token(input).await {
            Ok(hook) => break hook.run_id,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    // The parent parks on its completion hook once it has read its child,
    // behind a safety timer minutes away.
    loop {
        let input = EventsListInput {
            run_id: RunId(run.run_id().to_owned()),
            ..Default::default()
        };
        let events = world.events().list(input).await.unwrap().data;
        if events
            .iter()
            .any(|event| event.kind.event_type() == EventType::WaitCreated)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let child = workflow::with_world(world.clone(), async { workflow::get_run::<()>(child.0) });
    child.await.unwrap().cancel().await.unwrap();

    let name = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("the parent's wait ended")
        .unwrap();
    assert_eq!(name, "WorkflowRunCancelledError");
}

#[tokio::test(flavor = "multi_thread")]
async fn results_of_runs_whose_data_was_deleted_are_expired() {
    use workflow::worlds::{RunsDeleteDataManyInput, Storage};
    use workflow_sdk_rs_core::protocol::ids::RunId;

    let world = worker();
    let run = workflow::start_on(&world, sum, (2, 3)).await.unwrap();
    assert_eq!(run.return_value().await.unwrap(), 13);
    let input = RunsDeleteDataManyInput {
        run_ids: vec![RunId(run.run_id().to_owned())],
    };
    world.runs().delete_data_many(input).await.unwrap();
    let error = run.return_value().await.unwrap_err();
    assert_eq!(error.name(), "RunExpiredError", "{error:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn workflows_await_runs_they_did_not_start() {
    let world = worker();
    let run = workflow::start_on(&world, awaits_other_run, 4)
        .await
        .unwrap();
    // sum(4, 0) is 2 * 4 + 3.
    assert_eq!(run.return_value().await.unwrap(), 11);
}

#[tokio::test(flavor = "multi_thread")]
async fn steps_write_streams_a_workflow_sdk_reader_reads() {
    use base64::Engine;
    use workflow_sdk_rs_core::envelope;

    let world = worker();
    let run = workflow::start_on(&world, reports, 3).await.unwrap();
    run.return_value().await.unwrap();
    let stored = format!("{}_user", run.run_id().replacen("wrun_", "strm_", 1));
    let values = |chunks: Vec<Vec<u8>>| -> Vec<String> {
        let mut values = Vec::new();
        for chunk in chunks {
            let mut rest = chunk.as_slice();
            while !rest.is_empty() {
                let length = u32::from_be_bytes(rest[..4].try_into().unwrap()) as usize;
                let opened = envelope::open(&rest[4..4 + length], None).unwrap();
                values.push(String::from_utf8(opened).unwrap());
                rest = &rest[4 + length..];
            }
        }
        values
    };
    let named = format!(
        "{stored}_{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("progress")
    );
    let progress = values(stream_chunks(&world, run.run_id(), &named).await);
    assert_eq!(progress.len(), 3);
    assert_eq!(progress[2], r#"[{"done":1},3]"#);
    let log = values(stream_chunks(&world, run.run_id(), &stored).await);
    assert_eq!(log.len(), 1);
    assert_eq!(log[0], r#"[["Uint8Array",1],"c3RhcnRlZA=="]"#);

    let error = workflow::start_on(&world, writes_in_workflow, ())
        .await
        .unwrap()
        .return_value()
        .await
        .unwrap_err();
    assert!(
        workflow::UnavailableInWorkflowContextError::is(error.cause().unwrap()),
        "{error:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn failures_fail_the_run() {
    let world = worker();
    let error = workflow::start_on(&world, panics, ())
        .await
        .unwrap()
        .return_value()
        .await
        .unwrap_err();
    assert!(error.message().contains("the step panicked"), "{error:?}");
    let run = workflow::start_on(&world, fails, ()).await.unwrap();
    let error = run.return_value().await.unwrap_err();
    let failed = error
        .downcast_ref::<workflow::WorkflowRunFailedError>()
        .unwrap();
    assert_eq!(failed.run_id, run.run_id());
    assert_eq!(failed.error_code.as_deref(), Some("USER_ERROR"));
    assert_eq!(error.cause().unwrap().message(), "the workflow failed");
    assert!(error.is_fatal());
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_calls_are_worded_with_the_sdks_api_names() {
    let world = worker();
    let refused = workflow::start_on(&world, refused_calls, ())
        .await
        .unwrap()
        .return_value()
        .await
        .unwrap();
    assert_eq!(
        refused,
        [
            "RangeError: lock key \"$reserved\" has the reserved prefix \"$\" without LockOptions::allow_reserved_key",
            "RangeError: rate limit key is empty",
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn tokio_in_workflow_code_fails_the_run() {
    let world = worker();
    let error = workflow::start_on(&world, uses_tokio, ())
        .await
        .unwrap()
        .return_value()
        .await
        .unwrap_err();
    assert!(
        error.message().contains("workflow code used Tokio"),
        "{error:?}"
    );
    let cause = error.cause().and_then(|cause| cause.cause());
    assert!(
        cause.is_some_and(|cause| cause.message().contains("Tokio 1.x")),
        "{error:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn futures_woken_outside_the_replay_fail_the_run() {
    let world = worker();
    for wake in [Wake::AtOnce, Wake::BesideStep, Wake::AfterDelivery] {
        let run = workflow::start_on(&world, woken_elsewhere, wake)
            .await
            .unwrap();
        let error = tokio::time::timeout(Duration::from_secs(30), run.return_value())
            .await
            .unwrap_or_else(|_| panic!("{wake:?}: the run never ended"))
            .unwrap_err();
        assert!(
            error.message().contains("not a workflow operation"),
            "{wake:?}: {error:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn replays_read_the_same_time_and_randomness() {
    let world = worker();
    let (value, id, _) = workflow::start_on(&world, deterministic, ())
        .await
        .unwrap()
        .return_value()
        .await
        .unwrap();
    assert!(value < 1000);
    assert_eq!(id.len(), 36);
    assert_eq!(&id[14..15], "4");
}

#[step]
async fn fallible(fail: bool) -> Result<u32, workflow::Error> {
    if fail {
        return Err(workflow::FatalError::msg("refused").into());
    }
    Ok(7)
}

/// Races a step that may fail, which loses when it fails, against a sleep,
/// and a branch whose precondition is false.
#[workflow]
async fn select_skips(fail: bool) -> String {
    // The step that succeeds wins however long it takes.
    let timeout = Duration::from_millis(if fail { 50 } else { 3_600_000 });
    workflow::select! {
        Ok(value) = fallible(fail) => format!("step:{value}"),
        () = workflow::sleep(Duration::from_secs(3600)), if false => "never".to_owned(),
        () = workflow::sleep(timeout) => "sleep".to_owned(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn select_disables_branches_that_do_not_match() {
    let world = worker();
    for (fail, picked) in [(false, "step:7"), (true, "sleep")] {
        let run = workflow::start_on(&world, select_skips, fail)
            .await
            .unwrap();
        assert_eq!(run.return_value().await.unwrap(), picked);
    }
}

#[tokio::test]
async fn select_takes_preconditions_and_an_else_branch() {
    let ready = |value: Option<u32>| std::future::ready(value);
    let picked = workflow::select! {
        biased;
        Some(value) = ready(None) => value,
        Some(mut value) = ready(Some(2)), if false => {
            value += 1;
            value
        }
        Some(value) = ready(Some(3)) => value,
    };
    assert_eq!(picked, 3);
    let picked = workflow::select! {
        Some(value) = ready(None) => value,
        value = ready(Some(5)), if false => value.unwrap(),
        else => 0,
    };
    assert_eq!(picked, 0);
    let mut later = std::pin::pin!(async { 9 });
    let picked = workflow::select! {
        ref value = &mut later, if false => *value,
        else => 1,
    };
    assert_eq!((picked, later.await), (1, 9));
}

#[tokio::test]
#[should_panic(expected = "all branches of select! are disabled")]
async fn select_without_an_else_branch_panics_once_every_branch_is_disabled() {
    let _: u32 = workflow::select! {
        Some(value) = std::future::ready(None::<u32>) => value,
    };
}

#[tokio::test]
async fn steps_run_their_body_outside_workflows() {
    assert_eq!(add(1, 2).await, 3);
    assert!(workflow::get_step_metadata().is_none());
    assert_eq!(charge(5).await.unwrap(), 5);
}

#[test]
fn workflows_are_named_after_their_module() {
    use workflow::Workflow;
    assert_eq!(<sum as Workflow>::NAME, "workflow//workflows//sum");
}

/// The chunks written to a run's stream.
async fn stream_chunks(
    world: &impl workflow::worlds::World,
    run_id: &str,
    name: &str,
) -> Vec<Vec<u8>> {
    let mut chunks = Vec::new();
    let mut cursor = None;
    loop {
        let page = world
            .streams()
            .get_chunks(
                workflow_sdk_rs_core::protocol::client::StreamsGetChunksInput {
                    run_id: workflow_sdk_rs_core::protocol::ids::RunId(run_id.to_owned()),
                    name: name.to_owned(),
                    cursor: cursor.take(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        chunks.extend(page.data.into_iter().map(|chunk| chunk.data.0.to_vec()));
        match page.cursor {
            Some(next) if page.has_more => cursor = Some(next),
            _ => return chunks,
        }
    }
}

/// A frozen value passed from step to step is stored as state references,
/// as the Workflow SDK stores frozen values; an unfrozen one is stored
/// whole.
#[tokio::test(flavor = "multi_thread")]
async fn frozen_step_values_are_stored_as_state_references() {
    use workflow::worlds::{StepsListInput, Storage};
    use workflow_sdk_rs_core::protocol::ids::RunId;

    let world = worker();
    let items: Vec<String> = ["a", "b", "c", "d"].map(String::from).to_vec();
    for freeze in [true, false] {
        let run = workflow::start_on(&world, fill_cart, (items.clone(), freeze))
            .await
            .unwrap();
        assert_eq!(run.return_value().await.unwrap().items, items);
        let input = StepsListInput {
            run_id: RunId(run.run_id().to_owned()),
            ..StepsListInput::default()
        };
        let steps = world.steps().list(input).await.unwrap().data;
        assert_eq!(steps.len(), items.len());
        for (i, step) in steps.iter().enumerate() {
            let text = |payload: &Option<workflow_sdk_rs_core::protocol::payload::Payload>| {
                String::from_utf8_lossy(payload.as_ref().map_or(&[][..], |p| p.as_bytes()))
                    .into_owned()
            };
            let (input, output) = (text(&step.input), text(&step.output));
            assert!(!input.contains("Frozen") && !output.contains("Frozen"));
            let refs = output.contains("StateRefV1") && (i == 0 || input.contains("StateRefV1"));
            assert_eq!(refs, freeze, "freeze {freeze}: step {i} {input} {output}");
        }
    }
}

/// A frozen value a step returned is passed on as a reference to the
/// version it was read as; an equal value frozen anew is a new value,
/// written whole, as the Workflow SDK writes a new object.
#[tokio::test(flavor = "multi_thread")]
async fn frozen_values_are_known_by_identity() {
    use workflow::worlds::{StepsListInput, Storage};
    use workflow_sdk_rs_core::protocol::ids::RunId;

    let world = worker();
    let items: Vec<String> = ["a", "b", "c"].map(String::from).to_vec();
    for refreeze in [false, true] {
        let run = if refreeze {
            workflow::start_on(&world, fill_refrozen_cart, items.clone()).await
        } else {
            workflow::start_on(&world, fill_cart, (items.clone(), true)).await
        }
        .unwrap();
        assert_eq!(run.return_value().await.unwrap().items, items);
        let input = StepsListInput {
            run_id: RunId(run.run_id().to_owned()),
            ..StepsListInput::default()
        };
        let mut steps = world.steps().list(input).await.unwrap().data;
        // Step IDs increase in the order the run creates its steps, which
        // several may do in one millisecond.
        steps.sort_by(|a, b| a.step_id.cmp(&b.step_id));
        for step in &steps[1..] {
            let input = step.input.as_ref().map_or(&[][..], |p| p.as_bytes());
            let input = String::from_utf8_lossy(input);
            assert_eq!(input.contains(r#""ref""#), !refreeze, "{input}");
            assert_eq!(input.contains(r#""full""#), refreeze, "{input}");
        }
    }
}
