//! Abort signals, timeouts and races in workflow and step code, run end to
//! end on the test World, through replays and incremental activations.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use workflow::future::{Either, select};
mod support;

use support::AppendOnlyWorld;
use workflow::worlds::{EventsListInput, Storage};
use workflow::{AbortController, AbortSignal, Registry, step, workflow};
use workflow_sdk_rs_core::protocol::event::EventKind;
use workflow_sdk_rs_core::protocol::ids::RunId;

/// Waits for its signal for at most a minute, and returns its reason.
#[step]
async fn wait_for_abort(signal: AbortSignal) -> Result<String, workflow::Error> {
    tokio::select! {
        reason = signal.aborted() => Err(reason),
        () = tokio::time::sleep(Duration::from_secs(60)) => Ok("never aborted".to_owned()),
    }
}

/// Like [`wait_for_abort`], but fails for good with the reason.
#[step]
async fn wait_for_abort_fatal(signal: AbortSignal) -> Result<String, workflow::Error> {
    tokio::select! {
        reason = signal.aborted() => Err(workflow::FatalError::new(reason).into()),
        () = tokio::time::sleep(Duration::from_secs(60)) => Ok("never aborted".to_owned()),
    }
}

#[step]
async fn quick(value: u32) -> Result<u32, workflow::Error> {
    Ok(value)
}

/// Aborts the controller it is handed.
#[step]
async fn abort_from_step(controller: AbortController) -> Result<(), workflow::Error> {
    controller.abort_with(workflow::Error::named("StepAbort", "the step gave up"));
    Ok(())
}

/// Aborts a step that waits on its signal, then reads the signal across a
/// step (an incremental activation) and a sleep (a fresh delivery).
#[workflow]
async fn aborts_a_running_step() -> Result<Vec<String>, workflow::Error> {
    let controller = AbortController::new();
    let signal = controller.signal();
    let mut trace = vec![format!("before:{}", signal.is_aborted())];
    let work = Box::pin(wait_for_abort(signal.clone()));
    let work = match select(work, workflow::sleep(Duration::from_millis(200))).await {
        Either::Left((_, _)) => unreachable!("the step waits for its abort"),
        Either::Right(((), work)) => {
            controller.abort();
            work
        }
    };
    trace.push(format!("after:{}", signal.is_aborted()));
    let error = work.await.unwrap_err();
    trace.push(format!("{}:{}", error.name(), error.message()));
    trace.push(format!("step:{}", quick(1).await?));
    workflow::sleep(Duration::from_millis(10)).await;
    trace.push(format!("slept:{}", signal.reason().unwrap().name()));
    Ok(trace)
}

/// Aborts the controller it is handed on its second attempt, which runs in
/// a step delivery rather than in the run's orchestrator.
#[step]
async fn abort_on_retry(controller: AbortController) -> Result<(), workflow::Error> {
    if workflow::get_step_metadata().unwrap().attempt == 1 {
        return Err(workflow::RetryableError::new(
            workflow::Error::new("again"),
            Duration::from_millis(1),
        )
        .into());
    }
    controller.abort();
    Ok(())
}

/// A step delivery aborts the controller the workflow handed it, while the
/// workflow waits on the signal.
#[workflow]
async fn aborted_by_a_step_delivery() -> Result<String, workflow::Error> {
    let controller = AbortController::new();
    let signal = controller.signal();
    let step = abort_on_retry(controller);
    let reason = signal.aborted().await;
    step.await?;
    Ok(reason.name().to_owned())
}

/// A step aborts the controller the workflow handed it.
#[workflow]
async fn aborted_by_a_step() -> Result<(bool, String), workflow::Error> {
    let controller = AbortController::new();
    let signal = controller.signal();
    abort_from_step(controller).await?;
    let reason = signal.aborted().await;
    workflow::sleep(Duration::from_millis(10)).await;
    Ok((
        signal.is_aborted(),
        format!("{}:{}", reason.name(), reason.message()),
    ))
}

/// Times out a step with a durable timeout signal, and a hook with a
/// durable timer.
#[workflow]
async fn times_out() -> Result<(String, String, String), workflow::Error> {
    let signal = AbortSignal::timeout(Duration::from_millis(200));
    let step = wait_for_abort_fatal(signal.clone()).await.unwrap_err();
    let hook = workflow::create_hook::<String>();
    let late = workflow::future::timeout(Duration::from_millis(50), hook)
        .await
        .unwrap_err();
    let any = AbortSignal::any([
        AbortSignal::timeout(Duration::from_millis(30)),
        AbortController::new().signal(),
    ]);
    let ran = any
        .run(workflow::create_hook::<String>())
        .await
        .unwrap_err();
    Ok((
        format!("{}:{}", step.name(), step.message()),
        late.name().to_owned(),
        ran.name().to_owned(),
    ))
}

/// Races a quick step against one that waits for its signal: the scope
/// aborts the loser once the race settles.
#[workflow]
async fn races() -> Result<String, workflow::Error> {
    let controller = AbortController::new();
    let _abort = controller.abort_on_drop();
    let signal = controller.signal();
    let slow = Box::pin(async move { wait_for_abort(signal).await });
    let fast = Box::pin(async { quick(7).await.map(|value| value.to_string()) });
    let futures: [std::pin::Pin<Box<dyn std::future::Future<Output = _>>>; 2] = [slow, fast];
    workflow::future::race(futures).await
}

/// Drops a guard, which aborts a step that holds its signal, and disarms
/// another, whose step keeps running to its end; a child of the first
/// controller aborts with it.
#[workflow]
async fn guards() -> Result<(String, String, String), workflow::Error> {
    let dropped = AbortController::new();
    let child = dropped.child();
    let stopped = wait_for_abort(dropped.signal());
    let child_stopped = wait_for_abort(child.signal());
    let guard = dropped.abort_on_drop();
    workflow::sleep(Duration::from_millis(50)).await;
    drop(guard);
    let kept = AbortController::new();
    let finished = quick(3);
    kept.abort_on_drop().disarm();
    let stopped = stopped.await.unwrap_err();
    let child_stopped = child_stopped.await.unwrap_err();
    Ok((
        format!("{}:{}", stopped.name(), stopped.message()),
        format!("{}:{}", child_stopped.name(), child_stopped.message()),
        format!("{}:{}", finished.await?, kept.signal().is_aborted()),
    ))
}

/// How many times [`count`] ran.
static ATTEMPTS: AtomicU32 = AtomicU32::new(0);

/// Counts its runs.
#[step]
async fn count() -> Result<u32, workflow::Error> {
    Ok(ATTEMPTS.fetch_add(1, Ordering::SeqCst))
}

/// A controller that is never shared still records its abort, as the
/// Workflow SDK's controller does: its hook is created with it, and the
/// abort is the hook's payload.
#[workflow]
async fn local_abort() -> Result<(bool, u32), workflow::Error> {
    let controller = AbortController::new();
    controller.abort();
    let counted = count().await?;
    workflow::sleep(Duration::from_millis(10)).await;
    Ok((controller.signal().is_aborted(), counted))
}

/// Fails its first attempt after a while, then waits for its signal: the
/// second attempt starts after the abort, and reads it from the signal's
/// stream.
#[step]
async fn retry_then_wait(signal: AbortSignal) -> Result<String, workflow::Error> {
    if workflow::get_step_metadata().unwrap().attempt == 1 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        return Err(workflow::RetryableError::new(
            workflow::Error::new("again"),
            Duration::from_millis(1),
        )
        .into());
    }
    tokio::select! {
        reason = signal.aborted() => Err(reason),
        () = tokio::time::sleep(Duration::from_secs(60)) => Ok("never aborted".to_owned()),
    }
}

#[workflow]
async fn aborts_before_a_retry() -> Result<String, workflow::Error> {
    let controller = AbortController::new();
    let work = retry_then_wait(controller.signal());
    workflow::sleep(Duration::from_millis(50)).await;
    controller.abort_with(workflow::Error::named("AbortError", "stop"));
    Ok(work.await.unwrap_err().message().to_owned())
}

fn worker() -> AppendOnlyWorld {
    AppendOnlyWorld::new(Registry::registered())
}

/// The hook payloads of a run's abort signals.
async fn abort_receipts(world: &AppendOnlyWorld, run_id: &str) -> usize {
    let input = EventsListInput {
        run_id: RunId(run_id.to_owned()),
        ..Default::default()
    };
    let events = world.events().list(input).await.unwrap().data;
    events
        .iter()
        .filter(|event| {
            matches!(&event.kind, EventKind::HookReceived(data) if data.token.starts_with("abrt_"))
        })
        .count()
}

#[tokio::test(flavor = "multi_thread")]
async fn aborting_stops_a_running_step() {
    let world = worker();
    let run = workflow::start_on(&world, aborts_a_running_step, ())
        .await
        .unwrap();
    let trace = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("the step stopped when it was aborted")
        .unwrap();
    assert_eq!(
        trace,
        [
            "before:false",
            "after:true",
            "FatalError:Aborted: The operation was aborted.",
            "step:1",
            "slept:AbortError",
        ]
    );
    // The abort is recorded once, however many times the run replayed.
    assert_eq!(abort_receipts(&world, run.run_id()).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn steps_abort_the_workflows_controller() {
    let world = worker();
    let run = workflow::start_on(&world, aborted_by_a_step, ())
        .await
        .unwrap();
    let (aborted, reason) = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .unwrap()
        .unwrap();
    assert!(aborted);
    assert_eq!(reason, "StepAbort:the step gave up");
    assert_eq!(abort_receipts(&world, run.run_id()).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn timeouts_are_durable() {
    let world = worker();
    let run = workflow::start_on(&world, times_out, ()).await.unwrap();
    let (step, hook, any) = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        step,
        "TimeoutError:The operation was aborted due to timeout"
    );
    assert_eq!(hook, "TimeoutError");
    assert_eq!(any, "TimeoutError");
}

#[tokio::test(flavor = "multi_thread")]
async fn races_abort_their_losers() {
    let world = worker();
    let run = workflow::start_on(&world, races, ()).await.unwrap();
    let winner = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("the losing step stopped")
        .unwrap();
    assert_eq!(winner, "7");
    assert_eq!(abort_receipts(&world, run.run_id()).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn dropped_guards_abort_their_steps() {
    let world = worker();
    let run = workflow::start_on(&world, guards, ()).await.unwrap();
    let (stopped, child, kept) = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("the guarded steps stopped")
        .unwrap();
    // A step that returns its AbortError fails for good.
    assert_eq!(stopped, "FatalError:Aborted: The operation was aborted.");
    assert_eq!(child, "FatalError:Aborted: The operation was aborted.");
    assert_eq!(kept, "3:false");
    // The dropped guard's abort and its child's, once each.
    assert_eq!(abort_receipts(&world, run.run_id()).await, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn unshared_aborts_are_recorded() {
    let world = worker();
    let run = workflow::start_on(&world, local_abort, ()).await.unwrap();
    let (aborted, _) = run.return_value().await.unwrap();
    assert!(aborted);
    assert_eq!(abort_receipts(&world, run.run_id()).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn later_attempts_read_the_abort_from_its_stream() {
    let world = worker();
    let run = workflow::start_on(&world, aborts_before_a_retry, ())
        .await
        .unwrap();
    let message = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("the retried step read the abort")
        .unwrap();
    assert_eq!(message, "Aborted: stop");
}

#[tokio::test(flavor = "multi_thread")]
async fn step_deliveries_abort_the_workflows_controller() {
    let world = worker();
    let run = workflow::start_on(&world, aborted_by_a_step_delivery, ())
        .await
        .unwrap();
    let name = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(name, "AbortError");
    assert_eq!(abort_receipts(&world, run.run_id()).await, 1);
}
