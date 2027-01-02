//! Run handles and client calls: cancelling runs, waking their sleeps,
//! deleting their data, setting their attributes, reading their metadata and
//! hooks, from outside a run and in workflow code.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime};

use tokio::sync::Notify;

mod support;

use support::AppendOnlyWorld;
use workflow::worlds::{
    CancelOutcome, DeleteDataOutcome, EventsListInput, HooksGetByTokenInput, Run as RunEntity,
    RunsGetInput, RunsSetAttributesInput, Storage,
};
use workflow::{Registry, Run, StartOptions, StopSleepOptions, step, workflow};
use workflow_sdk_rs_core::protocol::entities::AttributeChange;
use workflow_sdk_rs_core::protocol::event::{EventKind, EventType, JsonValue};
use workflow_sdk_rs_core::protocol::ids::RunId;

#[step]
async fn add(a: u32, b: u32) -> u32 {
    a + b
}

#[workflow]
async fn sum(a: u32, b: u32) -> u32 {
    add(a, b).await
}

static HELD_STARTED: Notify = Notify::const_new();
static HELD_RELEASED: Notify = Notify::const_new();

/// Runs until the test releases it.
#[step]
async fn held() {
    HELD_STARTED.notify_one();
    HELD_RELEASED.notified().await;
}

#[workflow]
async fn holds() -> u32 {
    held().await;
    add(1, 2).await
}

/// Sleeps for a day, then adds.
#[workflow]
async fn sleepy(a: u32) -> u32 {
    workflow::sleep(Duration::from_secs(24 * 60 * 60)).await;
    add(a, 1).await
}

/// Waits on the hook `token`.
#[workflow]
async fn waits(token: String) -> Result<bool, workflow::Error> {
    workflow::create_hook_with::<bool>(workflow::HookOptions::new().token(token)).await
}

/// Reads a child's metadata, cancels it and reports what it saw.
#[workflow]
async fn cancels_child(token: String) -> Result<(String, bool, bool, String), workflow::Error> {
    let child = workflow::start(waits, token.clone()).await?;
    let hook = loop {
        match workflow::get_hook_by_token(&token).await {
            Ok(hook) => break hook,
            Err(error) if error.name() == "HookNotFoundError" => {
                workflow::sleep(Duration::from_millis(20)).await;
            }
            Err(error) => return Err(error),
        }
    };
    let name = child.workflow_name().await?;
    let exists = child.exists().await?;
    let started = child.started_at().await?.is_some();
    child
        .cancel_with(workflow::CancelRunOptions::new().cancel_reason("no longer needed"))
        .await?;
    let ended = match child.return_value().await {
        Ok(_) => "returned".to_owned(),
        Err(error) => error.name().to_owned(),
    };
    assert_eq!(hook.run_id.0, child.run_id());
    Ok((name, exists, started, ended))
}

/// Wakes a child's sleep in workflow code.
#[workflow]
async fn wakes_child() -> Result<(usize, u32), workflow::Error> {
    let child = workflow::start(sleepy, 4).await?;
    let mut stopped = 0;
    while stopped == 0 {
        stopped = child.wake_up().await?.stopped_count;
        if stopped == 0 {
            workflow::sleep(Duration::from_millis(20)).await;
        }
    }
    Ok((stopped, child.return_value().await?))
}

/// Tries to resume a hook in workflow code.
#[workflow]
async fn resumes_in_workflow() -> Result<String, workflow::Error> {
    match resume_anything().await {
        Ok(()) => Ok("resumed".to_owned()),
        Err(error) => Ok(error.name().to_owned()),
    }
}

/// Resumes a hook, out of `#[workflow]`'s sight, which refuses the call.
async fn resume_anything() -> Result<(), workflow::Error> {
    workflow::resume_hook("anything", &true).await
}

/// Awaits a run handle it was given in a step.
#[step]
async fn await_handle(run: Run<u32>) -> Result<u32, workflow::Error> {
    run.return_value().await
}

/// Hands a child's handle to a step.
#[workflow]
async fn hands_off() -> Result<u32, workflow::Error> {
    let child = workflow::start(sum, (20, 22)).await?;
    await_handle(child).await
}

fn worker() -> AppendOnlyWorld {
    AppendOnlyWorld::new(Registry::registered())
}

async fn read_run(world: &AppendOnlyWorld, id: &str) -> RunEntity {
    world
        .runs()
        .get(RunsGetInput {
            run_id: RunId(id.to_owned()),
            ..Default::default()
        })
        .await
        .unwrap()
}

/// Waits for the run to record an event of type `kind`.
async fn wait_for_event(world: &AppendOnlyWorld, id: &str, kind: EventType) {
    for _ in 0..1500 {
        let input = EventsListInput {
            run_id: RunId(id.to_owned()),
            ..Default::default()
        };
        if let Ok(page) = world.events().list(input).await
            && page
                .data
                .iter()
                .any(|event| event.kind.event_type() == kind)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("run {id} recorded no {kind:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_report_their_metadata() {
    let world = worker();
    let before = SystemTime::now() - Duration::from_secs(1);
    let run = workflow::start_on(&world, sum, (1, 2)).await.unwrap();
    assert_eq!(run.return_value().await.unwrap(), 3);
    assert!(run.exists().await.unwrap());
    assert!(run.workflow_name().await.unwrap().ends_with("//sum"));
    let created = run.created_at().await.unwrap();
    assert!(created >= before);
    let started = run.started_at().await.unwrap().unwrap();
    let completed = run.completed_at().await.unwrap().unwrap();
    assert!(created <= started && started <= completed);

    let missing = workflow::with_world(world.clone(), async {
        workflow::get_run::<u32>("wrun_01JZZZZZZZZZZZZZZZZZZZZZZZ")
    })
    .await
    .unwrap();
    assert!(!missing.exists().await.unwrap());
    let error = missing.workflow_name().await.unwrap_err();
    let not_found = error
        .downcast_ref::<workflow::WorkflowRunNotFoundError>()
        .expect("a WorkflowRunNotFoundError");
    assert_eq!(not_found.run_id, "wrun_01JZZZZZZZZZZZZZZZZZZZZZZZ");
}

#[tokio::test(flavor = "multi_thread")]
async fn wake_up_ends_sleeps_early() {
    let world = worker();
    let run = workflow::start_on(&world, sleepy, 1).await.unwrap();
    wait_for_event(&world, run.run_id(), EventType::WaitCreated).await;
    let options = StopSleepOptions::new().correlation_ids(["wait_unknown"]);
    assert_eq!(run.wake_up_with(options).await.unwrap().stopped_count, 0);
    assert_eq!(run.wake_up().await.unwrap().stopped_count, 1);
    let result = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("the run woke");
    assert_eq!(result.unwrap(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn wake_up_works_in_workflow_code() {
    let world = worker();
    let run = workflow::start_on(&world, wakes_child, ()).await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("the child woke");
    assert_eq!(result.unwrap(), (1, 5));
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_records_its_reason() {
    let world = worker();
    let run = workflow::start_on(&world, waits, "cancel:1".to_owned())
        .await
        .unwrap();
    wait_for_event(&world, run.run_id(), EventType::HookCreated).await;
    run.cancel_with(workflow::CancelRunOptions::new().cancel_reason("stop"))
        .await
        .unwrap();
    let error = run.return_value().await.unwrap_err();
    assert_eq!(error.name(), "WorkflowRunCancelledError");
    let input = EventsListInput {
        run_id: RunId(run.run_id().to_owned()),
        ..Default::default()
    };
    let events = world.events().list(input).await.unwrap().data;
    let reason = events.iter().find_map(|event| match &event.kind {
        EventKind::RunCancelled(Some(data)) => Some(data.cancel_reason.clone()),
        _ => None,
    });
    assert_eq!(reason.as_deref(), Some("stop"));
}

#[tokio::test(flavor = "multi_thread")]
async fn workflows_cancel_and_inspect_their_children() {
    let world = worker();
    let run = workflow::start_on(&world, cancels_child, "cancel:child".to_owned())
        .await
        .unwrap();
    let (name, exists, started, ended) =
        tokio::time::timeout(Duration::from_secs(30), run.return_value())
            .await
            .expect("the parent's wait ended")
            .unwrap();
    assert!(name.ends_with("//waits"), "{name}");
    assert!(exists);
    assert!(started);
    assert_eq!(ended, "WorkflowRunCancelledError");
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_runs_reports_each_run() {
    let world = worker();
    let first = workflow::start_on(&world, waits, "bulk:1".to_owned())
        .await
        .unwrap();
    let second = workflow::start_on(&world, waits, "bulk:2".to_owned())
        .await
        .unwrap();
    wait_for_event(&world, first.run_id(), EventType::HookCreated).await;
    wait_for_event(&world, second.run_id(), EventType::HookCreated).await;
    let missing = "wrun_01JZZZZZZZZZZZZZZZZZZZZZZZ";
    let result = workflow::with_world(
        world.clone(),
        workflow::cancel_runs(
            [first.run_id(), missing, second.run_id()],
            workflow::CancelRunOptions::new().cancel_reason("bulk"),
        ),
    )
    .await
    .unwrap();
    let outcomes: Vec<_> = result.results.iter().map(|r| r.outcome).collect();
    assert_eq!(
        outcomes,
        [
            CancelOutcome::Cancelled,
            CancelOutcome::Failed,
            CancelOutcome::Cancelled
        ]
    );
    assert_eq!(result.results[1].code.as_deref(), Some("internal_error"));
    assert_eq!(result.summary.cancelled, 2);
    assert_eq!(result.summary.failed, 1);
    assert_eq!(
        first.return_value().await.unwrap_err().name(),
        "WorkflowRunCancelledError"
    );

    let error = workflow::with_world(
        world.clone(),
        workflow::cancel_runs(Vec::<String>::new(), Default::default()),
    )
    .await
    .unwrap_err();
    assert!(error.is_fatal(), "{error:?}");
    let error = workflow::with_world(
        world.clone(),
        workflow::cancel_runs([first.run_id(), first.run_id()], Default::default()),
    )
    .await
    .unwrap_err();
    assert!(error.message().contains("unique"), "{error:?}");
}

/// Attributes set while a delivery runs, which append no event, outlive the
/// delivery's later writes.
#[tokio::test]
async fn attributes_set_during_a_delivery_outlive_its_writes() {
    let world = worker();
    let run = workflow::start_on(&world, holds, ()).await.unwrap();
    HELD_STARTED.notified().await;
    let set = world
        .runs()
        .set_attributes(RunsSetAttributesInput {
            run_id: RunId::from(run.run_id()),
            changes: vec![AttributeChange {
                key: "plan".into(),
                value: Some("pro".into()),
            }],
            ..RunsSetAttributesInput::default()
        })
        .await
        .unwrap();
    let expected = BTreeMap::from([("plan".to_owned(), "pro".to_owned())]);
    assert_eq!(set, expected);
    HELD_RELEASED.notify_one();
    assert_eq!(run.return_value().await.unwrap(), 3);
    assert_eq!(read_run(&world, run.run_id()).await.attributes, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_runs_deletes_finished_runs_only() {
    let world = worker();
    let done = workflow::start_on(&world, sum, (1, 1)).await.unwrap();
    assert_eq!(done.return_value().await.unwrap(), 2);
    let going = workflow::start_on(&world, waits, "delete:1".to_owned())
        .await
        .unwrap();
    wait_for_event(&world, going.run_id(), EventType::HookCreated).await;
    let result = workflow::with_world(
        world.clone(),
        workflow::delete_runs([done.run_id(), going.run_id()]),
    )
    .await
    .unwrap();
    let outcomes: Vec<_> = result.results.iter().map(|r| r.outcome).collect();
    assert_eq!(
        outcomes,
        [DeleteDataOutcome::Deleted, DeleteDataOutcome::Skipped]
    );
    assert_eq!(
        done.delete().await.unwrap().outcome,
        DeleteDataOutcome::AlreadyDeleted
    );
    let expired = done.return_value().await.unwrap_err();
    assert_eq!(expired.name(), "RunExpiredError");
    let message = expired.message();
    let prefix = format!(
        "Run \"{}\" completed, but its data expired at ",
        done.run_id()
    );
    assert!(
        message.starts_with(&prefix) && message.ends_with("Z and is no longer readable."),
        "{message}"
    );
    going.cancel().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn hooks_are_read_by_token() {
    let world = worker();
    let run = workflow::start_on(&world, waits, "lookup:1".to_owned())
        .await
        .unwrap();
    wait_for_event(&world, run.run_id(), EventType::HookCreated).await;
    let hook = workflow::with_world(world.clone(), workflow::get_hook_by_token("lookup:1"))
        .await
        .unwrap();
    assert_eq!(hook.run_id.0, run.run_id());
    let error = workflow::with_world(world.clone(), workflow::get_hook_by_token("lookup:missing"))
        .await
        .unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<workflow::HookNotFoundError>()
            .map(|e| e.token.as_str()),
        Some("lookup:missing")
    );
    run.cancel().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn resumes_name_themselves() {
    let world = worker();
    let run = workflow::start_on(&world, waits, "resume:1".to_owned())
        .await
        .unwrap();
    wait_for_event(&world, run.run_id(), EventType::HookCreated).await;
    workflow::with_world(world.clone(), workflow::resume_hook("resume:1", &true))
        .await
        .unwrap();
    assert!(run.return_value().await.unwrap());
    let input = EventsListInput {
        run_id: RunId(run.run_id().to_owned()),
        ..Default::default()
    };
    let events = world.events().list(input).await.unwrap().data;
    let received = events
        .iter()
        .find(|event| event.kind.event_type() == EventType::HookReceived)
        .unwrap();
    assert_eq!(received.resume_id.as_ref().map(String::len), Some(26));

    let error = workflow::with_world(world.clone(), workflow::resume_hook("resume:1", &true))
        .await
        .unwrap_err();
    assert_eq!(error.name(), "HookNotFoundError", "{error:?}");
    let input = HooksGetByTokenInput {
        token: "resume:missing".to_owned(),
        ..Default::default()
    };
    assert!(world.hooks().get_by_token(input).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn workflow_code_cannot_resume_hooks() {
    let world = worker();
    let run = workflow::start_on(&world, resumes_in_workflow, ())
        .await
        .unwrap();
    let message = run.return_value().await.unwrap();
    assert_eq!(message, "UnavailableInWorkflowContextError");
}

#[tokio::test(flavor = "multi_thread")]
async fn run_handles_pass_through_steps() {
    let world = worker();
    let run = workflow::start_on(&world, hands_off, ()).await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("the step's wait ended");
    assert_eq!(result.unwrap(), 42);
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_record_their_queue_namespace() {
    let world = worker();
    let run = workflow::with_world(world.clone(), async {
        workflow::start_with(sum, (2, 2), StartOptions::new().namespace("eve")).await
    })
    .await
    .unwrap();
    assert_eq!(run.return_value().await.unwrap(), 4);
    let recorded = read_run(&world, run.run_id()).await;
    assert_eq!(
        recorded.execution_context.get("queueNamespace"),
        Some(&JsonValue::String("eve".to_owned()))
    );
}
