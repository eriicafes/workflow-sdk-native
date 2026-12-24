//! Lifecycle hooks: called once for each run that completes or fails in
//! this process, after the delivery that ended it.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use workflow::worlds::local::LocalWorld;
use workflow::worlds::{QueueInput, QueuePayload, WorkflowInvokePayload, World};
use workflow::{
    Client, Registry, WorkflowLifecycleHooks, register_lifecycle_hooks, step, workflow,
};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::queue::{WORKFLOW_QUEUE_PREFIX, workflow_queue_name};

#[step]
async fn add(a: u32, b: u32) -> u32 {
    a + b
}

/// Sleeps between its steps, so it ends in a later delivery that replays
/// its start.
#[workflow]
async fn slow_sum(a: u32, b: u32) -> u32 {
    let first = add(a, b).await;
    workflow::sleep(Duration::from_millis(50)).await;
    add(first, 0).await
}

#[step]
async fn refuse(reason: String) -> Result<u32, workflow::Error> {
    Err(workflow::FatalError::new(workflow::Error::named("RefusedError", reason)).into())
}

#[workflow]
async fn refuses(reason: String) -> Result<u32, workflow::Error> {
    refuse(reason).await
}

#[step]
async fn register_here() -> Result<bool, workflow::Error> {
    Ok(register_lifecycle_hooks(WorkflowLifecycleHooks::new()).is_err())
}

#[workflow]
async fn registers() -> Result<bool, workflow::Error> {
    register_here().await
}

/// What the hooks saw, by run: one entry per call.
type Seen = Mutex<HashMap<String, Vec<String>>>;

fn seen() -> &'static Seen {
    static SEEN: OnceLock<Seen> = OnceLock::new();
    SEEN.get_or_init(|| {
        // A hook that panics leaves the next one to run.
        let _panics = register_lifecycle_hooks(
            WorkflowLifecycleHooks::new()
                .on_run_completed(|_| async { panic!("a hook panicked") })
                .on_run_failed(|_| async { panic!("a hook panicked") }),
        )
        .unwrap();
        let _records = register_lifecycle_hooks(
            WorkflowLifecycleHooks::new()
                .on_run_completed(|params| async move {
                    let value = params.run.return_value().await.unwrap();
                    record(
                        params.run.run_id(),
                        format!("completed {} {value:?}", params.workflow_name),
                    );
                })
                .on_run_failed(|params| async move {
                    record(
                        params.run.run_id(),
                        format!(
                            "failed {} {} {} {}",
                            params.workflow_name,
                            params.error_code,
                            params.error.name(),
                            params.error.message()
                        ),
                    );
                }),
        )
        .unwrap();
        Mutex::default()
    })
}

fn record(run_id: &str, entry: String) {
    seen()
        .lock()
        .unwrap()
        .entry(run_id.to_owned())
        .or_default()
        .push(entry);
}

fn calls(run_id: &str) -> Vec<String> {
    seen()
        .lock()
        .unwrap()
        .get(run_id)
        .cloned()
        .unwrap_or_default()
}

/// Waits for the hooks to report the run, then a little longer for any
/// second report.
async fn reported(run_id: &str) -> Vec<String> {
    for _ in 0..500 {
        if !calls(run_id).is_empty() {
            tokio::time::sleep(Duration::from_millis(300)).await;
            return calls(run_id);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("no hook reported run {run_id}");
}

#[tokio::test(flavor = "multi_thread")]
async fn completed_runs_are_reported_once_across_deliveries() {
    seen();
    let world = LocalWorld::open_temp(Registry::registered());
    let client = Client::new(world.clone());
    let run = client.start(slow_sum, (2, 3)).await.unwrap();
    assert_eq!(run.return_value().await.unwrap(), 5);
    let name = run.workflow_name().await.unwrap();
    assert_eq!(
        reported(run.run_id()).await,
        vec![format!("completed {name} Number(5.0)")]
    );

    // A delivery of the run after it ended, as a redelivery of a message
    // that was not acknowledged, writes no end and reports none.
    world
        .queue(QueueInput {
            queue_name: workflow_queue_name(WORKFLOW_QUEUE_PREFIX, &name),
            message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                run_id: RunId(run.run_id().to_owned()),
                ..Default::default()
            })),
            opts: Default::default(),
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(calls(run.run_id()).len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_runs_are_reported_with_their_error() {
    seen();
    let world = LocalWorld::open_temp(Registry::registered());
    let client = Client::new(world.clone());
    let run = client.start(refuses, "no".to_owned()).await.unwrap();
    assert!(run.return_value().await.is_err());
    let name = run.workflow_name().await.unwrap();
    assert_eq!(
        reported(run.run_id()).await,
        vec![format!("failed {name} USER_ERROR RefusedError no")]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn unregistered_hooks_are_not_called() {
    seen();
    let counted = std::sync::Arc::new(Mutex::new(Vec::<String>::new()));
    let sink = counted.clone();
    let registration = register_lifecycle_hooks(WorkflowLifecycleHooks::new().on_run_completed(
        move |params| {
            let sink = sink.clone();
            async move { sink.lock().unwrap().push(params.run.run_id().to_owned()) }
        },
    ))
    .unwrap();
    registration.unregister();
    let world = LocalWorld::open_temp(Registry::registered());
    let client = Client::new(world.clone());
    let run = client.start(slow_sum, (1, 1)).await.unwrap();
    assert_eq!(run.return_value().await.unwrap(), 2);
    reported(run.run_id()).await;
    assert!(!counted.lock().unwrap().contains(&run.run_id().to_owned()));
}

#[tokio::test(flavor = "multi_thread")]
async fn hooks_cannot_be_registered_in_step_code() {
    seen();
    let world = LocalWorld::open_temp(Registry::registered());
    let client = Client::new(world.clone());
    let run = client.start(registers, ()).await.unwrap();
    assert!(run.return_value().await.unwrap());
}
