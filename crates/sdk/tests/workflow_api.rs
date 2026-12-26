//! What workflow code calls beyond steps: hook options, typed hooks,
//! reserved attributes and the run's metadata, run end to end on the test
//! World.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::time::Duration;

use serde::{Deserialize, Serialize};
mod support;

use support::AppendOnlyWorld;
use workflow::worlds::{HooksGetByTokenInput, RunsGetInput, Storage};
use workflow::{
    Client, HookOptions, Registry, SetAttributesOptions, TypedHook, WorkflowMetadata, define_hook,
    step, workflow,
};
use workflow_sdk_rs_core::protocol::ids::RunId;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Order {
    id: String,
    quantity: u32,
}

static ORDERS: TypedHook<Order> = define_hook::<Order>().validate(|order| {
    if order.quantity == 0 {
        return Err(workflow::Error::new("quantity must be positive"));
    }
    Ok(())
});

#[derive(Serialize)]
struct Tag {
    kind: &'static str,
}

/// Waits for an order on a typed hook that keeps its token for a day and
/// carries metadata.
#[workflow]
async fn takes_an_order() -> Result<Order, workflow::Error> {
    let options = HookOptions::new()
        .token("orders:1".to_owned())
        .min_retention(Duration::from_secs(24 * 60 * 60))
        .metadata(&Tag { kind: "order" });
    let hook = ORDERS.create_with(options);
    let order = hook.await?;
    // Workflow code cannot resume hooks.
    let refused = resume_order(&order).await.unwrap_err();
    assert_eq!(refused.name(), "UnavailableInWorkflowContextError");
    Ok(order)
}

/// Resumes the order hook, out of `#[workflow]`'s sight, which refuses the
/// call.
async fn resume_order(order: &Order) -> Result<(), workflow::Error> {
    ORDERS.resume("orders:1", order).await
}

#[workflow]
async fn sets_reserved_attributes() -> Result<String, workflow::Error> {
    workflow::set_attributes_with(
        [("$owner", Some("ada")), ("plain", Some("yes"))],
        SetAttributesOptions {
            allow_reserved_attributes: true,
        },
    )
    .await?;
    Ok("set".to_owned())
}

#[workflow]
async fn rejects_reserved_attributes() -> Result<(), workflow::Error> {
    workflow::set_attributes([("$owner", Some("ada"))]).await
}

#[step]
async fn step_metadata() -> Result<(String, String, u64, bool), workflow::Error> {
    let metadata = workflow::get_workflow_metadata().expect("steps read the run's metadata");
    Ok(metadata_parts(&metadata))
}

fn metadata_parts(metadata: &WorkflowMetadata) -> (String, String, u64, bool) {
    let started = metadata
        .workflow_started_at
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    (
        metadata.workflow_run_id.clone(),
        metadata.url.clone(),
        started,
        metadata.features.encryption,
    )
}

#[workflow]
async fn reads_metadata() -> Result<bool, workflow::Error> {
    let metadata = workflow::get_workflow_metadata().unwrap();
    let in_step = step_metadata().await?;
    assert_eq!(metadata_parts(&metadata), in_step);
    assert!(!metadata.url.is_empty());
    Ok(metadata.features.encryption)
}

fn worker() -> (AppendOnlyWorld, Client) {
    let world = AppendOnlyWorld::new(Registry::registered());
    let client = Client::new(world.clone());
    (world, client)
}

#[tokio::test(flavor = "multi_thread")]
async fn typed_hooks_carry_metadata_and_retention() {
    let (world, client) = worker();
    let run = client.start(takes_an_order, ()).await.unwrap();
    let hook = loop {
        let input = HooksGetByTokenInput {
            token: "orders:1".to_owned(),
            ..Default::default()
        };
        match world.hooks().get_by_token(input).await {
            Ok(hook) => break hook,
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    assert!(hook.metadata.is_some());
    let retained = hook.token_retention_until.expect("the token is retained");
    assert!(retained.0 >= hook.created_at.0 + 24 * 60 * 60 * 1000 - 1000);

    let empty = Order {
        id: "o1".to_owned(),
        quantity: 0,
    };
    let refused = ORDERS
        .resume_on(&client, "orders:1", &empty)
        .await
        .unwrap_err();
    assert_eq!(
        refused.message(),
        "Hook payload did not match the defined schema"
    );
    assert_eq!(
        refused.cause().unwrap().message(),
        "quantity must be positive"
    );

    let order = Order {
        id: "o1".to_owned(),
        quantity: 2,
    };
    ORDERS.resume_on(&client, "orders:1", &order).await.unwrap();
    assert_eq!(run.return_value().await.unwrap(), order);
}

#[tokio::test(flavor = "multi_thread")]
async fn reserved_attributes_need_permission() {
    let (world, client) = worker();
    let run = client.start(sets_reserved_attributes, ()).await.unwrap();
    assert_eq!(run.return_value().await.unwrap(), "set");
    let stored = world
        .runs()
        .get(RunsGetInput {
            run_id: RunId(run.run_id().to_owned()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        stored.attributes.get("$owner").map(String::as_str),
        Some("ada")
    );
    assert_eq!(
        stored.attributes.get("plain").map(String::as_str),
        Some("yes")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn reserved_attributes_are_refused_by_default() {
    let (_world, client) = worker();
    let run = client.start(rejects_reserved_attributes, ()).await.unwrap();
    let error = run.return_value().await.unwrap_err();
    assert!(error.message().contains('$'), "{error:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn steps_read_the_workflows_metadata() {
    let (_world, client) = worker();
    let run = client.start(reads_metadata, ()).await.unwrap();
    assert!(!run.return_value().await.unwrap());
}

#[tokio::test]
async fn workflow_only_calls_fail_outside_workflow_code() {
    let error = workflow::lock("account:1", workflow::LockOptions::new())
        .await
        .unwrap_err();
    assert!(workflow::NotInWorkflowContextError::is(&error), "{error:?}");
    assert!(error.is_fatal());
    assert_eq!(
        error.to_string(),
        "`workflow::lock` can only be called inside a workflow function"
    );
    let limited = workflow::RateLimitOptions::new("api", 1, Duration::from_secs(1));
    let error = workflow::rate_limit(limited).await.unwrap_err();
    assert!(workflow::NotInWorkflowContextError::is(&error), "{error:?}");
    let error = workflow::create_hook::<u32>().next().await.unwrap_err();
    assert!(workflow::NotInWorkflowContextError::is(&error), "{error:?}");
    let error = workflow::set_attributes([("a", Some("b"))])
        .await
        .unwrap_err();
    assert!(
        workflow::NotInWorkflowOrStepContextError::is(&error),
        "{error:?}"
    );
}
