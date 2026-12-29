//! The routes an app serves for the World: its flow route and its webhooks.

use super::PostgresWorld;
use crate::handlers::WebhookHandler;
use crate::runtime::assert_checked;
use crate::worlds::flow_route::{FlowHandler, same_key};
use crate::worlds::{BoundExecutor, Executor, Runtime, World};

/// Returns the app's flow route, which executes each delivery with
/// `executor`. Mount it at [`FLOW_PATH`](crate::handlers::FLOW_PATH), where a
/// World opened without an executor posts them. It serves only deliveries
/// that carry the app's queue key, which the World makes
/// once and keeps in the database for every process that shares it; `WORKFLOW_QUEUE_AUTH=off` serves
/// every delivery. A request with a `__health` query parameter is answered as
/// the Workflow SDK's `withHealthCheck` answers.
///
/// # Panics
///
/// When `executor` is a [`Registry`](crate::Registry) that holds no workflows
/// or steps.
pub fn flow(world: PostgresWorld, executor: impl Executor) -> FlowHandler {
    assert_checked(&executor);
    let key = world.queue_key().to_owned();
    let spec_version = world.spec_version();
    let queue_prefix = world.queue_prefix().to_owned();
    FlowHandler::new(
        BoundExecutor::new(executor, Runtime::new(world)),
        spec_version,
        queue_prefix,
        move |presented| same_key(presented, &key),
    )
}

/// Returns the handler of `world`'s webhooks, which answers on `http`
/// types. Mount it at [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH)`{token}`;
/// the hook token in the URL authorizes a request.
pub fn webhook(world: PostgresWorld) -> WebhookHandler {
    WebhookHandler::new(world)
}

/// Returns the app's workflow routes: [`flow()`] at
/// [`FLOW_PATH`](crate::handlers::FLOW_PATH) and [`webhook()`] at
/// [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH)`{token}`. Merge them at the
/// root of the app's base URL.
///
/// # Panics
///
/// As [`flow()`] does.
#[cfg(feature = "server")]
pub fn handler(world: PostgresWorld, executor: impl Executor) -> axum::Router {
    let flow = flow(world.clone(), executor);
    crate::server::app(world, move |request| {
        let flow = flow.clone();
        async move { flow.handle(request).await }
    })
}
