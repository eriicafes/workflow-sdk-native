//! The routes an app serves for the World: its flow route and its webhooks.

use super::LocalWorld;
use super::queue_auth::QueueKey;
use crate::handlers::WebhookHandler;
use crate::runtime::assert_checked;
use crate::worlds::flow_route::FlowHandler;
use crate::worlds::{BoundExecutor, Executor, Runtime, World};

/// Returns the app's flow route, which executes each delivery with
/// `executor`. Mount it at [`FLOW_PATH`](crate::handlers::FLOW_PATH), where a
/// World opened without an executor posts them. It serves only deliveries
/// that carry the app's queue key, which it writes to the file
/// `queue-auth-key` of the data directory for the app's other processes to
/// send, as the Workflow SDK's Local World does; `WORKFLOW_QUEUE_AUTH=off` serves
/// every delivery. A request with a `__health` query parameter is answered as
/// the Workflow SDK's `withHealthCheck` answers.
///
/// # Panics
///
/// When `executor` is a [`Registry`](crate::Registry) that holds no workflows
/// or steps.
pub fn flow(world: LocalWorld, executor: impl Executor) -> FlowHandler {
    assert_checked(&executor);
    let key = QueueKey::of(world.data_dir());
    key.regenerate();
    let spec_version = world.spec_version();
    FlowHandler::new(
        BoundExecutor::new(executor, Runtime::new(world)),
        spec_version,
        crate::client::queue_prefix(),
        move |presented| key.verify(presented),
    )
}

/// Returns the handler of `world`'s webhooks, which answers on `http`
/// types. Mount it at [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH)`{token}`;
/// the hook token in the URL authorizes a request.
pub fn webhook(world: LocalWorld) -> WebhookHandler {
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
pub fn handler(world: LocalWorld, executor: impl Executor) -> axum::Router {
    let flow = flow(world.clone(), executor);
    crate::server::app(world, move |request| {
        let flow = flow.clone();
        async move { flow.handle(request).await }
    })
}
