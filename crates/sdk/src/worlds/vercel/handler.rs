//! The routes an app serves for the World: its flow route and its webhooks.

use bytes::Bytes;

use super::{VercelWorld, step_ids};
use crate::handlers::WebhookHandler;
use crate::worlds::{BoundExecutor, Executor, Runtime, World as _};

/// Returns the handler of the flow route Vercel Queues pushes `world`'s
/// messages to, which executes each with `executor`.
pub fn queue(world: VercelWorld, executor: impl Executor) -> QueueHandler {
    let runtime = Runtime::new(world.clone());
    QueueHandler {
        executor: BoundExecutor::new(executor, runtime),
        world,
    }
}

/// Returns the handler of `world`'s webhooks, which answers on `http`
/// types. Mount it at [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH)`{token}`;
/// the hook token in the URL authorizes a request.
pub fn webhook(world: VercelWorld) -> WebhookHandler {
    WebhookHandler::new(world)
}

/// The flow route's handler, which [`queue()`] returns. Clones share it.
#[derive(Clone)]
pub struct QueueHandler {
    world: VercelWorld,
    executor: BoundExecutor,
}

impl QueueHandler {
    /// Handles a delivery Vercel Queues pushed: executes its message, then
    /// acknowledges it, delivers it again or retries it, as the Workflow
    /// SDK's queue handler does. The answer is the push's response.
    /// The response names the steps an orchestrator message ran, at most
    /// ten, in `x-vercel-internal-workflow-step-ids`, as world-vercel's
    /// handler does. A request with a `__health` query parameter is
    /// answered as the Workflow SDK's `withHealthCheck` answers, with the
    /// World's spec version.
    pub async fn handle(&self, request: http::Request<Bytes>) -> http::Response<Bytes> {
        if let Some(response) = crate::health::answer(&request, self.world.spec_version()) {
            return response;
        }
        step_ids::collect(self.world.handle(&self.executor, request)).await
    }
}
