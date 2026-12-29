//! The World's queue.

use super::*;

/// A World's queue, the Workflow SDK's `Queue` interface.
pub trait Queue: Send + Sync {
    /// The deployment this process runs, when the World has deployments, as
    /// the Workflow SDK's `getDeploymentId()`.
    fn get_deployment_id(&self) -> String {
        String::new()
    }

    /// Queues one message.
    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>>;

    /// Queues messages on one queue; each succeeds or fails on its own. By
    /// default it queues them one at a time.
    fn queue_batch(
        &self,
        input: QueueBatchInput,
    ) -> BoxFuture<'_, Result<Vec<QueueBatchResult>, WorldError>> {
        Box::pin(async move { Ok(queue_each(self, input).await) })
    }
}

impl<W: Queue + ?Sized> Queue for Arc<W> {
    fn get_deployment_id(&self) -> String {
        (**self).get_deployment_id()
    }

    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>> {
        (**self).queue(input)
    }

    fn queue_batch(
        &self,
        input: QueueBatchInput,
    ) -> BoxFuture<'_, Result<Vec<QueueBatchResult>, WorldError>> {
        (**self).queue_batch(input)
    }
}
