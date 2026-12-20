//! An in-memory World for tests.
//!
//! [`TestWorld`] keeps runs in world-sim's store, the Workflow SDK's
//! reference World, and executes its queue's messages in this process:
//!
//! ```ignore
//! let world = workflow::testing::TestWorld::new(workflow::Runners::linked());
//! let client = workflow::Client::new(world.clone());
//! let run = client.start(place_order, ("order_1".into(), 100)).await?;
//! assert_eq!(run.result().await?, "charged");
//! ```

use std::sync::{Arc, Mutex};
use std::time::Duration;
use workflow_native_core::protocol::world::{RunsEncryptionKeyInput, StreamsWriteMultiInput};

use tokio::sync::Notify;
use workflow_native_core::protocol::client::{
    ClientCall, ClientResult, StreamChunksPage, StreamsGetChunksInput,
};
use workflow_native_core::protocol::entities::Hook;
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::world::{
    Capabilities, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use workflow_native_world_sim::SimWorld;

use crate::queue::MemoryQueue;
use crate::runtime::now;
use crate::world::{BoundExecutor, BoxFuture, Executor, QueueInput, Runtime, World, world_error};

/// The longest `streams.getChunks` waits for a chunk.
const MAX_STREAM_WAIT: Duration = Duration::from_secs(30);

/// An in-memory World: world-sim's store and a queue that delivers to this
/// process. Clones share the World.
#[derive(Clone)]
pub struct TestWorld {
    inner: Arc<Inner>,
    queue: MemoryQueue,
}

struct Inner {
    store: Mutex<SimWorld>,
    /// Wakes `streams.getChunks` calls that wait, on every stream write
    /// and close.
    streams_changed: Notify,
}

impl TestWorld {
    /// Returns an empty World that executes its deliveries with
    /// `executor`, on tasks of the Tokio runtime it is created or first
    /// queues a message in.
    pub fn new(executor: impl Executor) -> Self {
        let world = TestWorld {
            inner: Arc::new(Inner {
                store: Mutex::new(SimWorld::new()),
                streams_changed: Notify::new(),
            }),
            queue: MemoryQueue::default(),
        };
        let runtime = Runtime::new(world.clone());
        world.queue.serve(BoundExecutor::new(executor, runtime));
        world
    }

    /// Stops executing deliveries once those that are due are done.
    pub fn close(&self) {
        self.queue.close();
    }

    /// Returns the chunks written to a run's stream.
    pub fn stream(&self, run_id: &str, name: &str) -> Vec<Vec<u8>> {
        let mut chunks = Vec::new();
        let mut cursor = None;
        loop {
            let page = self.read_chunks(StreamsGetChunksInput {
                run_id: RunId(run_id.to_owned()),
                name: name.to_owned(),
                cursor: cursor.take(),
                ..StreamsGetChunksInput::default()
            });
            let Ok(page) = page else { return chunks };
            chunks.extend(page.data.into_iter().map(|chunk| chunk.data.0));
            match page.cursor {
                Some(next) if page.has_more => cursor = Some(next),
                _ => return chunks,
            }
        }
    }

    /// Reads a page of a stream's chunks without waiting.
    fn read_chunks(&self, input: StreamsGetChunksInput) -> Result<StreamChunksPage, WorldError> {
        match lock(&self.inner.store).client_call(ClientCall::StreamsGetChunks(input))? {
            ClientResult::StreamChunks(page) => Ok(page),
            _ => unreachable!("streams.getChunks answers a page of chunks"),
        }
    }

    /// Reads a page of a stream's chunks, waiting up to the call's `wait`
    /// for a chunk while there is none and the stream is open.
    async fn wait_for_chunks(
        &self,
        input: StreamsGetChunksInput,
    ) -> Result<ClientResult, WorldError> {
        let wait = input
            .wait
            .map_or(Duration::ZERO, |wait| Duration::from_millis(wait.0))
            .min(MAX_STREAM_WAIT);
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            // Registered before the read, so a write between the read and
            // the wait still wakes it.
            let changed = self.inner.streams_changed.notified();
            let page = self.read_chunks(input.clone())?;
            if !page.data.is_empty() || page.done || tokio::time::Instant::now() >= deadline {
                return Ok(ClientResult::StreamChunks(page));
            }
            let _ = tokio::time::timeout_at(deadline, changed).await;
        }
    }
}

impl World for TestWorld {
    fn capabilities(&self) -> Capabilities {
        lock(&self.inner.store).capabilities()
    }

    crate::world::namespace_accessors!();
}

impl TestWorld {
    pub(crate) fn dispatch(
        &self,
        call: WorldCall,
    ) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
        let result = match call {
            WorldCall::Queue(message) => Ok(WorldResult::Queued(self.queue.enqueue(*message))),
            WorldCall::QueueBatch(batch) => Ok(WorldResult::QueuedBatch(
                batch
                    .items
                    .into_iter()
                    .map(|item| {
                        Ok(self.queue.enqueue(QueueInput {
                            queue_name: batch.queue_name.clone(),
                            message: item.message,
                            opts: item.opts,
                        }))
                    })
                    .collect(),
            )),
            WorldCall::RunsEncryptionKey(RunsEncryptionKeyInput { .. }) => {
                Ok(WorldResult::EncryptionKey(None))
            }
            call @ WorldCall::StreamsWriteMulti(StreamsWriteMultiInput { .. }) => {
                let result = lock(&self.inner.store).call(now(), call);
                self.inner.streams_changed.notify_waiters();
                result
            }
            call => lock(&self.inner.store).call(now(), call),
        };
        Box::pin(std::future::ready(result))
    }

    pub(crate) fn dispatch_client(
        &self,
        call: ClientCall,
    ) -> BoxFuture<'_, Result<ClientResult, WorldError>> {
        match call {
            ClientCall::StreamsGetChunks(input) if input.wait.is_some() => {
                Box::pin(self.wait_for_chunks(input))
            }
            call => {
                let closes = matches!(call, ClientCall::StreamsClose(_));
                let result = lock(&self.inner.store).client_call(call);
                if closes {
                    self.inner.streams_changed.notify_waiters();
                }
                Box::pin(std::future::ready(result))
            }
        }
    }

    pub(crate) fn hook_by_token(
        &self,
        input: crate::world::HooksGetByTokenInput,
    ) -> BoxFuture<'_, Result<Hook, WorldError>> {
        let token = input.token;
        let hook = lock(&self.inner.store).hook_by_token(&token).cloned();
        Box::pin(std::future::ready(hook.ok_or_else(|| {
            world_error(
                WorldErrorCode::NotFound,
                format!("Hook with token {token} not found"),
            )
        })))
    }
}

crate::world::serve_namespaces!(TestWorld);

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
