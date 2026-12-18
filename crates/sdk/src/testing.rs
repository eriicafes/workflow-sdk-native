//! An in-memory World for tests.
//!
//! [`TestWorld`] keeps runs in world-sim's store, the Workflow SDK's
//! reference World, and delivers its queue's messages to this process:
//!
//! ```ignore
//! let world = workflow::testing::TestWorld::new();
//! let worker = workflow::Worker::new(world.clone());
//! tokio::spawn({ let worker = worker.clone(); async move { worker.run().await } });
//! let run = worker.client().start(place_order, ("order_1".into(), 100)).await?;
//! assert_eq!(run.result().await?, "charged");
//! ```

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use workflow_native_core::protocol::entities::Hook;
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::world::{
    Capabilities, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use workflow_native_world_sim::SimWorld;

use crate::queue::MemoryQueue;
use crate::runtime::now;
use crate::world::{BoxFuture, Received, World, world_error};

/// An in-memory World: world-sim's store and a queue that delivers to this
/// process. Clones share the World.
#[derive(Clone)]
pub struct TestWorld {
    inner: Arc<Inner>,
    queue: MemoryQueue,
}

impl Default for TestWorld {
    fn default() -> Self {
        Self::new()
    }
}

struct Inner {
    store: Mutex<SimWorld>,
    streams: Mutex<BTreeMap<(RunId, String), Vec<Payload>>>,
}

impl TestWorld {
    /// Returns an empty World.
    pub fn new() -> Self {
        TestWorld {
            inner: Arc::new(Inner {
                store: Mutex::new(SimWorld::new()),
                streams: Mutex::default(),
            }),
            queue: MemoryQueue::default(),
        }
    }

    /// Stops delivering messages: the worker's `run` returns once the
    /// messages it holds are done.
    pub fn close(&self) {
        self.queue.close();
    }

    /// Returns the chunks written to a run's stream.
    pub fn stream(&self, run_id: &str, name: &str) -> Vec<Vec<u8>> {
        lock(&self.inner.streams)
            .get(&(RunId(run_id.to_owned()), name.to_owned()))
            .map(|chunks| chunks.iter().map(|chunk| chunk.0.clone()).collect())
            .unwrap_or_default()
    }
}

impl World for TestWorld {
    fn capabilities(&self) -> Capabilities {
        lock(&self.inner.store).capabilities()
    }

    fn call(&self, call: WorldCall) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
        let result = match call {
            WorldCall::Queue(message) => Ok(WorldResult::Queued(self.queue.enqueue(*message))),
            WorldCall::QueueBatch { items } => Ok(WorldResult::QueuedBatch(
                items
                    .into_iter()
                    .map(|message| Ok(self.queue.enqueue(message)))
                    .collect(),
            )),
            WorldCall::EncryptionKey { .. } => Ok(WorldResult::EncryptionKey(None)),
            WorldCall::StreamsWrite {
                run_id,
                name,
                chunks,
            } => {
                lock(&self.inner.streams)
                    .entry((run_id, name))
                    .or_default()
                    .extend(chunks);
                Ok(WorldResult::Done)
            }
            call => lock(&self.inner.store).call(now(), call),
        };
        Box::pin(std::future::ready(result))
    }

    fn hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Hook, WorldError>> {
        let hook = lock(&self.inner.store).hook_by_token(token).cloned();
        Box::pin(std::future::ready(hook.ok_or_else(|| {
            world_error(
                WorldErrorCode::NotFound,
                format!("Hook with token {token} not found"),
            )
        })))
    }

    fn receive(&self) -> BoxFuture<'_, Option<Received>> {
        Box::pin(self.queue.receive())
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
