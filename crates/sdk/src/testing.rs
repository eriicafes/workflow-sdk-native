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

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use workflow_native_core::protocol::entities::Hook;
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::queue::{DeliveryInfo, QueueMessage, QueueResult};
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_core::protocol::worker::DeliveryOutcome;
use workflow_native_core::protocol::world::{
    Capabilities, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use workflow_native_world_sim::SimWorld;

use crate::runtime::now;
use crate::world::{BoxFuture, Received, World, world_error};

/// An in-memory World: world-sim's store and a queue that delivers to this
/// process. Clones share the World.
#[derive(Clone)]
pub struct TestWorld {
    inner: Arc<Inner>,
}

impl Default for TestWorld {
    fn default() -> Self {
        Self::new()
    }
}

struct Inner {
    store: Mutex<SimWorld>,
    queue: Mutex<Queue>,
    queued: Notify,
    streams: Mutex<BTreeMap<(RunId, String), Vec<Payload>>>,
}

#[derive(Default)]
struct Queue {
    /// Messages waiting for delivery, by when they are due and then by
    /// their order.
    waiting: BTreeMap<(Timestamp, u64), Waiting>,
    /// Keys of the messages queued so far: a message with one of them is
    /// the same message.
    keys: HashSet<String>,
    sent: u64,
    closed: bool,
}

struct Waiting {
    message: QueueMessage,
    info: DeliveryInfo,
}

impl TestWorld {
    /// Returns an empty World.
    pub fn new() -> Self {
        TestWorld {
            inner: Arc::new(Inner {
                store: Mutex::new(SimWorld::new()),
                queue: Mutex::default(),
                queued: Notify::new(),
                streams: Mutex::default(),
            }),
        }
    }

    /// Stops delivering messages: the worker's `run` returns once the
    /// messages it holds are done.
    pub fn close(&self) {
        lock(&self.inner.queue).closed = true;
        self.inner.queued.notify_waiters();
    }

    /// Returns the chunks written to a run's stream.
    pub fn stream(&self, run_id: &str, name: &str) -> Vec<Vec<u8>> {
        lock(&self.inner.streams)
            .get(&(RunId(run_id.to_owned()), name.to_owned()))
            .map(|chunks| chunks.iter().map(|chunk| chunk.0.clone()).collect())
            .unwrap_or_default()
    }

    fn enqueue(&self, mut message: QueueMessage) -> QueueResult {
        let mut queue = lock(&self.inner.queue);
        if !message.idempotency_key.is_empty()
            && !queue.keys.insert(message.idempotency_key.clone())
        {
            return QueueResult::default();
        }
        queue.sent += 1;
        let message_id = format!("msg_{}", crate::client::ulid());
        let due = message.not_before.unwrap_or_default().max(now());
        message.delivery = None;
        let order = queue.sent;
        queue.waiting.insert(
            (due, order),
            Waiting {
                message,
                info: DeliveryInfo {
                    message_id: message_id.clone(),
                    attempt: 0,
                    delivery_count: 0,
                    created_at: Some(now()),
                },
            },
        );
        drop(queue);
        self.inner.queued.notify_waiters();
        QueueResult { message_id }
    }

    /// Settles a delivered message: a redelivery or retry queues it again.
    fn settle(&self, mut waiting: Waiting, outcome: DeliveryOutcome) {
        let delay = match outcome {
            DeliveryOutcome::Ack => return,
            DeliveryOutcome::Redeliver { after } => {
                if after.0 == 0 {
                    // A handoff is not an attempt.
                    waiting.info.attempt -= 1;
                }
                Duration::from_millis(after.0)
            }
            DeliveryOutcome::Retry { message } => {
                tracing::warn!(run_id = %waiting.message.run_id, "delivery failed: {message}");
                let exponent = waiting.info.attempt.saturating_sub(1).min(6);
                Duration::from_millis(100 << exponent)
            }
        };
        let mut queue = lock(&self.inner.queue);
        queue.sent += 1;
        let due = now().add_millis(delay.as_millis() as i64);
        let order = queue.sent;
        queue.waiting.insert((due, order), waiting);
        drop(queue);
        self.inner.queued.notify_waiters();
    }
}

impl World for TestWorld {
    fn capabilities(&self) -> Capabilities {
        lock(&self.inner.store).capabilities()
    }

    fn call(&self, call: WorldCall) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
        let result = match call {
            WorldCall::Queue(message) => Ok(WorldResult::Queued(self.enqueue(*message))),
            WorldCall::QueueBatch { items } => Ok(WorldResult::QueuedBatch(
                items
                    .into_iter()
                    .map(|message| Ok(self.enqueue(message)))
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
        Box::pin(async move {
            loop {
                let notified = self.inner.queued.notified();
                let wait = {
                    let mut queue = lock(&self.inner.queue);
                    let first = queue.waiting.first_key_value().map(|(key, _)| *key);
                    match first {
                        Some(key) if key.0 <= now() => {
                            let mut waiting = queue.waiting.remove(&key).expect("the key was read");
                            waiting.info.attempt += 1;
                            waiting.info.delivery_count += 1;
                            let mut message = waiting.message.clone();
                            message.delivery = Some(waiting.info.clone());
                            let world = self.clone();
                            return Some(Received {
                                message,
                                lock_tick: None,
                                settle: Box::new(move |outcome| world.settle(waiting, outcome)),
                            });
                        }
                        _ if queue.closed => return None,
                        Some((due, _)) => {
                            Some(Duration::from_millis((due.0 - now().0).max(1) as u64))
                        }
                        None => None,
                    }
                };
                match wait {
                    Some(wait) => {
                        let _ = tokio::time::timeout(wait, notified).await;
                    }
                    None => notified.await,
                }
            }
        })
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
