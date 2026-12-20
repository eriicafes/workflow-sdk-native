//! A queue that delivers to this process, for the in-process Worlds.
//!
//! Messages wait until they are due, then each is executed by the World's
//! executor on its own task. A message with an idempotency key it already
//! took is the same message. A delivery that ends in a redelivery or retry
//! queues its message again.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use workflow_native_core::protocol::queue::{
    QueueHandlerResult, QueueInput, QueueMeta, QueuePayload, QueueResult,
};
use workflow_native_core::protocol::time::Timestamp;

use crate::Error;
use crate::runtime::{BoundExecutor, now};

/// The queue. Clones share it.
#[derive(Clone, Default)]
pub(crate) struct MemoryQueue {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    state: Mutex<State>,
    queued: Notify,
    /// The executor, until the task that executes deliveries starts.
    executor: Mutex<Option<BoundExecutor>>,
}

#[derive(Default)]
struct State {
    /// Messages waiting for delivery, by when they are due and then by
    /// their order.
    waiting: BTreeMap<(Timestamp, u64), Waiting>,
    /// Keys of the messages queued so far.
    keys: HashSet<String>,
    sent: u64,
    closed: bool,
}

struct Waiting {
    message: QueuePayload,
    meta: QueueMeta,
}

impl MemoryQueue {
    /// Executes the queue's deliveries with `executor`, from now when a
    /// Tokio runtime is running and otherwise from the first message queued
    /// in one.
    pub(crate) fn serve(&self, executor: BoundExecutor) {
        *lock(&self.inner.executor) = Some(executor);
        self.start();
    }

    /// Starts the task that executes deliveries, once.
    fn start(&self) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let Some(executor) = lock(&self.inner.executor).take() else {
            return;
        };
        let queue = self.clone();
        handle.spawn(async move { queue.run(executor).await });
    }

    /// Executes due messages until the queue is closed, each on its own
    /// task.
    async fn run(self, executor: BoundExecutor) {
        while let Some(waiting) = self.receive().await {
            let queue = self.clone();
            let executor = executor.clone();
            tokio::spawn(async move {
                let result = executor
                    .execute(waiting.message.clone(), waiting.meta.clone())
                    .await;
                queue.settle(waiting, result);
            });
        }
    }

    /// Queues a message.
    pub(crate) fn enqueue(&self, input: QueueInput) -> QueueResult {
        let QueueInput {
            queue_name,
            message,
            opts,
        } = input;
        let mut state = lock(&self.inner.state);
        if !opts.idempotency_key.is_empty() && !state.keys.insert(opts.idempotency_key.clone()) {
            return QueueResult::default();
        }
        state.sent += 1;
        let message_id = format!("msg_{}", crate::client::ulid());
        let delay = opts.delay_seconds.unwrap_or_default().max(0.0);
        let due = now().add_millis((delay * 1000.0).ceil() as i64);
        let order = state.sent;
        state.waiting.insert(
            (due, order),
            Waiting {
                message,
                meta: QueueMeta {
                    queue_name,
                    message_id: message_id.clone(),
                    attempt: 0,
                    delivery_count: 0,
                    created_at: Some(now()),
                    deployment_id: opts.deployment_id,
                },
            },
        );
        drop(state);
        self.inner.queued.notify_waiters();
        self.start();
        QueueResult { message_id }
    }

    /// Stops delivering once nothing is due.
    pub(crate) fn close(&self) {
        lock(&self.inner.executor).take();
        lock(&self.inner.state).closed = true;
        self.inner.queued.notify_waiters();
    }

    /// Waits for the next due message, or `None` once the queue is closed
    /// and nothing is due.
    async fn receive(&self) -> Option<Waiting> {
        loop {
            let notified = self.inner.queued.notified();
            let wait = {
                let mut state = lock(&self.inner.state);
                let first = state.waiting.first_key_value().map(|(key, _)| *key);
                match first {
                    Some(key) if key.0 <= now() => {
                        let mut waiting = state.waiting.remove(&key).expect("the key was read");
                        waiting.meta.attempt += 1;
                        waiting.meta.delivery_count += 1;
                        return Some(waiting);
                    }
                    _ if state.closed => return None,
                    Some((due, _)) => Some(Duration::from_millis((due.0 - now().0).max(1) as u64)),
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
    }

    /// Settles a delivered message: a timeout or error queues it again.
    fn settle(&self, mut waiting: Waiting, result: Result<QueueHandlerResult, Error>) {
        let delay = match result {
            Ok(QueueHandlerResult {
                timeout_seconds: None,
            }) => return,
            Ok(QueueHandlerResult {
                timeout_seconds: Some(seconds),
            }) => {
                if seconds <= 0.0 {
                    // A handoff is not an attempt.
                    waiting.meta.attempt -= 1;
                }
                Duration::from_secs_f64(seconds.max(0.0))
            }
            Err(error) => {
                tracing::warn!(queue = waiting.meta.queue_name, "delivery failed: {error}");
                let exponent = waiting.meta.attempt.saturating_sub(1).min(6);
                Duration::from_millis(100 << exponent)
            }
        };
        let mut state = lock(&self.inner.state);
        state.sent += 1;
        let due = now().add_millis(delay.as_millis() as i64);
        let order = state.sent;
        state.waiting.insert((due, order), waiting);
        drop(state);
        self.inner.queued.notify_waiters();
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
