//! A queue that delivers to this process, for the in-process Worlds.
//!
//! Messages wait until they are due, then go to the first `receive`. A
//! message with an idempotency key it already took is the same message. A
//! delivery that ends in a redelivery or retry queues its message again.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use workflow_native_core::protocol::queue::{DeliveryInfo, QueueMessage, QueueResult};
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_core::protocol::worker::DeliveryOutcome;

use crate::runtime::now;
use crate::world::Received;

/// The queue. Clones share it.
#[derive(Clone, Default)]
pub(crate) struct MemoryQueue {
    inner: Arc<Inner>,
}

#[derive(Default)]
struct Inner {
    state: Mutex<State>,
    queued: Notify,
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
    message: QueueMessage,
    info: DeliveryInfo,
}

impl MemoryQueue {
    /// Queues a message.
    pub(crate) fn enqueue(&self, mut message: QueueMessage) -> QueueResult {
        let mut state = lock(&self.inner.state);
        if !message.idempotency_key.is_empty()
            && !state.keys.insert(message.idempotency_key.clone())
        {
            return QueueResult::default();
        }
        state.sent += 1;
        let message_id = format!("msg_{}", crate::client::ulid());
        let due = message.not_before.unwrap_or_default().max(now());
        message.delivery = None;
        let order = state.sent;
        state.waiting.insert(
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
        drop(state);
        self.inner.queued.notify_waiters();
        QueueResult { message_id }
    }

    /// Stops delivering: `receive` answers `None` once nothing is due.
    pub(crate) fn close(&self) {
        lock(&self.inner.state).closed = true;
        self.inner.queued.notify_waiters();
    }

    /// Waits for the next due message.
    pub(crate) async fn receive(&self) -> Option<Received> {
        loop {
            let notified = self.inner.queued.notified();
            let wait = {
                let mut state = lock(&self.inner.state);
                let first = state.waiting.first_key_value().map(|(key, _)| *key);
                match first {
                    Some(key) if key.0 <= now() => {
                        let mut waiting = state.waiting.remove(&key).expect("the key was read");
                        waiting.info.attempt += 1;
                        waiting.info.delivery_count += 1;
                        let mut message = waiting.message.clone();
                        message.delivery = Some(waiting.info.clone());
                        let queue = self.clone();
                        return Some(Received {
                            message,
                            lock_tick: None,
                            settle: Box::new(move |outcome| queue.settle(waiting, outcome)),
                        });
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
