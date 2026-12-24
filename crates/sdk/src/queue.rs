//! A queue that delivers to this process, for the in-process Worlds.
//!
//! Messages wait until they are due, then each is executed by the World's
//! executor on its own task. A message with the idempotency key of a
//! message still in flight is that message, as world-local deduplicates
//! them; once a message is acknowledged its key may be used again. A
//! delivery that ends in a redelivery or retry queues its message again.
//!
//! A run's orchestrator deliveries go one at a time, as world-local gates
//! them (see [`crate::worlds::serial`]): a message due while its run's
//! delivery runs waits behind it, in order. When that delivery is
//! acknowledged, the wakes waiting behind it are coalesced into it: it runs
//! again in their place, at most [`MAX_COALESCED_RERUNS`] times per hold of
//! the gate. A handoff keeps the gate and covers the wakes waiting too.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;
use workflow_native_core::protocol::queue::{
    QueueHandlerResult, QueueInput, QueueMeta, QueuePayload, QueueResult,
};
use workflow_native_core::protocol::time::Timestamp;

use crate::Error;
use crate::runtime::{BoundExecutor, now};
use crate::worlds::serial::{coalescible, gate_key};

/// The most re-runs one hold of a run's gate makes for the messages
/// coalesced into it, as world-local's `MAX_LOCAL_COALESCED_RERUNS`.
const MAX_COALESCED_RERUNS: u32 = 32;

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
    /// The IDs of the messages in flight, by their idempotency keys.
    keys: HashMap<String, String>,
    sent: u64,
    closed: bool,
    /// The gates held by a delivery, with the messages due behind it in
    /// order.
    gates: HashMap<String, VecDeque<Waiting>>,
}

struct Waiting {
    message: QueuePayload,
    meta: QueueMeta,
    /// The message's idempotency key, released when it is acknowledged.
    key: Option<String>,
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
    /// task once its gate is free.
    async fn run(self, executor: BoundExecutor) {
        while let Some(waiting) = self.receive().await {
            let gate = gate_key(&waiting.message);
            if let Some(gate) = &gate {
                let mut state = lock(&self.inner.state);
                if let Some(behind) = state.gates.get_mut(gate) {
                    behind.push_back(waiting);
                    continue;
                }
                state.gates.insert(gate.clone(), VecDeque::new());
            }
            self.spawn(executor.clone(), waiting, gate);
        }
    }

    /// Delivers a message on its own task, holding its gate when it has
    /// one.
    fn spawn(&self, executor: BoundExecutor, waiting: Waiting, gate: Option<String>) {
        let queue = self.clone();
        tokio::spawn(async move { queue.deliver(executor, waiting, gate).await });
    }

    /// Delivers a message, again for the messages coalesced into it and on
    /// a handoff, then releases its gate and settles it.
    async fn deliver(self, executor: BoundExecutor, mut waiting: Waiting, gate: Option<String>) {
        let mut reruns = 0;
        loop {
            let result = executor
                .execute(waiting.message.clone(), waiting.meta.clone())
                .await;
            let Some(gate) = &gate else {
                self.settle(waiting, result);
                return;
            };
            let again = match &result {
                Ok(QueueHandlerResult {
                    timeout_seconds: None,
                }) if reruns < MAX_COALESCED_RERUNS && self.take_waiting(gate) > 0 => {
                    reruns += 1;
                    true
                }
                // A handoff is delivered again at once, as a new hold of the
                // gate, and covers the wakes waiting behind it.
                Ok(QueueHandlerResult {
                    timeout_seconds: Some(seconds),
                }) if *seconds <= 0.0 => {
                    reruns = 0;
                    self.take_waiting(gate);
                    true
                }
                _ => false,
            };
            if again {
                // A re-run or a handoff is not an attempt.
                waiting.meta.delivery_count += 1;
                continue;
            }
            self.release(&executor, gate);
            self.settle(waiting, result);
            return;
        }
    }

    /// Drops the coalescible messages waiting behind a gate's holder, which
    /// covers them, and returns how many.
    fn take_waiting(&self, gate: &str) -> usize {
        let mut state = lock(&self.inner.state);
        let Some(behind) = state.gates.remove(gate) else {
            return 0;
        };
        let (taken, kept): (VecDeque<Waiting>, VecDeque<Waiting>) = behind
            .into_iter()
            .partition(|waiting| coalescible(&waiting.message));
        state.gates.insert(gate.to_owned(), kept);
        for waiting in &taken {
            release_key(&mut state, waiting);
        }
        taken.len()
    }

    /// Hands a gate to the message waiting first behind it, or frees it.
    fn release(&self, executor: &BoundExecutor, gate: &str) {
        let next = {
            let mut state = lock(&self.inner.state);
            let next = state.gates.get_mut(gate).and_then(VecDeque::pop_front);
            if next.is_none() {
                state.gates.remove(gate);
            }
            next
        };
        if let Some(next) = next {
            self.spawn(executor.clone(), next, Some(gate.to_owned()));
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
        if let Some(message_id) = state.keys.get(&opts.idempotency_key) {
            return QueueResult {
                message_id: message_id.clone(),
            };
        }
        state.sent += 1;
        let message_id = format!("msg_{}", crate::client::ulid());
        let key = (!opts.idempotency_key.is_empty()).then_some(opts.idempotency_key);
        if let Some(key) = &key {
            state.keys.insert(key.clone(), message_id.clone());
        }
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
                key,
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

    /// Settles a delivered message: an acknowledgement releases its key, and
    /// a timeout or error queues it again.
    fn settle(&self, mut waiting: Waiting, result: Result<QueueHandlerResult, Error>) {
        let delay = match result {
            Ok(QueueHandlerResult {
                timeout_seconds: None,
            }) => {
                release_key(&mut lock(&self.inner.state), &waiting);
                return;
            }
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

/// Frees the idempotency key of a message that ended.
fn release_key(state: &mut State, waiting: &Waiting) {
    if let Some(key) = &waiting.key
        && state.keys.get(key) == Some(&waiting.meta.message_id)
    {
        state.keys.remove(key);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use workflow_native_core::protocol::ids::{RunId, StepId};
    use workflow_native_core::protocol::queue::{QueueOptions, WorkflowInvokePayload};

    use super::*;
    use crate::runtime::{Executor, Runtime};
    use crate::worlds::BoxFuture;
    use crate::worlds::local::LocalWorld;

    /// Acknowledges every message and counts them.
    #[derive(Clone, Default)]
    struct Count(Arc<AtomicUsize>);

    impl Executor for Count {
        fn execute<'a>(
            &'a self,
            _: &'a Runtime,
            _: QueuePayload,
            _: QueueMeta,
        ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(std::future::ready(Ok(QueueHandlerResult::default())))
        }
    }

    fn keyed(key: &str) -> QueueInput {
        QueueInput {
            queue_name: "__wkf_workflow_test".into(),
            message: QueuePayload::Invoke(Box::default()),
            opts: QueueOptions {
                idempotency_key: key.into(),
                ..QueueOptions::default()
            },
        }
    }

    async fn delivered(count: &Count, queue: &MemoryQueue, n: usize) {
        for _ in 0..500 {
            if count.0.load(Ordering::SeqCst) == n && lock(&queue.inner.state).keys.is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{n} deliveries did not settle");
    }

    /// A delivery's run, and its step for a step's message.
    type RunStep = (String, Option<String>);

    /// Acknowledges every message after a moment, recording the run each
    /// delivery was for and the most deliveries of one run at once.
    #[derive(Clone, Default)]
    struct Slow {
        /// The run and step of each delivery, in order.
        delivered: Arc<Mutex<Vec<RunStep>>>,
        running: Arc<Mutex<HashMap<String, usize>>>,
        most: Arc<AtomicUsize>,
    }

    impl Executor for Slow {
        fn execute<'a>(
            &'a self,
            _: &'a Runtime,
            message: QueuePayload,
            _: QueueMeta,
        ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
            Box::pin(async move {
                let invoke = message.invoke().expect("an invoke message");
                let key = format!("{}:{:?}", invoke.run_id.0, invoke.step_id);
                let now = {
                    let mut running = lock(&self.running);
                    let count = running.entry(key.clone()).or_default();
                    *count += 1;
                    *count
                };
                self.most.fetch_max(now, Ordering::SeqCst);
                lock(&self.delivered).push((
                    invoke.run_id.0.clone(),
                    invoke.step_id.as_ref().map(|step| step.0.clone()),
                ));
                tokio::time::sleep(Duration::from_millis(100)).await;
                *lock(&self.running).get_mut(&key).unwrap() -= 1;
                Ok(QueueHandlerResult::default())
            })
        }
    }

    fn wake(run: &str, change: impl FnOnce(&mut WorkflowInvokePayload)) -> QueueInput {
        let mut message = WorkflowInvokePayload {
            run_id: RunId(run.to_owned()),
            ..WorkflowInvokePayload::default()
        };
        change(&mut message);
        QueueInput {
            queue_name: "__wkf_workflow_test".into(),
            message: QueuePayload::Invoke(Box::new(message)),
            opts: QueueOptions::default(),
        }
    }

    #[tokio::test]
    async fn a_runs_orchestrator_deliveries_go_one_at_a_time() {
        let slow = Slow::default();
        let queue = MemoryQueue::default();
        let world = LocalWorld::open_temp(Count::default());
        queue.serve(BoundExecutor::new(slow.clone(), Runtime::new(world)));

        queue.enqueue(wake("wrun_a", |_| {}));
        tokio::time::sleep(Duration::from_millis(20)).await;
        // Behind the running delivery: two wakes, coalesced into one re-run
        // of it, and a recovery, delivered after it. A step's message and
        // another run's wake run beside it.
        queue.enqueue(wake("wrun_a", |_| {}));
        queue.enqueue(wake("wrun_a", |message| message.recovery = true));
        queue.enqueue(wake("wrun_a", |_| {}));
        queue.enqueue(wake("wrun_a", |message| {
            message.step_id = Some(StepId("step_1".to_owned()));
        }));
        queue.enqueue(wake("wrun_b", |_| {}));
        for _ in 0..500 {
            if lock(&slow.delivered).len() == 5 && lock(&queue.inner.state).gates.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        let delivered = lock(&slow.delivered).clone();
        let of_a: Vec<_> = delivered
            .iter()
            .filter(|(run, step)| run == "wrun_a" && step.is_none())
            .collect();
        // The first delivery, its re-run, and the recovery.
        assert_eq!(of_a.len(), 3, "{delivered:?}");
        assert_eq!(delivered.len(), 5, "{delivered:?}");
        assert_eq!(slow.most.load(Ordering::SeqCst), 1);
        assert!(lock(&queue.inner.state).gates.is_empty());
    }

    #[tokio::test]
    async fn keys_deduplicate_only_messages_in_flight() {
        let count = Count::default();
        let queue = MemoryQueue::default();
        let world = LocalWorld::open_temp(Count::default());
        queue.serve(BoundExecutor::new(count.clone(), Runtime::new(world)));

        let first = queue.enqueue(keyed("k"));
        let again = queue.enqueue(keyed("k"));
        assert!(!first.message_id.is_empty());
        assert_eq!(again.message_id, first.message_id);
        delivered(&count, &queue, 1).await;

        // Once acknowledged, the key is free and the queue holds no record
        // of it.
        let later = queue.enqueue(keyed("k"));
        assert!(!later.message_id.is_empty());
        assert_ne!(later.message_id, first.message_id);
        delivered(&count, &queue, 2).await;
    }
}
