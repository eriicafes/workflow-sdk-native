//! A queue that delivers to this process, for the in-process Worlds, as
//! world-local's queue delivers.
//!
//! Each message is delivered by a task of its own, which waits until the
//! message is due and delivers it until a delivery acknowledges it:
//!
//! - **Idempotency.** A message with the idempotency key of a message still
//!   in flight is that message; once a message ends, its key may be used
//!   again.
//! - **Concurrency.** At most [`QueueConfig::concurrency`] deliveries run at
//!   once.
//! - **One orchestrator per run.** The orchestrator messages of a run are
//!   delivered one at a time, in the order they became due, under the keys
//!   the core's routing (`workflow_sdk_rs_core::pure::route`) gives, so the World declares
//!   `maxConcurrency`. A step message and an intermediate hop of a long
//!   wait's timer are not held back. An orchestrator message waiting behind its run's delivery that
//!   carries nothing the run's log does not hold is coalesced into it: the
//!   running delivery, once acknowledged, runs again instead of delivering
//!   it, up to [`MAX_COALESCED_RERUNS`] times. Lock ticks are delivered one
//!   at a time per tick.
//! - **Redelivery.** A delivery that answers `timeoutSeconds` is delivered
//!   again after that long; `0` is a handoff, delivered again at once and
//!   not counted as an attempt. A delivery that fails is retried, 5 seconds
//!   apart for the first 32 failures, then doubling up to a minute, and a
//!   message is dropped after [`MAX_DELIVERIES`] deliveries. A delivery the
//!   flow route did not respond to is not counted.
//! - **Close.** [`MemoryQueue::close`] stops every delivery that has not
//!   started and waits for those running.
//! - **Time.** Due times are the system time and delays are Tokio timers,
//!   which a paused Tokio clock advances with the `testing` feature
//!   ([`crate::clock`]).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{Notify, Semaphore, oneshot, watch};
use workflow_sdk_rs_core::protocol::queue::{
    QueueHandlerResult, QueueInput, QueueMeta, QueuePayload, QueueResult,
};
use workflow_sdk_rs_core::protocol::world::{WorldError, WorldErrorCode};

use crate::handlers::FLOW_PATH;
use crate::runtime::{BoundExecutor, now};
use crate::wire::delivery::{self, PostError, encode_message};
use crate::worlds::flow_route;
use crate::worlds::local::QueueKey;
use workflow_sdk_rs_core::pure::route;

/// The deliveries that run at once unless `WORKFLOW_LOCAL_QUEUE_CONCURRENCY`
/// says otherwise.
pub(crate) const DEFAULT_CONCURRENCY: usize = 1000;

/// The most deliveries of one message, handoffs and coalesced re-runs aside:
/// a guard against a message that fails forever. The runtime enforces its
/// own delivery cap well below it.
pub(crate) const MAX_DELIVERIES: u32 = 256;

/// The most handoffs of one message that are not counted as deliveries.
const MAX_HANDOFFS: u32 = 10_000;

/// The most re-runs one hold of a run's gate makes for the messages
/// coalesced into it.
pub(crate) const MAX_COALESCED_RERUNS: u32 = 32;

/// Failed deliveries retried [`LINEAR_RETRY_DELAY`] apart, before the
/// backoff doubles up to [`MAX_RETRY_DELAY`].
const LINEAR_RETRIES: u32 = 32;
const LINEAR_RETRY_DELAY: Duration = Duration::from_secs(5);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);

/// The delay before retrying a message whose `failed`-th delivery failed:
/// 5 seconds for the first 32, as Vercel Queues does, then doubling up to a
/// minute, as world-local's `localRetryDelayMs`.
pub(crate) fn retry_delay(failed: u32) -> Duration {
    if failed <= LINEAR_RETRIES {
        return LINEAR_RETRY_DELAY;
    }
    let doublings = (failed - LINEAR_RETRIES).min(8);
    (LINEAR_RETRY_DELAY * (1 << doublings)).min(MAX_RETRY_DELAY)
}

/// How the queue delivers.
#[derive(Clone, Copy, Debug)]
pub(crate) struct QueueConfig {
    /// The most deliveries that run at once.
    pub(crate) concurrency: usize,
    /// The delay before retrying a message after its `failed`-th failed
    /// delivery.
    pub(crate) retry: fn(u32) -> Duration,
}

impl Default for QueueConfig {
    fn default() -> Self {
        QueueConfig {
            concurrency: DEFAULT_CONCURRENCY,
            retry: retry_delay,
        }
    }
}

/// The queue. Clones share it.
#[derive(Clone)]
pub(crate) struct MemoryQueue {
    inner: Arc<Inner>,
}

impl Default for MemoryQueue {
    fn default() -> Self {
        Self::new(QueueConfig::default())
    }
}

struct Inner {
    config: QueueConfig,
    state: Mutex<State>,
    slots: Arc<Semaphore>,
    gate: Gate,
    /// Turns `true` once the queue is closed.
    closed: watch::Sender<bool>,
    /// The delivery tasks that have not ended, which `close` waits for.
    tasks: AtomicUsize,
    ended: Notify,
}

#[derive(Default)]
struct State {
    /// What executes the deliveries, once the World is served.
    target: Option<Target>,
    /// Messages queued before there was a target or a Tokio runtime to
    /// deliver them on.
    pending: Vec<Message>,
    /// The IDs of the messages in flight, by their idempotency keys.
    keys: HashMap<String, String>,
    closed: bool,
}

/// What executes the queue's deliveries.
#[derive(Clone)]
pub(crate) enum Target {
    /// An executor in this process.
    Executor(BoundExecutor),
    /// The app's flow route.
    FlowRoute(FlowRoute),
}

/// The app's flow route, and the queue key its deliveries carry.
#[derive(Clone)]
pub(crate) struct FlowRoute {
    client: reqwest::Client,
    url: String,
    key: Arc<QueueKey>,
}

impl FlowRoute {
    /// The flow route under `base_url`, authorized by `key`.
    pub(crate) fn new(base_url: &str, key: Arc<QueueKey>) -> Self {
        FlowRoute {
            client: flow_route::client(),
            url: format!("{base_url}{FLOW_PATH}"),
            key,
        }
    }

    async fn post(
        &self,
        message: &QueuePayload,
        meta: &QueueMeta,
    ) -> Result<QueueHandlerResult, PostError> {
        let mut request = self.client.post(&self.url);
        let key = self.key.current();
        if !key.is_empty() {
            request = request.header(flow_route::AUTH_HEADER, key);
        }
        let body = crate::wire::json_text(&encode_message(message, &meta.queue_name));
        let result = delivery::post(request, body, meta).await;
        if matches!(result, Err(PostError::Unauthorized)) {
            self.key.refresh();
        }
        result
    }
}

/// One queued message, delivered until a delivery of it acknowledges it.
struct Message {
    message: QueuePayload,
    meta: QueueMeta,
    /// When the message is due, in the World's clock's milliseconds.
    due: i64,
    /// The message's idempotency key, released when it ends.
    key: Option<String>,
}

impl MemoryQueue {
    /// A queue that delivers as `config` says.
    pub(crate) fn new(config: QueueConfig) -> Self {
        MemoryQueue {
            inner: Arc::new(Inner {
                config,
                state: Mutex::default(),
                slots: Arc::new(Semaphore::new(config.concurrency.max(1))),
                gate: Gate::default(),
                closed: watch::channel(false).0,
                tasks: AtomicUsize::new(0),
                ended: Notify::new(),
            }),
        }
    }

    /// Delivers the queue's messages to `target`, from now when a Tokio
    /// runtime is running and otherwise from the first message queued in
    /// one.
    pub(crate) fn serve(&self, target: Target) {
        let mut state = lock(&self.inner.state);
        if state.closed {
            return;
        }
        state.target = Some(target);
        self.spawn_pending(&mut state);
    }

    /// Queues a message, or refuses it once the queue is closed.
    pub(crate) fn enqueue(&self, input: QueueInput) -> Result<QueueResult, WorldError> {
        let QueueInput {
            queue_name,
            message,
            opts,
        } = input;
        let mut state = lock(&self.inner.state);
        if state.closed {
            return Err(crate::worlds::world_error(
                WorldErrorCode::Cancelled,
                "the World is closed",
            ));
        }
        if let Some(message_id) = state.keys.get(&opts.idempotency_key) {
            return Ok(QueueResult {
                message_id: message_id.clone(),
            });
        }
        let message_id = format!("msg_{}", crate::client::ulid());
        let key = (!opts.idempotency_key.is_empty()).then_some(opts.idempotency_key);
        if let Some(key) = &key {
            state.keys.insert(key.clone(), message_id.clone());
        }
        let delay = opts.delay_seconds.unwrap_or_default().max(0.0);
        let created = now();
        state.pending.push(Message {
            message,
            meta: QueueMeta {
                queue_name,
                message_id: message_id.clone(),
                attempt: 0,
                delivery_count: 0,
                created_at: Some(created),
                deployment_id: opts.deployment_id,
                request_id: None,
                invocation_started_at: None,
            },
            due: created.0 + (delay * 1000.0).ceil() as i64,
            key,
        });
        self.spawn_pending(&mut state);
        Ok(QueueResult { message_id })
    }

    /// Stops delivering: messages not yet delivered are dropped and later
    /// ones refused. Waits for the deliveries running to end.
    pub(crate) async fn close(&self) {
        {
            let mut state = lock(&self.inner.state);
            state.closed = true;
            // The executor holds the World, which holds the queue.
            state.target = None;
            state.pending.clear();
        }
        self.inner.closed.send_replace(true);
        loop {
            let ended = self.inner.ended.notified();
            if self.inner.tasks.load(Ordering::SeqCst) == 0 {
                return;
            }
            ended.await;
        }
    }

    /// Spawns the delivery tasks of the pending messages, when there is an
    /// target and a runtime to run them on.
    fn spawn_pending(&self, state: &mut State) {
        let Some(target) = state.target.clone() else {
            return;
        };
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        for message in state.pending.drain(..) {
            self.inner.tasks.fetch_add(1, Ordering::SeqCst);
            let queue = self.clone();
            let target = target.clone();
            handle.spawn(async move {
                let task = TaskGuard(queue.clone());
                queue.deliver(target, &message).await;
                queue.end(&message);
                drop(task);
            });
        }
    }

    /// Forgets a message that ended.
    fn end(&self, message: &Message) {
        if let Some(key) = &message.key {
            let mut state = lock(&self.inner.state);
            if state.keys.get(key) == Some(&message.meta.message_id) {
                state.keys.remove(key);
            }
        }
    }

    /// Sleeps `delay`, and reports whether it passed before the queue
    /// closed.
    async fn sleep(&self, delay: Duration) -> bool {
        let mut closed = self.inner.closed.subscribe();
        if *closed.borrow() {
            return false;
        }
        if delay.is_zero() {
            return true;
        }
        tokio::select! {
            _ = tokio::time::sleep(delay) => true,
            _ = closed.wait_for(|closed| *closed) => false,
        }
    }

    /// Delivers a message until a delivery acknowledges it, it is coalesced
    /// into another, it reaches its last delivery or the queue closes.
    async fn deliver(&self, target: Target, message: &Message) {
        let wait = Duration::from_millis((message.due - now().0).max(0) as u64);
        if !self.sleep(wait).await {
            return;
        }
        let route = route(&message.message, None);
        let (gate, coalescible) = (route.gate_key, route.coalescible);
        let mut hold = Hold::default();
        let (mut deliveries, mut handoffs, mut reruns, mut failed, mut reruns_this_hold) =
            (0u32, 0u32, 0u32, 0u32, 0u32);
        // When the hold of the run's gate began, which its re-runs share.
        let mut held_at = now();
        while deliveries - handoffs - reruns < MAX_DELIVERIES {
            if hold.slot.is_none() {
                match self.acquire(gate.as_deref(), coalescible, &mut hold).await {
                    Acquired::Held => (reruns_this_hold, held_at) = (0, now()),
                    Acquired::Coalesced | Acquired::Closed => return,
                }
            }
            deliveries += 1;
            let mut meta = message.meta.clone();
            meta.delivery_count = deliveries;
            meta.invocation_started_at = Some(held_at);
            meta.attempt = deliveries - handoffs - reruns;
            let result = match &target {
                Target::Executor(executor) => executor
                    .execute(message.message.clone(), meta)
                    .await
                    .map_err(|error| error.to_string()),
                Target::FlowRoute(route) => match route.post(&message.message, &meta).await {
                    Err(error @ PostError::NoResponse(_)) => {
                        deliveries -= 1;
                        hold = Hold::default();
                        let delay = (self.inner.config.retry)(1);
                        tracing::warn!(
                            queue = message.meta.queue_name,
                            message_id = message.meta.message_id,
                            retry_in = ?delay,
                            %error,
                            "queue message got no response, retrying"
                        );
                        if !self.sleep(delay).await {
                            return;
                        }
                        continue;
                    }
                    result => result.map_err(|error| error.to_string()),
                },
            };
            if *self.inner.closed.borrow() {
                return;
            }
            match result {
                Ok(QueueHandlerResult {
                    timeout_seconds: None,
                }) => {
                    // An acknowledged delivery covers the run's orchestrator
                    // messages that queued behind it, with a re-run while it
                    // still holds the gate.
                    if let Some(lease) = &hold.lease
                        && reruns_this_hold < MAX_COALESCED_RERUNS
                        && lease.take_waiting() > 0
                    {
                        reruns += 1;
                        reruns_this_hold += 1;
                        continue;
                    }
                    return;
                }
                Ok(QueueHandlerResult {
                    timeout_seconds: Some(seconds),
                }) => {
                    if seconds <= 0.0 && handoffs < MAX_HANDOFFS {
                        // A handoff is delivered again at once and is not
                        // an attempt. It keeps the run's gate, as a new
                        // hold, and covers the coalescible messages waiting
                        // behind it.
                        handoffs += 1;
                        match &hold.lease {
                            Some(lease) => {
                                (reruns_this_hold, held_at) = (0, now());
                                lease.take_waiting();
                            }
                            None => hold = Hold::default(),
                        }
                        continue;
                    }
                    hold = Hold::default();
                    if !self.sleep(Duration::from_secs_f64(seconds.max(0.0))).await {
                        return;
                    }
                }
                Err(error) => {
                    failed += 1;
                    hold = Hold::default();
                    let delay = (self.inner.config.retry)(failed);
                    tracing::warn!(
                        queue = message.meta.queue_name,
                        message_id = message.meta.message_id,
                        attempt = deliveries - handoffs - reruns,
                        retry_in = ?delay,
                        %error,
                        "queue message failed, retrying"
                    );
                    if !self.sleep(delay).await {
                        return;
                    }
                }
            }
        }
        tracing::warn!(
            queue = message.meta.queue_name,
            message_id = message.meta.message_id,
            max_deliveries = MAX_DELIVERIES,
            "queue message reached its delivery limit, dropping it"
        );
    }

    /// Takes a message's delivery slots: its gate first, so a delivery
    /// waiting for its run holds no slot, then a slot.
    async fn acquire(&self, gate: Option<&str>, coalescible: bool, hold: &mut Hold) -> Acquired {
        let mut closed = self.inner.closed.subscribe();
        if *closed.borrow() {
            return Acquired::Closed;
        }
        if let Some(gate) = gate {
            let acquired = tokio::select! {
                lease = self.inner.gate.acquire(gate, coalescible) => lease,
                _ = closed.wait_for(|closed| *closed) => return Acquired::Closed,
            };
            match acquired {
                Some(lease) => hold.lease = Some(lease),
                None => return Acquired::Coalesced,
            }
        }
        let slot = tokio::select! {
            slot = self.inner.slots.clone().acquire_owned() => slot,
            _ = closed.wait_for(|closed| *closed) => return Acquired::Closed,
        };
        match slot {
            Ok(slot) => {
                hold.slot = Some(slot);
                Acquired::Held
            }
            Err(_) => Acquired::Closed,
        }
    }

    /// The messages in flight, by idempotency key. For tests.
    #[cfg(test)]
    fn keys(&self) -> usize {
        lock(&self.inner.state).keys.len()
    }
}

/// Ends a delivery task, whether it returned or panicked.
struct TaskGuard(MemoryQueue);

impl Drop for TaskGuard {
    fn drop(&mut self) {
        let inner = &self.0.inner;
        inner.tasks.fetch_sub(1, Ordering::SeqCst);
        inner.ended.notify_waiters();
    }
}

/// What taking a message's delivery slots came to.
enum Acquired {
    Held,
    /// The message was coalesced into its run's running delivery.
    Coalesced,
    Closed,
}

/// A delivery's slots, released when dropped.
#[derive(Default)]
struct Hold {
    /// The run's gate, for a message that takes one. Dropped after the
    /// slot, so a waiter is not granted the gate while the slot is held.
    slot: Option<tokio::sync::OwnedSemaphorePermit>,
    lease: Option<Lease>,
}

/// Lets one message of a key be delivered at a time, in the order they
/// asked, and coalesces the coalescible messages waiting behind the holder
/// into its delivery.
#[derive(Clone, Default)]
struct Gate(Arc<Mutex<HashMap<String, VecDeque<Waiter>>>>);

struct Waiter {
    coalescible: bool,
    /// Receives the lease, or `None` when the holder coalesced the waiter.
    grant: oneshot::Sender<Option<Lease>>,
}

impl Gate {
    /// Waits for the key's turn, or returns `None` when the holder took the
    /// waiter into its delivery. Dropping the wait gives up the turn.
    async fn acquire(&self, key: &str, coalescible: bool) -> Option<Lease> {
        let receiver = {
            let mut runs = lock(&self.0);
            let Some(waiters) = runs.get_mut(key) else {
                runs.insert(key.to_owned(), VecDeque::new());
                return Some(self.lease(key));
            };
            let (grant, receiver) = oneshot::channel();
            waiters.push_back(Waiter { coalescible, grant });
            receiver
        };
        receiver.await.ok().flatten()
    }

    fn lease(&self, key: &str) -> Lease {
        Lease {
            gate: self.clone(),
            key: key.to_owned(),
            released: false,
        }
    }

    /// Hands the key's turn to its next waiter still waiting.
    fn release(&self, key: &str) {
        let mut runs = lock(&self.0);
        let Some(waiters) = runs.get_mut(key) else {
            return;
        };
        while let Some(next) = waiters.pop_front() {
            match next.grant.send(Some(self.lease(key))) {
                Ok(()) => return,
                // The waiter gave up its turn: its lease was never held.
                Err(lease) => {
                    if let Some(mut lease) = lease {
                        lease.released = true;
                    }
                }
            }
        }
        runs.remove(key);
    }

    /// The keys whose turn is held. For tests.
    #[cfg(test)]
    fn len(&self) -> usize {
        lock(&self.0).len()
    }
}

/// One hold of a key's turn, released when dropped.
struct Lease {
    gate: Gate,
    key: String,
    released: bool,
}

impl Lease {
    /// Coalesces the coalescible waiters into the holder's delivery, and
    /// returns how many it took.
    fn take_waiting(&self) -> usize {
        let mut runs = lock(&self.gate.0);
        let Some(waiters) = runs.get_mut(&self.key) else {
            return 0;
        };
        let mut taken = 0;
        let mut kept = VecDeque::new();
        for waiter in waiters.drain(..) {
            if !waiter.coalescible {
                kept.push_back(waiter);
                continue;
            }
            if waiter.grant.send(None).is_ok() {
                taken += 1;
            }
        }
        *waiters = kept;
        taken
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if !self.released {
            self.released = true;
            self.gate.release(&self.key);
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU32;

    use workflow_sdk_rs_core::protocol::ids::RunId;
    use workflow_sdk_rs_core::protocol::queue::{QueueOptions, WorkflowInvokePayload};

    use super::*;
    use crate::Error;
    use crate::runtime::{Executor, Runtime};
    use crate::worlds::BoxFuture;
    use crate::worlds::local::LocalWorld;

    /// Answers each delivery as a script says, after an optional pause, and
    /// records the deliveries and how many ran at once.
    #[derive(Clone, Default)]
    struct Script {
        delivered: Arc<Mutex<Vec<(QueuePayload, QueueMeta)>>>,
        running: Arc<AtomicU32>,
        most: Arc<AtomicU32>,
        pause: Duration,
        answers: Arc<Mutex<VecDeque<Result<QueueHandlerResult, String>>>>,
    }

    impl Executor for Script {
        fn execute<'a>(
            &'a self,
            _: &'a Runtime,
            message: QueuePayload,
            meta: QueueMeta,
        ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
            Box::pin(async move {
                let running = self.running.fetch_add(1, Ordering::SeqCst) + 1;
                self.most.fetch_max(running, Ordering::SeqCst);
                tokio::time::sleep(self.pause).await;
                self.delivered.lock().unwrap().push((message, meta));
                self.running.fetch_sub(1, Ordering::SeqCst);
                match self.answers.lock().unwrap().pop_front() {
                    Some(Ok(answer)) => Ok(answer),
                    Some(Err(error)) => Err(Error::new(error)),
                    None => Ok(QueueHandlerResult::default()),
                }
            })
        }
    }

    impl Script {
        fn count(&self) -> usize {
            self.delivered.lock().unwrap().len()
        }

        fn metas(&self) -> Vec<QueueMeta> {
            let delivered = self.delivered.lock().unwrap();
            delivered.iter().map(|(_, meta)| meta.clone()).collect()
        }
    }

    fn served(script: &Script, config: QueueConfig) -> MemoryQueue {
        let queue = MemoryQueue::new(config);
        let world = LocalWorld::open_temp(Script::default());
        queue.serve(Target::Executor(BoundExecutor::new(
            script.clone(),
            Runtime::new(world),
        )));
        queue
    }

    fn quick() -> QueueConfig {
        QueueConfig {
            retry: |_| Duration::from_millis(10),
            ..QueueConfig::default()
        }
    }

    fn message(run: &str, key: &str) -> QueueInput {
        QueueInput {
            queue_name: "__wkf_workflow_test".into(),
            message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                run_id: RunId(run.into()),
                run_spec_version: workflow_sdk_rs_core::protocol::SPEC_VERSION,
                ..WorkflowInvokePayload::default()
            })),
            opts: QueueOptions {
                idempotency_key: key.into(),
                ..QueueOptions::default()
            },
        }
    }

    fn step(run: &str, step: &str) -> QueueInput {
        let mut input = message(run, "");
        if let QueuePayload::Invoke(invoke) = &mut input.message {
            invoke.step_id = Some(step.to_owned().into());
        }
        input
    }

    async fn settled(queue: &MemoryQueue, script: &Script, n: usize) {
        for _ in 0..3_000 {
            if script.count() >= n
                && queue.keys() == 0
                && queue.inner.tasks.load(Ordering::SeqCst) == 0
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{n} deliveries did not settle: {}", script.count());
    }

    #[tokio::test]
    async fn keys_deduplicate_only_messages_in_flight() {
        let script = Script::default();
        let queue = served(&script, quick());

        let first = queue.enqueue(message("wrun_1", "k")).unwrap();
        let again = queue.enqueue(message("wrun_1", "k")).unwrap();
        assert!(!first.message_id.is_empty());
        assert_eq!(again.message_id, first.message_id);
        settled(&queue, &script, 1).await;

        // Once acknowledged, the key is free and the queue holds no record
        // of it.
        let later = queue.enqueue(message("wrun_1", "k")).unwrap();
        assert_ne!(later.message_id, first.message_id);
        settled(&queue, &script, 2).await;
        assert_eq!(script.count(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn deliveries_are_bounded_by_the_concurrency() {
        let script = Script {
            pause: Duration::from_millis(30),
            ..Script::default()
        };
        let queue = served(
            &script,
            QueueConfig {
                concurrency: 2,
                ..quick()
            },
        );
        for index in 0..6 {
            queue
                .enqueue(step("wrun_1", &format!("step_{index}")))
                .unwrap();
        }
        settled(&queue, &script, 6).await;
        assert_eq!(script.most.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_runs_orchestrator_messages_are_delivered_one_at_a_time() {
        let script = Script {
            pause: Duration::from_millis(30),
            ..Script::default()
        };
        let queue = served(&script, quick());
        // The first carries the run's creation, so the others queue behind
        // it; recovery messages are never coalesced.
        let mut first = message("wrun_1", "");
        if let QueuePayload::Invoke(invoke) = &mut first.message {
            invoke.recovery = true;
        }
        queue.enqueue(first).unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        for _ in 0..3 {
            let mut next = message("wrun_1", "");
            if let QueuePayload::Invoke(invoke) = &mut next.message {
                invoke.recovery = true;
            }
            queue.enqueue(next).unwrap();
        }
        // Another run's messages and steps are not held back.
        queue.enqueue(message("wrun_2", "")).unwrap();
        queue.enqueue(step("wrun_1", "step_1")).unwrap();
        settled(&queue, &script, 6).await;
        assert_eq!(script.most.load(Ordering::SeqCst), 3);
        assert_eq!(queue.inner.gate.len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_orchestrator_messages_are_coalesced_into_the_running_one() {
        let script = Script {
            pause: Duration::from_millis(50),
            ..Script::default()
        };
        let queue = served(&script, quick());
        queue.enqueue(message("wrun_1", "")).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        let ids: Vec<String> = (0..3)
            .map(|_| queue.enqueue(message("wrun_1", "")).unwrap().message_id)
            .collect();
        settled(&queue, &script, 2).await;
        // The first delivery, then one re-run for the three waiting.
        let metas = script.metas();
        assert_eq!(metas.len(), 2, "{metas:?}");
        assert_eq!(metas[0].message_id, metas[1].message_id);
        assert_eq!((metas[1].delivery_count, metas[1].attempt), (2, 1));
        assert!(ids.iter().all(|id| *id != metas[0].message_id));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_delivery_without_a_response_is_not_counted() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let queue = MemoryQueue::new(quick());
        queue.serve(Target::FlowRoute(FlowRoute::new(
            &format!("http://{address}"),
            QueueKey::of(std::path::Path::new("no-data-directory")),
        )));
        queue.enqueue(message("wrun_1", "k")).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let listener = tokio::net::TcpListener::bind(address).await.unwrap();
        // The first answer is a failure, which is counted.
        for (attempt, status) in [(1, "500 Internal Server Error"), (2, "204 No Content")] {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 4096];
            let read = stream.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..read]).into_owned();
            for header in ["x-vqs-message-attempt", "x-vqs-message-delivery-count"] {
                assert!(
                    request.contains(&format!("{header}: {attempt}\r\n")),
                    "{request}"
                );
            }
            let response = format!("HTTP/1.1 {status}\r\nconnection: close\r\n\r\n");
            stream.write_all(response.as_bytes()).await.unwrap();
        }
        for _ in 0..3_000 {
            if queue.keys() == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the delivery was not acknowledged");
    }

    #[tokio::test]
    async fn handoffs_are_not_attempts_and_failures_are_retried_until_the_cap() {
        let answers = [
            Ok(QueueHandlerResult {
                timeout_seconds: Some(0.0),
            }),
            Err("boom".to_owned()),
            Ok(QueueHandlerResult::default()),
        ];
        let script = Script {
            answers: Arc::new(Mutex::new(answers.into_iter().collect())),
            ..Script::default()
        };
        let queue = served(&script, quick());
        queue.enqueue(message("wrun_1", "")).unwrap();
        settled(&queue, &script, 3).await;
        let attempts: Vec<(u32, u32)> = script
            .metas()
            .iter()
            .map(|meta| (meta.delivery_count, meta.attempt))
            .collect();
        assert_eq!(attempts, [(1, 1), (2, 1), (3, 2)]);

        let failing = Script {
            answers: Arc::new(Mutex::new(
                (0..300).map(|_| Err("boom".to_owned())).collect(),
            )),
            ..Script::default()
        };
        let queue = served(
            &failing,
            QueueConfig {
                retry: |_| Duration::ZERO,
                ..QueueConfig::default()
            },
        );
        queue.enqueue(message("wrun_1", "k")).unwrap();
        settled(&queue, &failing, MAX_DELIVERIES as usize).await;
        assert_eq!(failing.count(), MAX_DELIVERIES as usize);
    }

    #[tokio::test(start_paused = true)]
    async fn close_waits_for_running_deliveries_and_drops_the_rest() {
        let script = Script {
            pause: Duration::from_millis(100),
            ..Script::default()
        };
        let queue = served(&script, quick());
        queue.enqueue(message("wrun_1", "")).unwrap();
        let mut later = message("wrun_2", "");
        later.opts.delay_seconds = Some(60.0);
        queue.enqueue(later).unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        queue.close().await;
        assert_eq!(script.count(), 1);
        assert_eq!(queue.inner.tasks.load(Ordering::SeqCst), 0);
        let error = queue.enqueue(message("wrun_3", "")).unwrap_err();
        assert_eq!(error.code, WorldErrorCode::Cancelled);
    }

    #[test]
    fn retries_back_off_as_world_local_does() {
        assert_eq!(retry_delay(1), Duration::from_secs(5));
        assert_eq!(retry_delay(32), Duration::from_secs(5));
        assert_eq!(retry_delay(33), Duration::from_secs(10));
        assert_eq!(retry_delay(40), Duration::from_secs(60));
    }
}
