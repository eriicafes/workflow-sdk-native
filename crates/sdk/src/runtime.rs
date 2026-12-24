//! The host: executors and the runtime that runs deliveries through the
//! core.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use workflow_native_core::protocol::world::StreamsWriteMultiInput;

use futures_util::future::join_all;
use tokio::sync::mpsc;
use workflow_native_core::delivery::Delivery as Machine;
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::queue::{
    HealthCheckPayload, QueueHandlerResult, QueueMeta, QueuePayload, QueueResult,
};
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_core::protocol::worker::{
    DeliveryOutcome, DeliveryStart, HostInput, HostMessage, Next, ParentNotice, StepCompletion,
    StepInvocation, StepOutcome,
};
use workflow_native_core::protocol::world::{WorldCall, WorldError, WorldErrorCode, WorldResult};

use crate::error::timestamp;
use crate::registry::Registry;
use crate::worlds::{BoxFuture, StreamRef, World};
use crate::{Client, Error, executor, step};

/// Executes each message a World's queue delivers, as a queue handler.
/// [`Registry`] executes it with the workflows and steps it lists on a
/// [`Runtime`], and [`RemoteExecutor`](crate::server::RemoteExecutor) sends
/// it to an app's flow route instead.
///
/// An empty result acknowledges the message, `timeout_seconds` has it
/// delivered again after that many seconds, and an error has the World
/// retry it as its queue retries failures.
pub trait Executor: Send + Sync + 'static {
    /// Executes a message on `runtime`.
    fn execute<'a>(
        &'a self,
        runtime: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>>;
}

impl Executor for Registry {
    fn execute<'a>(
        &'a self,
        runtime: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
        Box::pin(runtime.execute(self, message, meta))
    }
}

impl<E: Executor + ?Sized> Executor for Arc<E> {
    fn execute<'a>(
        &'a self,
        runtime: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
        (**self).execute(runtime, message, meta)
    }
}

/// Executes a World's deliveries through the core: starts the core's
/// machine for each, makes the World calls it asks for, runs workflow code
/// when it activates the workflow and step functions on tokio when it
/// awaits steps. A World builds one and hands it to its [`Executor`].
pub struct Runtime {
    pub(crate) world: Arc<dyn World>,
    /// The near-due timers this process sent, by key.
    sent_timers: Mutex<SentKeys>,
}

impl Runtime {
    /// Returns a runtime of `world`. The first World a runtime is made for
    /// becomes the one [`start`](crate::start) uses, unless
    /// [`set_world`](crate::set_world) set one.
    pub fn new(world: impl World) -> Self {
        Self::from_arc(Arc::new(world))
    }

    pub(crate) fn from_arc(world: Arc<dyn World>) -> Self {
        crate::client::set_default_world(world.clone(), false);
        Runtime {
            world,
            sent_timers: Mutex::default(),
        }
    }

    /// Executes a message with the workflows and steps `registry` lists,
    /// and answers a health check.
    pub async fn execute(
        &self,
        registry: &Registry,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> Result<QueueHandlerResult, Error> {
        if let QueuePayload::HealthCheck(check) = &message {
            return self
                .health_check(check)
                .await
                .map(|()| QueueHandlerResult::default())
                .map_err(|error| Error::new(error.message));
        }
        match self.deliver(registry, message, meta).await {
            DeliveryOutcome::Ack => Ok(QueueHandlerResult::default()),
            DeliveryOutcome::Redeliver { after } => Ok(QueueHandlerResult {
                timeout_seconds: Some(after.0 as f64 / 1000.0),
            }),
            DeliveryOutcome::Retry { message } => Err(Error::new(message)),
        }
    }
}

/// An [`Executor`] with the [`Runtime`] it executes on, as a World holds
/// them. Clones share both.
#[derive(Clone)]
pub struct BoundExecutor {
    executor: Arc<dyn Executor>,
    runtime: Arc<Runtime>,
}

impl BoundExecutor {
    /// Binds `executor` to `runtime`.
    pub fn new(executor: impl Executor, runtime: Runtime) -> Self {
        BoundExecutor {
            executor: Arc::new(executor),
            runtime: Arc::new(runtime),
        }
    }

    /// Executes a message.
    pub async fn execute(
        &self,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> Result<QueueHandlerResult, Error> {
        self.executor.execute(&self.runtime, message, meta).await
    }
}

impl Runtime {
    async fn deliver(
        &self,
        registry: &Registry,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> DeliveryOutcome {
        let run_id = message
            .invoke()
            .map(|message| message.run_id.clone())
            .unwrap_or_default();
        let mut entropy = vec![0u8; 32];
        getrandom::fill(&mut entropy).expect("the system has no randomness");
        let start = DeliveryStart {
            protocol_version: workflow_native_core::PROTOCOL_VERSION,
            message,
            meta,
            now: now(),
            entropy: Payload::from(entropy),
            deployment_id: self.world.deployment_id(),
            environment: self.world.environment(),
            capabilities: self.world.capabilities(),
            features: self.world.features(),
            registry: registry.protocol(),
            limits: crate::limits::with_env(&registry.limits),
        };
        let delivery = Arc::new(Mutex::new(Machine::start(start)));
        let (completed_tx, mut completed_rx) = mpsc::unbounded_channel();
        let mut held: VecDeque<StepCompletion> = VecDeque::new();
        // The delivery's workflow, held between its activations and
        // discarded with the delivery.
        let mut workflow: Option<executor::Workflow> = None;
        loop {
            let next = lock(&delivery).next();
            let inputs = match next {
                Next::Effects { effects } => {
                    let results =
                        join_all(effects.into_iter().map(|effect| async move {
                            (effect.id, self.call(effect.call).await)
                        }))
                        .await;
                    results
                        .into_iter()
                        .map(|(id, result)| HostInput::EffectCompleted { id, result })
                        .collect()
                }
                Next::Activate(activation) => {
                    let workflow = workflow
                        .get_or_insert_with(|| executor::Workflow::new(&self.world, &delivery));
                    let Some(result) = workflow.activate(registry, activation).await else {
                        return DeliveryOutcome::Retry {
                            message: "the workflow's thread ended".to_owned(),
                        };
                    };
                    vec![HostInput::Yield { result }]
                }
                Next::AwaitSteps { start, until } => {
                    for invocation in start {
                        self.spawn_step(registry, invocation, &delivery, completed_tx.clone());
                    }
                    if held.is_empty() {
                        let first = match until {
                            Some(until) => {
                                tokio::time::timeout(until_duration(until), completed_rx.recv())
                                    .await
                                    .ok()
                                    .flatten()
                            }
                            None => completed_rx.recv().await,
                        };
                        held.extend(first);
                    }
                    while let Ok(completion) = completed_rx.try_recv() {
                        held.push_back(completion);
                    }
                    if held.is_empty() {
                        vec![HostInput::Woke { log_grew: false }]
                    } else {
                        vec![HostInput::StepsCompleted {
                            completed: held.drain(..).collect(),
                        }]
                    }
                }
                Next::Wait { until } => {
                    tokio::time::sleep(until_duration(until)).await;
                    vec![HostInput::Woke { log_grew: false }]
                }
                Next::Done {
                    outcome,
                    notify_parent,
                    refusal,
                } => {
                    if let Some(notice) = notify_parent {
                        self.notify_parent(notice).await;
                    }
                    if let Some(refusal) = refusal {
                        tracing::error!(run_id = %run_id, "{refusal}");
                    }
                    return outcome;
                }
            };
            for input in inputs {
                let sent = lock(&delivery).send(HostMessage { now: now(), input });
                if let Err(error) = sent {
                    return DeliveryOutcome::Retry {
                        message: error.to_string(),
                    };
                }
            }
        }
    }

    fn spawn_step(
        &self,
        registry: &Registry,
        invocation: StepInvocation,
        delivery: &Arc<Mutex<Machine>>,
        completed: mpsc::UnboundedSender<StepCompletion>,
    ) {
        let step_id = invocation.step_id.clone();
        let Some(entry) = registry.step_entry(&invocation.step_name) else {
            // The core checks the registry first, so this only happens when
            // it changed under the delivery.
            let error =
                crate::Error::new(format!("step {:?} is not registered", invocation.step_name));
            let _ = completed.send(StepCompletion {
                step_id,
                outcome: StepOutcome::Failed {
                    error: executor::encoded(error.to_devalue()),
                    message: error.to_string(),
                    fatal: true,
                    retry_after: None,
                },
            });
            return;
        };
        let world = self.world.clone();
        let delivery = delivery.clone();
        tokio::spawn(async move {
            let outcome = step::run(entry, invocation, world, delivery).await;
            let _ = completed.send(StepCompletion { step_id, outcome });
        });
    }

    /// Makes a World call, skipping a near-due timer this process already
    /// sent, as the Workflow SDK's `sendNearDueTimerOnce` does: the queue
    /// would drop the repeat by its key anyway.
    async fn call(&self, call: WorldCall) -> Result<WorldResult, WorldError> {
        let key = match &call {
            WorldCall::Queue(input) if near_due_key(&input.opts.idempotency_key) => {
                Some(input.opts.idempotency_key.clone())
            }
            _ => None,
        };
        if let Some(key) = &key
            && !lock(&self.sent_timers).add(key)
        {
            return Ok(WorldResult::Queued(QueueResult::default()));
        }
        let result = crate::worlds::call(&*self.world, call).await;
        if let (Some(key), Err(_)) = (&key, &result) {
            lock(&self.sent_timers).remove(key);
        }
        result
    }

    /// Resumes the child-run completion hook of the run that started the
    /// run this delivery ended. A hook or run that is gone ends it, a
    /// conflict or retryable failure is tried again, and any other failure
    /// is logged: the delivery never fails for it.
    async fn notify_parent(&self, notice: ParentNotice) {
        const DELAYS: [u64; 4] = [250, 1000, 3000, 6000];
        let client = Client::from_arc(self.world.clone());
        let payload = executor::text(&notice.payload);
        let mut delays = DELAYS.iter();
        loop {
            let error = match client
                .resume_hook_text(&notice.token, payload.clone())
                .await
            {
                Ok(()) => return,
                Err(error) => error,
            };
            let gone =
                matches!(error.code, WorldErrorCode::NotFound) || error.sentinel == "run_expired";
            let retryable = matches!(
                error.code,
                WorldErrorCode::Conflict
                    | WorldErrorCode::Internal
                    | WorldErrorCode::DeadlineExceeded
                    | WorldErrorCode::ResourceExhausted
                    | WorldErrorCode::Cancelled
            );
            if gone {
                return;
            }
            let delay = delays.next().filter(|_| retryable);
            let Some(delay) = delay else {
                tracing::error!(
                    parent_run_id = %notice.parent_run_id,
                    error = %error.message,
                    "Failed to resume the parent workflow's child-run completion hook"
                );
                return;
            };
            tokio::time::sleep(Duration::from_millis(*delay)).await;
        }
    }
}

impl Runtime {
    /// Answers a health check as the Workflow SDK's
    /// `handleHealthCheckMessage` does: writes the result to the check's
    /// stream and closes it.
    async fn health_check(&self, check: &HealthCheckPayload) -> Result<(), WorldError> {
        let run_id = RunId(check.stream_run_id());
        let name = check.stream_name();
        let result = health_check_answer(check);
        let streams = self.world.streams();
        streams
            .write_multi(StreamsWriteMultiInput {
                run_id: run_id.clone(),
                name: name.clone(),
                chunks: vec![Payload::from(result.into_bytes())],
            })
            .await?;
        streams.close(StreamRef { run_id, name }).await
    }
}

/// A health check's answer: `{"healthy":true,"correlationId":…,
/// "specVersion":…,"timestamp":…}`.
fn health_check_answer(check: &HealthCheckPayload) -> String {
    let mut id = String::with_capacity(check.correlation_id.len() + 2);
    id.push('"');
    for char in check.correlation_id.chars() {
        match char {
            '"' => id.push_str("\\\""),
            '\\' => id.push_str("\\\\"),
            char if (char as u32) < 0x20 => id.push_str(&format!("\\u{:04x}", char as u32)),
            char => id.push(char),
        }
    }
    id.push('"');
    format!(
        "{{\"healthy\":true,\"correlationId\":{id},\"specVersion\":{},\"timestamp\":{}}}",
        workflow_native_core::protocol::SPEC_VERSION,
        now().0,
    )
}

/// Reports whether `key` is a timer's key by the second it was sent,
/// `wait:<id>:<resumeAtMs>:s<second>`.
fn near_due_key(key: &str) -> bool {
    let Some(rest) = key.strip_prefix("wait:") else {
        return false;
    };
    match rest.rfind(":s") {
        Some(index) => {
            let digits = &rest[index + 2..];
            !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
        }
        None => false,
    }
}

/// A set of the newest keys, as the SDK's `SENT_NEAR_DUE_TIMER_KEYS_LIMIT`
/// bounds it.
#[derive(Default)]
struct SentKeys {
    keys: HashSet<String>,
    order: VecDeque<String>,
}

impl SentKeys {
    const LIMIT: usize = 10_000;

    fn add(&mut self, key: &str) -> bool {
        if !self.keys.insert(key.to_owned()) {
            return false;
        }
        self.order.push_back(key.to_owned());
        while self.keys.len() > Self::LIMIT {
            if let Some(oldest) = self.order.pop_front() {
                self.keys.remove(&oldest);
            }
        }
        true
    }

    fn remove(&mut self, key: &str) {
        self.keys.remove(key);
    }
}

pub(crate) fn now() -> Timestamp {
    timestamp(SystemTime::now())
}

fn until_duration(until: Timestamp) -> Duration {
    Duration::from_millis(until.0.saturating_sub(now().0).max(0) as u64)
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn near_due_keys() {
        assert!(near_due_key("wait:wait_1:100:s5"));
        assert!(!near_due_key("wait:wait_1:100:200"));
        assert!(!near_due_key("wait:wait_1:100:s"));
        assert!(!near_due_key("hook-force-claim-x"));
    }
}
