//! The host: runs deliveries through the core.
//!
//! For each delivered message it starts the core's machine, makes the World
//! calls it asks for, runs workflow code when it activates the workflow,
//! runs step functions on tokio when it awaits steps, and settles the
//! message with the delivery's outcome.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use futures_util::future::join_all;
use tokio::sync::mpsc;
use workflow_native_core::delivery::Delivery;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::queue::{LockTickMessage, QueueMessage, QueueResult};
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_core::protocol::worker::{
    DeliveryOutcome, DeliveryStart, HostInput, HostMessage, Limits, Next, ParentNotice,
    StepCompletion, StepInvocation, StepOutcome,
};
use workflow_native_core::protocol::world::{WorldCall, WorldError, WorldErrorCode, WorldResult};

use crate::error::timestamp;
use crate::registry::{DuplicateName, Runners};
use crate::world::World;
use crate::{Client, executor, step};

/// Runs a World's deliveries: the workflows and steps linked into the
/// binary, or those [`Runners`] lists.
#[derive(Clone)]
pub struct Worker {
    runtime: Arc<Runtime>,
}

impl Worker {
    /// Returns a worker of every workflow and step linked into the binary,
    /// and makes its World the one [`start`](crate::start) uses when no
    /// other is set.
    ///
    /// # Panics
    ///
    /// When two workflows or two steps have one name, or in a build with
    /// the `client` feature, which compiles workflows without their code.
    pub fn new(world: impl World) -> Self {
        if cfg!(feature = "client") {
            panic!(
                "workflow::Worker needs workflow code, which a build with the `client` feature leaves out"
            );
        }
        Self::with_runners(world, Runners::linked()).unwrap_or_else(|error| panic!("{error}"))
    }

    /// Returns a worker of the workflows and steps `runners` lists.
    pub fn with_runners(world: impl World, runners: Runners) -> Result<Self, DuplicateName> {
        runners.check()?;
        let world: Arc<dyn World> = Arc::new(world);
        crate::client::set_default_world(world.clone(), false);
        Ok(Worker {
            runtime: Arc::new(Runtime {
                world,
                runners,
                limits: Mutex::new(Limits::default()),
                sent_timers: Mutex::default(),
            }),
        })
    }

    /// Sets the core's execution limits, such as how many steps an
    /// orchestrator runs inline. Clones of the worker share them, and
    /// deliveries that start afterwards use them.
    pub fn limits(self, limits: Limits) -> Self {
        *lock(&self.runtime.limits) = limits;
        self
    }

    /// Returns a client of the worker's World.
    pub fn client(&self) -> Client {
        Client::from_arc(self.runtime.world.clone())
    }

    /// Runs the messages the World's queue delivers to this process until
    /// it delivers no more, each in its own task.
    pub async fn run(&self) {
        while let Some(received) = self.runtime.world.receive().await {
            let runtime = self.runtime.clone();
            tokio::spawn(async move {
                let outcome = runtime.deliver(received.message, received.lock_tick).await;
                (received.settle)(outcome);
            });
        }
    }

    /// Runs one delivered message and returns what to do with it.
    pub async fn deliver(
        &self,
        message: QueueMessage,
        lock_tick: Option<LockTickMessage>,
    ) -> DeliveryOutcome {
        self.runtime.deliver(message, lock_tick).await
    }
}

pub(crate) struct Runtime {
    pub(crate) world: Arc<dyn World>,
    runners: Runners,
    limits: Mutex<Limits>,
    /// The near-due timers this process sent, by key.
    sent_timers: Mutex<SentKeys>,
}

impl Runtime {
    async fn deliver(
        &self,
        message: QueueMessage,
        lock_tick: Option<LockTickMessage>,
    ) -> DeliveryOutcome {
        let run_id = message.run_id.clone();
        let mut entropy = vec![0u8; 32];
        getrandom::fill(&mut entropy).expect("the system has no randomness");
        let start = DeliveryStart {
            protocol_version: workflow_native_core::PROTOCOL_VERSION,
            message,
            lock_tick,
            now: now(),
            entropy: Payload(entropy),
            deployment_id: self.world.deployment_id(),
            environment: self.world.environment(),
            capabilities: self.world.capabilities(),
            registry: self.runners.protocol(),
            limits: lock(&self.limits).clone(),
        };
        let delivery = Arc::new(Mutex::new(Delivery::start(start)));
        let (completed_tx, mut completed_rx) = mpsc::unbounded_channel();
        let mut held: VecDeque<StepCompletion> = VecDeque::new();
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
                    let result = executor::activate(&self.runners, &delivery, activation);
                    vec![HostInput::Yield { result }]
                }
                Next::AwaitSteps { start, until } => {
                    for invocation in start {
                        self.spawn_step(invocation, &delivery, completed_tx.clone());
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
        invocation: StepInvocation,
        delivery: &Arc<Mutex<Delivery>>,
        completed: mpsc::UnboundedSender<StepCompletion>,
    ) {
        let step_id = invocation.step_id.clone();
        let Some(entry) = self.runners.step_entry(&invocation.step_name) else {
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
            WorldCall::Queue(message) if near_due_key(&message.idempotency_key) => {
                Some(message.idempotency_key.clone())
            }
            _ => None,
        };
        if let Some(key) = &key
            && !lock(&self.sent_timers).add(key)
        {
            return Ok(WorldResult::Queued(QueueResult::default()));
        }
        let result = self.world.call(call).await;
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
