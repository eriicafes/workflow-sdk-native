//! The replay executor: runs workflow code for an activation.
//!
//! Every activation replays the workflow from its start. The executor makes
//! a fresh future of the workflow function, applies the activation's jobs
//! one at a time, and after each one polls the workflow until it makes no
//! more progress, so concurrent awaits resolve in the order the log
//! recorded. Workflow code reaches the replay through a thread-local set
//! only while the executor polls it: each durable operation sends its
//! command to the core at the moment workflow code calls it, and awaits the
//! job that settles it.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use workflow_native_core::delivery::Delivery;
use workflow_native_core::protocol::ids::{HookId, RunId, StepId, WaitId};
use workflow_native_core::protocol::payload::EncodedValue;
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_core::protocol::worker::{
    Activation, Command, CommandReply, Job, RunInfo, WorkflowYield,
};

use crate::Error;
use crate::registry::Runners;

/// Runs workflow code for an activation and returns where it stopped.
pub(crate) fn activate(
    runners: &Runners,
    delivery: &Arc<Mutex<Delivery>>,
    activation: Activation,
) -> WorkflowYield {
    let replay = Rc::new(Replay::new(delivery.clone(), activation.run));
    let _current = Current::enter(replay.clone());
    let woken = Arc::new(Flag(AtomicBool::new(false)));
    let waker = Waker::from(woken.clone());
    let mut root = None;
    for job in activation.jobs {
        if let Job::StartWorkflow { at, input } = job {
            replay.now.set(at);
            let Some(entry) = runners.workflow_entry(&replay.run.workflow_name) else {
                let error = Error::new(format!(
                    "workflow {:?} is not registered",
                    replay.run.workflow_name
                ));
                return WorkflowYield::Failed {
                    error: encoded(error.to_devalue()),
                };
            };
            let input = String::from_utf8_lossy(&input.0).into_owned();
            root = Some((entry.run)(input));
            woken.0.store(true, Ordering::SeqCst);
        } else {
            replay.apply(job);
        }
        let Some(future) = root.as_mut() else {
            continue;
        };
        while woken.0.swap(false, Ordering::SeqCst) {
            let mut cx = Context::from_waker(&waker);
            let polled =
                std::panic::catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(&mut cx)));
            if replay.stopped.get() {
                return WorkflowYield::Stopped;
            }
            if let Some(error) = replay.failure.borrow_mut().take() {
                return WorkflowYield::Failed { error };
            }
            match polled {
                Ok(Poll::Ready(Ok(output))) => {
                    return WorkflowYield::Completed {
                        output: encoded(output),
                    };
                }
                Ok(Poll::Ready(Err(error))) => {
                    return WorkflowYield::Failed {
                        error: encoded(error),
                    };
                }
                Ok(Poll::Pending) => {}
                Err(panic) => {
                    let error = Error::new(panic_message(panic.as_ref()));
                    return WorkflowYield::Failed {
                        error: encoded(error.to_devalue()),
                    };
                }
            }
        }
    }
    WorkflowYield::Blocked
}

/// The replay workflow code runs in.
pub(crate) struct Replay {
    delivery: Arc<Mutex<Delivery>>,
    pub(crate) run: RunInfo,
    /// The replay clock: the `at` of the last job applied.
    pub(crate) now: Cell<Timestamp>,
    /// Set when a divergence stopped the replay.
    stopped: Cell<bool>,
    /// The error that fails the run, set where workflow code cannot return
    /// one.
    failure: RefCell<Option<EncodedValue>>,
    steps: RefCell<HashMap<StepId, Result<EncodedValue, EncodedValue>>>,
    waits: RefCell<HashMap<WaitId, ()>>,
    hooks: RefCell<HashMap<HookId, HookState>>,
    attributes: RefCell<HashMap<String, ()>>,
    wakers: RefCell<HashMap<Key, Waker>>,
}

/// What a hook has received.
#[derive(Default)]
pub(crate) struct HookState {
    pub(crate) created: bool,
    pub(crate) conflict: Option<RunId>,
    pub(crate) claimed: bool,
    pub(crate) payloads: VecDeque<EncodedValue>,
}

/// What a future of workflow code waits on.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    Step(StepId),
    Wait(WaitId),
    Hook(HookId),
    Attributes(String),
}

impl Replay {
    fn new(delivery: Arc<Mutex<Delivery>>, run: RunInfo) -> Self {
        Replay {
            delivery,
            now: Cell::new(run.started_at),
            run,
            stopped: Cell::new(false),
            failure: RefCell::new(None),
            steps: RefCell::default(),
            waits: RefCell::default(),
            hooks: RefCell::default(),
            attributes: RefCell::default(),
            wakers: RefCell::default(),
        }
    }

    /// Sends a command. A divergence stops the replay, and a rejection fails
    /// the run with `FatalError(message)`, as the SDK throws it where the
    /// workflow made the call; both answer `None`.
    pub(crate) fn command(&self, command: Command) -> Option<CommandReply> {
        if self.stopped.get() || self.failure.borrow().is_some() {
            return None;
        }
        let reply = self
            .delivery
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .command(command);
        match reply {
            Ok(CommandReply::Diverged { .. }) => {
                self.stopped.set(true);
                None
            }
            Ok(CommandReply::Rejected { message }) => {
                self.fail(crate::fatal(Error::new(message)).to_devalue());
                None
            }
            Ok(reply) => Some(reply),
            Err(error) => {
                self.fail(Error::new(error.to_string()).to_devalue());
                None
            }
        }
    }

    /// Fails the run with an error, as devalue text.
    pub(crate) fn fail(&self, error: String) {
        self.failure.borrow_mut().get_or_insert(encoded(error));
    }

    /// Returns a step's result once its job arrived, registering the waker
    /// otherwise.
    pub(crate) fn step_result(
        &self,
        step: &StepId,
        cx: &Context<'_>,
    ) -> Option<Result<EncodedValue, EncodedValue>> {
        let result = self.steps.borrow_mut().remove(step);
        if result.is_none() {
            self.register(Key::Step(step.clone()), cx);
        }
        result
    }

    /// Reports whether a wait fired, registering the waker otherwise.
    pub(crate) fn wait_fired(&self, wait: &WaitId, cx: &Context<'_>) -> bool {
        let fired = self.waits.borrow().contains_key(wait);
        if !fired {
            self.register(Key::Wait(wait.clone()), cx);
        }
        fired
    }

    /// Reports whether an attribute write is recorded, registering the waker
    /// otherwise.
    pub(crate) fn attributes_set(&self, id: &str, cx: &Context<'_>) -> bool {
        let set = self.attributes.borrow().contains_key(id);
        if !set {
            self.register(Key::Attributes(id.to_owned()), cx);
        }
        set
    }

    /// Reads a hook's state; `poll` returns `None` to wait for the hook's
    /// next job.
    pub(crate) fn poll_hook<T>(
        &self,
        hook: &HookId,
        cx: &Context<'_>,
        poll: impl FnOnce(&mut HookState) -> Option<T>,
    ) -> Option<T> {
        let mut hooks = self.hooks.borrow_mut();
        let result = poll(hooks.entry(hook.clone()).or_default());
        if result.is_none() {
            self.register(Key::Hook(hook.clone()), cx);
        }
        result
    }

    fn register(&self, key: Key, cx: &Context<'_>) {
        self.wakers.borrow_mut().insert(key, cx.waker().clone());
    }

    fn apply(&self, job: Job) {
        let key = match job {
            Job::StartWorkflow { .. } => return,
            Job::ResolveStep {
                at,
                step_id,
                result,
            } => {
                self.now.set(at);
                self.steps.borrow_mut().insert(step_id.clone(), result);
                Key::Step(step_id)
            }
            Job::FireWait { at, wait_id } => {
                self.now.set(at);
                self.waits.borrow_mut().insert(wait_id.clone(), ());
                Key::Wait(wait_id)
            }
            Job::HookCreated { at, hook_id } => {
                self.now.set(at);
                self.hook(&hook_id, |hook| hook.created = true);
                Key::Hook(hook_id)
            }
            Job::HookReceived {
                at,
                hook_id,
                payload,
            } => {
                self.now.set(at);
                self.hook(&hook_id, |hook| hook.payloads.push_back(payload));
                Key::Hook(hook_id)
            }
            Job::HookConflict {
                at,
                hook_id,
                conflicting_run_id,
            } => {
                self.now.set(at);
                self.hook(&hook_id, |hook| hook.conflict = Some(conflicting_run_id));
                Key::Hook(hook_id)
            }
            Job::HookClaimed { at, hook_id, .. } => {
                self.now.set(at);
                self.hook(&hook_id, |hook| hook.claimed = true);
                Key::Hook(hook_id)
            }
            Job::AttributesSet { attributes_id } => {
                self.attributes
                    .borrow_mut()
                    .insert(attributes_id.clone(), ());
                Key::Attributes(attributes_id)
            }
            // The SDK has no rate limit or lock calls yet, and workflow
            // code never sees a cancellation: the World refuses the
            // cancelled run's writes.
            Job::RateAcquired { at, .. }
            | Job::RateFailed { at, .. }
            | Job::LockAcquired { at, .. }
            | Job::LockFailed { at, .. }
            | Job::LockReleased { at, .. }
            | Job::Cancel { at, .. } => {
                self.now.set(at);
                return;
            }
        };
        if let Some(waker) = self.wakers.borrow_mut().remove(&key) {
            waker.wake();
        }
    }

    fn hook(&self, hook: &HookId, change: impl FnOnce(&mut HookState)) {
        change(self.hooks.borrow_mut().entry(hook.clone()).or_default());
    }
}

thread_local! {
    static CURRENT: RefCell<Option<Rc<Replay>>> = const { RefCell::new(None) };
}

/// Calls `f` with the replay the current thread runs workflow code in, or
/// returns `None` outside workflow code.
pub(crate) fn with_replay<R>(f: impl FnOnce(&Replay) -> R) -> Option<R> {
    let replay = CURRENT.with(|current| current.borrow().clone())?;
    Some(f(&replay))
}

/// Reports whether the current thread runs workflow code.
pub(crate) fn in_workflow() -> bool {
    CURRENT.with(|current| current.borrow().is_some())
}

/// Sets the current replay until dropped.
struct Current(Option<Rc<Replay>>);

impl Current {
    fn enter(replay: Rc<Replay>) -> Self {
        Current(CURRENT.with(|current| current.borrow_mut().replace(replay)))
    }
}

impl Drop for Current {
    fn drop(&mut self) {
        let previous = self.0.take();
        CURRENT.with(|current| *current.borrow_mut() = previous);
    }
}

/// A future that never resolves: workflow code that waits on it stops
/// where the replay stopped or failed.
pub(crate) struct Halted;

impl Future for Halted {
    type Output = std::convert::Infallible;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Pending
    }
}

/// The root waker: it marks the workflow for another poll.
struct Flag(AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

pub(crate) fn encoded(text: String) -> EncodedValue {
    EncodedValue(text.into_bytes())
}

pub(crate) fn text(value: &EncodedValue) -> String {
    String::from_utf8_lossy(&value.0).into_owned()
}

pub(crate) fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        format!("panicked: {message}")
    } else if let Some(message) = panic.downcast_ref::<String>() {
        format!("panicked: {message}")
    } else {
        "panicked".to_owned()
    }
}
