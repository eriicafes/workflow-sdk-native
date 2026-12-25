//! Lifecycle hooks: handlers of runs finishing, as the Workflow SDK's
//! `registerLifecycleHooks` registers them.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};

use futures_util::FutureExt;
use workflow_native_core::protocol::event::{Event, EventKind};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::queue::queue_workflow_name;
use workflow_native_core::protocol::world::{RunsGetInput, WorldResult};

use crate::client::{Client, Run, RunOutcome};
use crate::devalue::Value;
use crate::worlds::{BoxFuture, World};
use crate::{Error, executor, step};

/// Describes a run that completed, for
/// [`WorkflowLifecycleHooks::on_run_completed`].
#[derive(Clone)]
pub struct RunCompletedHookParams {
    /// The run's workflow, such as `workflow//app::flows//order`.
    pub workflow_name: String,
    /// The run. Its methods read the World only when called, so
    /// `run.return_value()` reads its return value.
    pub run: Run<Value>,
}

/// Describes a run that failed, for [`WorkflowLifecycleHooks::on_run_failed`].
#[derive(Clone)]
pub struct RunFailedHookParams {
    /// The run's workflow.
    pub workflow_name: String,
    /// The run. Its methods read the World only when called.
    pub run: Run<Value>,
    /// The error the run failed with, as [`Run::return_value`] returns it, or
    /// an error saying it could not be read.
    pub error: Error,
    /// What the run's failure is classified as, such as `USER_ERROR` or
    /// `REPLAY_DIVERGENCE`, as the run's `run_failed` records it.
    pub error_code: String,
}

type Handler<P> = Arc<dyn Fn(P) -> BoxFuture<'static, ()> + Send + Sync>;

/// Handlers of runs finishing, registered with [`register_lifecycle_hooks`].
/// Either may be left unset.
#[derive(Clone, Default)]
pub struct WorkflowLifecycleHooks {
    on_run_completed: Option<Handler<RunCompletedHookParams>>,
    on_run_failed: Option<Handler<RunFailedHookParams>>,
}

impl WorkflowLifecycleHooks {
    /// Returns hooks with no handlers.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the handler called when a run completes.
    pub fn on_run_completed<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(RunCompletedHookParams) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.on_run_completed = Some(Arc::new(move |params| Box::pin(handler(params))));
        self
    }

    /// Sets the handler called when a run fails, after any retries.
    pub fn on_run_failed<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(RunFailedHookParams) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.on_run_failed = Some(Arc::new(move |params| Box::pin(handler(params))));
        self
    }
}

/// Lifecycle hooks [`register_lifecycle_hooks`] registered; unregister
/// them with [`unregister`](Self::unregister). Dropping it keeps them.
#[must_use = "dropping the registration keeps the hooks registered; call unregister to remove them"]
pub struct LifecycleRegistration {
    id: u64,
}

impl LifecycleRegistration {
    /// Unregisters the hooks.
    pub fn unregister(self) {
        lock(&REGISTRY).hooks.retain(|(id, _)| *id != self.id);
    }
}

#[derive(Default)]
struct Registry {
    next: u64,
    hooks: Vec<(u64, WorkflowLifecycleHooks)>,
}

static REGISTRY: Mutex<Registry> = Mutex::new(Registry {
    next: 0,
    hooks: Vec::new(),
});

/// Registers hooks for every run that finishes in this process, as the
/// Workflow SDK's `registerLifecycleHooks` does. Register them at startup,
/// before the process executes deliveries; registering in workflow or step
/// code fails.
///
/// A hook is called only by the process whose delivery recorded the run's
/// end, once per `run_completed` or `run_failed` it wrote: a run cancelled
/// or ended elsewhere calls none, and a redelivery or replay of a run that
/// has ended writes no end and calls none. Hooks run after the delivery, on
/// a task of their own, one after the other in registration order, and
/// cannot change the run's outcome. A hook that panics is logged, and the
/// next one runs. They are not retried, so the run's events remain its
/// record. Registering the same hooks twice calls them twice.
///
/// ```no_run
/// let registration = workflow::register_lifecycle_hooks(
///     workflow::WorkflowLifecycleHooks::new().on_run_failed(|params| async move {
///         eprintln!("{} failed: {}", params.run.run_id(), params.error);
///     }),
/// )
/// .unwrap();
/// // Later, to stop reporting:
/// registration.unregister();
/// ```
pub fn register_lifecycle_hooks(
    hooks: WorkflowLifecycleHooks,
) -> Result<LifecycleRegistration, Error> {
    if executor::in_workflow() || step::get_step_metadata().is_some() {
        return Err(Error::new(
            "register_lifecycle_hooks must be called at host startup, not in workflow or step code",
        ));
    }
    let mut registry = lock(&REGISTRY);
    registry.next += 1;
    let id = registry.next;
    registry.hooks.push((id, hooks));
    Ok(LifecycleRegistration { id })
}

/// A `run_completed` or `run_failed` a delivery wrote.
#[derive(Debug)]
pub(crate) struct RunEnd {
    run_id: RunId,
    /// The run's workflow, when the World's answer named it.
    workflow_name: Option<String>,
    /// The run_failed's error code, or `None` for a run that completed.
    failed: Option<String>,
}

/// Appends to `ends` the run ends a delivery's `events.create` or
/// `events.createBatch` wrote, as `result` reports them. A write that
/// converged on an end the log already held wrote none.
pub(crate) fn observe(ends: &mut Vec<RunEnd>, result: &WorldResult) {
    let mut add = |event: &Event, allocated: Option<u64>, name: Option<&str>| {
        if allocated == Some(0) {
            return;
        }
        let failed = match &event.kind {
            EventKind::RunCompleted(_) => None,
            EventKind::RunFailed(data) => Some(data.error_code.clone()),
            _ => return,
        };
        ends.push(RunEnd {
            run_id: event.run_id.clone(),
            workflow_name: name.map(str::to_owned),
            failed,
        });
    };
    match result {
        WorldResult::Event(result) => {
            if let Some(event) = &result.event {
                add(
                    event,
                    result.allocated,
                    result.run.as_ref().map(|run| run.workflow_name.as_str()),
                );
            }
        }
        WorldResult::EventBatch(batch) => {
            for result in batch.results.iter().flatten() {
                if let Some(event) = &result.event {
                    add(
                        event,
                        result.allocated,
                        result.run.as_ref().map(|run| run.workflow_name.as_str()),
                    );
                }
            }
        }
        _ => {}
    }
}

/// Calls the registered hooks of each run end on a task of its own, naming
/// each run's workflow from the queue the delivery came from, the World's
/// answer, or the run.
pub(crate) fn dispatch(world: &Arc<dyn World>, queue_name: &str, ends: Vec<RunEnd>) {
    if ends.is_empty() {
        return;
    }
    let hooks: Vec<WorkflowLifecycleHooks> = lock(&REGISTRY)
        .hooks
        .iter()
        .map(|(_, hooks)| hooks.clone())
        .collect();
    if hooks.is_empty() {
        return;
    }
    let world = world.clone();
    let queued = queue_workflow_name(queue_name).map(str::to_owned);
    tokio::spawn(async move {
        for end in ends {
            report(&world, queued.as_deref(), &hooks, end).await;
        }
    });
}

async fn report(
    world: &Arc<dyn World>,
    queued: Option<&str>,
    hooks: &[WorkflowLifecycleHooks],
    end: RunEnd,
) {
    let wanted = hooks.iter().any(|hooks| match end.failed {
        None => hooks.on_run_completed.is_some(),
        Some(_) => hooks.on_run_failed.is_some(),
    });
    if !wanted {
        return;
    }
    let workflow_name = match queued.map(str::to_owned).or(end.workflow_name.clone()) {
        Some(name) => name,
        None => {
            let input = RunsGetInput {
                run_id: end.run_id.clone(),
            };
            match world.runs().get(input).await {
                Ok(run) => run.workflow_name,
                Err(error) => {
                    tracing::error!(
                        run_id = %end.run_id,
                        error = %error.message,
                        "workflow: read the run to report its end"
                    );
                    return;
                }
            }
        }
    };
    let run = Client::from_arc(world.clone()).get_run::<Value>(end.run_id.0.clone());
    match end.failed {
        None => {
            let params = RunCompletedHookParams { workflow_name, run };
            for handler in hooks
                .iter()
                .filter_map(|hooks| hooks.on_run_completed.as_ref())
            {
                call(&end.run_id, "onRunCompleted", || handler(params.clone())).await;
            }
        }
        Some(error_code) => {
            let error = match run.outcome().await {
                Ok(RunOutcome::Failed(error)) => error,
                Ok(RunOutcome::Completed(_)) => Error::new("the run's error could not be read"),
                Err(error) => Error::new(format!("the run's error could not be read: {error}")),
            };
            let params = RunFailedHookParams {
                workflow_name,
                run,
                error,
                error_code,
            };
            for handler in hooks
                .iter()
                .filter_map(|hooks| hooks.on_run_failed.as_ref())
            {
                call(&end.run_id, "onRunFailed", || handler(params.clone())).await;
            }
        }
    }
}

/// Runs a hook, logging a panic.
async fn call(run_id: &RunId, event: &str, hook: impl FnOnce() -> BoxFuture<'static, ()>) {
    let ran = match std::panic::catch_unwind(AssertUnwindSafe(hook)) {
        Ok(hook) => AssertUnwindSafe(hook).catch_unwind().await,
        Err(panic) => Err(panic),
    };
    if let Err(panic) = ran {
        tracing::error!(
            run_id = %run_id,
            panic = %executor::panic_message(panic.as_ref()),
            "workflow: lifecycle hook {event} panicked"
        );
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
