//! What step code reads about its step.
//!
//! A step function is a regular function: called outside a workflow it runs
//! its body, and these functions report no step. Called by an executor for
//! one of its step's attempts, they describe the attempt.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::SystemTime;

use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::worker::{
    Command, CommandReply, StepCommand, StepInvocation, StepOutcome,
};
use workflow_sdk_rs_core::session::Session as Delivery;

use crate::Error;
use crate::api::system_time;
use crate::executor::{encoded, panic_message, text};
use crate::registry::{StepEntry, StepReturn};
use crate::worlds::World;

/// What step code reads about its attempt, as the Workflow SDK's
/// `getStepMetadata()` returns it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepMetadata {
    /// The step's ID.
    pub step_id: String,
    /// The step's registered name.
    pub step_name: String,
    /// This attempt, from 1.
    pub attempt: u32,
    /// The most attempts the step gets.
    pub max_attempts: u32,
    /// When the step's first attempt started.
    pub step_started_at: SystemTime,
    /// The step's run.
    pub run_id: String,
    /// The run's workflow.
    pub workflow_name: String,
    /// The first run of the run's lineage.
    pub root_run_id: String,
}

/// Returns the running step's metadata, as the Workflow SDK's
/// `getStepMetadata()` does, or `None` outside a step.
pub fn get_step_metadata() -> Option<StepMetadata> {
    STEP.try_with(|step| {
        let invocation = &step.invocation;
        StepMetadata {
            step_id: invocation.step_id.0.clone(),
            step_name: invocation.step_name.clone(),
            attempt: invocation.attempt,
            max_attempts: invocation.max_attempts,
            step_started_at: system_time(invocation.started_at.0),
            run_id: invocation.run.run_id.0.clone(),
            workflow_name: invocation.run.workflow_name.clone(),
            root_run_id: invocation.run.root_run_id.0.clone(),
        }
    })
    .ok()
}

/// The step a task runs an attempt of.
pub(crate) struct StepScope {
    pub(crate) invocation: StepInvocation,
    pub(crate) world: Arc<dyn World>,
    pub(crate) delivery: Arc<Mutex<Delivery>>,
    /// The stream writers the attempt opened, closed when it returns.
    pub(crate) writers: Mutex<Vec<crate::writer::StreamWriter>>,
    /// The writes the attempt's aborts make, finished before its outcome.
    pub(crate) pending: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    /// The readers of the streams its abort signals follow, stopped when it
    /// returns.
    pub(crate) readers: Mutex<Vec<tokio::task::AbortHandle>>,
    /// Set once the attempt aborts a signal or resumes a hook of its run.
    pub(crate) wrote_to_run: AtomicBool,
}

tokio::task_local! {
    pub(crate) static STEP: Arc<StepScope>;
}

/// Returns the running step's scope.
pub(crate) fn scope() -> Option<Arc<StepScope>> {
    STEP.try_with(Arc::clone).ok()
}

/// Returns the World of the running step.
pub(crate) fn world() -> Option<Arc<dyn World>> {
    STEP.try_with(|step| step.world.clone()).ok()
}

/// Records that the running step resumes a hook of `run`, when it is the
/// step's own run.
pub(crate) fn resumes_hook_of(run: &RunId) {
    let _ = STEP.try_with(|step| {
        if step.invocation.run.run_id == *run {
            step.wrote_to_run.store(true, Ordering::Relaxed);
        }
    });
}

/// How an attempt of a step went.
pub(crate) struct Attempt {
    pub(crate) outcome: StepOutcome,
    /// When its code started, which the core ends a hook resume's time to
    /// resume at.
    pub(crate) code_started: Timestamp,
    /// Whether it aborted a signal or resumed a hook of its own run.
    pub(crate) wrote_to_run: bool,
}

/// Runs an attempt of a step and returns how it went. A panic fails the attempt, which is retried as any error is.
pub(crate) async fn run(
    entry: &'static StepEntry,
    invocation: StepInvocation,
    world: Arc<dyn World>,
    delivery: Arc<Mutex<Delivery>>,
) -> Attempt {
    let input = text(&invocation.input);
    let scope = Arc::new(StepScope {
        invocation,
        world,
        delivery,
        writers: Mutex::default(),
        pending: Mutex::default(),
        readers: Mutex::default(),
        wrote_to_run: AtomicBool::new(false),
    });
    let code_started = crate::runtime::now();
    let code = STEP.scope(scope.clone(), CatchUnwind((entry.run)(input)));
    let mut returned = crate::telemetry::step_code(code, |returned| match returned {
        Ok(StepReturn::Ok(_)) => None,
        Ok(StepReturn::Err(error)) => Some(error.to_string()),
        Err(panic) => Some(panic.clone()),
    })
    .await
    .unwrap_or_else(|panic| StepReturn::Err(Error::new(panic)));
    for reader in std::mem::take(&mut *lock(&scope.readers)) {
        reader.abort();
    }
    // The aborts the attempt made are recorded before its outcome, so the
    // workflow sees them first.
    let pending = std::mem::take(&mut *lock(&scope.pending));
    let wrote_to_run = !pending.is_empty() || scope.wrote_to_run.load(Ordering::Relaxed);
    for pending in pending {
        let _ = pending.await;
    }
    // A completed step's chunks are stored before its result is recorded.
    let writers = std::mem::take(
        &mut *scope
            .writers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
    );
    if let Err(error) = crate::writer::drain(writers).await
        && matches!(returned, StepReturn::Ok(_))
    {
        returned = StepReturn::Err(error);
    }
    let outcome = match returned {
        StepReturn::Ok(output) => StepOutcome::Completed {
            output: encoded(output),
        },
        // A step that returns an `AbortError` fails for good: the core
        // records it as the Workflow SDK's `promoteAbortErrorToFatal` does.
        StepReturn::Err(error) => StepOutcome::Failed {
            error: encoded(error.to_devalue()),
            message: error.message().to_owned(),
            fatal: error.is_fatal(),
            retry_after_ms: error.retry_after().map(|delay| {
                workflow_sdk_rs_core::protocol::time::Millis(delay.as_millis() as u64)
            }),
            aborted: error.name() == "AbortError",
        },
    };
    Attempt {
        outcome,
        code_started,
        wrote_to_run,
    }
}

/// Sends a step's attribute write and makes the World call it answers with.
/// Outside a step it returns a `NotInWorkflowOrStepContextError`.
pub(crate) async fn set_attributes(command: Command) -> Result<(), Error> {
    let (step, delivery, world) = STEP
        .try_with(|step| {
            (
                step.invocation.step_id.clone(),
                step.delivery.clone(),
                step.world.clone(),
            )
        })
        .map_err(|_| {
            Error::wrong_context(
                "workflow::set_attributes",
                crate::error::CallContext::WorkflowOrStep,
            )
        })?;
    let reply = delivery
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .step_command(StepCommand {
            step_id: step,
            command,
        })
        .map_err(|error| Error::new(error.to_string()))?;
    match reply {
        CommandReply::Call { call } => crate::worlds::call(&*world, *call)
            .await
            .map(|_| ())
            .map_err(crate::client::world_failure),
        CommandReply::Rejected {
            message,
            name,
            code,
            fields,
        } => Err(crate::rejection::error(message, name, &code, &fields)),
        CommandReply::Ok => Ok(()),
        _ => Err(Error::new(
            "internal error: the core answered an attribute write with another reply",
        )),
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Catches a panic of the future it polls.
struct CatchUnwind<F>(F);

impl<F: Future + Unpin> Future for CatchUnwind<F> {
    type Output = Result<F::Output, String>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let future = &mut self.0;
        match std::panic::catch_unwind(AssertUnwindSafe(|| Pin::new(future).poll(cx))) {
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(panic) => Poll::Ready(Err(panic_message(panic.as_ref()))),
        }
    }
}
