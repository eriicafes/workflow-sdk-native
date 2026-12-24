//! Run cancellation, and what a run's end owes besides its terminal event:
//! the completion hook of the parent that started it, and the runs its
//! released lock slots were handed to.

use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use workflow_native_core::protocol::entities;
use workflow_native_core::protocol::event::{EventKind, JsonValue, NewEvent, RunCancelledData};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_native_core::protocol::worker::ParentNotice;
use workflow_native_core::protocol::world::{
    EventsCreateInput, EventsCreateOptions, LockHandoff, RunsGetInput, WorldError, WorldErrorCode,
};
use workflow_native_core::protocol::{SPEC_VERSION, SPEC_VERSION_LEGACY, SPEC_VERSION_LOCKS};

use crate::children::COMPLETION_TOKEN_PREFIX;
use crate::client::{Client, queue_prefix};
use crate::worlds::World;

/// The execution context key naming the run a child's end notifies.
const COMPLETION_PARENT_RUN_ID: &str = "completionParentRunId";

/// The sentinel of a cancellation that fenced a `start({ hook })`
/// candidate that never created its run.
const CANDIDATE_CANCELLED: &str = "START_HOOK_CANDIDATE_CANCELLED";

/// Cancels a run as the Workflow SDK's `cancelRun` does: writes its
/// `run_cancelled` out of band, with `reason` when there is one, then wakes
/// the run's orchestrator, wakes the runs the World handed the run's lock
/// slots to, and resumes the completion hook of the run that started it.
///
/// A run that can't be found is cancelled all the same on a World with
/// start hooks, which fences a candidate that never created its run; on
/// another World, and when the World finds no candidate either, it fails
/// as not found.
pub(crate) async fn cancel_run(
    world: &Arc<dyn World>,
    run_id: &RunId,
    reason: Option<String>,
) -> Result<(), WorldError> {
    let get = RunsGetInput {
        run_id: run_id.clone(),
    };
    let run = match world.runs().get(get).await {
        Ok(run) => Some(run),
        Err(error)
            if error.code == WorldErrorCode::NotFound
                && world
                    .capabilities()
                    .atomic_start_hook
                    .is_some_and(|hook| hook.active) =>
        {
            None
        }
        Err(error) => return Err(error),
    };
    let spec_version = match &run {
        Some(run) if run.spec_version > 0 => run.spec_version,
        Some(_) => SPEC_VERSION_LEGACY,
        None => SPEC_VERSION,
    };
    let event = NewEvent {
        kind: EventKind::RunCancelled(
            reason
                .filter(|reason| !reason.is_empty())
                .map(|cancel_reason| RunCancelledData { cancel_reason }),
        ),
        correlation_id: String::new(),
        occurred_at: None,
        consumed_through: None,
        spec_version,
    };
    let create = EventsCreateInput {
        run_id: run_id.clone(),
        event,
        options: EventsCreateOptions::default(),
    };
    let written = match world.events().create(create).await {
        Ok(written) => written,
        Err(error) if error.sentinel == CANDIDATE_CANCELLED => return Ok(()),
        Err(error) => return Err(error),
    };
    let Some(run) = run else {
        return Ok(());
    };
    wake_run(world, &run).await;
    wake_lock_handoffs(world, Some(run_id), &written.lock_handoffs).await;
    notify_parent(world, &run, "cancelled").await;
    Ok(())
}

/// Resumes the completion hook of the run that started `run`, after the
/// write of its end, with `{ runId, status }`, as the Workflow SDK's
/// `notifyParentOfRunCompletion` does. A run no workflow started notifies
/// nothing. It never fails: see [`resume_parent`].
pub(crate) async fn notify_parent(world: &Arc<dyn World>, run: &entities::Run, status: &str) {
    let Some(parent) = run
        .execution_context
        .get(COMPLETION_PARENT_RUN_ID)
        .and_then(|parent| match parent {
            JsonValue::String(parent) if !parent.is_empty() => Some(parent.clone()),
            _ => None,
        })
    else {
        return;
    };
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Completion<'a> {
        run_id: &'a str,
        status: &'a str,
    }
    let payload = crate::devalue::to_string(&Completion {
        run_id: &run.run_id.0,
        status,
    })
    .expect("a completion encodes");
    let notice = ParentNotice {
        token: format!("{COMPLETION_TOKEN_PREFIX}{parent}"),
        parent_run_id: RunId(parent),
        payload: crate::executor::encoded(payload),
    };
    resume_parent(world, notice).await;
}

/// Resumes a parent's child-run completion hook with a notice. A hook or
/// run that is gone ends it, a conflict or retryable failure is tried again
/// after 250 ms, 1 s, 3 s and 6 s, and any other failure is logged: it
/// never fails, since the parent reads its children again at its next
/// safety check.
pub(crate) async fn resume_parent(world: &Arc<dyn World>, notice: ParentNotice) {
    const DELAYS: [u64; 4] = [250, 1000, 3000, 6000];
    let client = Client::from_arc(world.clone());
    let payload = crate::executor::text(&notice.payload);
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
        if gone {
            return;
        }
        let delay = delays.next().filter(|_| retryable(&error));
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

/// Queues the orchestrator of a run of spec version 9 or later after a
/// write it did not make, as the Workflow SDK's
/// `wakeRunAfterOutOfBandWrite` does, so a live or later delivery reads it.
/// The wake has no idempotency key, and a failure to queue it is logged:
/// the run's next delivery reads the write either way.
pub(crate) async fn wake_run(world: &Arc<dyn World>, run: &entities::Run) {
    if run.spec_version < SPEC_VERSION {
        return;
    }
    let mut opts = QueueOptions {
        spec_version: Some(run.spec_version),
        ..QueueOptions::default()
    };
    if world.capabilities().deployment_affinity {
        opts.deployment_id = run.deployment_id.clone();
    }
    let wake = QueueInput {
        queue_name: workflow_queue_name(&queue_prefix(), &run.workflow_name),
        message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
            run_id: run.run_id.clone(),
            run_spec_version: run.spec_version,
            ..WorkflowInvokePayload::default()
        })),
        opts,
    };
    if let Err(error) = world.queue(wake).await {
        tracing::warn!(
            run_id = %run.run_id,
            error = %error.message,
            "Failed to wake the run after an out-of-band write"
        );
    }
}

/// Queues the orchestrators of the runs a lock write handed slots to, as
/// the Workflow SDK's `publishLockHandoffWakes` does: one wake per run,
/// leaving out `writer`, which claims its own slots, and a run whose
/// workflow the World did not name, which claims its slot at its backstop.
/// A wake that can't be queued is logged: the waiter's backstop finds the
/// slot, which the World keeps for it.
pub(crate) async fn wake_lock_handoffs(
    world: &Arc<dyn World>,
    writer: Option<&RunId>,
    handoffs: &[LockHandoff],
) {
    let mut woken: Vec<&RunId> = Vec::new();
    for handoff in handoffs {
        if writer == Some(&handoff.run_id) || woken.contains(&&handoff.run_id) {
            continue;
        }
        woken.push(&handoff.run_id);
        let Some(workflow_name) = &handoff.workflow_name else {
            tracing::warn!(
                run_id = %handoff.run_id,
                "Handed a lock slot to a run whose workflow name is unknown; it claims it at its backstop"
            );
            continue;
        };
        let wake = QueueInput {
            queue_name: workflow_queue_name(&queue_prefix(), workflow_name),
            message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                run_id: handoff.run_id.clone(),
                run_spec_version: SPEC_VERSION_LOCKS,
                ..WorkflowInvokePayload::default()
            })),
            opts: QueueOptions {
                deployment_id: handoff.deployment_id.clone().unwrap_or_default(),
                spec_version: Some(SPEC_VERSION_LOCKS),
                ..QueueOptions::default()
            },
        };
        if let Err(error) = world.queue(wake).await {
            tracing::warn!(
                run_id = %handoff.run_id,
                error = %error.message,
                "Failed to wake a run handed a lock slot; it claims it at its backstop"
            );
        }
    }
}

/// Reports whether a World call that failed with `error` may succeed when
/// tried again.
fn retryable(error: &WorldError) -> bool {
    matches!(
        error.code,
        WorldErrorCode::Conflict
            | WorldErrorCode::Internal
            | WorldErrorCode::DeadlineExceeded
            | WorldErrorCode::ResourceExhausted
            | WorldErrorCode::Cancelled
    )
}
