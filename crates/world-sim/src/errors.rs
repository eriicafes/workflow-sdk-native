//! The errors world-sim throws, as the World adapter reports them.

use workflow_native_protocol::ids::RunId;
use workflow_native_protocol::status::Status;
use workflow_native_protocol::time::Millis;
use workflow_native_protocol::world::{WorldError, WorldErrorCode};

/// `WorkflowRunNotFoundError`.
pub(crate) fn run_not_found(run_id: &RunId) -> WorldError {
    error(
        WorldErrorCode::NotFound,
        "run_not_found",
        Some("WorkflowRunNotFoundError"),
        format!("Workflow run \"{run_id}\" not found"),
    )
}

/// `EntityConflictError`.
pub(crate) fn entity_conflict(message: String) -> WorldError {
    error(
        WorldErrorCode::Conflict,
        "entity_conflict",
        Some("EntityConflictError"),
        message,
    )
}

/// `RunExpiredError`.
pub(crate) fn run_expired(message: String) -> WorldError {
    error(
        WorldErrorCode::Conflict,
        "run_expired",
        Some("RunExpiredError"),
        message,
    )
}

/// `HookNotFoundError`.
pub(crate) fn hook_not_found() -> WorldError {
    error(
        WorldErrorCode::NotFound,
        "hook_not_found",
        Some("HookNotFoundError"),
        "Hook not found".into(),
    )
}

/// `InBandSupersededError`.
pub(crate) fn in_band_superseded(run_id: &RunId, expected: u64, current: u64) -> WorldError {
    error(
        WorldErrorCode::Conflict,
        "in_band_superseded",
        Some("InBandSupersededError"),
        format!(
            "In-band write on run {run_id} expected seqInBand {expected}, but the run is at {current}. Another orchestrator wrote in-band events this one has not seen; stop writing and redeliver."
        ),
    )
}

/// `TooEarlyError`, whose `retryAfter` the SDK gives in whole seconds.
pub(crate) fn too_early(message: String, seconds: u64) -> WorldError {
    WorldError {
        retry_after: Some(Millis(seconds * 1000)),
        ..error(
            WorldErrorCode::TooEarly,
            "too_early",
            Some("TooEarlyError"),
            message,
        )
    }
}

/// A `WorkflowWorldError` without a status or code.
pub(crate) fn world_error(message: String) -> WorldError {
    error(
        WorldErrorCode::Internal,
        "",
        Some("WorkflowWorldError"),
        message,
    )
}

/// The refusal of a `wait_completed` an orchestrator did not write.
pub(crate) fn wait_completion_in_band_only() -> WorldError {
    error(
        WorldErrorCode::Conflict,
        "wait-completion-in-band-only",
        Some("WorkflowWorldError"),
        "On a single-orchestrator run, wait_completed is written only by the run's orchestrator. Wake the run instead; its orchestrator completes the wait.".into(),
    )
}

/// The refusal of an in-band write without `expectedSeqInBand`.
pub(crate) fn expected_seq_in_band_missing(run_id: &RunId) -> WorldError {
    error(
        WorldErrorCode::InvalidArgument,
        "",
        Some("WorkflowWorldError"),
        format!(
            "An in-band write to run {run_id} must carry a nonnegative integer expectedSeqInBand"
        ),
    )
}

/// A run_started of a running run, which the SDK answers with no event.
pub(crate) fn run_already_started(run_id: &RunId) -> WorldError {
    error(
        WorldErrorCode::Conflict,
        "run_already_started",
        Some("EntityConflictError"),
        format!("Run {run_id} has already started"),
    )
}

/// A plain `Error`.
pub(crate) fn internal(message: String) -> WorldError {
    error(WorldErrorCode::Internal, "", None, message)
}

/// A call the World has no method for.
pub(crate) fn unimplemented(method: &str) -> WorldError {
    error(
        WorldErrorCode::Unimplemented,
        "",
        None,
        format!("{method} is not implemented"),
    )
}

/// A status as the SDK's messages quote it.
pub(crate) fn status_name(status: Status) -> &'static str {
    match status {
        Status::Pending => "pending",
        Status::Running => "running",
        Status::Completed => "completed",
        Status::Failed => "failed",
        Status::Cancelled => "cancelled",
    }
}

fn error(code: WorldErrorCode, sentinel: &str, name: Option<&str>, message: String) -> WorldError {
    WorldError {
        code,
        message,
        sentinel: sentinel.into(),
        conflicting_run_id: None,
        retry_after: None,
        step_id: None,
        name: name.map(Into::into),
        retry_at: None,
        lock_tick: None,
        lock_handoffs: Vec::new(),
    }
}
