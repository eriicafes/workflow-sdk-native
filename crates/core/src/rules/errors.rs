//! The errors a World answers with, as `@workflow/world-local` throws them
//! and `@eriicafes/workflow-native`'s World adapter reports them: the SDK's error
//! classes by sentinel, and a `WorkflowWorldError` by its status and code.

use super::{SPEC_VERSION_MAX_SUPPORTED, SPEC_VERSION_MIN_SUPPORTED};
use crate::protocol::ids::{HookId, RunId};
use crate::protocol::status::Status;
use crate::protocol::time::{Millis, Timestamp};
use crate::protocol::world::{LockHandoff, WorldError, WorldErrorCode};

/// `WorkflowRunNotFoundError`.
pub fn run_not_found(run_id: &str) -> WorldError {
    error(
        WorldErrorCode::NotFound,
        "run_not_found",
        Some("WorkflowRunNotFoundError"),
        format!("Workflow run \"{run_id}\" not found"),
    )
}

/// `EntityConflictError`.
pub fn entity_conflict(message: String) -> WorldError {
    error(
        WorldErrorCode::Conflict,
        "entity_conflict",
        Some("EntityConflictError"),
        message,
    )
}

/// `RunExpiredError`.
pub fn run_expired(message: String) -> WorldError {
    WorldError {
        status: Some(410),
        ..error(
            WorldErrorCode::Conflict,
            "run_expired",
            Some("RunExpiredError"),
            message,
        )
    }
}

/// `HookNotFoundError`, whose message, as the SDK's, names no hook: the
/// caller knows the hook or token it asked for.
pub fn hook_not_found() -> WorldError {
    error(
        WorldErrorCode::NotFound,
        "hook_not_found",
        Some("HookNotFoundError"),
        "Hook not found".into(),
    )
}

/// `HookConflictError`.
pub fn hook_conflict(token: &str, conflicting_run_id: &str) -> WorldError {
    WorldError {
        conflicting_run_id: Some(RunId(conflicting_run_id.into())),
        token: Some(token.into()),
        ..error(
            WorldErrorCode::Conflict,
            "hook_conflict",
            Some("HookConflictError"),
            format!(
                "Hook token \"{token}\" is already in use by another workflow (run \"{conflicting_run_id}\")"
            ),
        )
    }
}

/// `HookForceClaimedError`: the hook's token went to the hook `hook_id` of
/// another run.
pub fn hook_force_claimed(token: &str, run_id: &str, hook_id: &str) -> WorldError {
    WorldError {
        conflicting_run_id: Some(RunId(run_id.into())),
        token: Some(token.into()),
        claimed_by_hook_id: Some(Box::new(HookId(hook_id.into()))),
        ..error(
            WorldErrorCode::Conflict,
            "hook_force_claimed",
            Some("HookForceClaimedError"),
            format!(
                "Hook token \"{token}\" was force-claimed by another workflow (run \"{run_id}\")"
            ),
        )
    }
}

/// `InBandSupersededError`.
pub fn in_band_superseded(run_id: &str, expected: u64, current: u64) -> WorldError {
    WorldError {
        status: Some(412),
        ..error(
            WorldErrorCode::Conflict,
            "in_band_superseded",
            Some("InBandSupersededError"),
            format!(
                "In-band write on run {run_id} expected seqInBand {expected}, but the run is at {current}. Another orchestrator wrote in-band events this one has not seen; stop writing and redeliver."
            ),
        )
    }
}

/// `RunNotSupportedError`.
pub fn run_not_supported(run_spec_version: u32) -> WorldError {
    error(
        WorldErrorCode::Internal,
        "",
        Some("RunNotSupportedError"),
        format!(
            "Run requires spec version {run_spec_version}, but world supports versions {SPEC_VERSION_MIN_SUPPORTED} to {SPEC_VERSION_MAX_SUPPORTED}"
        ),
    )
}

/// `TooEarlyError`, whose `retryAfter` the SDK gives in whole seconds.
pub fn too_early(message: String, seconds: u64) -> WorldError {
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

/// `TooEarlyError` of a lock call that still waits: when to ask again, and
/// the slots the write handed to others.
pub fn lock_too_early(
    message: String,
    seconds: u64,
    retry_at: Timestamp,
    lock_handoffs: Vec<LockHandoff>,
) -> WorldError {
    WorldError {
        retry_at: Some(retry_at),
        lock_handoffs,
        ..too_early(message, seconds)
    }
}

/// A `WorkflowWorldError` with an HTTP status and, optionally, a code.
pub fn world_error(status: u16, code: &str, message: String) -> WorldError {
    let code_of_status = match status {
        400 | 422 => WorldErrorCode::InvalidArgument,
        404 => WorldErrorCode::NotFound,
        409 | 410 | 412 => WorldErrorCode::Conflict,
        425 => WorldErrorCode::TooEarly,
        429 => WorldErrorCode::ResourceExhausted,
        _ => WorldErrorCode::Internal,
    };
    WorldError {
        status: (status != 0).then_some(status),
        ..error(code_of_status, code, Some("WorkflowWorldError"), message)
    }
}

/// The HTTP status of a World's error, by its class.
pub fn status(error: &WorldError) -> u16 {
    if let Some(status) = error.status {
        return status;
    }
    match error.code {
        _ if error.sentinel == "in_band_superseded" => 412,
        _ if error.sentinel == "run_expired" => 410,
        WorldErrorCode::InvalidArgument => 400,
        WorldErrorCode::NotFound => 404,
        WorldErrorCode::Conflict => 409,
        WorldErrorCode::TooEarly => 425,
        WorldErrorCode::ResourceExhausted => 429,
        WorldErrorCode::Unimplemented => 501,
        WorldErrorCode::DeadlineExceeded => 504,
        WorldErrorCode::Cancelled | WorldErrorCode::Internal => 500,
    }
}

/// An `AttributeValidationError`: a run's attributes that break the limits.
pub fn attribute_invalid(message: String) -> WorldError {
    error(
        WorldErrorCode::Internal,
        "",
        Some("AttributeValidationError"),
        message,
    )
}

/// A `WorkflowWorldError` without a status or code.
pub fn plain_world_error(message: String) -> WorldError {
    world_error(0, "", message)
}

/// A start Hook request the World will never admit.
pub fn start_hook_rejected(message: String) -> WorldError {
    world_error(400, "START_HOOK_ADMISSION_REJECTED", message)
}

/// A run_started of a running run, which the SDK answers with no event.
pub fn run_already_started(run_id: &str) -> WorldError {
    error(
        WorldErrorCode::Conflict,
        "run_already_started",
        Some("EntityConflictError"),
        format!("Workflow run \"{run_id}\" has already started"),
    )
}

/// An ID world-local refuses to store under.
pub fn unsafe_entity_id(kind: &str, value: &str) -> WorldError {
    error(
        WorldErrorCode::InvalidArgument,
        "",
        Some("UnsafeEntityIdError"),
        format!(
            "Unsafe {kind} \"{}\": must not be empty, contain \".\", \"/\", \"\\\", or null bytes",
            truncate_for_error(value)
        ),
    )
}

/// The first 48 UTF-16 units of `value`, and an ellipsis when it is longer,
/// as world-local's `truncateForError`.
fn truncate_for_error(value: &str) -> String {
    const MAX: usize = 48;
    if value.encode_utf16().count() <= MAX {
        return value.to_owned();
    }
    let mut units = 0;
    let mut kept = String::new();
    for c in value.chars() {
        units += c.len_utf16();
        if units > MAX {
            break;
        }
        kept.push(c);
    }
    kept.push('…');
    kept
}

/// `assertSafeEntityId`: refuses an ID a World cannot store under.
pub fn check_id(kind: &str, value: &str) -> Result<(), WorldError> {
    if value.is_empty() || value.contains(['.', '/', '\\', '\0']) {
        return Err(unsafe_entity_id(kind, value));
    }
    Ok(())
}

/// A plain `Error`.
pub fn internal(message: String) -> WorldError {
    error(WorldErrorCode::Internal, "", None, message)
}

/// A call the World has no method for.
pub fn unimplemented(method: &str) -> WorldError {
    error(
        WorldErrorCode::Unimplemented,
        "",
        None,
        format!("{method} is not implemented"),
    )
}

/// A status as the SDK's messages quote it.
pub fn status_name(status: Status) -> &'static str {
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
        token: None,
        claimed_by_hook_id: None,
        retry_after: None,
        step_id: None,
        name: name.map(Into::into),
        retry_at: None,
        lock_tick: None,
        lock_handoffs: Vec::new(),
        seq: None,
        seq_in_band: None,
        status: None,
    }
}
