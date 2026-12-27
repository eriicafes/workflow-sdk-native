//! The errors Worlds answer with.

use super::*;

/// Returns the error a call answered with a result of another call.
#[cfg(any(
    feature = "local",
    feature = "vercel",
    feature = "remote",
    feature = "postgres"
))]
pub(crate) fn unexpected(method: &str) -> WorldError {
    world_error(
        WorldErrorCode::Internal,
        format!("internal error: {method} answered another call's result"),
    )
}

/// Returns the error a World answers a call it does not serve with.
pub fn unsupported(method: &str) -> WorldError {
    WorldError {
        sentinel: "unsupported".into(),
        ..world_error(
            WorldErrorCode::Unimplemented,
            format!("{method} is not supported by this World"),
        )
    }
}

/// Returns the error of a hook token no hook holds, which the runtime tells
/// from other missing records by its sentinel.
#[cfg(any(feature = "local", feature = "postgres"))]
pub(crate) fn hook_token_not_found(token: &str) -> WorldError {
    WorldError {
        message: format!("Hook with token {token} not found"),
        ..workflow_sdk_rs_core::rules::errors::hook_not_found()
    }
}

/// Returns a World error of `code`.
pub fn world_error(code: WorldErrorCode, message: impl Into<String>) -> WorldError {
    WorldError {
        code,
        message: message.into(),
        sentinel: String::new(),
        conflicting_run_id: None,
        token: None,
        claimed_by_hook_id: None,
        retry_after: None,
        step_id: None,
        name: None,
        retry_at: None,
        lock_tick: None,
        lock_handoffs: Vec::new(),
        seq: None,
        seq_in_band: None,
        status: None,
    }
}
