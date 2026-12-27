//! The in-band writes an orchestrator delivery sends again after the World
//! failed them without an answer, as the Workflow SDK's `InBandWriter` does.
//!
//! A write whose outcome is unknown is sent again as it was, with the fence
//! and count it carried, from 250 ms after the failure, doubling up to 4 s,
//! or after the wait the World asks for when that is longer. It is given up
//! on 60 s after its first failure, or once the next attempt would start
//! within the inline margin of the platform's deadline. The delivery decides
//! nothing more until the writes behind it are answered.

use crate::protocol::time::Timestamp;
use crate::protocol::worker::ActionId;
use crate::protocol::world::{WorldCall, WorldError, WorldErrorCode};

/// How long a write is sent again for after its first failure.
const WINDOW: i64 = 60_000;
/// The delay before a write is sent again, doubling up to the most.
const BASE_DELAY: i64 = 250;
const MAX_DELAY: i64 = 4_000;

/// A write that waits to be sent again.
pub(crate) struct Resend {
    /// The timer it waits on.
    pub(crate) timer: ActionId,
    pub(crate) call: WorldCall,
    /// Whether the delivery runs ahead of it.
    pub(crate) background: bool,
    pub(crate) attempt: Attempt,
    /// The error of its last attempt, returned once it may not go out again.
    pub(crate) error: WorldError,
}

/// The attempts of a write the World failed.
#[derive(Clone, Copy)]
pub(crate) struct Attempt {
    /// How many of them failed.
    pub(crate) failed: u32,
    pub(crate) first_failure: Timestamp,
}

/// What the delivery counts of the World's failures, as the SDK's
/// `WorldErrorStats`.
#[derive(Default)]
pub(crate) struct WorldErrors {
    pub(crate) errors: u32,
    pub(crate) resends: u32,
    pub(crate) recovered: u32,
    pub(crate) drains: u32,
    pub(crate) drain_ms: i64,
    /// A failure the delivery has not drained its writes since.
    pub(crate) seen: bool,
    /// When the drain in progress began.
    pub(crate) draining: Option<Timestamp>,
}

impl WorldErrors {
    /// The attributes of the delivery's span.
    pub(crate) fn attributes(&self) -> [(&'static str, i64); 5] {
        [
            ("workflow.world_errors", self.errors.into()),
            ("workflow.world_errors.write_resends", self.resends.into()),
            (
                "workflow.world_errors.writes_recovered",
                self.recovered.into(),
            ),
            ("workflow.world_errors.drains", self.drains.into()),
            ("workflow.world_errors.drain_ms", self.drain_ms),
        ]
    }
}

/// Reports whether the World sends `call` in the run's own sequence.
pub(crate) fn in_band(call: &WorldCall) -> bool {
    match call {
        WorldCall::EventsCreate(input) => input.options.in_band,
        WorldCall::EventsCreateBatch(input) => input.in_band,
        _ => false,
    }
}

/// Reports whether `error` is the World's ordinary answer to a write, such
/// as a conflict, rather than a failure.
pub(crate) fn answers(error: &WorldError) -> bool {
    matches!(
        error.code,
        WorldErrorCode::Conflict | WorldErrorCode::TooEarly
    ) && error.sentinel != "in_band_superseded"
}

/// Reports whether `error` is the World's answer that it committed nothing
/// for a write, as the SDK's `isDefiniteRefusal`.
pub(crate) fn refuses(error: &WorldError) -> bool {
    (400..500).contains(&crate::rules::errors::status(error))
}

/// How long after `now` the write that failed with `error` goes out again,
/// or `None` when it may not.
pub(crate) fn delay(
    now: Timestamp,
    error: &WorldError,
    attempt: Attempt,
    deadline: Option<i64>,
) -> Option<i64> {
    // A throttle is an answer, and an error that is no `WorkflowWorldError`
    // is a bug the SDK's `isRetryableWorldError` doesn't retry.
    let unanswered = crate::orchestrator::retryable(error)
        && error.code != WorldErrorCode::ResourceExhausted
        && error.sentinel != "throttled"
        && error.name.as_deref() == Some("WorkflowWorldError");
    if !unanswered {
        return None;
    }
    let backoff = (BASE_DELAY << (attempt.failed - 1).min(8)).min(MAX_DELAY);
    let asked = error.retry_after.map_or(0, |after| after.0 as i64);
    let delay = backoff.max(asked);
    may_send(now.0 + delay, attempt, deadline).then_some(delay)
}

/// Reports whether a write that failed may go out again at `at`.
pub(crate) fn may_send(at: i64, attempt: Attempt, deadline: Option<i64>) -> bool {
    at <= attempt.first_failure.0 + WINDOW && deadline.is_none_or(|deadline| at < deadline)
}
