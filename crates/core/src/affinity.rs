//! Deployment affinity.
//!
//! A run executes only on the deployment it is pinned to, in Worlds that
//! declare `deploymentAffinity`. A delivery that reaches another deployment
//! queues its message again addressed to the run's own, up to
//! [`DEFAULT_DEPLOYMENT_MISMATCH_MAX_RETRIES`] times, and then fails the run
//! with `DEPLOYMENT_MISMATCH`, as the Workflow SDK's deployment guard does.

use crate::error::{Cause, ErrorRecord};
use crate::protocol::entities::Run;
use crate::protocol::queue::{QueueInput, QueuePayload};
use crate::protocol::worker::DeliveryStart;
use crate::protocol::world::WorldError;

/// Re-routes of a misrouted message before its run fails.
pub const DEFAULT_DEPLOYMENT_MISMATCH_MAX_RETRIES: u32 = 3;
/// The longest a re-route waits, in seconds.
const MAX_REROUTE_DELAY_SECONDS: i64 = 8;
/// The sentinel of a queue call whose deployment is gone.
pub(crate) const DEPLOYMENT_UNAVAILABLE: &str = "deployment_unavailable";
/// The run error code of a deployment mismatch.
pub(crate) const DEPLOYMENT_MISMATCH: &str = "DEPLOYMENT_MISMATCH";

/// What the guard decides for a delivery.
pub(crate) enum Guard {
    /// The delivery runs here.
    Continue,
    /// Queue the message again, addressed to the run's deployment.
    Reroute(Box<QueueInput>),
    /// Fail the run.
    Fail(ErrorRecord),
}

/// Checks that the delivery runs on its run's deployment. `input` is the
/// message to queue again, which the guard addresses and delays.
pub(crate) fn guard(start: &DeliveryStart, run: &Run, mut input: QueueInput) -> Guard {
    if !start.capabilities().deployment_affinity || run.deployment_id == start.deployment_id {
        return Guard::Continue;
    }
    let retries = start
        .invoke()
        .map_or(0, |message| message.deployment_mismatch_retry_count);
    let max_retries = start
        .limits
        .deployment_mismatch_max_retries
        .unwrap_or(DEFAULT_DEPLOYMENT_MISMATCH_MAX_RETRIES);
    if retries >= max_retries {
        return Guard::Fail(mismatch(start, run, retries, None));
    }
    let delay = 2i64.saturating_pow(retries).min(MAX_REROUTE_DELAY_SECONDS);
    if let QueuePayload::Invoke(message) = &mut input.message {
        message.run_spec_version = run.spec_version;
        message.deployment_mismatch_retry_count = retries + 1;
    }
    input.opts.deployment_id = run.deployment_id.clone();
    input.opts.spec_version = Some(run.spec_version).filter(|v| *v > 0);
    input.opts.delay_seconds = Some(delay as f64);
    Guard::Reroute(Box::new(input))
}

/// Decides what a failed re-route does: a deployment that is gone fails the
/// run, and anything else retries the delivery.
pub(crate) fn reroute_failed(
    start: &DeliveryStart,
    run: &Run,
    error: &WorldError,
) -> Option<ErrorRecord> {
    if error.sentinel != DEPLOYMENT_UNAVAILABLE {
        return None;
    }
    let cause = ErrorRecord::named("Error", error.message.clone());
    Some(mismatch(start, run, 0, Some(cause)))
}

/// The SDK's `WorkflowDeploymentMismatchError`.
fn mismatch(
    start: &DeliveryStart,
    run: &Run,
    attempts: u32,
    cause: Option<ErrorRecord>,
) -> ErrorRecord {
    let expected = &run.deployment_id;
    let recovery = if attempts > 0 {
        let times = if attempts == 1 { "time" } else { "times" };
        format!(
            " The runtime re-routed the message to \"{expected}\" {attempts} {times} and it kept arriving elsewhere, so the run was stopped to protect against code-skew errors."
        )
    } else {
        " The run was stopped to protect against code-skew errors.".to_owned()
    };
    let mut error = ErrorRecord::runtime(
        "WorkflowDeploymentMismatchError",
        format!(
            "Workflow run \"{}\" is pinned to deployment \"{expected}\", but was received by deployment \"{}\".{recovery} Verify that the run's deployment is still available and that queue callbacks are routed to it.",
            run.run_id.0, start.deployment_id
        ),
        "deployment-mismatch",
    );
    if let Some(cause) = cause {
        error.cause = Some(Box::new(Cause::Record(cause)));
    }
    error
}

/// The spec version of a run-level event written by a deployment that may
/// not be the run's own: the run's, up to the newest the core knows.
pub(crate) fn run_write_spec_version(run: &Run) -> u32 {
    if run.spec_version == 0 {
        SPEC_VERSION_WHEN_UNKNOWN
    } else {
        run.spec_version.min(SPEC_VERSION_MAX_SUPPORTED)
    }
}

/// The spec version the SDK assumes of a run that names none.
const SPEC_VERSION_WHEN_UNKNOWN: u32 = 8;
/// The newest spec version the SDK writes.
const SPEC_VERSION_MAX_SUPPORTED: u32 = 11;
