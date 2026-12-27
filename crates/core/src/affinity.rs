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
use crate::protocol::worker::{DeliveryStart, LogLevel, LogRecord};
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
    /// Fail the run, and log why.
    Fail(Box<(ErrorRecord, LogRecord)>),
}

/// Checks that the delivery runs on its run's deployment. `input` is the
/// message to queue again, which the guard addresses and delays.
pub(crate) fn guard(start: &DeliveryStart, run: &Run, mut input: QueueInput) -> Guard {
    if !start.capabilities().deployment_affinity || run.deployment_id == start.deployment_id {
        return Guard::Continue;
    }
    let retries = retry_count(start);
    if retries >= max_retries(start) {
        let message = if retries > 0 {
            "Workflow run kept arriving at a deployment it is not pinned to after re-routing; failing the run"
        } else {
            "Workflow run received by a deployment it is not pinned to; failing the run"
        };
        let record = log_context(LogRecord::new(LogLevel::Error, message), start, run);
        return Guard::Fail(Box::new((mismatch(start, run, retries, None), record)));
    }
    let delay = reroute_delay(retries);
    if let QueuePayload::Invoke(message) = &mut input.message {
        message.run_spec_version = run.spec_version;
        message.deployment_mismatch_retry_count = retries + 1;
    }
    input.opts.deployment_id = run.deployment_id.clone();
    input.opts.spec_version = Some(run.spec_version).filter(|v| *v > 0);
    input.opts.delay_seconds = Some(delay as f64);
    Guard::Reroute(Box::new(input))
}

/// The re-routes the delivery's message has had.
fn retry_count(start: &DeliveryStart) -> u32 {
    start
        .invoke()
        .map_or(0, |message| message.deployment_mismatch_retry_count)
}

fn max_retries(start: &DeliveryStart) -> u32 {
    start
        .limits
        .deployment_mismatch_max_retries
        .unwrap_or(DEFAULT_DEPLOYMENT_MISMATCH_MAX_RETRIES)
}

/// How long the re-route after `retries` of them waits, in seconds.
fn reroute_delay(retries: u32) -> i64 {
    2i64.saturating_pow(retries).min(MAX_REROUTE_DELAY_SECONDS)
}

/// Adds the fields every record of the SDK's deployment guard has.
fn log_context(record: LogRecord, start: &DeliveryStart, run: &Run) -> LogRecord {
    record
        .with("workflowRunId", run.run_id.0.clone())
        .with("pinnedDeploymentId", run.deployment_id.clone())
        .with("actualDeploymentId", start.deployment_id.clone())
        .with("retryCount", retry_count(start))
        .with("maxRetries", max_retries(start))
}

/// What the SDK logs once it queued a misrouted message again.
pub(crate) fn rerouted(start: &DeliveryStart, run: &Run) -> LogRecord {
    let retries = retry_count(start);
    let record = LogRecord::new(
        LogLevel::Warn,
        "Workflow run received by a deployment it is not pinned to; re-routing to its own deployment",
    );
    log_context(record, start, run)
        .with("attempt", retries + 1)
        .with("delaySeconds", reroute_delay(retries))
}

/// Decides what a failed re-route does: a deployment that is gone fails the
/// run, logging why, and anything else retries the delivery.
pub(crate) fn reroute_failed(
    start: &DeliveryStart,
    run: &Run,
    error: &WorldError,
) -> Option<(ErrorRecord, LogRecord)> {
    if error.sentinel != DEPLOYMENT_UNAVAILABLE {
        return None;
    }
    let cause = ErrorRecord::named("Error", error.message.clone());
    let record = LogRecord::new(
        LogLevel::Error,
        "Cannot re-route a misrouted workflow run to its own deployment; failing the run",
    );
    let record = log_context(record, start, run)
        .with("attempt", retry_count(start) + 1)
        .with("errorMessage", error.message.clone());
    Some((mismatch(start, run, 0, Some(cause)), record))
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
