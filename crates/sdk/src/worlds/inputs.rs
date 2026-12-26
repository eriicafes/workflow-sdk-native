//! The arguments and results of the World's optional members:
//! `runs.getMany`, `runs.waitForTerminalStatus`, `runs.cancelMany` and
//! `events.subscribe`.

use std::time::Duration;

use futures_util::stream::BoxStream;
use serde::{Deserialize, Serialize};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::status::Status;

use super::*;

/// The arguments of `runs.getMany`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunsGetManyInput {
    /// The runs, in the order their results are returned.
    pub run_ids: Vec<RunId>,
    /// Whether the runs' payloads are read.
    pub resolve_data: ResolveData,
}

/// The arguments of `runs.waitForTerminalStatus`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RunsWaitForTerminalStatusInput {
    /// The run.
    pub run_id: RunId,
    /// The longest the call waits. It returns as soon as the run is
    /// completed, failed or cancelled, and with the run as it then is once
    /// the timeout passes, or earlier when the World can't wait that long.
    pub timeout: Duration,
    /// Whether the run's payloads are read.
    pub resolve_data: ResolveData,
}

/// The most runs one `runs.cancelMany` cancels, as the Workflow SDK's
/// `BULK_CANCEL_MAX_RUN_IDS` bounds it.
pub const BULK_CANCEL_MAX_RUN_IDS: usize = 500;

/// The arguments of `runs.cancelMany`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BulkCancelWorkflowRunsRequest {
    /// The runs, from 1 to [`BULK_CANCEL_MAX_RUN_IDS`] distinct IDs.
    pub run_ids: Vec<RunId>,
    /// The reason recorded on each `run_cancelled`, at most 512 characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_reason: Option<String>,
}

/// The answer of `runs.cancelMany`: an outcome per run, in the order asked,
/// and their counts.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BulkCancelWorkflowRunsResult {
    /// The count of each outcome.
    pub summary: CancelManySummary,
    /// The outcome of each run.
    pub results: Vec<BulkCancelWorkflowRunResult>,
}

/// The counts of `runs.cancelMany`'s outcomes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CancelManySummary {
    /// The runs asked for.
    pub requested: u32,
    /// Runs this call cancelled.
    pub cancelled: u32,
    /// Runs that were already cancelled.
    pub already_cancelled: u32,
    /// Runs that had completed or failed.
    pub not_cancellable: u32,
    /// IDs of no run.
    pub not_found: u32,
    /// Runs whose cancellation failed.
    pub failed: u32,
}

impl CancelManySummary {
    /// Counts the outcomes of `results`.
    pub fn of(results: &[BulkCancelWorkflowRunResult]) -> Self {
        let mut summary = Self {
            requested: results.len() as u32,
            ..Self::default()
        };
        for result in results {
            let count = match result.outcome {
                CancelOutcome::Cancelled => &mut summary.cancelled,
                CancelOutcome::AlreadyCancelled => &mut summary.already_cancelled,
                CancelOutcome::NotCancellable => &mut summary.not_cancellable,
                CancelOutcome::NotFound => &mut summary.not_found,
                CancelOutcome::Failed => &mut summary.failed,
            };
            *count += 1;
        }
        summary
    }
}

/// The outcome of cancelling one run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BulkCancelWorkflowRunResult {
    /// The run.
    pub run_id: RunId,
    /// What happened.
    pub outcome: CancelOutcome,
    /// The status of a run that could not be cancelled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<Status>,
    /// The error code of a failed cancellation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// Reports whether retrying a failed cancellation may succeed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retryable: Option<bool>,
}

impl BulkCancelWorkflowRunResult {
    /// A result with no details.
    pub fn new(run_id: RunId, outcome: CancelOutcome) -> Self {
        Self {
            run_id,
            outcome,
            status: None,
            code: None,
            retryable: None,
        }
    }
}

/// The outcome of cancelling one run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CancelOutcome {
    /// This call cancelled the run.
    Cancelled,
    /// The run was already cancelled.
    AlreadyCancelled,
    /// The run had completed or failed; its status says which.
    NotCancellable,
    /// No run has the ID.
    NotFound,
    /// The cancellation failed; its code says why.
    Failed,
}

/// The arguments of `events.subscribe`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EventsSubscribeInput {
    /// The run.
    pub run_id: RunId,
    /// The slot the subscriber holds: the number of the run's events it
    /// has read. The feed starts with the event after it.
    pub after_slot: u64,
}

/// A live feed of a run's events, in log order, each event once and none
/// skipped while it is healthy, with their data. The World ends it, after
/// an error item when a transport failed it, whenever it stops delivering;
/// dropping it unsubscribes. Best effort: the reader still reads the log,
/// and takes a fed event only when it is the next slot it expects.
pub type EventFeed = BoxStream<'static, Result<Event, WorldError>>;
