//! Lifecycle statuses.

use crate::cbor::Decode;
use serde::{Deserialize, Serialize};

/// The lifecycle state of a run or step.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// Created but not started.
    Pending,
    /// A delivery has started it.
    Running,
    /// Finished with an output.
    Completed,
    /// Finished with an error.
    Failed,
    /// Cancelled.
    Cancelled,
}

impl Status {
    /// Reports whether the status is completed, failed or cancelled. A run or
    /// step in a terminal status accepts no further lifecycle events.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}

/// The state of a wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum WaitStatus {
    /// The wait is not yet due or not yet recorded as completed.
    Waiting,
    /// A wait_completed event recorded it.
    Completed,
}
