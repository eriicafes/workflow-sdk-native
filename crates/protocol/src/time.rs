//! Timestamps.

use serde::{Deserialize, Serialize};

/// A point in time in Unix milliseconds, the resolution the Workflow SDK
/// records. On the native wire it is an integer; World adapters convert it to
/// the representation their backend stores.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Timestamp(pub i64);

impl Timestamp {
    /// Returns the timestamp `millis` milliseconds after this one.
    pub fn add_millis(self, millis: i64) -> Self {
        Self(self.0.saturating_add(millis))
    }
}

/// A span of time in milliseconds.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Millis(pub u64);
