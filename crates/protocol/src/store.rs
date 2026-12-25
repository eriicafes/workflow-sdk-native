//! The Store contract: how a World whose writes the core decides serves
//! them.
//!
//! A Store World answers keyed reads and commits atomically, and nothing
//! else. The core's sessions decide every write on it: a delivery's own
//! writes ([`crate::worker::Action::Read`] and [`crate::worker::Action::Commit`]),
//! and a client's in a call session ([`CallStart`], [`CallNext`]). Each write
//! is one transaction: the first [`StoreRequest::Read`] of it opens one,
//! more reads follow in it, and its [`StoreRequest::Commit`] commits and
//! closes it. Every transaction ends with a commit, which may hold nothing.
//! `spec/world-rules.md` describes the records, the writes and the session.

use serde::{Deserialize, Serialize};

use crate::event::Event;
use crate::ids::RunId;
use crate::rules::{RulesCall, RulesLimits, RulesRead, RulesRecord, RulesWrite};
use crate::time::Timestamp;
use crate::world::{LockHandoff, WorldError, WorldResult};

/// How a Store World is configured.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StoreConfig {
    /// The World's tag, which partitions its lock keys and the runs it
    /// serves. `None` for an untagged World.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    /// The World's limits on what the rules decide.
    pub limits: RulesLimits,
    /// The Store checks a commit's [`StoreCondition`]s, so a delivery may
    /// decide a write from records it holds instead of reading them again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub conditions: bool,
}

/// What a session asks of a Store.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum StoreRequest {
    /// Records to read, in the transaction the first read of a write opens.
    /// The Store answers [`StoreAnswer::Records`], one record per read, in
    /// order.
    Read {
        /// The reads.
        reads: Vec<RulesRead>,
    },
    /// What to commit, atomically, closing the transaction. The Store
    /// answers [`StoreAnswer::Committed`], or [`StoreAnswer::Conflict`]
    /// when a record the transaction read, or a condition, changed.
    Commit {
        /// The commit.
        commit: StoreCommit,
    },
}

/// A Store's answer to a [`StoreRequest`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum StoreAnswer {
    /// The records a read asked for, one per read in order;
    /// [`RulesRecord::None`] for a record the Store doesn't hold.
    Records {
        /// The records.
        records: Vec<RulesRecord>,
    },
    /// The commit committed.
    Committed,
    /// The commit did not commit: a record the transaction read changed
    /// since, or a condition failed. The session decides the write again.
    Conflict,
    /// The Store failed; the transaction is rolled back.
    Failed {
        /// The failure.
        error: Box<WorldError>,
    },
}

/// One write's commit: the events to append, then the record writes in
/// order, while every record the transaction read and every condition is
/// unchanged.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct StoreCommit {
    /// The events to append, in order, each with its event ID.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<Event>,
    /// The record writes, applied in order after the events.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub writes: Vec<RulesWrite>,
    /// What must still hold of records the transaction did not read, which
    /// the session decided from as it last wrote them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<StoreCondition>,
    /// When the write ends a run: when `runs.expire` first has something to
    /// do for it, computed as its `nextAt` is. A Store that schedules each
    /// run's expiry, such as with a queue, schedules the first then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expire: Option<RunExpiry>,
    /// When the write ends a run whose release it left to `runs.reclaim`:
    /// the run. The session reclaims it once the commit committed; a Store
    /// that recovers a release a stopped process left, such as by queueing
    /// a delivery that reclaims the run, records it with the commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reclaim: Option<RunId>,
}

/// When `runs.expire` first has something to do for a run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunExpiry {
    /// The run.
    pub run_id: RunId,
    /// When.
    pub at: Timestamp,
}

/// A condition a commit holds on a record it did not read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum StoreCondition {
    /// The run's log is as the session last wrote it: its event count and
    /// in-band count are these. Every change to a run, its steps, waits,
    /// hooks and resumes appends to its log, so they all still hold.
    Run {
        /// The run.
        run_id: RunId,
        /// Its event count.
        event_count: u64,
        /// Its in-band count.
        seq_in_band: u64,
    },
}

/// The start of a call session: one client write decided on a Store, such
/// as a run's creation, a cancel, a hook resume, or a run's reclaim, data
/// deletion or expiry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct CallStart {
    /// The worker protocol version the host speaks; the core refuses
    /// another.
    pub protocol_version: u32,
    /// The call.
    pub call: RulesCall,
    /// The World's clock.
    pub now: Timestamp,
    /// The Store's configuration.
    pub store: StoreConfig,
}

/// What a call session needs next.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum CallNext {
    /// Records to read; see [`StoreRequest::Read`].
    Read {
        /// The reads.
        reads: Vec<RulesRead>,
    },
    /// What to commit; see [`StoreRequest::Commit`].
    Commit {
        /// The commit.
        commit: StoreCommit,
    },
    /// The call is answered.
    Done {
        /// The call's answer, with every payload it holds.
        #[serde(with = "crate::result")]
        #[cfg_attr(
            feature = "schema",
            schemars(with = "crate::result::Wire<WorldResult, WorldError>")
        )]
        result: Result<WorldResult, WorldError>,
        /// The waiting lock calls the call's releases handed slots to,
        /// which no result holds: those of `runs.reclaim` and
        /// `runs.expire`. The World wakes their runs.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        lock_handoffs: Vec<LockHandoff>,
    },
}

impl From<StoreRequest> for CallNext {
    fn from(request: StoreRequest) -> Self {
        match request {
            StoreRequest::Read { reads } => CallNext::Read { reads },
            StoreRequest::Commit { commit } => CallNext::Commit { commit },
        }
    }
}
