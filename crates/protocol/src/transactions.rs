//! The Store contract: how a World whose writes the core decides serves
//! them.
//!
//! A Store World answers keyed reads and commits atomically, and nothing
//! else. The core's sessions decide every write on it: a delivery's own
//! writes ([`crate::worker::Action::Read`] and [`crate::worker::Action::Commit`]),
//! and a client's in a call session ([`CallStart`], [`CallNext`]). Each write
//! is one transaction: the first [`TransactionRequest::Read`] of it opens one,
//! more reads follow in it, and its [`TransactionRequest::Commit`] commits and
//! closes it. Every transaction ends with a commit, which may hold nothing.
//! `spec/world-rules.md` describes the records, the writes and the session.

use crate::cbor::Decode;
use crate::tagged::tagged;
use serde::{Deserialize, Serialize};

use crate::event::Event;
use crate::ids::RunId;
use crate::rules::{Lookup, Match, RulesCall, TransactionsLimits, Write};
use crate::time::Timestamp;
use crate::world::{LockHandoff, WorldError, WorldResult};

/// How a Store World serves transactions.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct TransactionsOptions {
    /// The World's tag, which partitions its lock keys and the runs it
    /// serves. `None` for an untagged World.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    /// The World's limits on what the rules decide.
    pub limits: TransactionsLimits,
}

/// What a session asks of a Store.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum TransactionRequest {
    /// Records to read, in the transaction the first read of a write opens.
    /// The Store answers [`TransactionAnswer::Matches`], one match per
    /// lookup, in order, or [`TransactionAnswer::Conflict`] when another
    /// transaction kept it from reading them.
    Read {
        /// The lookups.
        lookups: Vec<Lookup>,
    },
    /// What to commit, atomically, closing the transaction. The Store
    /// answers [`TransactionAnswer::Committed`], or
    /// [`TransactionAnswer::Conflict`] when a record the transaction read
    /// changed.
    Commit {
        /// The changes.
        changes: Changes,
    },
}

tagged! {
"TransactionAnswer":
/// A Store's answer to a [`TransactionRequest`].
#[derive(Clone, Debug, PartialEq)]
pub enum TransactionAnswer {
    /// The records a read asked for, one match per lookup in order;
    /// [`Match::None`] for a record the Store doesn't hold.
    Matches {
        /// The matches.
        matches: Vec<Match>,
    },
    /// The commit committed.
    Committed,
    /// The transaction is rolled back: a record it read changed before its
    /// commit, or another transaction kept it from reading or committing,
    /// such as by a deadlock. The session decides the write again from fresh
    /// reads, in a new transaction.
    Conflict,
    /// The Store failed; the transaction is rolled back.
    Failed {
        /// The failure.
        error: Box<WorldError>,
    },
}
}

/// What one write commits: the events to append, then the record writes in
/// order, while every record the transaction read is unchanged.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct Changes {
    /// The events to append, in order, each with its event ID.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub events: Vec<Event>,
    /// The record writes, applied in order after the events.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub writes: Vec<Write>,
    /// When the write ends a run: when `runs.expire` first has something to
    /// do for it, computed as its `nextAt` is. A Store that schedules each
    /// run's expiry, such as with a queue, schedules the first then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expiry: Option<RunExpiry>,
    /// When the write ends a run whose release it left to `runs.reclaim`:
    /// the run. The session reclaims it once the commit committed; a Store
    /// that recovers a release a stopped process left, such as by queueing
    /// a delivery that reclaims the run, records it with the commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_pending: Option<RunId>,
}

/// When `runs.expire` first has something to do for a run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RunExpiry {
    /// The run.
    pub run_id: RunId,
    /// When.
    pub expires_at: Timestamp,
}

/// The start of a call session: one client write decided on a Store, such
/// as a run's creation, a cancel, a hook resume, or a run's reclaim, data
/// deletion or expiry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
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
    /// How the World serves transactions.
    pub transactions: TransactionsOptions,
}

/// What a call session needs next.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum CallNext {
    /// Records to read; see [`TransactionRequest::Read`].
    Read {
        /// The lookups.
        lookups: Vec<Lookup>,
    },
    /// What to commit; see [`TransactionRequest::Commit`].
    Commit {
        /// The changes.
        changes: Changes,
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

impl From<TransactionRequest> for CallNext {
    fn from(request: TransactionRequest) -> Self {
        match request {
            TransactionRequest::Read { lookups } => CallNext::Read { lookups },
            TransactionRequest::Commit { changes } => CallNext::Commit { changes },
        }
    }
}
