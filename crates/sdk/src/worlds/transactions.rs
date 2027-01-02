//! Worlds whose writes the SDK decides.
//!
//! A World that implements [`Transactions`] answers keyed reads and commits
//! changes atomically, and nothing else. The core decides every write on it:
//! a delivery's own `events.create`, `events.createBatch` and `locks.tick`
//! ([`Host::transactions`](workflow_sdk_rs_core::protocol::worker::Host::transactions)),
//! and a client's, which [`worldkit`](super::worldkit) decides. Each write
//! is one transaction: the SDK begins it, reads the records it needs, then
//! commits or rolls it back.

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use workflow_sdk_rs_core::protocol::rules::{Lookup, Match};
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::transactions::{
    Changes, TransactionAnswer, TransactionRequest, TransactionsOptions,
};
use workflow_sdk_rs_core::protocol::world::WorldError;

use super::BoxFuture;
use crate::clock::Clock;

/// The shortest pause after a conflict.
const MIN_PAUSE: Duration = Duration::from_millis(5);

/// What the pause after a first conflict may add, which doubles with each
/// conflict of the same write.
const FIRST_SPREAD_MS: u64 = 20;

/// The most a pause adds.
const MAX_SPREAD_MS: u64 = 640;

/// A World that answers keyed reads and commits atomically, whose writes
/// the SDK decides.
///
/// Starting a transaction, a read and a commit may each answer
/// [`TransactionError::Conflict`]. The SDK then rolls the transaction back,
/// waits briefly and decides the write again from fresh reads in a new one,
/// so a World doesn't retry on its own.
pub trait Transactions: Send + Sync {
    /// What the World's writes are decided by: its tag and its limits.
    fn options(&self) -> TransactionsOptions;

    /// The time a write made now is decided by: the system time, unless the
    /// World has a clock of its own.
    fn now(&self) -> Timestamp {
        Clock::system().timestamp()
    }

    /// Starts a transaction.
    fn begin(&self) -> BoxFuture<'_, Result<Box<dyn Transaction + '_>, TransactionError>>;
}

/// One write's transaction. The SDK ends each with a commit or a rollback.
/// Dropping one that has not ended, as when its call is cancelled, must roll
/// it back.
pub trait Transaction: Send {
    /// Reads records: one match per lookup, in order, and [`Match::None`]
    /// for a record the World doesn't hold.
    fn read<'a>(
        &'a mut self,
        lookups: &'a [Lookup],
    ) -> BoxFuture<'a, Result<Vec<Match>, TransactionError>>;

    /// Saves every change, or none, and ends the transaction. No changes
    /// only end it.
    fn commit<'a>(self: Box<Self>, changes: Changes) -> BoxFuture<'a, Result<(), TransactionError>>
    where
        Self: 'a;

    /// Ends the transaction without saving anything.
    fn rollback<'a>(self: Box<Self>) -> BoxFuture<'a, Result<(), TransactionError>>
    where
        Self: 'a;
}

/// Why a transaction can't go on.
#[derive(Clone, Debug, PartialEq)]
pub enum TransactionError {
    /// Another write changed what the transaction read, or kept it from
    /// reading or committing, such as by a deadlock. The write is decided
    /// again.
    Conflict,
    /// The World failed, which fails the write.
    World(Box<WorldError>),
}

impl From<WorldError> for TransactionError {
    fn from(error: WorldError) -> Self {
        TransactionError::World(Box::new(error))
    }
}

/// Runs one decision's transaction: `request`, and what `next` asks for once
/// it gets each read's matches, until a commit. Returns what ended it, or
/// `None` when `next` asked for nothing more, which rolls it back.
///
/// `conflicts` counts the conflicts of the write being decided, and a
/// transaction that ends in one returns after a pause that grows with them.
pub(crate) async fn transact(
    transactions: &dyn Transactions,
    request: TransactionRequest,
    conflicts: &AtomicU32,
    next: impl FnMut(Vec<Match>) -> Option<TransactionRequest> + Send,
) -> Option<TransactionAnswer> {
    let answer = match run(transactions, request, next).await {
        Ok(true) => TransactionAnswer::Committed,
        Ok(false) => return None,
        Err(TransactionError::Conflict) => {
            tokio::time::sleep(pause(conflicts.fetch_add(1, Ordering::Relaxed))).await;
            return Some(TransactionAnswer::Conflict);
        }
        Err(TransactionError::World(error)) => TransactionAnswer::Failed { error },
    };
    conflicts.store(0, Ordering::Relaxed);
    Some(answer)
}

/// Reports whether the transaction committed.
async fn run(
    transactions: &dyn Transactions,
    mut request: TransactionRequest,
    mut next: impl FnMut(Vec<Match>) -> Option<TransactionRequest> + Send,
) -> Result<bool, TransactionError> {
    let mut transaction = transactions.begin().await?;
    loop {
        let read = match request {
            TransactionRequest::Read { lookups } => transaction.read(&lookups).await,
            TransactionRequest::Commit { changes } => {
                transaction.commit(changes).await?;
                return Ok(true);
            }
        };
        let asked = read.map(&mut next);
        match asked {
            Ok(Some(asked)) => request = asked,
            ended => {
                // A rollback that fails leaves the transaction to its drop.
                let _ = transaction.rollback().await;
                return ended.map(|_| false);
            }
        }
    }
}

/// How long to wait after a write's conflict, `before` of which came first:
/// a random time, so writers that met once don't meet again.
fn pause(before: u32) -> Duration {
    let spread = FIRST_SPREAD_MS
        .saturating_mul(1 << before.min(16))
        .min(MAX_SPREAD_MS);
    let random = u64::from(getrandom::u32().unwrap_or(0));
    MIN_PAUSE + Duration::from_millis(random % spread)
}

#[cfg(test)]
#[path = "transactions_tests.rs"]
mod tests;
