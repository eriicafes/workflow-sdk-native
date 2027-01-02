//! Store Worlds: Worlds whose writes the core decides.
//!
//! A [`Store`] answers keyed reads and commits atomically, and nothing else.
//! The core's sessions decide every write on it: a delivery's own
//! `events.create`, `events.createBatch` and `locks.tick`
//! ([`Host::transactions`](workflow_sdk_rs_core::protocol::worker::Host::transactions)),
//! and a client's in a call session ([`call`]). Each write is one Store
//! transaction, which [`Store::serve`] runs: the session's first read opens
//! it, its commit closes it.

use workflow_sdk_rs_core::protocol::rules::RulesCall;
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::transactions::{
    CallNext, CallStart, TransactionAnswer, TransactionRequest, TransactionsOptions,
};
use workflow_sdk_rs_core::protocol::world::{LockHandoff, WorldError, WorldResult};
use workflow_sdk_rs_core::rules::errors;
use workflow_sdk_rs_core::session::CallSession;

use super::BoxFuture;

/// A World that answers keyed reads and commits atomically, whose writes
/// the core decides.
pub trait Store: Send + Sync {
    /// How the Store is configured: its tag and its limits.
    fn store_config(&self) -> TransactionsOptions;

    /// Runs one write's transaction: answers each request `tx` makes, its
    /// reads in one transaction, until its commit closes it, or until `tx`
    /// asks for nothing more, which rolls the transaction back.
    fn serve<'a>(&'a self, tx: &'a mut (dyn StoreTransaction + Send)) -> BoxFuture<'a, ()>;
}

/// The session side of one Store transaction.
pub trait StoreTransaction {
    /// What the session asks of the Store next, or `None` when it asks
    /// nothing more.
    fn request(&mut self) -> Option<TransactionRequest>;

    /// Answers the last request.
    fn answer(&mut self, answer: TransactionAnswer);
}

/// Decides a client's write on `store` in a call session, and returns its
/// answer and the slots its releases handed on that no result holds.
pub async fn call(
    store: &dyn Store,
    now: Timestamp,
    call: RulesCall,
) -> (Result<WorldResult, WorldError>, Vec<LockHandoff>) {
    let mut session = Call {
        session: CallSession::start(CallStart {
            protocol_version: workflow_sdk_rs_core::PROTOCOL_VERSION,
            call,
            now,
            transactions: store.store_config(),
        }),
        failed: None,
    };
    loop {
        if let Some(error) = session.failed.take() {
            return (Err(error), Vec::new());
        }
        match session.session.next() {
            CallNext::Done {
                result,
                lock_handoffs,
            } => return (result, lock_handoffs),
            _ => store.serve(&mut session).await,
        }
    }
}

/// Decides a client's write on `store` without an executor, for a Store
/// whose [`Store::serve`] completes at once, such as the Local World's.
#[cfg(feature = "local")]
pub(crate) fn call_now(
    store: &dyn Store,
    now: Timestamp,
    call: RulesCall,
) -> (Result<WorldResult, WorldError>, Vec<LockHandoff>) {
    let mut future = std::pin::pin!(self::call(store, now, call));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    match std::future::Future::poll(future.as_mut(), &mut context) {
        std::task::Poll::Ready(answer) => answer,
        std::task::Poll::Pending => (
            Err(errors::internal(
                "the Store's transaction did not complete at once".into(),
            )),
            Vec::new(),
        ),
    }
}

/// A call session as a Store transaction.
struct Call {
    session: CallSession,
    /// A protocol error, which ends the call.
    failed: Option<WorldError>,
}

impl StoreTransaction for Call {
    fn request(&mut self) -> Option<TransactionRequest> {
        if self.failed.is_some() {
            return None;
        }
        match self.session.next() {
            CallNext::Read { lookups } => Some(TransactionRequest::Read { lookups }),
            CallNext::Commit { changes } => Some(TransactionRequest::Commit { changes }),
            CallNext::Done { .. } => None,
        }
    }

    fn answer(&mut self, answer: TransactionAnswer) {
        if let Err(error) = self.session.send(answer) {
            self.failed = Some(errors::internal(error.to_string()));
        }
    }
}
