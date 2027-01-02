//! Decides the calls of a World that implements [`Transactions`], for the
//! methods of the [`World`](super::World) interface it serves.
//!
//! A World answers `events.create` with [`events_create`], and so on. Each
//! call is decided at one time of the World's clock
//! ([`Transactions::now`]):
//!
//! ```ignore
//! impl Events for MyWorld {
//!     fn create(&self, input: EventsCreateInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
//!         Box::pin(worldkit::events_create(self, input))
//!     }
//! }
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicU32;

use workflow_sdk_rs_core::protocol::client::{
    DeleteDataOutcome, DeleteDataSummary, DeleteRunDataResult, DeleteRunsDataResult,
    RunsDeleteDataManyInput, RunsSetAttributesInput,
};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::rules::{
    RulesCall, RunsDeleteDataParams, RunsExpireParams, RunsReclaimParams,
};
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::transactions::{
    CallNext, CallStart, TransactionAnswer, TransactionRequest,
};
use workflow_sdk_rs_core::protocol::world::{
    EventBatchResult, EventResult, EventsCreateBatchInput, EventsCreateInput, LockHandoff,
    LockTickResult, LocksTickInput, WorldError, WorldResult,
};
use workflow_sdk_rs_core::rules::{attributes, errors};
use workflow_sdk_rs_core::session::CallSession;

use super::Transactions;
use super::transactions::transact;

/// The most runs one `runs.deleteDataMany` takes.
const DELETE_DATA_MAX_RUN_IDS: usize = 100;

/// What [`expire_run`] did to a run.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RunExpired {
    /// Whether the run's data was deleted.
    pub purged: bool,
    /// How many of the run's hooks were deleted with their tokens, their
    /// token retention over.
    pub hooks_deleted: u32,
    /// Whether the run was deleted with every record of it.
    pub deleted: bool,
    /// When the run next has something due, or `None` when nothing is left
    /// to expire or the run hasn't ended.
    pub next_at: Option<Timestamp>,
    /// The lock slots the run's release handed on, whose runs the World
    /// wakes.
    pub lock_handoffs: Vec<LockHandoff>,
}

/// Decides `events.create`.
pub async fn events_create(
    transactions: &dyn Transactions,
    input: EventsCreateInput,
) -> Result<EventResult, WorldError> {
    let call = RulesCall::EventsCreate(Box::new(input));
    match decide(transactions, call).await.0? {
        WorldResult::Event(result) => Ok(*result),
        _ => Err(unexpected("events.create")),
    }
}

/// Decides `events.createBatch`.
pub async fn events_create_batch(
    transactions: &dyn Transactions,
    input: EventsCreateBatchInput,
) -> Result<EventBatchResult, WorldError> {
    let call = RulesCall::EventsCreateBatch(input);
    match decide(transactions, call).await.0? {
        WorldResult::EventBatch(result) => Ok(result),
        _ => Err(unexpected("events.createBatch")),
    }
}

/// Decides `runs.deleteDataMany`: each run's data is deleted in its own
/// transaction, and a run whose transaction fails is reported failed.
pub async fn runs_delete_data_many(
    transactions: &dyn Transactions,
    input: RunsDeleteDataManyInput,
) -> Result<DeleteRunsDataResult, WorldError> {
    let run_ids = input.run_ids;
    if run_ids.is_empty() || run_ids.len() > DELETE_DATA_MAX_RUN_IDS {
        return Err(delete_data_invalid(format!(
            "runIds must hold from 1 to {DELETE_DATA_MAX_RUN_IDS} IDs"
        )));
    }
    if run_ids.iter().collect::<BTreeSet<_>>().len() != run_ids.len() {
        return Err(delete_data_invalid(
            "runIds must not contain duplicates".into(),
        ));
    }
    let mut results = Vec::with_capacity(run_ids.len());
    for run_id in run_ids {
        let deleted = delete_run_data(transactions, run_id.clone()).await;
        results.push(deleted.unwrap_or_else(|_| DeleteRunDataResult {
            code: Some("internal_error".into()),
            retryable: Some(true),
            ..DeleteRunDataResult::new(run_id, DeleteDataOutcome::Failed)
        }));
    }
    Ok(DeleteRunsDataResult {
        summary: DeleteDataSummary::of(&results),
        results,
    })
}

/// Decides `locks.tick`.
pub async fn locks_tick(
    transactions: &dyn Transactions,
    input: LocksTickInput,
) -> Result<LockTickResult, WorldError> {
    match decide(transactions, RulesCall::LocksTick(input)).await.0? {
        WorldResult::LockTick(result) => Ok(result),
        _ => Err(unexpected("locks.tick")),
    }
}

/// Does what the World's retention has made due for a run: deletes its
/// data, its hooks whose token retention ended, or the run with every
/// record of it.
pub async fn expire_run(
    transactions: &dyn Transactions,
    run_id: RunId,
) -> Result<RunExpired, WorldError> {
    let call = RulesCall::RunsExpire(RunsExpireParams { run_id });
    let (result, lock_handoffs) = decide(transactions, call).await;
    match result? {
        WorldResult::RunExpired(expired) => Ok(RunExpired {
            purged: expired.purged,
            hooks_deleted: expired.hooks_deleted,
            deleted: expired.deleted,
            next_at: expired.next_at,
            lock_handoffs,
        }),
        _ => Err(unexpected("runs.expire")),
    }
}

/// Continues the release of an ended run that
/// [`Changes::release_pending`](super::Changes::release_pending) named.
/// Returns the lock slots it handed on, whose runs the World wakes.
/// A run that has not ended, such as one whose end did not commit, has
/// nothing to release.
pub async fn release_run(
    transactions: &dyn Transactions,
    run_id: RunId,
) -> Result<Vec<LockHandoff>, WorldError> {
    let call = RulesCall::RunsReclaim(RunsReclaimParams { run_id });
    let (result, lock_handoffs) = decide(transactions, call).await;
    match result {
        Err(error) if error.sentinel != "run-not-ended" => Err(error),
        _ => Ok(lock_handoffs),
    }
}

/// Returns a run's attributes after the changes of `input`, or refuses
/// changes that may not apply to them. A World's own `runs.setAttributes`
/// uses it: the SDK doesn't decide that call.
pub fn change_attributes(
    attributes: &BTreeMap<String, String>,
    input: &RunsSetAttributesInput,
) -> Result<BTreeMap<String, String>, WorldError> {
    attributes::validate(
        &input.changes,
        Some(attributes),
        input.allow_reserved_attributes,
    )
    .map_err(errors::attribute_invalid)?;
    let mut changed = attributes.clone();
    attributes::apply(&mut changed, &input.changes);
    Ok(changed)
}

/// Decides the deletion of one finished run's data.
pub(crate) async fn delete_run_data(
    transactions: &dyn Transactions,
    run_id: RunId,
) -> Result<DeleteRunDataResult, WorldError> {
    let call = RulesCall::RunsDeleteData(RunsDeleteDataParams { run_id });
    match decide(transactions, call).await.0? {
        WorldResult::RunDataDeleted(result) => Ok(result),
        _ => Err(unexpected("runs.deleteData")),
    }
}

/// Decides a client's write in a call session, and returns its answer and
/// the lock slots its releases handed on that the answer doesn't hold.
async fn decide(
    transactions: &dyn Transactions,
    call: RulesCall,
) -> (Result<WorldResult, WorldError>, Vec<LockHandoff>) {
    let mut session = CallSession::start(CallStart {
        protocol_version: workflow_sdk_rs_core::PROTOCOL_VERSION,
        call,
        now: transactions.now(),
        transactions: transactions.options(),
    });
    let conflicts = AtomicU32::new(0);
    loop {
        let request = match session.next() {
            CallNext::Done {
                result,
                lock_handoffs,
            } => return (result, lock_handoffs),
            next => request(next),
        };
        let mut sent = Ok(());
        let answer = match request {
            Some(request) => {
                transact(transactions, request, &conflicts, |matches| {
                    sent = session.send(TransactionAnswer::Matches { matches });
                    sent.is_ok().then(|| self::request(session.next()))?
                })
                .await
            }
            None => None,
        };
        if let (Ok(()), Some(answer)) = (&sent, answer) {
            sent = session.send(answer);
        }
        if let Err(error) = sent {
            return (Err(errors::internal(error.to_string())), Vec::new());
        }
    }
}

/// What a call session asks of its transaction, until it is done.
fn request(next: CallNext) -> Option<TransactionRequest> {
    match next {
        CallNext::Read { lookups } => Some(TransactionRequest::Read { lookups }),
        CallNext::Commit { changes } => Some(TransactionRequest::Commit { changes }),
        CallNext::Done { .. } => None,
    }
}

/// The failure of a call answered with another call's result.
fn unexpected(method: &str) -> WorldError {
    errors::internal(format!("{method} was answered without its result"))
}

/// The refusal of a malformed `runs.deleteDataMany`.
fn delete_data_invalid(message: String) -> WorldError {
    WorldError {
        sentinel: "delete_data_invalid".into(),
        ..errors::world_error(400, "", message)
    }
}
