//! `events.create` and the event-log reads.
//!
//! The core's sessions decide each create on the World as a Store:
//! [`serve`] answers the reads they ask for from the database, and writes
//! what they commit, in one SQLite transaction. All of it commits or none
//! of it does, and SQLite's write lock serializes writers in any process.

use workflow_sdk_rs_core::protocol::transactions::{TransactionAnswer, TransactionRequest};
use workflow_sdk_rs_core::rules::{self, errors};
use workflow_sdk_rs_protocol::entities::{Hook, Run};
use workflow_sdk_rs_protocol::event::Event;
use workflow_sdk_rs_protocol::ids::EventId;
use workflow_sdk_rs_protocol::rules::{Lookup, Match, Write};
use workflow_sdk_rs_protocol::world::WorldError;

use super::records::{Store, StoreError, StoreResult};
use super::retention;
use crate::worlds::StoreTransaction;

/// The most bytes of stored events an events page holds, unless one event
/// is larger.
const MAX_EVENT_PAGE_BYTES: usize = 8 * 1024 * 1024;
/// How many events a page reads at a time.
const EVENT_READ_BATCH: u64 = 64;

/// What the World is configured with.
#[derive(Clone, Debug)]
pub(crate) struct Limits {
    /// The most events a run records.
    pub(crate) max_events: u32,
    /// The longest a hook's token is kept past its run, in days.
    pub(crate) hook_retention_days: f64,
}

/// Why a read did not answer.
pub(crate) enum Fail {
    /// Refused.
    Refuse(WorldError),
    /// The database failed.
    Store(StoreError),
}

impl From<StoreError> for Fail {
    fn from(error: StoreError) -> Self {
        Fail::Store(error)
    }
}

impl From<WorldError> for Fail {
    fn from(error: WorldError) -> Self {
        Fail::Refuse(error)
    }
}

/// Answers a session's requests in the store's transaction until its
/// commit: each read from the database, then the commit's events and
/// writes, which the caller commits. Returns whether the session asked for
/// a commit.
pub(crate) fn serve(
    store: &Store<'_>,
    tx: &mut (dyn StoreTransaction + Send),
) -> StoreResult<bool> {
    while let Some(request) = tx.request() {
        match request {
            TransactionRequest::Read { lookups } => {
                let matches = lookups
                    .iter()
                    .map(|read| self::read(store, read))
                    .collect::<StoreResult<_>>()?;
                tx.answer(TransactionAnswer::Matches { matches });
            }
            TransactionRequest::Commit { changes } => {
                for event in &changes.events {
                    store.insert_event(event)?;
                }
                for write in &changes.writes {
                    apply(store, write)?;
                }
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Answers one of the rules' reads.
fn read(store: &Store<'_>, read: &Lookup) -> StoreResult<Match> {
    let record = match read {
        Lookup::Run { run_id } => store.get_run(&run_id.0)?.map(|record| Match::Run {
            record: Box::new(record),
        }),
        Lookup::RunAnyTag { run_id } | Lookup::RunPayloads { run_id } => {
            store.get_run_any_tag(&run_id.0)?.map(|record| Match::Run {
                record: Box::new(record),
            })
        }
        Lookup::LastSlot { run_id } => {
            let slot = store.top_seq(&run_id.0)?;
            (slot > 0).then_some(Match::Slot { slot })
        }
        Lookup::Step { run_id, step_id } | Lookup::StepPayloads { run_id, step_id } => store
            .get_step(&run_id.0, &step_id.0)?
            .map(|step| Match::Step {
                step: Box::new(step),
            }),
        Lookup::Wait {
            run_id,
            correlation_id,
        } => store
            .get_wait(&run_id.0, correlation_id)?
            .map(|wait| Match::Wait { wait }),
        Lookup::Hook { hook_id } | Lookup::HookPayloads { hook_id } => {
            store.get_hook(&hook_id.0)?.map(|hook| Match::Hook {
                hook: Box::new(hook),
            })
        }
        Lookup::RunHooks { run_id } => Some(Match::Hooks {
            hooks: store.run_hooks(&run_id.0)?,
        }),
        Lookup::Token { token } => store
            .get_token_owner(token)?
            .map(|owner| Match::Token { owner }),
        Lookup::Disposal { hook_id } => store
            .get_disposal(&hook_id.0)?
            .map(|disposal| Match::Disposal { disposal }),
        Lookup::Resume { run_id, resume_id } => store
            .get_resume(&run_id.0, resume_id)?
            .map(|resume| Match::Resume { resume }),
        Lookup::StartHookRejection { run_id } => store
            .get_rejection(&run_id.0)?
            .map(|rejection| Match::StartHookRejection { rejection }),
        Lookup::EventAt { run_id, slot } => store.get_event_at(&run_id.0, *slot)?.map(event_record),
        Lookup::FindEvent {
            run_id,
            correlation_id,
            event_type,
        } => store
            .find_event(&run_id.0, correlation_id, event_type.as_str())?
            .map(event_record),
        Lookup::CorrelationAfter {
            run_id,
            correlation_id,
            after,
        } => store
            .correlation_after(&run_id.0, correlation_id, *after)?
            .map(|slot| Match::Slot { slot }),
        Lookup::Events {
            run_id,
            after,
            before,
        } => Some(Match::Events {
            events: store.events_between(&run_id.0, *after, *before)?,
        }),
        Lookup::LockKey { key, tag } => store
            .get_lock_state(key, tag)?
            .map(|state| Match::LockKey { state }),
        Lookup::LockCall {
            run_id,
            correlation_id,
        } => store
            .get_lock_call(&run_id.0, correlation_id)?
            .map(|call| Match::LockCall { call }),
        Lookup::RunLockCalls { run_id } => Some(Match::LockCalls {
            calls: store.list_lock_calls(&run_id.0)?,
        }),
        Lookup::RateKey { key } => store
            .get_rate_key(key)?
            .map(|state| Match::RateKey { state }),
        // The Local World runs no lock ticks, so it names none.
        Lookup::LockTick { .. } => None,
    };
    Ok(record.unwrap_or(Match::None))
}

/// Applies one of a decision's writes.
fn apply(store: &Store<'_>, write: &Write) -> StoreResult<()> {
    match write {
        Write::PutRun { record } => store.put_run(record),
        Write::PutStep { step } => store.put_step(step),
        Write::PutWait {
            correlation_id,
            wait,
        } => store.put_wait(correlation_id, wait),
        Write::DeleteRunWaits { run_id } => store.delete_run_waits(&run_id.0),
        Write::PutHook { hook } => store.upsert_hook(hook),
        Write::DeleteHook { hook_id } => store.delete_hook(&hook_id.0),
        Write::PutToken { token, owner } => store.set_token_owner(token, owner),
        Write::DeleteToken { token } => store.delete_token(token),
        Write::PutDisposal { hook_id, disposal } => store.put_disposal(&hook_id.0, disposal),
        Write::PutResume {
            run_id,
            resume_id,
            resume,
        } => store.put_resume(&run_id.0, resume_id, resume),
        Write::PutStartHookRejection { run_id, rejection } => {
            store.put_rejection(&run_id.0, rejection)
        }
        Write::PutLockKey { key, tag, state } => store.set_lock_state(key, tag, state),
        Write::PutLockCall { call } => store.put_lock_call(call),
        Write::PutRateKey { key, state } => store.set_rate_tat(key, state.tat_us),
        Write::PurgeRun {
            run_id,
            purged_before,
        } => retention::purge_run(store.db, &run_id.0, *purged_before),
        Write::PurgeStepWrite {
            run_id,
            step_id,
            slot,
        } => retention::purge_late_step_write(store.db, &run_id.0, &step_id.0, *slot),
        Write::DeleteRun { run_id } => retention::delete_run(store.db, &run_id.0),
        // The Local World runs no lock ticks, so the session names none.
        Write::PutLockTick { .. } => Ok(()),
    }
}

/// `Store.listEvents` with its byte cap: up to `limit` events after the
/// cursor, of one correlation ID when given, ending early once the page
/// holds [`MAX_EVENT_PAGE_BYTES`]. Returns the events and whether more
/// follow.
pub(crate) fn page(
    store: &Store<'_>,
    run_id: &str,
    correlation_id: Option<&str>,
    cursor: Option<&str>,
    limit: u32,
    descending: bool,
) -> Result<(Vec<Event>, bool), Fail> {
    let limit = u64::from(limit.max(1));
    let mut from = parse_event_cursor(cursor);
    let mut data = Vec::new();
    let mut bytes = 0;
    loop {
        let take = EVENT_READ_BATCH.min(limit - data.len() as u64 + 1);
        let rows = store.events_page(run_id, correlation_id, from, descending, take)?;
        let read = rows.len() as u64;
        for (seq, size, event) in rows {
            if data.len() as u64 == limit
                || (!data.is_empty() && bytes + size > MAX_EVENT_PAGE_BYTES)
            {
                return Ok((data, true));
            }
            bytes += size;
            data.push(event);
            from = Some(seq);
        }
        if read < take {
            return Ok((data, false));
        }
    }
}

/// An events cursor: `key:<eventId>`.
pub(crate) fn event_cursor(event_id: &EventId) -> String {
    format!("key:{event_id}")
}

/// A run's hook as a reader sees it, with its run's resume context.
pub(crate) fn with_context(store: &Store<'_>, mut hook: Hook) -> StoreResult<Hook> {
    if let Some(record) = store.get_run_any_tag(&hook.run_id.0)? {
        hook.resume_context = rules::resume_context(&record.run);
    }
    Ok(hook)
}

/// `getMaxEventsForRun`: the most events a run records.
pub(crate) fn max_events_for(run: &Run, limits: &Limits) -> u32 {
    rules::max_events_for(run, limits.max_events)
}

/// `assertSafeEntityId`.
pub(crate) fn check_id(kind: &str, value: &str) -> Result<(), Fail> {
    errors::check_id(kind, value).map_err(Fail::Refuse)
}

/// The position an events cursor stands for: `key:<eventId>`, a bare event
/// ID, or `<iso>|<eventId>`.
pub(crate) fn parse_event_cursor(cursor: Option<&str>) -> Option<u64> {
    let cursor = cursor.filter(|cursor| !cursor.is_empty())?;
    let id = match cursor.strip_prefix("key:") {
        Some(id) => id,
        None => cursor.split_once('|').map_or(cursor, |(_, id)| id),
    };
    EventId::from(id).slot()
}

fn event_record(event: Event) -> Match {
    Match::Event {
        event: Box::new(event),
    }
}
