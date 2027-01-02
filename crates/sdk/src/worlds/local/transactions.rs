//! The World's [`Transactions`]: each is one SQLite transaction on the
//! connection every write goes through, which answers the reads a write is
//! decided from and saves its changes. All of them commit or none does, and
//! SQLite's write lock serializes writers in any process.

use std::time::{Duration, Instant};

use tokio::sync::MutexGuard;
use workflow_sdk_rs_protocol::event::Event;
use workflow_sdk_rs_protocol::rules::{Lookup, Match, TransactionsLimits, Write};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::transactions::{Changes, TransactionsOptions};

use super::db::{BUSY_TIMEOUT, Database, Storage, store_error};
use super::records::{Store, StoreResult};
use super::retention;
use crate::worlds::{BoxFuture, Transaction, TransactionError, Transactions};

/// How long a write waits before it asks again for the lock another
/// process's write holds.
const BUSY_PAUSE: Duration = Duration::from_millis(5);

impl Transactions for Storage {
    fn options(&self) -> TransactionsOptions {
        TransactionsOptions {
            tag: self.config.tag.clone(),
            limits: TransactionsLimits {
                max_events: self.limits.max_events,
                hook_retention_days: self.limits.hook_retention_days,
                max_lock_waiters: None,
                max_lock_concurrency: None,
                max_run_end_records: None,
                data_retention_ms: None,
                metadata_retention_ms: None,
            },
        }
    }

    fn now(&self) -> Timestamp {
        Storage::now(self)
    }

    /// Takes the World's write connection, then SQLite's write lock, which
    /// another process may hold: the wait for it leaves the thread free.
    fn begin(&self) -> BoxFuture<'_, Result<Box<dyn Transaction + '_>, TransactionError>> {
        Box::pin(async move {
            let writer = self.writer().await;
            let deadline = Instant::now() + BUSY_TIMEOUT;
            loop {
                let begun = writer.begin();
                match begun {
                    Ok(()) => break,
                    Err(error) if is_busy(&error) && Instant::now() < deadline => {}
                    Err(error) => return Err(store_error(error.into()).into()),
                }
                tokio::time::sleep(BUSY_PAUSE).await;
            }
            let transaction = LocalTransaction {
                storage: self,
                writer,
                open: true,
            };
            Ok(Box::new(transaction) as Box<dyn Transaction>)
        })
    }
}

/// An open transaction, which holds the World's write connection.
struct LocalTransaction<'a> {
    storage: &'a Storage,
    writer: MutexGuard<'a, Database>,
    open: bool,
}

impl LocalTransaction<'_> {
    fn save(&mut self, changes: &Changes) -> StoreResult<()> {
        let store = self.writer.store();
        for event in &changes.events {
            store.insert_event(event)?;
        }
        for write in &changes.writes {
            apply(&store, write)?;
        }
        self.writer.db.execute_batch("COMMIT")?;
        self.open = false;
        Ok(())
    }
}

impl Transaction for LocalTransaction<'_> {
    fn read<'a>(
        &'a mut self,
        lookups: &'a [Lookup],
    ) -> BoxFuture<'a, Result<Vec<Match>, TransactionError>> {
        let store = self.writer.store();
        let matches: StoreResult<_> = lookups.iter().map(|lookup| read(&store, lookup)).collect();
        Box::pin(std::future::ready(
            matches.map_err(|error| store_error(error).into()),
        ))
    }

    /// Saves the changes, and signals their runs' waiters once they commit.
    fn commit<'a>(
        mut self: Box<Self>,
        changes: Changes,
    ) -> BoxFuture<'a, Result<(), TransactionError>>
    where
        Self: 'a,
    {
        let saved = self.save(&changes);
        if saved.is_ok() {
            for event in &changes.events {
                self.storage.signal(event.run_id.as_str());
            }
            for write in &changes.writes {
                if let Write::PutRun { record } = write {
                    self.storage.signal(record.run.run_id.as_str());
                }
            }
        }
        Box::pin(std::future::ready(
            saved.map_err(|error| store_error(error).into()),
        ))
    }

    fn rollback<'a>(self: Box<Self>) -> BoxFuture<'a, Result<(), TransactionError>>
    where
        Self: 'a,
    {
        drop(self);
        Box::pin(std::future::ready(Ok(())))
    }
}

/// Rolls back a transaction that did not commit, before the next write gets
/// the connection.
impl Drop for LocalTransaction<'_> {
    fn drop(&mut self) {
        if self.open
            && let Err(error) = self.writer.db.execute_batch("ROLLBACK")
        {
            tracing::warn!(%error, "[world-local] failed to roll a write back");
        }
    }
}

/// Whether another connection holds SQLite's write lock.
fn is_busy(error: &rusqlite::Error) -> bool {
    error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
}

/// Reads one record.
fn read(store: &Store<'_>, lookup: &Lookup) -> StoreResult<Match> {
    let record = match lookup {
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

/// Applies one write.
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

fn event_record(event: Event) -> Match {
    Match::Event {
        event: Box::new(event),
    }
}

#[cfg(test)]
#[path = "transactions_tests.rs"]
mod tests;
