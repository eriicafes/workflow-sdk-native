//! Retention: deleting a finished run's data on demand (`runs.deleteData`),
//! as `@workflow/world-local`'s `deleteRunData` decides it, and what a
//! World's retention has made due for one run (`runs.expire`): its data
//! once its `expiredAt` has passed, its hooks once their token retention
//! has ended, and the run with every record of it once its metadata
//! retention has passed.

use crate::protocol::client::{DeleteDataOutcome, DeleteRunDataResult};
use crate::protocol::entities::{Hook, Run};
use crate::protocol::ids::RunId;
use crate::protocol::rules::{LockCallRecord, RulesRead, RunExpireResult};
use crate::protocol::time::Timestamp;
use crate::protocol::world::LockHandoff;

use super::create::{ms, releasable_hooks, release_parts};
use super::errors;
use super::run_without_payloads;
use super::tx::{Result, Tx};
use super::ulid;

/// Why `runs.deleteData` skips a run that hasn't finished.
const RUN_NOT_TERMINAL: &str = "run_not_terminal";

/// What `runs.expire` decided.
pub(crate) struct Expired {
    /// Its answer.
    pub(crate) result: RunExpireResult,
    /// The waiting lock calls the run's release handed slots to.
    pub(crate) handoffs: Vec<LockHandoff>,
    /// Reports that the run still holds records to release.
    pub(crate) reclaim_pending: bool,
}

/// `deleteRunData`: deletes one finished run's data. A run whose data is
/// gone already keeps its first `expiredAt`, and what an earlier purge left
/// is purged again. A run that hasn't finished is skipped, an ID no run
/// can have is not found.
pub(crate) fn delete_data(tx: &mut Tx<'_>, run_id: &str) -> Result<DeleteRunDataResult> {
    let id = RunId(run_id.into());
    if errors::check_id("runId", run_id).is_err() {
        return Ok(DeleteRunDataResult::new(id, DeleteDataOutcome::NotFound));
    }
    let Some(record) = tx.get_run(run_id)? else {
        return Ok(DeleteRunDataResult::new(id, DeleteDataOutcome::NotFound));
    };
    let run = record.run;
    if !run.status.is_terminal() {
        return Ok(DeleteRunDataResult {
            reason: Some(RUN_NOT_TERMINAL.into()),
            status: Some(run.status),
            ..DeleteRunDataResult::new(id, DeleteDataOutcome::Skipped)
        });
    }
    let now = tx.now;
    let already_deleted = run.expired_at.is_some_and(|at| at <= now);
    if !already_deleted {
        tx.update_run(run_without_payloads(run, now))?;
    }
    tx.purge_run(run_id, already_deleted)?;
    Ok(DeleteRunDataResult::new(
        id,
        if already_deleted {
            DeleteDataOutcome::AlreadyDeleted
        } else {
            DeleteDataOutcome::Deleted
        },
    ))
}

/// `runs.expire`: what the World's retention has made due for one ended
/// run at now. A run that isn't held or hasn't ended has nothing due.
///
/// Once `metadataRetentionMs` has passed since the run ended, no hook of it
/// still retains its token, and run creation refuses its ID as too old,
/// the run is deleted with every record of it (`deleteRun`), so no write
/// can create it again. The deletion follows the release of what it still
/// holds: its open lock calls and its hooks. A release that doesn't fit
/// `maxRunEndRecords` is left to `runs.reclaim`, and the deletion to the
/// next `runs.expire`.
///
/// Otherwise its hooks whose token retention has ended are deleted with
/// their tokens, and its data is deleted (`purgeRun`) once its `expiredAt`
/// has passed and it isn't purged yet.
pub(crate) fn expire(tx: &mut Tx<'_>, run_id: &str) -> Result<Expired> {
    let id = RunId(run_id.into());
    tx.need([
        RulesRead::Run { run_id: id.clone() },
        RulesRead::RunHooks { run_id: id.clone() },
    ])?;
    let mut expired = Expired {
        result: RunExpireResult::default(),
        handoffs: Vec::new(),
        reclaim_pending: false,
    };
    let Some(record) = tx.get_run(run_id)? else {
        return Ok(expired);
    };
    let run = record.run;
    if !run.status.is_terminal() {
        return Ok(expired);
    }
    let now = tx.now;
    let hooks = tx.run_hooks(run_id)?;
    if deletion_at(tx, run_id, &run, &hooks).is_some_and(|at| at <= now) {
        tx.need([RulesRead::RunLockCalls { run_id: id }])?;
        let calls: Vec<LockCallRecord> = tx
            .list_lock_calls(run_id)?
            .into_iter()
            .filter(|call| call.closed.is_none())
            .collect();
        let releasable = releasable_hooks(tx, run_id)?;
        need_release_reads(tx, &calls, &releasable)?;
        let pending = release_parts(tx, run_id, &calls, &releasable, &mut expired.handoffs, true)?;
        expired.result.hooks_deleted = deleted_hooks(tx, run_id, hooks.len())?;
        if pending {
            expired.reclaim_pending = true;
            expired.result.next_at = Some(now);
        } else {
            tx.delete_run(run_id);
            expired.result.deleted = true;
        }
        return Ok(expired);
    }

    let releasable = releasable_hooks(tx, run_id)?;
    if !releasable.is_empty() {
        need_release_reads(tx, &[], &releasable)?;
        expired.reclaim_pending =
            release_parts(tx, run_id, &[], &releasable, &mut expired.handoffs, true)?;
        expired.result.hooks_deleted = deleted_hooks(tx, run_id, hooks.len())?;
    }

    let purge_due = !record.data_purged && run.expired_at.is_some_and(|at| at <= now);
    let due = next_due(tx, run_id, &run, record.data_purged || purge_due)?;
    if purge_due {
        let purged_at = run.expired_at.unwrap_or(now);
        tx.update_run(run_without_payloads(run, purged_at))?;
        tx.purge_run(run_id, false)?;
        expired.result.purged = true;
    }
    expired.result.next_at = [due, expired.reclaim_pending.then_some(now)]
        .into_iter()
        .flatten()
        .min();
    Ok(expired)
}

/// When `runs.expire` next has something to do for the ended run `run`,
/// once what is due at `now` is done and its release has ended: the
/// earliest of its `expiredAt`, unless `data_purged`, the end of the token
/// retention of each hook of it that still retains its token, and its
/// deletion ([`deletion_at`]). `None` when nothing of it will ever be due.
///
/// `runs.expire` reports it as `nextAt`, and the decision that ends the run
/// as `expireAt`.
pub(crate) fn next_due(
    tx: &Tx<'_>,
    run_id: &str,
    run: &Run,
    data_purged: bool,
) -> Result<Option<Timestamp>> {
    let hooks = tx.run_hooks(run_id)?;
    let data_at = run.expired_at.filter(|_| !data_purged);
    let next_hook = hooks
        .iter()
        .filter_map(|hook| retained_until(hook, tx.now))
        .min();
    Ok([data_at, next_hook, deletion_at(tx, run_id, run, &hooks)]
        .into_iter()
        .flatten()
        .min())
}

/// When `metadataRetentionMs` deletes the ended run `run`: that long after
/// its end, held until the token retention of each of its `hooks` that
/// still retains its token has ended and until run creation refuses its ID
/// as too old, so no write can create it again. `None` without a metadata
/// retention.
fn deletion_at(tx: &Tx<'_>, run_id: &str, run: &Run, hooks: &[Hook]) -> Option<Timestamp> {
    let retention = tx.limits.metadata_retention_ms?;
    let ended_at = run.completed_at.unwrap_or(run.updated_at);
    let after_end = Timestamp(ended_at.0.saturating_add(ms(retention)));
    let last_hook = hooks
        .iter()
        .filter_map(|hook| retained_until(hook, tx.now))
        .max();
    Some(
        [last_hook, ulid::refused_from(run_id)]
            .into_iter()
            .flatten()
            .fold(after_end, Timestamp::max),
    )
}

/// When `hook`'s token retention ends, while it still retains its token at
/// `now`.
fn retained_until(hook: &Hook, now: Timestamp) -> Option<Timestamp> {
    hook.token_retention_until.filter(|until| *until > now)
}

/// Asks, in one round, for the records releasing these lock calls and
/// hooks reads: the calls' keys and the hooks' tokens.
fn need_release_reads(tx: &Tx<'_>, calls: &[LockCallRecord], hooks: &[Hook]) -> Result<()> {
    let keys = calls.iter().map(|call| RulesRead::LockKey {
        key: call.key.clone(),
        tag: call.tag.clone(),
    });
    let tokens = hooks.iter().map(|hook| RulesRead::Token {
        token: hook.token.clone(),
    });
    tx.need(keys.chain(tokens))
}

/// How many of a run's `before` hooks the decision deleted.
fn deleted_hooks(tx: &Tx<'_>, run_id: &str, before: usize) -> Result<u32> {
    let after = tx.run_hooks(run_id)?.len();
    Ok(before.saturating_sub(after) as u32)
}
