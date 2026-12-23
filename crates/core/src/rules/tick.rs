//! `locks.tick`: a lock key's housekeeping with no call, which the World
//! runs on a tick it named for the key's queue.
//!
//! The tick reads the key the World recorded for it, closes the calls
//! holding or handed a slot whose runs have ended while others wait, does
//! the key's housekeeping (leases that ran out, grants nobody claimed, free
//! slots handed to the queue's heads), and names the next tick while calls
//! of the tick's deployment still wait.
//!
//! With `maxRunEndRecords` a tick adds at most that many record writes to
//! its decision, as an ended run's release does: it closes the calls of
//! ended runs in the key's order, each whole or not at all, and at least
//! one, and names the next tick at now while some are left.

use crate::protocol::ids::RunId;
use crate::protocol::rules::{LockEntryStatus, LockKeyState, LockTickRecord, RulesRead};
use crate::protocol::time::Timestamp;
use crate::protocol::world::{LockTickParams, LockTickRef, LockTickResult};

use super::create::close_lock_calls;
use super::errors;
use super::locks;
use super::tx::{Result, Tx};

/// Decides a tick. A tick the World did not name is refused with a 400.
pub(crate) fn decide(tx: &mut Tx<'_>, input: &LockTickParams) -> Result<LockTickResult> {
    let Some(tick) = tx.get_lock_tick(&input.id)? else {
        return Err(
            errors::world_error(400, "", format!("Lock tick \"{}\" is unknown", input.id)).into(),
        );
    };
    let state = tx.get_lock_state(&tick.key, &tick.tag)?;
    // While calls wait, a slot of a run that ended is handed on: the runs
    // of the calls holding or handed one are read, in one round.
    let in_use: Vec<(String, String)> = if locks::has_queue(&state) {
        state
            .entries
            .iter()
            .filter(|entry| entry.status != LockEntryStatus::Queued)
            .map(|entry| (entry.run_id.0.clone(), entry.correlation_id.clone()))
            .collect()
    } else {
        Vec::new()
    };
    tx.need(in_use.iter().map(|(run_id, _)| RulesRead::RunAnyTag {
        run_id: RunId(run_id.clone()),
    }))?;
    let mut ended = Vec::new();
    for (run_id, correlation_id) in in_use {
        let run = tx.get_run_any_tag(&run_id)?;
        if run.is_none_or(|record| record.run.status.is_terminal()) {
            ended.push((run_id, correlation_id));
        }
    }
    let now_ms = tx.now.0;
    let full = locks::decide_tick(&state, &ended, now_ms);
    tx.need(full.closed.iter().map(|call| RulesRead::LockCall {
        run_id: RunId(call.run_id.clone()),
        correlation_id: call.correlation_id.clone(),
    }))?;
    let closing = match tx.limits.max_run_end_records {
        Some(limit) if ended.len() > 1 => fitting(tx, &tick, &state, &ended, limit as usize)?,
        _ => ended.len(),
    };
    let decision = if closing == ended.len() {
        full
    } else {
        locks::decide_tick(&state, &ended[..closing], now_ms)
    };
    apply(tx, &tick, &state, &decision)?;
    let at = if closing < ended.len() {
        Some(now_ms)
    } else {
        locks::has_waiters(&decision.state, &input.deployment_id)
            .then(|| locks::next_tick_at(&decision.state, now_ms))
    };
    Ok(LockTickResult {
        lock_handoffs: decision.handoffs,
        next: at.map(|at| LockTickRef {
            id: input.id.clone(),
            at: Timestamp(at),
        }),
    })
}

/// How many of the ended runs' calls, in order, the tick closes within
/// `limit` record writes: the most that fit, and at least one. The writes
/// grow with the calls closed, so the most that fit are found by halving.
fn fitting(
    tx: &mut Tx<'_>,
    tick: &LockTickRecord,
    state: &LockKeyState,
    ended: &[(String, String)],
    limit: usize,
) -> Result<usize> {
    let (mut fits, mut over) = (1, ended.len() + 1);
    while over - fits > 1 {
        let middle = fits + (over - fits) / 2;
        if writes(tx, tick, state, &ended[..middle])? <= limit {
            fits = middle;
        } else {
            over = middle;
        }
    }
    Ok(fits)
}

/// How many records a tick closing these calls writes, leaving the
/// decision's writes as they were.
fn writes(
    tx: &mut Tx<'_>,
    tick: &LockTickRecord,
    state: &LockKeyState,
    ended: &[(String, String)],
) -> Result<usize> {
    let before = tx.snapshot();
    let start = tx.written();
    let decision = locks::decide_tick(state, ended, tx.now.0);
    let applied = apply(tx, tick, state, &decision);
    let written = tx.written() - start;
    tx.restore(before);
    applied.map(|()| written)
}

/// Writes a tick's decision: the key's state when it changed, and how each
/// closed call ended.
fn apply(
    tx: &mut Tx<'_>,
    tick: &LockTickRecord,
    state: &LockKeyState,
    decision: &locks::Decision<()>,
) -> Result<()> {
    if decision.state != *state {
        tx.set_lock_state(&tick.key, &tick.tag, decision.state.clone());
    }
    close_lock_calls(tx, &decision.closed)
}
