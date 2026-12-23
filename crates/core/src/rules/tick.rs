//! `locks.tick`: a lock key's housekeeping with no call, which the World
//! runs on a tick it named for the key's queue.
//!
//! The tick reads the key the World recorded for it, closes the calls
//! holding or handed a slot whose runs have ended while others wait, does
//! the key's housekeeping (leases that ran out, grants nobody claimed, free
//! slots handed to the queue's heads), and names the next tick while calls
//! of the tick's deployment still wait.

use crate::protocol::ids::RunId;
use crate::protocol::rules::{LockEntryStatus, RulesRead};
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
    let decision = locks::decide_tick(&state, &ended, now_ms);
    tx.need(decision.closed.iter().map(|call| RulesRead::LockCall {
        run_id: RunId(call.run_id.clone()),
        correlation_id: call.correlation_id.clone(),
    }))?;
    if decision.state != state {
        tx.set_lock_state(&tick.key, &tick.tag, decision.state.clone());
    }
    close_lock_calls(tx, &decision.closed)?;
    let next = locks::has_waiters(&decision.state, &input.deployment_id).then(|| LockTickRef {
        id: input.id.clone(),
        at: Timestamp(locks::next_tick_at(&decision.state, now_ms)),
    });
    Ok(LockTickResult {
        lock_handoffs: decision.handoffs,
        next,
    })
}
