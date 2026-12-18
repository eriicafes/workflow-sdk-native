//! Lock ticks, as the Workflow SDK runs them for a World that declares
//! `lockTicks`.
//!
//! A World that runs ticks may answer a waiting lock call with the tick that
//! serves its lock queue instead of a retry time. The delivery that hears of
//! a tick arms it before it ends: a message on the lock tick queue, due at
//! the tick's time rounded up to a 5-second grid and keyed by the tick and
//! that point, so every waiter's arm of one tick is one message. A tick's
//! own delivery runs `locks.tick`, wakes the runs the World handed slots to,
//! and arms the next tick while the World names one.

use crate::delivery::{Action, call_failed, retry};
use crate::protocol::SPEC_VERSION_LOCKS;
use crate::protocol::queue::{LockTickMessage, QueueMessage};
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{DeliveryOutcome, DeliveryStart};
use crate::protocol::world::{
    LockHandoff, LockTickRef, WorldCall, WorldError, WorldErrorCode, WorldResult,
};

/// The step of the tick grid.
pub(crate) const LOCK_TICK_GRID_MS: i64 = 5_000;
/// How far past the clock a tick re-arms itself at least.
pub(crate) const LOCK_TICK_REARM_MARGIN_MS: i64 = 1_000;

/// The delivery of a lock tick message.
pub(crate) struct LockTickDelivery {
    tick: LockTickMessage,
    deployment_id: String,
    state: State,
}

enum State {
    Tick,
    /// Waiting for the wakes, then the re-arm when there is one.
    Wakes {
        rearm: Option<Timestamp>,
    },
    Rearm,
}

impl LockTickDelivery {
    /// Starts the delivery of `start`'s lock tick.
    pub(crate) fn start(start: DeliveryStart) -> (Self, Action) {
        let tick = start.lock_tick.expect("a lock tick delivery has a tick");
        let mut delivery = LockTickDelivery {
            tick,
            deployment_id: start.deployment_id,
            state: State::Tick,
        };
        // A World that runs no ticks has nothing to run.
        if !start.capabilities.lock_ticks {
            return (delivery, Action::Done(DeliveryOutcome::Ack));
        }
        let call = WorldCall::LocksTick(LockTickMessage {
            id: delivery.tick.id.clone(),
            deployment_id: delivery.deployment_id.clone(),
        });
        delivery.state = State::Tick;
        (delivery, Action::Effects(vec![call]))
    }

    /// Takes the results of the delivery's World calls.
    pub(crate) fn on_effects(
        &mut self,
        now: Timestamp,
        results: Vec<Result<WorldResult, WorldError>>,
    ) -> Action {
        let mut results = results.into_iter();
        match std::mem::replace(&mut self.state, State::Rearm) {
            State::Tick => match results.next() {
                Some(Ok(WorldResult::LockTick(result))) => {
                    let rearm = result.next.map(|next| rearm_at(next.at, now));
                    let wakes: Vec<WorldCall> = wakes(&result.lock_handoffs, None)
                        .into_iter()
                        .map(|wake| WorldCall::Queue(Box::new(wake)))
                        .collect();
                    if wakes.is_empty() {
                        return self.rearm(rearm);
                    }
                    self.state = State::Wakes { rearm };
                    Action::Effects(wakes)
                }
                // A tick the World refuses for good is dropped: every retry
                // would be refused the same way.
                Some(Err(error)) if error.code == WorldErrorCode::InvalidArgument => {
                    Action::Done(DeliveryOutcome::Ack)
                }
                Some(Err(error)) => retry(call_failed("locks.tick", &error)),
                _ => retry("locks.tick returned no result"),
            },
            // A wake that fails is let go: the waiter's backstop finds its
            // slot, which the World keeps for it.
            State::Wakes { rearm } => self.rearm(rearm),
            State::Rearm => match results.next() {
                Some(Ok(_)) => Action::Done(DeliveryOutcome::Ack),
                Some(Err(error)) => retry(call_failed("queue.lockTick", &error)),
                None => retry("queue.lockTick returned nothing"),
            },
        }
    }

    fn rearm(&mut self, at: Option<Timestamp>) -> Action {
        match at {
            Some(at) => {
                self.state = State::Rearm;
                Action::Effects(vec![arm_call(&self.tick.id, &self.deployment_id, at)])
            }
            None => Action::Done(DeliveryOutcome::Ack),
        }
    }
}

/// The message that arms the tick `id` on `deployment_id` for `at`, rounded
/// up to the tick grid.
pub(crate) fn arm_call(id: &str, deployment_id: &str, at: Timestamp) -> WorldCall {
    let grid = grid_time(at);
    WorldCall::QueueLockTick {
        tick: LockTickMessage {
            id: id.to_owned(),
            deployment_id: deployment_id.to_owned(),
        },
        not_before: grid,
        idempotency_key: format!("lock-tick:{id}:{}", grid.0),
    }
}

/// The wakes owed to the runs `handoffs` gave slots to, one per run, leaving
/// out `own`, which claims its slots itself, and runs whose workflow the
/// World did not name, which claim theirs at their backstop.
pub(crate) fn wakes(handoffs: &[LockHandoff], own: Option<&str>) -> Vec<QueueMessage> {
    let mut wakes: Vec<QueueMessage> = Vec::new();
    for handoff in handoffs {
        if own == Some(handoff.run_id.0.as_str()) {
            continue;
        }
        let Some(workflow_name) = &handoff.workflow_name else {
            continue;
        };
        if wakes.iter().any(|wake| wake.run_id == handoff.run_id) {
            continue;
        }
        wakes.push(QueueMessage {
            run_id: handoff.run_id.clone(),
            workflow_name: workflow_name.clone(),
            deployment_id: handoff.deployment_id.clone().unwrap_or_default(),
            run_spec_version: SPEC_VERSION_LOCKS,
            ..Default::default()
        });
    }
    wakes
}

/// A tick named in a World's answer that the runtime may arm: an ID it may
/// put in a queue key, and a time.
pub(crate) fn valid(tick: &LockTickRef) -> bool {
    (1..=256).contains(&tick.id.len())
        && tick
            .id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b':' | b'_' | b'-'))
        && tick.at.0 >= 0
}

/// `at` rounded up to the tick grid.
fn grid_time(at: Timestamp) -> Timestamp {
    Timestamp((at.0 + LOCK_TICK_GRID_MS - 1).div_euclid(LOCK_TICK_GRID_MS) * LOCK_TICK_GRID_MS)
}

/// When a tick re-arms itself: the World's next time, but never before the
/// first grid point past the margin, which the running tick's own message
/// may hold.
fn rearm_at(next: Timestamp, now: Timestamp) -> Timestamp {
    grid_time(Timestamp(next.0.max(now.0 + LOCK_TICK_REARM_MARGIN_MS)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ticks_round_up_to_the_grid() {
        assert_eq!(grid_time(Timestamp(10_000)), Timestamp(10_000));
        assert_eq!(grid_time(Timestamp(10_001)), Timestamp(15_000));
        assert_eq!(rearm_at(Timestamp(0), Timestamp(9_500)), Timestamp(15_000));
        assert_eq!(
            rearm_at(Timestamp(21_000), Timestamp(9_500)),
            Timestamp(25_000)
        );
    }

    #[test]
    fn tick_ids_go_into_queue_keys() {
        let tick = |id: &str| LockTickRef {
            id: id.into(),
            at: Timestamp(1),
        };
        assert!(valid(&tick("q:db_1-a")));
        assert!(!valid(&tick("")));
        assert!(!valid(&tick("a b")));
        assert!(!valid(&tick(&"a".repeat(257))));
    }
}
