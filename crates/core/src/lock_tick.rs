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

use crate::delivery::Start;
use crate::delivery::{Action, delay_seconds, delivery_prefix, retry, retry_call, run_queue_input};
use crate::protocol::SPEC_VERSION_LOCKS;
use crate::protocol::ids::RunId;
use crate::protocol::queue::{
    LockTickPayload, QueueInput, QueueOptions, QueuePayload, WorkflowInvokePayload,
    lock_tick_queue_name,
};
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{DeliveryOutcome, LogLevel, LogRecord};
use crate::protocol::world::{
    LockHandoff, LockTickParams, LockTickRef, WorldCall, WorldError, WorldErrorCode, WorldResult,
};

/// The step of the tick grid.
pub(crate) const LOCK_TICK_GRID_MS: i64 = 5_000;
/// How far past the clock a tick re-arms itself at least.
pub(crate) const LOCK_TICK_REARM_MARGIN_MS: i64 = 1_000;

/// The delivery of a lock tick message.
pub(crate) struct LockTickDelivery {
    tick: LockTickPayload,
    deployment_id: String,
    /// The queue prefix of the delivery's queue.
    prefix: String,
    message_id: String,
    state: State,
    /// What the host logs.
    logs: Vec<LogRecord>,
}

enum State {
    Tick,
    /// Waiting for the wakes, then the re-arm when there is one.
    Wakes {
        wakes: Vec<Wake>,
        rearm: Option<Timestamp>,
    },
    Rearm,
}

impl LockTickDelivery {
    /// Starts the delivery of `start`'s lock tick, `tick`.
    pub(crate) fn start(start: Start, tick: LockTickPayload) -> (Self, Action) {
        let lock_ticks = start.host.capabilities().lock_ticks;
        let mut delivery = LockTickDelivery {
            tick,
            prefix: delivery_prefix(&start).to_owned(),
            deployment_id: start.delivery.deployment_id,
            message_id: start.delivery.meta.message_id,
            state: State::Tick,
            logs: Vec::new(),
        };
        // A World that runs no ticks has nothing to run.
        if !lock_ticks {
            let record = LogRecord::new(
                LogLevel::Warn,
                "Dropping a lock tick: this World runs no lock ticks",
            );
            let record = delivery.log_context(record);
            delivery.logs.push(record);
            return (delivery, Action::Done(DeliveryOutcome::Ack));
        }
        let call = WorldCall::LocksTick(LockTickParams {
            id: delivery.tick.id.clone(),
            deployment_id: delivery.deployment_id.clone(),
        });
        delivery.state = State::Tick;
        (delivery, Action::Effects(vec![call]))
    }

    /// Takes the records the host logs.
    pub(crate) fn take_logs(&mut self) -> Vec<LogRecord> {
        std::mem::take(&mut self.logs)
    }

    fn log_context(&self, record: LogRecord) -> LogRecord {
        record
            .with("lockTickId", self.tick.id.clone())
            .with("messageId", self.message_id.clone())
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
                    let (wakes, unknown) = wakes(&self.prefix, &result.lock_handoffs, None);
                    self.logs
                        .extend(unknown.iter().map(|run| unknown_waiter(None, run)));
                    if wakes.is_empty() {
                        return self.rearm(now, rearm);
                    }
                    let calls = wakes.iter().map(Wake::call).collect();
                    self.state = State::Wakes { wakes, rearm };
                    Action::Effects(calls)
                }
                // A tick the World refuses for good is dropped: every retry
                // would be refused the same way.
                Some(Err(error)) if error.code == WorldErrorCode::InvalidArgument => {
                    let record = LogRecord::new(
                        LogLevel::Error,
                        "The World refused a lock tick; dropping it",
                    );
                    let record = self.log_context(record).with("error", error.message);
                    self.logs.push(record);
                    Action::Done(DeliveryOutcome::Ack)
                }
                Some(Err(error)) => retry_call("locks.tick", &error),
                _ => retry("locks.tick returned no result"),
            },
            // A wake that fails is let go: the waiter's backstop finds its
            // slot, which the World keeps for it.
            State::Wakes { wakes, rearm } => {
                let failed = wakes.iter().zip(results).filter_map(|(wake, result)| {
                    result.err().map(|error| wake.unsent(None, &error))
                });
                self.logs.extend(failed);
                self.rearm(now, rearm)
            }
            State::Rearm => match results.next() {
                Some(Ok(_)) => Action::Done(DeliveryOutcome::Ack),
                Some(Err(error)) => retry_call("queue.queue", &error),
                None => retry("queue.queue returned no result"),
            },
        }
    }

    fn rearm(&mut self, now: Timestamp, at: Option<Timestamp>) -> Action {
        match at {
            Some(at) => {
                self.state = State::Rearm;
                Action::Effects(vec![arm_call(
                    &self.prefix,
                    &self.tick.id,
                    &self.deployment_id,
                    at,
                    now,
                )])
            }
            None => Action::Done(DeliveryOutcome::Ack),
        }
    }
}

/// The message that arms the tick `id` on `deployment_id` for `at`, rounded
/// up to the tick grid, on the lock tick queue under `prefix`.
pub(crate) fn arm_call(
    prefix: &str,
    id: &str,
    deployment_id: &str,
    at: Timestamp,
    now: Timestamp,
) -> WorldCall {
    let grid = grid_time(at);
    WorldCall::Queue(Box::new(QueueInput {
        queue_name: lock_tick_queue_name(prefix),
        message: QueuePayload::LockTick(LockTickPayload {
            id: id.to_owned(),
            deployment_id: deployment_id.to_owned(),
            ..Default::default()
        }),
        opts: QueueOptions {
            deployment_id: deployment_id.to_owned(),
            idempotency_key: format!("lock-tick:{id}:{}", grid.0),
            delay_seconds: delay_seconds(now, grid),
            ..Default::default()
        },
    }))
}

/// A wake owed to a run the World handed a lock slot to.
pub(crate) struct Wake {
    pub(crate) run_id: RunId,
    /// The lock call the slot is for.
    correlation_id: String,
    message: QueueInput,
}

impl Wake {
    pub(crate) fn call(&self) -> WorldCall {
        WorldCall::Queue(Box::new(self.message.clone()))
    }

    /// What the SDK logs of a wake that could not be sent. `writer` is the
    /// run whose write handed the slot over, `None` for a lock tick.
    pub(crate) fn unsent(&self, writer: Option<&RunId>, error: &WorldError) -> LogRecord {
        let message =
            "Handed a lock slot to a run but could not wake it; it claims the slot at its backstop";
        handoff_record(message, writer, &self.run_id)
            .with("correlationId", self.correlation_id.clone())
            .with("error", error.message.clone())
    }
}

/// What the SDK logs of a slot handed to a run whose workflow the World did
/// not name.
pub(crate) fn unknown_waiter(writer: Option<&RunId>, granted: &RunId) -> LogRecord {
    let message =
        "Handed a lock slot to a run whose workflow name is unknown; it claims it at its backstop";
    handoff_record(message, writer, granted)
}

fn handoff_record(message: &str, writer: Option<&RunId>, granted: &RunId) -> LogRecord {
    let mut record = LogRecord::new(LogLevel::Warn, message);
    if let Some(writer) = writer {
        record = record.with("workflowRunId", writer.0.clone());
    }
    record.with("grantedRunId", granted.0.clone())
}

/// The wakes owed to the runs `handoffs` gave slots to, one per run, leaving
/// out `own`, which claims its slots itself. Beside them, the runs whose
/// workflow the World did not name, which claim theirs at their backstop.
pub(crate) fn wakes(
    prefix: &str,
    handoffs: &[LockHandoff],
    own: Option<&str>,
) -> (Vec<Wake>, Vec<RunId>) {
    let mut wakes: Vec<Wake> = Vec::new();
    let mut unknown: Vec<RunId> = Vec::new();
    for handoff in handoffs {
        let run_id = &handoff.run_id;
        if own == Some(run_id.0.as_str())
            || unknown.contains(run_id)
            || wakes.iter().any(|wake| wake.run_id == *run_id)
        {
            continue;
        }
        let Some(workflow_name) = &handoff.workflow_name else {
            unknown.push(run_id.clone());
            continue;
        };
        let message = run_queue_input(
            prefix,
            workflow_name,
            WorkflowInvokePayload {
                run_id: handoff.run_id.clone(),
                run_spec_version: SPEC_VERSION_LOCKS,
                ..Default::default()
            },
            QueueOptions {
                deployment_id: handoff.deployment_id.clone().unwrap_or_default(),
                spec_version: Some(SPEC_VERSION_LOCKS),
                ..Default::default()
            },
        );
        wakes.push(Wake {
            run_id: run_id.clone(),
            correlation_id: handoff.correlation_id.clone(),
            message,
        });
    }
    (wakes, unknown)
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
pub(crate) fn grid_time(at: Timestamp) -> Timestamp {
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
