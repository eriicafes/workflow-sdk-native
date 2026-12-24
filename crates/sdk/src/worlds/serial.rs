//! Which deliveries a World's queue runs one at a time.
//!
//! A run has one orchestrator delivery at a time: the queue half of the
//! single-writer guarantee, which the in-band fence completes. The fence
//! only refuses a second delivery's writes; it can't stop that delivery
//! from running again, beside the first, an inline step the first still
//! runs, which it reads as left by a delivery that stopped. Vercel Queues
//! serializes a run's orchestrator messages under its concurrency key,
//! world-local gates them per run, as these keys gate them in the Local
//! World, and world-postgres, like the Postgres World, with run delivery
//! leases.

use workflow_native_core::protocol::queue::{QueuePayload, WorkflowInvokePayload};

/// The key of the gate a message takes, or `None` for one that runs beside
/// any other: a run's orchestrator message takes its run's, and a lock tick
/// its tick's, `lock-tick:<id>`, so one delivery of each runs at a time.
/// A step's message, an intermediate hop of a wait's timer and a health
/// check take none.
#[cfg_attr(not(feature = "local"), allow(dead_code))]
pub(crate) fn gate_key(message: &QueuePayload) -> Option<String> {
    match message {
        QueuePayload::LockTick(tick) => Some(format!("lock-tick:{}", tick.id)),
        QueuePayload::Invoke(invoke) => {
            let intermediate = invoke
                .wait_continuation
                .as_ref()
                .is_some_and(|wait| wait.resume_at_ms.is_some());
            (invoke.step_id.is_none() && !intermediate).then(|| invoke.run_id.0.clone())
        }
        _ => None,
    }
}

/// Whether an orchestrator message that waits behind its run's delivery may
/// be coalesced into it, covered by a re-run of that delivery, which reads
/// the run's log: it carries nothing the log does not hold. A run's start
/// carries its input, a legacy hook resume its payload, a wake-up the waits
/// it completes, and a recovery message asks its delivery to send again
/// what the queue lost, so those are never coalesced.
#[cfg_attr(not(feature = "local"), allow(dead_code))]
pub(crate) fn coalescible(message: &QueuePayload) -> bool {
    match message {
        QueuePayload::Invoke(invoke) => {
            invoke.run_input.is_none()
                && invoke.hook_input.is_none()
                && invoke.complete_waits.is_empty()
                && !invoke.recovery
        }
        _ => false,
    }
}

/// The spec version of the run a message belongs to, as `@workflow/world`'s
/// `messageRunSpecVersion` reads it: its `runInput`'s (a run's start), else
/// its `runContext`'s (a step's message), else its `runSpecVersion`.
/// `None` for a message that carries none.
#[cfg_attr(not(any(feature = "vercel", feature = "postgres")), allow(dead_code))]
pub(crate) fn run_spec_version(message: &WorkflowInvokePayload) -> Option<u32> {
    message
        .run_input
        .as_ref()
        .map(|input| input.spec_version)
        .or_else(|| message.run_context.as_ref().map(|c| c.spec_version))
        .or((message.run_spec_version > 0).then_some(message.run_spec_version))
}

#[cfg(test)]
mod tests {
    use workflow_native_core::protocol::ids::{RunId, StepId};
    use workflow_native_core::protocol::queue::{
        LockTickPayload, RunInput, WaitContinuation, WorkflowInvokePayload,
    };
    use workflow_native_core::protocol::time::Timestamp;

    use super::*;

    fn invoke(change: impl FnOnce(&mut WorkflowInvokePayload)) -> QueuePayload {
        let mut message = WorkflowInvokePayload {
            run_id: RunId("wrun_1".to_owned()),
            ..WorkflowInvokePayload::default()
        };
        change(&mut message);
        QueuePayload::Invoke(Box::new(message))
    }

    #[test]
    fn orchestrator_messages_and_ticks_take_gates() {
        assert_eq!(gate_key(&invoke(|_| {})).as_deref(), Some("wrun_1"));
        let step = invoke(|message| message.step_id = Some(StepId("step_1".to_owned())));
        assert_eq!(gate_key(&step), None);
        let hop = invoke(|message| {
            message.wait_continuation = Some(WaitContinuation {
                resume_at_ms: Some(Timestamp(1)),
                ..WaitContinuation::default()
            });
        });
        assert_eq!(gate_key(&hop), None);
        let timer = invoke(|message| {
            message.wait_continuation = Some(WaitContinuation::default());
        });
        assert_eq!(gate_key(&timer).as_deref(), Some("wrun_1"));
        let tick = QueuePayload::LockTick(LockTickPayload {
            id: "t1".to_owned(),
            ..LockTickPayload::default()
        });
        assert_eq!(gate_key(&tick).as_deref(), Some("lock-tick:t1"));
    }

    #[test]
    fn a_message_carries_its_runs_spec_version_in_any_of_its_fields() {
        let QueuePayload::Invoke(bare) = invoke(|_| {}) else {
            unreachable!()
        };
        assert_eq!(run_spec_version(&bare), None);
        let QueuePayload::Invoke(start) = invoke(|message| {
            message.run_input = Some(RunInput {
                spec_version: 11,
                ..RunInput::default()
            });
        }) else {
            unreachable!()
        };
        assert_eq!(run_spec_version(&start), Some(11));
        let QueuePayload::Invoke(stamped) = invoke(|message| message.run_spec_version = 9) else {
            unreachable!()
        };
        assert_eq!(run_spec_version(&stamped), Some(9));
    }

    #[test]
    fn only_wakes_coalesce() {
        assert!(coalescible(&invoke(|_| {})));
        assert!(!coalescible(&invoke(|message| message.recovery = true)));
        assert!(!coalescible(&invoke(|message| {
            message.complete_waits = vec!["wait_1".to_owned()];
        })));
    }
}
