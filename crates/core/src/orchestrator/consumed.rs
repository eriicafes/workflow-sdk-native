//! What a process remembers of a run's orchestrator between its deliveries:
//! the position it last consumed, the waits it completed and the step
//! messages its invocation sent again.
//!
//! Every out-of-band writer sends a wake after it commits, and a live
//! orchestrator often consumes the event before the wake is delivered. That
//! delivery has nothing to do: it reads the log's tail, one small read, and
//! ends when the tail is at the position recorded here and no recorded timer
//! is due, nor about to be when the queue may have coalesced it into the
//! delivery. A miss costs only the normal replay.
//!
//! A position is recorded only once a delivery suspended cleanly: its writes
//! committed, and it sent every message and timer it owes. A run's end is
//! recorded as soon as it commits, since a delivery of an ended run does
//! nothing once it reads the run. A delivery the fence refused, or that
//! restarted in place, forgets the position.

use std::collections::BTreeMap;

use super::{OrchestratorDelivery, State};
use crate::delivery::{Action, retry, retry_call};
use crate::protocol::client::{PaginationOptions, ResolveData, SortOrder};
use crate::protocol::event::{Event, EventKind, EventType};
use crate::protocol::ids::StepId;
use crate::protocol::sandbox::WorkflowVm;
use crate::protocol::time::Timestamp;
use crate::protocol::value::Value as JsonValue;
use crate::protocol::worker::{
    ConsumedPosition, DeliveryOutcome, InvocationResends, LogLevel, LogRecord, RunMemory,
};
use crate::protocol::world::{EventsListInput, WorldCall, WorldError, WorldResult};

/// The most completed waits a run's memory holds, the newest kept. A wait's
/// timer comes about when the wait was due, so only the newest matter; a
/// miss costs a replay.
const MAX_COMPLETED_WAITS: usize = 256;

/// What the delivery knows of what its process remembers of the run, and
/// what it changes.
pub(super) struct Remembered {
    consumed: Option<ConsumedPosition>,
    /// The delivery suspended with nothing left to do: once it ends
    /// acknowledged, with all it owes sent, its position is recorded.
    suspended: bool,
    completed_waits: Vec<String>,
    /// What this message's invocation sent again, itself included.
    resends: InvocationResends,
    /// Whether the invocation ran the pass that sends step messages again.
    swept: bool,
    /// The first delivery of the run's first message found the run started
    /// by an earlier one.
    replayed_first: bool,
    /// The step messages the delivery sent again, and the steps it left
    /// alone.
    resent: (usize, usize),
}

impl Remembered {
    pub(super) fn new(memory: &RunMemory, meta: &crate::protocol::queue::QueueMeta) -> Self {
        let shared = memory.invocation.as_ref().filter(|invocation| {
            meta.invocation_started_at == Some(invocation.started_at)
                && meta.message_id == invocation.message_id
        });
        Remembered {
            consumed: memory.consumed.clone(),
            suspended: false,
            completed_waits: memory.completed_waits.clone(),
            swept: shared.is_some(),
            resends: shared.cloned().unwrap_or_else(|| InvocationResends {
                message_id: meta.message_id.clone(),
                started_at: meta.invocation_started_at.unwrap_or_default(),
                ..Default::default()
            }),
            replayed_first: false,
            resent: (0, 0),
        }
    }
}

/// The events that end a run.
pub(super) const RUN_ENDS: [EventType; 3] = [
    EventType::RunCompleted,
    EventType::RunFailed,
    EventType::RunCancelled,
];

impl OrchestratorDelivery {
    /// Ends the delivery when the process knows it has nothing to do, as the
    /// SDK does before it reads the run: at once for a run it saw end, and
    /// for a run it holds a position of after one read of the log's tail.
    pub(super) fn check_noop(&mut self) -> Option<Action> {
        let recorded = self.remembered.consumed.clone()?;
        let message = &self.message;
        if message.run_input.is_some() || message.hook_input.is_some() {
            return None;
        }
        if recorded.terminal {
            self.mark_noop("terminal");
            self.logs.push(
                LogRecord::new(
                    LogLevel::Debug,
                    "Run already ended in this process; acknowledging without a read",
                )
                .with("workflowRunId", self.message.run_id.0.clone()),
            );
            return Some(Action::Done(DeliveryOutcome::Ack));
        }
        let leftover_timer = message.wait_continuation.as_ref().is_none_or(|timer| {
            timer.resume_at_ms.is_none()
                && self
                    .remembered
                    .completed_waits
                    .contains(&timer.correlation_id)
        });
        if (self.passes_resend_gate() && !self.remembered.swept)
            || !leftover_timer
            || !self.wake_up.is_empty()
            || recorded.waits_on_lock
        {
            return None;
        }
        // The wake names an event the recorded position doesn't cover.
        if message
            .wake_event_id
            .as_ref()
            .and_then(|id| id.slot())
            .is_some_and(|slot| slot > recorded.slot)
        {
            self.attribute("workflow.noop_check_skipped", true);
            return None;
        }
        self.state = State::ReadTail;
        Some(Action::Effects(vec![WorldCall::EventsList(
            EventsListInput {
                run_id: self.message.run_id.clone(),
                pagination: PaginationOptions {
                    limit: Some(1),
                    sort_order: Some(SortOrder::Desc),
                    ..Default::default()
                },
                resolve_data: ResolveData::None,
            },
        )]))
    }

    /// Takes the last event of the log: at the recorded position with no
    /// timer due, the delivery has nothing to do. One that may hold a
    /// coalesced timer replays while the earliest open wait is within
    /// [`Self::coalesced_timer_horizon`], as its acknowledgment would cover
    /// the only message the wait has.
    pub(super) fn tail_checked(
        &mut self,
        now: Timestamp,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        let page = match result {
            Some(Ok(WorldResult::Events(page))) => page,
            Some(Err(error)) => return retry_call("events.list", &error),
            _ => return retry("events.list returned no events"),
        };
        let slot = page.data.first().and_then(|event| event.event_id.slot());
        let covered = now.0.saturating_add(self.coalesced_timer_horizon());
        let unchanged = self.remembered.consumed.as_ref().is_some_and(|recorded| {
            slot == Some(recorded.slot) && recorded.next_timer_at.is_none_or(|at| at.0 > covered)
        });
        if !unchanged {
            return self.begin(now);
        }
        self.mark_noop("tail");
        self.logs.push(
            LogRecord::new(
                LogLevel::Debug,
                "Nothing new since the last consumed position; acknowledging without a replay",
            )
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("tailSlot", slot.unwrap_or_default()),
        );
        Action::Done(DeliveryOutcome::Ack)
    }

    /// Marks the delivery's span as one with nothing to do but, for a
    /// `hop`, sending the next hop of a wait's timer.
    pub(super) fn mark_noop(&mut self, reason: &str) {
        self.attribute("workflow.noop_delivery", true);
        self.attribute("workflow.noop_delivery.reason", reason);
    }

    /// Sets an attribute of the delivery's span.
    pub(super) fn attribute(&mut self, name: &str, value: impl Into<JsonValue>) {
        self.attributes.insert(name.to_owned(), value.into());
    }

    /// Takes the attributes the delivery's span gains.
    pub(crate) fn take_attributes(&mut self) -> BTreeMap<String, JsonValue> {
        std::mem::take(&mut self.attributes)
    }

    /// Has the delivery, which suspended with nothing left to do, record its
    /// position as it ends.
    pub(super) fn suspended_cleanly(&mut self) {
        self.remembered.suspended = true;
    }

    /// Records the position a clean suspension leaves: the highest slot of
    /// the log, the earliest of the open waits, and whether a lock call
    /// waits.
    fn record_consumed(&mut self) {
        if self.end_seen() {
            return self.record_ended();
        }
        let held = self
            .log
            .events
            .iter()
            .filter_map(|event| event.event_id.slot())
            .max()
            .unwrap_or_default();
        let open = self.open_waits();
        self.remembered.consumed = Some(ConsumedPosition {
            slot: held.max(self.log.restored),
            next_timer_at: open
                .iter()
                .map(|wait| wait.resume_at)
                .filter(|at| *at != super::timers::UNTIMED)
                .min_by_key(|at| at.0),
            waits_on_lock: open
                .iter()
                .any(|wait| wait.kind == super::timers::WaitKind::Lock),
            terminal: false,
        });
    }

    /// Records that the run ended, so no later delivery of it reads
    /// anything.
    pub(super) fn record_ended(&mut self) {
        self.remembered.consumed = Some(ConsumedPosition {
            terminal: true,
            ..Default::default()
        });
    }

    /// Reports whether the log holds the run's end, such as another writer's
    /// `run_cancelled`.
    pub(super) fn end_seen(&self) -> bool {
        self.log.events.holds(&RUN_ENDS)
    }

    /// Forgets the recorded position: the next delivery replays.
    pub(super) fn forget_consumed(&mut self) {
        self.remembered.consumed = None;
    }

    /// Records what an event the delivery wrote settles: the run's end, or
    /// a wait whose own timer has nothing left to do.
    pub(super) fn note_committed(&mut self, event: &Event) {
        // As the SDK's `writeMaxDeliveriesFailure`, which records nothing.
        if self.past_max_deliveries.is_some() {
            return;
        }
        match event.kind {
            EventKind::RunCompleted(_) | EventKind::RunFailed(_) => self.record_ended(),
            EventKind::WaitCompleted(_)
            | EventKind::RateAcquired(_)
            | EventKind::LockAcquired(_) => {
                let waits = &mut self.remembered.completed_waits;
                waits.retain(|id| *id != event.correlation_id);
                waits.push(event.correlation_id.clone());
                if waits.len() > MAX_COMPLETED_WAITS {
                    waits.remove(0);
                }
            }
            _ => {}
        }
    }

    /// Whether the delivery sends again the step messages an earlier one may
    /// have left unsent, as the SDK's `passesResendGate`: it is not its
    /// message's first, the World doesn't count, or it recovers a run whose
    /// queue was lost.
    pub(super) fn passes_resend_gate(&self) -> bool {
        self.message.recovery
            || self.start.meta.delivery_count != 1
            || self.remembered.replayed_first
    }

    /// Opens the resend gate of a message's first delivery that found the
    /// run started by an earlier delivery of it, whose count was lost, as
    /// the SDK's `noteReplayedFirstDelivery`.
    pub(super) fn note_replayed_first(&mut self) {
        if self.passes_resend_gate()
            || self.run_started_at.is_some()
            || self.message.run_input.is_none()
        {
            return;
        }
        self.remembered.replayed_first = true;
        self.attribute("workflow.replayed_first_delivery", true);
        let mut attributes = vec![("workflowRunId", self.message.run_id.0.clone().into())];
        if let Some(id) = &self.start.meta.request_id {
            attributes.push(("requestId", id.clone().into()));
        }
        self.info(
            "First delivery found the run already started by an earlier delivery of its message; re-sending what that delivery may have left unsent",
            attributes,
        );
    }

    /// Whether the invocation already sent the step's message again, or
    /// found its last send too old.
    pub(super) fn resend_decided(&self, id: &str) -> bool {
        let resends = &self.remembered.resends;
        resends
            .sent
            .iter()
            .chain(&resends.too_old)
            .any(|step| step.0 == id)
    }

    /// Records a pass of the resends: the steps whose messages go out again,
    /// and those left alone because their last send is too old.
    pub(super) fn note_resends(&mut self, sent: Vec<StepId>, too_old: Vec<StepId>) {
        self.remembered.swept = true;
        let (sends, skipped) = &mut self.remembered.resent;
        *sends += sent.len();
        *skipped += too_old.len();
        let (sends, skipped) = (*sends, *skipped);
        self.attribute("workflow.reenqueue.count", sends);
        self.attribute("workflow.reenqueue.skipped_too_old", skipped);
        if self.message.recovery {
            self.attribute("workflow.reenqueue.recovery", true);
        }
        if !too_old.is_empty() {
            let ids: Vec<JsonValue> = too_old
                .iter()
                .take(10)
                .map(|id| id.0.clone().into())
                .collect();
            self.info(
                "Not re-sending step messages whose last send is past the re-send age bound",
                vec![
                    ("workflowRunId", self.message.run_id.0.clone().into()),
                    ("correlationIds", JsonValue::Array(ids)),
                    ("count", too_old.len().into()),
                ],
            );
        }
        self.remembered.resends.sent.extend(sent);
        self.remembered.resends.too_old.extend(too_old);
    }

    /// Takes what the process remembers of the run from now on, when the
    /// delivery, which ends with `outcome`, changed it. Only the step counts of a run on the SDK's
    /// QuickJS VM are kept: a run on any other engine replays its whole log,
    /// whose counts come out the same afresh.
    pub(crate) fn take_memory(&mut self, outcome: &DeliveryOutcome) -> Option<RunMemory> {
        if std::mem::take(&mut self.remembered.suspended) && *outcome == DeliveryOutcome::Ack {
            self.record_consumed();
        }
        let counts = self.start.quickjs.is_some()
            && self.run.is_some()
            && self.engine() == Ok(WorkflowVm::Quickjs);
        let invocation = self.remembered.swept && self.start.meta.invocation_started_at.is_some();
        let memory = RunMemory {
            repeated_steps: self
                .repeated
                .clone()
                .filter(|tracker| counts && !tracker.by_name.is_empty())
                .or_else(|| self.start.memory.repeated_steps.clone()),
            consumed: self.remembered.consumed.clone(),
            completed_waits: self.remembered.completed_waits.clone(),
            invocation: if invocation {
                Some(self.remembered.resends.clone())
            } else {
                self.start.memory.invocation.clone()
            },
            fence_refusals: match outcome {
                // A delivery that failed says nothing of the fence, and one
                // that found nothing to do or handed on a stopped run-ahead
                // leaves the count, as the SDK's exits do.
                _ if self.refused_by_fence => self.fence_refusals(),
                DeliveryOutcome::Retry { .. } => self.start.memory.fence_refusals,
                _ if self.run.is_none() || self.stopped_again => self.start.memory.fence_refusals,
                _ => 0,
            },
        };
        (memory != self.start.memory).then_some(memory)
    }
}
