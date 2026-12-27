//! The step creations the World refused with a conflict on a sandboxed
//! engine. A conflict doesn't say the step exists, as the World also answers
//! it for a creation it did not write, so the message of such a step goes
//! out only once its creation is read from the log, as the Workflow SDK's
//! QuickJS orchestrator has it (`settleConflictedSteps`).

use super::*;
use std::collections::BTreeMap;

/// The refused creations whose steps have no message yet.
#[derive(Default)]
pub(super) struct Conflicts {
    /// The steps refused since the last read, by ID, with their names.
    refused: BTreeMap<String, String>,
    /// Those a read did not find.
    open: BTreeMap<String, String>,
    /// Those the pass's own read did not find, whose messages wait for the
    /// next pass or the delivery's end.
    missed: HashSet<String>,
    /// Where the log in hand ended when the first of them was refused.
    since: Option<Option<String>>,
    /// Whether the delivery read once more as it ends.
    at_exit: bool,
    /// The messages to send before the delivery ends.
    sends: Vec<WorldCall>,
}

/// What a read of refused creations goes on with.
pub(super) struct Confirming {
    /// The outcome of the delivery that reads as it ends; `None` when a pass
    /// reads.
    outcome: Option<DeliveryOutcome>,
    /// The creations the pages before this one held.
    found: Vec<Event>,
}

impl OrchestratorDelivery {
    /// Takes the World's conflict for the creation of a step, and reports
    /// whether the delivery settles it with a read of the log.
    pub(super) fn creation_conflicted(
        &mut self,
        event: &str,
        id: &str,
        error: &WorldError,
    ) -> bool {
        let conflict = error.sentinel == ENTITY_CONFLICT || error.status == Some(409);
        if !self.sandboxed() || event != "step_created" || !conflict {
            return false;
        }
        let Some(name) = self.declared_steps.get(id) else {
            return false;
        };
        self.conflicts.refused.insert(id.to_owned(), name.clone());
        let cursor = self.log.cursor.clone();
        self.conflicts.since.get_or_insert(cursor);
        true
    }

    /// Reports whether the step's creation was refused and its message is
    /// still owed.
    pub(super) fn conflict_open(&self, id: &str) -> bool {
        self.conflicts.open.contains_key(id)
            && !self.conflicts.missed.contains(id)
            && !self.queued.contains(id)
    }

    /// Has the next pass send the messages of the creations the log in hand
    /// turns out to hold.
    pub(super) fn retry_missed_creations(&mut self) {
        self.conflicts.missed.clear();
    }

    /// Reads the log for the creations the pass's writes were refused.
    pub(super) fn confirm_creations(&mut self) -> Option<Action> {
        if self.conflicts.refused.is_empty() {
            return None;
        }
        Some(self.read_creations(None))
    }

    /// Reads once more, before the delivery ends with `outcome`, for the
    /// creations no read has found.
    pub(crate) fn confirm_at_exit(&mut self, outcome: &DeliveryOutcome) -> Option<Action> {
        let refused = std::mem::take(&mut self.conflicts.refused);
        self.conflicts.open.extend(refused);
        let (queued, ran) = (&self.queued, &self.ran_inline);
        self.conflicts
            .open
            .retain(|id, _| !queued.contains(id) && !ran.contains(id));
        if self.conflicts.at_exit
            || self.conflicts.open.is_empty()
            || matches!(outcome, DeliveryOutcome::Retry { .. })
        {
            return None;
        }
        self.conflicts.at_exit = true;
        Some(self.read_creations(Some(outcome.clone())))
    }

    fn read_creations(&mut self, outcome: Option<DeliveryOutcome>) -> Action {
        self.state = State::ConfirmCreations(Confirming {
            outcome,
            found: Vec::new(),
        });
        let from = self.conflicts.since.clone().flatten();
        Action::Effects(vec![self.list_creations(from)])
    }

    fn list_creations(&self, cursor: Option<String>) -> WorldCall {
        let mut call = self.list_events(cursor);
        if let WorldCall::EventsList(input) = &mut call {
            input.resolve_data = ResolveData::None;
        }
        call
    }

    /// Takes a page of the read, and once the read ends sends the messages of
    /// the steps it found created. A read that fails finds none.
    pub(super) fn creations_read(
        &mut self,
        now: Timestamp,
        mut confirming: Confirming,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        let at_exit = confirming.outcome.is_some();
        let steps: Vec<String> = if at_exit {
            self.conflicts.open.keys().cloned().collect()
        } else {
            self.conflicts.refused.keys().cloned().collect()
        };
        let page = match result {
            Some(Ok(WorldResult::Events(page))) => page,
            Some(Err(error)) => {
                let record = LogRecord::new(
                    LogLevel::Warn,
                    "QuickJS runtime: could not read the creations of steps the World refused",
                )
                .with("workflowRunId", self.message.run_id.0.clone())
                .with("count", steps.len())
                .with("error", error.message);
                self.log(record);
                Default::default()
            }
            _ => return retry("events.list returned no events"),
        };
        confirming
            .found
            .extend(page.data.into_iter().filter(|event| {
                matches!(event.kind, EventKind::StepCreated(_))
                    && steps.contains(&event.correlation_id)
            }));
        if let Some(cursor) = page.cursor.filter(|_| page.has_more) {
            let call = self.list_creations(Some(cursor));
            self.state = State::ConfirmCreations(confirming);
            return Action::Effects(vec![call]);
        }
        let mut items = Vec::new();
        for event in confirming.found {
            let id = &event.correlation_id;
            let refused = self.conflicts.refused.remove(id);
            let Some(name) = self.conflicts.open.remove(id).or(refused) else {
                continue;
            };
            if !self.queued.insert(id.clone()) {
                continue;
            }
            items.push(self.step_item(StepMessage {
                id,
                name: &name,
                attempt: 1,
                resent: false,
                created_at: Some(event.created_at),
                created_event_id: &event.event_id,
                input: None,
            }));
        }
        let calls = self.batch_messages(items);
        let Some(outcome) = confirming.outcome else {
            self.creations_unread();
            if calls.is_empty() {
                return self.queue_steps(now);
            }
            self.state = State::SendConfirmed;
            return Action::Effects(calls);
        };
        self.conflicts.sends = calls;
        if !self.conflicts.open.is_empty() && outcome == DeliveryOutcome::Ack {
            // A fresh delivery creates the steps the World never wrote.
            let message = WorkflowInvokePayload {
                run_id: self.message.run_id.clone(),
                run_spec_version: crate::protocol::SPEC_VERSION,
                ..Default::default()
            };
            let name = self.run().workflow_name.clone();
            let opts = QueueOptions {
                deployment_id: self.run().deployment_id.clone(),
                spec_version: Some(crate::protocol::SPEC_VERSION),
                ..Default::default()
            };
            let call = self.queue_input(&name, message, opts);
            self.conflicts.sends.push(WorldCall::Queue(Box::new(call)));
        }
        Action::Done(outcome)
    }

    /// Keeps the steps the pass's read did not find for a later pass, which
    /// creates them again or finds them in the log.
    fn creations_unread(&mut self) {
        let refused = std::mem::take(&mut self.conflicts.refused);
        if refused.is_empty() {
            return;
        }
        let ids: Vec<JsonValue> = refused.keys().take(10).cloned().map(Into::into).collect();
        let record = LogRecord::new(
            LogLevel::Warn,
            "QuickJS runtime: step creation refused and not in the log; its message was not sent",
        )
        .with("workflowRunId", self.message.run_id.0.clone())
        .with("correlationIds", JsonValue::Array(ids))
        .with("count", refused.len());
        self.log(record);
        self.conflicts.missed.extend(refused.keys().cloned());
        self.conflicts.open.extend(refused);
    }

    /// Reports whether the delivery owes the messages of
    /// [`Self::take_confirmed`].
    pub(super) fn confirms(&self) -> bool {
        !self.conflicts.sends.is_empty()
    }

    /// Takes the messages the delivery sends for the creations it confirmed
    /// as it ends.
    pub(super) fn take_confirmed(&mut self) -> Vec<WorldCall> {
        std::mem::take(&mut self.conflicts.sends)
    }
}
