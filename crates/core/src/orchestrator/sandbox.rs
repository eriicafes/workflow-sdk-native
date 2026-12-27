//! Replays of a run on a sandboxed engine, such as the Workflow SDK's
//! QuickJS VM: the engine replays the workflow from the run's events
//! itself and reports the operations it holds open, which the core
//! records as it records the commands of a replay on `node`.
//!
//! The host holds the engine's workflow for the delivery, as it holds a
//! workflow on `node`. The delivery's first replay boots the engine for the
//! run and hands it the run's log; each replay after that hands the
//! workflow the events the log gained since, while the events it took are
//! the start of the log's, in the order the workflow consumes them, and
//! boots it again otherwise.

use std::cell::RefCell;
use std::collections::{HashSet, VecDeque};

use super::children::Children;
use super::hooks::PassHook;
use super::replay::consumption_order;
use super::*;
use crate::delivery::{Action, SandboxAsk, devalue_text};
use crate::envelope;
use crate::protocol::entities::AttributeWriter;
use crate::protocol::event::{
    AttrSetData, Event, EventKind, HookCreatedData, LockCreatedData, LockReleasedData,
    RateCreatedData,
};
use crate::protocol::ids::{EventId, HookId, StepId, WaitId};
use crate::protocol::payload::Payload;
use crate::protocol::sandbox::{SandboxOperation, SandboxResult, WorkflowVm};
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{
    CHILD_RUN_COMPLETION_TOKEN_PREFIX, InlinePolicy, LogLevel, LogRecord,
};
use crate::seed::RunSeed;

/// An operation the workflow on the sandboxed engine holds open, as the
/// SDK's QuickJS orchestrator logs it.
pub(super) struct HeldOperation {
    kind: &'static str,
    correlation_id: String,
    has_created_event: bool,
    /// The step's registered name, of a step.
    step: Option<String>,
}

impl HeldOperation {
    fn of(operation: &SandboxOperation) -> Self {
        let (kind, step) = match operation {
            SandboxOperation::Step { step_id, .. } => ("step", Some(step_id.clone())),
            SandboxOperation::Wait { .. } => ("wait", None),
            SandboxOperation::Rate { .. } => ("rate", None),
            SandboxOperation::Lock { .. } => ("lock", None),
            SandboxOperation::LockRelease { .. } => ("lock_release", None),
            SandboxOperation::Hook { .. } => ("hook", None),
            SandboxOperation::Attribute { .. } => ("attribute", None),
            SandboxOperation::HookDispose { .. } => ("hook_dispose", None),
        };
        HeldOperation {
            kind,
            correlation_id: operation.correlation_id().to_owned(),
            has_created_event: operation.has_created_event(),
            step,
        }
    }

    fn record(&self) -> JsonValue {
        let mut fields = vec![
            ("type".to_owned(), self.kind.into()),
            (
                "correlationId".to_owned(),
                self.correlation_id.clone().into(),
            ),
            ("hasCreatedEvent".to_owned(), self.has_created_event.into()),
        ];
        if let Some(step) = &self.step {
            fields.push(("stepId".to_owned(), step.clone().into()));
        }
        JsonValue::Object(fields.into_iter().collect())
    }
}

impl OrchestratorDelivery {
    /// Replays the run on its sandboxed engine: the events the workflow the
    /// host holds has not taken, or the whole log when it holds none or
    /// took events the log no longer starts with.
    pub(super) fn sandbox_replay(&mut self, now: Timestamp, engine: WorkflowVm) -> Action {
        // The events before a restored checkpoint the delivery read by
        // their correlation are not the workflow's to take.
        let hydrated = self.log.hydrated;
        let order: Vec<usize> = consumption_order(&self.log.events[hydrated..])
            .into_iter()
            .map(|index| index + hydrated)
            .collect();
        let ids: Vec<EventId> = order
            .iter()
            .map(|&index| self.log.events[index].event_id.clone())
            .collect();
        let retains = !self.restart
            && self.start.optimizations.retains_workflow()
            && self
                .sandbox_fed
                .as_ref()
                .is_some_and(|fed| ids.starts_with(fed));
        if !retains && let Some(action) = self.before_boot() {
            return action;
        }
        let restart = std::mem::take(&mut self.restart);
        let fed = match self.sandbox_fed.take() {
            Some(fed)
                if !restart
                    && self.start.optimizations.retains_workflow()
                    && ids.starts_with(&fed) =>
            {
                Some(fed.len())
            }
            _ => None,
        };
        let restore = match fed {
            Some(_) => None,
            None => self.take_restore(),
        };
        self.replay_began = now;
        // As the SDK's QuickJS engine counts a turn retained once the
        // delivery handed its workflow events since it booted
        // (`retainedTurn`): on the turbo path, the `run_started` that lands
        // while it boots is one.
        self.replay_retained = fed.is_some()
            || (!restart && self.replay_retained)
            || (fed.is_none() && self.turbo && !self.sandbox_booted);
        self.sandbox_booted = true;
        if let Some(resume) = &mut self.resume {
            resume.replay_started(now);
        }
        if let Some(reason) = self.crosses_restored(&order[fed.unwrap_or(0)..], fed.is_some()) {
            return self.abandon_run_ahead(now, reason);
        }
        let mut events = Vec::with_capacity(order.len() - fed.unwrap_or(0));
        for &index in &order[fed.unwrap_or(0)..] {
            match open_event(&self.log.events[index], self.keys.as_ref()) {
                Ok(event) => events.push(event),
                Err((message, error)) => {
                    self.note_unopened(&error);
                    return self.retry_or_fail(message);
                }
            }
        }
        self.note_fed(fed.is_none().then_some(restore), &events);
        self.sandbox_fed = Some(ids);
        self.unseen_events = false;
        self.state = State::Replaying;
        let run = fed.is_none().then(|| Box::new(self.run().clone()));
        if let Some(run) = &run {
            let record = LogRecord::new(LogLevel::Debug, "QuickJS runtime: invoking VM")
                .with("workflowRunId", run.run_id.0.clone())
                .with("workflowId", run.workflow_name.clone())
                .with("eventCount", events.len());
            self.log(record);
            self.vm_invoked = true;
        }
        let tail_load = restore.is_some() && self.checkpoint_tail_loaded();
        Action::SandboxReplay(Box::new(SandboxAsk {
            engine,
            run,
            restore,
            tail_load,
            events,
        }))
    }

    /// Takes where the workflow on the sandboxed engine stopped: records
    /// the operations it holds open and the run's end, as a replay on
    /// `node` records its commands, or recovers from its divergence.
    pub(crate) fn on_sandbox_replayed(
        &mut self,
        now: Timestamp,
        result: SandboxResult,
    ) -> Result<Action, String> {
        if let Some(action) = self.final_fed(&result) {
            return Ok(action);
        }
        // What the workflow decided from the clock past an event the World
        // has not committed waits until it has, as the SDK's
        // `clockReadOnSpeculation`: another writer's event below it would
        // have moved the clock.
        if matches!(
            &result,
            SandboxResult::Suspended {
                read_clock: true,
                ..
            }
        ) && self.channel.speculates()
        {
            self.clock_ahead = true;
        }
        // The workflow yielded: the log takes what the World answered
        // meanwhile.
        self.take_background(now);
        if let Some(action) = self.run_ahead_failed(now) {
            return Ok(action);
        }
        let result = match self.hydrate(now, result) {
            Ok(action) => return Ok(action),
            Err(result) => result,
        };
        self.note_result(&result);
        if self.note_restored_waits(now, &result) {
            // A sleep the restored workflow holds is due: complete it, then
            // hand the workflow its completion.
            return Ok(self.begin_pass(now));
        }
        let operations = match &result {
            SandboxResult::Unrestored { reason } => return Ok(self.unrestored(reason.clone())),
            SandboxResult::Diverged { message, event_id } => {
                // The workflow the engine holds is discarded with it.
                self.sandbox_fed = None;
                let event_id = event_id
                    .clone()
                    .map(EventId)
                    .or_else(|| self.log.events.last().map(|event| event.event_id.clone()))
                    .unwrap_or_default();
                return Ok(self.recover(Divergence {
                    event_id,
                    message: message.clone(),
                }));
            }
            SandboxResult::Suspended { operations, .. }
            | SandboxResult::Completed { operations, .. }
            | SandboxResult::Failed { operations, .. } => operations,
        };
        if std::mem::take(&mut self.vm_invoked) {
            let suspended = matches!(result, SandboxResult::Suspended { .. });
            let mut record = LogRecord::new(LogLevel::Debug, "QuickJS runtime: VM returned")
                .with("workflowRunId", self.message.run_id.0.clone())
                .with(
                    "completed",
                    matches!(result, SandboxResult::Completed { .. }),
                )
                .with("suspended", suspended)
                .with("failed", matches!(result, SandboxResult::Failed { .. }));
            if suspended {
                record = record.with("pendingOpsCount", operations.len());
            }
            self.log(record);
        }
        self.sandbox_held = operations.iter().map(HeldOperation::of).collect();
        let ended = !matches!(result, SandboxResult::Suspended { .. });
        let mut pass = self.sandbox_pass(operations, ended)?;
        if let SandboxResult::Suspended {
            open_hooks: Some(hooks),
            ..
        } = &result
        {
            pass.holds_hook = hooks.iter().any(|hook| {
                !hook.disposed
                    && (hook.observed || !hook.token.starts_with(CHILD_RUN_COMPLETION_TOKEN_PREFIX))
            });
            pass.observed = Some(
                hooks
                    .iter()
                    .filter(|hook| hook.observed)
                    .map(|hook| hook.correlation_id.clone())
                    .collect(),
            );
        }
        if let Some((_, active)) = &mut self.divergence_report {
            *active = true;
        }
        // As the SDK's QuickJS engine, turbo's optimistic starts end at the
        // first suspension holding anything but steps and attribute writes,
        // whether or not the log holds its creation.
        if let SandboxResult::Suspended { operations, .. } = &result
            && operations.iter().any(|operation| {
                !matches!(
                    operation,
                    SandboxOperation::Step { .. } | SandboxOperation::Attribute { .. }
                )
            })
        {
            self.turbo_optimistic = false;
        }
        Ok(match result {
            SandboxResult::Suspended { .. } => match self.stops_loop(now) {
                Some(action) => action,
                None => self.declare(now, pass),
            },
            SandboxResult::Completed { output, .. } => {
                self.info(
                    "QuickJS runtime: workflow completed",
                    vec![("workflowRunId", self.message.run_id.0.clone().into())],
                );
                let output = self.wrap_workflow_value(devalue_text(&output));
                let end = EventKind::RunCompleted(RunCompletedData {
                    output: Some(output),
                });
                self.end_run(now, pass, end)
            }
            SandboxResult::Failed {
                error,
                error_code,
                report,
                ..
            } => {
                if let Some(report) = report {
                    // As the SDK's QuickJS orchestrator logs the failure
                    // before its write.
                    let mut record =
                        LogRecord::new(LogLevel::Error, "QuickJS runtime: workflow failed")
                            .with("workflowRunId", self.message.run_id.0.clone());
                    if !report.name.is_empty() {
                        record = record.with("errorName", report.name);
                    }
                    record = record.with("errorMessage", report.message);
                    if let Some(stack) = report.stack {
                        record = record.with("errorStack", stack);
                    }
                    self.log(record.with("errorCode", error_code.clone()));
                }
                let error = self.wrap_workflow_value(devalue_text(&error));
                let end = EventKind::RunFailed(RunFailedData {
                    error: Some(error),
                    error_code,
                });
                self.end_run(now, pass, end)
            }
            SandboxResult::Diverged { .. } | SandboxResult::Unrestored { .. } => {
                unreachable!("a divergence recovers above")
            }
        })
    }

    /// Logs that the delivery leaves a workflow on a sandboxed engine
    /// suspended, and on what.
    pub(super) fn log_sandbox_suspended(&mut self) {
        if !self.sandboxed() {
            return;
        }
        let mut held = std::mem::take(&mut self.sandbox_held);
        // The SDK's VM took what the last pass wrote before it logs.
        for held in held.iter_mut().filter(|held| !held.has_created_event) {
            let mut events = self.log.events.iter();
            held.has_created_event = events.any(|e| e.correlation_id == held.correlation_id);
        }
        let count = |kind| held.iter().filter(|held| held.kind == kind).count();
        let operations = held.iter().map(HeldOperation::record).collect();
        self.info(
            "QuickJS runtime: workflow suspended",
            vec![
                ("workflowRunId", self.message.run_id.0.clone().into()),
                ("inlineStepsExecuted", self.inline_started.into()),
                ("pendingSteps", count("step").into()),
                ("pendingWaits", count("wait").into()),
                ("pendingOps", JsonValue::Array(operations)),
            ],
        );
    }

    /// The pass of what the workflow holds open: the operations the log
    /// does not hold yet, to record, and the hooks it holds. The engine of a
    /// workflow that `ended` lists only the disposals its run's end needs.
    fn sandbox_pass(
        &mut self,
        operations: &[SandboxOperation],
        ended: bool,
    ) -> Result<Pass, String> {
        let run = self.run();
        let seed = RunSeed::new(&run.run_id.0, &run.workflow_name, &run.deployment_id)
            .map_err(|error| format!("run {}: {error}", run.run_id.0))?;
        let message_id = self.message_id();
        let mut pass = Pass {
            seed,
            reached: HashSet::new(),
            attributes: Vec::new(),
            rates: Vec::new(),
            locks: Vec::new(),
            releases: Vec::new(),
            steps: Vec::new(),
            waits: Vec::new(),
            hooks: Vec::new(),
            start_hook_bound: false,
            divergence: None,
            observed: None,
            holds_hook: false,
            late: 0,
            taken: Vec::new(),
            seen: self
                .log
                .events
                .iter()
                .map(|event| event.event_id.clone())
                .collect(),
            queued: VecDeque::new(),
            clock: Timestamp(0),
            serial: false,
            children: Children::default(),
            aborted: HashSet::new(),
            state: RefCell::new(self.state_context()),
        };
        for operation in operations {
            if let Some((_, ulid)) = operation.correlation_id().split_once('_') {
                pass.reached.insert(ulid.to_owned());
            }
            let created = operation.has_created_event();
            match operation {
                SandboxOperation::Step {
                    correlation_id,
                    step_id,
                    input,
                    serialization_error,
                    ..
                } if !created => pass.steps.push(PendingStep {
                    id: StepId(correlation_id.clone()),
                    name: step_id.clone(),
                    input: input.clone().unwrap_or_default(),
                    inline: InlinePolicy::Auto,
                    input_error: serialization_error.clone(),
                }),
                SandboxOperation::Wait {
                    correlation_id,
                    resume_at,
                    ..
                } if !created => pass
                    .waits
                    .push((WaitId(correlation_id.clone()), *resume_at)),
                SandboxOperation::Rate {
                    correlation_id,
                    key,
                    limit,
                    period_ms,
                    burst,
                    expires_at,
                    allow_reserved_key,
                    ..
                } if !created => pass.rates.push((
                    correlation_id.clone(),
                    RateCreatedData {
                        key: key.clone(),
                        limit: *limit,
                        period_ms: *period_ms,
                        expires_at: *expires_at,
                        // A burst of 1 is no burst.
                        burst: burst.filter(|burst| *burst != 1),
                        allow_reserved_key: *allow_reserved_key,
                        creator_message_id: message_id.clone(),
                        ..Default::default()
                    },
                )),
                SandboxOperation::Lock {
                    correlation_id,
                    key,
                    concurrency,
                    lease_ttl_ms,
                    allow_reserved_key,
                    ..
                } if !created => pass.locks.push((
                    correlation_id.clone(),
                    LockCreatedData {
                        key: key.clone(),
                        concurrency: *concurrency,
                        lease_ttl_ms: *lease_ttl_ms,
                        allow_reserved_key: *allow_reserved_key,
                        creator_message_id: message_id.clone(),
                        ..Default::default()
                    },
                )),
                SandboxOperation::LockRelease {
                    correlation_id,
                    fencing_token,
                    acquired_slot,
                    ..
                } if !created => {
                    if !pass.releases.iter().any(|(id, _)| id == correlation_id) {
                        pass.releases.push((
                            correlation_id.clone(),
                            LockReleasedData {
                                fencing_token: *fencing_token,
                                acquired_slot: *acquired_slot,
                                released: None,
                                lease_expired: None,
                            },
                        ));
                    }
                }
                SandboxOperation::Hook {
                    correlation_id,
                    token,
                    token_retention_until,
                    is_webhook,
                    force,
                    metadata,
                    start_hook,
                    is_system,
                    abort_requested,
                    abort_payload,
                    disposed,
                    has_get_conflict_awaiter,
                    ..
                } => {
                    if *start_hook {
                        pass.start_hook_bound = true;
                    }
                    let create = (!created && !*start_hook).then(|| HookCreatedData {
                        token: token.clone(),
                        metadata: metadata
                            .as_ref()
                            .map(|metadata| self.wrap_workflow_value(devalue_text(metadata))),
                        is_webhook: *is_webhook,
                        is_system: *is_system,
                        token_retention_until: *token_retention_until,
                        force: *force,
                        force_claimed_from: None,
                    });
                    let retained = if created {
                        self.recorded_retention(correlation_id)
                    } else {
                        token_retention_until.is_some()
                    };
                    let abort = if *abort_requested && !self.abort_recorded(correlation_id) {
                        abort_payload
                            .as_ref()
                            .map(|payload| String::from_utf8_lossy(devalue_text(payload)).into())
                    } else {
                        None
                    };
                    pass.hooks.push(PassHook {
                        id: HookId(correlation_id.clone()),
                        token: token.clone(),
                        create,
                        dispose: *disposed && !self.hook_settled(correlation_id),
                        retained,
                        awaited: *has_get_conflict_awaiter,
                        abort,
                    });
                }
                SandboxOperation::HookDispose {
                    correlation_id,
                    token,
                    ..
                } if !created && !self.hook_settled(correlation_id) => {
                    match pass
                        .hooks
                        .iter_mut()
                        .find(|hook| hook.id.0 == *correlation_id)
                    {
                        Some(hook) => {
                            hook.dispose = true;
                            hook.retained |= ended;
                        }
                        None => pass.hooks.push(PassHook {
                            id: HookId(correlation_id.clone()),
                            token: token.clone().unwrap_or_default(),
                            create: None,
                            dispose: true,
                            retained: ended,
                            awaited: false,
                            abort: None,
                        }),
                    }
                }
                SandboxOperation::Attribute {
                    correlation_id,
                    changes,
                    allow_reserved_attributes,
                    ..
                } if !created => pass.attributes.push((
                    correlation_id.clone(),
                    AttrSetData {
                        changes: changes.clone(),
                        writer: AttributeWriter {
                            kind: "workflow".into(),
                            ..Default::default()
                        },
                        allow_reserved_attributes: *allow_reserved_attributes,
                    },
                )),
                _ => {}
            }
        }
        Ok(pass)
    }

    /// Whether the log records the hook's creation with a retention.
    fn recorded_retention(&self, id: &str) -> bool {
        self.log.events.iter().any(|event| {
            event.correlation_id == id
                && matches!(&event.kind, EventKind::HookCreated(data) if data.token_retention_until.is_some())
        })
    }

    /// Whether the log records the hook's disposal or conflict.
    fn hook_settled(&self, id: &str) -> bool {
        self.log.events.iter().any(|event| {
            event.correlation_id == id
                && matches!(
                    event.kind,
                    EventKind::HookDisposed(_) | EventKind::HookConflict(_)
                )
        })
    }

    /// Whether the log records an abort controller's abort.
    fn abort_recorded(&self, id: &str) -> bool {
        self.log.events.iter().any(|event| {
            event.correlation_id == id && matches!(event.kind, EventKind::HookReceived(_))
        })
    }
}

/// The event with its payloads opened to the values the SDK reads: `devl`,
/// then the devalue text, or why one could not be opened.
fn open_event(
    event: &Event,
    keys: Option<&envelope::RunKeys>,
) -> Result<Event, (String, envelope::EnvelopeError)> {
    let mut event = event.clone();
    let id = event.event_id.0.clone();
    let open = |payload: &mut Payload| -> Result<(), (String, envelope::EnvelopeError)> {
        if payload.0.is_empty() {
            return Ok(());
        }
        let value = envelope::open_value(&payload.0, keys)
            .map_err(|error| (format!("event {id}'s payload: {error}"), error))?;
        *payload = Payload::from(value);
        Ok(())
    };
    let open_input = |payload: &mut Payload| match open(payload) {
        Err((_, error)) if error.is_decryption() => {
            *payload = Payload::default();
            Ok(())
        }
        result => result,
    };
    let open_some = |payload: &mut Option<Payload>| match payload {
        Some(payload) => open(payload),
        None => Ok(()),
    };
    match &mut event.kind {
        EventKind::RunCreated(data) | EventKind::RunStarted(Some(data)) => open(&mut data.input)?,
        EventKind::RunCompleted(data) => open_some(&mut data.output)?,
        EventKind::RunFailed(data) => open_some(&mut data.error)?,
        // The workflow reads no step input, and the attempt that reads it
        // fails alone when it doesn't decrypt.
        EventKind::StepCreated(data) => open_input(&mut data.input)?,
        EventKind::StepStarted(StepStartedData {
            input: Some(input), ..
        }) => open_input(input)?,
        EventKind::StepCompleted(data)
        | EventKind::StepFailed(data)
        | EventKind::StepRetrying(data) => {
            open_some(&mut data.result)?;
            open_some(&mut data.error)?;
        }
        EventKind::HookCreated(data) => open_some(&mut data.metadata)?,
        EventKind::HookReceived(data) => open_some(&mut data.payload)?,
        _ => {}
    }
    Ok(event)
}
