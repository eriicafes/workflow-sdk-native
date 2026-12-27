//! Hooks: declaring them, replaying what they received, and recording their
//! creations and disposals.
//!
//! A hook claims its token when its `hook_created` lands. The orchestrator
//! writes the hooks a pass declared one event at a time, before the pass's
//! steps and waits, in the order the workflow reached them: a new hook's
//! `hook_created`, then its `hook_disposed` when the workflow disposed of it. A
//! World that finds the token taken appends a `hook_conflict` in its place, and
//! the orchestrator replays again, so the workflow sees the conflict in the
//! same delivery.

use std::collections::HashSet;

use super::{
    ENTITY_CONFLICT, HOOK_NOT_FOUND, IN_BAND_SUPERSEDED, OrchestratorDelivery, Pass, RUN_EXPIRED,
    State, USER_ERROR, event_type_name, fatal_validation, run_ended, validation_failure,
};
use crate::delivery::{
    Action, Appended, delivery_prefix, devalue_text, retry, retry_call, run_queue_input,
};
use crate::protocol::entities::{HookForceClaim, StartHook};
use crate::protocol::event::JsonValue;
use crate::protocol::event::{
    EventKind, HookCreatedData, HookDisposedData, HookReceivedData, NewEvent,
};
use crate::protocol::ids::{HookId, RunId};
use crate::protocol::payload::EncodedValue;
use crate::protocol::queue::{QueueOptions, WorkflowInvokePayload};
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{CommandReply, DeliveryOutcome, ErrorClass, LogLevel, LogRecord};
use crate::protocol::world::{WorldCall, WorldError, WorldResult};
use crate::seed::ulid_time;

/// How long after a forced claim the claimant keeps waking the run it took the
/// token from, on every orchestrator that writes hook events, in case the first
/// wake was lost.
const FORCE_CLAIM_WAKE_WINDOW: i64 = 24 * 60 * 60 * 1000;

/// A hook a pass reached that has writes to make.
pub(super) struct PassHook {
    pub(super) id: HookId,
    pub(super) token: String,
    /// The creation to record, for a hook the log does not hold.
    pub(super) create: Option<HookCreatedData>,
    /// The workflow disposed of the hook and the log does not record it.
    pub(super) dispose: bool,
    /// Reserves the token after the run ends.
    pub(super) retained: bool,
    /// The workflow waits on the hook's creation.
    pub(super) awaited: bool,
    /// The payload of the abort to record, for an abort controller's hook
    /// the workflow aborted, as devalue text.
    pub(super) abort: Option<String>,
}

/// The hook writes of one pass, made one at a time.
pub(super) struct HookWrites {
    pub(super) pass: Box<Pass>,
    /// The hook whose writes come next.
    next: usize,
    /// The next write is the hook's disposal; its creation, if any, landed.
    disposing: bool,
    /// A new hook's token was taken.
    conflicted: bool,
    /// A creation the workflow waits on landed.
    awaited_created: bool,
    /// A creation the workflow waits on was already held, so the log is
    /// read again before the replay.
    reload: bool,
    /// The run's end, when the pass completed or failed: the hooks are
    /// recorded as the run ends, and a refused write does not stop it.
    pub(super) end: Option<Box<NewEvent>>,
    /// The hooks the pass wrote whose disposal is skipped: their creation
    /// conflicted, or the World already held it.
    pub(super) skipped: HashSet<String>,
    /// The hook whose abort is recorded next, once the creations and
    /// disposals are written.
    pub(super) aborting: usize,
    /// Where the record of the abort being written stands, and its hook's
    /// token.
    pub(super) abort: Option<super::aborts::AbortStage>,
    pub(super) abort_token: String,
    pub(super) abort_id: String,
    /// A write made as the run ends failed, which the delivery logs once.
    drain_failed: bool,
}

/// A wake sent to a run a forced claim took a token from.
pub(super) struct VictimWake {
    hook_id: String,
    victim: RunId,
    /// The wake repeats one an earlier delivery may have sent.
    again: bool,
}

/// The options of a `CreateHook` command.
pub(super) struct HookOptions {
    pub(super) token: Option<String>,
    pub(super) metadata: Option<EncodedValue>,
    pub(super) webhook: bool,
    pub(super) force: bool,
    pub(super) system: bool,
    pub(super) token_retention_until: Option<Timestamp>,
    pub(super) retention_option: Option<String>,
}

impl OrchestratorDelivery {
    /// Answers `CreateHook`: draws the hook's ID, and its token when the
    /// workflow gave none, and matches it against the log's declaration.
    pub(super) fn create_hook(&mut self, options: HookOptions) -> Result<CommandReply, String> {
        // As the SDK's `createHook()` checks its options, in its order.
        if options.token.as_deref() == Some("") {
            return Ok(rejected(
                ErrorClass::Error,
                "hook_token_empty",
                "`createHook()` was called with an empty string token. Pass a non-empty token, or omit the `token` option to use a generated one.".into(),
                Vec::new(),
            ));
        }
        let retention = options
            .retention_option
            .clone()
            .unwrap_or_else(|| "minRetention".into());
        let start = self.start_hook();
        let pass = self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass");
        // A hook with the start hook's token, before any other, opens the
        // start hook, which the run's creation claimed.
        if let Some((start_id, start_hook)) = start.as_ref().filter(|(_, hook)| {
            !pass.start_hook_bound && options.token.as_deref() == Some(hook.token.as_str())
        }) {
            // As the SDK's `createHook()` throws: nothing is written for the
            // start hook, so these options could not take effect.
            let names: Vec<&str> = [
                (options.metadata.is_some(), "metadata"),
                (options.token_retention_until.is_some(), retention.as_str()),
                (options.webhook, "isWebhook"),
                (options.force, "experimental_force"),
            ]
            .into_iter()
            .filter_map(|(set, name)| set.then_some(name))
            .collect();
            if !names.is_empty() {
                let options = names.iter().map(|&name| JsonValue::from(name)).collect();
                return Ok(rejected(
                    ErrorClass::Error,
                    "start_hook_options",
                    start_hook_options_error(&names),
                    vec![("options", JsonValue::Array(options))],
                ));
            }
            pass.seed.ulid().map_err(|error| error.to_string())?;
            pass.start_hook_bound = true;
            pass.hooks.push(PassHook {
                id: start_id.clone(),
                token: start_hook.token.clone(),
                create: None,
                dispose: false,
                retained: start_hook.token_retention_until.is_some(),
                awaited: false,
                abort: None,
            });
            return Ok(CommandReply::HookCreated {
                hook_id: start_id.clone(),
                token: start_hook.token.clone(),
            });
        }
        // The options and the World's capabilities, checked as the SDK
        // checks them, after the start hook and before the hook draws an
        // ID.
        let capabilities = self.start.host.capabilities();
        let retained = options.token_retention_until.is_some();
        let option = || vec![("option", JsonValue::from(retention.as_str()))];
        if options.webhook && retained {
            return Ok(rejected(
                ErrorClass::Error,
                "webhook_retention",
                format!(
                    "Webhook hooks do not support `{retention}`. Use a non-webhook `createHook()` with `resumeHook()`."
                ),
                option(),
            ));
        }
        if retained && !capabilities.hook_retention() {
            return Ok(rejected(
                ErrorClass::FatalError,
                "hook_retention_unsupported",
                format!("The configured World does not support `{retention}` for Hooks."),
                option(),
            ));
        }
        if options.force && options.token.is_none() {
            return Ok(rejected(
                ErrorClass::Error,
                "hook_force_without_token",
                "`createHook()` was called with `experimental_force: true` but no `token`. Force-claiming only applies to an explicit token another run may hold.".into(),
                Vec::new(),
            ));
        }
        if options.force && options.webhook {
            return Ok(rejected(
                ErrorClass::Error,
                "webhook_force",
                "Webhook hooks do not support `experimental_force`. Use a non-webhook `createHook()` with an explicit token.".into(),
                Vec::new(),
            ));
        }
        if options.force && !capabilities.hook_force_claim {
            return Ok(rejected(
                ErrorClass::FatalError,
                "hook_force_unsupported",
                "The configured World does not support `experimental_force` for Hooks.".into(),
                Vec::new(),
            ));
        }
        if options.webhook && options.token.is_some() {
            return Err("a webhook's token is drawn from the run's seed".into());
        }
        let mut ulid = pass.seed.ulid().map_err(|error| error.to_string())?;
        while start
            .as_ref()
            .is_some_and(|(id, _)| id.0.strip_prefix("hook_") == Some(ulid.as_str()))
        {
            ulid = pass.seed.ulid().map_err(|error| error.to_string())?;
        }
        let id = HookId(format!("hook_{ulid}"));
        let token = match options.token {
            Some(token) => token,
            None => pass.seed.hook_token(),
        };
        pass.reached.insert(ulid.clone());
        if let Some(&index) = self.log.declarations.get(&ulid) {
            if let Some(reply) = self.check_hook(index, &id, &token) {
                return Ok(reply);
            }
            let retained = matches!(&self.log.events[index].kind, EventKind::HookCreated(data) if data.token_retention_until.is_some());
            let pass = self
                .pass
                .as_mut()
                .expect("a replaying orchestrator has a pass");
            pass.hooks.push(PassHook {
                id: id.clone(),
                token: token.clone(),
                create: None,
                dispose: false,
                retained,
                awaited: false,
                abort: None,
            });
            return Ok(CommandReply::HookCreated { hook_id: id, token });
        }
        let metadata = options
            .metadata
            .map(|metadata| self.wrap(devalue_text(&metadata)));
        let pass = self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass");
        pass.hooks.push(PassHook {
            id: id.clone(),
            token: token.clone(),
            create: Some(HookCreatedData {
                token: token.clone(),
                metadata,
                is_webhook: options.webhook,
                is_system: options.system,
                token_retention_until: options.token_retention_until,
                force: options.force,
                force_claimed_from: None,
            }),
            dispose: false,
            retained: options.token_retention_until.is_some(),
            awaited: false,
            abort: None,
        });
        Ok(CommandReply::HookCreated { hook_id: id, token })
    }

    /// Answers `DisposeHook`: the hook releases its token as the pass ends,
    /// unless the log records that it already did or never held it.
    pub(super) fn dispose_hook(&mut self, id: HookId) -> Result<CommandReply, String> {
        let settled = self.log.events.iter().any(|event| {
            event.correlation_id == id.0
                && matches!(
                    event.kind,
                    EventKind::HookDisposed(_) | EventKind::HookConflict(_)
                )
        });
        let pass = self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass");
        let Some(hook) = pass.hooks.iter_mut().find(|hook| hook.id == id) else {
            return Err(format!("the workflow did not create hook {}", id.0));
        };
        if !settled {
            hook.dispose = true;
        }
        Ok(CommandReply::Ok)
    }

    /// Answers `AwaitHookCreation`: an orchestrator that records the hook's
    /// creation replays again, as the SDK does for `hook.getConflict()`.
    pub(super) fn await_hook_creation(&mut self, id: HookId) -> Result<CommandReply, String> {
        let pass = self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass");
        let Some(hook) = pass.hooks.iter_mut().find(|hook| hook.id == id) else {
            return Err(format!("the workflow did not create hook {}", id.0));
        };
        hook.awaited = true;
        Ok(CommandReply::Ok)
    }

    /// Reports whether the pass has hook events to write.
    pub(super) fn has_hook_writes(pass: &Pass) -> bool {
        pass.hooks
            .iter()
            .any(|hook| hook.create.is_some() || hook.dispose || hook.abort.is_some())
    }

    /// Starts writing the pass's hooks: first wakes the runs whose tokens
    /// the run's recent forced claims took, then writes each hook in turn.
    pub(super) fn begin_hook_writes(
        &mut self,
        now: Timestamp,
        pass: Pass,
        end: Option<NewEvent>,
    ) -> Action {
        let writes = HookWrites {
            pass: Box::new(pass),
            next: 0,
            disposing: false,
            conflicted: false,
            awaited_created: false,
            reload: false,
            end: end.map(Box::new),
            skipped: HashSet::new(),
            aborting: 0,
            abort: None,
            abort_token: String::new(),
            abort_id: String::new(),
            drain_failed: false,
        };
        let own = self.run().run_id.clone();
        let prefix = delivery_prefix(&self.start);
        let (wakes, calls): (Vec<VictimWake>, Vec<WorldCall>) = self
            .log
            .events
            .iter()
            .filter(|event| now.0 - event.created_at.0 < FORCE_CLAIM_WAKE_WINDOW)
            .filter_map(|event| {
                let EventKind::HookCreated(data) = &event.kind else {
                    return None;
                };
                let from = data.force_claimed_from.as_ref()?;
                let call = wake(prefix, &own, &event.correlation_id, from)?;
                let wake = VictimWake {
                    hook_id: event.correlation_id.clone(),
                    victim: from.run_id.clone(),
                    again: true,
                };
                Some((wake, call))
            })
            .unzip();
        if wakes.is_empty() {
            return self.write_hooks(now, writes);
        }
        self.state = State::WakeVictims {
            writes: Box::new(writes),
            wakes,
        };
        Action::Effects(calls)
    }

    /// Takes the results of `wakes`. A run that is not woken reads its loss on
    /// its next orchestrator.
    pub(super) fn victims_woken(
        &mut self,
        now: Timestamp,
        writes: HookWrites,
        wakes: Vec<VictimWake>,
        results: Vec<Result<WorldResult, WorldError>>,
    ) -> Action {
        for (wake, result) in wakes.iter().zip(results) {
            let outcome = match result {
                Ok(_) => "published",
                Err(error) => {
                    let record = LogRecord::new(
                        LogLevel::Error,
                        "Force-claimed a hook token but could not wake the run it was taken from; it will read the disposal on its next invocation",
                    )
                    .with("workflowRunId", self.message.run_id.0.clone())
                    .with("victimRunId", wake.victim.0.clone())
                    .with("error", error.message);
                    self.log(record);
                    "failed"
                }
            };
            self.log_victim(wake, outcome);
        }
        self.write_hooks(now, writes)
    }

    fn log_victim(&mut self, wake: &VictimWake, outcome: &str) {
        let (level, message) = if wake.again {
            let message = "Republished the wake of a force-claimed hook victim";
            (LogLevel::Debug, message)
        } else {
            (LogLevel::Info, "Hook token force-claimed from another run")
        };
        let record = LogRecord::new(level, message)
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("hookId", wake.hook_id.clone())
            .with("victimRunId", wake.victim.0.clone())
            .with("victimWake", outcome);
        self.log(record);
    }

    /// Goes on after a hook write made as the run ends failed: the run ends
    /// all the same.
    pub(super) fn hook_drain_failed(
        &mut self,
        now: Timestamp,
        mut writes: HookWrites,
        message: String,
    ) -> Action {
        if !std::mem::replace(&mut writes.drain_failed, true) {
            self.log_drain_failed(message);
        }
        self.write_hooks(now, writes)
    }

    /// Makes the pass's next hook write, or goes on once none is left.
    pub(super) fn write_hooks(&mut self, now: Timestamp, mut writes: HookWrites) -> Action {
        while let Some(hook) = writes.pass.hooks.get(writes.next) {
            if !writes.disposing {
                writes.disposing = true;
                if let Some(data) = &hook.create {
                    let event =
                        self.new_event(EventKind::HookCreated(data.clone()), hook.id.0.clone());
                    let mut call = self.create_event(event);
                    let creates = writes.pass.hooks.iter();
                    if creates.filter(|hook| hook.create.is_some()).count() == 1
                        && let WorldCall::EventsCreate(create) = &mut call
                    {
                        create.options.since_cursor = self.log.cursor.clone();
                        self.since_cursor = self.log.cursor.clone();
                    }
                    self.state = State::WriteHooks(Box::new(writes));
                    return Action::Effects(vec![call]);
                }
            }
            writes.disposing = false;
            writes.next += 1;
            let disposes = hook.dispose
                && !writes.skipped.contains(&hook.id.0)
                && (writes.end.is_none()
                    || hook.retained
                    || later_claim(&writes.pass, writes.next - 1));
            if disposes {
                let kind = EventKind::HookDisposed(Some(HookDisposedData {
                    token: hook.token.clone(),
                    force_claimed_by: None,
                }));
                let event = self.new_event(kind, hook.id.0.clone());
                let call = self.create_event(event);
                self.state = State::WriteHooks(Box::new(writes));
                return Action::Effects(vec![call]);
            }
        }
        if let Some(call) = self.write_abort(&mut writes) {
            self.state = State::WriteAborts(Box::new(writes));
            return Action::Effects(vec![call]);
        }
        let HookWrites {
            mut pass,
            conflicted,
            awaited_created,
            reload,
            end,
            ..
        } = writes;
        if let Some(end) = end {
            return self.record_unawaited(*pass, *end);
        }
        // The hooks' writes are made; the pass's other declarations wait.
        for hook in &mut pass.hooks {
            hook.create = None;
            hook.dispose = false;
            hook.awaited = false;
        }
        if reload || conflicted || awaited_created {
            self.pass = Some(*pass);
            // The workflow sees the conflict, or the creation it waits on,
            // in this delivery, after a read of a log the World already
            // held the creation in.
            if reload {
                return self.read_run();
            }
            return self.begin_pass(now);
        }
        self.declare_calls(now, *pass)
    }

    /// Appends the `hook_received` of a resume carried on the message, as
    /// the SDK does for older producers, unless the log holds it, then
    /// starts the pass. Its time is the resume ID's.
    pub(super) fn resume_hook(&mut self, now: Timestamp) -> Action {
        let Some(input) = &self.message.hook_input else {
            return self.begin_pass(now);
        };
        let held = self.log.events.iter().any(|event| {
            matches!(event.kind, EventKind::HookReceived(_))
                && event.resume_id.as_deref() == Some(input.resume_id.as_str())
        });
        if held {
            return self.begin_pass(now);
        }
        let event = NewEvent {
            kind: EventKind::HookReceived(HookReceivedData {
                payload: Some(input.payload.clone()),
                token: input.token.clone(),
                ..Default::default()
            }),
            correlation_id: input.hook_id.as_str().to_owned(),
            occurred_at: ulid_time(&input.resume_id).map(Timestamp),
            consumed_through: None,
            spec_version: crate::protocol::SPEC_VERSION,
        };
        // A carried resume is written before the replay, so before any
        // outcome the workflow takes ahead of its write.
        let mut call = self.event_call(event);
        if let WorldCall::EventsCreate(create) = &mut call {
            create.options.resume_id = Some(input.resume_id.clone());
            create.options.resume_payload_digest = Some(input.payload_digest.clone());
        }
        self.state = State::ResumeHook;
        Action::Effects(vec![call])
    }

    /// Takes the result of a carried resume's `hook_received`. A hook or
    /// run that is gone leaves nothing to do; any other refusal retries the
    /// delivery.
    pub(super) fn hook_resumed(
        &mut self,
        now: Timestamp,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        match result {
            Some(Ok(WorldResult::Event(result))) => {
                self.merge(*result);
                self.begin_pass(now)
            }
            Some(Err(error))
                if error.sentinel == HOOK_NOT_FOUND || error.sentinel == RUN_EXPIRED =>
            {
                Action::Done(DeliveryOutcome::Ack)
            }
            Some(Err(error)) if error.sentinel == IN_BAND_SUPERSEDED => self.superseded(&error),
            Some(Err(error)) => retry_call("events.create", &error),
            _ => retry("events.create returned no event"),
        }
    }

    /// Takes the result of a hook write.
    pub(super) fn hook_written(
        &mut self,
        now: Timestamp,
        mut writes: HookWrites,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        // The write just made: a disposal is the previous hook's.
        let creating = writes.disposing;
        let index = if creating {
            writes.next
        } else {
            writes.next - 1
        };
        let id = writes.pass.hooks[index].id.0.clone();
        match result {
            Some(Ok(WorldResult::Event(result))) => {
                let claimed_from = match &result.appended().kind {
                    EventKind::HookCreated(data) => data.force_claimed_from.clone(),
                    _ => None,
                }
                .or_else(|| {
                    result
                        .hook
                        .as_ref()
                        .and_then(|hook| hook.claimed_from.clone())
                });
                if matches!(result.appended().kind, EventKind::HookConflict(_)) {
                    writes.skipped.insert(id);
                    writes.conflicted = true;
                } else if creating && writes.pass.hooks[index].awaited {
                    writes.awaited_created = true;
                }
                self.merge(*result);
                if creating && let Some(from) = claimed_from {
                    let own = self.run().run_id.clone();
                    let sent = VictimWake {
                        hook_id: writes.pass.hooks[index].id.0.clone(),
                        victim: from.run_id.clone(),
                        again: false,
                    };
                    let prefix = delivery_prefix(&self.start);
                    if let Some(call) = wake(prefix, &own, &sent.hook_id, &from) {
                        self.state = State::WakeVictims {
                            writes: Box::new(writes),
                            wakes: vec![sent],
                        };
                        return Action::Effects(vec![call]);
                    }
                    if from.run_id != own {
                        let record = LogRecord::new(
                            LogLevel::Warn,
                            "Force-claimed a hook from a run whose workflow name is unknown; not waking it",
                        )
                        .with("workflowRunId", own.0)
                        .with("victimRunId", from.run_id.0.clone());
                        self.log(record);
                    }
                    self.log_victim(&sent, "skipped");
                }
            }
            // As the SDK's hook writes: a creation the World already holds
            // stands, one refused because the run ended is skipped, and one
            // the World finds invalid fails the run. A disposal the World
            // already holds, of a run that ended or of a hook it no longer
            // has, is done.
            Some(Err(error)) if creating && error.sentinel == ENTITY_CONFLICT => {
                self.log_hook_conflict("Hook already exists, continuing", None, &error);
                if writes.pass.hooks[index].awaited {
                    writes.reload = true;
                }
            }
            Some(Err(error)) if creating && error.sentinel == RUN_EXPIRED => {
                let message = "Workflow run already completed, skipping hook";
                self.log_hook_conflict(message, None, &error);
                writes.skipped.insert(id);
            }
            Some(Err(error)) if creating && validation_failure(&error) => {
                if writes.end.is_some() {
                    let message = fatal_validation("createHook", &error).message;
                    return self.hook_drain_failed(now, writes, message);
                }
                return self.fail_run(fatal_validation("createHook", &error), USER_ERROR);
            }
            Some(Err(error))
                if !creating
                    && (run_ended(&error)
                        || error.code == crate::protocol::world::WorldErrorCode::NotFound) =>
            {
                let message = match error.sentinel.as_str() {
                    ENTITY_CONFLICT => "Hook already disposed, skipping duplicate disposal",
                    RUN_EXPIRED => "Workflow run already completed, skipping hook disposal",
                    _ => "Hook not found for disposal, continuing",
                };
                self.log_hook_conflict(message, Some(&id), &error);
            }
            Some(Err(error)) if writes.end.is_some() && error.sentinel != IN_BAND_SUPERSEDED => {
                return self.hook_drain_failed(now, writes, error.message);
            }
            Some(Err(error)) => return self.refused("events.create", &error),
            _ => return retry("events.create returned no event"),
        }
        self.write_hooks(now, writes)
    }

    /// Logs that the World refused a hook's write, which the delivery goes
    /// on from. The SDK's QuickJS engine logs none.
    fn log_hook_conflict(&mut self, message: &str, id: Option<&str>, error: &WorldError) {
        if self.sandboxed() {
            return;
        }
        match id {
            Some(id) => self.log_conflict(message, id, error),
            None => self.info(
                message,
                vec![
                    ("workflowRunId", self.message.run_id.0.clone().into()),
                    ("message", error.message.clone().into()),
                ],
            ),
        }
    }

    /// Checks a hook the replay reached against the log's events for its
    /// ID: their type and the token they name. Returns the divergence.
    fn check_hook(&mut self, index: usize, id: &HookId, token: &str) -> Option<CommandReply> {
        let mut found = None;
        for (at, event) in self.log.events.iter().enumerate().skip(index) {
            if event.correlation_id != id.0 {
                continue;
            }
            let recorded = match &event.kind {
                EventKind::HookCreated(data) => Some(&data.token),
                EventKind::HookConflict(data) => Some(&data.token),
                EventKind::HookReceived(data) => Some(&data.token),
                EventKind::HookDisposed(data) => data.as_ref().map(|data| &data.token),
                kind => {
                    found = Some((
                        at,
                        format!(
                            "Replay divergence: Unexpected event type for hook {} (token: {token}) \"{}\"",
                            id.0,
                            event_type_name(kind)
                        ),
                    ));
                    break;
                }
            };
            if let Some(recorded) = recorded.filter(|recorded| !recorded.is_empty())
                && recorded != token
            {
                found = Some((
                    at,
                    format!(
                        "Replay divergence: hook event {} for {} belongs to token \"{recorded}\", but the current hook consumer expects \"{token}\"",
                        event_type_name(&event.kind),
                        id.0
                    ),
                ));
                break;
            }
            if matches!(event.kind, EventKind::HookDisposed(_)) {
                break;
            }
        }
        let (at, message) = found?;
        Some(self.diverge(at, message))
    }

    /// Returns the run's start hook, which its creation claimed, with its
    /// ID: as the SDK's `resolveRunStartHook`, the first of the log's
    /// creation of the run, the message's run input and the run that has
    /// it, with a retention only a later one records. A log read after a
    /// checkpoint lacks the run's creation.
    pub(super) fn start_hook(&self) -> Option<(HookId, StartHook)> {
        let input = self.message.run_input.as_ref();
        let mut sources = [
            self.log.creation().and_then(|run| run.start_hook.as_ref()),
            input.and_then(|input| input.start_hook.as_ref()),
            self.run().start_hook.as_ref(),
        ]
        .into_iter()
        .flatten();
        let mut hook = sources.next()?.clone();
        for source in sources.filter(|source| source.token == hook.token) {
            hook.token_retention_until =
                hook.token_retention_until.or(source.token_retention_until);
        }
        let run_id = &self.run().run_id.0;
        let id = HookId(format!(
            "hook_{}",
            run_id.strip_prefix("wrun_").unwrap_or(run_id)
        ));
        Some((id, hook))
    }
}

/// A rejection of a command: the SDK's error of class `name` with
/// `message`, and the check's `code` and `fields` for hosts that word it
/// with their own API names.
pub(crate) fn rejected(
    name: ErrorClass,
    code: &str,
    message: String,
    fields: Vec<(&str, JsonValue)>,
) -> CommandReply {
    CommandReply::Rejected {
        message,
        name,
        code: code.to_owned(),
        fields: fields
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    }
}

/// Reports whether a hook after `index` with the same token is created, so
/// the disposal at `index` must land for it to claim the token.
fn later_claim(pass: &Pass, index: usize) -> bool {
    let token = &pass.hooks[index].token;
    pass.hooks[index + 1..]
        .iter()
        .any(|hook| hook.create.is_some() && hook.token == *token)
}

/// Returns the message that wakes the run a forced claim took a token from,
/// so it reads the loss while it runs. A run of unknown workflow is not
/// woken.
fn wake(prefix: &str, own: &RunId, hook_id: &str, from: &HookForceClaim) -> Option<WorldCall> {
    if from.run_id == *own || from.workflow_name.is_empty() {
        return None;
    }
    let spec_version = from
        .run_spec_version
        .unwrap_or(crate::protocol::SPEC_VERSION_LEGACY);
    Some(WorldCall::Queue(Box::new(run_queue_input(
        prefix,
        &from.workflow_name,
        WorkflowInvokePayload {
            run_id: from.run_id.clone(),
            run_spec_version: spec_version,
            ..Default::default()
        },
        QueueOptions {
            deployment_id: from.deployment_id.clone(),
            // A run before the single orchestrator takes one wake per claim.
            idempotency_key: if spec_version < crate::protocol::SPEC_VERSION {
                format!("hook-force-claim-{hook_id}")
            } else {
                String::new()
            },
            spec_version: Some(spec_version),
            ..Default::default()
        },
    ))))
}

/// The SDK's `startHookOptionsError`: what its `createHook()` throws when it
/// opens the run's start hook with options only `start()` can set.
fn start_hook_options_error(rejected: &[&str]) -> String {
    let names = rejected
        .iter()
        .map(|name| format!("`{name}`"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "`createHook()` was called with this run's start token and {names}, but the start Hook was already created by `start()`, so they cannot apply. Set `metadata` and `minRetention` on `start(workflow, args, {{ hook }})` instead; `isWebhook` and `experimental_force` are not available for a start Hook."
    )
}
