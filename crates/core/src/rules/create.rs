//! `events.create`: what one event's write checks and changes, as
//! `@workflow/world-local`'s `storage/events-storage.ts` decides it.
//!
//! A create reads the records it checks the write against, appends its
//! events at the next slots of the run's log, and updates the run, step,
//! wait, hook, rate limit and lock records that follow from them.

use std::collections::BTreeMap;

use crate::protocol::entities::{
    AttributeChange, Hook, HookForceClaim, Run, StartHook, Step, Wait,
};
use crate::protocol::event::{
    CreateEventRequest, Event, EventKind, EventType, HookConflictData, HookCreatedData,
    HookDisposedData, LockAcquiredData, LockCreatedData, LockReleasedData, RateAcquiredData,
    RateCreatedData, RateFailedData, RunCreatedData, StepCreatedData,
};
use crate::protocol::ids::{EventId, HookId, RunId, StepId};
use crate::protocol::payload::Payload;
use crate::protocol::rules::{
    HookDisposal, HookResume, LockCallClosed, LockCallRecord, LockClosedReason, LockKeyState,
    LockWake, RulesLimits, RulesRead, RulesWrite, RunRecord, StartHookRejection, TokenOwner,
};
use crate::protocol::status::{Status, WaitStatus};
use crate::protocol::time::Timestamp;
use crate::protocol::world::{EventResult, LockHandoff, WorldError};
use crate::protocol::{SPEC_VERSION_LOCKS, SPEC_VERSION_RATE_LIMITS};

use super::locks::{self, CallRef, CallState, ClosedCall, LockCall, ReleaseResult};
use super::rates::{self, RateCall, RateDecision, Wake};
use super::tx::{Fail, Result, Tx};
use super::{
    IN_BAND_SEQ_AT_RUN_CREATION, SPEC_VERSION_MAX_SUPPORTED, attributes, errors, ran_purge,
    resume_context, retention, run_without_payloads, ulid,
};

/// The first spec version whose runs have a single orchestrator.
const SPEC_VERSION_SINGLE_ORCHESTRATOR: u32 = 9;
/// The first spec version a running victim reads a forced hook claim on.
const SPEC_VERSION_SUPPORTS_HOOK_FORCE_CLAIM: u32 = 8;
const DAY_MS: i64 = 24 * 60 * 60 * 1000;

/// How a write is fenced and what it reports.
#[derive(Clone, Debug, Default)]
pub(crate) struct Params {
    pub(crate) in_band: bool,
    pub(crate) expected_seq_in_band: Option<u64>,
    pub(crate) occurred_at: Option<Timestamp>,
    pub(crate) event_count: Option<u64>,
    pub(crate) resume_id: Option<String>,
    pub(crate) resume_payload_digest: Option<String>,
    /// Answers a `run_started` that starts its run with the run's log, as
    /// world-local's preload does unless the writer asks for `skipPreload`.
    pub(crate) preload: bool,
}

/// What a create wrote.
#[derive(Default)]
pub(crate) struct Created {
    /// The event, or none for a `run_started` of a running run.
    event: Option<Event>,
    run: Option<Run>,
    step: Option<Step>,
    hook: Option<Hook>,
    wait: Option<Wait>,
    step_created: bool,
    max_events: Option<u32>,
    lock_handoffs: Vec<LockHandoff>,
    /// Reports that the run this create ended still holds records to
    /// release.
    pub(crate) reclaim_pending: bool,
    /// When `runs.expire` first has something to do for the run this
    /// create ended ([`retention::next_due`]).
    pub(crate) expire_at: Option<Timestamp>,
    /// The run's log a `run_started` preloads, or the events the writer
    /// skipped over.
    events: Vec<Event>,
    has_more: bool,
    /// The cursor past the events a `run_started` preloads.
    cursor: Option<String>,
    /// The slots an in-band write allocated.
    allocated: Option<u64>,
}

impl Created {
    /// The call's answer: a `run_started` of a running run, which wrote no
    /// event, answers `run_already_started`.
    pub(crate) fn into_result(self, run_id: &str) -> std::result::Result<EventResult, WorldError> {
        let Some(event) = self.event else {
            return Err(errors::run_already_started(run_id));
        };
        Ok(EventResult {
            event: Some(event),
            events: self.events,
            has_more: self.has_more,
            cursor: self.cursor,
            run: self.run,
            step: self.step,
            hook: self.hook,
            wait: self.wait,
            step_created: self.step_created,
            allocated: self.allocated,
            max_events: self.max_events,
            lock_handoffs: self.lock_handoffs,
            lock_tick: None,
        })
    }
}

/// One create, fenced when it is an in-band write.
pub(crate) fn create(
    tx: &mut Tx<'_>,
    run_id: &str,
    new: CreateEventRequest,
    params: &Params,
) -> Result<Created> {
    validate_request(tx, run_id, &new)?;
    let creates_run = matches!(new.kind, EventKind::RunCreated(_));
    let fenced = params.in_band && !creates_run;
    if fenced {
        check_fence(tx, run_id, params.expected_seq_in_band)?;
    }
    let seq_before = if fenced { tx.top_seq(run_id)? } else { 0 };
    let mut created = create_in_transaction(tx, run_id, new, params)?;
    if fenced {
        let allocated = u64::from(tx.top_seq(run_id)? > seq_before);
        if allocated > 0 {
            tx.advance_in_band(run_id)?;
        }
        created.allocated = Some(allocated);
    }
    preload(tx, &mut created, run_id, params)?;
    report_skipped(tx, &mut created, params)?;
    Ok(created)
}

/// Refuses an in-band write whose expected count is not the run's.
pub(crate) fn check_fence(tx: &mut Tx<'_>, run_id: &str, expected: Option<u64>) -> Result<()> {
    let Some(expected) = expected else {
        return Err(errors::world_error(
            400,
            "",
            format!(
                "An in-band write to run {run_id} must carry a nonnegative integer expectedSeqInBand"
            ),
        )
        .into());
    };
    let current = tx
        .run(run_id)?
        .map_or(IN_BAND_SEQ_AT_RUN_CREATION, |record| record.seq_in_band);
    if current != expected {
        return Err(errors::in_band_superseded(run_id, expected, current).into());
    }
    Ok(())
}

/// The body of one create.
fn create_in_transaction(
    tx: &mut Tx<'_>,
    run_id: &str,
    new: CreateEventRequest,
    params: &Params,
) -> Result<Created> {
    let at = match params.occurred_at {
        Some(occurred_at) if params.in_band => occurred_at,
        _ => tx.now,
    };
    let CreateEventRequest {
        kind,
        correlation_id,
        spec_version,
        consumed_through,
        ..
    } = new;
    // How far a run-ahead write was consumed, which replays read back.
    let consumed_through = consumed_through.filter(|_| params.in_band);
    if matches!(kind, EventKind::RunCreated(_))
        && let Err(message) = ulid::validate_run_id(run_id, tx.now)
    {
        let starts_hook = matches!(&kind, EventKind::RunCreated(data) if data.start_hook.is_some());
        return Err(if starts_hook {
            errors::start_hook_rejected(message)
        } else {
            errors::plain_world_error(message)
        }
        .into());
    }
    let mut handoffs: Vec<LockHandoff> = Vec::new();
    let mut reclaim_pending = false;
    let skips_run_validation = matches!(
        kind,
        EventKind::StepCompleted(_) | EventKind::StepRetrying(_)
    );
    let mut current: Option<RunRecord> =
        if matches!(kind, EventKind::RunCreated(_)) || skips_run_validation {
            None
        } else {
            tx.get_run(run_id)?
        };

    // Resilient start: a run_started carrying the run's creation data
    // creates a run whose run_created never landed, with an ID run_created
    // would accept.
    let mut step_created_lazily = false;
    if let (EventKind::RunStarted(Some(seed)), None) = (&kind, &current)
        && !seed.deployment_id.is_empty()
        && !seed.workflow_name.is_empty()
    {
        // A start hook's admission checks the ID itself.
        if seed.start_hook.is_none()
            && let Err(message) = ulid::validate_run_id(run_id, tx.now)
        {
            return Err(if too_old(run_id, tx.now) {
                errors::run_expired(message)
            } else {
                errors::plain_world_error(message)
            }
            .into());
        }
        check_attributes(&seed.attributes, None, seed.allow_reserved_attributes)?;
        // The run is created at the World's clock, as a run_created is: the
        // writer's occurredAt dates its run_started, which starts the run no
        // earlier than its creation.
        let created = build_run(run_id, seed, spec_version, tx.now);
        let write = |tx: &mut Tx<'_>| -> Result<Option<Event>> {
            tx.insert_run(created.clone());
            write_start_hook(tx, &created);
            tx.append(run_created_event(&created, seed, tx.now))?;
            Ok(None)
        };
        match &seed.start_hook {
            Some(start_hook) => {
                admit_start_hook(tx, run_id, start_hook, write)?;
            }
            None => {
                write(tx)?;
            }
        }
        current = tx.get_run(run_id)?;
    }

    if current.is_none()
        && matches!(
            kind,
            EventKind::RunCompleted(_)
                | EventKind::RunFailed(_)
                | EventKind::AttrSet(_)
                | EventKind::RunStarted(_)
                | EventKind::RunCancelled(_)
        )
    {
        return Err(errors::run_not_found(run_id).into());
    }
    let run: Option<Run> = current.as_ref().map(|record| record.run.clone());
    if let Some(run) = &run
        && run.spec_version > SPEC_VERSION_MAX_SUPPORTED
    {
        return Err(errors::run_not_supported(run.spec_version, SPEC_VERSION_MAX_SUPPORTED).into());
    }
    let run_spec = run.as_ref().map_or(0, |run| run.spec_version);

    let creates_child = match &kind {
        EventKind::StepCreated(_)
        | EventKind::HookCreated(_)
        | EventKind::WaitCreated(_)
        | EventKind::RateCreated(_)
        | EventKind::LockCreated(_) => true,
        EventKind::StepStarted(data) => !data.step_name.is_empty() && data.input.is_some(),
        _ => false,
    };
    let lazy_step_start = creates_child && matches!(kind, EventKind::StepStarted(_));
    // A single-orchestrator run records an inline step's creation on its
    // step_started alone.
    let creation_on_start = lazy_step_start && run_spec >= SPEC_VERSION_SINGLE_ORCHESTRATOR;

    // Terminal run.
    if let Some(run) = run.as_ref().filter(|run| run.status.is_terminal()) {
        let status = errors::status_name(run.status);
        if matches!(kind, EventKind::RunCancelled(_)) && run.status == Status::Cancelled {
            // Idempotent: cancelling a cancelled run records the request.
            let stored = tx.append(Event {
                kind,
                correlation_id,
                ..event_at(run_id, at, spec_version)
            })?;
            return Ok(Created {
                event: Some(stored),
                run: Some(run.clone()),
                max_events: Some(max_events_for(run, tx)),
                ..Created::default()
            });
        }
        if matches!(kind, EventKind::RunStarted(_)) {
            return Err(errors::run_expired(format!(
                "Workflow run \"{run_id}\" is already in terminal state \"{status}\""
            ))
            .into());
        }
        let refusal = match &kind {
            EventKind::RunCompleted(_) | EventKind::RunFailed(_) | EventKind::RunCancelled(_) => {
                Some(format!(
                    "Cannot transition run from terminal state \"{status}\""
                ))
            }
            _ if creates_child => Some(format!(
                "Cannot create new entities on run in terminal state \"{status}\""
            )),
            EventKind::AttrSet(_) => Some(format!(
                "Cannot set attributes on run in terminal state \"{status}\""
            )),
            EventKind::RateAcquired(_) => Some(format!(
                "Cannot acquire a rate limit slot on run in terminal state \"{status}\""
            )),
            EventKind::LockAcquired(_) => Some(format!(
                "Cannot acquire a lock on run in terminal state \"{status}\""
            )),
            _ => None,
        };
        if let Some(message) = refusal {
            return Err(errors::entity_conflict(message).into());
        }
    }

    // Step ordering.
    let mut validated_step: Option<Step> = None;
    if matches!(
        kind,
        EventKind::StepStarted(_)
            | EventKind::StepCompleted(_)
            | EventKind::StepFailed(_)
            | EventKind::StepRetrying(_)
    ) && !correlation_id.is_empty()
    {
        validated_step = tx.get_step(run_id, &correlation_id)?;
        match &validated_step {
            None if !lazy_step_start => {
                return Err(errors::plain_world_error(format!(
                    "Step \"{correlation_id}\" not found"
                ))
                .into());
            }
            Some(_) if lazy_step_start => {
                // A lazy step_started is its step's exactly-once create claim.
                return Err(errors::entity_conflict(format!(
                    "Step \"{correlation_id}\" already created"
                ))
                .into());
            }
            Some(step) => {
                if matches!(
                    step.status,
                    Status::Completed | Status::Failed | Status::Cancelled
                ) {
                    return Err(errors::entity_conflict(format!(
                        "Cannot modify step in terminal state \"{}\"",
                        errors::status_name(step.status)
                    ))
                    .into());
                }
                // On a terminal run only a running step may still finish.
                if let Some(run) = run.as_ref().filter(|run| run.status.is_terminal()) {
                    let starting = matches!(kind, EventKind::StepStarted(_));
                    if step.status != Status::Running || starting {
                        return Err(errors::run_expired(format!(
                            "Cannot {} step on run in terminal state \"{}\"",
                            if starting {
                                "start"
                            } else {
                                "modify non-running"
                            },
                            errors::status_name(run.status)
                        ))
                        .into());
                    }
                }
            }
            None => {}
        }
    }

    // Hook existence.
    let mut existing_hook: Option<Hook> = None;
    if matches!(
        kind,
        EventKind::HookReceived(_) | EventKind::HookDisposed(_)
    ) && !correlation_id.is_empty()
    {
        let hook_id = correlation_id.as_str();
        if let (EventKind::HookReceived(_), Some(resume_id)) = (&kind, &params.resume_id)
            && let Some((committed_hook, committed_digest, committed_event)) =
                committed_resume(tx, run_id, resume_id)?
        {
            if committed_hook != hook_id {
                return Err(errors::entity_conflict(format!(
                    "hook_received resumeId \"{resume_id}\" already recorded for a different hook"
                ))
                .into());
            }
            if let (Some(asked), Some(recorded)) =
                (&params.resume_payload_digest, &committed_digest)
                && asked != recorded
            {
                return Err(errors::entity_conflict(format!(
                    "hook_received resumeId \"{resume_id}\" already recorded with a different payload"
                ))
                .into());
            }
            // The resume was accepted once: answer with its event.
            return Ok(Created {
                event: Some(committed_event),
                ..Created::default()
            });
        }
        if let EventKind::HookReceived(data) = &kind {
            refuse_disposed_hook_delivery(tx, hook_id, &data.token)?;
        }
        existing_hook = tx.get_hook(hook_id)?;
        if existing_hook
            .as_ref()
            .is_none_or(|hook| hook.run_id.0 != run_id)
        {
            return Err(errors::hook_not_found().into());
        }
        if matches!(kind, EventKind::HookReceived(_)) {
            let Some(run) = &run else {
                return Err(errors::run_not_found(run_id).into());
            };
            if run.status.is_terminal() {
                return Err(errors::run_expired(format!(
                    "Workflow run \"{run_id}\" is already in a terminal state"
                ))
                .into());
            }
        }
    }

    // Rate limit and lock calls, checked below the fence and the run's state
    // so a refused write reserves nothing.
    let gated = match &kind {
        EventKind::RateFailed(_) => {
            return Err(errors::world_error(
                400,
                "",
                "rate_failed is written only by the World".into(),
            )
            .into());
        }
        EventKind::LockFailed(_) => {
            return Err(errors::world_error(
                400,
                "",
                "lock_failed is written only by the World".into(),
            )
            .into());
        }
        EventKind::RateCreated(_) | EventKind::RateAcquired(_) => Some(SPEC_VERSION_RATE_LIMITS),
        EventKind::LockCreated(_) | EventKind::LockAcquired(_) | EventKind::LockReleased(_) => {
            Some(SPEC_VERSION_LOCKS)
        }
        _ => None,
    };
    if let Some(minimum) = gated {
        let event_type = kind.event_type().as_str();
        if run_spec < minimum {
            return Err(errors::world_error(
                400,
                "",
                format!(
                    "{event_type} can only be written to a run stamped at spec version {minimum} or later"
                ),
            )
            .into());
        }
        if !params.in_band {
            return Err(errors::world_error(
                400,
                "",
                format!("{event_type} is written only by the run's orchestrator (in-band)"),
            )
            .into());
        }
    }

    // A single-orchestrator run's waits are completed only by its
    // orchestrator.
    if matches!(kind, EventKind::WaitCompleted(_))
        && !params.in_band
        && run_spec >= SPEC_VERSION_SINGLE_ORCHESTRATOR
    {
        return Err(errors::world_error(
            409,
            "wait-completion-in-band-only",
            "On a single-orchestrator run, wait_completed is written only by the run's orchestrator. Wake the run instead; its orchestrator completes the wait.".into(),
        )
        .into());
    }

    // The event.
    let resume_id = match &kind {
        EventKind::HookReceived(_) => params.resume_id.clone(),
        _ => None,
    };
    let kind = match kind {
        // run_started's data bootstraps the resilient start; run_created
        // keeps it.
        EventKind::RunStarted(_) => EventKind::RunStarted(None),
        EventKind::RunCreated(mut data) => {
            if let Some(start_hook) = &mut data.start_hook {
                start_hook.hook_id = Some(HookId(start_hook_id(run_id)));
            }
            EventKind::RunCreated(data)
        }
        // A spec 8 lazy step_started's input belongs on the synthetic
        // step_created; its step name stays for replay.
        EventKind::StepStarted(mut data) if lazy_step_start && !creation_on_start => {
            let input = data.input.take();
            let lazy = EventKind::StepStarted(data);
            return finish_lazy_start(
                tx,
                run_id,
                lazy,
                input,
                correlation_id,
                at,
                spec_version,
                resume_id,
                validated_step,
            );
        }
        kind => kind,
    };
    let mut event = Event {
        kind,
        correlation_id,
        resume_id,
        consumed_through,
        ..event_at(run_id, at, spec_version)
    };

    let mut result_run: Option<Run> = None;
    let mut step: Option<Step> = None;
    let mut hook: Option<Hook> = None;
    let mut wait: Option<Wait> = None;
    let mut run_purged = false;
    let mut expire_at: Option<Timestamp> = None;

    let correlation_id = event.correlation_id.clone();
    match &mut event.kind {
        EventKind::RunCreated(data) => {
            check_attributes(&data.attributes, None, data.allow_reserved_attributes)?;
            let created = build_run(run_id, data, spec_version, at);
            if let Some(start_hook) = data.start_hook.clone() {
                let pending = event.clone();
                let admission = admit_start_hook(tx, run_id, &start_hook, |tx: &mut Tx<'_>| {
                    tx.insert_run(created.clone());
                    write_start_hook(tx, &created);
                    Ok(Some(tx.append(pending)?))
                })?;
                return match admission {
                    Admission::Existing(record) => {
                        let first = tx.get_event_at(run_id, 1)?;
                        let Some(first) =
                            first.filter(|event| matches!(event.kind, EventKind::RunCreated(_)))
                        else {
                            return Err(errors::plain_world_error(format!(
                                "Workflow run \"{run_id}\" has no run_created at its first position"
                            ))
                            .into());
                        };
                        Ok(Created {
                            event: Some(first),
                            max_events: Some(max_events_for(&record.run, tx)),
                            run: Some(record.run),
                            ..Created::default()
                        })
                    }
                    Admission::Created(committed) => Ok(Created {
                        event: committed,
                        max_events: Some(max_events_for(&created, tx)),
                        run: Some(created),
                        ..Created::default()
                    }),
                };
            }
            if tx.get_run_any_tag(run_id)?.is_some() {
                return Err(errors::entity_conflict(format!(
                    "Workflow run \"{run_id}\" already exists"
                ))
                .into());
            }
            tx.insert_run(created.clone());
            result_run = Some(created);
        }
        EventKind::RunStarted(_) => {
            let run = run.clone().expect("checked above");
            if run.status == Status::Running {
                // Idempotent: a concurrent invocation already started it.
                return Ok(Created {
                    max_events: Some(max_events_for(&run, tx)),
                    run: Some(run),
                    ..Created::default()
                });
            }
            // A writer's occurredAt can precede the run's creation: a
            // resilient start decides its run_started before it finds the
            // run. The run starts no earlier than it was created.
            let at = at.max(run.created_at);
            let started_at = run.started_at.unwrap_or(at);
            result_run = Some(lifecycle(
                tx,
                run_id,
                Run {
                    status: Status::Running,
                    output: None,
                    error: None,
                    completed_at: None,
                    started_at: Some(started_at),
                    updated_at: at,
                    ..run
                },
                &mut run_purged,
            )?);
        }
        EventKind::RunCompleted(_) | EventKind::RunFailed(_) | EventKind::RunCancelled(_) => {
            let run = run.clone().expect("checked above");
            let mut next = Run {
                output: None,
                error: None,
                completed_at: Some(at),
                updated_at: at,
                ..run
            };
            match &event.kind {
                EventKind::RunCompleted(data) => {
                    next.status = Status::Completed;
                    next.output = data.output.clone();
                }
                EventKind::RunFailed(data) => {
                    next.status = Status::Failed;
                    next.error = data.error.clone();
                    next.error_code = data.error_code.clone();
                }
                _ => next.status = Status::Cancelled,
            }
            let ended = lifecycle(tx, run_id, next, &mut run_purged)?;
            tx.clear_waits(run_id);
            reclaim_pending = release_ended_run(tx, run_id, &mut handoffs, false)?;
            expire_at = retention::next_due(tx, run_id, &ended, run_purged)?;
            result_run = Some(ended);
        }
        EventKind::AttrSet(data) => {
            let fresh = tx
                .get_run(run_id)?
                .map(|record| record.run)
                .ok_or_else(|| Fail::Refuse(errors::run_not_found(run_id)))?;
            check_attributes_changes(
                &data.changes,
                Some(&fresh.attributes),
                data.allow_reserved_attributes,
            )?;
            if !correlation_id.is_empty()
                && data.writer.kind == "workflow"
                && tx
                    .find_event(run_id, &correlation_id, EventType::AttrSet)?
                    .is_some()
            {
                return Err(errors::entity_conflict(format!(
                    "Attribute event \"{correlation_id}\" already exists"
                ))
                .into());
            }
            let mut updated = fresh;
            attributes::apply(&mut updated.attributes, &data.changes);
            updated.updated_at = at;
            tx.update_run(updated.clone())?;
            result_run = Some(updated);
        }
        EventKind::StepCreated(data) => {
            if tx.get_step(run_id, &correlation_id)?.is_some() {
                return Err(errors::entity_conflict(format!(
                    "Step \"{correlation_id}\" already created"
                ))
                .into());
            }
            let created = new_step(
                run_id,
                &correlation_id,
                &data.step_name,
                Some(data.input.clone()),
                at,
                spec_version,
            );
            tx.put_step(created.clone());
            step = Some(created);
        }
        EventKind::StepStarted(data) => {
            if validated_step.is_none() && lazy_step_start {
                // Spec 9 and later: the start records the creation.
                let created = new_step(
                    run_id,
                    &correlation_id,
                    &data.step_name,
                    data.input.clone(),
                    at,
                    spec_version,
                );
                tx.put_step(created.clone());
                validated_step = Some(created);
                step_created_lazily = true;
            }
            if let Some(validated) = validated_step.take() {
                step = Some(start_step(tx, validated, &correlation_id, at)?);
            }
        }
        EventKind::StepCompleted(data) => {
            if let Some(validated) = validated_step.take() {
                let completed = Step {
                    status: Status::Completed,
                    output: data.result.clone(),
                    completed_at: Some(at),
                    updated_at: at,
                    ..validated
                };
                tx.put_step(completed.clone());
                step = Some(completed);
            }
        }
        EventKind::StepFailed(data) => {
            if let Some(validated) = validated_step.take() {
                let failed = Step {
                    status: Status::Failed,
                    error: data.error.clone(),
                    completed_at: Some(at),
                    updated_at: at,
                    ..validated
                };
                tx.put_step(failed.clone());
                step = Some(failed);
            }
        }
        EventKind::StepRetrying(data) => {
            if let Some(validated) = validated_step.take() {
                let retrying = Step {
                    status: Status::Pending,
                    error: data.error.clone(),
                    retry_after: data.retry_after,
                    updated_at: at,
                    ..validated
                };
                tx.put_step(retrying.clone());
                step = Some(retrying);
            }
        }
        EventKind::HookCreated(data) => {
            let run = run
                .clone()
                .ok_or_else(|| Fail::Refuse(errors::run_not_found(run_id)))?;
            match create_hook(tx, &run, &correlation_id, data, at, spec_version)? {
                HookCreation::Conflict(conflict) => {
                    return Ok(Created {
                        event: Some(conflict),
                        ..Created::default()
                    });
                }
                HookCreation::Created(created) => hook = Some(created),
            }
        }
        EventKind::HookDisposed(_) => {
            let disposal = HookDisposal {
                run_id: RunId(run_id.into()),
                force_claimed_by: None,
            };
            if !tx.insert_disposal(&correlation_id, disposal)? {
                return Err(errors::entity_conflict(format!(
                    "Hook \"{correlation_id}\" already disposed"
                ))
                .into());
            }
            if let Some(existing) = &existing_hook {
                tx.release_token(&existing.token, &existing.hook_id.0)?;
            }
            tx.delete_hook(&correlation_id);
        }
        EventKind::WaitCreated(data) => {
            if tx.get_wait(run_id, &correlation_id)?.is_some() {
                return Err(errors::entity_conflict(format!(
                    "Wait \"{correlation_id}\" already exists"
                ))
                .into());
            }
            let created = Wait {
                wait_id: format!("{run_id}-{correlation_id}"),
                run_id: RunId(run_id.into()),
                status: WaitStatus::Waiting,
                resume_at: Some(data.resume_at),
                completed_at: None,
                created_at: at,
                updated_at: at,
                spec_version,
            };
            tx.put_wait(&correlation_id, created.clone());
            wait = Some(created);
        }
        EventKind::WaitCompleted(_) => {
            let Some(existing) = tx.get_wait(run_id, &correlation_id)? else {
                return Err(errors::plain_world_error(format!(
                    "Wait \"{correlation_id}\" not found"
                ))
                .into());
            };
            if existing.status == WaitStatus::Completed {
                return Err(errors::entity_conflict(format!(
                    "Wait \"{correlation_id}\" already completed"
                ))
                .into());
            }
            let completed = Wait {
                status: WaitStatus::Completed,
                completed_at: Some(at),
                updated_at: at,
                ..existing
            };
            tx.put_wait(&correlation_id, completed.clone());
            wait = Some(completed);
        }
        EventKind::RateCreated(data) => {
            // One call is one rate_created request.
            if tx.has_correlation_event_after(run_id, &correlation_id, 0)? {
                return Err(errors::entity_conflict(format!(
                    "Rate limit call \"{correlation_id}\" already exists"
                ))
                .into());
            }
            rates::check_key_allowed(&data.key, data.allow_reserved_key)
                .map_err(|message| errors::world_error(400, "", message))?;
            let data = data.clone();
            event.kind = decide_rate_created(tx, at, data, 0)?;
        }
        EventKind::RateAcquired(data) => {
            let data = data.clone();
            event.kind = acquire_rate(tx, run_id, at, &correlation_id, data)?;
        }
        EventKind::LockCreated(data) => {
            // One call is one lock_created request.
            if tx.has_correlation_event_after(run_id, &correlation_id, 0)? {
                return Err(errors::entity_conflict(format!(
                    "Lock call \"{correlation_id}\" already exists"
                ))
                .into());
            }
            let data = data.clone();
            let run = run.clone().expect("checked above");
            event.kind = decide_lock_created(tx, &run, &correlation_id, data, &mut handoffs)?;
        }
        EventKind::LockAcquired(data) => {
            let data = data.clone();
            let run = run.clone().expect("checked above");
            event.kind = acquire_lock(tx, &run, &correlation_id, data, &mut handoffs)?;
        }
        EventKind::LockReleased(data) => {
            let data = data.clone();
            event.kind = release_lock(tx, run_id, &correlation_id, data, &mut handoffs)?;
        }
        _ => {}
    }

    let stored = tx.append(event)?;
    if let (EventKind::HookReceived(_), Some(resume_id)) = (&stored.kind, &params.resume_id) {
        tx.put_resume(
            run_id,
            resume_id,
            HookResume {
                hook_id: HookId(stored.correlation_id.clone()),
                slot: stored.event_id.slot().unwrap_or_default(),
                payload_digest: params.resume_payload_digest.clone(),
            },
        );
    }

    let mut reported = stored;
    if run_purged {
        tx.purge_run(run_id, false)?;
    } else if let Some(written) = &step
        && matches!(
            reported.kind,
            EventKind::StepCompleted(_) | EventKind::StepFailed(_) | EventKind::StepRetrying(_)
        )
        && run_for_late_step_check(tx, run.as_ref(), run_id)?
            .is_some_and(|run| ran_purge(&run, tx.now))
    {
        // A step still running when its run's data was deleted: what it
        // wrote is deleted too.
        let slot = reported.event_id.slot().unwrap_or_default();
        let scrubbed = Step {
            output: None,
            error: None,
            ..written.clone()
        };
        tx.put_step(scrubbed.clone());
        tx.purge(RulesWrite::PurgeStepWrite {
            run_id: RunId(run_id.into()),
            step_id: written.step_id.clone(),
            slot,
        });
        step = Some(scrubbed);
        scrub_event(&mut reported);
    }

    let hook = match hook {
        Some(hook) => Some(with_context(tx, hook)?),
        None => None,
    };
    Ok(Created {
        event: Some(reported),
        max_events: result_run.as_ref().map(|run| max_events_for(run, tx)),
        run: result_run,
        step,
        hook,
        wait,
        step_created: step_created_lazily,
        lock_handoffs: handoffs,
        reclaim_pending,
        expire_at,
        ..Created::default()
    })
}

/// A run's lifecycle write: the run as `next` says, with its stored
/// attributes, and without its payloads when it ends with zero retention.
/// A run that ends otherwise under `dataRetentionMs` takes its `expiredAt`
/// that long after its end.
fn lifecycle(tx: &mut Tx<'_>, run_id: &str, next: Run, run_purged: &mut bool) -> Result<Run> {
    let fresh = tx.get_run(run_id)?.map(|record| record.run);
    let mut updated = next;
    if let Some(fresh) = fresh {
        updated.attributes = fresh.attributes;
    }
    if updated.status.is_terminal() && attributes::purges_on_finish(&updated.attributes) {
        updated = run_without_payloads(updated, tx.now);
        *run_purged = true;
    } else if updated.status.is_terminal()
        && updated.expired_at.is_none()
        && let Some(retention) = tx.limits.data_retention_ms
    {
        let ended_at = updated.completed_at.unwrap_or(updated.updated_at);
        updated.expired_at = Some(Timestamp(ended_at.0.saturating_add(ms(retention))));
    }
    tx.update_run(updated.clone())?;
    Ok(updated)
}

/// A spec 8 lazy step_started: the step and its synthetic step_created,
/// then the start.
#[allow(clippy::too_many_arguments)]
fn finish_lazy_start(
    tx: &mut Tx<'_>,
    run_id: &str,
    kind: EventKind,
    input: Option<Payload>,
    correlation_id: String,
    at: Timestamp,
    spec_version: u32,
    resume_id: Option<String>,
    validated_step: Option<Step>,
) -> Result<Created> {
    let step_name = match &kind {
        EventKind::StepStarted(data) => data.step_name.clone(),
        _ => String::new(),
    };
    let mut step = validated_step;
    if step.is_none() {
        let created = new_step(
            run_id,
            &correlation_id,
            &step_name,
            input.clone(),
            at,
            spec_version,
        );
        tx.put_step(created.clone());
        tx.append(Event {
            kind: EventKind::StepCreated(StepCreatedData {
                step_name,
                input: input.unwrap_or_default(),
                ..StepCreatedData::default()
            }),
            correlation_id: correlation_id.clone(),
            ..event_at(run_id, at, spec_version)
        })?;
        step = Some(created);
    }
    let started = match step {
        Some(step) => Some(start_step(tx, step, &correlation_id, at)?),
        None => None,
    };
    let stored = tx.append(Event {
        kind,
        correlation_id,
        resume_id,
        ..event_at(run_id, at, spec_version)
    })?;
    Ok(Created {
        event: Some(stored),
        step: started,
        step_created: true,
        ..Created::default()
    })
}

/// A step_started's step, refused while its retry is not due.
fn start_step(tx: &mut Tx<'_>, step: Step, correlation_id: &str, at: Timestamp) -> Result<Step> {
    if let Some(retry_after) = step.retry_after
        && retry_after > tx.now
    {
        return Err(errors::too_early(
            format!(
                "Cannot start step \"{correlation_id}\": retryAfter timestamp has not been reached yet"
            ),
            ceil_div(retry_after.0 - tx.now.0, 1000) as u64,
        )
        .into());
    }
    let started = Step {
        status: Status::Running,
        started_at: Some(step.started_at.unwrap_or(at)),
        attempt: step.attempt + 1,
        retry_after: None,
        updated_at: at,
        ..step
    };
    tx.put_step(started.clone());
    Ok(started)
}

/// The run, for the late-step check: read only when it is terminal.
fn run_for_late_step_check(tx: &Tx<'_>, run: Option<&Run>, run_id: &str) -> Result<Option<Run>> {
    if let Some(run) = run {
        return Ok(Some(run.clone()));
    }
    Ok(tx
        .run(run_id)?
        .filter(|record| record.run.status.is_terminal())
        .map(|record| record.run.clone()))
}

/// Checks a request without the World's records.
fn validate_request(tx: &Tx<'_>, run_id: &str, new: &CreateEventRequest) -> Result<()> {
    let days = tx.limits.hook_retention_days;
    let limit_ms = (days * DAY_MS as f64) as i64;
    let limit_message =
        || format!("Hook minimum retention cannot exceed {days} days in the Local World.");
    match &new.kind {
        EventKind::HookCreated(data) => {
            if data
                .token_retention_until
                .is_some_and(|until| until.0 > tx.now.0 + limit_ms)
            {
                return Err(errors::world_error(400, "", limit_message()).into());
            }
            if is_start_hook_id(run_id, &new.correlation_id) {
                return Err(errors::world_error(
                    400,
                    "",
                    format!(
                        "Hook id \"{}\" is the start Hook of workflow run \"{run_id}\" and is created by its admission",
                        new.correlation_id
                    ),
                )
                .into());
            }
        }
        EventKind::RunCreated(data) | EventKind::RunStarted(Some(data))
            if data
                .start_hook
                .as_ref()
                .and_then(|hook| hook.token_retention_until)
                .is_some_and(|until| until.0 > tx.now.0 + limit_ms) =>
        {
            return Err(errors::start_hook_rejected(limit_message()).into());
        }
        _ => {}
    }
    if !run_id.is_empty() {
        errors::check_id("runId", run_id)?;
    }
    if !new.correlation_id.is_empty() {
        errors::check_id("correlationId", &new.correlation_id)?;
    }
    Ok(())
}

/// Adds the run's log to a `run_started` that started its run, a page of at
/// most the World's `maxEvents`, as world-local's preload: the writer
/// replays from it without reading the log.
fn preload(tx: &Tx<'_>, created: &mut Created, run_id: &str, params: &Params) -> Result<()> {
    let started = created
        .event
        .as_ref()
        .is_some_and(|event| event.kind.event_type() == EventType::RunStarted);
    if !params.preload || !started || created.run.is_none() {
        return Ok(());
    }
    // The slots `preload_read` names.
    let before = u64::from(tx.limits.max_events) + 1;
    created.events = tx.events_between(run_id, 0, before)?;
    created.cursor = preload_cursor(&created.events);
    created.has_more = tx.top_seq(run_id)? >= before;
    Ok(())
}

/// The cursor past a preload's events, as the Worlds' `events.list` names it.
pub(crate) fn preload_cursor(events: &[Event]) -> Option<String> {
    let last = events.last()?;
    Some(format!("key:{}", last.event_id.0))
}

/// The read of a `run_started`'s preload: the run's first `maxEvents`
/// slots, which the rules prefetch with the run.
pub(crate) fn preload_read(run_id: &RunId, limits: &RulesLimits) -> RulesRead {
    RulesRead::Events {
        run_id: run_id.clone(),
        after: 0,
        before: u64::from(limits.max_events) + 1,
    }
}

/// Adds the events a writer skipped over: those between its `event_count`
/// and the slot its write landed on.
fn report_skipped(tx: &Tx<'_>, created: &mut Created, params: &Params) -> Result<()> {
    let (Some(asked_for), Some(event)) = (params.event_count, &created.event) else {
        return Ok(());
    };
    let Some(committed) = event.event_id.slot() else {
        return Ok(());
    };
    if asked_for < 1 || committed <= asked_for + 1 {
        return Ok(());
    }
    let events = tx.events_between(&event.run_id.0, asked_for, committed)?;
    created.has_more = (events.len() as u64) < committed - asked_for - 1;
    created.events = events;
    Ok(())
}

// --------------------------------------------------------------- hooks

/// Whether a token's owner has let go of it: its hook was disposed, its run
/// is gone, or its run ended and the token's retention is over.
fn token_releasable(tx: &Tx<'_>, owner: &TokenOwner) -> Result<bool> {
    if tx.get_disposal(&owner.hook_id.0)?.is_some() {
        return Ok(true);
    }
    let Some(owner_run) = tx.get_run_any_tag(&owner.run_id.0)? else {
        return Ok(true);
    };
    if !owner_run.run.status.is_terminal() {
        return Ok(false);
    }
    Ok(owner.retention_until.is_none_or(|until| until <= tx.now))
}

/// Drops a released owner's token and its retained hook.
fn release_owner(tx: &mut Tx<'_>, token: &str, owner: &TokenOwner) -> Result<()> {
    tx.release_token(token, &owner.hook_id.0)?;
    if tx
        .get_hook(&owner.hook_id.0)?
        .is_some_and(|hook| hook.token == token)
    {
        tx.delete_hook(&owner.hook_id.0);
    }
    Ok(())
}

/// A resume already accepted: its hook, payload digest and event.
fn committed_resume(
    tx: &Tx<'_>,
    run_id: &str,
    resume_id: &str,
) -> Result<Option<(String, Option<String>, Event)>> {
    let Some(resume) = tx.get_resume(run_id, resume_id)? else {
        return Ok(None);
    };
    Ok(tx
        .get_event_at(run_id, resume.slot)?
        .map(|event| (resume.hook_id.0, resume.payload_digest, event)))
}

/// Refuses a `hook_received` to a disposed hook: not found, or, when
/// another run took its token, a redirect to the token's owner. A delivery
/// without a token is redirected by the token its `hook_disposed` names.
fn refuse_disposed_hook_delivery(tx: &Tx<'_>, hook_id: &str, token: &str) -> Result<()> {
    let Some(disposal) = tx.get_disposal(hook_id)? else {
        return Ok(());
    };
    if let Some(claimed) = disposal.force_claimed_by {
        let disposed = if token.is_empty() {
            tx.find_event(&disposal.run_id.0, hook_id, EventType::HookDisposed)?
        } else {
            None
        };
        let token = match disposed.map(|event| event.kind) {
            Some(EventKind::HookDisposed(Some(data))) => data.token,
            _ => token.to_owned(),
        };
        let successor = if token.is_empty() {
            None
        } else {
            tx.get_token_owner(&token)?
        };
        let (run_id, hook_id) = match successor {
            Some(owner) => (owner.run_id, owner.hook_id),
            None => (claimed.run_id, claimed.hook_id),
        };
        return Err(errors::hook_force_claimed(&token, &run_id.0, &hook_id.0).into());
    }
    Err(errors::hook_not_found().into())
}

enum HookCreation {
    Created(Hook),
    Conflict(Event),
}

/// Why a forced claim the World supports was refused because the run
/// holding the token cannot read a forced disposal, as the Workflow SDK's
/// Worlds record it.
const FORCE_REFUSED_VICTIM_SPEC_VERSION: &str = "victim-spec-version";

/// `hook_created`: takes the hook's token, or records a `hook_conflict`
/// when another live hook holds it. A forced creation takes the token from
/// its holder, whose run records the `hook_disposed`.
fn create_hook(
    tx: &mut Tx<'_>,
    run: &Run,
    hook_id: &str,
    data: &mut HookCreatedData,
    at: Timestamp,
    spec_version: u32,
) -> Result<HookCreation> {
    let run_id = run.run_id.0.as_str();
    if tx.get_disposal(hook_id)?.is_some()
        || tx
            .find_event(run_id, hook_id, EventType::HookCreated)?
            .is_some()
    {
        return Err(errors::entity_conflict(format!("Hook \"{hook_id}\" already created")).into());
    }
    let mut claimed_from: Option<HookForceClaim> = None;
    if let Some(owner) = tx.get_token_owner(&data.token)? {
        if owner.run_id.0 == run_id && owner.hook_id.0 == hook_id {
            return Err(
                errors::entity_conflict(format!("Hook \"{hook_id}\" already created")).into(),
            );
        }
        if !token_releasable(tx, &owner)? {
            let conflict = |tx: &mut Tx<'_>, reason: Option<&str>| -> Result<HookCreation> {
                Ok(HookCreation::Conflict(tx.append(Event {
                    kind: EventKind::HookConflict(HookConflictData {
                        token: data.token.clone(),
                        conflicting_run_id: owner.run_id.clone(),
                        force_refused_reason: reason.map(str::to_owned),
                    }),
                    correlation_id: hook_id.into(),
                    ..event_at(run_id, at, spec_version)
                })?))
            };
            if !data.force {
                return conflict(tx, None);
            }
            let victim = tx.get_run_any_tag(&owner.run_id.0)?;
            let victim_running = victim
                .as_ref()
                .is_some_and(|victim| !victim.run.status.is_terminal());
            // A running victim on a runtime that cannot read a forced
            // disposal would wait on the hook forever: decline.
            if victim_running
                && victim.as_ref().is_some_and(|victim| {
                    victim.run.spec_version < SPEC_VERSION_SUPPORTS_HOOK_FORCE_CLAIM
                })
            {
                return conflict(tx, Some(FORCE_REFUSED_VICTIM_SPEC_VERSION));
            }
            let victim_run = victim.filter(|_| victim_running).map(|record| record.run);
            claimed_from = Some(HookForceClaim {
                run_id: owner.run_id.clone(),
                hook_id: owner.hook_id.clone(),
                workflow_name: victim_run
                    .as_ref()
                    .map(|run| run.workflow_name.clone())
                    .unwrap_or_default(),
                deployment_id: victim_run
                    .as_ref()
                    .map(|run| run.deployment_id.clone())
                    .unwrap_or_default(),
                run_spec_version: victim_run.as_ref().map(|run| run.spec_version),
            });
            let claimant = HookForceClaim {
                run_id: RunId(run_id.into()),
                hook_id: HookId(hook_id.into()),
                workflow_name: String::new(),
                deployment_id: String::new(),
                run_spec_version: None,
            };
            tx.insert_disposal(
                &owner.hook_id.0,
                HookDisposal {
                    run_id: owner.run_id.clone(),
                    force_claimed_by: Some(claimant.clone()),
                },
            )?;
            if let Some(victim_run) = &victim_run {
                tx.append(Event {
                    kind: EventKind::HookDisposed(Some(HookDisposedData {
                        token: data.token.clone(),
                        force_claimed_by: Some(claimant),
                    })),
                    correlation_id: owner.hook_id.0.clone(),
                    ..event_at(&owner.run_id.0, tx.now, victim_run.spec_version)
                })?;
            }
            tx.delete_hook(&owner.hook_id.0);
        } else {
            release_owner(tx, &data.token, &owner)?;
        }
    }
    if claimed_from.is_some() {
        data.force_claimed_from = claimed_from.clone();
    }
    let hook = Hook {
        run_id: run.run_id.clone(),
        hook_id: HookId(hook_id.into()),
        token: data.token.clone(),
        resume_context: resume_context(run),
        metadata: data.metadata.clone(),
        is_webhook: data.is_webhook,
        is_system: data.is_system,
        token_retention_until: data.token_retention_until,
        claimed_from,
        resume_capabilities: None,
        spec_version,
        created_at: at,
    };
    tx.set_token_owner(
        &data.token,
        TokenOwner {
            hook_id: HookId(hook_id.into()),
            run_id: run.run_id.clone(),
            retention_until: data.token_retention_until,
        },
    );
    tx.put_hook(hook.clone());
    Ok(HookCreation::Created(hook))
}

/// A run's hook as a reader sees it, with its run's resume context.
fn with_context(tx: &Tx<'_>, mut hook: Hook) -> Result<Hook> {
    if let Some(run) = tx.run_for_context(&hook.run_id.0)? {
        hook.resume_context = resume_context(&run);
    }
    Ok(hook)
}

// ---------------------------------------------------------- start hook

enum Admission {
    /// The candidate was admitted: the run, its hook and its run_created
    /// were written. Holds what the write returned.
    Created(Option<Event>),
    /// The run was admitted before.
    Existing(RunRecord),
}

/// Admits a `start({ hook })` candidate: the start hook's token is taken
/// and the run written, or the refusal is recorded so every later attempt
/// answers the same. A new candidate whose ID is outside the run ID window
/// is rejected.
fn admit_start_hook(
    tx: &mut Tx<'_>,
    run_id: &str,
    start_hook: &StartHook,
    write_run: impl FnOnce(&mut Tx<'_>) -> Result<Option<Event>>,
) -> Result<Admission> {
    if let Some(rejection) = tx.get_rejection(run_id)? {
        if rejection.token != start_hook.token {
            return Err(errors::start_hook_rejected(format!(
                "Workflow run \"{run_id}\" was already decided for a different start Hook token"
            ))
            .into());
        }
        return Err(
            errors::hook_conflict(&rejection.token, &rejection.conflicting_run_id.0).into(),
        );
    }
    if let Some(existing) = tx.get_run(run_id)? {
        if existing
            .run
            .start_hook
            .as_ref()
            .is_none_or(|hook| hook.token != start_hook.token)
        {
            return Err(errors::start_hook_rejected(format!(
                "Workflow run \"{run_id}\" already exists without this start Hook"
            ))
            .into());
        }
        return Ok(Admission::Existing(existing));
    }
    if let Err(message) = ulid::validate_run_id(run_id, tx.now) {
        return Err(errors::start_hook_rejected(if too_old(run_id, tx.now) {
            format!("Workflow run \"{run_id}\" is too old to be admitted with a start Hook")
        } else {
            message
        })
        .into());
    }
    if let Some(owner) = tx.get_token_owner(&start_hook.token)? {
        if !token_releasable(tx, &owner)? {
            tx.insert_rejection(
                run_id,
                StartHookRejection {
                    token: start_hook.token.clone(),
                    conflicting_run_id: owner.run_id.clone(),
                },
            )?;
            return Err(Fail::Recorded(errors::hook_conflict(
                &start_hook.token,
                &owner.run_id.0,
            )));
        }
        release_owner(tx, &start_hook.token, &owner)?;
    }
    Ok(Admission::Created(write_run(tx)?))
}

/// Writes an admitted start hook's token and record.
fn write_start_hook(tx: &mut Tx<'_>, run: &Run) {
    let Some(start_hook) = &run.start_hook else {
        return;
    };
    let hook_id = start_hook_id(&run.run_id.0);
    let hook = Hook {
        run_id: run.run_id.clone(),
        hook_id: HookId(hook_id.clone()),
        token: start_hook.token.clone(),
        resume_context: resume_context(run),
        metadata: start_hook.metadata.clone(),
        is_webhook: false,
        is_system: false,
        token_retention_until: start_hook.token_retention_until,
        claimed_from: None,
        resume_capabilities: None,
        spec_version: run.spec_version,
        created_at: run.created_at,
    };
    tx.set_token_owner(
        &hook.token,
        TokenOwner {
            hook_id: HookId(hook_id),
            run_id: run.run_id.clone(),
            retention_until: start_hook.token_retention_until,
        },
    );
    tx.put_hook(hook);
}

/// `startHookId`: a run's start hook, `hook_<ulid>` for `wrun_<ulid>`.
fn start_hook_id(run_id: &str) -> String {
    format!("hook_{}", run_id.strip_prefix("wrun_").unwrap_or(run_id))
}

fn is_start_hook_id(run_id: &str, hook_id: &str) -> bool {
    run_id.len() > "wrun_".len() && run_id.starts_with("wrun_") && hook_id == start_hook_id(run_id)
}

/// Whether a run ID's time is in the past, so that an ID run creation
/// refuses is refused because its window has closed.
fn too_old(run_id: &str, now: Timestamp) -> bool {
    ulid::run_id_time(run_id).is_some_and(|time| time < now.0)
}

// ---------------------------------------------------------- rate limits

/// Reserves a `rate_created`'s slot and returns the event to commit in its
/// place: `rate_acquired` when the slot is now, `rate_created` with
/// `acquireAt` when it is later, or `rate_failed` when it is past
/// `expiresAt`.
fn decide_rate_created(
    tx: &mut Tx<'_>,
    at: Timestamp,
    data: RateCreatedData,
    late_wakes: u32,
) -> Result<EventKind> {
    let call = RateCall {
        key: data.key.clone(),
        limit: data.limit,
        period_ms: data.period_ms,
        burst: data.burst,
    };
    rates::validate(&call).map_err(|message| errors::world_error(400, "", message))?;
    // Recorded only above 1, so a call reserved again keeps its burst.
    let burst = data.burst.filter(|burst| *burst > 1);
    let call = RateCall { burst, ..call };
    let now_ms = tx.now.0;
    let now_us = now_ms * 1000;
    let expires_at = Timestamp(data.expires_at.0.min(now_ms + rates::MAX_RATE_WAIT_MS));
    let tat_us = tx.get_rate_tat(&call.key)?;
    let tolerance_us = rates::tolerance_us(&call);
    let decision = rates::decide(
        tat_us,
        rates::interval_us(&call),
        tolerance_us,
        now_us,
        expires_at.0 * 1000,
    );
    let late = (late_wakes > 0).then_some(late_wakes);
    let (acquire_at_us, tat) = match decision {
        RateDecision::DeadlineExceeded {
            would_acquire_at_us,
        } => {
            return Ok(EventKind::RateFailed(RateFailedData {
                key: call.key,
                limit: call.limit,
                period_ms: call.period_ms,
                expires_at: Some(expires_at),
                burst,
                reason: "max_wait".into(),
                acquire_at: Some(Timestamp(ceil_div(would_acquire_at_us, 1000))),
                late_wakes: late,
            }));
        }
        RateDecision::Reserved {
            acquire_at_us,
            tat_us,
        } => (acquire_at_us, tat_us),
    };
    tx.set_rate_tat(&call.key, tat);
    if acquire_at_us <= now_us {
        // Rounded down and capped at the event's own time, but never before
        // the earliest slot the key had free.
        let earliest_ms = tat_us.map_or(i64::MIN, |tat| ceil_div(tat - tolerance_us, 1000));
        let acquire_at_ms = earliest_ms.max(acquire_at_us.div_euclid(1000).min(at.0));
        return Ok(EventKind::RateAcquired(RateAcquiredData {
            key: Some(call.key),
            limit: Some(call.limit),
            period_ms: Some(call.period_ms),
            expires_at: Some(expires_at),
            burst,
            acquire_at: Some(Timestamp(acquire_at_ms)),
            created_slot: None,
        }));
    }
    // Rounded up, so the run never wakes before its slot.
    Ok(EventKind::RateCreated(RateCreatedData {
        key: call.key,
        limit: call.limit,
        period_ms: call.period_ms,
        expires_at,
        burst,
        acquire_at: Some(Timestamp(ceil_div(acquire_at_us, 1000))),
        creator_message_id: data.creator_message_id,
        late_wakes: late,
        allow_reserved_key: false,
    }))
}

/// Checks a `rate_acquired` against the `rate_created` its `createdSlot`
/// names, and returns it carrying that event's recorded `acquireAt`.
fn acquire_rate(
    tx: &mut Tx<'_>,
    run_id: &str,
    at: Timestamp,
    correlation_id: &str,
    data: RateAcquiredData,
) -> Result<EventKind> {
    let Some(created_slot) = data.created_slot.filter(|slot| *slot >= 1) else {
        return Err(errors::world_error(
            400,
            "",
            "rate_acquired requires eventData.createdSlot as a positive integer".into(),
        )
        .into());
    };
    let created = tx.get_event_at(run_id, created_slot)?;
    let created = match created {
        Some(Event {
            kind: EventKind::RateCreated(created),
            correlation_id: created_correlation,
            ..
        }) if created_correlation == correlation_id && created.acquire_at.is_some() => created,
        _ => {
            return Err(errors::entity_conflict(format!(
                "Slot {created_slot} does not hold the rate_created of {correlation_id}"
            ))
            .into());
        }
    };
    if tx.has_correlation_event_after(run_id, correlation_id, created_slot)? {
        return Err(
            errors::entity_conflict(format!("{correlation_id} was already acquired")).into(),
        );
    }
    let acquire_at = created.acquire_at.expect("checked above");
    let wait_ms = acquire_at.0 - tx.now.0;
    if wait_ms > 0 {
        return Err(errors::too_early(
            format!(
                "Cannot acquire {correlation_id} before {}",
                crate::delivery::iso_8601(acquire_at)
            ),
            ceil_div(wait_ms, 1000) as u64,
        )
        .into());
    }
    let late_wakes = created.late_wakes.unwrap_or(0);
    match rates::decide_wake(
        acquire_at.0,
        tx.now.0,
        created.period_ms,
        late_wakes,
        created.expires_at.0,
    ) {
        Wake::ReserveAgain => decide_rate_created(
            tx,
            at,
            created,
            (late_wakes + 1).min(rates::RATE_MAX_LATE_WAKES),
        ),
        Wake::Fail => Ok(EventKind::RateFailed(RateFailedData {
            key: created.key,
            limit: created.limit,
            period_ms: created.period_ms,
            expires_at: Some(created.expires_at),
            burst: created.burst,
            reason: "max_wait".into(),
            acquire_at: Some(acquire_at),
            late_wakes: (late_wakes > 0).then_some(late_wakes),
        })),
        Wake::Acquire | Wake::AcquireLate => Ok(EventKind::RateAcquired(RateAcquiredData {
            key: Some(created.key),
            limit: Some(created.limit),
            period_ms: Some(created.period_ms),
            expires_at: Some(created.expires_at),
            burst: created.burst,
            acquire_at: Some(acquire_at),
            created_slot: Some(created_slot),
        })),
    }
}

// ---------------------------------------------------------------- locks

/// A lock write refused with one of the lock refusal codes.
fn lock_refusal(message: String, code: &str) -> Fail {
    Fail::Refuse(errors::world_error(422, code, message))
}

/// Where to wake a run handed a slot.
fn lock_wake(run: &Run) -> LockWake {
    LockWake {
        deployment_id: (!run.deployment_id.is_empty()).then(|| run.deployment_id.clone()),
        workflow_name: (!run.workflow_name.is_empty()).then(|| run.workflow_name.clone()),
    }
}

/// Decides on one lock key: reads its state, decides, writes the state back
/// and keeps the calls it ended.
fn on_lock_key<R>(
    tx: &mut Tx<'_>,
    key: &str,
    tag: Option<&str>,
    handoffs: &mut Vec<LockHandoff>,
    decide: impl FnOnce(&LockKeyState) -> locks::Decision<R>,
) -> Result<R> {
    let tag = tag.unwrap_or(tx.tag).to_owned();
    let decision = decide(&tx.get_lock_state(key, &tag)?);
    tx.set_lock_state(key, &tag, decision.state);
    close_lock_calls(tx, &decision.closed)?;
    handoffs.extend(decision.handoffs);
    Ok(decision.result)
}

/// Keeps how lock calls ended. A call with no record is left without one.
pub(crate) fn close_lock_calls(tx: &mut Tx<'_>, closed: &[ClosedCall]) -> Result<()> {
    for call in closed {
        if let Some(mut record) = tx.get_lock_call(&call.run_id, &call.correlation_id)? {
            record.closed = Some(LockCallClosed {
                reason: call.reason,
                fencing_token: call.fencing_token,
                closed_at_ms: call.closed_at_ms,
            });
            tx.put_lock_call(record);
        }
    }
    Ok(())
}

/// The call a lock call's record ended with, as the lock rules take it.
fn closed_of(record: &LockCallRecord) -> Option<ClosedCall> {
    record.closed.as_ref().map(|closed| ClosedCall {
        run_id: record.run_id.0.clone(),
        correlation_id: record.correlation_id.clone(),
        reason: closed.reason,
        fencing_token: closed.fencing_token,
        closed_at_ms: closed.closed_at_ms,
    })
}

/// Asks a `lock_created`'s key for a slot and returns the event to commit
/// in its place: `lock_acquired`, `lock_created` with `retryAt`, or
/// `lock_failed`.
fn decide_lock_created(
    tx: &mut Tx<'_>,
    run: &Run,
    correlation_id: &str,
    data: LockCreatedData,
    handoffs: &mut Vec<LockHandoff>,
) -> Result<EventKind> {
    let call = LockCall {
        key: data.key.clone(),
        concurrency: data.concurrency,
        lease_ttl_ms: data.lease_ttl_ms,
    };
    locks::validate_lock_call(&call, data.allow_reserved_key)
        .map_err(|message| errors::world_error(400, "", message))?;
    if let Some(max_concurrency) = tx.limits.max_lock_concurrency
        && call.concurrency > max_concurrency
    {
        // Refused in band, in place of the call, without touching its key.
        return Ok(locks::concurrency_too_high(&call, max_concurrency));
    }
    let run_id = run.run_id.0.as_str();
    let recorded = tx.get_lock_call(run_id, correlation_id)?;
    match &recorded {
        Some(recorded) => check_same_call(
            correlation_id,
            &recorded_call(recorded),
            Some(&call.key),
            Some(call.concurrency),
            Some(call.lease_ttl_ms),
        )?,
        None => tx.put_lock_call(LockCallRecord {
            run_id: run.run_id.clone(),
            correlation_id: correlation_id.into(),
            tag: tx.tag.into(),
            key: call.key.clone(),
            concurrency: call.concurrency,
            lease_ttl_ms: call.lease_ttl_ms,
            closed: None,
        }),
    }
    let closed = recorded.as_ref().and_then(closed_of);
    let now_ms = tx.now.0;
    let max_waiters = max_lock_waiters(tx);
    let result = on_lock_key(tx, &call.key, None, handoffs, |state| {
        locks::decide_acquire(
            state,
            locks::AcquireRequest {
                run_id,
                correlation_id,
                concurrency: call.concurrency,
                lease_ttl_ms: call.lease_ttl_ms,
                wake: lock_wake(run),
                closed,
            },
            now_ms,
            max_waiters,
        )
    })?;
    let mut kind = locks::event_of(&call, &result);
    if let EventKind::LockCreated(created) = &mut kind {
        // Kept on a waiting call, so the creating message arms its backstop.
        created.creator_message_id = data.creator_message_id;
    }
    Ok(kind)
}

/// A `lock_acquired` after a wait: checked against the `lock_created` its
/// `createdSlot` names, then the call's key is asked again. While the call
/// still waits the key's state commits and the write is refused.
fn acquire_lock(
    tx: &mut Tx<'_>,
    run: &Run,
    correlation_id: &str,
    data: LockAcquiredData,
    handoffs: &mut Vec<LockHandoff>,
) -> Result<EventKind> {
    let run_id = run.run_id.0.as_str();
    let Some(recorded) = tx.get_lock_call(run_id, correlation_id)? else {
        return Err(lock_refusal(
            format!("Lock call \"{correlation_id}\" has no lock_created in run \"{run_id}\""),
            locks::refusal::CALL_UNKNOWN,
        ));
    };
    let created_slot = data.created_slot.filter(|slot| *slot >= 1);
    let created = match created_slot {
        Some(slot) => tx.get_event_at(run_id, slot)?,
        None => None,
    };
    let created = match created {
        Some(Event {
            kind: EventKind::LockCreated(created),
            correlation_id: created_correlation,
            ..
        }) if created_correlation == correlation_id && created.retry_at.is_some() => created,
        _ => {
            return Err(lock_refusal(
                format!(
                    "Slot {} does not hold the lock_created of {correlation_id}",
                    created_slot.map_or_else(|| "undefined".to_string(), |slot| slot.to_string())
                ),
                locks::refusal::ACQUIRED_WITHOUT_CREATED,
            ));
        }
    };
    let call = LockCall {
        key: created.key,
        concurrency: created.concurrency,
        lease_ttl_ms: created.lease_ttl_ms,
    };
    check_same_call(
        correlation_id,
        &call,
        data.key.as_deref(),
        data.concurrency,
        data.lease_ttl_ms,
    )?;
    let created_slot = created_slot.expect("checked above");
    if tx.has_correlation_event_after(run_id, correlation_id, created_slot)? {
        // world-local's EntityConflictError carries the code
        // `lock-already-acquired`; the protocol names it by its class, as
        // the SDK's runtime recognizes it.
        return Err(
            errors::entity_conflict(format!("{correlation_id} was already acquired")).into(),
        );
    }
    let now_ms = tx.now.0;
    let closed = closed_of(&recorded);
    let max_waiters = max_lock_waiters(tx);
    let result = on_lock_key(tx, &recorded.key, Some(&recorded.tag), handoffs, |state| {
        locks::decide_acquire(
            state,
            locks::AcquireRequest {
                run_id,
                correlation_id,
                concurrency: call.concurrency,
                lease_ttl_ms: call.lease_ttl_ms,
                wake: lock_wake(run),
                closed,
            },
            now_ms,
            max_waiters,
        )
    })?;
    if let CallState::Queued { retry_at_ms } = result {
        // The key's state commits, since its housekeeping may have handed
        // slots to others, but no event does.
        return Err(Fail::Recorded(errors::lock_too_early(
            format!("Lock call \"{correlation_id}\" is still waiting for a slot on its key"),
            ceil_div(retry_at_ms - now_ms, 1000).max(1) as u64,
            Timestamp(retry_at_ms),
            handoffs.clone(),
        )));
    }
    let mut kind = locks::event_of(&call, &result);
    match &mut kind {
        EventKind::LockAcquired(data) => data.created_slot = Some(created_slot),
        EventKind::LockFailed(data) => data.created_slot = Some(created_slot),
        _ => {}
    }
    Ok(kind)
}

/// A `lock_released`: gives the call's slot back by its fencing token.
fn release_lock(
    tx: &mut Tx<'_>,
    run_id: &str,
    correlation_id: &str,
    data: LockReleasedData,
    handoffs: &mut Vec<LockHandoff>,
) -> Result<EventKind> {
    let fencing_token = data.fencing_token;
    if fencing_token < 1 {
        return Err(errors::world_error(
            400,
            "",
            "lock_released requires eventData.fencingToken as a positive integer".into(),
        )
        .into());
    }
    let Some(recorded) = tx.get_lock_call(run_id, correlation_id)? else {
        return Err(lock_refusal(
            format!("Lock call \"{correlation_id}\" has no lock_created in run \"{run_id}\""),
            locks::refusal::CALL_UNKNOWN,
        ));
    };
    let now_ms = tx.now.0;
    let closed = closed_of(&recorded);
    let result = on_lock_key(tx, &recorded.key, Some(&recorded.tag), handoffs, |state| {
        locks::decide_release(
            state,
            CallRef {
                run_id,
                correlation_id,
                closed,
            },
            fencing_token,
            now_ms,
        )
    })?;
    match result {
        ReleaseResult::NotHeld => Err(lock_refusal(
            format!("Lock call \"{correlation_id}\" does not hold fencing token {fencing_token}"),
            locks::refusal::NOT_HELD,
        )),
        ReleaseResult::Released {
            released,
            lease_expired,
        } => Ok(EventKind::LockReleased(LockReleasedData {
            fencing_token,
            acquired_slot: None,
            released: Some(released),
            lease_expired: Some(lease_expired),
        })),
    }
}

/// Releases what an ended run holds: closes its lock calls, handing the
/// slots this frees on, then deletes its hooks and releases their tokens,
/// except a hook whose token is still retained, which stays until its
/// retention ends. Returns whether records are left to release.
///
/// With `maxRunEndRecords` the release adds at most that many record writes
/// to the decision: a lock call or hook is released whole or not at all,
/// and one that doesn't fit is left, with every one after it, to
/// `runs.reclaim`. A `continuing` release (`runs.reclaim`, `runs.expire`)
/// releases the first even when it alone writes more, so each makes
/// progress, and skips lock calls already closed. Otherwise, without the
/// limit, everything is released, closed lock calls included, whose keys'
/// states are written again after their housekeeping.
pub(crate) fn release_ended_run(
    tx: &mut Tx<'_>,
    run_id: &str,
    handoffs: &mut Vec<LockHandoff>,
    continuing: bool,
) -> Result<bool> {
    let limited = tx.limits.max_run_end_records.is_some();
    let calls: Vec<LockCallRecord> = tx
        .list_lock_calls(run_id)?
        .into_iter()
        .filter(|call| !(limited || continuing) || call.closed.is_none())
        .collect();
    let hooks = releasable_hooks(tx, run_id)?;
    release_parts(tx, run_id, &calls, &hooks, handoffs, continuing)
}

/// An ended run's hooks its release deletes: those whose token isn't
/// retained, or whose retention has ended.
pub(crate) fn releasable_hooks(tx: &Tx<'_>, run_id: &str) -> Result<Vec<Hook>> {
    let now = tx.now;
    Ok(tx
        .run_hooks(run_id)?
        .into_iter()
        .filter(|hook| hook.token_retention_until.is_none_or(|until| until <= now))
        .collect())
}

/// Releases an ended run's lock calls, then its hooks, within
/// `maxRunEndRecords` as [`release_ended_run`] describes. Returns whether
/// any are left.
pub(crate) fn release_parts(
    tx: &mut Tx<'_>,
    run_id: &str,
    calls: &[LockCallRecord],
    hooks: &[Hook],
    handoffs: &mut Vec<LockHandoff>,
    at_least_one: bool,
) -> Result<bool> {
    let Some(limit) = tx.limits.max_run_end_records.map(|limit| limit as usize) else {
        for call in calls {
            reclaim_lock_call(tx, run_id, call, handoffs)?;
        }
        for hook in hooks {
            release_hook(tx, hook)?;
        }
        return Ok(false);
    };
    let start = tx.written();
    let parts = calls
        .iter()
        .map(Held::LockCall)
        .chain(hooks.iter().map(Held::Hook));
    for (released, part) in parts.enumerate() {
        let before = tx.mark();
        let handed = handoffs.len();
        match part {
            Held::LockCall(call) => reclaim_lock_call(tx, run_id, call, handoffs)?,
            Held::Hook(hook) => release_hook(tx, hook)?,
        }
        if tx.written() - start > limit && (released > 0 || !at_least_one) {
            tx.rollback(before);
            handoffs.truncate(handed);
            return Ok(true);
        }
    }
    Ok(false)
}

/// `runs.reclaim`: the next part of an ended run's release. Returns the
/// slots it handed on and whether records are still left. A run the World
/// doesn't hold has nothing left; one that hasn't ended is refused.
pub(crate) fn reclaim(tx: &mut Tx<'_>, run_id: &str) -> Result<(Vec<LockHandoff>, bool)> {
    let Some(record) = tx.get_run(run_id)? else {
        return Ok((Vec::new(), false));
    };
    if !record.run.status.is_terminal() {
        return Err(errors::world_error(
            409,
            "run-not-ended",
            format!("Workflow run \"{run_id}\" has not ended"),
        )
        .into());
    }
    let mut handoffs = Vec::new();
    let pending = release_ended_run(tx, run_id, &mut handoffs, true)?;
    Ok((handoffs, pending))
}

/// What an ended run holds that its release lets go of.
enum Held<'a> {
    LockCall(&'a LockCallRecord),
    Hook(&'a Hook),
}

/// Closes an ended run's lock call as reclaimed; the slot this frees is
/// handed on, except to another call of the same run.
fn reclaim_lock_call(
    tx: &mut Tx<'_>,
    run_id: &str,
    call: &LockCallRecord,
    handoffs: &mut Vec<LockHandoff>,
) -> Result<()> {
    let now_ms = tx.now.0;
    let closed = closed_of(call);
    let mut freed = Vec::new();
    on_lock_key(tx, &call.key, Some(&call.tag), &mut freed, |state| {
        locks::decide_close(
            state,
            CallRef {
                run_id,
                correlation_id: &call.correlation_id,
                closed,
            },
            LockClosedReason::Reclaimed,
            now_ms,
        )
    })?;
    // A slot handed to another call of this run was closed with it, or is
    // closed in turn.
    handoffs.extend(
        freed
            .into_iter()
            .filter(|handoff| handoff.run_id.0 != run_id),
    );
    Ok(())
}

/// Deletes an ended run's hook and releases its token.
fn release_hook(tx: &mut Tx<'_>, hook: &Hook) -> Result<()> {
    tx.release_token(&hook.token, &hook.hook_id.0)?;
    tx.delete_hook(&hook.hook_id.0);
    Ok(())
}

/// The most calls that may wait on a lock key.
fn max_lock_waiters(tx: &Tx<'_>) -> u64 {
    tx.limits
        .max_lock_waiters
        .unwrap_or(locks::MAX_LOCK_WAITERS)
}

/// What a recorded lock call asked for.
fn recorded_call(record: &LockCallRecord) -> LockCall {
    LockCall {
        key: record.key.clone(),
        concurrency: record.concurrency,
        lease_ttl_ms: record.lease_ttl_ms,
    }
}

/// Refuses a repeat of a lock call with another key, concurrency or lease.
fn check_same_call(
    correlation_id: &str,
    call: &LockCall,
    key: Option<&str>,
    concurrency: Option<u64>,
    lease_ttl_ms: Option<u64>,
) -> Result<()> {
    let field = if key.is_some_and(|key| key != call.key) {
        Some("key")
    } else if concurrency.is_some_and(|concurrency| concurrency != call.concurrency) {
        Some("concurrency")
    } else if lease_ttl_ms.is_some_and(|lease| lease != call.lease_ttl_ms) {
        Some("leaseTtlMs")
    } else {
        None
    };
    match field {
        Some(field) => Err(lock_refusal(
            format!("Lock call \"{correlation_id}\" was created with another {field}"),
            locks::refusal::REQUEST_MISMATCH,
        )),
        None => Ok(()),
    }
}

// --------------------------------------------------------------- helpers

/// Deletes the payloads of a step result event, as a late step's purge
/// does.
fn scrub_event(event: &mut Event) {
    if let EventKind::StepCompleted(data)
    | EventKind::StepFailed(data)
    | EventKind::StepRetrying(data) = &mut event.kind
    {
        data.result = None;
        data.error = None;
    }
}

/// The run a creation request describes.
fn build_run(run_id: &str, data: &RunCreatedData, spec_version: u32, at: Timestamp) -> Run {
    Run {
        run_id: RunId(run_id.into()),
        workflow_name: data.workflow_name.clone(),
        status: Status::Pending,
        input: Some(data.input.clone()),
        output: None,
        error: None,
        error_code: String::new(),
        attributes: data.attributes.clone(),
        deployment_id: data.deployment_id.clone(),
        encryption_public_key: data.encryption_public_key.clone(),
        spec_version,
        created_at: at,
        updated_at: at,
        started_at: None,
        completed_at: None,
        execution_context: data.execution_context.clone(),
        expired_at: None,
        start_hook: data.start_hook.clone().map(|mut hook| {
            hook.hook_id = Some(HookId(start_hook_id(run_id)));
            hook
        }),
    }
}

/// The `run_created` a resilient start writes for the run it creates.
fn run_created_event(run: &Run, data: &RunCreatedData, at: Timestamp) -> Event {
    Event {
        kind: EventKind::RunCreated(RunCreatedData {
            start_hook: run.start_hook.clone(),
            ..data.clone()
        }),
        ..event_at(&run.run_id.0, at, run.spec_version)
    }
}

fn new_step(
    run_id: &str,
    step_id: &str,
    step_name: &str,
    input: Option<Payload>,
    at: Timestamp,
    spec_version: u32,
) -> Step {
    Step {
        run_id: RunId(run_id.into()),
        step_id: StepId(step_id.into()),
        step_name: step_name.into(),
        status: Status::Pending,
        input,
        output: None,
        error: None,
        attempt: 0,
        spec_version,
        created_at: at,
        updated_at: at,
        started_at: None,
        completed_at: None,
        retry_after: None,
    }
}

/// An event of a run at a time, of no type yet; appending gives it its ID.
fn event_at(run_id: &str, at: Timestamp, spec_version: u32) -> Event {
    Event {
        run_id: RunId(run_id.into()),
        event_id: EventId::default(),
        kind: EventKind::Noop,
        correlation_id: String::new(),
        created_at: at,
        occurred_at: None,
        resume_id: None,
        spec_version,
        consumed_through: None,
    }
}

/// The most events a run records, as the World is configured.
fn max_events_for(run: &Run, tx: &Tx<'_>) -> u32 {
    super::max_events_for(run, tx.limits.max_events)
}

fn check_attributes(
    attributes: &BTreeMap<String, String>,
    existing: Option<&BTreeMap<String, String>>,
    allow_reserved: bool,
) -> Result<()> {
    let changes: Vec<_> = attributes
        .iter()
        .map(|(key, value)| AttributeChange {
            key: key.clone(),
            value: Some(value.clone()),
        })
        .collect();
    check_attributes_changes(&changes, existing, allow_reserved)
}

fn check_attributes_changes(
    changes: &[AttributeChange],
    existing: Option<&BTreeMap<String, String>>,
    allow_reserved: bool,
) -> Result<()> {
    attributes::validate(changes, existing, allow_reserved)
        .map_err(|message| Fail::Refuse(errors::attribute_invalid(message)))
}

/// Integer division rounding up, for positive and negative numerators.
/// A duration in milliseconds as a timestamp offset, saturating.
pub(crate) fn ms(duration: u64) -> i64 {
    i64::try_from(duration).unwrap_or(i64::MAX)
}

fn ceil_div(numerator: i64, denominator: i64) -> i64 {
    let quotient = numerator.div_euclid(denominator);
    if numerator.rem_euclid(denominator) == 0 {
        quotient
    } else {
        quotient + 1
    }
}
