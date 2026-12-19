//! `events.create` and the event-log reads: a port of world-local's
//! `storage/events-storage.ts`.
//!
//! Every create is one SQLite transaction: it reads the entities it checks
//! the write against, appends its events at the next positions
//! of the run's log, and updates the run, step, wait, hook, rate limit and
//! lock rows that follow from them. All of it commits or none of it does,
//! and SQLite's write lock serializes writers in any process.

use std::collections::BTreeMap;

use workflow_native_protocol::entities::{
    Hook, HookForceClaim, HookResumeContext, Run, Step, Wait,
};
use workflow_native_protocol::event::{
    Event, EventKind, HookConflictData, HookCreatedData, HookDisposedData, JsonValue,
    LockAcquiredData, LockCreatedData, LockReleasedData, NewEvent, RateAcquiredData,
    RateCreatedData, RateFailedData, RunCreatedData, StepCreatedData,
};
use workflow_native_protocol::ids::{EventId, HookId, RunId, StepId};
use workflow_native_protocol::status::{Status, WaitStatus};
use workflow_native_protocol::time::Timestamp;
use workflow_native_protocol::world::{EventPage, LockHandoff, WorldError};
use workflow_native_protocol::{SPEC_VERSION_LOCKS, SPEC_VERSION_RATE_LIMITS};

use crate::errors;
use crate::locks::{self, CallRef, CallState, ClosedReason, LockCall, LockWake, ReleaseResult};
use crate::rates::{self, RateCall, RateDecision, Wake};
use crate::retention;
use crate::store::{RunRow, Store, StoreError, TokenOwner};
use crate::{attributes, ulid};

/// The first spec version whose runs have a single orchestrator.
const SPEC_VERSION_SINGLE_ORCHESTRATOR: u32 = 9;
/// The first spec version a running victim reads a forced hook claim on.
const SPEC_VERSION_SUPPORTS_HOOK_FORCE_CLAIM: u32 = 8;
/// The newest spec version this World stores.
pub(crate) const SPEC_VERSION_MAX_SUPPORTED: u32 = SPEC_VERSION_LOCKS;
/// A run's in-band count once its `run_created` is written.
pub(crate) const IN_BAND_SEQ_AT_RUN_CREATION: u64 = 1;
/// The most stored bytes one `events.list` page holds before it ends early.
const MAX_EVENT_PAGE_BYTES: usize = 8 * 1024 * 1024;
/// Rows one batch of a page reads.
const EVENT_READ_BATCH: u64 = 64;
/// How old a start Hook candidate may be.
const START_HOOK_CANDIDATE_MAX_AGE_MS: i64 = 24 * 60 * 60 * 1000;
const DAY_MS: i64 = 24 * 60 * 60 * 1000;

/// What the World is configured with.
#[derive(Clone, Debug)]
pub(crate) struct Limits {
    /// The most events a run records.
    pub(crate) max_events: u32,
    /// The longest a hook's token is kept past its run, in days.
    pub(crate) hook_retention_days: f64,
}

/// One create's context: the rows, the World's clock and its limits.
pub(crate) struct Ctx<'a> {
    pub(crate) store: Store<'a>,
    pub(crate) now: Timestamp,
    pub(crate) limits: &'a Limits,
}

/// How a write is fenced and what it reports.
#[derive(Clone, Debug, Default)]
pub(crate) struct Params {
    pub(crate) in_band: bool,
    pub(crate) expected_seq_in_band: Option<u64>,
    pub(crate) occurred_at: Option<Timestamp>,
    pub(crate) event_count: Option<u64>,
    pub(crate) resume_id: Option<String>,
    pub(crate) resume_payload_digest: Option<String>,
}

/// Why a create did not answer.
pub(crate) enum Fail {
    /// Refused: nothing it wrote commits.
    Refuse(WorldError),
    /// Refused after recording the refusal: what it wrote commits.
    Recorded(WorldError),
    /// The database failed.
    Store(StoreError),
}

impl From<StoreError> for Fail {
    fn from(error: StoreError) -> Self {
        Fail::Store(error)
    }
}

impl From<WorldError> for Fail {
    fn from(error: WorldError) -> Self {
        Fail::Refuse(error)
    }
}

type Result<T> = std::result::Result<T, Fail>;

/// What a create wrote.
#[derive(Default)]
pub(crate) struct Created {
    /// The event, or none for a `run_started` of a running run.
    pub(crate) event: Option<Event>,
    pub(crate) run: Option<Run>,
    pub(crate) step: Option<Step>,
    pub(crate) hook: Option<Hook>,
    pub(crate) wait: Option<Wait>,
    pub(crate) step_created: bool,
    pub(crate) max_events: Option<u32>,
    pub(crate) lock_handoffs: Vec<LockHandoff>,
    /// The events the writer skipped over.
    pub(crate) events: Vec<Event>,
    pub(crate) more_events: bool,
}

/// One create, fenced when it is an in-band write.
pub(crate) fn create(
    ctx: &Ctx<'_>,
    run_id: &str,
    new: NewEvent,
    params: &Params,
) -> Result<Created> {
    validate_request(ctx, run_id, &new)?;
    let creates_run = matches!(new.kind, EventKind::RunCreated(_));
    let fenced = params.in_band && !creates_run;
    if fenced {
        let Some(expected) = params.expected_seq_in_band else {
            return Err(errors::world_error(
                400,
                "",
                format!(
                    "An in-band write to run {run_id} must carry a nonnegative integer expectedSeqInBand"
                ),
            )
            .into());
        };
        let current = ctx
            .store
            .get_run(run_id)?
            .map_or(IN_BAND_SEQ_AT_RUN_CREATION, |row| row.seq_in_band);
        if current != expected {
            return Err(errors::in_band_superseded(run_id, expected, current).into());
        }
    }
    let seq_before = if fenced {
        ctx.store.top_seq(run_id)?
    } else {
        0
    };
    let mut created = create_in_transaction(ctx, run_id, new, params)?;
    if fenced && ctx.store.top_seq(run_id)? > seq_before {
        ctx.store.advance_in_band(run_id)?;
    }
    report_skipped(ctx, &mut created, params)?;
    Ok(created)
}

/// Reads a page of a run's log in order, as `events.list` does.
pub(crate) fn list(
    store: &Store<'_>,
    limits: &Limits,
    run_id: &str,
    cursor: Option<&str>,
    limit: Option<u32>,
) -> std::result::Result<EventPage, Fail> {
    check_id("runId", run_id)?;
    let row = store.get_run_any_tag(run_id)?;
    let limit = limit.unwrap_or(limits.max_events);
    let (data, has_more) = page(store, run_id, None, cursor, limit, false)?;
    let cursor = has_more
        .then(|| {
            data.last()
                .map(|event: &Event| event_cursor(&event.event_id))
        })
        .flatten();
    Ok(EventPage {
        data,
        cursor,
        in_band_count: Some(
            row.as_ref()
                .map_or(IN_BAND_SEQ_AT_RUN_CREATION, |row| row.seq_in_band),
        ),
        max_events: row.map(|row| max_events_for(&row.run, limits)),
    })
}

/// `Store.listEvents` with its byte cap: up to `limit` events after the
/// cursor, of one correlation ID when given, ending early once the page
/// holds [`MAX_EVENT_PAGE_BYTES`]. Returns the events and whether more
/// follow.
pub(crate) fn page(
    store: &Store<'_>,
    run_id: &str,
    correlation_id: Option<&str>,
    cursor: Option<&str>,
    limit: u32,
    descending: bool,
) -> std::result::Result<(Vec<Event>, bool), Fail> {
    let limit = u64::from(limit.max(1));
    let mut from = parse_event_cursor(cursor);
    let mut data = Vec::new();
    let mut bytes = 0;
    loop {
        let take = EVENT_READ_BATCH.min(limit - data.len() as u64 + 1);
        let rows = store.events_page(run_id, correlation_id, from, descending, take)?;
        let read = rows.len() as u64;
        for (seq, size, event) in rows {
            if data.len() as u64 == limit
                || (!data.is_empty() && bytes + size > MAX_EVENT_PAGE_BYTES)
            {
                return Ok((data, true));
            }
            bytes += size;
            data.push(event);
            from = Some(seq);
        }
        if read < take {
            return Ok((data, false));
        }
    }
}

/// An events cursor: `key:<eventId>`.
pub(crate) fn event_cursor(event_id: &EventId) -> String {
    format!("key:{event_id}")
}

/// A run's hook as a reader sees it, with its run's resume context.
pub(crate) fn with_context(
    store: &Store<'_>,
    mut hook: Hook,
) -> std::result::Result<Hook, StoreError> {
    if let Some(row) = store.get_run_any_tag(&hook.run_id.0)? {
        hook.resume_context = resume_context(&row.run);
    }
    Ok(hook)
}

/// The body of one create, inside its transaction.
fn create_in_transaction(
    ctx: &Ctx<'_>,
    run_id: &str,
    new: NewEvent,
    params: &Params,
) -> Result<Created> {
    let store = &ctx.store;
    let at = match params.occurred_at {
        Some(occurred_at) if params.in_band => occurred_at,
        _ => ctx.now,
    };
    let NewEvent {
        kind,
        correlation_id,
        spec_version,
        ..
    } = new;
    if matches!(kind, EventKind::RunCreated(_))
        && let Err(message) = ulid::validate_run_id(run_id, ctx.now)
    {
        {
            let starts_hook =
                matches!(&kind, EventKind::RunCreated(data) if data.start_hook.is_some());
            return Err(if starts_hook {
                errors::start_hook_rejected(message)
            } else {
                errors::plain_world_error(message)
            }
            .into());
        }
    }
    let mut handoffs: Vec<LockHandoff> = Vec::new();
    let skips_run_validation = matches!(
        kind,
        EventKind::StepCompleted(_) | EventKind::StepRetrying(_)
    );
    let mut current: Option<RunRow> =
        if matches!(kind, EventKind::RunCreated(_)) || skips_run_validation {
            None
        } else {
            store.get_run(run_id)?
        };

    // Resilient start: a run_started carrying the run's creation data
    // creates a run whose run_created never landed.
    let mut step_created_lazily = false;
    if let (EventKind::RunStarted(Some(seed)), None) = (&kind, &current)
        && !seed.deployment_id.is_empty()
        && !seed.workflow_name.is_empty()
    {
        check_attributes(&seed.attributes, None, seed.allow_reserved_attributes)?;
        let created = build_run(run_id, seed, spec_version, at);
        let write = |ctx: &Ctx<'_>| -> Result<Option<Event>> {
            ctx.store.insert_run(&created)?;
            write_start_hook(ctx, &created)?;
            ctx.store
                .append_event(run_created_event(&created, seed, at))?;
            Ok(None)
        };
        match &seed.start_hook {
            Some(start_hook) => {
                admit_start_hook(ctx, run_id, start_hook, write)?;
            }
            None => {
                write(ctx)?;
            }
        }
        current = store.get_run(run_id)?;
    }

    if current.is_none()
        && matches!(
            kind,
            EventKind::RunFailed(_)
                | EventKind::AttrSet(_)
                | EventKind::RunStarted(_)
                | EventKind::RunCancelled(_)
        )
    {
        return Err(errors::run_not_found(run_id).into());
    }
    let run: Option<Run> = current.as_ref().map(|row| row.run.clone());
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
            let stored = store.append_event(Event {
                kind,
                correlation_id,
                ..event_at(run_id, at, spec_version)
            })?;
            return Ok(Created {
                event: Some(stored),
                run: Some(run.clone()),
                max_events: Some(max_events_for(run, ctx.limits)),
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
        validated_step = store.get_step(run_id, &correlation_id)?;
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
            && let Some(committed) = committed_resume(store, run_id, resume_id)?
        {
            if committed.0 != hook_id {
                return Err(errors::entity_conflict(format!(
                    "hook_received resumeId \"{resume_id}\" already recorded for a different hook"
                ))
                .into());
            }
            if let (Some(asked), Some(recorded)) = (&params.resume_payload_digest, &committed.1)
                && asked != recorded
            {
                return Err(errors::entity_conflict(format!(
                    "hook_received resumeId \"{resume_id}\" already recorded with a different payload"
                ))
                .into());
            }
            // The resume was accepted once: answer with its event.
            return Ok(Created {
                event: Some(committed.2),
                ..Created::default()
            });
        }
        if let EventKind::HookReceived(data) = &kind {
            refuse_disposed_hook_delivery(store, hook_id, &data.token)?;
        }
        existing_hook = store.get_hook(hook_id)?;
        if existing_hook
            .as_ref()
            .is_none_or(|hook| hook.run_id.0 != run_id)
        {
            return Err(errors::hook_not_found(hook_id).into());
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
                ctx,
                run_id,
                run.as_ref(),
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
        ..event_at(run_id, at, spec_version)
    };

    let mut result_run: Option<Run> = None;
    let mut step: Option<Step> = None;
    let mut hook: Option<Hook> = None;
    let mut wait: Option<Wait> = None;
    let mut run_purged = false;

    let lifecycle = |next: Run, run_purged: &mut bool| -> Result<Run> {
        let fresh = store.get_run(run_id)?.map(|row| row.run);
        let mut updated = next;
        if let Some(fresh) = fresh {
            updated.attributes = fresh.attributes;
        }
        if updated.status.is_terminal() && attributes::purges_on_finish(&updated.attributes) {
            updated = retention::run_without_payloads(updated, ctx.now);
            *run_purged = true;
        }
        store.update_run(&updated)?;
        Ok(updated)
    };

    let correlation_id = event.correlation_id.clone();
    match &mut event.kind {
        EventKind::RunCreated(data) => {
            check_attributes(&data.attributes, None, data.allow_reserved_attributes)?;
            let created = build_run(run_id, data, spec_version, at);
            if let Some(start_hook) = data.start_hook.clone() {
                let pending = event.clone();
                let admission = admit_start_hook(ctx, run_id, &start_hook, |ctx: &Ctx<'_>| {
                    ctx.store.insert_run(&created)?;
                    write_start_hook(ctx, &created)?;
                    Ok(Some(ctx.store.append_event(pending)?))
                })?;
                return match admission {
                    Admission::Existing(row) => {
                        let first = store.get_event_at(run_id, 1)?;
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
                            max_events: Some(max_events_for(&row.run, ctx.limits)),
                            run: Some(row.run),
                            ..Created::default()
                        })
                    }
                    Admission::Created(committed) => Ok(Created {
                        event: committed,
                        max_events: Some(max_events_for(&created, ctx.limits)),
                        run: Some(created),
                        ..Created::default()
                    }),
                };
            }
            if store.run_exists_any_tag(run_id)? {
                return Err(errors::entity_conflict(format!(
                    "Workflow run \"{run_id}\" already exists"
                ))
                .into());
            }
            store.insert_run(&created)?;
            result_run = Some(created);
        }
        EventKind::RunStarted(_) => {
            let run = run.clone().expect("checked above");
            if run.status == Status::Running {
                // Idempotent: a concurrent invocation already started it.
                return Ok(Created {
                    max_events: Some(max_events_for(&run, ctx.limits)),
                    run: Some(run),
                    ..Created::default()
                });
            }
            let started_at = run.started_at.unwrap_or(at);
            result_run = Some(lifecycle(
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
            result_run = Some(lifecycle(next, &mut run_purged)?);
            release_run_resources(ctx, run_id)?;
            reclaim_run_locks(ctx, run_id, &mut handoffs)?;
        }
        EventKind::AttrSet(data) => {
            let fresh = store
                .get_run(run_id)?
                .map(|row| row.run)
                .ok_or_else(|| Fail::Refuse(errors::run_not_found(run_id)))?;
            check_attributes_changes(
                &data.changes,
                Some(&fresh.attributes),
                data.allow_reserved_attributes,
            )?;
            if !correlation_id.is_empty()
                && data.writer.kind == "workflow"
                && store
                    .find_event(run_id, &correlation_id, "attr_set")?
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
            store.update_run(&updated)?;
            result_run = Some(updated);
        }
        EventKind::StepCreated(data) => {
            if store.get_step(run_id, &correlation_id)?.is_some() {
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
            store.insert_step(&created)?;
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
                store.insert_step(&created)?;
                validated_step = Some(created);
                step_created_lazily = true;
            }
            if let Some(validated) = validated_step.take() {
                step = Some(start_step(ctx, validated, &correlation_id, at)?);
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
                store.update_step(&completed)?;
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
                store.update_step(&failed)?;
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
                store.update_step(&retrying)?;
                step = Some(retrying);
            }
        }
        EventKind::HookCreated(data) => {
            let run = run
                .clone()
                .ok_or_else(|| Fail::Refuse(errors::run_not_found(run_id)))?;
            match create_hook(ctx, &run, &correlation_id, data, at, spec_version)? {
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
            if !store.insert_disposal(&correlation_id, run_id, None)? {
                return Err(errors::entity_conflict(format!(
                    "Hook \"{correlation_id}\" already disposed"
                ))
                .into());
            }
            if let Some(existing) = &existing_hook {
                store.release_token(&existing.token, &existing.hook_id.0)?;
            }
            store.delete_hook(&correlation_id)?;
        }
        EventKind::WaitCreated(data) => {
            if store.get_wait(run_id, &correlation_id)?.is_some() {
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
            store.insert_wait(&correlation_id, &created)?;
            wait = Some(created);
        }
        EventKind::WaitCompleted(_) => {
            let Some(existing) = store.get_wait(run_id, &correlation_id)? else {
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
            store.update_wait(&correlation_id, &completed)?;
            wait = Some(completed);
        }
        EventKind::RateCreated(data) => {
            // One call is one rate_created request.
            if store.has_correlation_event_after(run_id, &correlation_id, 0)? {
                return Err(errors::entity_conflict(format!(
                    "Rate limit call \"{correlation_id}\" already exists"
                ))
                .into());
            }
            rates::check_key_allowed(&data.key, data.allow_reserved_key)
                .map_err(|message| errors::world_error(400, "", message))?;
            let data = data.clone();
            event.kind = decide_rate_created(ctx, at, data, 0)?;
        }
        EventKind::RateAcquired(data) => {
            let data = data.clone();
            event.kind = acquire_rate(ctx, run_id, at, &correlation_id, data)?;
        }
        EventKind::LockCreated(data) => {
            // One call is one lock_created request.
            if store.has_correlation_event_after(run_id, &correlation_id, 0)? {
                return Err(errors::entity_conflict(format!(
                    "Lock call \"{correlation_id}\" already exists"
                ))
                .into());
            }
            let data = data.clone();
            let run = run.clone().expect("checked above");
            event.kind = decide_lock_created(ctx, &run, &correlation_id, data, &mut handoffs)?;
        }
        EventKind::LockAcquired(data) => {
            let data = data.clone();
            let run = run.clone().expect("checked above");
            event.kind = acquire_lock(ctx, &run, &correlation_id, data, &mut handoffs)?;
        }
        EventKind::LockReleased(data) => {
            let data = data.clone();
            event.kind = release_lock(ctx, run_id, &correlation_id, data, &mut handoffs)?;
        }
        _ => {}
    }

    let stored = store.append_event(event)?;
    if let (EventKind::HookReceived(_), Some(resume_id)) = (&stored.kind, &params.resume_id) {
        store
            .db
            .prepare_cached(
                "INSERT INTO hook_resumes (run_id, resume_id, hook_id, seq, payload_digest) VALUES (?, ?, ?, ?, ?)",
            )
            .and_then(|mut insert| {
                insert.execute(rusqlite::params![
                    run_id,
                    resume_id,
                    stored.correlation_id,
                    stored.event_id.slot().unwrap_or_default() as i64,
                    params.resume_payload_digest,
                ])
            })
            .map_err(StoreError::from)?;
    }

    let mut reported = stored;
    if run_purged {
        retention::purge_run(store.db, run_id, false)?;
    } else if let Some(written) = &step
        && matches!(
            reported.kind,
            EventKind::StepCompleted(_) | EventKind::StepFailed(_) | EventKind::StepRetrying(_)
        )
        && run_for_late_step_check(store, run.as_ref(), run_id)?
            .is_some_and(|run| retention::ran_purge(&run, ctx.now))
    {
        // A step still running when its run's data was deleted: what it
        // wrote is deleted too.
        let seq = reported.event_id.slot().unwrap_or_default();
        retention::purge_late_step_write(store.db, run_id, &written.step_id.0, seq)?;
        step = store.get_step(run_id, &written.step_id.0)?;
        reported = store.get_event_at(run_id, seq)?.unwrap_or(reported);
    }

    let hook = hook.map(|hook| with_context(store, hook)).transpose()?;
    Ok(Created {
        event: Some(reported),
        max_events: result_run
            .as_ref()
            .map(|run| max_events_for(run, ctx.limits)),
        run: result_run,
        step,
        hook,
        wait,
        step_created: step_created_lazily,
        lock_handoffs: handoffs,
        ..Created::default()
    })
}

/// A spec 8 lazy step_started: the step and its synthetic step_created,
/// then the start.
#[allow(clippy::too_many_arguments)]
fn finish_lazy_start(
    ctx: &Ctx<'_>,
    run_id: &str,
    run: Option<&Run>,
    kind: EventKind,
    input: Option<workflow_native_protocol::payload::Payload>,
    correlation_id: String,
    at: Timestamp,
    spec_version: u32,
    resume_id: Option<String>,
    validated_step: Option<Step>,
) -> Result<Created> {
    let store = &ctx.store;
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
        store.insert_step(&created)?;
        store.append_event(Event {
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
        Some(step) => Some(start_step(ctx, step, &correlation_id, at)?),
        None => None,
    };
    let _ = run;
    let stored = store.append_event(Event {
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
fn start_step(ctx: &Ctx<'_>, step: Step, correlation_id: &str, at: Timestamp) -> Result<Step> {
    if let Some(retry_after) = step.retry_after
        && retry_after > ctx.now
    {
        return Err(errors::too_early(
            format!(
                "Cannot start step \"{correlation_id}\": retryAfter timestamp has not been reached yet"
            ),
            ceil_div(retry_after.0 - ctx.now.0, 1000) as u64,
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
    ctx.store.update_step(&started)?;
    Ok(started)
}

/// The run, for the late-step check: read only when it is terminal.
fn run_for_late_step_check(
    store: &Store<'_>,
    run: Option<&Run>,
    run_id: &str,
) -> std::result::Result<Option<Run>, StoreError> {
    if let Some(run) = run {
        return Ok(Some(run.clone()));
    }
    Ok(store
        .get_run(run_id)?
        .map(|row| row.run)
        .filter(|run| run.status.is_terminal()))
}

/// Checks a request without the database.
fn validate_request(ctx: &Ctx<'_>, run_id: &str, new: &NewEvent) -> Result<()> {
    let limit_ms = (ctx.limits.hook_retention_days * DAY_MS as f64) as i64;
    let limit_message = || {
        format!(
            "Hook minimum retention cannot exceed {} days in the Local World.",
            ctx.limits.hook_retention_days
        )
    };
    match &new.kind {
        EventKind::HookCreated(data) => {
            if data
                .token_retention_until
                .is_some_and(|until| until.0 > ctx.now.0 + limit_ms)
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
                .is_some_and(|until| until.0 > ctx.now.0 + limit_ms) =>
        {
            return Err(errors::start_hook_rejected(limit_message()).into());
        }
        _ => {}
    }
    if !run_id.is_empty() {
        check_id("runId", run_id)?;
    }
    if !new.correlation_id.is_empty() {
        check_id("correlationId", &new.correlation_id)?;
    }
    Ok(())
}

/// Adds the events a writer skipped over: those between its `event_count`
/// and the position its write landed on.
fn report_skipped(ctx: &Ctx<'_>, created: &mut Created, params: &Params) -> Result<()> {
    let (Some(asked_for), Some(event)) = (params.event_count, &created.event) else {
        return Ok(());
    };
    let Some(committed) = event.event_id.slot() else {
        return Ok(());
    };
    if asked_for < 1 || committed <= asked_for + 1 {
        return Ok(());
    }
    let events = ctx
        .store
        .events_between(&event.run_id.0, asked_for, committed)?;
    created.more_events = (events.len() as u64) < committed - asked_for - 1;
    created.events = events;
    Ok(())
}

// --------------------------------------------------------------- hooks

/// Whether a token's owner has let go of it: its hook was disposed, its run
/// is gone, or its run ended and the token's retention is over.
fn token_releasable(ctx: &Ctx<'_>, owner: &TokenOwner) -> std::result::Result<bool, StoreError> {
    if ctx.store.get_disposal(&owner.hook_id)?.is_some() {
        return Ok(true);
    }
    let Some(owner_run) = ctx.store.get_run_any_tag(&owner.run_id)? else {
        return Ok(true);
    };
    if !owner_run.run.status.is_terminal() {
        return Ok(false);
    }
    Ok(owner.retention_until.is_none_or(|until| until <= ctx.now.0))
}

/// Drops a released owner's token and its retained hook.
fn release_owner(
    ctx: &Ctx<'_>,
    token: &str,
    owner: &TokenOwner,
) -> std::result::Result<(), StoreError> {
    ctx.store.release_token(token, &owner.hook_id)?;
    if ctx
        .store
        .get_hook(&owner.hook_id)?
        .is_some_and(|hook| hook.token == token)
    {
        ctx.store.delete_hook(&owner.hook_id)?;
    }
    Ok(())
}

/// A terminal run's hooks: each whose token is still retained stays until
/// its retention ends; every other is deleted and its token released. Its
/// waits go too.
fn release_run_resources(ctx: &Ctx<'_>, run_id: &str) -> std::result::Result<(), StoreError> {
    for hook_id in ctx.store.run_hook_ids(run_id)? {
        let Some(hook) = ctx.store.get_hook(&hook_id)? else {
            continue;
        };
        if hook
            .token_retention_until
            .is_some_and(|until| until > ctx.now)
        {
            continue;
        }
        ctx.store.release_token(&hook.token, &hook.hook_id.0)?;
        ctx.store.delete_hook(&hook.hook_id.0)?;
    }
    ctx.store
        .db
        .execute("DELETE FROM waits WHERE run_id = ?", [run_id])?;
    Ok(())
}

/// A resume already accepted: its hook, payload digest and event.
fn committed_resume(
    store: &Store<'_>,
    run_id: &str,
    resume_id: &str,
) -> std::result::Result<Option<(String, Option<String>, Event)>, StoreError> {
    use rusqlite::OptionalExtension;
    let row: Option<(String, i64, Option<String>)> = store
        .db
        .prepare_cached(
            "SELECT hook_id, seq, payload_digest FROM hook_resumes WHERE run_id = ? AND resume_id = ?",
        )?
        .query_row([run_id, resume_id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()?;
    let Some((hook_id, seq, digest)) = row else {
        return Ok(None);
    };
    Ok(store
        .get_event_at(run_id, seq as u64)?
        .map(|event| (hook_id, digest, event)))
}

/// Refuses a `hook_received` to a disposed hook: not found, or, when
/// another run took its token, a redirect to the token's owner.
fn refuse_disposed_hook_delivery(store: &Store<'_>, hook_id: &str, token: &str) -> Result<()> {
    let Some(disposal) = store.get_disposal(hook_id)? else {
        return Ok(());
    };
    if let Some(claimed) = disposal.force_claimed_by {
        let successor = if token.is_empty() {
            None
        } else {
            store.get_token_owner(token)?
        };
        let (run_id, hook_id) = match successor {
            Some(owner) => (owner.run_id, owner.hook_id),
            None => (claimed.run_id.0, claimed.hook_id.0),
        };
        return Err(errors::hook_force_claimed(token, &run_id, &hook_id).into());
    }
    Err(errors::hook_not_found(hook_id).into())
}

enum HookCreation {
    Created(Hook),
    Conflict(Event),
}

/// `hook_created`: takes the hook's token, or records a `hook_conflict`
/// when another live hook holds it. A forced creation takes the token from
/// its holder, whose run records the `hook_disposed`.
fn create_hook(
    ctx: &Ctx<'_>,
    run: &Run,
    hook_id: &str,
    data: &mut HookCreatedData,
    at: Timestamp,
    spec_version: u32,
) -> Result<HookCreation> {
    let store = &ctx.store;
    let run_id = run.run_id.0.as_str();
    if store.get_disposal(hook_id)?.is_some()
        || store.find_event(run_id, hook_id, "hook_created")?.is_some()
    {
        return Err(errors::entity_conflict(format!("Hook \"{hook_id}\" already created")).into());
    }
    let mut claimed_from: Option<HookForceClaim> = None;
    if let Some(owner) = store.get_token_owner(&data.token)? {
        if owner.run_id == run_id && owner.hook_id == hook_id {
            return Err(
                errors::entity_conflict(format!("Hook \"{hook_id}\" already created")).into(),
            );
        }
        if !token_releasable(ctx, &owner)? {
            let conflict = |store: &Store<'_>| -> Result<HookCreation> {
                Ok(HookCreation::Conflict(store.append_event(Event {
                    kind: EventKind::HookConflict(HookConflictData {
                        token: data.token.clone(),
                        conflicting_run_id: RunId(owner.run_id.clone()),
                    }),
                    correlation_id: hook_id.into(),
                    ..event_at(run_id, at, spec_version)
                })?))
            };
            if !data.force {
                return conflict(store);
            }
            let victim = store.get_run_any_tag(&owner.run_id)?;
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
                return conflict(store);
            }
            let victim_run = victim.filter(|_| victim_running).map(|row| row.run);
            claimed_from = Some(HookForceClaim {
                run_id: RunId(owner.run_id.clone()),
                hook_id: HookId(owner.hook_id.clone()),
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
            store.insert_disposal(&owner.hook_id, &owner.run_id, Some(&claimant))?;
            if let Some(victim_run) = &victim_run {
                store.append_event(Event {
                    kind: EventKind::HookDisposed(Some(HookDisposedData {
                        token: data.token.clone(),
                        force_claimed_by: Some(claimant),
                    })),
                    correlation_id: owner.hook_id.clone(),
                    ..event_at(&owner.run_id, ctx.now, victim_run.spec_version)
                })?;
            }
            store.delete_hook(&owner.hook_id)?;
        } else {
            release_owner(ctx, &data.token, &owner)?;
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
        spec_version,
        created_at: at,
    };
    store.set_token_owner(&data.token, hook_id, run_id, data.token_retention_until)?;
    store.upsert_hook(&hook)?;
    Ok(HookCreation::Created(hook))
}

// ---------------------------------------------------------- start hook

enum Admission {
    /// The candidate was admitted: the run, its hook and its run_created
    /// were written. Holds what the write returned.
    Created(Option<Event>),
    /// The run was admitted before.
    Existing(RunRow),
}

/// Admits a `start({ hook })` candidate: in this transaction the start
/// hook's token is taken and the run written, or the refusal is recorded
/// so every later attempt answers the same.
fn admit_start_hook(
    ctx: &Ctx<'_>,
    run_id: &str,
    start_hook: &workflow_native_protocol::entities::StartHook,
    write_run: impl FnOnce(&Ctx<'_>) -> Result<Option<Event>>,
) -> Result<Admission> {
    use rusqlite::OptionalExtension;
    let store = &ctx.store;
    let rejection: Option<(String, String)> = store
        .db
        .prepare_cached(
            "SELECT token, conflicting_run_id FROM start_hook_rejections WHERE run_id = ?",
        )
        .and_then(|mut select| {
            select
                .query_row([run_id], |row| Ok((row.get(0)?, row.get(1)?)))
                .optional()
        })
        .map_err(StoreError::from)?;
    if let Some((token, conflicting_run_id)) = rejection {
        if token != start_hook.token {
            return Err(errors::start_hook_rejected(format!(
                "Workflow run \"{run_id}\" was already decided for a different start Hook token"
            ))
            .into());
        }
        return Err(errors::hook_conflict(&token, &conflicting_run_id).into());
    }
    if let Some(existing) = store.get_run(run_id)? {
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
    if let Some(candidate_time) = run_id.strip_prefix("wrun_").and_then(ulid::time_of)
        && ctx.now.0 - candidate_time > START_HOOK_CANDIDATE_MAX_AGE_MS
    {
        return Err(errors::start_hook_rejected(format!(
            "Workflow run \"{run_id}\" is too old to be admitted with a start Hook"
        ))
        .into());
    }
    if let Some(owner) = store.get_token_owner(&start_hook.token)? {
        if !token_releasable(ctx, &owner)? {
            store
                .db
                .execute(
                    "INSERT INTO start_hook_rejections (run_id, tag, token, conflicting_run_id)
                     VALUES (?, ?, ?, ?) ON CONFLICT (run_id) DO NOTHING",
                    rusqlite::params![run_id, store.tag, start_hook.token, owner.run_id],
                )
                .map_err(StoreError::from)?;
            return Err(Fail::Recorded(errors::hook_conflict(
                &start_hook.token,
                &owner.run_id,
            )));
        }
        release_owner(ctx, &start_hook.token, &owner)?;
    }
    Ok(Admission::Created(write_run(ctx)?))
}

/// Writes an admitted start hook's token and record.
fn write_start_hook(ctx: &Ctx<'_>, run: &Run) -> Result<()> {
    let Some(start_hook) = &run.start_hook else {
        return Ok(());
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
        spec_version: run.spec_version,
        created_at: run.created_at,
    };
    ctx.store.set_token_owner(
        &hook.token,
        &hook_id,
        &run.run_id.0,
        start_hook.token_retention_until,
    )?;
    ctx.store.upsert_hook(&hook)?;
    Ok(())
}

/// `startHookId`: a run's start hook, `hook_<ulid>` for `wrun_<ulid>`.
fn start_hook_id(run_id: &str) -> String {
    format!("hook_{}", run_id.strip_prefix("wrun_").unwrap_or(run_id))
}

fn is_start_hook_id(run_id: &str, hook_id: &str) -> bool {
    run_id.len() > "wrun_".len() && run_id.starts_with("wrun_") && hook_id == start_hook_id(run_id)
}

// ---------------------------------------------------------- rate limits

/// Reserves a `rate_created`'s slot and returns the event to commit in its
/// place: `rate_acquired` when the slot is now, `rate_created` with
/// `acquireAt` when it is later, or `rate_failed` when it is past
/// `expiresAt`.
fn decide_rate_created(
    ctx: &Ctx<'_>,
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
    let now_ms = ctx.now.0;
    let now_us = now_ms * 1000;
    let expires_at = Timestamp(data.expires_at.0.min(now_ms + rates::MAX_RATE_WAIT_MS));
    let tat_us = ctx.store.get_rate_tat(&call.key)?;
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
    ctx.store.set_rate_tat(&call.key, tat)?;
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
    ctx: &Ctx<'_>,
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
    let created = ctx.store.get_event_at(run_id, created_slot)?;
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
    if ctx
        .store
        .has_correlation_event_after(run_id, correlation_id, created_slot)?
    {
        return Err(
            errors::entity_conflict(format!("{correlation_id} was already acquired")).into(),
        );
    }
    let acquire_at = created.acquire_at.expect("checked above");
    let wait_ms = acquire_at.0 - ctx.now.0;
    if wait_ms > 0 {
        return Err(errors::too_early(
            format!(
                "Cannot acquire {correlation_id} before {}",
                crate::codec::iso(acquire_at.0)
            ),
            ceil_div(wait_ms, 1000) as u64,
        )
        .into());
    }
    let late_wakes = created.late_wakes.unwrap_or(0);
    match rates::decide_wake(
        acquire_at.0,
        ctx.now.0,
        created.period_ms,
        late_wakes,
        created.expires_at.0,
    ) {
        Wake::ReserveAgain => decide_rate_created(
            ctx,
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

/// Decides on one lock key inside the write's transaction: reads its
/// state, decides, writes the state back and keeps the calls it ended.
fn on_lock_key<R>(
    ctx: &Ctx<'_>,
    key: &str,
    tag: Option<&str>,
    handoffs: &mut Vec<LockHandoff>,
    decide: impl FnOnce(&locks::LockKeyState) -> locks::Decision<R>,
) -> std::result::Result<R, StoreError> {
    let tag = tag.unwrap_or(ctx.store.tag.unwrap_or(""));
    let decision = decide(&ctx.store.get_lock_state(key, tag)?);
    ctx.store.set_lock_state(key, tag, &decision.state)?;
    ctx.store.close_lock_calls(&decision.closed)?;
    handoffs.extend(decision.handoffs);
    Ok(decision.result)
}

/// Asks a `lock_created`'s key for a slot and returns the event to commit
/// in its place: `lock_acquired`, `lock_created` with `retryAt`, or
/// `lock_failed`.
fn decide_lock_created(
    ctx: &Ctx<'_>,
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
    let run_id = run.run_id.0.as_str();
    let recorded = ctx.store.get_lock_call(run_id, correlation_id)?;
    match &recorded {
        Some(recorded) => check_same_call(
            correlation_id,
            &recorded.call,
            Some(&call.key),
            Some(call.concurrency),
            Some(call.lease_ttl_ms),
        )?,
        None => ctx.store.record_lock_call(run_id, correlation_id, &call)?,
    }
    let closed = recorded.and_then(|recorded| recorded.closed);
    let now_ms = ctx.now.0;
    let result = on_lock_key(ctx, &call.key, None, handoffs, |state| {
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
    ctx: &Ctx<'_>,
    run: &Run,
    correlation_id: &str,
    data: LockAcquiredData,
    handoffs: &mut Vec<LockHandoff>,
) -> Result<EventKind> {
    let run_id = run.run_id.0.as_str();
    let Some(recorded) = ctx.store.get_lock_call(run_id, correlation_id)? else {
        return Err(lock_refusal(
            format!("Lock call \"{correlation_id}\" has no lock_created in run \"{run_id}\""),
            locks::refusal::CALL_UNKNOWN,
        ));
    };
    let created_slot = data.created_slot.filter(|slot| *slot >= 1);
    let created = match created_slot {
        Some(slot) => ctx.store.get_event_at(run_id, slot)?,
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
    if ctx
        .store
        .has_correlation_event_after(run_id, correlation_id, created_slot)?
    {
        return Err(errors::entity_conflict_code(
            format!("{correlation_id} was already acquired"),
            "lock-already-acquired",
        )
        .into());
    }
    let now_ms = ctx.now.0;
    let result = on_lock_key(
        ctx,
        &recorded.call.key,
        Some(&recorded.tag),
        handoffs,
        |state| {
            locks::decide_acquire(
                state,
                locks::AcquireRequest {
                    run_id,
                    correlation_id,
                    concurrency: call.concurrency,
                    lease_ttl_ms: call.lease_ttl_ms,
                    wake: lock_wake(run),
                    closed: recorded.closed.clone(),
                },
                now_ms,
            )
        },
    )?;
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
    if let EventKind::LockAcquired(acquired) = &mut kind {
        acquired.created_slot = Some(created_slot);
    }
    Ok(kind)
}

/// A `lock_released`: gives the call's slot back by its fencing token.
fn release_lock(
    ctx: &Ctx<'_>,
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
    let Some(recorded) = ctx.store.get_lock_call(run_id, correlation_id)? else {
        return Err(lock_refusal(
            format!("Lock call \"{correlation_id}\" has no lock_created in run \"{run_id}\""),
            locks::refusal::CALL_UNKNOWN,
        ));
    };
    let now_ms = ctx.now.0;
    let result = on_lock_key(
        ctx,
        &recorded.call.key,
        Some(&recorded.tag),
        handoffs,
        |state| {
            locks::decide_release(
                state,
                CallRef {
                    run_id,
                    correlation_id,
                    closed: recorded.closed.clone(),
                },
                fencing_token,
                now_ms,
            )
        },
    )?;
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

/// A run that ended gives back every lock call it made; the slots this
/// frees are handed on.
fn reclaim_run_locks(
    ctx: &Ctx<'_>,
    run_id: &str,
    handoffs: &mut Vec<LockHandoff>,
) -> std::result::Result<(), StoreError> {
    let now_ms = ctx.now.0;
    let mut freed = Vec::new();
    for call in ctx.store.list_lock_calls(run_id)? {
        on_lock_key(ctx, &call.call.key, Some(&call.tag), &mut freed, |state| {
            locks::decide_close(
                state,
                CallRef {
                    run_id,
                    correlation_id: &call.correlation_id,
                    closed: call.closed.clone(),
                },
                ClosedReason::Reclaimed,
                now_ms,
            )
        })?;
    }
    // A slot handed to another call of this run was closed with it.
    handoffs.extend(
        freed
            .into_iter()
            .filter(|handoff| handoff.run_id.0 != run_id),
    );
    Ok(())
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
        in_band_count: IN_BAND_SEQ_AT_RUN_CREATION,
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
    input: Option<workflow_native_protocol::payload::Payload>,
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

/// The resume context a hook copies off its run.
pub(crate) fn resume_context(run: &Run) -> HookResumeContext {
    let workflow_core_version = match run.execution_context.get("workflowCoreVersion") {
        Some(JsonValue::String(version)) => version.clone(),
        _ => String::new(),
    };
    HookResumeContext {
        deployment_id: run.deployment_id.clone(),
        workflow_name: run.workflow_name.clone(),
        encryption_public_key: run.encryption_public_key.clone(),
        run_spec_version: run.spec_version,
        workflow_core_version,
    }
}

/// `getMaxEventsForRun`: unbounded for a QuickJS run that snapshots.
pub(crate) fn max_events_for(run: &Run, limits: &Limits) -> u32 {
    let quickjs = matches!(run.execution_context.get("workflowVm"), Some(JsonValue::String(vm)) if vm == "quickjs");
    let snapshots = match run.execution_context.get("snapshotThreshold") {
        Some(JsonValue::Integer(threshold)) => *threshold > 0,
        _ => false,
    };
    if quickjs && snapshots {
        u32::MAX
    } else {
        limits.max_events
    }
}

fn check_attributes(
    attributes: &BTreeMap<String, String>,
    existing: Option<&BTreeMap<String, String>>,
    allow_reserved: bool,
) -> Result<()> {
    let changes: Vec<_> = attributes
        .iter()
        .map(
            |(key, value)| workflow_native_protocol::entities::AttributeChange {
                key: key.clone(),
                value: Some(value.clone()),
            },
        )
        .collect();
    check_attributes_changes(&changes, existing, allow_reserved)
}

fn check_attributes_changes(
    changes: &[workflow_native_protocol::entities::AttributeChange],
    existing: Option<&BTreeMap<String, String>>,
    allow_reserved: bool,
) -> Result<()> {
    attributes::validate(changes, existing, allow_reserved)
        .map_err(|message| Fail::Refuse(errors::attribute_invalid(message)))
}

/// `assertSafeEntityId`.
pub(crate) fn check_id(kind: &str, value: &str) -> std::result::Result<(), Fail> {
    if value.is_empty() || value.contains(['.', '/', '\\', '\0']) {
        return Err(errors::unsafe_entity_id(kind, value).into());
    }
    Ok(())
}

/// The position an events cursor stands for: `key:<eventId>`, a bare event
/// ID, or `<iso>|<eventId>`.
pub(crate) fn parse_event_cursor(cursor: Option<&str>) -> Option<u64> {
    let cursor = cursor.filter(|cursor| !cursor.is_empty())?;
    let id = match cursor.strip_prefix("key:") {
        Some(id) => id,
        None => cursor.split_once('|').map_or(cursor, |(_, id)| id),
    };
    EventId::from(id).slot()
}

/// Integer division rounding up, for positive and negative numerators.
fn ceil_div(numerator: i64, denominator: i64) -> i64 {
    let quotient = numerator.div_euclid(denominator);
    if numerator.rem_euclid(denominator) == 0 {
        quotient
    } else {
        quotient + 1
    }
}
