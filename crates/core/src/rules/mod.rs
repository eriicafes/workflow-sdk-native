//! The World rules: what a World decides when it answers `events.create`,
//! `events.createBatch` and `locks.tick`, when it continues the release of
//! an ended run (`runs.reclaim`), and when it deletes a run's data
//! (`runs.deleteData`) or enforces its retention (`runs.expire`).
//!
//! A [`Rules`] machine decides one call. It asks the World for the records
//! it checks the call against ([`RulesNext::Read`]), and once it has them
//! returns the events to append, the record writes and the call's answer
//! ([`RulesNext::Done`]). It does no I/O and keeps no state between calls:
//! the World reads and commits, atomically, and its clock comes in
//! [`RulesStart`]. `spec/world-rules.md` describes the loop and the records.
//!
//! The rules are those of the Workflow SDK's Local World,
//! `@workflow/world-local`: the in-band fence, `run_created` with its start
//! hook, terminal-run guards, step ordering, hook tokens and forced claims,
//! hook resume deduplication, waits, attributes, rate limits, locks, the
//! zero retention that purges a run's data when it ends, and the deletion
//! of a run's data on demand. A World's own data and metadata retention
//! follow the Postgres World of go-workflow.

pub mod attributes;
mod create;
pub mod errors;
mod locks;
mod rates;
mod retention;
mod tick;
mod tx;
mod ulid;

use std::collections::BTreeMap;
use std::fmt;

use crate::protocol::entities::{HookResumeContext, Run};
use crate::protocol::event::{EventKind, EventType, JsonValue, NewEvent};
use crate::protocol::ids::{HookId, RunId, StepId};
use crate::protocol::rules::{
    RulesAnswer, RulesCall, RulesDecision, RulesNext, RulesRead, RulesRecord, RulesStart,
    RunsDeleteDataParams, RunsExpireParams, RunsReclaimParams,
};
use crate::protocol::time::Timestamp;
use crate::protocol::world::{EventBatchResult, LockTickParams, WorldError, WorldResult};

use self::create::{Params, create};
use self::tx::{Fail, Overlay, Tx};

/// The newest spec version the rules store runs of.
pub const SPEC_VERSION_MAX_SUPPORTED: u32 = crate::protocol::SPEC_VERSION_LOCKS;

/// A run's in-band count once its `run_created` is written.
pub const IN_BAND_SEQ_AT_RUN_CREATION: u64 = 1;

/// A message the machine cannot take in its state, such as an answer with
/// the wrong number of records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RulesError(pub String);

impl fmt::Display for RulesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RulesError {}

/// One World call's decision, as a state machine over the World's records.
pub struct Rules {
    start: RulesStart,
    /// Every record read so far, by its read.
    cache: BTreeMap<RulesRead, RulesRecord>,
    /// A batch's progress: the outcomes of the events decided so far and
    /// the writes they made.
    batch: Batch,
    next: RulesNext,
}

/// A batch's events decided so far.
#[derive(Default)]
struct Batch {
    results: Vec<Result<crate::protocol::world::EventResult, WorldError>>,
    overlay: Overlay,
    /// The in-band count the next event is fenced with.
    expected: Option<u64>,
    /// The slots the batch allocated.
    allocated: u64,
    /// Whether the batch's fence was checked.
    fenced: bool,
    /// The correlation IDs of the events refused so far.
    refused: Vec<String>,
    /// Whether an in-band outcome was refused, which refuses every later
    /// event.
    barrier: bool,
    /// Whether an event ended the run with records left to release.
    reclaim_pending: bool,
    /// When `runs.expire` first has something to do for the run, once an
    /// event ended it.
    expire_at: Option<Timestamp>,
}

impl Rules {
    /// Starts deciding a call.
    pub fn start(start: RulesStart) -> Self {
        let mut rules = Rules {
            start,
            cache: BTreeMap::new(),
            batch: Batch::default(),
            next: RulesNext::Read { reads: Vec::new() },
        };
        rules.advance();
        rules
    }

    /// What the machine needs next.
    pub fn next(&self) -> RulesNext {
        self.next.clone()
    }

    /// Answers the machine's last [`RulesNext::Read`], one record per read
    /// in order.
    pub fn send(&mut self, answer: RulesAnswer) -> Result<(), RulesError> {
        let RulesNext::Read { reads } = &self.next else {
            return Err(RulesError("the rules have decided; nothing is read".into()));
        };
        if answer.answers.len() != reads.len() {
            return Err(RulesError(format!(
                "{} reads were answered with {} records",
                reads.len(),
                answer.answers.len()
            )));
        }
        for (read, record) in reads.iter().zip(&answer.answers) {
            if !answers(read, record) {
                return Err(RulesError(format!(
                    "the read {read:?} cannot be answered with {record:?}"
                )));
            }
        }
        let reads = reads.clone();
        for (read, record) in reads.into_iter().zip(answer.answers) {
            self.cache.insert(read, record);
        }
        self.advance();
        Ok(())
    }

    /// Decides as far as the records read allow. The first read also asks
    /// for the records the call's events name, which every decision of them
    /// reads, so a World answers them in one round.
    fn advance(&mut self) {
        let first = self.cache.is_empty();
        self.next = match self.start.call.clone() {
            RulesCall::EventsCreate(input) => self.decide_create(*input),
            RulesCall::EventsCreateBatch(input) => self.decide_batch(input),
            RulesCall::LocksTick(input) => self.decide_tick(input),
            RulesCall::RunsReclaim(input) => self.decide_reclaim(input),
            RulesCall::RunsDeleteData(input) => self.decide_delete_data(input),
            RulesCall::RunsExpire(input) => self.decide_expire(input),
        };
        if first && let RulesNext::Read { reads } = &mut self.next {
            for read in prefetch(&self.start.call) {
                if !reads.contains(&read) {
                    reads.push(read);
                }
            }
        }
    }

    fn tx(&self, overlay: Overlay) -> Tx<'_> {
        Tx::new(
            &self.cache,
            overlay,
            self.start.now,
            &self.start.limits,
            self.start.tag.as_deref().unwrap_or(""),
        )
    }

    fn decide_create(&self, input: crate::protocol::world::EventsCreateInput) -> RulesNext {
        let params = Params {
            in_band: input.options.in_band,
            expected_seq_in_band: input.options.expected_seq_in_band,
            occurred_at: input.event.occurred_at,
            event_count: input.options.event_count,
            resume_id: input.options.resume_id,
            resume_payload_digest: input.options.resume_payload_digest,
        };
        let mut tx = self.tx(Overlay::default());
        match create(&mut tx, &input.run_id.0, input.event, &params) {
            Ok(created) => {
                let overlay = tx.into_overlay();
                let pending = created.reclaim_pending.then(|| input.run_id.clone());
                let expire_at = created.expire_at;
                let mut next = match created.into_result(&input.run_id.0) {
                    Ok(result) => done(overlay, Some(WorldResult::Event(Box::new(result))), None),
                    Err(error) => done(overlay, None, Some(error)),
                };
                if let RulesNext::Done { decision } = &mut next {
                    decision.reclaim_pending = pending;
                    decision.expire_at = expire_at;
                }
                next
            }
            Err(Fail::Need(reads)) => RulesNext::Read { reads },
            Err(Fail::Refuse(error)) => done(Overlay::default(), None, Some(error)),
            Err(Fail::Recorded(error)) => done(tx.into_overlay(), None, Some(error)),
        }
    }

    /// Decides a batch's events in order, each against the writes of those
    /// before it. An in-band batch is fenced once, and each event takes the
    /// in-band slots after those of the events before it.
    fn decide_batch(&mut self, input: crate::protocol::world::EventsCreateBatchInput) -> RulesNext {
        let run_id = input.run_id.0.as_str();
        if input.in_band && !self.batch.fenced {
            let mut tx = self.tx(Overlay::default());
            match create::check_fence(&mut tx, run_id, input.expected_seq_in_band) {
                Ok(()) => {}
                Err(Fail::Need(reads)) => return RulesNext::Read { reads },
                Err(Fail::Refuse(error) | Fail::Recorded(error)) => {
                    return done(Overlay::default(), None, Some(error));
                }
            }
            self.batch.fenced = true;
            self.batch.expected = input.expected_seq_in_band;
        }
        while let Some(event) = input.events.get(self.batch.results.len()).cloned() {
            let is_outcome = input.in_band && is_batch_outcome(event.kind.event_type());
            if self.batch.barrier {
                self.batch.results.push(Err(errors::world_error(
                    409,
                    "batch-earlier-position-failed",
                    "An earlier outcome in this batch was refused".into(),
                )));
                continue;
            }
            if !event.correlation_id.is_empty()
                && self.batch.refused.contains(&event.correlation_id)
            {
                self.batch.results.push(Err(errors::world_error(
                    409,
                    "batch-earlier-item-failed",
                    format!(
                        "An earlier event for '{}' in this batch was refused",
                        event.correlation_id
                    ),
                )));
                self.batch.barrier = is_outcome;
                continue;
            }
            let correlation_id = event.correlation_id.clone();
            let params = Params {
                in_band: input.in_band,
                expected_seq_in_band: self.batch.expected,
                occurred_at: event.occurred_at,
                ..Params::default()
            };
            let mut tx = self.tx(self.batch.overlay.clone());
            let outcome = create(&mut tx, run_id, event, &params);
            let result = match outcome {
                Ok(created) => {
                    self.batch.overlay = tx.into_overlay();
                    self.batch.reclaim_pending |= created.reclaim_pending;
                    self.batch.expire_at = self.batch.expire_at.or(created.expire_at);
                    created.into_result(run_id)
                }
                Err(Fail::Need(reads)) => return RulesNext::Read { reads },
                Err(Fail::Refuse(error)) => Err(error),
                Err(Fail::Recorded(error)) => {
                    self.batch.overlay = tx.into_overlay();
                    Err(error)
                }
            };
            if result.is_err() {
                if !correlation_id.is_empty() {
                    self.batch.refused.push(correlation_id);
                }
                self.batch.barrier = is_outcome;
            }
            if let Ok(result) = &result {
                let allocated = result.allocated.unwrap_or(0);
                self.batch.allocated += allocated;
                if let Some(expected) = &mut self.batch.expected {
                    *expected += allocated;
                }
            }
            self.batch.results.push(result);
        }
        let overlay = self.batch.overlay.clone();
        let tx = self.tx(overlay);
        let first = self
            .batch
            .results
            .iter()
            .flatten()
            .filter(|result| result.allocated != Some(0))
            .filter_map(|result| result.event.event_id.slot())
            .min();
        let skipped = match (input.event_count, first) {
            (Some(asked_for), Some(first)) if asked_for >= 1 && first > asked_for + 1 => {
                match tx.events_between(run_id, asked_for, first) {
                    Ok(events) => events,
                    Err(Fail::Need(reads)) => return RulesNext::Read { reads },
                    Err(Fail::Refuse(error) | Fail::Recorded(error)) => {
                        return done(Overlay::default(), None, Some(error));
                    }
                }
            }
            _ => Vec::new(),
        };
        let result = EventBatchResult {
            results: self.batch.results.clone(),
            events: skipped,
            has_more: false,
            allocated: input.in_band.then_some(self.batch.allocated),
        };
        let mut next = done(
            tx.into_overlay(),
            Some(WorldResult::EventBatch(result)),
            None,
        );
        if let RulesNext::Done { decision } = &mut next {
            if self.batch.reclaim_pending {
                decision.reclaim_pending = Some(input.run_id.clone());
            }
            decision.expire_at = self.batch.expire_at;
        }
        next
    }

    /// Decides a lock tick: the housekeeping of the tick's key.
    fn decide_tick(&self, input: LockTickParams) -> RulesNext {
        if !locks::valid_tick_id(&input.id) {
            return done(
                Overlay::default(),
                None,
                Some(errors::world_error(
                    400,
                    "",
                    format!("Lock tick ID {:?} is malformed", input.id),
                )),
            );
        }
        let mut tx = self.tx(Overlay::default());
        match tick::decide(&mut tx, &input) {
            Ok(result) => done(tx.into_overlay(), Some(WorldResult::LockTick(result)), None),
            Err(Fail::Need(reads)) => RulesNext::Read { reads },
            Err(Fail::Refuse(error)) => done(Overlay::default(), None, Some(error)),
            Err(Fail::Recorded(error)) => done(tx.into_overlay(), None, Some(error)),
        }
    }

    /// Decides the next part of an ended run's release.
    fn decide_reclaim(&self, input: RunsReclaimParams) -> RulesNext {
        let mut tx = self.tx(Overlay::default());
        match create::reclaim(&mut tx, &input.run_id.0) {
            Ok((handoffs, pending)) => {
                let mut next = done(tx.into_overlay(), Some(WorldResult::Done), None);
                if let RulesNext::Done { decision } = &mut next {
                    decision.lock_handoffs = handoffs;
                    decision.reclaim_pending = pending.then_some(input.run_id);
                }
                next
            }
            Err(Fail::Need(reads)) => RulesNext::Read { reads },
            Err(Fail::Refuse(error)) => done(Overlay::default(), None, Some(error)),
            Err(Fail::Recorded(error)) => done(tx.into_overlay(), None, Some(error)),
        }
    }

    /// Decides the deletion of one finished run's data.
    fn decide_delete_data(&self, input: RunsDeleteDataParams) -> RulesNext {
        let mut tx = self.tx(Overlay::default());
        match retention::delete_data(&mut tx, &input.run_id.0) {
            Ok(result) => done(
                tx.into_overlay(),
                Some(WorldResult::RunDataDeleted(result)),
                None,
            ),
            Err(Fail::Need(reads)) => RulesNext::Read { reads },
            Err(Fail::Refuse(error)) => done(Overlay::default(), None, Some(error)),
            Err(Fail::Recorded(error)) => done(tx.into_overlay(), None, Some(error)),
        }
    }

    /// Decides what retention has made due for one run.
    fn decide_expire(&self, input: RunsExpireParams) -> RulesNext {
        let mut tx = self.tx(Overlay::default());
        match retention::expire(&mut tx, &input.run_id.0) {
            Ok(expired) => {
                let mut next = done(
                    tx.into_overlay(),
                    Some(WorldResult::RunExpired(expired.result)),
                    None,
                );
                if let RulesNext::Done { decision } = &mut next {
                    decision.lock_handoffs = expired.handoffs;
                    decision.reclaim_pending = expired.reclaim_pending.then_some(input.run_id);
                }
                next
            }
            Err(Fail::Need(reads)) => RulesNext::Read { reads },
            Err(Fail::Refuse(error)) => done(Overlay::default(), None, Some(error)),
            Err(Fail::Recorded(error)) => done(tx.into_overlay(), None, Some(error)),
        }
    }
}

/// The machine's decision: the overlay's events and writes, and the
/// answer.
fn done(overlay: Overlay, result: Option<WorldResult>, error: Option<WorldError>) -> RulesNext {
    let (events, writes) = overlay.into_commit();
    RulesNext::Done {
        decision: Box::new(RulesDecision {
            events,
            writes,
            result: if error.is_some() { None } else { result },
            error,
            ..RulesDecision::default()
        }),
    }
}

/// Whether an in-band batch's event is an outcome: a step's result or
/// retry, a sleep's end or a rate limit call's acquisition, which a later
/// event of the batch may have been decided from. Refusing one refuses
/// every later event of the batch.
fn is_batch_outcome(event_type: EventType) -> bool {
    matches!(
        event_type,
        EventType::StepCompleted
            | EventType::StepFailed
            | EventType::StepRetrying
            | EventType::WaitCompleted
            | EventType::RateAcquired
    )
}

/// The records a call names. For events: their run, and the step, wait,
/// hook or token each event is about, which the decision of each event
/// reads unless it is refused first. For a lock tick: the tick. For a
/// reclaim: the run, its lock calls and its hooks. For a data deletion: the
/// run. For an expiry: the run and its hooks.
fn prefetch(call: &RulesCall) -> Vec<RulesRead> {
    let (run_id, events): (&RunId, Vec<(&NewEvent, Option<&str>)>) = match call {
        RulesCall::LocksTick(input) => {
            return vec![RulesRead::LockTick {
                id: input.id.clone(),
            }];
        }
        RulesCall::RunsReclaim(input) => {
            let run_id = input.run_id.clone();
            return vec![
                RulesRead::Run {
                    run_id: run_id.clone(),
                },
                RulesRead::RunLockCalls {
                    run_id: run_id.clone(),
                },
                RulesRead::RunHooks { run_id },
            ];
        }
        RulesCall::RunsDeleteData(input) => {
            return vec![RulesRead::Run {
                run_id: input.run_id.clone(),
            }];
        }
        RulesCall::RunsExpire(input) => {
            let run_id = input.run_id.clone();
            return vec![
                RulesRead::Run {
                    run_id: run_id.clone(),
                },
                RulesRead::RunHooks { run_id },
            ];
        }
        RulesCall::EventsCreate(input) => (
            &input.run_id,
            vec![(&input.event, input.options.resume_id.as_deref())],
        ),
        RulesCall::EventsCreateBatch(input) => (
            &input.run_id,
            input.events.iter().map(|event| (event, None)).collect(),
        ),
    };
    let mut reads = Vec::new();
    for (event, resume_id) in events {
        let correlation_id = &event.correlation_id;
        match &event.kind {
            EventKind::RunCreated(_) => continue,
            EventKind::StepCreated(_)
            | EventKind::StepStarted(_)
            | EventKind::StepCompleted(_)
            | EventKind::StepFailed(_)
            | EventKind::StepRetrying(_)
                if !correlation_id.is_empty() =>
            {
                reads.push(RulesRead::Step {
                    run_id: run_id.clone(),
                    step_id: StepId(correlation_id.clone()),
                });
            }
            EventKind::WaitCreated(_) | EventKind::WaitCompleted(_)
                if !correlation_id.is_empty() =>
            {
                reads.push(RulesRead::Wait {
                    run_id: run_id.clone(),
                    correlation_id: correlation_id.clone(),
                });
            }
            EventKind::HookReceived(_) | EventKind::HookDisposed(_)
                if !correlation_id.is_empty() =>
            {
                if let (EventKind::HookReceived(_), Some(resume_id)) = (&event.kind, resume_id) {
                    reads.push(RulesRead::Resume {
                        run_id: run_id.clone(),
                        resume_id: resume_id.to_owned(),
                    });
                }
                let hook_id = HookId(correlation_id.clone());
                reads.push(RulesRead::Disposal {
                    hook_id: hook_id.clone(),
                });
                reads.push(RulesRead::Hook { hook_id });
            }
            EventKind::HookCreated(data) if !data.token.is_empty() => {
                reads.push(RulesRead::Token {
                    token: data.token.clone(),
                });
            }
            _ => {}
        }
        let run = RulesRead::Run {
            run_id: run_id.clone(),
        };
        if !reads.contains(&run) {
            reads.insert(0, run);
        }
    }
    reads.dedup();
    reads
}

/// Whether a record answers a read: of the read's kind, or none.
fn answers(read: &RulesRead, record: &RulesRecord) -> bool {
    matches!(
        (read, record),
        (_, RulesRecord::None)
            | (
                RulesRead::Run { .. } | RulesRead::RunAnyTag { .. },
                RulesRecord::Run { .. }
            )
            | (
                RulesRead::LastSlot { .. } | RulesRead::CorrelationAfter { .. },
                RulesRecord::Slot { .. }
            )
            | (RulesRead::Step { .. }, RulesRecord::Step { .. })
            | (RulesRead::Wait { .. }, RulesRecord::Wait { .. })
            | (RulesRead::Hook { .. }, RulesRecord::Hook { .. })
            | (RulesRead::RunHooks { .. }, RulesRecord::Hooks { .. })
            | (RulesRead::Token { .. }, RulesRecord::Token { .. })
            | (RulesRead::Disposal { .. }, RulesRecord::Disposal { .. })
            | (RulesRead::Resume { .. }, RulesRecord::Resume { .. })
            | (
                RulesRead::StartHookRejection { .. },
                RulesRecord::StartHookRejection { .. }
            )
            | (
                RulesRead::EventAt { .. } | RulesRead::FindEvent { .. },
                RulesRecord::Event { .. }
            )
            | (RulesRead::Events { .. }, RulesRecord::Events { .. })
            | (RulesRead::LockKey { .. }, RulesRecord::LockKey { .. })
            | (RulesRead::LockCall { .. }, RulesRecord::LockCall { .. })
            | (
                RulesRead::RunLockCalls { .. },
                RulesRecord::LockCalls { .. }
            )
            | (RulesRead::RateKey { .. }, RulesRecord::RateKey { .. })
            | (RulesRead::LockTick { .. }, RulesRecord::LockTick { .. })
    )
}

/// `getMaxEventsForRun`: the most events a run records, `max_events`
/// unless it is a QuickJS run that snapshots, which is unbounded.
pub fn max_events_for(run: &Run, max_events: u32) -> u32 {
    let quickjs = matches!(run.execution_context.get("workflowVm"), Some(JsonValue::String(vm)) if vm == "quickjs");
    let snapshots = match run.execution_context.get("snapshotThreshold") {
        Some(JsonValue::Integer(threshold)) => *threshold > 0,
        _ => false,
    };
    if quickjs && snapshots {
        u32::MAX
    } else {
        max_events
    }
}

/// The resume context a hook copies off its run.
pub fn resume_context(run: &Run) -> HookResumeContext {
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

/// `ranPurge`: whether a run's data was deleted: it ended with zero
/// retention, or its retention ran out.
pub fn ran_purge(run: &Run, now: Timestamp) -> bool {
    if !run.status.is_terminal() {
        return false;
    }
    attributes::purges_on_finish(&run.attributes) || run.expired_at.is_some_and(|at| at <= now)
}

/// `withRunPayloadsPurged`: a terminal run without its own payloads,
/// expired at `purged_at`.
pub fn run_without_payloads(mut run: Run, purged_at: Timestamp) -> Run {
    run.input = None;
    run.output = None;
    run.error = None;
    if let Some(start_hook) = &mut run.start_hook {
        start_hook.metadata = None;
    }
    run.expired_at = Some(purged_at);
    run
}
