//! Rate limit and lock calls, as the Workflow SDK's single orchestrator
//! makes them.
//!
//! A call is one correlation ID, `rate_<ulid>` or `lock_<ulid>`, drawn from
//! the run's seed like a step's. The orchestrator writes the call's request,
//! a `rate_created` or `lock_created`, and the World commits what it decided
//! in its place: the call goes ahead with `rate_acquired` or `lock_acquired`,
//! fails with `rate_failed` or `lock_failed`, or waits, the request then
//! holding the time its slot comes or when it asks again. A waiting call is
//! an open wait: a later delivery claims its slot with `rate_acquired` or
//! `lock_acquired` naming the request's slot. A lock write that hands slots
//! to other runs' waiting calls wakes those runs.

use crate::protocol::client::ResolveData;
use crate::protocol::world::RunsGetInput;
use std::collections::HashSet;

use super::hooks::rejected;
use super::{
    ENTITY_CONFLICT, OrchestratorDelivery, Pass, State, USER_ERROR, event_type_name,
    validation_failure,
};
use crate::delivery::{Action, Appended, delivery_prefix, retry};
use crate::error::{ErrorRecord, json_string};
use crate::lock_tick;
use crate::protocol::event::JsonValue;
use crate::protocol::event::{
    AttrSetData, Event, EventKind, LockAcquiredData, LockCreatedData, LockReleasedData,
    RateAcquiredData, RateCreatedData,
};
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{CommandReply, DeliveryOutcome, ErrorClass, LogLevel, LogRecord};
use crate::protocol::world::{
    LockHandoff, LockTickRef, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use crate::protocol::{SPEC_VERSION_LOCKS, SPEC_VERSION_RATE_LIMITS};
use crate::step::lost_lock_record;

/// The longest rate limit or lock key, in UTF-8 bytes.
const MAX_KEY_BYTES: usize = 512;
/// Keys with this prefix are reserved for the SDK's own libraries.
const RESERVED_KEY_PREFIX: &str = "$";
/// The longest rate limit period: a day.
const MAX_RATE_PERIOD_MS: u64 = 24 * 60 * 60 * 1000;
/// Lease bounds of a lock call.
const MIN_LOCK_LEASE_MS: u64 = 60_000;
const MAX_LOCK_LEASE_MS: u64 = 24 * 60 * 60_000;
/// JavaScript's largest safe integer, which the SDK's checks bound counts by.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
/// The finest step of a lock call's timer grid, and the most it doubles.
const LOCK_TIMER_GRID: i64 = 60_000;
const LOCK_TIMER_MAX_GRID_LEVEL: u32 = 6;
/// How far past the sender's clock a lock timer must be.
const LOCK_TIMER_MARGIN: i64 = 2_000;
/// The World's refusal of a release whose slot the call no longer holds.
const LOCK_NOT_HELD: &str = "lock-not-held";
/// The World's refusals of a lock write that hold on every replay.
const LOCK_REFUSALS: [&str; 4] = [
    "lock-request-mismatch",
    "lock-acquired-without-lock-created",
    LOCK_NOT_HELD,
    "lock-call-unknown",
];

/// One rate limit or lock write the workflow's replay asked for.
pub(super) enum CallWrite {
    /// An attribute write of the same pass, which the SDK makes first.
    Attributes(String, AttrSetData),
    Rate(String, RateCreatedData),
    Lock(String, LockCreatedData),
    Release(String, LockReleasedData),
}

/// What a refused call write leaves.
enum Refused {
    /// The delivery ends, or goes on with this.
    Ends(Box<Action>),
    /// The World holds no slot for a release.
    Release(Box<WorldError>),
}

/// The writes of a pass's calls, made one at a time, but for the rate limit
/// calls a World takes in one batch.
pub(super) struct CallWrites {
    pub(super) pass: Box<Pass>,
    pub(super) writes: Vec<CallWrite>,
    pub(super) next: usize,
    /// How many of them, from the next on, are on the wire in one batch.
    pub(super) sent: usize,
    /// The rate limit calls to write again, in the next batch.
    pub(super) again: Vec<CallWrite>,
    /// How many times each rate limit call was written again.
    pub(super) resends: super::HashMap<String, u32>,
    /// A write settled a call, so the workflow replays again.
    pub(super) settled: bool,
}

impl OrchestratorDelivery {
    /// Answers a rate limit call.
    pub(super) fn rate_limit(&mut self, mut call: RateCreatedData) -> Result<CommandReply, String> {
        if let Err((code, message, fields)) = check_rate_call(&call) {
            return Ok(rejected(
                ErrorClass::RangeError,
                code,
                format!("experimental_rateLimit(): {message}"),
                fields,
            ));
        }
        // A burst of 1 is no burst.
        if call.burst == Some(1) {
            call.burst = None;
        }
        let pass = self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass");
        let ulid = pass.seed.ulid().map_err(|error| error.to_string())?;
        let id = format!("rate_{ulid}");
        pass.reached.insert(ulid.clone());
        let Some(&index) = self.log.declarations.get(&ulid) else {
            call.creator_message_id = self.message_id();
            let pass = self
                .pass
                .as_mut()
                .expect("a replaying orchestrator has a pass");
            pass.rates.push((id.clone(), call));
            return Ok(CommandReply::RateScheduled { rate_id: id });
        };
        let event = &self.log.events[index];
        let recorded = match &event.kind {
            EventKind::RateCreated(data) => Some(data.key.clone()),
            EventKind::RateAcquired(data) => data.key.clone(),
            EventKind::RateFailed(data) => Some(data.key.clone()).filter(|key| !key.is_empty()),
            kind => {
                let message = format!(
                    "Replay divergence: Unexpected event type for rate limit call {id} \"{}\"",
                    event_type_name(kind)
                );
                return Ok(self.diverge(index, message));
            }
        };
        if let Some(diverged) =
            self.key_mismatch(index, &id, "rate limit", recorded.as_deref(), &call.key)
        {
            return Ok(diverged);
        }
        Ok(CommandReply::RateScheduled { rate_id: id })
    }

    /// Answers a lock call.
    pub(super) fn lock(&mut self, mut call: LockCreatedData) -> Result<CommandReply, String> {
        if let Err((code, message, fields)) = check_lock_call(&call) {
            return Ok(rejected(
                ErrorClass::RangeError,
                code,
                format!("experimental_lock(): {message}"),
                fields,
            ));
        }
        let pass = self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass");
        let ulid = pass.seed.ulid().map_err(|error| error.to_string())?;
        let id = format!("lock_{ulid}");
        pass.reached.insert(ulid.clone());
        let Some(&index) = self.log.declarations.get(&ulid) else {
            call.creator_message_id = self.message_id();
            let pass = self
                .pass
                .as_mut()
                .expect("a replaying orchestrator has a pass");
            pass.locks.push((id.clone(), call));
            return Ok(CommandReply::LockScheduled { lock_id: id });
        };
        let event = &self.log.events[index];
        let recorded = match &event.kind {
            EventKind::LockCreated(data) => Some(data.key.clone()),
            EventKind::LockAcquired(data) => data.key.clone(),
            EventKind::LockFailed(data) => data.key.clone(),
            kind => {
                let message = format!(
                    "Replay divergence: Unexpected event type for lock call {id} \"{}\"",
                    event_type_name(kind)
                );
                return Ok(self.diverge(index, message));
            }
        };
        if let Some(diverged) =
            self.key_mismatch(index, &id, "lock", recorded.as_deref(), &call.key)
        {
            return Ok(diverged);
        }
        // A held slot names its token and lease.
        let unheld = self.log.events.iter().position(|event| {
            event.correlation_id == id
                && matches!(&event.kind, EventKind::LockAcquired(data)
                    if data.fencing_token.is_none() || data.lease_expires_at.is_none())
        });
        if let Some(index) = unheld {
            let message = format!(
                "Replay divergence: lock_acquired for {id} carries no fencing token or lease"
            );
            return Ok(self.diverge(index, message));
        }
        Ok(CommandReply::LockScheduled { lock_id: id })
    }

    /// Answers the release of a held slot.
    pub(super) fn release_lock(&mut self, lock_id: String) -> Result<CommandReply, String> {
        let Some((acquired, held)) = held_slot(&self.log.events, &lock_id) else {
            return Err(format!("lock call {lock_id} holds no slot to release"));
        };
        let released = self.log.events.iter().position(|event| {
            event.correlation_id == lock_id && matches!(event.kind, EventKind::LockReleased(_))
        });
        if let Some(index) = released {
            let EventKind::LockReleased(data) = &self.log.events[index].kind else {
                unreachable!("the event is a lock_released");
            };
            if data.fencing_token != held {
                let message = format!(
                    "Replay divergence: lock_released for {lock_id} gives back token {}, but the call holds {held}",
                    data.fencing_token
                );
                return Ok(self.diverge(index, message));
            }
            return Ok(CommandReply::Ok);
        }
        let acquired_slot = self.log.events[acquired].event_id.slot();
        let pass = self
            .pass
            .as_mut()
            .expect("a replaying orchestrator has a pass");
        if !pass.releases.iter().any(|(id, _)| *id == lock_id) {
            pass.releases.push((
                lock_id,
                LockReleasedData {
                    fencing_token: held,
                    acquired_slot,
                    released: None,
                    lease_expired: None,
                },
            ));
        }
        Ok(CommandReply::Ok)
    }

    fn key_mismatch(
        &mut self,
        index: usize,
        id: &str,
        what: &str,
        recorded: Option<&str>,
        key: &str,
    ) -> Option<CommandReply> {
        let recorded = recorded.filter(|recorded| *recorded != key)?;
        let message = format!(
            "Replay divergence: {} for {id} is for {what} key {}, but the current call is for {}",
            event_type_name(&self.log.events[index].kind),
            json_string(recorded),
            json_string(key)
        );
        Some(self.diverge(index, message))
    }

    /// Reports whether a pass made calls to write before its steps.
    pub(super) fn has_call_writes(pass: &Pass) -> bool {
        !pass.rates.is_empty() || !pass.locks.is_empty() || !pass.releases.is_empty()
    }

    /// Writes the pass's attribute changes and calls, one at a time, in the
    /// SDK's order: attributes, rate limit calls, lock calls, releases.
    pub(super) fn begin_call_writes(&mut self, now: Timestamp, mut pass: Pass) -> Action {
        let mut writes: Vec<CallWrite> = std::mem::take(&mut pass.attributes)
            .into_iter()
            .map(|(id, data)| CallWrite::Attributes(id, data))
            .collect();
        writes.extend(
            std::mem::take(&mut pass.rates)
                .into_iter()
                .map(|(id, data)| CallWrite::Rate(id, data)),
        );
        writes.extend(
            std::mem::take(&mut pass.locks)
                .into_iter()
                .map(|(id, data)| CallWrite::Lock(id, data)),
        );
        writes.extend(
            std::mem::take(&mut pass.releases)
                .into_iter()
                .map(|(id, data)| CallWrite::Release(id, data)),
        );
        let settled = writes
            .iter()
            .any(|write| matches!(write, CallWrite::Attributes(..)));
        self.write_calls(
            now,
            CallWrites {
                pass: Box::new(pass),
                writes,
                next: 0,
                sent: 1,
                again: Vec::new(),
                resends: super::HashMap::new(),
                settled,
            },
        )
    }

    /// The rate limit calls of `writes` from the next on, which go out in one
    /// batch.
    fn rates_beside(&self, writes: &CallWrites) -> usize {
        if !self.batches_rates() {
            return 1;
        }
        writes.writes[writes.next.min(writes.writes.len())..]
            .iter()
            .take_while(|write| matches!(write, CallWrite::Rate(..)))
            .take(super::MAX_BATCH_EVENTS)
            .count()
            .max(1)
    }

    /// Makes the next call write, or goes on once none is left: the
    /// workflow replays again over a call the World settled, and otherwise
    /// the pass's steps and waits are written.
    fn write_calls(&mut self, now: Timestamp, mut writes: CallWrites) -> Action {
        writes.sent = self.rates_beside(&writes);
        if writes.sent > 1 {
            let calls: Vec<(String, RateCreatedData)> = writes.writes[writes.next..][..writes.sent]
                .iter()
                .filter_map(|write| match write {
                    CallWrite::Rate(id, data) => Some((id.clone(), data.clone())),
                    _ => None,
                })
                .collect();
            let events = calls
                .into_iter()
                .map(|(id, data)| {
                    let mut event = self.new_event(EventKind::RateCreated(data), id);
                    event.spec_version = SPEC_VERSION_RATE_LIMITS;
                    event
                })
                .collect();
            self.state = State::WriteCalls(Box::new(writes));
            return Action::Effects(vec![self.create_batch(events)]);
        }
        let Some(write) = writes.writes.get(writes.next) else {
            if writes.settled {
                // The workflow takes the settled calls in this delivery; the
                // pass's steps and waits are written after it yields again.
                self.pass = Some(*writes.pass);
                return self.begin_pass(now);
            }
            return self.declare_steps(now, *writes.pass);
        };
        let lock_ticks = self.start.host.capabilities().lock_ticks;
        let (kind, id, spec_version) = match write {
            CallWrite::Attributes(id, data) => (EventKind::AttrSet(data.clone()), id.clone(), None),
            CallWrite::Rate(id, data) => (
                EventKind::RateCreated(data.clone()),
                id.clone(),
                Some(SPEC_VERSION_RATE_LIMITS),
            ),
            CallWrite::Lock(id, data) => (
                EventKind::LockCreated(LockCreatedData {
                    lock_ticks,
                    ..data.clone()
                }),
                id.clone(),
                Some(SPEC_VERSION_LOCKS),
            ),
            CallWrite::Release(id, data) => (
                EventKind::LockReleased(data.clone()),
                id.clone(),
                Some(SPEC_VERSION_LOCKS),
            ),
        };
        let mut event = self.new_event(kind, id);
        if let Some(version) = spec_version {
            event.spec_version = version;
        }
        self.state = State::WriteCalls(Box::new(writes));
        Action::Effects(vec![self.create_event(event)])
    }

    /// Takes the result of a call write, or of a batch of them. A rate limit
    /// call the World refused before deciding it goes out again in the next
    /// batch.
    pub(super) fn calls_written(
        &mut self,
        now: Timestamp,
        mut writes: CallWrites,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        // A lone call that went out behind an outcome is answered in its
        // batch.
        if writes.sent == 1 && !matches!(result, Some(Ok(WorldResult::EventBatch(_)))) {
            return match self.call_written(&mut writes, result) {
                Ok(()) => self.write_calls(now, writes),
                Err(Refused::Ends(action)) => *action,
                Err(Refused::Release(error)) => {
                    self.state = State::ReleaseRefused {
                        writes: Box::new(writes),
                        error,
                    };
                    Action::Effects(vec![WorldCall::RunsGet(RunsGetInput {
                        run_id: self.message.run_id.clone(),
                        resolve_data: ResolveData::None,
                    })])
                }
            };
        }
        let results = match self.take_batch(result) {
            Ok(results) => results,
            Err(action) => return action,
        };
        for result in results {
            if let Err(error) = &result
                && let CallWrite::Rate(id, _) = &writes.writes[writes.next]
                && let resends = writes.resends.get(id).copied().unwrap_or_default()
                && let Some(resends) = self.resends_rate("rate_created", id, error, resends)
            {
                writes.resends.insert(id.clone(), resends);
                let write = writes.writes.remove(writes.next);
                writes.again.push(write);
                continue;
            }
            // The batch's answer counted its slot.
            let result = result.map(|mut result| {
                result.allocated = Some(0);
                WorldResult::Event(Box::new(result))
            });
            match self.call_written(&mut writes, Some(result)) {
                Ok(()) => {}
                Err(Refused::Ends(action)) => return *action,
                Err(Refused::Release(_)) => unreachable!("a batch writes rate limit calls"),
            }
        }
        let again = std::mem::take(&mut writes.again);
        writes.writes.splice(writes.next..writes.next, again);
        self.write_calls(now, writes)
    }

    /// Takes the result of the next of `writes`.
    fn call_written(
        &mut self,
        writes: &mut CallWrites,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Result<(), Refused> {
        let ends = |action| Err(Refused::Ends(Box::new(action)));
        let write = &writes.writes[writes.next];
        writes.next += 1;
        match result {
            Some(Ok(WorldResult::Event(result))) => {
                let event = result.appended().clone();
                self.merge(*result);
                match &event.kind {
                    EventKind::LockCreated(data) => {
                        // This delivery just heard where the call stands: it
                        // asks again at its retry time, or when woken.
                        self.lock_not_before
                            .insert(event.correlation_id.clone(), data.retry_at);
                    }
                    EventKind::RateCreated(_) => {}
                    _ => writes.settled = true,
                }
                Ok(())
            }
            Some(Ok(_)) | None => ends(retry("events.create returned no event")),
            Some(Err(error)) => {
                let refusal = match write {
                    _ if error.sentinel == ENTITY_CONFLICT => {
                        // The SDK's QuickJS engine logs only a lock's.
                        let node = !self.sandboxed();
                        let recorded = match write {
                            CallWrite::Release(id, _) => {
                                Some(("Lock release already recorded, continuing", id))
                            }
                            CallWrite::Lock(id, _) => {
                                Some(("Lock call already recorded, continuing", id))
                            }
                            CallWrite::Rate(id, _) if node => {
                                Some(("Rate limit call already recorded, continuing", id))
                            }
                            CallWrite::Attributes(id, _) if node => {
                                Some(("Workflow attribute event already exists, continuing", id))
                            }
                            CallWrite::Rate(..) | CallWrite::Attributes(..) => None,
                        };
                        if let Some((message, id)) = recorded {
                            self.log_conflict(message, id, &error);
                        }
                        None
                    }
                    CallWrite::Attributes(..) if validation_failure(&error) => {
                        Some(super::fatal_validation("setAttributes", &error))
                    }
                    CallWrite::Rate(..) if validation_failure(&error) => Some(fatal(
                        if mentions_spec(&error.message, SPEC_VERSION_RATE_LIMITS) {
                            format!(
                                "{} (The World refused it: {})",
                                rate_spec_message(self.run().spec_version),
                                error.message
                            )
                        } else {
                            format!(
                                "experimental_rateLimit() failed World validation: {}",
                                error.message
                            )
                        },
                        &error,
                    )),
                    // A release after the run ended has nothing left to do.
                    CallWrite::Release(..) if error.sentinel == LOCK_NOT_HELD => {
                        return Err(Refused::Release(Box::new(error)));
                    }
                    CallWrite::Lock(..) if validation_failure(&error) || lock_refusal(&error) => {
                        Some(self.lock_refused("call", &error))
                    }
                    CallWrite::Release(..)
                        if validation_failure(&error) || lock_refusal(&error) =>
                    {
                        Some(self.lock_refused("release", &error))
                    }
                    _ => return ends(self.refused("events.create", &error)),
                };
                match refusal {
                    // Another delivery recorded it.
                    None => Ok(()),
                    Some(error) => ends(self.fail_run(error, USER_ERROR)),
                }
            }
        }
    }

    /// Reports whether a step's retry needs the lock events before the
    /// restored checkpoint: a step's own history doesn't tell which slots
    /// the run held when it was created.
    pub(super) fn lacks_retry_locks(&self) -> bool {
        self.retry_locks.is_none()
            && self.log.restored > 0
            && self.run().spec_version >= SPEC_VERSION_LOCKS
    }

    /// Reads a page of the `remaining` events the checkpoint consumed for
    /// their lock events, without data, once per delivery, as the SDK's
    /// `loadRetryLocks`.
    pub(super) fn read_retry_locks(&mut self, cursor: Option<String>, remaining: usize) -> Action {
        self.state = State::ReadRetryLocks { remaining };
        Action::Effects(vec![WorldCall::EventsList(super::EventsListInput {
            run_id: self.message.run_id.clone(),
            pagination: super::Pagination {
                cursor,
                limit: Some(remaining.min(1000) as u32),
                sort_order: Some(crate::protocol::client::SortOrder::Asc),
            },
            resolve_data: ResolveData::None,
        })])
    }

    /// Takes a page of the read of [`Self::read_retry_locks`].
    pub(super) fn retry_locks_read(
        &mut self,
        now: Timestamp,
        remaining: usize,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        let page = match result {
            Some(Ok(WorldResult::Events(page))) => page,
            Some(Err(error)) => return self.refused("events.list", &error),
            _ => return retry("events.list returned no events"),
        };
        let left = remaining.saturating_sub(page.data.len());
        self.retry_locks_pages
            .extend(page.data.into_iter().take(remaining).filter(|event| {
                matches!(
                    event.kind,
                    EventKind::LockCreated(_)
                        | EventKind::LockAcquired(_)
                        | EventKind::LockReleased(_)
                )
            }));
        if left == 0 {
            self.retry_locks = Some(std::mem::take(&mut self.retry_locks_pages));
            return self.next_inline(now);
        }
        match page.cursor.filter(|_| page.has_more) {
            Some(cursor) => self.read_retry_locks(Some(cursor), left),
            None => retry("Incomplete lock history for inline step retry"),
        }
    }

    /// Takes the run read after the World refused a release as not held:
    /// the release is let go when the run has ended, and fails the run
    /// otherwise.
    pub(super) fn release_refused(
        &mut self,
        now: Timestamp,
        writes: CallWrites,
        error: WorldError,
        run: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        // A run that can't be read counts as running.
        let ended = matches!(run, Some(Ok(WorldResult::Run(run))) if run.status.is_terminal());
        if ended {
            // As the SDK's `RELEASE_AFTER_RUN_ENDED_MESSAGE`.
            if let CallWrite::Release(id, _) = &writes.writes[writes.next - 1] {
                self.log_conflict(
                    "experimental_lock() release came after the run ended, so its lock was already released",
                    id,
                    &error,
                );
            }
            return self.write_calls(now, writes);
        }
        let error = self.lock_refused("release", &error);
        self.fail_run(error, USER_ERROR)
    }

    /// Logs that the World refused the write of `id` with `error`, which the
    /// delivery goes on from.
    pub(super) fn log_conflict(&mut self, message: &str, id: &str, error: &WorldError) {
        self.info(
            message,
            vec![
                ("workflowRunId", self.message.run_id.0.clone().into()),
                ("correlationId", id.into()),
                ("message", error.message.clone().into()),
            ],
        );
    }

    /// The `FatalError` of a lock call or release the World refused.
    fn lock_refused(&self, what: &str, error: &WorldError) -> ErrorRecord {
        fatal(
            if mentions_spec(&error.message, SPEC_VERSION_LOCKS) {
                format!(
                    "{} (The World refused it: {})",
                    lock_spec_message(self.run().spec_version),
                    error.message
                )
            } else {
                format!(
                    "experimental_lock() {what} was refused by the World: {}",
                    error.message
                )
            },
            error,
        )
    }

    /// Claims the slot of a waiting rate limit call whose slot came.
    pub(super) fn claim_rate(&mut self, id: &str, created_slot: u64) -> WorldCall {
        let event = self.rate_claim(id, created_slot);
        self.create_event(event)
    }

    /// The event that claims the slot of a waiting rate limit call.
    pub(super) fn rate_claim(&mut self, id: &str, created_slot: u64) -> super::NewEvent {
        let kind = EventKind::RateAcquired(RateAcquiredData {
            created_slot: Some(created_slot),
            ..Default::default()
        });
        let mut event = self.new_event(kind, id.to_owned());
        event.spec_version = SPEC_VERSION_RATE_LIMITS;
        event
    }

    /// Asks the World again for a waiting lock call's slot.
    pub(super) fn claim_lock(&mut self, id: &str, created_slot: u64) -> WorldCall {
        self.own_handoffs.remove(id);
        let kind = EventKind::LockAcquired(LockAcquiredData {
            created_slot: Some(created_slot),
            lock_ticks: self.start.host.capabilities().lock_ticks,
            ..Default::default()
        });
        let mut event = self.new_event(kind, id.to_owned());
        event.spec_version = SPEC_VERSION_LOCKS;
        self.create_event(event)
    }

    /// What a refused lock claim leaves: the time the call asks again, or
    /// `None` when only a wake asks, and the timer to arm for it.
    pub(super) fn lock_claim_refused(
        &mut self,
        id: &str,
        anchor: Option<Timestamp>,
        error: &WorldError,
        now: Timestamp,
    ) -> Option<Timestamp> {
        self.take_handoffs(&error.lock_handoffs);
        self.take_tick(error.lock_tick.as_deref(), id);
        if error.retry_at.is_none() && error.lock_tick.is_some() {
            self.lock_not_before.insert(id.to_owned(), None);
            return None;
        }
        let retry_at = error.retry_at.unwrap_or(Timestamp(
            now.0
                + error
                    .retry_after
                    .map_or(1000, |after| after.0 as i64)
                    .max(1000),
        ));
        self.lock_not_before.insert(id.to_owned(), Some(retry_at));
        Some(lock_timer_at(anchor, retry_at, now))
    }

    /// Notes the slots a write handed to waiting calls: this run's own are
    /// claimed in this delivery, and every other run is woken once before
    /// the delivery ends.
    pub(super) fn take_handoffs(&mut self, handoffs: &[LockHandoff]) {
        let own = self.message.run_id.clone();
        for handoff in handoffs {
            if handoff.run_id == own {
                self.own_handoffs.insert(handoff.correlation_id.clone());
            }
        }
        let prefix = delivery_prefix(&self.start).to_owned();
        let (wakes, unknown) = lock_tick::wakes(&prefix, handoffs, Some(&own.0));
        for granted in unknown {
            self.log(lock_tick::unknown_waiter(Some(&own), &granted));
        }
        for wake in wakes {
            if !self
                .lock_wakes
                .iter()
                .any(|known| known.run_id == wake.run_id)
            {
                self.lock_wakes.push(wake);
            }
        }
    }

    /// Notes a lock tick a World's answer named, to arm before the delivery
    /// ends, when the World runs ticks. Every answer that names one arms it:
    /// the queue collapses the sends for one tick and grid point.
    pub(super) fn take_tick(&mut self, tick: Option<&LockTickRef>, correlation_id: &str) {
        let Some(tick) = tick else {
            return;
        };
        if !self.start.host.capabilities().lock_ticks || !lock_tick::valid(tick) {
            return;
        }
        self.lock_tick_arms
            .push((tick.clone(), correlation_id.to_owned()));
    }

    /// What the delivery owes before it ends with `outcome`, however it
    /// ends: the wakes of the runs its writes handed lock slots to, the
    /// lock ticks its answers named and, when the fence refused it or its
    /// run-ahead stopped, the messages its writes still owe. `None` when it
    /// owes nothing.
    pub(crate) fn owed_sends(
        &mut self,
        now: Timestamp,
        outcome: &DeliveryOutcome,
    ) -> Option<Action> {
        let messages = if std::mem::take(&mut self.send_owed) {
            self.unsent_messages(now)
        } else {
            Vec::new()
        };
        if !self.confirms()
            && self.lock_wakes.is_empty()
            && self.lock_tick_arms.is_empty()
            && messages.is_empty()
        {
            return None;
        }
        let wakes = std::mem::take(&mut self.lock_wakes);
        let mut calls: Vec<WorldCall> = wakes.iter().map(lock_tick::Wake::call).collect();
        let prefix = delivery_prefix(&self.start);
        let deployment = &self.start.deployment_id;
        let ticks = std::mem::take(&mut self.lock_tick_arms);
        calls.extend(ticks.iter().map(|(tick, _)| {
            let at = lock_tick::grid_time(tick.at);
            lock_tick::arm_call(prefix, &tick.id, deployment, at, now)
        }));
        calls.extend(messages);
        calls.extend(self.take_confirmed());
        self.state = State::LockWakes {
            outcome: outcome.clone(),
            wakes,
            ticks,
        };
        Some(Action::Effects(calls))
    }

    /// The messages the delivery's own writes still owe, as the SDK's
    /// `sendOwedMessages` sends them: those of its background steps, and the
    /// timers of the waits it owns.
    pub(super) fn unsent_messages(&mut self, now: Timestamp) -> Vec<WorldCall> {
        if self.run.is_none() || self.log.events.is_empty() {
            return Vec::new();
        }
        let mut calls = self.step_messages(now);
        calls.extend(self.arm_timers(now));
        calls
    }

    /// Takes the results of the owed sends: a wake that fails is let go, as
    /// the waiter's backstop finds its slot, but a tick that fails to arm
    /// fails the delivery, since waiters answered without a retry time have
    /// no other timer, and so does a message its writes owe. Its redelivery
    /// asks the World again and sends again.
    pub(super) fn owed_sent(
        &mut self,
        outcome: DeliveryOutcome,
        wakes: Vec<lock_tick::Wake>,
        ticks: Vec<(LockTickRef, String)>,
        results: Vec<Result<WorldResult, WorldError>>,
    ) -> Action {
        for (wake, result) in wakes.iter().zip(&results) {
            if let Err(error) = result {
                self.log(wake.unsent(Some(&self.message.run_id), error));
            }
        }
        let wakes = wakes.len();
        for ((tick, correlation_id), result) in ticks.into_iter().zip(&results[wakes..]) {
            if let Err(error) = result {
                let record = LogRecord::new(
                    LogLevel::Warn,
                    "Could not arm a lock tick; the delivery will be retried to arm it again",
                )
                .with("workflowRunId", self.message.run_id.0.clone())
                .with("correlationId", correlation_id)
                .with("lockTickId", tick.id)
                .with("lockTickAt", tick.at.0)
                .with("error", error.message.clone());
                self.log(record);
            }
        }
        if matches!(outcome, DeliveryOutcome::Retry { .. }) {
            return Action::Done(outcome);
        }
        let failed = results
            .into_iter()
            .skip(wakes)
            .find_map(|result| match result {
                Ok(WorldResult::QueuedBatch(items)) => items
                    .into_iter()
                    .find_map(Result::err)
                    .map(|error| ("queue.queueBatch", error)),
                Ok(_) => None,
                Err(error) => Some(("queue.queue", error)),
            });
        match failed {
            Some((call, error)) => crate::delivery::retry_call(call, &error),
            None => Action::Done(outcome),
        }
    }

    /// Reports whether this delivery asks for a waiting lock call's slot
    /// now: once per delivery whatever its backstop, at once for a slot this
    /// run's own write handed it, and otherwise not before the retry time the
    /// World last answered.
    pub(super) fn lock_due(&self, id: &str, now: Timestamp) -> bool {
        if self.own_handoffs.contains(id) {
            return true;
        }
        match self.lock_not_before.get(id) {
            None => true,
            Some(None) => false,
            Some(Some(at)) => at.0 <= now.0,
        }
    }
}

/// The token and `lock_acquired` index of the slot a lock call holds.
pub(super) fn held_slot(events: &[Event], id: &str) -> Option<(usize, u64)> {
    events
        .iter()
        .enumerate()
        .find_map(|(index, event)| match &event.kind {
            EventKind::LockAcquired(data) if event.correlation_id == id => {
                data.fencing_token.map(|token| (index, token))
            }
            _ => None,
        })
}

/// A refused rate limit or lock call: the check's code, the SDK's message
/// and the values it names.
type CallRejection = (&'static str, String, Vec<(&'static str, JsonValue)>);

/// Checks a rate limit call as the SDK and the World do.
fn check_rate_call(call: &RateCreatedData) -> Result<(), CallRejection> {
    if let Some(burst) = call.burst
        && !(1..=MAX_SAFE_INTEGER).contains(&burst)
    {
        return Err((
            "rate_burst_invalid",
            format!("burst must be a whole number of at least 1, got {burst}"),
            vec![("burst", burst.into())],
        ));
    }
    if call.key.is_empty() {
        return Err((
            "rate_key_empty",
            "rate limit key must be a non-empty string".into(),
            Vec::new(),
        ));
    }
    if call.key.len() > MAX_KEY_BYTES {
        return Err((
            "rate_key_too_long",
            format!(
                "rate limit key is {} bytes, more than the {MAX_KEY_BYTES} allowed",
                call.key.len()
            ),
            vec![
                ("bytes", call.key.len().into()),
                ("max", MAX_KEY_BYTES.into()),
            ],
        ));
    }
    if !(1..=MAX_SAFE_INTEGER).contains(&call.limit) {
        return Err((
            "rate_limit_invalid",
            format!("rate limit must be a positive integer, got {}", call.limit),
            vec![("limit", call.limit.into())],
        ));
    }
    if !(1..=MAX_SAFE_INTEGER).contains(&call.period_ms) {
        return Err((
            "rate_period_invalid",
            format!(
                "rate limit period must be a positive whole number of milliseconds, got {}",
                call.period_ms
            ),
            vec![("periodMs", call.period_ms.into())],
        ));
    }
    if call.period_ms > MAX_RATE_PERIOD_MS {
        return Err((
            "rate_period_too_long",
            format!(
                "rate limit period of {}ms is longer than the 24 hours allowed",
                call.period_ms
            ),
            vec![("periodMs", call.period_ms.into())],
        ));
    }
    if let Some(burst) = call.burst.filter(|burst| *burst > 1)
        && (burst - 1) as u128 * call.period_ms as u128
            > MAX_RATE_PERIOD_MS as u128 * call.limit as u128
    {
        return Err((
            "rate_burst_too_long",
            format!(
                "rate limit burst of {burst} saves up more than 24 hours of a limit of {} per {}ms",
                call.limit, call.period_ms
            ),
            vec![
                ("burst", burst.into()),
                ("limit", call.limit.into()),
                ("periodMs", call.period_ms.into()),
            ],
        ));
    }
    if !call.allow_reserved_key && call.key.starts_with(RESERVED_KEY_PREFIX) {
        return Err((
            "rate_key_reserved",
            format!(
                "rate limit key {} starts with the reserved prefix \"{RESERVED_KEY_PREFIX}\": that namespace is reserved for Workflow SDK libraries. Set {{ allowReservedKey: true }} only if your caller is one.",
                json_string(utf16_prefix(&call.key, 64))
            ),
            vec![
                ("key", call.key.clone().into()),
                ("prefix", RESERVED_KEY_PREFIX.into()),
            ],
        ));
    }
    Ok(())
}

/// Checks a lock call as the SDK and the World do.
fn check_lock_call(call: &LockCreatedData) -> Result<(), CallRejection> {
    if call.key.is_empty() {
        return Err((
            "lock_key_empty",
            "lock key must be a non-empty string".into(),
            Vec::new(),
        ));
    }
    if call.key.len() > MAX_KEY_BYTES {
        return Err((
            "lock_key_too_long",
            format!(
                "lock key is {} bytes, over the limit of {MAX_KEY_BYTES}",
                call.key.len()
            ),
            vec![
                ("bytes", call.key.len().into()),
                ("max", MAX_KEY_BYTES.into()),
            ],
        ));
    }
    if !call.allow_reserved_key && call.key.starts_with(RESERVED_KEY_PREFIX) {
        return Err((
            "lock_key_reserved",
            format!(
                "lock key {} starts with the reserved prefix \"{RESERVED_KEY_PREFIX}\": that namespace is reserved for Workflow SDK libraries. Set {{ allowReservedKey: true }} only if your caller is one.",
                json_string(utf16_prefix(&call.key, 64))
            ),
            vec![
                ("key", call.key.clone().into()),
                ("prefix", RESERVED_KEY_PREFIX.into()),
            ],
        ));
    }
    if !(1..=MAX_SAFE_INTEGER).contains(&call.concurrency) {
        return Err((
            "lock_concurrency_invalid",
            format!(
                "lock concurrency must be a whole number of at least 1, got {}",
                call.concurrency
            ),
            vec![("concurrency", call.concurrency.into())],
        ));
    }
    if !(MIN_LOCK_LEASE_MS..=MAX_LOCK_LEASE_MS).contains(&call.lease_ttl_ms) {
        return Err((
            "lock_lease_invalid",
            format!(
                "lock lease must be from 1 minute to 1 day, got {} ms",
                call.lease_ttl_ms
            ),
            vec![("leaseTtlMs", call.lease_ttl_ms.into())],
        ));
    }
    Ok(())
}

/// When to send a waiting lock call's backstop timer for the retry time the
/// World answered: on the call's own grid, anchored at its `lock_created`'s
/// logged retry time, so every delivery that asks within one step arms the
/// same point, as the SDK's `lockTimerAtMs` does.
pub(super) fn lock_timer_at(
    anchor: Option<Timestamp>,
    retry_at: Timestamp,
    now: Timestamp,
) -> Timestamp {
    let earliest = now.0 + LOCK_TIMER_MARGIN;
    let remaining = retry_at.0 - now.0;
    let Some(anchor) = anchor else {
        return retry_at;
    };
    if remaining < LOCK_TIMER_GRID {
        return retry_at;
    }
    let level = ((remaining as f64 / LOCK_TIMER_GRID as f64).log2().floor() as u32)
        .min(LOCK_TIMER_MAX_GRID_LEVEL);
    for level in (0..=level).rev() {
        let step = LOCK_TIMER_GRID << level;
        let at = anchor.0 + (retry_at.0 - anchor.0).div_euclid(step) * step;
        if at > earliest {
            return Timestamp(at);
        }
    }
    retry_at
}

/// Reports a World refusal of a lock write that every replay meets again.
pub(super) fn lock_refusal(error: &WorldError) -> bool {
    LOCK_REFUSALS.contains(&error.sentinel.as_str())
}

/// Reports a too-early refusal.
pub(super) fn too_early(error: &WorldError) -> bool {
    error.code == WorldErrorCode::TooEarly
}

/// The SDK's `FatalError` with `message`, caused by the World's `error`.
pub(super) fn fatal(message: String, error: &WorldError) -> ErrorRecord {
    ErrorRecord::typed("FatalError", message).with_cause(super::world_error(error))
}

/// Whether a World's message names spec `version`, as the SDK's
/// `/spec[ -]?(version )?N/i` matches it.
fn mentions_spec(message: &str, version: u32) -> bool {
    let lower = message.to_lowercase();
    let version = version.to_string();
    lower.match_indices("spec").any(|(at, _)| {
        let mut rest = &lower[at + 4..];
        if let Some(stripped) = rest.strip_prefix([' ', '-']) {
            rest = stripped;
        }
        rest.strip_prefix("version ")
            .unwrap_or(rest)
            .starts_with(&version)
            || rest.starts_with(&version)
    })
}

fn rate_spec_message(spec_version: u32) -> String {
    format!(
        "experimental_rateLimit() needs a run at spec version {SPEC_VERSION_RATE_LIMITS} or later, and this run is at {}. A World that supports rate limits creates spec {SPEC_VERSION_RATE_LIMITS} runs by default, unless WORKFLOW_SPEC_VERSION selects an earlier version.",
        known_version(spec_version)
    )
}

fn lock_spec_message(spec_version: u32) -> String {
    format!(
        "experimental_lock() needs a run at spec version {SPEC_VERSION_LOCKS} or later, and this run is at {}. A World that keeps locks creates spec {SPEC_VERSION_LOCKS} runs by default, unless WORKFLOW_SPEC_VERSION selects an earlier version.",
        known_version(spec_version)
    )
}

fn known_version(spec_version: u32) -> String {
    if spec_version == 0 {
        "an unknown version".into()
    } else {
        spec_version.to_string()
    }
}

/// The first `units` UTF-16 code units of `value`, as `String.slice` takes
/// them, without splitting a character.
fn utf16_prefix(value: &str, units: usize) -> &str {
    let mut count = 0;
    for (at, character) in value.char_indices() {
        count += character.len_utf16();
        if count > units {
            return &value[..at];
        }
    }
    value
}

/// The run's held-slot timeline as the SDK's `lockLostAtRetry` reads it for
/// a step delivery: the slots held when `step_id` was created, in
/// acquisition order, that are still held, with their key, token and lease.
pub(crate) fn lost_lock_at_retry<'a>(
    events: impl Iterator<Item = &'a Event>,
    step_id: &str,
    now: Timestamp,
) -> Option<LostLock> {
    let mut held: Vec<(String, LostLock)> = Vec::new();
    let mut keys: Vec<(String, String)> = Vec::new();
    let mut held_at_creation: Option<Vec<String>> = None;
    let mut starts = 0;
    for event in events {
        match &event.kind {
            EventKind::LockCreated(data) => {
                keys.push((event.correlation_id.clone(), data.key.clone()))
            }
            EventKind::LockAcquired(data) => {
                if let (Some(token), Some(lease)) = (data.fencing_token, data.lease_expires_at) {
                    let key = data.key.clone().unwrap_or_else(|| {
                        keys.iter()
                            .rev()
                            .find(|(id, _)| *id == event.correlation_id)
                            .map(|(_, key)| key.clone())
                            .unwrap_or_default()
                    });
                    held.retain(|(id, _)| *id != event.correlation_id);
                    held.push((
                        event.correlation_id.clone(),
                        LostLock {
                            key,
                            fencing_token: token,
                            lease_expires_at: lease,
                        },
                    ));
                }
            }
            EventKind::LockReleased(_) => held.retain(|(id, _)| *id != event.correlation_id),
            _ => {}
        }
        if event.correlation_id != step_id {
            continue;
        }
        let creation = match &event.kind {
            EventKind::StepCreated(_) => true,
            EventKind::StepStarted(data) => data.creates_step(),
            _ => false,
        };
        if held_at_creation.is_none() && creation {
            held_at_creation = Some(held.iter().map(|(id, _)| id.clone()).collect());
        }
        if matches!(event.kind, EventKind::StepStarted(_)) {
            starts += 1;
        }
    }
    let held_at_creation = held_at_creation.filter(|_| starts > 0)?;
    let still: HashSet<&String> = held_at_creation.iter().collect();
    held.into_iter()
        .filter(|(id, _)| still.contains(id))
        .map(|(_, slot)| slot)
        .find(|slot| slot.lease_expires_at.0 <= now.0)
}

/// A held slot whose lease passed.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LostLock {
    pub(crate) key: String,
    pub(crate) fencing_token: u64,
    pub(crate) lease_expires_at: Timestamp,
}

impl LostLock {
    /// The SDK's `LockLostError` for the slot, as a step's error.
    pub(crate) fn error(&self) -> ErrorRecord {
        ErrorRecord::lock_lost(&self.key, self.fencing_token, self.lease_expires_at)
    }

    /// What the SDK logs of the step it fails for the slot.
    pub(crate) fn record(
        &self,
        run_id: &str,
        step_id: &str,
        step_name: &str,
        attempt: u32,
    ) -> LogRecord {
        lost_lock_record(
            run_id,
            step_id,
            step_name,
            attempt,
            self.fencing_token,
            self.lease_expires_at,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_timers_sit_on_the_calls_grid() {
        let minute = LOCK_TIMER_GRID;
        // Too close for a grid point.
        assert_eq!(
            lock_timer_at(Some(Timestamp(0)), Timestamp(30_000), Timestamp(0)),
            Timestamp(30_000)
        );
        // No anchor: the retry time itself.
        assert_eq!(
            lock_timer_at(None, Timestamp(10 * minute), Timestamp(0)),
            Timestamp(10 * minute)
        );
        // Ten minutes out: the 8-minute grid point after the anchor.
        assert_eq!(
            lock_timer_at(
                Some(Timestamp(1_000)),
                Timestamp(10 * minute + 5_000),
                Timestamp(0)
            ),
            Timestamp(8 * minute + 1_000)
        );
    }

    #[test]
    fn spec_mentions_match_the_sdks_pattern() {
        assert!(mentions_spec("needs Spec 11", 11));
        assert!(mentions_spec("spec-11 only", 11));
        assert!(mentions_spec("SPEC VERSION 11", 11));
        assert!(mentions_spec("specversion 11", 11));
        assert!(!mentions_spec("spec  11", 11));
        assert!(!mentions_spec("spec 10", 11));
    }

    #[test]
    fn calls_are_checked_as_the_world_checks_them() {
        let lock = LockCreatedData {
            key: "$k".into(),
            concurrency: 1,
            lease_ttl_ms: MIN_LOCK_LEASE_MS,
            ..Default::default()
        };
        assert!(
            check_lock_call(&lock)
                .unwrap_err()
                .1
                .starts_with("lock key \"$k\" starts with")
        );
        let lock = LockCreatedData {
            key: "k".into(),
            lease_ttl_ms: 1,
            ..lock
        };
        assert_eq!(
            check_lock_call(&lock).unwrap_err().1,
            "lock lease must be from 1 minute to 1 day, got 1 ms"
        );
        let rate = RateCreatedData {
            key: "k".into(),
            limit: 1,
            period_ms: 1000,
            burst: Some(0),
            ..Default::default()
        };
        assert_eq!(
            check_rate_call(&rate).unwrap_err().1,
            "burst must be a whole number of at least 1, got 0"
        );
    }
}
