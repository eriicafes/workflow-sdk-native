//! Activating the workflow: the replay of the run from its log, and the jobs
//! that come after it within the delivery.
//!
//! The SDK holds one workflow per delivery, parked between activations. The
//! delivery's first activation starts it with [`Job::StartWorkflow`] and
//! every job the log holds, which replays the run from its start. After
//! that, each activation holds only the jobs the log gained since the last
//! one, and the workflow takes them where it stopped, as the Workflow SDK's
//! retained VM session does.
//!
//! The workflow the SDK holds is a function of the jobs it took, in the
//! order it took them, and of the replies to its commands. Before an
//! activation carries on with it, the core checks that a replay from the
//! start would have given it the same: that the jobs it took are the start
//! of the log's jobs, and that no event the log gained since would have
//! answered one of its commands otherwise. When either fails, or the log was
//! read again after an incomplete report, the activation starts the workflow
//! over with [`Job::StartWorkflow`].

use std::collections::{HashMap, HashSet, VecDeque};

use super::{OrchestratorDelivery, Pass, State, attributes, event_correlation_ulid, locks};
use crate::delivery::{Action, retry};
use crate::envelope;
use crate::protocol::event::{Event, EventKind, LockAcquiredData, WaitCompletedData};
use crate::protocol::ids::{HookId, StepId, WaitId};
use crate::protocol::payload::{EncodedValue, Payload};
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{Activation, Job, WorkflowYield};
use crate::seed::{RunSeed, run_created_at};

impl OrchestratorDelivery {
    /// Activates the workflow with what the log holds for it: the jobs it
    /// has not taken, when the workflow the SDK holds is in step with the
    /// log, and otherwise a replay from the start.
    pub(super) fn replay(&mut self, now: Timestamp) -> Action {
        if self
            .event_limit()
            .is_some_and(|limit| self.workflow_events() >= limit as usize)
        {
            return self.fail_max_events();
        }
        self.rename_ahead();
        let jobs = self.job_events();
        let restart = std::mem::take(&mut self.restart);
        match self.pass.take() {
            Some(pass) if !restart && self.in_step(&pass, &jobs) => self.resume(now, pass, &jobs),
            _ => self.start_over(&jobs),
        }
    }

    /// Replays the workflow from its start against the log: a fresh pass,
    /// and an activation that starts with [`Job::StartWorkflow`] and holds
    /// every job of the log.
    fn start_over(&mut self, indexes: &[usize]) -> Action {
        let run = self.run();
        let seed = match RunSeed::new(&run.run_id.0, &run.workflow_name, &run.deployment_id) {
            Ok(seed) => seed,
            Err(error) => return retry(format!("run {}: {error}", run.run_id.0)),
        };
        // The replay clock starts at the time in the run's ID, as the
        // Workflow SDK's does, so every replay reads the same times.
        let started = run_created_at(&run.run_id.0)
            .map(|time| Timestamp(time as i64))
            .unwrap_or(run.created_at);
        let EventKind::RunCreated(created) = &self.log.events[0].kind else {
            unreachable!("the log starts with run_created");
        };
        let input = match envelope::open(&created.input.0, self.keys.as_ref()) {
            Ok(input) => EncodedValue::from(input),
            Err(error) => return retry(format!("run {}'s input: {error}", run.run_id.0)),
        };
        let mut jobs = vec![Job::StartWorkflow {
            at: started,
            input,
            run: self.run_info(),
        }];
        for &index in indexes {
            match self.job(index) {
                Ok(job) => jobs.push(job),
                Err(action) => return action,
            }
        }
        self.pass = Some(Pass {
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
            taken: indexes
                .iter()
                .map(|&index| self.log.events[index].event_id.clone())
                .collect(),
            seen: self
                .log
                .events
                .iter()
                .map(|event| event.event_id.clone())
                .collect(),
        });
        self.unseen_events = false;
        self.state = State::Replaying;
        Action::Activate(Activation { jobs })
    }

    /// Activates the workflow the SDK holds with the jobs it has not taken.
    /// With none, the workflow stays blocked where it is, so the delivery
    /// goes on as if it yielded, without activating it.
    fn resume(&mut self, now: Timestamp, mut pass: Pass, indexes: &[usize]) -> Action {
        let mut jobs = Vec::new();
        for &index in &indexes[pass.taken.len()..] {
            match self.job(index) {
                Ok(job) => jobs.push(job),
                Err(action) => return action,
            }
            pass.taken.push(self.log.events[index].event_id.clone());
        }
        for event in &self.log.events {
            if !pass.seen.contains(&event.event_id) {
                pass.seen.insert(event.event_id.clone());
            }
        }
        self.pass = Some(pass);
        self.unseen_events = false;
        self.state = State::Replaying;
        if jobs.is_empty() {
            return self
                .on_yield(now, WorkflowYield::Blocked)
                .unwrap_or_else(retry);
        }
        Action::Activate(Activation { jobs })
    }

    /// Reports whether the workflow the pass holds is the one a replay from
    /// the start would hold: the jobs it took, by event, are the first of
    /// `indexes`, and every event the log gained since it last took jobs
    /// would have left its commands' replies as they were.
    fn in_step(&self, pass: &Pass, indexes: &[usize]) -> bool {
        if pass.divergence.is_some() || indexes.len() < pass.taken.len() {
            return false;
        }
        let taken = indexes
            .iter()
            .zip(&pass.taken)
            .all(|(&index, id)| self.log.events[index].event_id == *id);
        if !taken {
            return false;
        }
        let tokens: HashMap<&str, &str> = pass
            .hooks
            .iter()
            .map(|hook| (hook.id.0.as_str(), hook.token.as_str()))
            .collect();
        let mut disposed = HashSet::new();
        for (index, event) in self.log.events.iter().enumerate() {
            if !pass.seen.contains(&event.event_id)
                && !self.leaves_replies(pass, &tokens, &disposed, index, event)
            {
                return false;
            }
            if matches!(event.kind, EventKind::HookDisposed(_)) {
                disposed.insert(event.correlation_id.as_str());
            }
        }
        true
    }

    /// Reports whether an event the workflow has not been checked against
    /// leaves the replies to the commands it sent as they were: the checks
    /// a replay from the start makes of the log as the workflow reaches
    /// each declaration, made of the event alone.
    fn leaves_replies(
        &self,
        pass: &Pass,
        tokens: &HashMap<&str, &str>,
        disposed: &HashSet<&str>,
        index: usize,
        event: &Event,
    ) -> bool {
        let Some(ulid) = event_correlation_ulid(event) else {
            return true;
        };
        if !pass.reached.contains(ulid) {
            // The workflow has not reached the call: its command will be
            // matched against the log as it stands then.
            return true;
        }
        let declared = self.log.declarations.get(ulid).copied();
        // A declaration the workflow was answered without, other than one
        // of the delivery's own writes of it.
        if declared == Some(index) && !self.own.contains(&event.event_id) {
            return false;
        }
        let id = event.correlation_id.as_str();
        if let Some(&token) = tokens.get(id) {
            if disposed.contains(id) || declared.is_none_or(|declared| index < declared) {
                return true;
            }
            let recorded = match &event.kind {
                EventKind::HookCreated(data) => Some(&data.token),
                EventKind::HookConflict(data) => Some(&data.token),
                EventKind::HookReceived(data) => Some(&data.token),
                EventKind::HookDisposed(data) => data.as_ref().map(|data| &data.token),
                _ => return false,
            };
            return recorded.is_none_or(|recorded| recorded.is_empty() || recorded == token);
        }
        match &event.kind {
            EventKind::WaitCompleted(Some(WaitCompletedData {
                resume_at: Some(at),
            })) => declared.is_none_or(|declared| {
                !matches!(&self.log.events[declared].kind, EventKind::WaitCreated(created) if created.resume_at != *at)
            }),
            EventKind::LockAcquired(data) => {
                data.fencing_token.is_some() && data.lease_expires_at.is_some()
            }
            EventKind::LockReleased(data) => {
                locks::held_slot(&self.log.events, id)
                    .is_some_and(|(_, held)| held == data.fencing_token)
            }
            _ => true,
        }
    }

    /// Returns the indexes of the log's events that activate the workflow,
    /// in the order it takes them.
    fn job_events(&self) -> Vec<usize> {
        let mut disposed = HashSet::new();
        let mut resumes = HashSet::new();
        consumption_order(&self.log.events)
            .into_iter()
            .filter(|&index| activates(&self.log.events[index], &mut disposed, &mut resumes))
            .collect()
    }

    /// Returns the job of an event [`activates`] picked, opening its
    /// payload.
    fn job(&self, index: usize) -> Result<Job, Action> {
        let event = &self.log.events[index];
        let id = event.correlation_id.as_str();
        // A payload the log left out reads as undefined.
        let open = |payload: Option<&Payload>, what: fn(&str) -> String| match payload {
            Some(payload) => envelope::open(&payload.0, self.keys.as_ref())
                .map(EncodedValue::from)
                .map_err(|error| retry(format!("{}: {error}", what(id)))),
            None => Ok(EncodedValue::from(&b"[-1]"[..])),
        };
        Ok(match &event.kind {
            EventKind::StepCompleted(data) => Job::ResolveStep {
                at: event.created_at,
                step_id: StepId(event.correlation_id.clone()),
                result: Ok(open(data.result.as_ref(), |id| {
                    format!("step {id}'s result")
                })?),
            },
            EventKind::StepFailed(data) => Job::ResolveStep {
                at: event.created_at,
                step_id: StepId(event.correlation_id.clone()),
                result: Err(open(data.error.as_ref(), |id| {
                    format!("step {id}'s result")
                })?),
            },
            EventKind::AttrSet(_) => attributes::attributes_job(event),
            EventKind::WaitCompleted(_) => Job::FireWait {
                at: event.created_at,
                wait_id: WaitId(event.correlation_id.clone()),
            },
            EventKind::RateAcquired(_) => Job::RateAcquired {
                at: event.created_at,
                rate_id: event.correlation_id.clone(),
            },
            EventKind::RateFailed(data) => Job::RateFailed {
                at: event.created_at,
                rate_id: event.correlation_id.clone(),
                acquire_at: data.acquire_at,
            },
            EventKind::LockAcquired(LockAcquiredData {
                fencing_token: Some(fencing_token),
                lease_expires_at: Some(lease_expires_at),
                ..
            }) => Job::LockAcquired {
                at: event.created_at,
                lock_id: event.correlation_id.clone(),
                fencing_token: *fencing_token,
                lease_expires_at: *lease_expires_at,
            },
            EventKind::LockFailed(data) => Job::LockFailed {
                at: event.created_at,
                lock_id: event.correlation_id.clone(),
                reason: data.reason.clone(),
                max_concurrency: data.max_concurrency,
            },
            EventKind::LockReleased(data) => Job::LockReleased {
                at: event.created_at,
                lock_id: event.correlation_id.clone(),
                released: data.released.unwrap_or(true),
                lease_expired: data.lease_expired.unwrap_or(false),
            },
            EventKind::HookReceived(data) => Job::HookReceived {
                at: event.created_at,
                hook_id: HookId(event.correlation_id.clone()),
                payload: open(data.payload.as_ref(), |id| format!("hook {id}'s payload"))?,
            },
            EventKind::HookCreated(_) => Job::HookCreated {
                at: event.created_at,
                hook_id: HookId(event.correlation_id.clone()),
            },
            EventKind::HookConflict(data) => Job::HookConflict {
                at: event.created_at,
                hook_id: HookId(event.correlation_id.clone()),
                conflicting_run_id: data.conflicting_run_id.clone(),
            },
            EventKind::HookDisposed(Some(data)) if data.force_claimed_by.is_some() => {
                Job::HookClaimed {
                    at: event.created_at,
                    hook_id: HookId(event.correlation_id.clone()),
                    claimed_by: data
                        .force_claimed_by
                        .clone()
                        .expect("the disposal names its claimant"),
                }
            }
            _ => unreachable!("only events that activate the workflow have jobs"),
        })
    }
}

/// Reports whether an event activates the workflow, walking the log in the
/// order the workflow takes it. `disposed` holds the hooks whose disposal
/// the walk passed, which take nothing after it, and `resumes` the resumes
/// it passed, each taken once.
fn activates(
    event: &Event,
    disposed: &mut HashSet<String>,
    resumes: &mut HashSet<(String, String)>,
) -> bool {
    match &event.kind {
        EventKind::StepCompleted(_)
        | EventKind::StepFailed(_)
        | EventKind::WaitCompleted(_)
        | EventKind::RateAcquired(_)
        | EventKind::RateFailed(_)
        | EventKind::LockFailed(_)
        | EventKind::LockReleased(_) => true,
        EventKind::AttrSet(_) => attributes::workflow_write(event),
        EventKind::LockAcquired(data) => {
            data.fencing_token.is_some() && data.lease_expires_at.is_some()
        }
        EventKind::HookCreated(_)
        | EventKind::HookReceived(_)
        | EventKind::HookConflict(_)
        | EventKind::HookDisposed(_) => {
            let hook = &event.correlation_id;
            if disposed.contains(hook) {
                return false;
            }
            match &event.kind {
                EventKind::HookReceived(_) => event
                    .resume_id
                    .as_ref()
                    .is_none_or(|resume| resumes.insert((hook.clone(), resume.clone()))),
                EventKind::HookDisposed(data) => {
                    disposed.insert(hook.clone());
                    data.as_ref()
                        .is_some_and(|data| data.force_claimed_by.is_some())
                }
                _ => true,
            }
        }
        _ => false,
    }
}

/// Returns the indexes of the log's events in the order the workflow
/// consumes them, as the Workflow SDK's `consumptionOrder` does: slot
/// order, except that an event without `consumedThrough` whose slot is
/// above the mark of the nearest marked event after it is consumed after
/// that event. The SDK's orchestrator marks the writes it made running
/// ahead, and another writer can commit an event below such a write after
/// the workflow consumed it.
pub(super) fn consumption_order(events: &[Event]) -> Vec<usize> {
    let Some(last_marked) = events
        .iter()
        .rposition(|event| event.consumed_through.is_some())
    else {
        return (0..events.len()).collect();
    };
    let mut slots = Vec::with_capacity(last_marked + 1);
    for event in &events[..=last_marked] {
        match event.event_id.slot() {
            Some(slot) => slots.push(slot),
            // Marks only exist on slot-numbered logs.
            None => return (0..events.len()).collect(),
        }
    }
    let mut deferred = vec![false; last_marked + 1];
    let mut next_mark = None;
    for index in (0..=last_marked).rev() {
        match events[index].consumed_through {
            Some(mark) => next_mark = Some(mark),
            None => deferred[index] = next_mark.is_some_and(|mark| mark < slots[index]),
        }
    }
    let mut ordered = Vec::with_capacity(events.len());
    let mut pending: VecDeque<usize> = VecDeque::new();
    for index in 0..=last_marked {
        match events[index].consumed_through {
            Some(mark) => {
                while let Some(&held) = pending.front() {
                    if slots[held] > mark {
                        break;
                    }
                    ordered.push(held);
                    pending.pop_front();
                }
                ordered.push(index);
            }
            None if deferred[index] => pending.push_back(index),
            None => {
                ordered.extend(pending.drain(..));
                ordered.push(index);
            }
        }
    }
    ordered.extend(pending);
    ordered.extend(last_marked + 1..events.len());
    ordered
}
