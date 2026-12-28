//! The records one decision sees: what the World answered, with the
//! decision's own writes over them.
//!
//! A [`Tx`] reads a record from its [`Overlay`] when the decision wrote it,
//! and otherwise from the records the World answered. A record the World
//! has not answered yet stops the decision with [`Fail::Need`]; the machine
//! asks for it and decides again from the start, so a decision reads each
//! record once. A decision that knows several records it needs asks for
//! them together ([`Tx::need`]).
//!
//! The overlay journals its changes, so a decision goes back to an earlier
//! point ([`Tx::mark`], [`Tx::rollback`]) by undoing the changes made since,
//! without copying what it wrote before.

use crate::ordered::{Map, sort_by_number};
use crate::protocol::entities::{Hook, Run, Step, Wait};
use crate::protocol::event::{Event, EventType};
use crate::protocol::ids::{EventId, HookId, RunId, StepId};
use crate::protocol::rules::{
    HookDisposal, HookResume, LockCallRecord, LockKeyState, LockTickRecord, RateKeyState,
    RulesLimits, RulesRead, RulesRecord, RulesWrite, RunRecord, StartHookRejection, TokenOwner,
};
use crate::protocol::time::Timestamp;
use crate::protocol::world::WorldError;

/// Why a decision stopped.
pub(crate) enum Fail {
    /// It needs records the World has not answered.
    Need(Vec<RulesRead>),
    /// The call is refused: nothing it wrote commits.
    Refuse(WorldError),
    /// The call is refused after recording the refusal: what it wrote
    /// commits.
    Recorded(WorldError),
}

impl From<WorldError> for Fail {
    fn from(error: WorldError) -> Self {
        Fail::Refuse(error)
    }
}

/// A decision step's outcome.
pub(crate) type Result<T> = std::result::Result<T, Fail>;

/// A record a decision wrote, in the order it first wrote it.
#[derive(Clone, Debug, PartialEq)]
enum Dirty {
    Run(String),
    Step(String, String),
    Wait(String, String),
    RunWaits(String),
    Hook(String),
    Token(String),
    Disposal(String),
    Resume(String, String),
    Rejection(String),
    LockKey(String, String),
    LockCall(String, String),
    RateKey(String),
}

/// How to undo one change to an [`Overlay`]: the key changed and the value
/// it held before.
#[derive(Debug)]
enum Undo {
    Run(String, Option<RunRecord>),
    RunEventCount(String, u64),
    Count(String, Option<u64>),
    Step((String, String), Option<Step>),
    Wait((String, String), Option<Wait>),
    ClearWaits {
        run_id: String,
        waits: Map<(String, String), Wait>,
        order: Vec<Dirty>,
        cleared: bool,
    },
    Hook(String, Option<Option<Hook>>),
    Token(String, Option<Option<TokenOwner>>),
    Disposal(String, Option<HookDisposal>),
    Resume((String, String), Option<HookResume>),
    Rejection(String, Option<StartHookRejection>),
    LockKey((String, String), Option<LockKeyState>),
    LockCall((String, String), Option<LockCallRecord>),
    RateKey(String, Option<RateKeyState>),
}

/// A point of a decision to go back to with [`Tx::rollback`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct Mark {
    journal: usize,
    events: usize,
    purges: usize,
    order: usize,
}

/// What a decision wrote so far. Each record it wrote is in `order` once,
/// from its first write, and in its map with its last value.
#[derive(Debug, Default)]
pub(crate) struct Overlay {
    runs: Map<String, RunRecord>,
    /// The event count of each run the decision appended to.
    counts: Map<String, u64>,
    steps: Map<(String, String), Step>,
    waits: Map<(String, String), Wait>,
    /// Runs whose waits were all deleted.
    cleared_waits: Map<String, ()>,
    hooks: Map<String, Option<Hook>>,
    tokens: Map<String, Option<TokenOwner>>,
    disposals: Map<String, HookDisposal>,
    resumes: Map<(String, String), HookResume>,
    rejections: Map<String, StartHookRejection>,
    lock_keys: Map<(String, String), LockKeyState>,
    lock_calls: Map<(String, String), LockCallRecord>,
    rate_keys: Map<String, RateKeyState>,
    events: Vec<Event>,
    purges: Vec<RulesWrite>,
    order: Vec<Dirty>,
    /// The changes made, to undo back to a [`Mark`].
    journal: Vec<Undo>,
}

impl Overlay {
    /// The events to append and the writes to apply after them: each
    /// record written once, with its last value, in the order it was first
    /// written, then the purges.
    pub(crate) fn into_commit(mut self) -> (Vec<Event>, Vec<RulesWrite>) {
        let mut writes = Vec::with_capacity(self.order.len() + self.purges.len());
        for dirty in std::mem::take(&mut self.order) {
            let write = match dirty {
                Dirty::Run(run_id) => RulesWrite::PutRun {
                    record: Box::new(written(self.runs.remove(&run_id))),
                },
                Dirty::Step(run_id, step_id) => RulesWrite::PutStep {
                    step: Box::new(written(self.steps.remove(&(run_id, step_id)))),
                },
                Dirty::Wait(run_id, correlation_id) => {
                    match self.waits.remove(&(run_id, correlation_id.clone())) {
                        Some(wait) => RulesWrite::PutWait {
                            correlation_id,
                            wait,
                        },
                        None => continue,
                    }
                }
                Dirty::RunWaits(run_id) => RulesWrite::DeleteRunWaits {
                    run_id: RunId(run_id),
                },
                Dirty::Hook(hook_id) => match written(self.hooks.remove(&hook_id)) {
                    Some(hook) => RulesWrite::PutHook {
                        hook: Box::new(hook),
                    },
                    None => RulesWrite::DeleteHook {
                        hook_id: HookId(hook_id),
                    },
                },
                Dirty::Token(token) => match written(self.tokens.remove(&token)) {
                    Some(owner) => RulesWrite::PutToken { token, owner },
                    None => RulesWrite::DeleteToken { token },
                },
                Dirty::Disposal(hook_id) => RulesWrite::PutDisposal {
                    disposal: written(self.disposals.remove(&hook_id)),
                    hook_id: HookId(hook_id),
                },
                Dirty::Resume(run_id, resume_id) => RulesWrite::PutResume {
                    resume: written(self.resumes.remove(&(run_id.clone(), resume_id.clone()))),
                    run_id: RunId(run_id),
                    resume_id,
                },
                Dirty::Rejection(run_id) => RulesWrite::PutStartHookRejection {
                    rejection: written(self.rejections.remove(&run_id)),
                    run_id: RunId(run_id),
                },
                Dirty::LockKey(key, tag) => RulesWrite::PutLockKey {
                    state: written(self.lock_keys.remove(&(key.clone(), tag.clone()))),
                    key,
                    tag,
                },
                Dirty::LockCall(run_id, correlation_id) => RulesWrite::PutLockCall {
                    call: written(self.lock_calls.remove(&(run_id, correlation_id))),
                },
                Dirty::RateKey(key) => RulesWrite::PutRateKey {
                    state: written(self.rate_keys.remove(&key)),
                    key,
                },
            };
            writes.push(write);
        }
        writes.extend(self.purges);
        (self.events, writes)
    }

    /// Records a change: its record joins `order` when the decision had not
    /// written it, and `undo` joins the journal.
    fn changed(&mut self, dirty: Dirty, first: bool, undo: Undo) {
        if first {
            self.order.push(dirty);
        }
        self.journal.push(undo);
    }

    /// Sets a run's record.
    fn put_run(&mut self, run_id: String, record: RunRecord) {
        let old = self.runs.insert(run_id.clone(), record);
        self.changed(
            Dirty::Run(run_id.clone()),
            old.is_none(),
            Undo::Run(run_id, old),
        );
    }

    fn mark(&self) -> Mark {
        Mark {
            journal: self.journal.len(),
            events: self.events.len(),
            purges: self.purges.len(),
            order: self.order.len(),
        }
    }

    /// Undoes the changes made since `mark`, the last first.
    fn rollback(&mut self, mark: Mark) {
        while self.journal.len() > mark.journal {
            match self.journal.pop().expect("the journal holds the change") {
                Undo::Run(key, old) => restore(&mut self.runs, key, old),
                Undo::RunEventCount(key, count) => {
                    if let Some(record) = self.runs.get_mut(&key) {
                        record.event_count = count;
                    }
                }
                Undo::Count(key, old) => restore(&mut self.counts, key, old),
                Undo::Step(key, old) => restore(&mut self.steps, key, old),
                Undo::Wait(key, old) => restore(&mut self.waits, key, old),
                Undo::ClearWaits {
                    run_id,
                    waits,
                    order,
                    cleared,
                } => {
                    self.waits.extend(waits);
                    self.order = order;
                    if !cleared {
                        self.cleared_waits.remove(&run_id);
                    }
                }
                Undo::Hook(key, old) => restore(&mut self.hooks, key, old),
                Undo::Token(key, old) => restore(&mut self.tokens, key, old),
                Undo::Disposal(key, old) => restore(&mut self.disposals, key, old),
                Undo::Resume(key, old) => restore(&mut self.resumes, key, old),
                Undo::Rejection(key, old) => restore(&mut self.rejections, key, old),
                Undo::LockKey(key, old) => restore(&mut self.lock_keys, key, old),
                Undo::LockCall(key, old) => restore(&mut self.lock_calls, key, old),
                Undo::RateKey(key, old) => restore(&mut self.rate_keys, key, old),
            }
        }
        self.events.truncate(mark.events);
        self.purges.truncate(mark.purges);
        self.order.truncate(mark.order);
    }
}

/// One decision's view of the World's records.
pub(crate) struct Tx<'a> {
    cache: &'a Map<RulesRead, RulesRecord>,
    overlay: Overlay,
    /// The World's clock.
    pub(crate) now: Timestamp,
    /// What the World is configured with.
    pub(crate) limits: &'a RulesLimits,
    /// The World's tag, empty for none.
    pub(crate) tag: &'a str,
}

impl<'a> Tx<'a> {
    pub(crate) fn new(
        cache: &'a Map<RulesRead, RulesRecord>,
        overlay: Overlay,
        now: Timestamp,
        limits: &'a RulesLimits,
        tag: &'a str,
    ) -> Self {
        Tx {
            cache,
            overlay,
            now,
            limits,
            tag,
        }
    }

    /// The decision's writes.
    pub(crate) fn into_overlay(self) -> Overlay {
        self.overlay
    }

    fn read(&self, read: RulesRead) -> Result<&'a RulesRecord> {
        match self.cache.get(&read) {
            Some(record) => Ok(record),
            None => Err(Fail::Need(vec![read])),
        }
    }

    /// Asks for every record of `reads` the World has not answered yet, in
    /// one round.
    pub(crate) fn need(&self, reads: impl IntoIterator<Item = RulesRead>) -> Result<()> {
        let mut missing: Vec<RulesRead> = Vec::new();
        for read in reads {
            if !self.cache.contains_key(&read) && !missing.contains(&read) {
                missing.push(read);
            }
        }
        if missing.is_empty() {
            Ok(())
        } else {
            Err(Fail::Need(missing))
        }
    }

    /// How many records the decision has written so far.
    pub(crate) fn written(&self) -> usize {
        self.overlay.order.len()
    }

    /// The decision's point now, to go back to with [`Tx::rollback`].
    pub(crate) fn mark(&self) -> Mark {
        self.overlay.mark()
    }

    /// Drops the writes made since `mark`.
    pub(crate) fn rollback(&mut self, mark: Mark) {
        self.overlay.rollback(mark);
    }

    // ---------------------------------------------------------------- runs

    /// A run the World serves.
    pub(crate) fn get_run(&self, run_id: &str) -> Result<Option<RunRecord>> {
        Ok(self.run(run_id)?.cloned())
    }

    /// A run the World serves, borrowed.
    pub(crate) fn run(&self, run_id: &str) -> Result<Option<&RunRecord>> {
        if let Some(record) = self.overlay.runs.get(run_id) {
            return Ok(Some(record));
        }
        Ok(
            match self.read(RulesRead::Run {
                run_id: RunId(run_id.into()),
            })? {
                RulesRecord::Run { record } => Some(record),
                _ => None,
            },
        )
    }

    /// A run under any tag.
    pub(crate) fn get_run_any_tag(&self, run_id: &str) -> Result<Option<RunRecord>> {
        if let Some(record) = self.overlay.runs.get(run_id) {
            return Ok(Some(record.clone()));
        }
        Ok(run_record(self.read(RulesRead::RunAnyTag {
            run_id: RunId(run_id.into()),
        })?))
    }

    /// A run a hook copies its resume context from: the one the decision
    /// already holds, or else read under any tag.
    pub(crate) fn run_for_context(&self, run_id: &str) -> Result<Option<Run>> {
        let id = RunId(run_id.into());
        if let Some(record) = self.overlay.runs.get(run_id) {
            return Ok(Some(record.run.clone()));
        }
        if let Some(RulesRecord::Run { record }) = self.cache.get(&RulesRead::Run { run_id: id }) {
            return Ok(Some(record.run.clone()));
        }
        Ok(self.get_run_any_tag(run_id)?.map(|record| record.run))
    }

    /// The record of a run the decision read or wrote, under the World's
    /// tag or any.
    fn held_run(&self, run_id: &str) -> Result<Option<RunRecord>> {
        if let Some(record) = self.overlay.runs.get(run_id) {
            return Ok(Some(record.clone()));
        }
        let id = RunId(run_id.into());
        for read in [
            RulesRead::Run { run_id: id.clone() },
            RulesRead::RunAnyTag { run_id: id },
        ] {
            if let Some(RulesRecord::Run { record }) = self.cache.get(&read) {
                return Ok(Some((**record).clone()));
            }
        }
        self.get_run(run_id)
    }

    /// Creates a run, before its first event.
    pub(crate) fn insert_run(&mut self, run: Run) {
        let run_id = run.run_id.0.clone();
        let event_count = self.overlay.counts.get(&run_id).copied().unwrap_or(0);
        self.overlay.put_run(
            run_id,
            RunRecord {
                run,
                event_count,
                seq_in_band: 1,
                data_purged: false,
            },
        );
    }

    /// Replaces a run the decision read.
    pub(crate) fn update_run(&mut self, run: Run) -> Result<()> {
        let run_id = run.run_id.0.clone();
        let Some(mut record) = self.held_run(&run_id)? else {
            return Ok(());
        };
        record.run = run;
        if let Some(count) = self.overlay.counts.get(&run_id) {
            record.event_count = *count;
        }
        self.overlay.put_run(run_id, record);
        Ok(())
    }

    /// Counts an in-band write's slot.
    pub(crate) fn advance_in_band(&mut self, run_id: &str) -> Result<()> {
        let Some(mut record) = self.held_run(run_id)? else {
            return Ok(());
        };
        record.seq_in_band += 1;
        if let Some(count) = self.overlay.counts.get(run_id) {
            record.event_count = *count;
        }
        self.overlay.put_run(run_id.into(), record);
        Ok(())
    }

    // -------------------------------------------------------------- events

    /// The highest slot of a run's log.
    pub(crate) fn top_seq(&self, run_id: &str) -> Result<u64> {
        if let Some(count) = self.overlay.counts.get(run_id) {
            return Ok(*count);
        }
        if let Some(record) = self.overlay.runs.get(run_id) {
            return Ok(record.event_count);
        }
        let id = RunId(run_id.into());
        for read in [
            RulesRead::Run { run_id: id.clone() },
            RulesRead::RunAnyTag { run_id: id.clone() },
        ] {
            if let Some(RulesRecord::Run { record }) = self.cache.get(&read) {
                return Ok(record.event_count);
            }
        }
        Ok(match self.read(RulesRead::LastSlot { run_id: id })? {
            RulesRecord::Slot { slot } => *slot,
            _ => 0,
        })
    }

    /// Appends an event at the next slot of its run's log and returns it
    /// with its ID.
    pub(crate) fn append(&mut self, mut event: Event) -> Result<Event> {
        let run_id = event.run_id.0.clone();
        let slot = self.top_seq(&run_id)? + 1;
        event.event_id = EventId::for_slot(slot);
        if let Some(record) = self.overlay.runs.get_mut(&run_id) {
            let before = std::mem::replace(&mut record.event_count, slot);
            self.overlay
                .journal
                .push(Undo::RunEventCount(run_id.clone(), before));
        }
        let old = self.overlay.counts.insert(run_id.clone(), slot);
        self.overlay.journal.push(Undo::Count(run_id, old));
        self.overlay.events.push(event.clone());
        Ok(event)
    }

    /// The event at a slot.
    pub(crate) fn get_event_at(&self, run_id: &str, slot: u64) -> Result<Option<Event>> {
        if let Some(event) = self
            .overlay
            .events
            .iter()
            .find(|event| event.run_id.0 == run_id && event.event_id.slot() == Some(slot))
        {
            return Ok(Some(event.clone()));
        }
        Ok(event_record(self.read(RulesRead::EventAt {
            run_id: RunId(run_id.into()),
            slot,
        })?))
    }

    /// An event of a type a correlation ID has.
    pub(crate) fn find_event(
        &self,
        run_id: &str,
        correlation_id: &str,
        event_type: EventType,
    ) -> Result<Option<Event>> {
        let written = self.overlay.events.iter().find(|event| {
            event.run_id.0 == run_id
                && event.correlation_id == correlation_id
                && event.kind.event_type() == event_type
        });
        if let Some(event) = written {
            return Ok(Some(event.clone()));
        }
        Ok(event_record(self.read(RulesRead::FindEvent {
            run_id: RunId(run_id.into()),
            correlation_id: correlation_id.into(),
            event_type,
        })?))
    }

    /// Whether a correlation ID has an event in a run's log after `slot`.
    pub(crate) fn has_correlation_event_after(
        &self,
        run_id: &str,
        correlation_id: &str,
        slot: u64,
    ) -> Result<bool> {
        let written = self.overlay.events.iter().any(|event| {
            event.run_id.0 == run_id
                && event.correlation_id == correlation_id
                && event.event_id.slot().is_some_and(|at| at > slot)
        });
        if written {
            return Ok(true);
        }
        Ok(matches!(
            self.read(RulesRead::CorrelationAfter {
                run_id: RunId(run_id.into()),
                correlation_id: correlation_id.into(),
                after: slot,
            })?,
            RulesRecord::Slot { .. }
        ))
    }

    /// The events strictly between two slots, in order.
    pub(crate) fn events_between(
        &self,
        run_id: &str,
        after: u64,
        before: u64,
    ) -> Result<Vec<Event>> {
        let mut events = match self.read(RulesRead::Events {
            run_id: RunId(run_id.into()),
            after,
            before,
        })? {
            RulesRecord::Events { events } => events.clone(),
            _ => Vec::new(),
        };
        let in_range = |event: &&Event| {
            event.run_id.0 == run_id
                && event
                    .event_id
                    .slot()
                    .is_some_and(|slot| slot > after && slot < before)
        };
        for event in self.overlay.events.iter().filter(in_range) {
            if !events.iter().any(|known| known.event_id == event.event_id) {
                events.push(event.clone());
            }
        }
        sort_by_number(&mut events, |event| event.event_id.slot().unwrap_or(0));
        Ok(events)
    }

    // --------------------------------------------------------------- steps

    pub(crate) fn get_step(&self, run_id: &str, step_id: &str) -> Result<Option<Step>> {
        if let Some(step) = self.overlay.steps.get(&(run_id.into(), step_id.into())) {
            return Ok(Some(step.clone()));
        }
        Ok(
            match self.read(RulesRead::Step {
                run_id: RunId(run_id.into()),
                step_id: StepId(step_id.into()),
            })? {
                RulesRecord::Step { step } => Some((**step).clone()),
                _ => None,
            },
        )
    }

    /// Creates or replaces a step.
    pub(crate) fn put_step(&mut self, step: Step) {
        let key = (step.run_id.0.clone(), step.step_id.0.clone());
        let old = self.overlay.steps.insert(key.clone(), step);
        let dirty = Dirty::Step(key.0.clone(), key.1.clone());
        self.overlay
            .changed(dirty, old.is_none(), Undo::Step(key, old));
    }

    // --------------------------------------------------------------- waits

    pub(crate) fn get_wait(&self, run_id: &str, correlation_id: &str) -> Result<Option<Wait>> {
        if let Some(wait) = self
            .overlay
            .waits
            .get(&(run_id.into(), correlation_id.into()))
        {
            return Ok(Some(wait.clone()));
        }
        if self.overlay.cleared_waits.contains_key(run_id) {
            return Ok(None);
        }
        Ok(
            match self.read(RulesRead::Wait {
                run_id: RunId(run_id.into()),
                correlation_id: correlation_id.into(),
            })? {
                RulesRecord::Wait { wait } => Some(wait.clone()),
                _ => None,
            },
        )
    }

    /// Creates or replaces a wait.
    pub(crate) fn put_wait(&mut self, correlation_id: &str, wait: Wait) {
        let key = (wait.run_id.0.clone(), correlation_id.to_owned());
        let old = self.overlay.waits.insert(key.clone(), wait);
        let dirty = Dirty::Wait(key.0.clone(), key.1.clone());
        self.overlay
            .changed(dirty, old.is_none(), Undo::Wait(key, old));
    }

    /// Deletes every wait of a run.
    pub(crate) fn clear_waits(&mut self, run_id: &str) {
        let overlay = &mut self.overlay;
        let (waits, kept) = std::mem::take(&mut overlay.waits)
            .into_iter()
            .partition(|((run, _), _)| run == run_id);
        overlay.waits = kept;
        let order = overlay.order.clone();
        overlay
            .order
            .retain(|dirty| !matches!(dirty, Dirty::Wait(run, _) if run == run_id));
        let first = overlay.cleared_waits.insert(run_id.into(), ()).is_none();
        let undo = Undo::ClearWaits {
            run_id: run_id.into(),
            waits,
            order,
            cleared: !first,
        };
        overlay.changed(Dirty::RunWaits(run_id.into()), first, undo);
    }

    // --------------------------------------------------------------- hooks

    pub(crate) fn get_hook(&self, hook_id: &str) -> Result<Option<Hook>> {
        if let Some(hook) = self.overlay.hooks.get(hook_id) {
            return Ok(hook.clone());
        }
        Ok(
            match self.read(RulesRead::Hook {
                hook_id: HookId(hook_id.into()),
            })? {
                RulesRecord::Hook { hook } => Some((**hook).clone()),
                _ => None,
            },
        )
    }

    /// A run's hooks.
    pub(crate) fn run_hooks(&self, run_id: &str) -> Result<Vec<Hook>> {
        let stored = match self.read(RulesRead::RunHooks {
            run_id: RunId(run_id.into()),
        })? {
            RulesRecord::Hooks { hooks } => hooks.clone(),
            _ => Vec::new(),
        };
        let mut hooks: Vec<Hook> = stored
            .into_iter()
            .filter_map(|hook| match self.overlay.hooks.get(&hook.hook_id.0) {
                Some(written) => written.clone().filter(|hook| hook.run_id.0 == run_id),
                None => Some(hook),
            })
            .collect();
        for hook in self.overlay.hooks.values().flatten() {
            if hook.run_id.0 == run_id && !hooks.iter().any(|known| known.hook_id == hook.hook_id) {
                hooks.push(hook.clone());
            }
        }
        Ok(hooks)
    }

    /// Creates or replaces a hook.
    pub(crate) fn put_hook(&mut self, hook: Hook) {
        let hook_id = hook.hook_id.0.clone();
        self.set_hook(hook_id, Some(hook));
    }

    pub(crate) fn delete_hook(&mut self, hook_id: &str) {
        self.set_hook(hook_id.into(), None);
    }

    fn set_hook(&mut self, hook_id: String, hook: Option<Hook>) {
        let old = self.overlay.hooks.insert(hook_id.clone(), hook);
        let dirty = Dirty::Hook(hook_id.clone());
        self.overlay
            .changed(dirty, old.is_none(), Undo::Hook(hook_id, old));
    }

    pub(crate) fn get_token_owner(&self, token: &str) -> Result<Option<TokenOwner>> {
        if let Some(owner) = self.overlay.tokens.get(token) {
            return Ok(owner.clone());
        }
        Ok(
            match self.read(RulesRead::Token {
                token: token.into(),
            })? {
                RulesRecord::Token { owner } => Some(owner.clone()),
                _ => None,
            },
        )
    }

    pub(crate) fn set_token_owner(&mut self, token: &str, owner: TokenOwner) {
        self.set_token(token, Some(owner));
    }

    fn set_token(&mut self, token: &str, owner: Option<TokenOwner>) {
        let old = self.overlay.tokens.insert(token.into(), owner);
        self.overlay.changed(
            Dirty::Token(token.into()),
            old.is_none(),
            Undo::Token(token.into(), old),
        );
    }

    /// Releases a token only if the hook still holds it.
    pub(crate) fn release_token(&mut self, token: &str, hook_id: &str) -> Result<()> {
        if self
            .get_token_owner(token)?
            .is_some_and(|owner| owner.hook_id.0 == hook_id)
        {
            self.set_token(token, None);
        }
        Ok(())
    }

    pub(crate) fn get_disposal(&self, hook_id: &str) -> Result<Option<HookDisposal>> {
        if let Some(disposal) = self.overlay.disposals.get(hook_id) {
            return Ok(Some(disposal.clone()));
        }
        Ok(
            match self.read(RulesRead::Disposal {
                hook_id: HookId(hook_id.into()),
            })? {
                RulesRecord::Disposal { disposal } => Some(disposal.clone()),
                _ => None,
            },
        )
    }

    /// Records a disposal; false when the hook was disposed already.
    pub(crate) fn insert_disposal(
        &mut self,
        hook_id: &str,
        disposal: HookDisposal,
    ) -> Result<bool> {
        if self.get_disposal(hook_id)?.is_some() {
            return Ok(false);
        }
        let old = self.overlay.disposals.insert(hook_id.into(), disposal);
        let undo = Undo::Disposal(hook_id.into(), old);
        self.overlay
            .changed(Dirty::Disposal(hook_id.into()), true, undo);
        Ok(true)
    }

    pub(crate) fn get_resume(&self, run_id: &str, resume_id: &str) -> Result<Option<HookResume>> {
        if let Some(resume) = self.overlay.resumes.get(&(run_id.into(), resume_id.into())) {
            return Ok(Some(resume.clone()));
        }
        Ok(
            match self.read(RulesRead::Resume {
                run_id: RunId(run_id.into()),
                resume_id: resume_id.into(),
            })? {
                RulesRecord::Resume { resume } => Some(resume.clone()),
                _ => None,
            },
        )
    }

    pub(crate) fn put_resume(&mut self, run_id: &str, resume_id: &str, resume: HookResume) {
        let key = (run_id.to_owned(), resume_id.to_owned());
        let old = self.overlay.resumes.insert(key.clone(), resume);
        let dirty = Dirty::Resume(key.0.clone(), key.1.clone());
        self.overlay
            .changed(dirty, old.is_none(), Undo::Resume(key, old));
    }

    pub(crate) fn get_rejection(&self, run_id: &str) -> Result<Option<StartHookRejection>> {
        if let Some(rejection) = self.overlay.rejections.get(run_id) {
            return Ok(Some(rejection.clone()));
        }
        Ok(
            match self.read(RulesRead::StartHookRejection {
                run_id: RunId(run_id.into()),
            })? {
                RulesRecord::StartHookRejection { rejection } => Some(rejection.clone()),
                _ => None,
            },
        )
    }

    /// Records a refused admission, unless one is recorded.
    pub(crate) fn insert_rejection(
        &mut self,
        run_id: &str,
        rejection: StartHookRejection,
    ) -> Result<()> {
        if self.get_rejection(run_id)?.is_none() {
            let old = self.overlay.rejections.insert(run_id.into(), rejection);
            let undo = Undo::Rejection(run_id.into(), old);
            self.overlay
                .changed(Dirty::Rejection(run_id.into()), true, undo);
        }
        Ok(())
    }

    // ---------------------------------------------------------- rate limits

    /// A rate limit key's next free slot in epoch microseconds, if it has
    /// one.
    pub(crate) fn get_rate_tat(&self, key: &str) -> Result<Option<i64>> {
        if let Some(state) = self.overlay.rate_keys.get(key) {
            return Ok(Some(state.tat_us));
        }
        Ok(match self.read(RulesRead::RateKey { key: key.into() })? {
            RulesRecord::RateKey { state } => Some(state.tat_us),
            _ => None,
        })
    }

    pub(crate) fn set_rate_tat(&mut self, key: &str, tat_us: i64) {
        let old = self
            .overlay
            .rate_keys
            .insert(key.into(), RateKeyState { tat_us });
        self.overlay.changed(
            Dirty::RateKey(key.into()),
            old.is_none(),
            Undo::RateKey(key.into(), old),
        );
    }

    // --------------------------------------------------------------- locks

    /// A lock key's state, empty if no call has used it.
    pub(crate) fn get_lock_state(&self, key: &str, tag: &str) -> Result<LockKeyState> {
        if let Some(state) = self.overlay.lock_keys.get(&(key.into(), tag.into())) {
            return Ok(state.clone());
        }
        Ok(
            match self.read(RulesRead::LockKey {
                key: key.into(),
                tag: tag.into(),
            })? {
                RulesRecord::LockKey { state } => state.clone(),
                _ => LockKeyState::default(),
            },
        )
    }

    pub(crate) fn set_lock_state(&mut self, key: &str, tag: &str, state: LockKeyState) {
        let old = self
            .overlay
            .lock_keys
            .insert((key.into(), tag.into()), state);
        let undo = Undo::LockKey((key.into(), tag.into()), old);
        let first = matches!(&undo, Undo::LockKey(_, None));
        self.overlay
            .changed(Dirty::LockKey(key.into(), tag.into()), first, undo);
    }

    pub(crate) fn get_lock_call(
        &self,
        run_id: &str,
        correlation_id: &str,
    ) -> Result<Option<LockCallRecord>> {
        if let Some(call) = self
            .overlay
            .lock_calls
            .get(&(run_id.into(), correlation_id.into()))
        {
            return Ok(Some(call.clone()));
        }
        Ok(
            match self.read(RulesRead::LockCall {
                run_id: RunId(run_id.into()),
                correlation_id: correlation_id.into(),
            })? {
                RulesRecord::LockCall { call } => Some(call.clone()),
                _ => None,
            },
        )
    }

    /// Every lock call a run made, by correlation ID.
    pub(crate) fn list_lock_calls(&self, run_id: &str) -> Result<Vec<LockCallRecord>> {
        let mut calls = match self.read(RulesRead::RunLockCalls {
            run_id: RunId(run_id.into()),
        })? {
            RulesRecord::LockCalls { calls } => calls.clone(),
            _ => Vec::new(),
        };
        for ((run, correlation_id), written) in self.overlay.lock_calls.iter() {
            if run != run_id {
                continue;
            }
            match calls
                .iter_mut()
                .find(|call| &call.correlation_id == correlation_id)
            {
                Some(call) => *call = written.clone(),
                None => calls.push(written.clone()),
            }
        }
        let calls: Map<String, LockCallRecord> = calls
            .into_iter()
            .map(|call| (call.correlation_id.clone(), call))
            .collect();
        Ok(calls.into_iter().map(|(_, call)| call).collect())
    }

    pub(crate) fn put_lock_call(&mut self, call: LockCallRecord) {
        let key = (call.run_id.0.clone(), call.correlation_id.clone());
        let old = self.overlay.lock_calls.insert(key.clone(), call);
        let dirty = Dirty::LockCall(key.0.clone(), key.1.clone());
        self.overlay
            .changed(dirty, old.is_none(), Undo::LockCall(key, old));
    }

    /// The lock key a lock tick serves, if the World named the tick.
    pub(crate) fn get_lock_tick(&self, id: &str) -> Result<Option<LockTickRecord>> {
        Ok(match self.read(RulesRead::LockTick { id: id.into() })? {
            RulesRecord::LockTick { tick } => Some(tick.clone()),
            _ => None,
        })
    }

    // ---------------------------------------------------------- retention

    /// Deletes a late step's payloads once the events and writes before
    /// commit.
    pub(crate) fn purge(&mut self, purge: RulesWrite) {
        self.overlay.purges.push(purge);
    }

    /// Deletes a run's payloads once the events and writes before commit,
    /// and marks its data purged on its record.
    pub(crate) fn purge_run(&mut self, run_id: &str, purged_before: bool) -> Result<()> {
        if let Some(mut record) = self.held_run(run_id)?
            && !record.data_purged
        {
            record.data_purged = true;
            if let Some(count) = self.overlay.counts.get(run_id) {
                record.event_count = *count;
            }
            self.overlay.put_run(run_id.into(), record);
        }
        self.overlay.purges.push(RulesWrite::PurgeRun {
            run_id: RunId(run_id.into()),
            purged_before,
        });
        Ok(())
    }

    /// Deletes a run and every record of it, once the events and writes
    /// before commit.
    pub(crate) fn delete_run(&mut self, run_id: &str) {
        self.overlay.purges.push(RulesWrite::DeleteRun {
            run_id: RunId(run_id.into()),
        });
    }
}

fn run_record(record: &RulesRecord) -> Option<RunRecord> {
    match record {
        RulesRecord::Run { record } => Some((**record).clone()),
        _ => None,
    }
}

fn event_record(record: &RulesRecord) -> Option<Event> {
    match record {
        RulesRecord::Event { event } => Some((**event).clone()),
        _ => None,
    }
}

/// A value an overlay holds for a record it wrote.
fn written<T>(value: Option<T>) -> T {
    value.expect("the overlay holds each record it wrote")
}

/// Puts back the value a key held before a change: removes the key when it
/// held none.
fn restore<K: Ord, V>(map: &mut Map<K, V>, key: K, old: Option<V>) {
    match old {
        Some(value) => {
            map.insert(key, value);
        }
        None => {
            map.remove(&key);
        }
    }
}
