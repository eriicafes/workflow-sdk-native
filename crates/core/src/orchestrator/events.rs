//! The events of the run's log as a delivery holds them, with an index of
//! what its passes ask of them.
//!
//! A run that takes its steps in turn makes a pass over the log for each, so
//! a pass that reads the whole log makes the run's cost grow with the square
//! of its length. The index answers a pass from the events it is about: the
//! events of a type or of a correlation ID, the steps without an outcome, and
//! the events that activate the workflow. It holds positions only, and
//! changes with each event that joins or leaves the end of the log, so what
//! an event means stays with the code that asks.

use std::collections::BTreeSet;
use std::ops::Deref;

use super::inline::LogStep;
use super::replay::{Activations, consumption_order};
use super::{attributes, event_correlation_ulid};
use crate::hash::HashMap;
use crate::protocol::event::{Event, EventKind, EventType};

/// The number of event types: `LockFailed` is the last.
const EVENT_TYPES: usize = EventType::LockFailed as usize + 1;

/// The longest log a debug build checks the index of after every change.
#[cfg(debug_assertions)]
const CHECKED: usize = 64;

/// The events of a log in its order, and their index.
#[derive(Default)]
pub(super) struct Events {
    list: Vec<Event>,
    index: Index,
    /// How many of the first events and activations are those the log held
    /// when [`Self::mark`] was last called.
    marked: usize,
    marked_activations: usize,
}

#[derive(Default, Debug, PartialEq)]
struct Index {
    by_type: [Vec<usize>; EVENT_TYPES],
    by_correlation: HashMap<String, Correlated>,
    /// The first declaration of each call, by the ULID of its correlation
    /// ID.
    declarations: HashMap<String, usize>,
    /// The creation of each step without an outcome.
    open_steps: BTreeSet<usize>,
    /// The correlation IDs that hold an outcome.
    ended: usize,
    /// The events that activate the workflow, when it takes the log in slot
    /// order.
    activations: Vec<usize>,
    activates: Activations,
    /// The first event whose mark defers one before it, from which the
    /// workflow takes the log in another order.
    reordered: Option<usize>,
}

/// The events of a correlation ID.
#[derive(Default, Debug, PartialEq)]
struct Correlated {
    events: Vec<usize>,
    /// The event that created its step.
    created: Option<usize>,
    /// Its first outcome, and its first after it was created.
    ended: Option<usize>,
    closed: Option<usize>,
}

impl Deref for Events {
    type Target = [Event];

    fn deref(&self) -> &[Event] {
        &self.list
    }
}

impl<'a> IntoIterator for &'a Events {
    type Item = &'a Event;
    type IntoIter = std::slice::Iter<'a, Event>;

    fn into_iter(self) -> Self::IntoIter {
        self.list.iter()
    }
}

impl Events {
    /// Appends an event.
    pub(super) fn push(&mut self, event: Event) {
        self.index.add(&self.list, &event);
        self.list.push(event);
        self.check();
    }

    /// Takes the events from position `at` off the end.
    pub(super) fn split_off(&mut self, at: usize) -> Vec<Event> {
        let taken = self.list.split_off(at);
        if at == 0 {
            self.index = Index::default();
        } else {
            for (offset, event) in taken.iter().enumerate().rev() {
                self.index.remove(at + offset, event);
            }
        }
        self.marked = self.marked.min(at);
        self.marked_activations = self.marked_activations.min(self.index.activations.len());
        self.check();
        taken
    }

    /// The events of `types` with their positions, in log order.
    pub(super) fn of(
        &self,
        types: &[EventType],
    ) -> impl DoubleEndedIterator<Item = (usize, &Event)> {
        let mut at: Vec<usize> = Vec::new();
        for kind in types {
            at.extend(&self.index.by_type[*kind as usize]);
        }
        if types.len() > 1 {
            at.sort_unstable();
        }
        at.into_iter().map(|at| (at, &self.list[at]))
    }

    /// Whether the log holds an event of `types`.
    pub(super) fn holds(&self, types: &[EventType]) -> bool {
        types
            .iter()
            .any(|kind| !self.index.by_type[*kind as usize].is_empty())
    }

    /// The events of a correlation ID with their positions, in log order.
    pub(super) fn about(&self, id: &str) -> impl DoubleEndedIterator<Item = (usize, &Event)> {
        self.index
            .by_correlation
            .get(id)
            .map_or(&[][..], |correlated| &correlated.events)
            .iter()
            .map(|&at| (at, &self.list[at]))
    }

    /// The position of the first event that declares the call of `ulid`.
    pub(super) fn declaration(&self, ulid: &str) -> Option<usize> {
        self.index.declarations.get(ulid).copied()
    }

    /// The ULID and position of each declaration, in no order.
    pub(super) fn declarations(&self) -> impl Iterator<Item = (&str, usize)> {
        self.index
            .declarations
            .iter()
            .map(|(ulid, at)| (ulid.as_str(), *at))
    }

    /// The steps without an outcome, in the order they were created.
    pub(super) fn open_steps(&self) -> impl Iterator<Item = LogStep<'_>> {
        self.index.open_steps.iter().map(|&created| {
            self.step(&self.list[created].correlation_id)
                .expect("an open step was created")
        })
    }

    /// The step `id` as the log records it.
    pub(super) fn step<'a>(&'a self, id: &str) -> Option<LogStep<'a>> {
        LogStep::read(self.about(id).map(|(_, event)| event))
    }

    /// How many steps hold an outcome.
    pub(super) fn ended_steps(&self) -> usize {
        self.index.ended
    }

    /// The positions of the events that activate the workflow, in the order
    /// it takes them.
    pub(super) fn activations(&self) -> Vec<usize> {
        if self.index.reordered.is_none() {
            return self.index.activations.clone();
        }
        let mut activates = Activations::default();
        consumption_order(&self.list)
            .into_iter()
            .filter(|&at| activates.take(at, &self.list[at]))
            .collect()
    }

    /// Notes what the log holds, for [`Self::unchanged`] to compare with.
    pub(super) fn mark(&mut self) {
        self.marked = self.list.len();
        self.marked_activations = match self.index.reordered {
            Some(_) => 0,
            None => self.index.activations.len(),
        };
    }

    /// How many of the first events, and of the first activations, are those
    /// the log held at the last [`Self::mark`].
    pub(super) fn unchanged(&self) -> (usize, usize) {
        match self.index.reordered {
            Some(_) => (self.marked, 0),
            None => (self.marked, self.marked_activations),
        }
    }

    /// Checks that the index a log's changes left is the one its events
    /// make.
    fn check(&self) {
        #[cfg(debug_assertions)]
        if self.list.len() <= CHECKED {
            let mut index = Index::default();
            for (at, event) in self.list.iter().enumerate() {
                index.add(&self.list[..at], event);
            }
            assert_eq!(self.index, index, "the log's index is not its events'");
        }
    }
}

impl Index {
    /// Takes in `event`, which joins the end of `log`.
    fn add(&mut self, log: &[Event], event: &Event) {
        let at = log.len();
        self.by_type[event.kind.event_type() as usize].push(at);
        if declares(event)
            && let Some(ulid) = event_correlation_ulid(event)
            && !self.declarations.contains_key(ulid)
        {
            self.declarations.insert(ulid.to_owned(), at);
        }
        let id = event.correlation_id.as_str();
        if !id.is_empty() {
            if !self.by_correlation.contains_key(id) {
                self.by_correlation
                    .insert(id.to_owned(), Correlated::default());
            }
            let correlated = self.by_correlation.get_mut(id).expect("just added");
            correlated.events.push(at);
            if correlated.created.is_none() && creates_step(event) {
                correlated.created = Some(at);
                self.open_steps.insert(at);
            }
            if is_outcome(&event.kind) {
                if correlated.ended.is_none() {
                    correlated.ended = Some(at);
                    self.ended += 1;
                }
                if let Some(created) = correlated.created
                    && correlated.closed.is_none()
                {
                    correlated.closed = Some(at);
                    self.open_steps.remove(&created);
                }
            }
        }
        if self.activates.take(at, event) {
            self.activations.push(at);
        }
        if self.reordered.is_none() && defers(log, event) {
            self.reordered = Some(at);
        }
    }

    /// Gives up `event`, which leaves the end of the log at `at`.
    fn remove(&mut self, at: usize, event: &Event) {
        self.by_type[event.kind.event_type() as usize].pop();
        if let Some(ulid) = event_correlation_ulid(event)
            && self.declarations.get(ulid) == Some(&at)
        {
            self.declarations.remove(ulid);
        }
        let id = event.correlation_id.as_str();
        if let Some(correlated) = self.by_correlation.get_mut(id) {
            correlated.events.pop();
            if correlated.closed.take_if(|closed| *closed == at).is_some() {
                let created = correlated.created.expect("a closed step was created");
                self.open_steps.insert(created);
            }
            if correlated.ended.take_if(|ended| *ended == at).is_some() {
                self.ended -= 1;
            }
            if correlated
                .created
                .take_if(|created| *created == at)
                .is_some()
            {
                self.open_steps.remove(&at);
            }
            if correlated.events.is_empty() {
                self.by_correlation.remove(id);
            }
        }
        self.activates.give_back(at, event);
        self.activations.pop_if(|last| *last == at);
        self.reordered.take_if(|reordered| *reordered == at);
    }
}

/// Whether the mark of `event`, which follows `log`, defers an event before
/// it, as [`consumption_order`] decides.
fn defers(log: &[Event], event: &Event) -> bool {
    event.consumed_through.is_some_and(|mark| {
        log.iter()
            .rev()
            .take_while(|before| before.consumed_through.is_none())
            .any(|before| before.event_id.slot().is_some_and(|slot| slot > mark))
    })
}

/// Whether the event declares the call of its correlation ID.
fn declares(event: &Event) -> bool {
    match &event.kind {
        EventKind::StepCreated(_)
        | EventKind::WaitCreated(_)
        | EventKind::HookCreated(_)
        | EventKind::HookConflict(_)
        | EventKind::RateCreated(_)
        | EventKind::RateAcquired(_)
        | EventKind::RateFailed(_)
        | EventKind::LockCreated(_)
        | EventKind::LockAcquired(_)
        | EventKind::LockFailed(_) => true,
        // An inline step's first step_started creates it.
        EventKind::StepStarted(data) => data.creates_step(),
        EventKind::AttrSet(_) => attributes::workflow_write(event),
        _ => false,
    }
}

fn creates_step(event: &Event) -> bool {
    match &event.kind {
        EventKind::StepCreated(_) => true,
        EventKind::StepStarted(data) => data.creates_step(),
        _ => false,
    }
}

fn is_outcome(kind: &EventKind) -> bool {
    matches!(kind, EventKind::StepCompleted(_) | EventKind::StepFailed(_))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The steps without an outcome, read from the whole log.
    fn open_steps(events: &[Event]) -> Vec<(String, u32, bool)> {
        let mut ids: Vec<&str> = Vec::new();
        for event in events.iter().filter(|event| creates_step(event)) {
            if !ids.contains(&event.correlation_id.as_str()) {
                ids.push(&event.correlation_id);
            }
        }
        ids.into_iter()
            .filter_map(|id| {
                let created = events
                    .iter()
                    .position(|event| event.correlation_id == id && creates_step(event))?;
                let after = || {
                    events[created..]
                        .iter()
                        .filter(|event| event.correlation_id == id)
                };
                if after().any(|event| is_outcome(&event.kind)) {
                    return None;
                }
                let starts = after()
                    .filter(|event| matches!(event.kind, EventKind::StepStarted(_)))
                    .count() as u32;
                let retried = after().any(|event| matches!(event.kind, EventKind::StepRetrying(_)));
                Some((id.to_owned(), starts, retried))
            })
            .collect()
    }

    fn event(slot: usize, kind: &str, id: String, mark: Option<u64>) -> Event {
        let data = match kind {
            "step_created" => json!({ "stepName": "charge", "input": [] }),
            "step_started" => {
                json!({ "stepName": "charge", "attempt": 1, "inline": slot.is_multiple_of(2) })
            }
            "hook_created" => json!({ "token": "token" }),
            "hook_received" => json!({ "token": "token" }),
            _ => json!({ "stepName": "charge", "attempt": 1 }),
        };
        let mut event = json!({
            "runId": "wrun_01J",
            "eventId": format!("evnt_{slot:026}"),
            "eventType": kind,
            "correlationId": id,
            "createdAt": slot,
            "specVersion": 9,
        });
        if kind != "noop" && kind != "hook_disposed" {
            event["eventData"] = data;
        }
        let mut event: Event = serde_json::from_value(event).unwrap();
        event.consumed_through = mark;
        event
    }

    /// Whatever joins and leaves the log, the index answers as a read of the
    /// whole log does.
    #[test]
    fn the_index_answers_as_the_whole_log() {
        const KINDS: [&str; 9] = [
            "step_created",
            "step_started",
            "step_retrying",
            "step_completed",
            "step_failed",
            "hook_created",
            "hook_received",
            "hook_disposed",
            "noop",
        ];
        let mut seed = 7u64;
        let mut random = |below: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % below as u64) as usize
        };
        let (mut reordered, mut compared) = (0, 0);
        for _ in 0..300 {
            let mut events = Events::default();
            let marks = random(3) == 0;
            let mut held: Vec<usize> = Vec::new();
            for _ in 0..60 {
                match random(12) {
                    0 => {
                        let at = events.len() - random(events.len().min(4) + 1);
                        events.split_off(at);
                    }
                    1 => {
                        events.mark();
                        held = events.activations();
                    }
                    _ => {
                        let slot = events.len() + 1;
                        let kind = KINDS[random(KINDS.len())];
                        let id = match kind {
                            "noop" => String::new(),
                            _ if kind.starts_with("hook") => format!("hook_{}", random(3)),
                            _ => format!("step_{}", random(6)),
                        };
                        let mark = (marks && random(3) == 0)
                            .then(|| (slot - 1).saturating_sub(random(3)) as u64);
                        events.push(event(slot, kind, id, mark));
                    }
                }
                let open: Vec<_> = events
                    .open_steps()
                    .map(|step| (step.id.to_owned(), step.starts, step.retried))
                    .collect();
                assert_eq!(open, open_steps(&events));
                let mut activates = Activations::default();
                let whole: Vec<usize> = consumption_order(&events)
                    .into_iter()
                    .filter(|&at| activates.take(at, &events[at]))
                    .collect();
                assert_eq!(events.activations(), whole);
                let (_, unchanged) = events.unchanged();
                assert_eq!(held[..unchanged], whole[..unchanged]);
                reordered += usize::from(events.index.reordered.is_some());
                compared += unchanged;
            }
        }
        assert!(reordered > 100 && compared > 1000);
    }
}
