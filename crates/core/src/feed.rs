//! What an orchestrator delivery knows of its run's log, and the live feed
//! that tells it of other writers' events.
//!
//! The delivery knows the events its World calls and Store reads returned
//! and those its writes appended. While it waits on the steps it runs
//! inline, it watches the run's log as the Workflow SDK's `LiveLogFeed`
//! does: through the World's push (`events.subscribe`), when the World has
//! one, and a poll of the log's tail with `events.list`. The feed passes an
//! event on only when it takes the next slot, so a late, repeated or
//! out-of-order push is dropped and the poll fills in; an event it passes
//! on that the delivery does not know is another writer's, and the
//! delivery's wait ends to read the log. An event whose ID names no slot
//! takes no place in the sequence: the feed passes it on when the delivery
//! does not know it.
//!
//! Without a push, each poll that finds nothing doubles the interval from
//! the poll interval up to [`MAX_POLL_INTERVAL`]. With one, the poll is a
//! safety net that starts at the feed poll interval and backs off up to
//! [`FEED_POLL_BACKOFF`] times that. A failed poll, a poll that finds an
//! event, a write of the delivery without a push, a push that fails or a
//! push that leaves a gap puts it back at the poll interval.
//!
//! Each page of a poll has the read deadline of the SDK's `readWithDeadline`
//! with one attempt: a page that hasn't answered by then is abandoned, its
//! answer dropped whenever it comes, and the poll counts as failed, with the
//! SDK's "Event log read timed out" warning.

use crate::hash::HashSet;
use crate::ordered::Map;

use crate::orchestrator::first::FIRST_EVENT_SLOT;
use crate::orchestrator::warnings::read_timed_out;
use crate::protocol::client::{PaginationOptions, ResolveData};
use crate::protocol::event::Event;
use crate::protocol::ids::{EventId, RunId};
use crate::protocol::rules::RulesRecord;
use crate::protocol::store::StoreCommit;
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{Action, ActionId, Limits, LogRecord, PushedEvent};
use crate::protocol::world::{EventsListInput, WorldCall, WorldError, WorldResult};

/// The poll interval without a push when the limits leave it unset, as the
/// SDK's `WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS` defaults.
const POLL_INTERVAL: i64 = 2_000;
/// The poll interval with a push when the limits leave it unset, as the
/// SDK's `WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS` defaults.
const FEED_POLL_INTERVAL: i64 = 10_000;
/// How long a page of the poll may take when the limits leave it unset, as
/// the SDK's `DEFAULT_ORCHESTRATOR_READ_TIMEOUT_MS`.
const READ_TIMEOUT: i64 = 5_000;
/// The cap of the poll's backoff without a push.
const MAX_POLL_INTERVAL: i64 = 10_000;
/// The cap of the poll's backoff with a push, as a multiple of the feed
/// poll interval.
const FEED_POLL_BACKOFF: i64 = 2;

/// What a delivery knows of its run's log, and its feed once started.
pub(crate) struct LogWatch {
    run_id: RunId,
    known: HashSet<EventId>,
    /// The highest slot the delivery knows every slot up to.
    known_slot: u64,
    /// The events the feed passed on that the delivery did not know.
    unseen: Vec<PushedEvent>,
    poll_interval: i64,
    feed_poll_interval: i64,
    /// How long a page of the poll may take; 0 for no deadline.
    read_timeout: i64,
    feed: Option<LiveFeed>,
    /// What the feed logs, until the delivery takes it.
    logs: Vec<LogRecord>,
}

struct LiveFeed {
    /// The World's push is up.
    live: bool,
    next_slot: u64,
    cursor: Option<String>,
    pending: Map<u64, PushedEvent>,
    /// The interval of the next poll.
    current: i64,
    /// The poll's timer, while one is armed.
    timer: Option<(ActionId, Timestamp)>,
    /// The poll's `events.list`, while one is in flight.
    poll: Option<Poll>,
    /// The `events.list` calls of polls that ran out of time, whose
    /// answers are dropped.
    abandoned: HashSet<ActionId>,
}

/// A poll in flight, which may read several pages.
struct Poll {
    call: ActionId,
    /// The timer of the page's read deadline.
    deadline: Option<ActionId>,
    clean: bool,
    delivered: usize,
}

impl LogWatch {
    /// Watches `run_id`'s log with the intervals `limits` set.
    pub(crate) fn new(run_id: RunId, limits: &Limits) -> Self {
        let poll_interval = limits
            .orchestrator_poll_interval
            .map_or(POLL_INTERVAL, |interval| interval.0 as i64);
        let feed_poll_interval = limits
            .orchestrator_feed_poll_interval
            .map_or(FEED_POLL_INTERVAL, |interval| interval.0 as i64)
            .max(poll_interval);
        let read_timeout = limits
            .orchestrator_read_timeout
            .map_or(READ_TIMEOUT, |timeout| timeout.0 as i64);
        LogWatch {
            run_id,
            known: HashSet::default(),
            known_slot: 0,
            unseen: Vec::new(),
            poll_interval,
            feed_poll_interval,
            read_timeout,
            feed: None,
            logs: Vec::new(),
        }
    }

    /// Takes what the feed logs: the SDK's warning for each page of a poll
    /// that ran out of its read deadline.
    pub(crate) fn take_logs(&mut self) -> Vec<LogRecord> {
        std::mem::take(&mut self.logs)
    }

    /// Reports whether the feed brought another writer's event the
    /// delivery has not read since, and forgets the events it brought but
    /// those `own` names: the delivery's own writes, whose answers follow.
    pub(crate) fn take_grew(&mut self, own: impl Fn(&PushedEvent) -> bool) -> bool {
        let known = &self.known;
        self.unseen.retain(|event| !known.contains(&event.event_id));
        let before = self.unseen.len();
        self.unseen.retain(own);
        self.unseen.len() < before
    }

    /// Records the events a result of the delivery's World calls holds. A
    /// write's result notes the write.
    pub(crate) fn know_result(
        &mut self,
        now: Timestamp,
        result: &WorldResult,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Action> {
        match result {
            WorldResult::Events(page) => {
                self.know(&page.data);
                Vec::new()
            }
            WorldResult::Event(result) => {
                self.know(result.event.as_slice());
                self.know(&result.events);
                self.note_write(now, new_id)
            }
            WorldResult::EventBatch(batch) => {
                for result in batch.results.iter().flatten() {
                    self.know(result.event.as_slice());
                    self.know(&result.events);
                }
                self.know(&batch.events);
                self.note_write(now, new_id)
            }
            _ => Vec::new(),
        }
    }

    /// Records the events of the run among Store records the delivery read.
    pub(crate) fn know_records(&mut self, records: &[RulesRecord]) {
        for record in records {
            if let RulesRecord::Events { events } = record {
                self.know(events);
            }
        }
    }

    /// Records the events of the run a commit of the delivery appended.
    pub(crate) fn know_commit(
        &mut self,
        now: Timestamp,
        commit: &StoreCommit,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Action> {
        let before = self.known.len();
        self.know(&commit.events);
        if self.known.len() > before {
            self.note_write(now, new_id)
        } else {
            Vec::new()
        }
    }

    /// Starts the feed, once: the push when `push` is set, and the poll.
    pub(crate) fn start(
        &mut self,
        now: Timestamp,
        push: bool,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Action> {
        if self.feed.is_some() {
            return Vec::new();
        }
        let after_slot = self.known_slot;
        self.feed = Some(LiveFeed {
            live: push,
            next_slot: after_slot + 1,
            cursor: (after_slot > 0).then(|| EventId::for_slot(after_slot).0),
            pending: Map::default(),
            current: if push {
                self.feed_poll_interval
            } else {
                self.poll_interval
            },
            timer: None,
            poll: None,
            abandoned: HashSet::default(),
        });
        let mut actions = Vec::new();
        if push {
            actions.push(Action::Watch {
                run_id: self.run_id.clone(),
                after_slot,
            });
        }
        actions.extend(self.arm(now, new_id));
        actions
    }

    /// Reports whether the feed has started and the World's push is up.
    pub(crate) fn live(&self) -> bool {
        self.feed.as_ref().is_some_and(|feed| feed.live)
    }

    /// Reports whether `id` is one of the feed's timers or calls.
    pub(crate) fn owns(&self, id: ActionId) -> bool {
        self.feed.as_ref().is_some_and(|feed| {
            feed.timer.is_some_and(|(timer, _)| timer == id)
                || feed
                    .poll
                    .as_ref()
                    .is_some_and(|poll| poll.call == id || poll.deadline == Some(id))
                || feed.abandoned.contains(&id)
        })
    }

    /// Polls once the poll's timer fires, and abandons a page of the poll
    /// once its read deadline passes.
    pub(crate) fn fired(
        &mut self,
        now: Timestamp,
        id: ActionId,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Action> {
        let Some(feed) = &mut self.feed else {
            return Vec::new();
        };
        if let Some(poll) = feed.poll.take_if(|poll| poll.deadline == Some(id)) {
            // As a failed poll: the next starts at the poll interval.
            let call = poll.call;
            feed.abandoned.insert(call);
            self.logs.push(read_timed_out(
                &self.run_id.0,
                "Live event feed poll",
                self.read_timeout,
                1,
                1,
            ));
            feed.current = self.poll_interval;
            let mut actions = vec![Action::CancelCall { id: call }];
            actions.extend(self.arm(now, new_id));
            return actions;
        }
        if feed.timer.is_none_or(|(timer, _)| timer != id) {
            return Vec::new();
        }
        feed.timer = None;
        feed.poll = Some(Poll {
            call: ActionId(0),
            deadline: None,
            clean: feed.live,
            delivered: 0,
        });
        self.list_page(now, new_id)
    }

    /// Takes a page of the poll, and polls the next or arms the next poll.
    pub(crate) fn polled(
        &mut self,
        now: Timestamp,
        id: ActionId,
        result: Result<WorldResult, WorldError>,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Action> {
        if let Some(feed) = &mut self.feed
            && feed.abandoned.remove(&id)
        {
            return Vec::new();
        }
        let page = match result {
            Ok(WorldResult::Events(page)) => Some(page),
            _ => None,
        };
        let Some(page) = page else {
            let feed = self.feed.as_mut().expect("a poll's feed");
            feed.poll = None;
            feed.current = self.poll_interval;
            return self.arm(now, new_id);
        };
        let run_id = self.run_id.clone();
        let events = page
            .data
            .into_iter()
            .filter(|event| event.run_id == run_id)
            .map(|event| PushedEvent {
                event_type: event.kind.event_type().as_str().to_owned(),
                event_id: event.event_id,
                correlation_id: event.correlation_id,
            })
            .collect();
        let offered = self.offer(events);
        let feed = self.feed.as_mut().expect("a poll's feed");
        let poll = feed.poll.as_mut().expect("a poll in flight");
        // An event only the poll passed on is one the push missed.
        if offered > 0 {
            poll.clean = false;
            poll.delivered += offered;
        }
        if let Some(cursor) = page.cursor.filter(|cursor| !cursor.is_empty()) {
            feed.cursor = Some(cursor);
        }
        if page.has_more {
            return self.list_page(now, new_id);
        }
        let poll = feed.poll.take().expect("a poll in flight");
        feed.current = if poll.clean && feed.live && feed.pending.is_empty() {
            (feed.current * 2).min(self.feed_poll_interval * FEED_POLL_BACKOFF)
        } else if !feed.live && poll.delivered == 0 && feed.pending.is_empty() {
            // Nothing new and no push: back off, up to the cap without one.
            (feed.current.max(self.poll_interval) * 2)
                .min(self.poll_interval.max(MAX_POLL_INTERVAL))
        } else {
            self.poll_interval
        };
        self.arm(now, new_id)
    }

    /// Takes the events the World's push brought.
    pub(crate) fn pushed(
        &mut self,
        now: Timestamp,
        events: Vec<PushedEvent>,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Action> {
        if self.feed.is_none() {
            return Vec::new();
        }
        self.offer(events);
        // A pushed event above a gap: the push skipped a slot.
        if self
            .feed
            .as_ref()
            .is_some_and(|feed| !feed.pending.is_empty())
        {
            return self.reset(now, new_id);
        }
        Vec::new()
    }

    /// Takes the state of the World's push.
    pub(crate) fn watched(
        &mut self,
        now: Timestamp,
        live: bool,
        new_id: &mut dyn FnMut() -> ActionId,
    ) -> Vec<Action> {
        let Some(feed) = &mut self.feed else {
            return Vec::new();
        };
        feed.live = live;
        if live {
            Vec::new()
        } else {
            self.reset(now, new_id)
        }
    }

    fn know(&mut self, events: &[Event]) {
        for event in events {
            if event.run_id == self.run_id {
                self.known.insert(event.event_id.clone());
            }
        }
        while self.known.contains(&EventId::for_slot(self.known_slot + 1)) {
            self.known_slot += 1;
        }
    }

    /// Notes a write of the delivery: without a push, the poll's backoff
    /// starts over, since what the write started makes another writer's
    /// event likely.
    fn note_write(&mut self, now: Timestamp, new_id: &mut dyn FnMut() -> ActionId) -> Vec<Action> {
        match &self.feed {
            Some(feed) if !feed.live => self.reset(now, new_id),
            _ => Vec::new(),
        }
    }

    /// Puts the poll back at the interval without a push, moving up a poll
    /// due later than one interval from now.
    fn reset(&mut self, now: Timestamp, new_id: &mut dyn FnMut() -> ActionId) -> Vec<Action> {
        let feed = self.feed.as_mut().expect("a started feed");
        feed.current = self.poll_interval;
        match feed.timer {
            Some((_, at)) if at.0 > now.0 + self.poll_interval => {
                feed.timer = None;
                self.arm(now, new_id)
            }
            _ => Vec::new(),
        }
    }

    /// Takes events in and passes on what continues the slot sequence,
    /// returning how many it passed on. An event it passes on that the
    /// delivery does not know is another writer's.
    fn offer(&mut self, events: Vec<PushedEvent>) -> usize {
        let feed = self.feed.as_mut().expect("a started feed");
        for event in events {
            match event.event_id.slot() {
                Some(slot) if slot >= feed.next_slot => {
                    feed.pending.insert(slot, event);
                }
                Some(_) => {}
                // An event without a slot has no place in the sequence; the
                // delivery reads the log for one it does not know.
                None => {
                    if !self.known.contains(&event.event_id) {
                        self.unseen.push(event);
                    }
                }
            }
        }
        let mut passed = 0;
        while let Some(event) = feed.pending.remove(&feed.next_slot) {
            feed.next_slot += 1;
            passed += 1;
            // The run's creation comes before any delivery of it, and its
            // first delivery fills it in without reading it.
            let creation = event.event_id.slot() == Some(FIRST_EVENT_SLOT);
            if !creation && !self.known.contains(&event.event_id) {
                self.unseen.push(event);
            }
        }
        passed
    }

    /// Arms the poll's timer, unless the poll is off or in flight.
    /// Reads the poll's next page, under the read deadline.
    fn list_page(&mut self, now: Timestamp, new_id: &mut dyn FnMut() -> ActionId) -> Vec<Action> {
        let feed = self.feed.as_mut().expect("a started feed");
        let poll = feed.poll.as_mut().expect("a poll in flight");
        poll.call = new_id();
        let mut actions = vec![list(poll.call, &self.run_id, feed.cursor.clone())];
        poll.deadline = None;
        if self.read_timeout > 0 {
            let id = new_id();
            poll.deadline = Some(id);
            actions.push(Action::Timer {
                id,
                at: Timestamp(now.0 + self.read_timeout),
            });
        }
        actions
    }

    fn arm(&mut self, now: Timestamp, new_id: &mut dyn FnMut() -> ActionId) -> Vec<Action> {
        let feed = self.feed.as_mut().expect("a started feed");
        if self.poll_interval == 0 || feed.poll.is_some() || feed.timer.is_some() {
            return Vec::new();
        }
        let id = new_id();
        let at = Timestamp(now.0 + feed.current);
        feed.timer = Some((id, at));
        vec![Action::Timer { id, at }]
    }
}

/// A read of the run's log after `cursor`.
fn list(id: ActionId, run_id: &RunId, cursor: Option<String>) -> Action {
    Action::WorldCall {
        id,
        once: None,
        call: WorldCall::EventsList(EventsListInput {
            run_id: run_id.clone(),
            pagination: PaginationOptions {
                cursor,
                ..PaginationOptions::default()
            },
            resolve_data: ResolveData::SkipStepInputs,
        }),
    }
}
