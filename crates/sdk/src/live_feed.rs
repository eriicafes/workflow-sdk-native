//! The live feed an orchestrator delivery reads the events other writers
//! append to its run from while it waits in the delivery, as the Workflow
//! SDK's `LiveLogFeed` and go-workflow's `liveFeed` do, so a hook resume or
//! a cancellation that lands while an inline step runs wakes the core with
//! `logGrew` at once rather than after the step returns.
//!
//! The feed has two sources: the World's push, [`Events::subscribe`], when
//! it has one, and a poll of the log's tail with `events.list`. It passes
//! an event on only when it takes the next slot, so a late, repeated or
//! out-of-order push is dropped and the poll fills in. Correctness never
//! depends on the push.
//!
//! Without a push, each poll that finds nothing doubles the interval from
//! `WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS` (2 seconds by default; 0 turns
//! the poll off) up to 10 seconds. With one, the poll is a safety net that
//! starts at `WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS` (10 seconds by
//! default, and never less than the other) and backs off up to twice that.
//! A failed poll, a poll that finds an event, a write of the delivery
//! without a push, a push that ends or fails, or a pushed event that leaves
//! a gap puts it back at the interval without a push.
//!
//! [`Events::subscribe`]: crate::worlds::Events::subscribe

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use tokio::sync::Notify;
use tokio::time::Instant;
use workflow_native_core::protocol::event::Event;
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::world::{WorldCall, WorldError, WorldResult};

use crate::worlds::{EventsListInput, EventsSubscribeInput, Pagination, World};

/// The poll's interval without a push, by default.
const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(2);
/// The poll's interval with a push, by default.
const DEFAULT_FEED_POLL_INTERVAL: Duration = Duration::from_secs(10);
/// The most the poll without a push backs off to, as the Workflow SDK's
/// `ORCHESTRATOR_POLL_MAX_INTERVAL_MS`.
const MAX_POLL_INTERVAL: Duration = Duration::from_secs(10);
/// The most the poll with a push backs off to, as a multiple of its
/// interval, as the Workflow SDK's `ORCHESTRATOR_POLL_MAX_BACKOFF_FACTOR`.
const FEED_POLL_BACKOFF: u32 = 2;

/// How often the feed polls the log's tail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Intervals {
    /// While no push covers the run. Zero turns the poll off.
    pub(crate) poll: Duration,
    /// While the World's push is up; never less than `poll`.
    pub(crate) feed_poll: Duration,
}

impl Intervals {
    /// The intervals the environment sets.
    pub(crate) fn from_env() -> Self {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    /// The intervals the variables `var` reads set:
    /// `WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS` and
    /// `WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS`, each a nonnegative
    /// number of milliseconds; an invalid one keeps its default.
    pub(crate) fn from_vars(var: impl Fn(&str) -> Option<String>) -> Self {
        let millis = |name: &str, default: Duration| {
            var(name)
                .and_then(|raw| raw.trim().parse::<f64>().ok())
                .filter(|ms| ms.is_finite() && *ms >= 0.0)
                .map_or(default, |ms| Duration::from_secs_f64(ms / 1000.0))
        };
        let poll = millis(
            "WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS",
            DEFAULT_POLL_INTERVAL,
        );
        let feed_poll = millis(
            "WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS",
            DEFAULT_FEED_POLL_INTERVAL,
        )
        .max(poll);
        Intervals { poll, feed_poll }
    }
}

/// A feed of a run's events after a slot, in slot order and without gaps.
/// Dropping it stops it and unsubscribes.
pub(crate) struct LiveFeed {
    shared: Arc<Shared>,
    task: tokio::task::JoinHandle<()>,
}

struct Shared {
    state: Mutex<State>,
    /// Notified when events are ready.
    ready: Notify,
    /// Notified when the poll is moved up.
    reschedule: Notify,
    intervals: Intervals,
}

struct State {
    /// The slot the next event passed on takes.
    next_slot: u64,
    /// Where the next poll reads from.
    cursor: Option<String>,
    /// Events above a gap, by slot.
    pending: BTreeMap<u64, Event>,
    /// Events passed on and not taken yet.
    ready: Vec<Event>,
    /// Whether the World's push is up.
    live: bool,
    /// The interval the next poll waits.
    current: Duration,
    /// When the scheduled poll is due, while one is.
    due_at: Option<Instant>,
}

impl LiveFeed {
    /// Starts a feed of `run_id`'s events after `after_slot`, polling from
    /// `cursor`, an `events.list` cursor at or before that slot (`None`
    /// reads from the log's start).
    pub(crate) fn start(
        world: Arc<dyn World>,
        run_id: RunId,
        after_slot: u64,
        cursor: Option<String>,
        intervals: Intervals,
    ) -> Self {
        let shared = Arc::new(Shared::new(after_slot, cursor, intervals));
        let task = tokio::spawn(run(shared.clone(), world, run_id, after_slot));
        LiveFeed { shared, task }
    }

    /// Waits until the feed may have events ready. It can return with none.
    pub(crate) async fn ready(&self) {
        self.shared.ready.notified().await;
    }

    /// Returns the events the feed has ready.
    pub(crate) fn take(&self) -> Vec<Event> {
        std::mem::take(&mut lock(&self.shared.state).ready)
    }

    /// Tells the feed the delivery wrote to the log: without a push the
    /// poll's backoff starts over, since what the write started makes
    /// another writer's event likely.
    pub(crate) fn note_activity(&self) {
        let mut state = lock(&self.shared.state);
        if !state.live {
            self.shared.reset(&mut state);
        }
    }
}

impl Drop for LiveFeed {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Subscribes to the World's push, then reads it and polls the log's tail
/// until the feed is dropped.
async fn run(shared: Arc<Shared>, world: Arc<dyn World>, run_id: RunId, after_slot: u64) {
    let push = async {
        let subscribed = world
            .events()
            .subscribe(EventsSubscribeInput {
                run_id: run_id.clone(),
                after_slot,
            })
            .await;
        let mut feed = match subscribed {
            Ok(Some(feed)) => feed,
            Ok(None) => return,
            Err(error) => {
                tracing::debug!(run_id = %run_id, error = %error.message, "live event feed unavailable; polling only");
                return;
            }
        };
        {
            let mut state = lock(&shared.state);
            state.live = true;
            state.current = shared.intervals.feed_poll;
        }
        let error = loop {
            match feed.next().await {
                Some(Ok(event)) => {
                    shared.offer(vec![event], true);
                }
                Some(Err(error)) => break Some(error),
                None => break None,
            }
        };
        tracing::debug!(run_id = %run_id, error = ?error.map(|error| error.message), "live event feed stopped; polling only");
        let mut state = lock(&shared.state);
        state.live = false;
        shared.reset(&mut state);
    };
    let poll = async {
        if shared.intervals.poll.is_zero() {
            return;
        }
        loop {
            let wait = {
                let mut state = lock(&shared.state);
                state.due_at = Some(Instant::now() + state.current);
                state.current
            };
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                () = shared.reschedule.notified() => continue,
            }
            lock(&shared.state).due_at = None;
            shared.poll(&*world, &run_id).await;
        }
    };
    tokio::join!(push, poll);
}

impl Shared {
    fn new(after_slot: u64, cursor: Option<String>, intervals: Intervals) -> Self {
        Shared {
            state: Mutex::new(State {
                next_slot: after_slot + 1,
                cursor,
                pending: BTreeMap::new(),
                ready: Vec::new(),
                live: false,
                current: intervals.poll,
                due_at: None,
            }),
            ready: Notify::new(),
            reschedule: Notify::new(),
            intervals,
        }
    }

    /// Reads the log's tail once and passes on what continues the
    /// sequence.
    async fn poll(&self, world: &dyn World, run_id: &RunId) {
        let (mut clean, mut cursor) = {
            let state = lock(&self.state);
            (state.live, state.cursor.clone())
        };
        let mut failed = false;
        let mut delivered = 0;
        loop {
            let input = EventsListInput {
                run_id: run_id.clone(),
                pagination: Pagination {
                    cursor: cursor.clone(),
                    ..Pagination::default()
                },
                ..EventsListInput::default()
            };
            let page = match world.events().list(input).await {
                Ok(page) => page,
                Err(error) => {
                    tracing::debug!(run_id = %run_id, error = %error.message, "live event feed poll failed");
                    clean = false;
                    failed = true;
                    break;
                }
            };
            if page.cursor.is_some() {
                cursor = page.cursor;
            }
            // An event only the poll passed on is one the push missed.
            let offered = self.offer(page.data, false);
            if offered > 0 {
                clean = false;
                delivered += offered;
            }
            if !page.has_more {
                break;
            }
        }
        let mut state = lock(&self.state);
        state.cursor = cursor;
        let intervals = self.intervals;
        state.current = if clean && state.live && state.pending.is_empty() {
            (state.current * 2).min(intervals.feed_poll * FEED_POLL_BACKOFF)
        } else if !state.live && !failed && delivered == 0 && state.pending.is_empty() {
            // Nothing new and no push: back off, up to the cap without one.
            (state.current.max(intervals.poll) * 2).min(intervals.poll.max(MAX_POLL_INTERVAL))
        } else {
            intervals.poll
        };
    }

    /// Takes events in and passes on what continues the slot sequence,
    /// returning how many it passed on.
    fn offer(&self, events: Vec<Event>, push: bool) -> usize {
        let mut state = lock(&self.state);
        for event in events {
            match event.event_id.slot() {
                Some(slot) if slot >= state.next_slot => {
                    state.pending.insert(slot, event);
                }
                _ => {}
            }
        }
        let mut passed = 0;
        loop {
            let next = state.next_slot;
            let Some(event) = state.pending.remove(&next) else {
                break;
            };
            state.ready.push(event);
            state.next_slot += 1;
            passed += 1;
        }
        // A pushed event above a gap: the push skipped a slot.
        if push && !state.pending.is_empty() {
            self.reset(&mut state);
        }
        if passed > 0 {
            self.ready.notify_one();
        }
        passed
    }

    /// Puts the poll back at the interval without a push, moving up a poll
    /// due later than one interval from now.
    fn reset(&self, state: &mut State) {
        state.current = self.intervals.poll;
        if state
            .due_at
            .is_some_and(|due| due > Instant::now() + self.intervals.poll)
        {
            self.reschedule.notify_one();
        }
    }
}

/// What an orchestrator delivery knows of its run's log, and the live feed
/// it reads while it waits: the core learns of the events the delivery
/// wrote and read from its World calls, so an event the feed brings that is
/// not among them is another writer's.
pub(crate) struct LogTail {
    /// The run of an orchestrator delivery; `None` for any other, which
    /// watches no log.
    run_id: Option<RunId>,
    /// The slots of the events the core has.
    known: HashSet<u64>,
    /// The highest slot every slot up to is known, where the feed starts:
    /// a write answered without its skipped slots leaves a gap below it
    /// that may hold another writer's event.
    known_slot: u64,
    /// The newest `events.list` cursor of the run the core read.
    cursor: Option<String>,
    feed: Option<LiveFeed>,
    /// Set when the feed brought another writer's event the core has not
    /// been told of.
    grew: bool,
    intervals: Intervals,
}

/// What a World call can tell a [`LogTail`].
pub(crate) enum Seen {
    /// `events.list` of a run.
    List(RunId),
    /// An event write.
    Write,
    /// Any other call.
    Other,
}

impl Seen {
    /// What `call` can tell.
    pub(crate) fn of(call: &WorldCall) -> Self {
        match call {
            WorldCall::EventsList(input) => Seen::List(input.run_id.clone()),
            WorldCall::EventsCreate(_) | WorldCall::EventsCreateBatch(_) => Seen::Write,
            _ => Seen::Other,
        }
    }
}

impl LogTail {
    /// The tail of `run_id`'s log, for an orchestrator delivery, or of none.
    pub(crate) fn new(run_id: Option<RunId>, intervals: Intervals) -> Self {
        LogTail {
            run_id,
            known: HashSet::new(),
            known_slot: 0,
            cursor: None,
            feed: None,
            grew: false,
            intervals,
        }
    }

    /// Records the events a World call's result tells the core of, and
    /// tells the feed the delivery wrote.
    pub(crate) fn observe(&mut self, seen: &Seen, result: &Result<WorldResult, WorldError>) {
        let (Some(run_id), Ok(result)) = (self.run_id.clone(), result) else {
            return;
        };
        match result {
            WorldResult::Events(page) => {
                if matches!(seen, Seen::List(id) if *id == run_id) {
                    if page.cursor.is_some() {
                        self.cursor = page.cursor.clone();
                    }
                    self.know(&run_id, &page.data);
                }
            }
            WorldResult::Event(result) => {
                self.know(&run_id, std::slice::from_ref(&result.event));
                self.know(&run_id, &result.events);
            }
            WorldResult::EventBatch(batch) => {
                for result in batch.results.iter().flatten() {
                    self.know(&run_id, std::slice::from_ref(&result.event));
                    self.know(&run_id, &result.events);
                }
                self.know(&run_id, &batch.events);
            }
            _ => {}
        }
        if matches!(seen, Seen::Write)
            && let Some(feed) = &self.feed
        {
            feed.note_activity();
        }
    }

    fn know(&mut self, run_id: &RunId, events: &[Event]) {
        for event in events {
            if event.run_id == *run_id
                && let Some(slot) = event.event_id.slot()
            {
                self.known.insert(slot);
            }
        }
        while self.known.contains(&(self.known_slot + 1)) {
            self.known_slot += 1;
        }
    }

    /// Starts the feed of an orchestrator delivery's run, once.
    pub(crate) fn watch(&mut self, world: &Arc<dyn World>) {
        if self.feed.is_some() {
            return;
        }
        if let Some(run_id) = &self.run_id {
            self.feed = Some(LiveFeed::start(
                world.clone(),
                run_id.clone(),
                self.known_slot,
                self.cursor.clone(),
                self.intervals,
            ));
        }
    }

    /// Reports whether the feed brought another writer's event the core
    /// has not been told of.
    pub(crate) fn has_grown(&self) -> bool {
        self.grew
    }

    /// Returns whether the log grew, which the core is told of with it.
    pub(crate) fn take_grown(&mut self) -> bool {
        std::mem::take(&mut self.grew)
    }

    /// Waits until the feed brings another writer's event; forever without
    /// a feed. Cancel safe.
    pub(crate) async fn grown(&mut self) {
        while !self.grew {
            let Some(feed) = &self.feed else {
                return std::future::pending().await;
            };
            feed.ready().await;
            for event in feed.take() {
                if event
                    .event_id
                    .slot()
                    .is_some_and(|slot| !self.known.contains(&slot))
                {
                    self.grew = true;
                }
            }
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use workflow_native_core::protocol::event::EventKind;
    use workflow_native_core::protocol::ids::EventId;
    use workflow_native_core::protocol::time::Timestamp;
    use workflow_native_core::protocol::world::{EventBatchResult, EventResult, EventsPage};

    fn event(run: &str, slot: u64) -> Event {
        Event {
            run_id: RunId(run.to_owned()),
            event_id: EventId::for_slot(slot),
            kind: EventKind::RunCancelled(None),
            correlation_id: String::new(),
            created_at: Timestamp(0),
            occurred_at: None,
            resume_id: None,
            spec_version: 11,
            consumed_through: None,
        }
    }

    /// The result of a write of the run `r` that appended the event in
    /// `slot` and reported `skipped`.
    fn written(slot: u64, skipped: Vec<Event>) -> EventResult {
        EventResult {
            event: event("r", slot),
            events: skipped,
            has_more: false,
            run: None,
            step: None,
            hook: None,
            wait: None,
            step_created: false,
            allocated: None,
            max_events: None,
            lock_handoffs: Vec::new(),
            lock_tick: None,
        }
    }

    fn slots(events: &[Event]) -> Vec<u64> {
        events.iter().filter_map(|e| e.event_id.slot()).collect()
    }

    const INTERVALS: Intervals = Intervals {
        poll: Duration::from_secs(2),
        feed_poll: Duration::from_secs(10),
    };

    #[test]
    fn intervals_default_and_read_the_environment() {
        assert_eq!(Intervals::from_vars(|_| None), INTERVALS);
        let set = Intervals::from_vars(|name| match name {
            "WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS" => Some(" 500 ".into()),
            "WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS" => Some("0".into()),
            _ => None,
        });
        // The interval with a push is never less than the one without.
        assert_eq!(set.poll, Duration::from_millis(500));
        assert_eq!(set.feed_poll, Duration::from_millis(500));
        let invalid = Intervals::from_vars(|name| match name {
            "WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS" => Some("-1".into()),
            _ => Some("soon".into()),
        });
        assert_eq!(invalid, INTERVALS);
        let off = Intervals::from_vars(|name| {
            (name == "WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS").then(|| "0".into())
        });
        assert!(off.poll.is_zero());
    }

    #[tokio::test]
    async fn events_pass_on_in_slot_order_without_gaps() {
        let shared = Shared::new(2, None, INTERVALS);
        // Below the start, repeated and above a gap.
        assert_eq!(
            shared.offer(vec![event("r", 1), event("r", 2), event("r", 4)], false),
            0
        );
        assert_eq!(shared.offer(vec![event("r", 3), event("r", 3)], false), 2);
        let ready = std::mem::take(&mut lock(&shared.state).ready);
        assert_eq!(slots(&ready), [3, 4]);
        // An event passed on is not passed on again.
        assert_eq!(shared.offer(vec![event("r", 4), event("r", 5)], false), 1);
        assert_eq!(slots(&lock(&shared.state).ready), [5]);
        // Readiness is signalled.
        tokio::time::timeout(Duration::from_secs(1), shared.ready.notified())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_pushed_gap_moves_the_poll_up() {
        let shared = Shared::new(0, None, INTERVALS);
        {
            let mut state = lock(&shared.state);
            state.live = true;
            state.current = INTERVALS.feed_poll;
            state.due_at = Some(Instant::now() + INTERVALS.feed_poll);
        }
        // A push in order changes nothing.
        assert_eq!(shared.offer(vec![event("r", 1)], true), 1);
        assert_eq!(lock(&shared.state).current, INTERVALS.feed_poll);
        // A push that skips a slot puts the poll back at the interval
        // without a push, and moves the scheduled poll up.
        assert_eq!(shared.offer(vec![event("r", 3)], true), 0);
        assert_eq!(lock(&shared.state).current, INTERVALS.poll);
        tokio::time::timeout(Duration::from_secs(1), shared.reschedule.notified())
            .await
            .unwrap();
    }

    #[test]
    fn the_tail_knows_the_events_the_core_read_and_wrote() {
        let run = RunId("r".into());
        let mut tail = LogTail::new(Some(run.clone()), INTERVALS);
        let page = WorldResult::Events(EventsPage {
            data: vec![event("r", 1), event("r", 2)],
            cursor: Some("key:evnt_2".into()),
            ..EventsPage::default()
        });
        tail.observe(&Seen::List(run.clone()), &Ok(page));
        assert_eq!(
            (tail.known_slot, tail.cursor.as_deref()),
            (2, Some("key:evnt_2"))
        );
        // Another run's page and events are not the run's.
        let other = WorldResult::Events(EventsPage {
            data: vec![event("other", 3)],
            cursor: Some("key:other".into()),
            ..EventsPage::default()
        });
        tail.observe(&Seen::List(RunId("other".into())), &Ok(other));
        assert_eq!(
            (tail.known_slot, tail.cursor.as_deref()),
            (2, Some("key:evnt_2"))
        );
        // A write that reports a skipped slot fills the gap below it.
        let write = |slot, skipped| WorldResult::Event(Box::new(written(slot, skipped)));
        tail.observe(&Seen::Write, &Ok(write(5, Vec::new())));
        assert_eq!(tail.known_slot, 2);
        let batch = WorldResult::EventBatch(EventBatchResult {
            results: vec![Ok(written(4, vec![event("r", 3)]))],
            events: Vec::new(),
            has_more: false,
            allocated: None,
        });
        tail.observe(&Seen::Write, &Ok(batch));
        assert_eq!(tail.known_slot, 5);
        // A delivery of another kind knows nothing.
        let mut none = LogTail::new(None, INTERVALS);
        none.observe(&Seen::Write, &Ok(write(1, Vec::new())));
        assert!(none.known.is_empty());
    }
}
