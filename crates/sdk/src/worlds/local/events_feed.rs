//! Waits for the World's writes, and the live feed of a run's events.

use std::collections::VecDeque;
use std::time::Duration;

use tokio::sync::watch;
use workflow_sdk_rs_core::protocol::event::EventType;
use workflow_sdk_rs_core::protocol::ids::RunId;

use super::db::Storage;
use crate::worlds::{
    Event, EventFeed, EventsSubscribeInput, ResolveData, Run, Runs, RunsGetInput,
    RunsWaitForTerminalStatusInput, WorldError, WorldErrorCode, world_error,
};

/// How often a waiter checks the database for another process's write.
const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// The most events a live feed reads at once.
const FEED_PAGE: u64 = 100;

/// `runs.waitForTerminalStatus`: reads the run again after each write until
/// it is completed, failed or cancelled, or the timeout passes.
pub(super) async fn wait_for_terminal_status(
    storage: &Storage,
    input: RunsWaitForTerminalStatusInput,
) -> Result<Run, WorldError> {
    let deadline = tokio::time::Instant::now() + input.timeout;
    loop {
        let mark = storage.mark(input.run_id.as_str());
        let get = RunsGetInput {
            run_id: input.run_id.clone(),
            resolve_data: ResolveData::All,
        };
        let mut run = Runs::get(storage, get).await?;
        if run.status.is_terminal() || tokio::time::Instant::now() >= deadline {
            if input.resolve_data.is_none() {
                run.strip_data();
            }
            return Ok(run);
        }
        storage.wait_change(mark, deadline).await;
    }
}

/// `events.subscribe`: a live feed of the run's events after the slot, read
/// from the database after each write. It ends, after an error item, at a
/// hook resume another writer made, which its own wake delivers with the
/// timing its latency is measured from.
pub(super) fn subscribe(storage: Storage, input: EventsSubscribeInput) -> EventFeed {
    let feed = Feed {
        storage,
        run_id: input.run_id,
        after: input.after_slot,
        ready: VecDeque::new(),
        ended: false,
    };
    Box::pin(futures_util::stream::unfold(feed, |mut feed| async move {
        let event = feed.next().await?;
        Some((event, feed))
    }))
}

/// What a waiter takes before it reads, so a write made while it reads is
/// never missed.
pub(super) struct Mark {
    changes: watch::Receiver<u64>,
    version: Option<i64>,
}

impl Storage {
    /// Takes the mark of a waiter for the run or stream `name`, before it
    /// reads.
    pub(super) fn mark(&self, name: &str) -> Mark {
        let mut changes = self.changes(name);
        changes.borrow_and_update();
        Mark {
            changes,
            version: self.data_version(),
        }
    }

    /// Waits until this process writes to `mark`'s run or stream after it, a
    /// poll finds any other write, or `deadline` passes.
    pub(super) async fn wait_change(&self, mut mark: Mark, deadline: tokio::time::Instant) {
        let mut poll = tokio::time::interval(POLL_INTERVAL);
        poll.tick().await;
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => return,
                _ = mark.changes.changed() => return,
                _ = poll.tick() => {
                    if self.data_version() != mark.version {
                        return;
                    }
                }
            }
        }
    }
}

/// A live feed's state.
struct Feed {
    storage: Storage,
    run_id: RunId,
    /// The last slot the feed read.
    after: u64,
    ready: VecDeque<Result<Event, WorldError>>,
    /// Whether the feed ends after what is ready.
    ended: bool,
}

impl Feed {
    /// The feed's next event, waiting for a write when it has read every
    /// one; `None` once it ended.
    async fn next(&mut self) -> Option<Result<Event, WorldError>> {
        loop {
            if let Some(item) = self.ready.pop_front() {
                return Some(item);
            }
            if self.ended {
                return None;
            }
            let mark = self.storage.mark(self.run_id.as_str());
            let read = self.storage.read(|database| {
                database.events_after(self.run_id.as_str(), self.after, FEED_PAGE)
            });
            match read {
                Ok(events) if events.is_empty() => {
                    let forever = tokio::time::Instant::now() + Duration::from_secs(86_400);
                    self.storage.wait_change(mark, forever).await;
                }
                Ok(events) => {
                    for event in events {
                        if let Some(slot) = event.event_id.slot() {
                            self.after = slot;
                        }
                        if event.kind.event_type() == EventType::HookReceived
                            && event.resume_id.is_some()
                        {
                            self.end(format!(
                                "Live run event feed of {} stopped at a hook resume (slot {}), which its wake delivers",
                                self.run_id.as_str(),
                                self.after
                            ));
                            break;
                        }
                        self.ready.push_back(Ok(event));
                    }
                }
                Err(error) => self.end(error.to_string()),
            }
        }
    }

    /// Ends the feed after what is ready, with an error.
    fn end(&mut self, message: String) {
        self.ended = true;
        self.ready
            .push_back(Err(world_error(WorldErrorCode::Internal, message)));
    }
}
