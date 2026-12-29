//! What waits on runs over the World's listening connection, as
//! world-postgres's `run-status.ts` and `run-events.ts` do:
//! `runs.waitForTerminalStatus`, woken by the `NOTIFY` a run's end sends,
//! and `events.subscribe`, a live feed of a run's events, read again on
//! each `NOTIFY` of its run's committed writes.
//!
//! Announcements are signals only: a waiter reads the run, and a feed reads
//! the log, so a duplicated, merged or lost announcement changes nothing
//! but how soon it is noticed. A wait reads the run again every second
//! besides, in case an announcement was lost.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use tokio::sync::{broadcast, mpsc};
use workflow_sdk_rs_protocol::client::{PaginationOptions, SortOrder};
use workflow_sdk_rs_protocol::entities::Run;
use workflow_sdk_rs_protocol::event::{Event, EventType};
use workflow_sdk_rs_protocol::ids::EventId;
use workflow_sdk_rs_protocol::world::{WorldError, WorldErrorCode};

use super::store::{Db, Fail};
use super::streams::{Note, Notifications};
use crate::worlds::{EventFeed, EventsSubscribeInput, RunsWaitForTerminalStatusInput, world_error};

/// How often a terminal-status wait reads the run again without an
/// announcement, as world-postgres's `RUN_STATUS_POLL_INTERVAL_MS`.
pub(super) const RUN_STATUS_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Events one read of a feed asks for.
const READ_PAGE_SIZE: u32 = 200;

/// `runs.waitForTerminalStatus`: reads the run, and while it has not ended
/// waits for its end's announcement, at most a second at a time, until the
/// timeout passes.
pub(super) async fn wait_for_terminal_status(
    db: &Db,
    notifications: &Notifications,
    input: RunsWaitForTerminalStatusInput,
) -> Result<Run, WorldError> {
    let deadline = tokio::time::Instant::now() + input.timeout;
    let mut receiver = notifications.subscribe();
    let mut run = loop {
        let run = db.get_run(&input.run_id.0).await?;
        let now = tokio::time::Instant::now();
        if run.status.is_terminal() || now >= deadline {
            break run;
        }
        let until = (now + RUN_STATUS_POLL_INTERVAL).min(deadline);
        loop {
            match tokio::time::timeout_at(until, receiver.recv()).await {
                Ok(Ok(Note::RunEnded(id))) if id == input.run_id.0 => break,
                Ok(Ok(_)) | Ok(Err(broadcast::error::RecvError::Lagged(_))) => continue,
                Ok(Err(broadcast::error::RecvError::Closed)) => {
                    tokio::time::sleep_until(until).await;
                    break;
                }
                Err(_) => break,
            }
        }
    };
    if input.resolve_data.is_none() {
        run.strip_data();
    }
    Ok(run)
}

/// The live event feeds of one World: how many are live, and how many may
/// be.
#[derive(Clone)]
pub(super) struct Feeds {
    live: Arc<AtomicUsize>,
    /// The most feeds live at once, as world-postgres caps them at half the
    /// worker's slots: a delivery lingering on its feed holds a slot. `0`
    /// turns feeds off.
    max_live: usize,
}

impl Feeds {
    /// Feeds for a worker of `concurrency` slots.
    pub(super) fn new(concurrency: usize) -> Self {
        Feeds {
            live: Default::default(),
            max_live: if concurrency < 2 { 0 } else { concurrency / 2 },
        }
    }

    /// `events.subscribe`: a feed of the run's events after `after_slot`,
    /// or `None` when feeds are off, the process holds as many as it
    /// keeps, or the listening connection is down; the reader then reads
    /// the log.
    ///
    /// On each announcement of the run, the feed reads the log from the
    /// slot after the last it delivered and delivers what continues the
    /// sequence, each slot once; a slot not committed yet stops it until a
    /// later announcement. It ends, after an error item, when the listening
    /// connection is lost, a read fails, or it reaches a hook resume
    /// another writer made, which its own wake delivers.
    pub(super) fn subscribe(
        &self,
        db: &Db,
        notifications: &Notifications,
        input: EventsSubscribeInput,
    ) -> Option<EventFeed> {
        if !notifications.listening() {
            return None;
        }
        let taken = self.live.fetch_add(1, Ordering::SeqCst);
        if taken >= self.max_live {
            self.live.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        let guard = LiveGuard(self.live.clone());
        let receiver = notifications.subscribe();
        let (sender, events) = mpsc::channel(256);
        let db = db.clone();
        tokio::spawn(async move {
            let _guard = guard;
            feed(db, receiver, sender, input).await;
        });
        Some(tokio_stream_from(events))
    }
}

/// Counts a feed live while it is held.
struct LiveGuard(Arc<AtomicUsize>);

impl Drop for LiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The stream of a channel's items.
fn tokio_stream_from(receiver: mpsc::Receiver<Result<Event, WorldError>>) -> EventFeed {
    futures_util::stream::unfold(receiver, |mut receiver| async move {
        receiver.recv().await.map(|item| (item, receiver))
    })
    .boxed()
}

/// Delivers a feed until it ends or its reader drops it.
async fn feed(
    db: Db,
    mut receiver: broadcast::Receiver<Note>,
    sender: mpsc::Sender<Result<Event, WorldError>>,
    input: EventsSubscribeInput,
) {
    let run_id = input.run_id.0.clone();
    let mut last = input.after_slot;
    // Committed before the subscription listened: read once now.
    let mut read = true;
    loop {
        if read {
            match catch_up(&db, &run_id, &mut last, &sender).await {
                Ok(true) => {}
                Ok(false) => return,
                Err(error) => {
                    let _ = sender.send(Err(error)).await;
                    return;
                }
            }
        }
        read = tokio::select! {
            () = sender.closed() => return,
            note = receiver.recv() => match note {
                Ok(Note::RunEvents(id)) => id == run_id,
                Ok(Note::Lost) | Err(broadcast::error::RecvError::Closed) => {
                    let _ = sender
                        .send(Err(lost("the World's LISTEN connection was lost")))
                        .await;
                    return;
                }
                // Announcements were dropped: read in case one was the run's.
                Err(broadcast::error::RecvError::Lagged(_)) => true,
                Ok(_) => false,
            },
        };
    }
}

/// Reads and delivers what continues the feed's slots. `false` when the
/// feed ended.
async fn catch_up(
    db: &Db,
    run_id: &str,
    last: &mut u64,
    sender: &mpsc::Sender<Result<Event, WorldError>>,
) -> Result<bool, WorldError> {
    loop {
        let pagination = PaginationOptions {
            cursor: (*last >= 1).then(|| EventId::for_slot(*last).to_string()),
            limit: Some(READ_PAGE_SIZE),
            sort_order: Some(SortOrder::Asc),
        };
        let (page, has_more) = db
            .events_page(run_id, None, &pagination, READ_PAGE_SIZE)
            .await
            .map_err(Fail::into_world)?;
        let mut contiguous = true;
        for event in page {
            let Some(slot) = event.event_id.slot() else {
                continue;
            };
            if slot <= *last {
                continue;
            }
            if slot != *last + 1 {
                contiguous = false;
                break;
            }
            if event.kind.event_type() == EventType::HookReceived && event.resume_id.is_some() {
                let _ = sender
                    .send(Err(lost(&format!(
                        "Live run event feed of {run_id} stopped at a hook resume (slot {slot}), which its wake delivers"
                    ))))
                    .await;
                return Ok(false);
            }
            *last = slot;
            if sender.send(Ok(event)).await.is_err() {
                return Ok(false);
            }
        }
        if !(contiguous && has_more) {
            return Ok(true);
        }
    }
}

/// The error that ends a feed.
fn lost(message: &str) -> WorldError {
    world_error(WorldErrorCode::Internal, message.to_owned())
}
