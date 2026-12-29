//! What the World's processes tell each other with `NOTIFY`: stream chunks,
//! runs' events and ends, and jobs.

use super::retention::STREAM_TOPIC;
use sqlx::postgres::PgListener;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;

/// How often the listening task checks that the World and its pool are
/// still open.
const LISTENER_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// The `NOTIFY` channel announcing the run of a committed event write, as
/// world-postgres's `RUN_EVENTS_TOPIC`.
pub(super) const RUN_EVENTS_TOPIC: &str = "workflow_run_events";

/// The `NOTIFY` channel announcing a run that ended, as world-postgres's
/// `RUN_STATUS_TOPIC`.
pub(super) const RUN_STATUS_TOPIC: &str = "workflow_run_status";

/// The channel Graphile Worker announces new jobs on.
pub(super) const JOBS_TOPIC: &str = "jobs:insert";

/// An announcement the World's listening connection received.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Note {
    /// A stream chunk, of the stream with this ID.
    Chunk(String),
    /// A committed event write of the run with this ID.
    RunEvents(String),
    /// The run with this ID ended.
    RunEnded(String),
    /// Graphile Worker added jobs.
    Jobs,
    /// The connection listens: announcements from now on arrive.
    Listening,
    /// The connection was lost: announcements may have been missed.
    Lost,
}

/// The announcements of the World's listening connection, which listens on
/// [`STREAM_TOPIC`], [`RUN_EVENTS_TOPIC`], [`RUN_STATUS_TOPIC`] and
/// [`JOBS_TOPIC`].
#[derive(Clone)]
pub(super) struct Notifications {
    sender: Arc<broadcast::Sender<Note>>,
    listening: Arc<std::sync::atomic::AtomicBool>,
}

impl Notifications {
    /// Listens on a connection of its own, which a background task keeps
    /// open, reconnecting when it is lost, until every clone is dropped or
    /// the pool is closed.
    pub(super) fn start(pool: &sqlx::PgPool) -> Self {
        let (sender, _) = broadcast::channel(4096);
        let notifications = Notifications {
            sender: Arc::new(sender),
            listening: Default::default(),
        };
        let weak = Arc::downgrade(&notifications.sender);
        let listening = notifications.listening.clone();
        let pool = pool.clone();
        let checked = pool.clone();
        let open = move || weak.upgrade().filter(|_| !checked.is_closed());
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                while open().is_some() {
                    let result = listen(&pool, &open, &listening).await;
                    listening.store(false, std::sync::atomic::Ordering::SeqCst);
                    if let Some(sender) = open() {
                        let _ = sender.send(Note::Lost);
                    }
                    if let Err(error) = result {
                        tracing::debug!(%error, "[world-postgres] LISTEN failed, reconnecting");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            });
        }
        notifications
    }

    /// The announcements from now on.
    pub(super) fn subscribe(&self) -> broadcast::Receiver<Note> {
        self.sender.subscribe()
    }

    /// Whether the connection listens now.
    pub(super) fn listening(&self) -> bool {
        self.listening.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Listens until the connection fails, or the World or its pool closes.
async fn listen(
    pool: &sqlx::PgPool,
    open: &impl Fn() -> Option<Arc<broadcast::Sender<Note>>>,
    listening: &std::sync::atomic::AtomicBool,
) -> Result<(), sqlx::Error> {
    let mut listener = PgListener::connect_with(pool).await?;
    listener
        .listen_all([STREAM_TOPIC, RUN_EVENTS_TOPIC, RUN_STATUS_TOPIC, JOBS_TOPIC])
        .await?;
    listening.store(true, std::sync::atomic::Ordering::SeqCst);
    if let Some(sender) = open() {
        let _ = sender.send(Note::Listening);
    }
    loop {
        let notification =
            match tokio::time::timeout(LISTENER_CHECK_INTERVAL, listener.try_recv()).await {
                Ok(Ok(Some(notification))) => notification,
                Ok(Ok(None)) => return Err(sqlx::Error::PoolClosed),
                Ok(Err(error)) => return Err(error),
                Err(_) => {
                    if open().is_none() {
                        return Ok(());
                    }
                    continue;
                }
            };
        let Some(sender) = open() else {
            return Ok(());
        };
        let payload = notification.payload();
        let note = match notification.channel() {
            STREAM_TOPIC => serde_json::from_str::<serde_json::Value>(payload)
                .ok()
                .and_then(|value| value.get("streamId")?.as_str().map(str::to_owned))
                .map(Note::Chunk),
            RUN_EVENTS_TOPIC => Some(Note::RunEvents(payload.to_owned())),
            RUN_STATUS_TOPIC => Some(Note::RunEnded(payload.to_owned())),
            JOBS_TOPIC => Some(Note::Jobs),
            _ => None,
        };
        if let Some(note) = note {
            let _ = sender.send(note);
        }
    }
}
