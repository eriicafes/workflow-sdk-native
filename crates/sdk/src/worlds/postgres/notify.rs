//! What the World's processes tell each other with `NOTIFY`: stream chunks,
//! runs' events and ends, and jobs.

use super::connection::Connector;
use super::queries::DatabaseError;
use super::retention::STREAM_TOPIC;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_postgres::AsyncMessage;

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
    /// The task that listens, without which nothing is announced.
    task: Option<tokio::task::AbortHandle>,
}

impl Notifications {
    /// Listens on a connection of its own, which a background task keeps
    /// open, reconnecting when it is lost, until every clone is dropped or
    /// [`stop`](Self::stop) ends it.
    pub(super) fn start(connector: Connector) -> Self {
        let (sender, _) = broadcast::channel(4096);
        let mut notifications = Notifications {
            sender: Arc::new(sender),
            listening: Default::default(),
            task: None,
        };
        let weak = Arc::downgrade(&notifications.sender);
        let listening = notifications.listening.clone();
        let open = move || weak.upgrade();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let task = handle.spawn(async move {
                while open().is_some() {
                    let result = listen(&connector, &open, &listening).await;
                    listening.store(false, std::sync::atomic::Ordering::SeqCst);
                    if let Some(sender) = open() {
                        let _ = sender.send(Note::Lost);
                    }
                    if open().is_none() {
                        return;
                    }
                    let error = result.err().map(|error| error.to_string());
                    tracing::debug!(error, "[world-postgres] LISTEN ended, reconnecting");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            });
            notifications.task = Some(task.abort_handle());
        }
        notifications
    }

    /// Closes the connection. What waits for an announcement polls instead.
    pub(super) fn stop(&self) {
        let Some(task) = &self.task else {
            return;
        };
        task.abort();
        self.listening
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let _ = self.sender.send(Note::Lost);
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

/// Listens until the connection fails or the World is dropped.
async fn listen(
    connector: &Connector,
    open: &impl Fn() -> Option<Arc<broadcast::Sender<Note>>>,
    listening: &std::sync::atomic::AtomicBool,
) -> Result<(), DatabaseError> {
    let (client, mut messages) = connector.connect().await?;
    let topics = [STREAM_TOPIC, RUN_EVENTS_TOPIC, RUN_STATUS_TOPIC, JOBS_TOPIC];
    let sql = topics.map(|topic| format!("LISTEN {}", super::schema::ident(topic)));
    let sql = sql.join(";");
    // The connection makes progress only while its messages are polled, which
    // the answer to `LISTEN` needs too.
    let mut started = std::pin::pin!(client.batch_execute(&sql));
    let mut waiting = true;
    let mut check = tokio::time::interval(LISTENER_CHECK_INTERVAL);
    loop {
        let message = tokio::select! {
            result = &mut started, if waiting => {
                result?;
                waiting = false;
                listening.store(true, std::sync::atomic::Ordering::SeqCst);
                if let Some(sender) = open() {
                    let _ = sender.send(Note::Listening);
                }
                continue;
            }
            message = std::future::poll_fn(|cx| messages.poll_message(cx)) => message,
            _ = check.tick() => {
                if open().is_none() {
                    return Ok(());
                }
                continue;
            }
        };
        let notification = match message {
            Some(Ok(AsyncMessage::Notification(notification))) => notification,
            Some(Ok(_)) => continue,
            Some(Err(error)) => return Err(error.into()),
            None => return Ok(()),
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
