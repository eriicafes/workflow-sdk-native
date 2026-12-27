//! The Local World: runs stored on disk, in the database the Workflow SDK's
//! `@workflow/world-local` keeps, so its CLI and web UI read them.
//!
//! [`LocalWorld`] stores every run in `world.db` in its data directory and
//! decides each write in a SQLite transaction, as world-local does, so
//! processes may share a data directory. Opening a data directory recovers
//! what an earlier process left, as world-local does after a restart: it
//! releases the steps left running and queues the tag's unfinished runs
//! again, on the queue namespace each run's start recorded. Only one
//! process should run workflows on a data directory and tag at a time.
//!
//! Its queue is in memory and its executor executes the deliveries in this
//! process, as world-local's queue does: at most
//! [`Config::queue_concurrency`] at once, a run's orchestrator deliveries
//! one at a time (so it declares `maxConcurrency`), failed deliveries
//! retried and a message dropped after 256 deliveries.
//! [`World::close`] stops it and waits for the deliveries running.
//!
//! There is no loopback HTTP queue and no queue auth key: the SDK's CLI and
//! web UI read and write `world.db` directly, but a resume, wake or replay
//! they make there is queued on world-local's own queue, which a Rust
//! process does not receive, so it reaches a running Rust app only once
//! the app restarts and recovers the run. Tools that go through the World
//! Remote RPC this World serves ([`rpc`]) reach the running app.
//!
//! Its client calls read the database as world-local's do, analytics
//! included unless [`Config::analytics`] turns them off. Every write the
//! World commits signals the waiters in this process:
//! `runs.waitForTerminalStatus`, a read of a stream's chunks that asks to
//! wait and the live feed of `events.subscribe` wake on it, and on another
//! process's write, which they notice from the database's data version
//! every 100 ms.
//!
//! ```ignore
//! let world = workflow::worlds::local::LocalWorld::open_default(workflow::Registry::registered())?;
//! let client = workflow::Client::new(world.clone());
//! ```

mod storage;

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub use storage::Config;
use tokio::sync::watch;
use workflow_sdk_rs_core::protocol::client::{ClientCall, ClientResult, StreamsGetChunksInput};
use workflow_sdk_rs_core::protocol::entities::{Hook, Run};
use workflow_sdk_rs_core::protocol::event::Event;
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::world::{
    Features, RunsGetEncryptionKeyInput, RunsGetInput, WorldCall, WorldError, WorldErrorCode,
    WorldResult,
};

use self::storage::Storage;
use crate::Error;
use crate::queue::{MemoryQueue, QueueConfig};
use crate::worlds::{
    BoundExecutor, BoxFuture, Clock, EventFeed, EventsSubscribeInput, Executor, QueueInput,
    RunsWaitForTerminalStatusInput, Runtime, World, WorldCapabilities, default_base_url,
    normalize_base_url, world_error,
};

/// The environment variable that sets the app's base URL when the
/// [`Config`] names none.
pub const BASE_URL_ENV: &str = "WORKFLOW_LOCAL_BASE_URL";

/// The longest a read of a stream's chunks waits for one.
const MAX_STREAM_WAIT: Duration = Duration::from_secs(30);

/// How often a waiter checks the database for another process's write.
const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// The most events a live feed reads at once.
const FEED_PAGE: u64 = 100;

/// Returns the routes `world` serves at the root of the app's base URL:
/// the World Remote client routes under `options.prefix`, `/v1/workflow`
/// when empty, and its webhooks at
/// [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH). The client routes can
/// read and change every run, and are open unless `options` protect them.
#[cfg(feature = "server")]
pub fn http(world: LocalWorld, options: crate::server::Options) -> axum::Router {
    crate::server::routes(world, options)
}

/// Returns the handler of `world`'s RPC, which answers on `http` types.
/// Mount it at `<prefix>/rpc` behind the app's own check.
pub fn rpc(world: LocalWorld) -> crate::handlers::RpcHandler {
    crate::handlers::RpcHandler::new(world)
}

/// Returns the handler of `world`'s webhooks, which answers on `http`
/// types. Mount it at [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH)`{token}`;
/// the hook token in the URL authorizes a request.
pub fn webhook(world: LocalWorld) -> crate::handlers::WebhookHandler {
    crate::handlers::WebhookHandler::new(world)
}

/// Returns the handler of `world`'s stream reads, which answers on `http`
/// types. Mount it at `<prefix>/runs/{runId}/streams/{name}` behind the
/// same check as the RPC, and have the RPC tell clients with
/// [`RpcHandler::stream_read`](crate::handlers::RpcHandler::stream_read).
pub fn stream_read(world: LocalWorld) -> crate::handlers::StreamReadHandler {
    crate::handlers::StreamReadHandler::new(world)
}

/// A World stored in a data directory. Clones share it.
#[derive(Clone)]
pub struct LocalWorld {
    inner: Arc<Inner>,
    queue: MemoryQueue,
    /// The data directory of a temporary World, removed once every clone
    /// the World's user holds is dropped.
    temporary: Option<Arc<TempDir>>,
}

struct Inner {
    dir: PathBuf,
    capabilities: WorldCapabilities,
    spec_version: u32,
    analytics: bool,
    base_url: Option<String>,
    /// The time the World decides its calls by.
    clock: Clock,
    store: Mutex<Storage>,
    /// Counts the writes this process committed, which waiters watch.
    changes: watch::Sender<u64>,
}

/// What a waiter takes before it reads, so a write made while it reads is
/// never missed.
struct Mark {
    changes: watch::Receiver<u64>,
    version: Option<i64>,
}

impl LocalWorld {
    /// Opens the data directory `WORKFLOW_LOCAL_DATA_DIR` names, or
    /// `.workflow-data`, with its limits and spec version read from the
    /// environment as world-local reads them.
    pub fn open_default(executor: impl Executor) -> Result<Self, Error> {
        Self::open_with(Config::from_env(), executor)
    }

    /// Opens a data directory, creating it and its database when missing.
    pub fn open(dir: impl AsRef<Path>, executor: impl Executor) -> Result<Self, Error> {
        let config = Config {
            data_dir: dir.as_ref().to_path_buf(),
            ..Config::from_env()
        };
        Self::open_with(config, executor)
    }

    /// Opens an empty World in a new temporary directory, removed once
    /// every clone is dropped, with the rest of its configuration read from
    /// the environment as [`open`](Self::open) reads it, as the Workflow
    /// SDK's `@workflow/vitest` runs tests on world-local:
    ///
    /// ```ignore
    /// let world = workflow::worlds::local::LocalWorld::open_temp(workflow::Registry::registered());
    /// let client = workflow::Client::new(world.clone());
    /// let run = client.start(place_order, ("order_1".into(), 100)).await?;
    /// assert_eq!(run.return_value().await?, "charged");
    /// ```
    ///
    /// # Panics
    ///
    /// When the directory can't be created.
    pub fn open_temp(executor: impl Executor) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "workflow-local-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut world = Self::open(&dir, executor)
            .unwrap_or_else(|error| panic!("failed to open the Local World in {dir:?}: {error}"));
        world.temporary = Some(Arc::new(TempDir(dir)));
        world
    }

    /// Opens a data directory as `config` sets it up, and queues the runs a
    /// restart left behind unless `config` turns recovery off. The World
    /// executes its deliveries with `executor`, on tasks of the Tokio
    /// runtime it is opened or first queues a message in.
    pub fn open_with(config: Config, executor: impl Executor) -> Result<Self, Error> {
        let dir = config.data_dir.clone();
        let base_url = config
            .base_url
            .as_deref()
            .filter(|url| !url.is_empty())
            .map(normalize_base_url)
            .transpose()?;
        let analytics = config.analytics;
        let recover = config.recover_active_runs;
        let queue = MemoryQueue::new(QueueConfig {
            concurrency: config.queue_concurrency,
            ..QueueConfig::default()
        });
        let clock = config.clock.clone();
        let mut store = Storage::open(config, clock.timestamp()).map_err(local_error)?;
        if recover {
            for message in store.recovery(clock.timestamp()).map_err(local_error)? {
                queue
                    .enqueue(message)
                    .map_err(crate::client::world_failure)?;
            }
        }
        let world = LocalWorld {
            inner: Arc::new(Inner {
                dir,
                capabilities: WorldCapabilities {
                    // The queue delivers a run's orchestrator messages one
                    // at a time.
                    max_concurrency: true,
                    ..store.capabilities()
                },
                spec_version: store.spec_version(),
                analytics,
                base_url,
                clock,
                store: Mutex::new(store),
                changes: watch::channel(0).0,
            }),
            queue,
            temporary: None,
        };
        let runtime = Runtime::new(world.clone());
        world.queue.serve(BoundExecutor::new(executor, runtime));
        Ok(world)
    }

    /// The data directory.
    pub fn data_dir(&self) -> &Path {
        &self.inner.dir
    }

    /// The time the World decides a call by.
    fn now(&self) -> Timestamp {
        self.inner.clock.timestamp()
    }

    fn storage(&self) -> std::sync::MutexGuard<'_, Storage> {
        self.inner
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Signals the waiters that a write committed.
    fn signal(&self) {
        self.inner.changes.send_modify(|count| *count += 1);
    }

    /// Takes a waiter's mark, before it reads.
    fn mark(&self) -> Mark {
        let mut changes = self.inner.changes.subscribe();
        changes.borrow_and_update();
        Mark {
            changes,
            version: self.storage().data_version().ok(),
        }
    }

    /// Waits until a write commits after `mark`, in this process or
    /// another, or `deadline` passes.
    async fn wait_change(&self, mut mark: Mark, deadline: tokio::time::Instant) {
        let mut poll = tokio::time::interval(POLL_INTERVAL);
        poll.tick().await;
        loop {
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => return,
                _ = mark.changes.changed() => return,
                _ = poll.tick() => {
                    if self.storage().data_version().ok() != mark.version {
                        return;
                    }
                }
            }
        }
    }

    /// Reads a page of a stream's chunks, reading again after each write
    /// until the call's `wait` passes while there is no chunk and the
    /// stream is open.
    async fn wait_for_chunks(
        &self,
        input: StreamsGetChunksInput,
    ) -> Result<ClientResult, WorldError> {
        let wait = input
            .wait
            .map_or(Duration::ZERO, |wait| Duration::from_millis(wait.0))
            .min(MAX_STREAM_WAIT);
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let mark = self.mark();
            let result = self
                .storage()
                .client_call(self.now(), ClientCall::StreamsGetChunks(input.clone()))?;
            let ClientResult::StreamChunks(page) = &result else {
                unreachable!("streams.getChunks answers a page of chunks");
            };
            if !page.data.is_empty() || page.done || tokio::time::Instant::now() >= deadline {
                return Ok(result);
            }
            self.wait_change(mark, deadline).await;
        }
    }

    /// `runs.waitForTerminalStatus`: reads the run again after each write
    /// until it is completed, failed or cancelled, or the timeout passes.
    fn wait_run(
        &self,
        input: RunsWaitForTerminalStatusInput,
    ) -> BoxFuture<'_, Result<Run, WorldError>> {
        Box::pin(async move {
            let deadline = tokio::time::Instant::now() + input.timeout;
            loop {
                let mark = self.mark();
                let mut run = self.read_run(&input.run_id)?;
                if run.status.is_terminal() || tokio::time::Instant::now() >= deadline {
                    if input.resolve_data.is_none() {
                        run.strip_data();
                    }
                    return Ok(run);
                }
                self.wait_change(mark, deadline).await;
            }
        })
    }

    fn read_run(&self, run_id: &RunId) -> Result<Run, WorldError> {
        let call = WorldCall::RunsGet(RunsGetInput {
            run_id: run_id.clone(),
            ..RunsGetInput::default()
        });
        match self.storage().call(self.now(), call)? {
            WorldResult::Run(run) => Ok(*run),
            _ => Err(crate::worlds::unexpected("runs.get")),
        }
    }

    /// `events.subscribe`: a live feed of the run's events after the slot,
    /// read from the database after each write.
    fn subscribe_events(
        &self,
        input: EventsSubscribeInput,
    ) -> BoxFuture<'_, Result<Option<EventFeed>, WorldError>> {
        let feed = Feed {
            world: self.clone(),
            run_id: input.run_id,
            after: input.after_slot,
            ready: VecDeque::new(),
            failed: false,
        };
        let stream = futures_util::stream::unfold(feed, |mut feed| async move {
            let event = feed.next().await?;
            Some((event, feed))
        });
        Box::pin(std::future::ready(Ok(Some(Box::pin(stream) as EventFeed))))
    }
}

/// A live feed's state.
struct Feed {
    world: LocalWorld,
    run_id: RunId,
    /// The last slot the feed read.
    after: u64,
    ready: VecDeque<Event>,
    failed: bool,
}

impl Feed {
    /// The feed's next event, waiting for a write when it has read every
    /// one; `None` once it failed.
    async fn next(&mut self) -> Option<Result<Event, WorldError>> {
        if self.failed {
            return None;
        }
        loop {
            if let Some(event) = self.ready.pop_front() {
                return Some(Ok(event));
            }
            let mark = self.world.mark();
            let read =
                self.world
                    .storage()
                    .events_after(self.run_id.as_str(), self.after, FEED_PAGE);
            match read {
                Ok(events) if events.is_empty() => {
                    let forever = tokio::time::Instant::now() + Duration::from_secs(86_400);
                    self.world.wait_change(mark, forever).await;
                }
                Ok(events) => {
                    for event in events {
                        if let Some(slot) = event.event_id.slot() {
                            self.after = slot;
                        }
                        self.ready.push_back(event);
                    }
                }
                Err(error) => {
                    self.failed = true;
                    return Some(Err(world_error(
                        WorldErrorCode::Internal,
                        error.to_string(),
                    )));
                }
            }
        }
    }
}

impl World for LocalWorld {
    fn capabilities(&self) -> WorldCapabilities {
        self.inner.capabilities.clone()
    }

    fn spec_version(&self) -> u32 {
        self.inner.spec_version
    }

    /// The configured base URL, else `WORKFLOW_LOCAL_BASE_URL` as it is
    /// now, else [`default_base_url`]'s, as world-local resolves it.
    fn base_url(&self) -> String {
        if let Some(url) = &self.inner.base_url {
            return url.clone();
        }
        match std::env::var(BASE_URL_ENV) {
            Ok(url) if !url.trim().is_empty() => match normalize_base_url(url.trim()) {
                Ok(url) => url,
                Err(error) => {
                    tracing::warn!(env = BASE_URL_ENV, %error, "ignoring the base URL");
                    default_base_url()
                }
            },
            _ => default_base_url(),
        }
    }

    /// Stops the queue: messages not yet delivered are dropped and later
    /// ones refused, as world-local's `close` drops what its in-memory
    /// queue holds. Waits for the deliveries running to end.
    fn close(&self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            self.queue.close().await;
            Ok(())
        })
    }

    fn store(&self) -> Option<&dyn crate::worlds::Store> {
        Some(self)
    }

    crate::worlds::namespace_accessors!();
}

impl crate::worlds::Queue for LocalWorld {
    /// The deployment runs are recorded with, `dpl_local@<version>`. A run
    /// whose creation was lost is created from its message only when that
    /// names a deployment.
    fn get_deployment_id(&self) -> String {
        concat!("dpl_local@", env!("CARGO_PKG_VERSION")).to_owned()
    }

    crate::worlds::queue_calls!();
}

impl crate::worlds::Store for LocalWorld {
    fn store_config(&self) -> workflow_sdk_rs_core::protocol::store::StoreConfig {
        self.storage().store_config()
    }

    /// Runs the write's transaction on the World's database, and signals
    /// the waiters once it commits.
    fn serve<'a>(
        &'a self,
        tx: &'a mut (dyn crate::worlds::StoreTransaction + Send),
    ) -> BoxFuture<'a, ()> {
        self.storage().serve(tx);
        self.signal();
        Box::pin(std::future::ready(()))
    }
}

impl LocalWorld {
    /// The World's features apart from its event feed.
    fn base_features(&self) -> Features {
        Features {
            analytics: self.inner.analytics,
            set_attributes: true,
            delete_data: true,
            ..Features::default()
        }
    }

    pub(crate) fn dispatch(
        &self,
        call: WorldCall,
    ) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
        let result = match call {
            WorldCall::Queue(message) => self.queue.enqueue(*message).map(WorldResult::Queued),
            WorldCall::QueueBatch(batch) => Ok(WorldResult::QueuedBatch(
                batch
                    .items
                    .into_iter()
                    .map(|item| {
                        self.queue.enqueue(QueueInput {
                            queue_name: batch.queue_name.clone(),
                            message: item.message,
                            opts: item.opts,
                        })
                    })
                    .collect(),
            )),
            WorldCall::RunsGetEncryptionKey(RunsGetEncryptionKeyInput { .. }) => {
                Ok(WorldResult::EncryptionKey(None))
            }
            call => {
                let writes = matches!(
                    call,
                    WorldCall::EventsCreate(_)
                        | WorldCall::EventsCreateBatch(_)
                        | WorldCall::StreamsWriteMulti(_)
                );
                // A refused write may still commit its refusal's record.
                let result = self.storage().call(self.now(), call);
                if writes {
                    self.signal();
                }
                result
            }
        };
        Box::pin(std::future::ready(result))
    }

    pub(crate) fn dispatch_client(
        &self,
        call: ClientCall,
    ) -> BoxFuture<'_, Result<ClientResult, WorldError>> {
        match call {
            ClientCall::StreamsGetChunks(input) if input.wait.is_some() => {
                Box::pin(self.wait_for_chunks(input))
            }
            call => {
                let writes = matches!(
                    call,
                    ClientCall::RunsSetAttributes(_)
                        | ClientCall::RunsDeleteDataMany(_)
                        | ClientCall::StreamsClose(_)
                );
                let result = self.storage().client_call(self.now(), call);
                if writes {
                    self.signal();
                }
                Box::pin(std::future::ready(result))
            }
        }
    }

    pub(crate) fn hook_by_token(
        &self,
        input: crate::worlds::HooksGetByTokenInput,
    ) -> BoxFuture<'_, Result<Hook, WorldError>> {
        let token = input.token;
        let hook = match self.storage().hook_by_token(&token) {
            Ok(Some(hook)) => Ok(hook),
            Ok(None) => Err(world_error(
                WorldErrorCode::NotFound,
                format!("Hook with token {token} not found"),
            )),
            Err(error) => Err(world_error(WorldErrorCode::Internal, error.to_string())),
        };
        Box::pin(std::future::ready(hook))
    }
}

crate::worlds::serve_namespaces!(
    LocalWorld,
    wait_for_terminal_status = wait_run,
    subscribe = subscribe_events
);

fn local_error(error: storage::Error) -> Error {
    Error::new(error.to_string())
}

/// A directory removed when dropped.
struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
