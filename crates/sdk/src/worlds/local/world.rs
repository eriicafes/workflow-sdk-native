//! The Local World: its storage, served in process, and its queue.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::watch;
use workflow_sdk_rs_core::protocol::client::{ClientCall, ClientResult, StreamsGetChunksInput};
use workflow_sdk_rs_core::protocol::entities::{Hook, Run};
use workflow_sdk_rs_core::protocol::event::{Event, EventType};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::world::{
    Features, RunsGetEncryptionKeyInput, RunsGetInput, WorldCall, WorldError, WorldErrorCode,
    WorldResult,
};

use super::Config;
use super::db::{self, DEFAULT_QUEUE_CONCURRENCY, Storage, flag};
use super::queue_auth::QueueKey;
use crate::Error;
use crate::queue::{FlowRoute, MemoryQueue, QueueConfig, Target};
use crate::worlds::streamer::deduping_write_session;
use crate::worlds::urls::{delivery_base_url, localhost_url, public_url};
use crate::worlds::{
    BoundExecutor, BoxFuture, Clock, EventFeed, EventsSubscribeInput, Executor, QueueInput,
    RunsGetManyInput, RunsWaitForTerminalStatusInput, Runtime, StreamWriteSession,
    StreamsCreateWriteSessionInput, World, WorldCapabilities, env, world_error,
};

/// The longest a read of a stream's chunks waits for one.
const MAX_STREAM_WAIT: Duration = Duration::from_secs(30);

/// How often a waiter checks the database for another process's write.
const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// The most events a live feed reads at once.
const FEED_PAGE: u64 = 100;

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
    public_url: String,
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
    /// Opens an empty World in a new temporary directory, removed once
    /// every clone is dropped, which executes its deliveries with
    /// `executor`, as the Workflow SDK's `@workflow/vitest` runs tests on world-local:
    ///
    /// ```ignore
    /// let world = workflow::worlds::local::LocalWorld::open_temp(workflow::Registry::registered());
    /// let run = workflow::start_on(&world, place_order, ("order_1".into(), 100)).await?;
    /// assert_eq!(run.return_value().await?, "charged");
    /// ```
    ///
    /// # Panics
    ///
    /// When the directory can't be created, or `executor` is a
    /// [`Registry`](crate::Registry) that holds no workflows or steps.
    pub fn open_temp(executor: impl Executor) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "workflow-local-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut world = Self::open(Config {
            data_dir: Some(dir.clone()),
            executor: Some(Arc::new(executor)),
            ..Config::default()
        })
        .unwrap_or_else(|error| panic!("failed to open the Local World in {dir:?}: {error}"));
        world.temporary = Some(Arc::new(TempDir(dir)));
        world
    }

    /// Opens a data directory as `config` sets it up, creating it and its
    /// database when missing, and queues the runs a restart left behind
    /// unless `config` turns recovery off. The World delivers with
    /// [`Config::executor`], or posts to the app's flow route without one, on
    /// tasks of the Tokio runtime it is opened or first queues a message in.
    /// An executor whose [`Executor::check`] fails is refused.
    pub fn open(config: Config) -> Result<Self, Error> {
        if let Some(executor) = &config.executor {
            executor.check()?;
        }
        let public_url = public_url(config.public_url.as_deref())?;
        let clock = config.clock.clone();
        let mut store = Storage::open(&config).map_err(local_error)?;
        let spec_version = env::spec_version(store.capabilities().minted_spec_version())?;
        let queue = MemoryQueue::new(QueueConfig {
            concurrency: config
                .queue_concurrency
                .or_else(|| env::positive("WORKFLOW_LOCAL_QUEUE_CONCURRENCY"))
                .unwrap_or(DEFAULT_QUEUE_CONCURRENCY),
            ..QueueConfig::default()
        });
        if config
            .recover_active_runs
            .unwrap_or_else(|| flag("WORKFLOW_LOCAL_RECOVER_ACTIVE_RUNS"))
        {
            for message in store.recovery(clock.timestamp()).map_err(local_error)? {
                queue
                    .enqueue(message)
                    .map_err(crate::client::world_failure)?;
            }
        }
        let world = LocalWorld {
            inner: Arc::new(Inner {
                dir: store.config.data_dir.clone(),
                capabilities: WorldCapabilities {
                    // The queue delivers a run's orchestrator messages one
                    // at a time.
                    max_concurrency: true,
                    ..store.capabilities()
                },
                spec_version,
                analytics: config
                    .analytics
                    .unwrap_or_else(|| flag("WORKFLOW_LOCAL_ANALYTICS")),
                public_url,
                clock,
                store: Mutex::new(store),
                changes: watch::channel(0).0,
            }),
            queue,
            temporary: None,
        };
        let target = match config.executor {
            Some(executor) => {
                Target::Executor(BoundExecutor::new(executor, Runtime::new(world.clone())))
            }
            None => {
                let base_url =
                    delivery_base_url(config.base_url.as_deref())?.unwrap_or_else(localhost_url);
                Target::FlowRoute(FlowRoute::new(&base_url, QueueKey::of(world.data_dir())))
            }
        };
        world.queue.serve(target);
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
    /// read from the database after each write. It ends, after an error
    /// item, at a hook resume another writer made, which its own wake
    /// delivers with the timing its latency is measured from.
    fn subscribe_events(
        &self,
        input: EventsSubscribeInput,
    ) -> BoxFuture<'_, Result<Option<EventFeed>, WorldError>> {
        let feed = Feed {
            world: self.clone(),
            run_id: input.run_id,
            after: input.after_slot,
            ready: VecDeque::new(),
            ended: false,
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

impl World for LocalWorld {
    fn capabilities(&self) -> WorldCapabilities {
        self.inner.capabilities.clone()
    }

    fn spec_version(&self) -> u32 {
        self.inner.spec_version
    }

    fn public_url(&self) -> String {
        self.inner.public_url.clone()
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
    fn store_config(&self) -> workflow_sdk_rs_core::protocol::transactions::TransactionsOptions {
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
            create_batch: true,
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

    /// `streams.createWriteSession`: a writer whose writes sent again store
    /// nothing twice.
    fn write_session(
        &self,
        input: StreamsCreateWriteSessionInput,
    ) -> Option<Box<dyn StreamWriteSession>> {
        let (world, stream) = (self.clone(), input.clone());
        let write = move |chunk_seq, chunks: Vec<Payload>| -> BoxFuture<'static, _> {
            let written = world
                .storage()
                .write_dedupe(world.now(), &stream, chunk_seq, &chunks);
            world.signal();
            Box::pin(std::future::ready(written))
        };
        Some(deduping_write_session(
            Arc::new(self.clone()),
            input,
            Box::new(write),
        ))
    }

    /// `runs.getMany`.
    fn get_many_runs(
        &self,
        input: RunsGetManyInput,
    ) -> BoxFuture<'_, Result<Vec<Option<Run>>, WorldError>> {
        let runs = self.storage().get_many_runs(&input);
        Box::pin(std::future::ready(runs))
    }

    pub(crate) fn hook_by_token(
        &self,
        input: crate::worlds::HooksGetByTokenInput,
    ) -> BoxFuture<'_, Result<Hook, WorldError>> {
        let token = input.token;
        let hook = match self.storage().hook_by_token(&token) {
            Ok(Some(hook)) => Ok(hook),
            Ok(None) => Err(crate::worlds::errors::hook_token_not_found(&token)),
            Err(error) => Err(world_error(WorldErrorCode::Internal, error.to_string())),
        };
        Box::pin(std::future::ready(hook))
    }
}

crate::worlds::serve_namespaces!(
    LocalWorld,
    write_session = write_session,
    get_many = get_many_runs,
    wait_for_terminal_status = wait_run,
    subscribe = subscribe_events
);

fn local_error(error: db::Error) -> Error {
    Error::new(error.to_string())
}

/// A directory removed when dropped.
struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
