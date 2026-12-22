//! The Local World: runs stored on disk, in the database the Workflow SDK's
//! `@workflow/world-local` keeps, so its CLI and web UI read them.
//!
//! [`LocalWorld`] stores every run in `world.db` in its data directory and
//! decides each write in a SQLite transaction, as world-local does, so
//! processes may share a data directory. Its queue is in memory and its
//! executor executes the deliveries in this process. Opening a data directory recovers what an
//! earlier process left, as world-local does after a restart: it releases
//! the steps left running and queues the tag's unfinished runs again. Only
//! one process should run workflows on a data directory and tag at a time.
//!
//! Its client calls read the database as world-local's do, analytics
//! included. A read of a stream's chunks that asks to wait polls the
//! database, since another process may write the stream.
//!
//! ```ignore
//! let world = workflow::worlds::local::LocalWorld::open_default(workflow::Registry::registered())?;
//! let client = workflow::Client::new(world.clone());
//! ```

mod storage;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use workflow_native_core::protocol::world::RunsGetEncryptionKeyInput;

pub use storage::Config;
use workflow_native_core::protocol::client::{ClientCall, ClientResult, StreamsGetChunksInput};
use workflow_native_core::protocol::entities::Hook;
use workflow_native_core::protocol::world::{
    Capabilities, Features, WorldCall, WorldError, WorldErrorCode, WorldResult,
};

use self::storage::Storage;
use crate::Error;
use crate::queue::MemoryQueue;
use crate::runtime::now;
use crate::worlds::{BoundExecutor, BoxFuture, Executor, QueueInput, Runtime, World, world_error};

/// The longest a read of a stream's chunks waits for one.
const MAX_STREAM_WAIT: Duration = Duration::from_secs(30);

/// How often a waiting read of a stream's chunks reads the database again.
const STREAM_POLL_INTERVAL: Duration = Duration::from_millis(100);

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
    capabilities: Capabilities,
    spec_version: u32,
    store: Mutex<Storage>,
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
    /// assert_eq!(run.result().await?, "charged");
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
            .unwrap_or_else(|error| panic!("opening a World in {dir:?}: {error}"));
        world.temporary = Some(Arc::new(TempDir(dir)));
        world
    }

    /// Opens a data directory as `config` sets it up, and queues the runs a
    /// restart left behind. The World executes its deliveries with
    /// `executor`, on tasks of the Tokio runtime it is opened or first
    /// queues a message in.
    pub fn open_with(config: Config, executor: impl Executor) -> Result<Self, Error> {
        let dir = config.data_dir.clone();
        let mut store = Storage::open(config, now()).map_err(local_error)?;
        let queue = MemoryQueue::default();
        for message in store.recovery(now()).map_err(local_error)? {
            queue.enqueue(message);
        }
        let world = LocalWorld {
            inner: Arc::new(Inner {
                dir,
                capabilities: store.capabilities(),
                spec_version: store.spec_version(),
                store: Mutex::new(store),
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

    /// Stops executing deliveries once those that are due are done.
    pub fn close(&self) {
        self.queue.close();
    }

    fn store(&self) -> std::sync::MutexGuard<'_, Storage> {
        self.inner
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Reads a page of a stream's chunks, reading again until the call's
    /// `wait` passes while there is no chunk and the stream is open.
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
            let result = self
                .store()
                .client_call(now(), ClientCall::StreamsGetChunks(input.clone()))?;
            let ClientResult::StreamChunks(page) = &result else {
                unreachable!("streams.getChunks answers a page of chunks");
            };
            let now = tokio::time::Instant::now();
            if !page.data.is_empty() || page.done || now >= deadline {
                return Ok(result);
            }
            tokio::time::sleep_until((now + STREAM_POLL_INTERVAL).min(deadline)).await;
        }
    }
}

impl World for LocalWorld {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities.clone()
    }

    fn spec_version(&self) -> u32 {
        self.inner.spec_version
    }

    fn features(&self) -> Features {
        Features {
            analytics: true,
            set_attributes: true,
            delete_data: true,
            ..Features::default()
        }
    }

    crate::worlds::namespace_accessors!();
}

impl LocalWorld {
    pub(crate) fn dispatch(
        &self,
        call: WorldCall,
    ) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
        let result = match call {
            WorldCall::Queue(message) => Ok(WorldResult::Queued(self.queue.enqueue(*message))),
            WorldCall::QueueBatch(batch) => Ok(WorldResult::QueuedBatch(
                batch
                    .items
                    .into_iter()
                    .map(|item| {
                        Ok(self.queue.enqueue(QueueInput {
                            queue_name: batch.queue_name.clone(),
                            message: item.message,
                            opts: item.opts,
                        }))
                    })
                    .collect(),
            )),
            WorldCall::RunsGetEncryptionKey(RunsGetEncryptionKeyInput { .. }) => {
                Ok(WorldResult::EncryptionKey(None))
            }
            call => self.store().call(now(), call),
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
            call => Box::pin(std::future::ready(self.store().client_call(now(), call))),
        }
    }

    pub(crate) fn hook_by_token(
        &self,
        input: crate::worlds::HooksGetByTokenInput,
    ) -> BoxFuture<'_, Result<Hook, WorldError>> {
        let token = input.token;
        let hook = match self.store().hook_by_token(&token) {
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

crate::worlds::serve_namespaces!(LocalWorld);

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
