//! The Local World: runs stored on disk, in the database the Workflow SDK's
//! Local World (`@workflow/world-local`) keeps, so its CLI and web UI read
//! them.
//!
//! [`LocalWorld`] stores every run in `world.db` in its data directory and
//! decides each write in a SQLite transaction, as world-local does, so
//! processes may share a data directory. Its queue is in memory and
//! delivers to this process: opening a data directory releases the steps an
//! earlier process owned and left running, and queues every run of its tag
//! that has not ended again, with a wake for each of their open waits, as
//! world-local does after a restart. Only one process should run workflows
//! on a data directory and tag at a time.
//!
//! ```ignore
//! let world = workflow::local::LocalWorld::open_default()?;
//! let worker = workflow::Worker::new(world);
//! worker.run().await;
//! ```

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use workflow_native_core::protocol::entities::Hook;
use workflow_native_core::protocol::world::{
    Capabilities, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use workflow_native_world_local::LocalWorld as Store;

pub use workflow_native_world_local::Config;

use crate::Error;
use crate::queue::MemoryQueue;
use crate::runtime::now;
use crate::world::{BoxFuture, Received, World, world_error};

/// A World stored in a data directory. Clones share it.
#[derive(Clone)]
pub struct LocalWorld {
    inner: Arc<Inner>,
    queue: MemoryQueue,
}

struct Inner {
    dir: PathBuf,
    capabilities: Capabilities,
    store: Mutex<Store>,
}

impl LocalWorld {
    /// Opens the data directory world-local's environment names
    /// (`WORKFLOW_LOCAL_DATA_DIR`, or `.workflow-data`), with its limits
    /// and spec version from the environment too.
    pub fn open_default() -> Result<Self, Error> {
        Self::open_with(Config::from_env())
    }

    /// Opens a data directory, creating it and its database when missing.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, Error> {
        Self::open_with(Config {
            data_dir: dir.as_ref().to_path_buf(),
            ..Config::from_env()
        })
    }

    /// Opens a data directory as `config` sets it up, and queues the runs a
    /// restart left behind.
    pub fn open_with(config: Config) -> Result<Self, Error> {
        let dir = config.data_dir.clone();
        let mut store = Store::open(config, now()).map_err(local_error)?;
        let queue = MemoryQueue::default();
        for message in store.recovery(now()).map_err(local_error)? {
            queue.enqueue(message);
        }
        Ok(LocalWorld {
            inner: Arc::new(Inner {
                dir,
                capabilities: store.capabilities(),
                store: Mutex::new(store),
            }),
            queue,
        })
    }

    /// The data directory.
    pub fn data_dir(&self) -> &Path {
        &self.inner.dir
    }

    /// Stops delivering messages: the worker's `run` returns once the
    /// messages it holds are done.
    pub fn close(&self) {
        self.queue.close();
    }

    fn store(&self) -> std::sync::MutexGuard<'_, Store> {
        self.inner
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl World for LocalWorld {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities.clone()
    }

    fn call(&self, call: WorldCall) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
        let result = match call {
            WorldCall::Queue(message) => Ok(WorldResult::Queued(self.queue.enqueue(*message))),
            WorldCall::QueueBatch { items } => Ok(WorldResult::QueuedBatch(
                items
                    .into_iter()
                    .map(|message| Ok(self.queue.enqueue(message)))
                    .collect(),
            )),
            WorldCall::EncryptionKey { .. } => Ok(WorldResult::EncryptionKey(None)),
            call => self.store().call(now(), call),
        };
        Box::pin(std::future::ready(result))
    }

    fn hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Hook, WorldError>> {
        let hook = match self.store().hook_by_token(token) {
            Ok(Some(hook)) => Ok(hook),
            Ok(None) => Err(world_error(
                WorldErrorCode::NotFound,
                format!("Hook with token {token} not found"),
            )),
            Err(error) => Err(world_error(WorldErrorCode::Internal, error.to_string())),
        };
        Box::pin(std::future::ready(hook))
    }

    fn receive(&self) -> BoxFuture<'_, Option<Received>> {
        Box::pin(self.queue.receive())
    }
}

fn local_error(error: workflow_native_world_local::Error) -> Error {
    Error::new(error.to_string())
}
