//! A World for tests.
//!
//! [`TestWorld`] is the [Local World](crate::local::LocalWorld) in a
//! temporary data directory, as the Workflow SDK's `@workflow/vitest` runs
//! tests on world-local, and executes its queue's messages in this
//! process:
//!
//! ```ignore
//! let world = workflow::testing::TestWorld::new(workflow::Registry::registered());
//! let client = workflow::Client::new(world.clone());
//! let run = client.start(place_order, ("order_1".into(), 100)).await?;
//! assert_eq!(run.result().await?, "charged");
//! ```

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use workflow_native_core::protocol::client::{ClientCall, ClientResult, StreamsGetChunksInput};
use workflow_native_core::protocol::entities::Hook;
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::world::{
    Capabilities, Features, WorldCall, WorldError, WorldResult,
};

use crate::local::{Config, LocalWorld};
use crate::world::{BoxFuture, Executor, World};

/// A Local World in a temporary data directory, removed once every clone
/// is dropped. Clones share the World.
#[derive(Clone)]
pub struct TestWorld {
    world: LocalWorld,
    _dir: Arc<TempDir>,
}

impl TestWorld {
    /// Returns an empty World that executes its deliveries with
    /// `executor`, on tasks of the Tokio runtime it is created or first
    /// queues a message in.
    ///
    /// # Panics
    ///
    /// When its data directory can't be created.
    pub fn new(executor: impl Executor) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "workflow-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let world = LocalWorld::open_with(Config::new(&dir), executor)
            .unwrap_or_else(|error| panic!("opening a test World in {dir:?}: {error}"));
        TestWorld {
            world,
            _dir: Arc::new(TempDir(dir)),
        }
    }

    /// Stops executing deliveries once those that are due are done.
    pub fn close(&self) {
        self.world.close();
    }

    /// Returns the chunks written to a run's stream.
    pub fn stream(&self, run_id: &str, name: &str) -> Vec<Vec<u8>> {
        let mut chunks = Vec::new();
        let mut cursor = None;
        loop {
            let page = self.world.read_chunks(StreamsGetChunksInput {
                run_id: RunId(run_id.to_owned()),
                name: name.to_owned(),
                cursor: cursor.take(),
                ..StreamsGetChunksInput::default()
            });
            let Ok(page) = page else { return chunks };
            chunks.extend(page.data.into_iter().map(|chunk| chunk.data.0));
            match page.cursor {
                Some(next) if page.has_more => cursor = Some(next),
                _ => return chunks,
            }
        }
    }
}

impl World for TestWorld {
    fn capabilities(&self) -> Capabilities {
        self.world.capabilities()
    }

    fn spec_version(&self) -> u32 {
        self.world.spec_version()
    }

    fn features(&self) -> Features {
        self.world.features()
    }

    crate::world::namespace_accessors!();
}

impl TestWorld {
    pub(crate) fn dispatch(
        &self,
        call: WorldCall,
    ) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
        self.world.dispatch(call)
    }

    pub(crate) fn dispatch_client(
        &self,
        call: ClientCall,
    ) -> BoxFuture<'_, Result<ClientResult, WorldError>> {
        self.world.dispatch_client(call)
    }

    pub(crate) fn hook_by_token(
        &self,
        input: crate::world::HooksGetByTokenInput,
    ) -> BoxFuture<'_, Result<Hook, WorldError>> {
        self.world.hook_by_token(input)
    }
}

crate::world::serve_namespaces!(TestWorld);

/// A directory removed when dropped.
struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
