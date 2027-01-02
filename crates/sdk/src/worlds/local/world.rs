//! The Local World: its storage, served in process, and its queue.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::Config;
use super::db::{self, DEFAULT_QUEUE_CONCURRENCY, Storage, TempDir, flag};
use super::queue_auth::QueueKey;
use crate::Error;
use crate::queue::{FlowRoute, MemoryQueue, QueueConfig, Target};
use crate::worlds::urls::{delivery_base_url, localhost_url, public_url};
use crate::worlds::{
    BoundExecutor, BoxFuture, Events, Executor, Features, Hooks, QueueInput, QueueResult, Runs,
    Runtime, Steps, Streamer, Streams, World, WorldCapabilities, WorldError, env,
};

/// A World stored in a data directory. Clones share it.
#[derive(Clone)]
pub struct LocalWorld {
    inner: Arc<Inner>,
    storage: Storage,
    queue: MemoryQueue,
}

struct Inner {
    dir: PathBuf,
    capabilities: WorldCapabilities,
    spec_version: u32,
    analytics: bool,
    public_url: String,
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
        // The World its own deliveries run on lives as long as its queue, so
        // it doesn't keep the directory.
        world.storage.temporary = Some(Arc::new(TempDir(dir)));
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
        let storage = Storage::open(&config).map_err(local_error)?;
        let spec_version = env::spec_version(storage.capabilities().minted_spec_version())?;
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
            let messages = storage.read(|database| database.recovery(storage.now()));
            for message in messages.map_err(local_error)? {
                queue
                    .enqueue(message)
                    .map_err(crate::client::world_failure)?;
            }
        }
        let world = LocalWorld {
            inner: Arc::new(Inner {
                dir: storage.config.data_dir.clone(),
                capabilities: WorldCapabilities {
                    // The queue delivers a run's orchestrator messages one
                    // at a time.
                    max_concurrency: true,
                    ..storage.capabilities()
                },
                spec_version,
                analytics: config
                    .analytics
                    .unwrap_or_else(|| flag("WORKFLOW_LOCAL_ANALYTICS")),
                public_url,
            }),
            storage,
            queue,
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

    fn storage(&self) -> &Storage {
        &self.storage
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

    fn transactions(&self) -> Option<&dyn crate::worlds::Transactions> {
        Some(self.storage())
    }

    fn features(&self) -> Features {
        Features {
            analytics: self.inner.analytics,
            set_attributes: true,
            delete_data: true,
            create_batch: true,
            get_many: true,
            events_feed: true,
            ..Features::default()
        }
    }

    fn analytics(&self) -> Option<&dyn crate::worlds::Analytics> {
        self.inner.analytics.then_some(self.storage() as _)
    }
}

impl crate::worlds::Queue for LocalWorld {
    /// The deployment runs are recorded with, `dpl_local@<version>`. A run
    /// whose creation was lost is created from its message only when that
    /// names a deployment.
    fn get_deployment_id(&self) -> String {
        concat!("dpl_local@", env!("CARGO_PKG_VERSION")).to_owned()
    }

    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>> {
        Box::pin(async move { self.queue.enqueue(input) })
    }
}

impl crate::worlds::Storage for LocalWorld {
    fn runs(&self) -> &dyn Runs {
        self.storage()
    }

    fn steps(&self) -> &dyn Steps {
        self.storage()
    }

    fn events(&self) -> &dyn Events {
        self.storage()
    }

    fn hooks(&self) -> &dyn Hooks {
        self.storage()
    }
}

impl Streamer for LocalWorld {
    fn streams(&self) -> &dyn Streams {
        self.storage()
    }
}

fn local_error(error: db::Error) -> Error {
    Error::new(error.to_string())
}
