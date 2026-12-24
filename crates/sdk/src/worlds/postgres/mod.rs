//! The Postgres World: runs stored in the tables of the Workflow SDK's
//! `@workflow/world-postgres`, and delivered by Graphile Worker jobs in its
//! shape, so its processes and this one may share a database.
//!
//! [`PostgresWorld`] decides every write with the World rules in one
//! Postgres transaction: each round of the rules' reads is one round trip
//! that takes the records' advisory locks and reads them, and the decision
//! commits in one more. Processes may share the database.
//!
//! Its queue is Graphile Worker's, through the `graphile_worker` crate:
//! each message is a job of the task `workflow_flows`, which the World's
//! worker delivers to its executor (see [`FLOWS_TASK`]). Opening the World
//! migrates its tables and Graphile Worker's, starts the worker unless
//! [`Config::skip_workers`], and queues again the runs that have not ended,
//! keyed by run, as world-postgres's `start` does. Stream chunks are
//! announced with `NOTIFY`, which reads that wait listen to.
//!
//! With [`Config::data_retention`] or [`Config::metadata_retention`] set,
//! Graphile Worker's cron runs a sweep every 5 minutes that deletes the
//! data, then the records, of runs that ended longer ago than that. A run
//! the sweep deleted refuses its late writes as an ended run does.
//!
//! The World runs lock ticks, which world-postgres doesn't: a lock call
//! that waits is answered with the tick that serves its key's queue for its
//! deployment, which the runtime arms as a job of [`FLOWS_TASK`] on the
//! lock tick queue. Each tick is one Graphile job, keyed `lock-tick:<id>`
//! in its own Graphile queue, so a tick has at most one job waiting, due
//! at the earliest time any arm asked for, and two workers never run it at
//! once. Its delivery runs `locks.tick` through the World rules, wakes the
//! runs it handed slots to, and arms the next tick while calls wait.
//!
//! With [`Config::encryption_keys`] (or `WORKFLOW_POSTGRES_ENCRYPTION_KEYS`)
//! or [`Config::get_encryption_key_for_run`], runs are encrypted with keys
//! resolved as world-postgres resolves them: see [`EncryptionKeyEntry`].
//!
//! ```ignore
//! let world = workflow::worlds::postgres::PostgresWorld::open_default(
//!     workflow::Registry::registered(),
//! )
//! .await?;
//! let client = workflow::Client::new(world.clone());
//! // ...
//! world.close().await;
//! ```
//!
//! What world-postgres does that this World does not: its per-deployment
//! tasks (`WORKFLOW_POSTGRES_DEPLOYMENT_ID`) and job prefixes
//! (`WORKFLOW_POSTGRES_JOB_PREFIX`), since Graphile Worker for Rust names
//! tasks at compile time; its invoke mode and executor lane; its run
//! delivery leases, in whose place a run's orchestrator jobs run one at a
//! time in the Graphile queue named by the run's ID, so a world-postgres
//! process sharing the database does not serialize its deliveries with
//! this one's; HTTP delivery to a flow route; and analytics.

mod client;
mod codec;
mod keys;
mod queue;
mod retention;
mod rules;
mod schema;
mod sql;
mod streams;
#[cfg(test)]
mod tests;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use graphile_worker::{Worker, WorkerOptions, WorkerUtils};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use workflow_native_core::protocol::SPEC_VERSION_LOCKS;
use workflow_native_core::protocol::client::{ClientCall, ClientResult};
use workflow_native_core::protocol::entities::Hook;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, WORKFLOW_QUEUE_PREFIX, WorkflowInvokePayload,
    workflow_queue_name,
};
use workflow_native_core::protocol::rules::{RulesCall, RulesLimits};
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_core::protocol::world::Active;
use workflow_native_core::protocol::world::{
    Capabilities, EventsGetInput, Features, RunsGetEncryptionKeyInput, RunsGetInput,
    StreamsWriteMultiInput, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use workflow_native_core::rules::errors;

use self::keys::Keys;
pub use self::keys::{
    ENCRYPTION_KEYS_ENV, EncryptionKeyEntry, EncryptionKeyFn, KeyFrom, KeyList, RootKey,
    derive_run_key, parse_encryption_keys_env,
};
use self::queue::{Delivery, FlowsJob, Jobs, RetentionSweepJob};
pub use self::queue::{FLOWS_TASK, MAX_JOB_ATTEMPTS, RETENTION_SWEEP_TASK};
use self::retention::Retention;
use self::rules::Db;
use crate::Error;
use crate::runtime::now;
use crate::worlds::{BoundExecutor, BoxFuture, Executor, Runtime, World, world_error};

/// The connection string used when the environment names none.
pub const DEFAULT_CONNECTION_STRING: &str = "postgres://world:world@localhost:5432/world";

/// The schema the World's tables are in.
pub const DEFAULT_SCHEMA: &str = "workflow";

/// The schema Graphile Worker's tables are in.
pub const DEFAULT_GRAPHILE_SCHEMA: &str = "graphile_worker";

/// The most events a run records, unless configured otherwise.
pub const DEFAULT_MAX_EVENTS: u32 = 25_000;

/// The longest a hook's token is kept past its run, in days, unless
/// configured otherwise.
pub const DEFAULT_HOOK_RETENTION_LIMIT_DAYS: f64 = 30.0;

/// The jobs the worker runs at a time, unless configured otherwise.
pub const DEFAULT_WORKER_CONCURRENCY: usize = 50;

/// The scope of rate limit and lock keys: world-postgres's job prefix.
const KEY_SCOPE: &str = "workflow_";

/// The lowest spec version `WORKFLOW_SPEC_VERSION` may set.
const SPEC_VERSION_SUPPORTS_SLOT_IDENTITY: u32 = 6;

/// The spec version an out-of-range `WORKFLOW_SPEC_VERSION` falls back to.
const SPEC_VERSION_DEFAULT_MINTED: u32 = 8;

/// How the World connects and runs.
#[derive(Clone, Debug)]
pub struct Config {
    /// The database's connection string.
    pub connection_string: String,
    /// A pool to use instead of connecting with
    /// [`connection_string`](Self::connection_string).
    pub pool: Option<PgPool>,
    /// The most connections the World's own pool opens.
    pub max_pool_size: u32,
    /// The schema of the World's tables.
    pub schema: String,
    /// The schema of Graphile Worker's tables.
    pub graphile_schema: String,
    /// The jobs the worker runs at a time.
    pub worker_concurrency: usize,
    /// How often an idle worker looks for jobs, besides being woken by
    /// Graphile Worker's notifications.
    pub poll_interval: Duration,
    /// Runs no worker: the runs this process queues are delivered by the
    /// processes with workers on the same database and schemas.
    pub skip_workers: bool,
    /// How long [`PostgresWorld::close`] waits for the deliveries running.
    pub shutdown_grace: Duration,
    /// How long the data of an ended run is kept, if not for good.
    pub data_retention: Option<Duration>,
    /// How long an ended run is kept, if not for good.
    pub metadata_retention: Option<Duration>,
    /// The spec version new runs get.
    pub spec_version: u32,
    /// The most events a run records.
    pub max_events: u32,
    /// The longest a hook's token is kept past its run, in days.
    pub hook_retention_limit_days: f64,
    /// The most calls that may wait on one lock key; a call that would wait
    /// beyond it fails with `lock_failed` reason `waitlist_full`. `None`
    /// allows the Workflow SDK's 100,000, as world-postgres does.
    pub max_lock_waiters: Option<u64>,
    /// The most concurrency a lock call may ask for; a call asking for more
    /// fails with `lock_failed` reason `concurrency_too_high`. `None` sets
    /// no maximum, as world-postgres does.
    pub max_lock_concurrency: Option<u64>,
    /// The most lock calls closed, lock key states, hooks and tokens one
    /// transaction releases when a run ends, or a lock tick closes; the
    /// World releases the rest in transactions of their own right after.
    /// `None` releases everything in the run's end, as world-postgres does.
    pub max_run_end_records: Option<u32>,
    /// Root keys for the encryption of runs' payloads, each from the time
    /// it applies. `None` falls back to `WORKFLOW_POSTGRES_ENCRYPTION_KEYS`
    /// when the World opens, as world-postgres's `encryptionKeys` does; with
    /// neither, and no
    /// [`get_encryption_key_for_run`](Self::get_encryption_key_for_run),
    /// runs are stored unencrypted. Can't be combined with
    /// `get_encryption_key_for_run`.
    pub encryption_keys: Option<Vec<EncryptionKeyEntry>>,
    /// Resolves each run's key, for key schemes
    /// [`encryption_keys`](Self::encryption_keys) doesn't cover. Can't be
    /// combined with `encryption_keys` or
    /// `WORKFLOW_POSTGRES_ENCRYPTION_KEYS`.
    pub get_encryption_key_for_run: Option<EncryptionKeyFn>,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            connection_string: DEFAULT_CONNECTION_STRING.into(),
            pool: None,
            max_pool_size: 20,
            schema: DEFAULT_SCHEMA.into(),
            graphile_schema: DEFAULT_GRAPHILE_SCHEMA.into(),
            worker_concurrency: DEFAULT_WORKER_CONCURRENCY,
            poll_interval: Duration::from_millis(500),
            skip_workers: false,
            shutdown_grace: Duration::from_millis(5000),
            data_retention: None,
            metadata_retention: None,
            spec_version: SPEC_VERSION_LOCKS,
            max_events: DEFAULT_MAX_EVENTS,
            hook_retention_limit_days: DEFAULT_HOOK_RETENTION_LIMIT_DAYS,
            max_lock_waiters: None,
            max_lock_concurrency: None,
            max_run_end_records: None,
            encryption_keys: None,
            get_encryption_key_for_run: None,
        }
    }
}

impl Config {
    /// The configuration world-postgres reads from the environment:
    /// `WORKFLOW_POSTGRES_URL` (or `DATABASE_URL`),
    /// `WORKFLOW_POSTGRES_MAX_POOL_SIZE`,
    /// `WORKFLOW_POSTGRES_WORKER_CONCURRENCY`,
    /// `WORKFLOW_POSTGRES_POLL_INTERVAL_MS`, `WORKFLOW_POSTGRES_SKIP_WORKERS`
    /// (`1`), `WORKFLOW_POSTGRES_SHUTDOWN_GRACE_MS`,
    /// `WORKFLOW_POSTGRES_DATA_RETENTION_DAYS`,
    /// `WORKFLOW_POSTGRES_METADATA_RETENTION_DAYS`,
    /// `WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS`, `WORKFLOW_SPEC_VERSION`
    /// and `WORKFLOW_MAX_EVENTS`. A retention that is not a positive number
    /// of days is an error, as in world-postgres.
    /// `WORKFLOW_POSTGRES_ENCRYPTION_KEYS` is read when the World opens,
    /// unless [`Config::encryption_keys`] is set.
    pub fn from_env() -> Result<Self, Error> {
        let var = |name: &str| {
            std::env::var(name)
                .ok()
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        let number = |name: &str| var(name).and_then(|value| value.parse::<u64>().ok());
        let retention = |name: &str| -> Result<Option<Duration>, Error> {
            let Some(raw) = var(name) else {
                return Ok(None);
            };
            match raw.parse::<f64>() {
                Ok(days) if days.is_finite() && days > 0.0 => {
                    Ok(Some(Duration::from_secs_f64(days * 86_400.0)))
                }
                _ => Err(Error::new(format!(
                    "{name} must be a positive number of days, got {raw:?}. Leave it unset to keep finished runs."
                ))),
            }
        };
        let defaults = Config::default();
        Ok(Config {
            connection_string: var("WORKFLOW_POSTGRES_URL")
                .or_else(|| var("DATABASE_URL"))
                .unwrap_or(defaults.connection_string),
            max_pool_size: number("WORKFLOW_POSTGRES_MAX_POOL_SIZE")
                .filter(|size| *size > 0)
                .map_or(defaults.max_pool_size, |size| size as u32),
            worker_concurrency: number("WORKFLOW_POSTGRES_WORKER_CONCURRENCY")
                .filter(|size| *size > 0)
                .map_or(defaults.worker_concurrency, |size| size as usize),
            poll_interval: number("WORKFLOW_POSTGRES_POLL_INTERVAL_MS")
                .filter(|ms| *ms > 0)
                .map_or(defaults.poll_interval, Duration::from_millis),
            skip_workers: var("WORKFLOW_POSTGRES_SKIP_WORKERS").as_deref() == Some("1"),
            shutdown_grace: number("WORKFLOW_POSTGRES_SHUTDOWN_GRACE_MS")
                .map_or(defaults.shutdown_grace, Duration::from_millis),
            data_retention: retention("WORKFLOW_POSTGRES_DATA_RETENTION_DAYS")?,
            metadata_retention: retention("WORKFLOW_POSTGRES_METADATA_RETENTION_DAYS")?,
            spec_version: var("WORKFLOW_SPEC_VERSION").map_or(defaults.spec_version, |value| {
                value
                    .parse()
                    .ok()
                    .filter(|version| {
                        (SPEC_VERSION_SUPPORTS_SLOT_IDENTITY..=SPEC_VERSION_LOCKS).contains(version)
                    })
                    .unwrap_or(SPEC_VERSION_DEFAULT_MINTED)
            }),
            max_events: number("WORKFLOW_MAX_EVENTS")
                .filter(|max| *max > 0 && *max <= u64::from(u32::MAX))
                .map_or(defaults.max_events, |max| max as u32),
            hook_retention_limit_days: var("WORKFLOW_POSTGRES_HOOK_RETENTION_LIMIT_DAYS")
                .and_then(|value| value.parse().ok())
                .filter(|days: &f64| days.is_finite() && *days >= 0.0)
                .unwrap_or(defaults.hook_retention_limit_days),
            ..defaults
        })
    }
}

/// The World's storage: its database, and the listening connection its
/// stream reads wait on.
#[derive(Clone)]
pub(crate) struct Storage {
    db: Db,
    notifications: streams::Notifications,
    retention: Retention,
    keys: Keys,
}

impl Storage {
    /// Connects to the database `config` names and migrates the World's
    /// tables.
    async fn connect(config: &Config) -> Result<Self, Error> {
        // Before anything connects, so a bad key list fails fast.
        let keys = Keys::configure(
            config.encryption_keys.as_deref(),
            config.get_encryption_key_for_run.as_ref(),
        )?;
        let pool = match &config.pool {
            Some(pool) => pool.clone(),
            None => PgPoolOptions::new()
                .max_connections(config.max_pool_size)
                .connect(&config.connection_string)
                .await
                .map_err(|error| Error::new(format!("world-postgres: connecting: {error}")))?,
        };
        schema::migrate(&pool, &config.schema)
            .await
            .map_err(|error| Error::new(format!("world-postgres: migrating: {error}")))?;
        let retention = Retention {
            data_ms: config.data_retention.map(|d| d.as_millis() as u64),
            metadata_ms: config.metadata_retention.map(|d| d.as_millis() as u64),
        };
        Ok(Storage {
            notifications: streams::Notifications::start(&pool),
            db: Db {
                pool,
                schema: config.schema.clone(),
                scope: KEY_SCOPE.into(),
                limits: RulesLimits {
                    max_events: config.max_events,
                    hook_retention_days: config.hook_retention_limit_days,
                    max_lock_waiters: config.max_lock_waiters,
                    max_lock_concurrency: config.max_lock_concurrency,
                    max_run_end_records: config.max_run_end_records,
                    // The sweep deletes the data of runs that ended
                    // `dataRetention` ago and stamps their `expired_at`
                    // then, as world-postgres's does, so a run's end
                    // leaves its `expired_at` unset.
                    data_retention_ms: None,
                    metadata_retention_ms: retention.metadata_ms,
                },
            },
            retention,
            keys,
        })
    }

    /// Answers a World call made when the World's clock reads `now`, other
    /// than the queue's.
    async fn call(&self, now: Timestamp, call: WorldCall) -> Result<WorldResult, WorldError> {
        match call {
            WorldCall::RunsGet(RunsGetInput { run_id }) => self
                .db
                .get_run(&run_id.0)
                .await
                .map(|run| WorldResult::Run(Box::new(run))),
            WorldCall::EventsList(input) => {
                self.db.list_events(input).await.map(WorldResult::Events)
            }
            WorldCall::EventsGet(input) => self
                .db
                .get_event(EventsGetInput { ..input })
                .await
                .map(|result| WorldResult::Event(Box::new(result))),
            WorldCall::EventsCreate(input) => {
                self.db.create(now, RulesCall::EventsCreate(input)).await
            }
            WorldCall::EventsCreateBatch(input) => {
                self.db
                    .create(now, RulesCall::EventsCreateBatch(input))
                    .await
            }
            WorldCall::LocksTick(params) => {
                self.db.tick(now, params).await.map(WorldResult::LockTick)
            }
            WorldCall::RunsGetEncryptionKey(RunsGetEncryptionKeyInput {
                run_id,
                deployment_id,
            }) => match self.keys.run_key(&run_id.0, &deployment_id).await {
                Ok(key) => Ok(WorldResult::EncryptionKey(
                    key.map(|key| Payload::from(key.to_vec())),
                )),
                Err(error) => Err(errors::internal(format!(
                    "world-postgres: resolving the encryption key of run {run_id}: {error}"
                ))),
            },
            WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
                run_id,
                name,
                chunks,
            }) => {
                streams::append(&self.db, &run_id.0, &name, &chunks, false)
                    .await
                    .map_err(rules::Fail::into_world)?;
                Ok(WorldResult::Done)
            }
            other => Err(errors::unimplemented(other.method())),
        }
    }

    /// Answers a client call made when the World's clock reads `now`.
    async fn client_call(
        &self,
        now: Timestamp,
        call: ClientCall,
    ) -> Result<ClientResult, WorldError> {
        self.db.client_call(now, &self.notifications, call).await
    }

    /// One pass of the retention sweep at `now`. The runs whose lock slots
    /// the sweep handed on are woken with `jobs`.
    async fn sweep(&self, now: Timestamp, jobs: Option<&Jobs>) -> Result<(), String> {
        let handoffs = retention::sweep(&self.db, self.retention, now).await?;
        if let Some(jobs) = jobs {
            for handoff in handoffs {
                let Some(workflow_name) = &handoff.workflow_name else {
                    continue;
                };
                let message = WorkflowInvokePayload {
                    run_id: handoff.run_id.clone(),
                    ..WorkflowInvokePayload::default()
                };
                let input = QueueInput {
                    queue_name: workflow_queue_name(WORKFLOW_QUEUE_PREFIX, workflow_name),
                    message: QueuePayload::Invoke(Box::new(message)),
                    opts: QueueOptions::default(),
                };
                if let Err(error) = jobs.queue(input, None).await {
                    tracing::warn!(run_id = %handoff.run_id, "world-postgres: waking a run a lock was handed to: {}", error.message);
                }
            }
        }
        Ok(())
    }

    /// world-postgres's startup recovery: a message for every run that has
    /// not ended, keyed `startup-recovery:<runId>` so a later start
    /// replaces it, except for runs parked on a hook or a wait with nothing
    /// due.
    async fn recover(&self, jobs: &Jobs) -> Result<(), Error> {
        let mut sql = self.db.sql();
        sql.push("SELECT r.id, r.name, r.spec_version FROM workflow.workflow_runs r WHERE r.status IN ('pending', 'running') AND NOT (r.status = 'running' AND r.spec_version > 1 AND (EXISTS (SELECT 1 FROM workflow.workflow_hooks h WHERE h.run_id = r.id) OR EXISTS (SELECT 1 FROM workflow.workflow_waits w WHERE w.run_id = r.id AND w.status = 'waiting')) AND NOT EXISTS (SELECT 1 FROM workflow.workflow_steps s WHERE s.run_id = r.id AND s.status IN ('pending', 'running')) AND NOT EXISTS (SELECT 1 FROM workflow.workflow_waits w WHERE w.run_id = r.id AND w.status = 'waiting' AND w.resume_at <= now())) ORDER BY r.created_at, r.id");
        let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into_string()))
            .fetch_all(&self.db.pool)
            .await
            .map_err(|error| {
                Error::new(format!("world-postgres: listing runs to recover: {error}"))
            })?;
        for row in rows {
            use sqlx::Row;
            let run_id: String = row.try_get(0).unwrap_or_default();
            let name: String = row.try_get(1).unwrap_or_default();
            let spec_version: Option<i32> = row.try_get(2).ok();
            let message = WorkflowInvokePayload {
                run_id: workflow_native_core::protocol::ids::RunId(run_id.clone()),
                run_spec_version: spec_version.unwrap_or(0).max(0) as u32,
                ..WorkflowInvokePayload::default()
            };
            let input = QueueInput {
                queue_name: workflow_queue_name(WORKFLOW_QUEUE_PREFIX, &name),
                message: QueuePayload::Invoke(Box::new(message)),
                opts: QueueOptions::default(),
            };
            if let Err(error) = jobs
                .queue(input, Some(format!("startup-recovery:{run_id}")))
                .await
            {
                tracing::warn!(
                    run_id,
                    "[world-postgres] Failed to re-enqueue run: {}",
                    error.message
                );
            }
        }
        Ok(())
    }
}

/// A World stored in Postgres. Clones share it.
#[derive(Clone)]
pub struct PostgresWorld {
    inner: Arc<Inner>,
}

struct Inner {
    storage: Storage,
    jobs: Jobs,
    capabilities: Capabilities,
    spec_version: u32,
    shutdown_grace: Duration,
    worker: Mutex<Option<(Arc<Worker>, tokio::task::JoinHandle<()>)>>,
}

impl PostgresWorld {
    /// Opens the World [`Config::from_env`] configures.
    pub async fn open_default(executor: impl Executor) -> Result<Self, Error> {
        Self::open(Config::from_env()?, executor).await
    }

    /// Opens a World on the database `config` names: migrates its tables
    /// and Graphile Worker's, starts the worker that executes its
    /// deliveries with `executor` unless [`Config::skip_workers`], and
    /// queues again the runs that have not ended.
    pub async fn open(config: Config, executor: impl Executor) -> Result<Self, Error> {
        let storage = Storage::connect(&config).await?;
        let pool = storage.db.pool.clone();
        let utils = WorkerUtils::new(pool.clone(), config.graphile_schema.as_str());
        utils.migrate().await.map_err(|error| {
            Error::new(format!(
                "world-postgres: migrating Graphile Worker: {error}"
            ))
        })?;
        let jobs = Jobs {
            utils: Arc::new(utils),
            pool: pool.clone(),
            graphile_schema: config.graphile_schema.clone(),
        };
        let world = PostgresWorld {
            inner: Arc::new(Inner {
                capabilities: Capabilities {
                    hook_retention: Some(Active { active: true }),
                    atomic_start_hook: Some(Active { active: true }),
                    in_band_fence: true,
                    consumed_through: true,
                    batch_outcome_barrier: true,
                    rate_limits: true,
                    locks: true,
                    lock_ticks: true,
                    hook_resume_dedup: true,
                    hook_force_claim: true,
                    ..Capabilities::default()
                },
                spec_version: config.spec_version,
                shutdown_grace: config.shutdown_grace,
                storage,
                jobs: jobs.clone(),
                worker: Mutex::new(None),
            }),
        };
        if config.skip_workers {
            crate::client::set_default_world(Arc::new(world.clone()), false);
            return Ok(world);
        }
        let retained = config.data_retention.is_some() || config.metadata_retention.is_some();
        let sweep = retained.then(|| world.inner.storage.clone());
        let delivery = Delivery {
            executor: BoundExecutor::new(executor, Runtime::new(world.clone())),
            jobs: jobs.clone(),
            sweep,
        };
        let mut options = WorkerOptions::default()
            .pg_pool(pool)
            .schema(config.graphile_schema.as_str())
            .concurrency(config.worker_concurrency.max(1))
            .poll_interval(config.poll_interval)
            .listen_os_shutdown_signals(false)
            .shutdown_grace_period(config.shutdown_grace)
            .define_job::<FlowsJob>()
            .add_extension(delivery);
        if retained {
            options = options
                .define_job::<RetentionSweepJob>()
                .with_cron(queue::RETENTION_SWEEP_CRONTAB)
                .map_err(|error| {
                    Error::new(format!("world-postgres: the sweep's crontab: {error}"))
                })?;
        }
        let worker = Arc::new(options.init().await.map_err(|error| {
            Error::new(format!("world-postgres: starting the worker: {error}"))
        })?);
        let running = worker.clone();
        let handle = tokio::spawn(async move {
            if let Err(error) = running.run().await {
                tracing::error!("world-postgres: the worker stopped: {error}");
            }
        });
        *world.lock_worker() = Some((worker, handle));
        world.inner.storage.recover(&jobs).await?;
        Ok(world)
    }

    fn lock_worker(
        &self,
    ) -> std::sync::MutexGuard<'_, Option<(Arc<Worker>, tokio::task::JoinHandle<()>)>> {
        self.inner
            .worker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The pool the World's tables are read and written through.
    pub fn pool(&self) -> &PgPool {
        &self.inner.storage.db.pool
    }

    /// Stops the worker, waiting up to [`Config::shutdown_grace`] for the
    /// deliveries it is running. The World still answers calls and queues
    /// messages after; other processes' workers deliver them.
    pub async fn close(&self) {
        let worker = self.lock_worker().take();
        if let Some((worker, handle)) = worker {
            worker.request_shutdown();
            let grace = self.inner.shutdown_grace + Duration::from_secs(1);
            let abort = handle.abort_handle();
            if tokio::time::timeout(grace, handle).await.is_err() {
                abort.abort();
            }
        }
    }

    /// Runs one pass of the retention sweep now, as its cron job does.
    pub async fn sweep(&self) -> Result<(), Error> {
        self.inner
            .storage
            .sweep(now(), Some(&self.inner.jobs))
            .await
            .map_err(Error::new)
    }
}

impl World for PostgresWorld {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities.clone()
    }

    fn spec_version(&self) -> u32 {
        self.inner.spec_version
    }

    fn features(&self) -> Features {
        Features {
            set_attributes: true,
            delete_data: true,
            ..Features::default()
        }
    }

    crate::worlds::namespace_accessors!();
}

impl PostgresWorld {
    pub(crate) fn dispatch(
        &self,
        call: WorldCall,
    ) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
        Box::pin(async move {
            match call {
                WorldCall::Queue(message) => self
                    .inner
                    .jobs
                    .queue(*message, None)
                    .await
                    .map(WorldResult::Queued),
                WorldCall::QueueBatch(batch) => {
                    let mut results = Vec::with_capacity(batch.items.len());
                    for item in batch.items {
                        let input = QueueInput {
                            queue_name: batch.queue_name.clone(),
                            message: item.message,
                            opts: item.opts,
                        };
                        results.push(self.inner.jobs.queue(input, None).await);
                    }
                    Ok(WorldResult::QueuedBatch(results))
                }
                call => self.inner.storage.call(now(), call).await,
            }
        })
    }

    pub(crate) fn dispatch_client(
        &self,
        call: ClientCall,
    ) -> BoxFuture<'_, Result<ClientResult, WorldError>> {
        Box::pin(self.inner.storage.client_call(now(), call))
    }

    pub(crate) fn hook_by_token(
        &self,
        input: crate::worlds::HooksGetByTokenInput,
    ) -> BoxFuture<'_, Result<Hook, WorldError>> {
        Box::pin(async move {
            let token = input.token;
            match self.inner.storage.db.hook_by_token(&token).await {
                Ok(Some(hook)) => Ok(hook),
                Ok(None) => Err(world_error(
                    WorldErrorCode::NotFound,
                    format!("Hook with token {token} not found"),
                )),
                Err(error) => Err(error.into_world()),
            }
        })
    }
}

crate::worlds::serve_namespaces!(PostgresWorld);

/// Returns the routes `world` serves at the root of the app's base URL:
/// the World Remote client routes under `options.prefix`, `/v1/workflow`
/// when empty, and its webhooks at
/// [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH). The client routes can
/// read and change every run, and are open unless `options` protect them.
#[cfg(feature = "server")]
pub fn http(world: PostgresWorld, options: crate::server::Options) -> axum::Router {
    crate::server::routes(world, options)
}

/// Returns the handler of `world`'s RPC, which answers on `http` types.
/// Mount it at `<prefix>/rpc` behind the app's own check.
pub fn rpc(world: PostgresWorld) -> crate::handlers::RpcHandler {
    crate::handlers::RpcHandler::new(world)
}

/// Returns the handler of `world`'s webhooks, which answers on `http`
/// types. Mount it at [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH)`{token}`;
/// the hook token in the URL authorizes a request.
pub fn webhook(world: PostgresWorld) -> crate::handlers::WebhookHandler {
    crate::handlers::WebhookHandler::new(world)
}

/// Returns the handler of `world`'s stream reads, which answers on `http`
/// types. Mount it at `<prefix>/runs/{runId}/streams/{name}` behind the
/// same check as the RPC, and have the RPC tell clients with
/// [`RpcHandler::stream_read`](crate::handlers::RpcHandler::stream_read).
pub fn stream_read(world: PostgresWorld) -> crate::handlers::StreamReadHandler {
    crate::handlers::StreamReadHandler::new(world)
}
