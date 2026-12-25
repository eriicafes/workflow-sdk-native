//! The Postgres World: runs stored in the tables of the Workflow SDK's
//! `@workflow/world-postgres`, and delivered by Graphile Worker jobs in its
//! shape, so its processes and this one may share a database.
//!
//! [`PostgresWorld`] decides every write with the World rules in one
//! Postgres transaction: each round of the rules' reads is one round trip
//! that takes the records' advisory locks and reads them, and the decision
//! commits in one more. Processes may share the database.
//!
//! Its queue is Graphile Worker's: each message is a job of the task
//! `<jobPrefix>flows`, or `<jobPrefix><deploymentId>_flows` with a
//! [`Config::deployment_id`], as world-postgres names them (see
//! [`Config::flows_task`]), which the World's worker delivers to its
//! executor, or posts to the app's flow route with
//! [`Config::deliver_over_http`]. Graphile Worker for Rust names a worker's
//! tasks at compile time, so the worker claims and completes jobs with the
//! crate's queries instead, under the names the configuration makes. With
//! a deployment, each deployment's workers take only its runs' jobs, a
//! message for another deployment's run goes to that deployment's task,
//! and the World declares deployment affinity.
//!
//! Opening the World migrates its tables and Graphile Worker's and starts
//! it: starts the worker unless [`Config::skip_workers`], and queues again
//! the runs of its job prefix that have not ended, keyed by run, as
//! world-postgres's `start` does, except those parked on a hook or a wait
//! with nothing due and no delivery running. A spec 9 run's orchestrator
//! deliveries are serialized across processes by its delivery lease, and a
//! running delivery's job lock is renewed, so a crashed process's jobs are
//! delivered again after [`Config::job_lock_stale_seconds`]. Stream chunks,
//! committed event writes and runs' ends are announced with `NOTIFY`,
//! which `streams.get`, `events.subscribe` and
//! `runs.waitForTerminalStatus` listen to.
//!
//! With [`Config::data_retention`] or [`Config::metadata_retention`] set,
//! Graphile Worker's cron runs a sweep every 5 minutes that deletes the
//! data, then the records, of runs that ended longer ago than that. A run
//! the sweep deleted refuses its late writes as an ended run does.
//!
//! The World runs lock ticks, which world-postgres doesn't: a lock call
//! that waits is answered with the tick that serves its key's queue for its
//! deployment, which the runtime arms as a job of the flows task on the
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
//! The World has the `analytics` feature: run, step, event, hook and wait
//! metadata read from its tables.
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
//! What world-postgres does that this World does not: its invoke mode and
//! executor lane, which need the `invoke` capability and invocation
//! mailbox the World protocol and the runtime don't have; and the
//! migration of jobs older versions of world-postgres left in per-run
//! Graphile queues.

mod analytics;
mod client;
mod codec;
mod config;
mod feeds;
mod keys;
#[cfg(test)]
mod lease_tests;
mod leases;
mod queue;
mod retention;
mod rules;
mod runner;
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
use workflow_native_core::protocol::client::{ClientCall, ClientResult};
use workflow_native_core::protocol::entities::{Hook, Run};
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_native_core::protocol::rules::{RulesCall, RulesLimits};
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_core::protocol::world::{Active, WAIT_CONTINUATION_MAX_DELAY_MS};
use workflow_native_core::protocol::world::{
    Capabilities, EventsGetInput, Features, RunsGetEncryptionKeyInput, RunsGetInput,
    StreamsWriteMultiInput, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use workflow_native_core::rules::errors;

pub use self::config::{
    Config, DEFAULT_CONNECTION_STRING, DEFAULT_GRAPHILE_SCHEMA, DEFAULT_HOOK_RETENTION_LIMIT_DAYS,
    DEFAULT_JOB_PREFIX, DEFAULT_MAX_EVENTS, DEFAULT_RUN_LEASE_LOCK_STALE_SECONDS, DEFAULT_SCHEMA,
    DEFAULT_WORKER_CONCURRENCY, MAX_JOB_PREFIX_LENGTH, UNPINNED_DEPLOYMENT_ID, job_prefix_of,
};
use self::keys::Keys;
pub use self::keys::{
    ENCRYPTION_KEYS_ENV, EncryptionKeyEntry, EncryptionKeyFn, KeyFrom, KeyList, RootKey,
    derive_run_key, parse_encryption_keys_env,
};
use self::leases::{JobLocks, LockPolicy, RunLeases};
pub use self::queue::{
    COMPLETED_IDEMPOTENCY_CACHE_LIMIT, FLOWS_TASK, MAX_COALESCED_RERUNS, MAX_JOB_ATTEMPTS,
    RETENTION_SWEEP_TASK,
};
use self::queue::{Dedup, Delivery, Jobs, Target};
use self::retention::Retention;
use self::rules::Db;
use self::runner::{Runner, RunnerOptions};
use crate::Error;
use crate::worlds::{
    BoundExecutor, BoxFuture, EventFeed, EventsSubscribeInput, Executor, RunsGetManyInput,
    RunsWaitForTerminalStatusInput, Runtime, World, world_error,
};

/// The World's storage: its database, and the listening connection its
/// waiting reads use.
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
        let job_prefix = config.effective_job_prefix()?;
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
                scope: config.base_job_prefix().to_owned(),
                job_prefix,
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
                let (run_id, in_band) = (input.run_id.0.clone(), input.options.in_band);
                match self.db.create(now, RulesCall::EventsCreate(input)).await {
                    Err(error) if error.sentinel == "run_already_started" => {
                        let run = self.db.get_run(&run_id).await?;
                        Ok(super::started_run(run, in_band))
                    }
                    answer => answer,
                }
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
        if let Some(result) = analytics::call(&self.db, &call).await {
            return result;
        }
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
                    queue_name: workflow_queue_name(&jobs.own_prefix, workflow_name),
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

    /// The runs whose orchestrator message a worker is delivering now, of
    /// the World's own queue prefix, or `None` when the jobs can't be read.
    async fn locked_orchestrator_run_ids(&self, jobs: &Jobs) -> Option<Vec<String>> {
        use sqlx::Row;
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT payload FROM {}._private_jobs WHERE locked_at IS NOT NULL",
            schema::ident(&jobs.graphile_schema)
        )))
        .fetch_all(&self.db.pool)
        .await;
        let rows = match rows {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(
                    "[world-postgres] Could not read locked jobs; startup recovery re-enqueues every active run: {error}"
                );
                return None;
            }
        };
        let mut run_ids = std::collections::BTreeSet::new();
        for row in rows {
            let Ok(payload) = row.try_get::<serde_json::Value, _>(0) else {
                continue;
            };
            if let Some(run_id) = queue::orchestrator_run_of_job(payload, &jobs.own_prefix) {
                run_ids.insert(run_id);
            }
        }
        Some(run_ids.into_iter().collect())
    }

    /// world-postgres's startup recovery: a message for every run of the
    /// World's job prefix (or none) that has not ended, on its own queue
    /// namespace, keyed `startup-recovery:<runId>` so a later start replaces
    /// it, except for runs parked on a hook or a wait with nothing due, no
    /// wake pending and no orchestrator delivery running.
    async fn recover(&self, jobs: &Jobs, namespace: Option<&str>) -> Result<(), Error> {
        let locked = self.locked_orchestrator_run_ids(jobs).await;
        let mut sql = self.db.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_runs r WHERE r.status IN ('pending', 'running') AND (r.job_prefix = ",
            sql::run_object(false)
        ))
        .text(&self.db.job_prefix)
        .push(" OR r.job_prefix IS NULL)");
        if let Some(locked) = &locked {
            let locked: Vec<&str> = locked.iter().map(String::as_str).collect();
            sql.push(" AND (r.spec_version IS NULL OR NOT (r.status = 'running' AND NOT (r.id = ANY(")
                .text_array(&locked)
                .push(")) AND r.wake_pending = false AND r.spec_version > 1 AND (EXISTS (SELECT 1 FROM workflow.workflow_hooks h WHERE h.run_id = r.id) OR EXISTS (SELECT 1 FROM workflow.workflow_waits w WHERE w.run_id = r.id AND w.status = 'waiting')) AND NOT EXISTS (SELECT 1 FROM workflow.workflow_steps s WHERE s.run_id = r.id AND s.status IN ('pending', 'running')) AND NOT EXISTS (SELECT 1 FROM workflow.workflow_waits w WHERE w.run_id = r.id AND w.status = 'waiting' AND w.resume_at <= now())))");
        }
        sql.push(" ORDER BY r.created_at, r.id");
        let runs = self
            .db
            .objects(sql)
            .await
            .map_err(|error| {
                Error::new(format!(
                    "world-postgres: listing runs to recover: {}",
                    error.into_world().message
                ))
            })?
            .into_iter()
            .filter_map(|value| sql::run(value).ok());
        for run in runs {
            let recorded = match run.execution_context.get(crate::runs::QUEUE_NAMESPACE) {
                Some(workflow_native_core::protocol::value::Value::String(namespace))
                    if !namespace.is_empty() =>
                {
                    Some(namespace.as_str())
                }
                _ => None,
            };
            let prefix = crate::client::queue_prefix_for(recorded.or(namespace));
            let message = WorkflowInvokePayload {
                run_id: run.run_id.clone(),
                run_spec_version: run.spec_version,
                ..WorkflowInvokePayload::default()
            };
            let input = QueueInput {
                queue_name: workflow_queue_name(&prefix, &run.workflow_name),
                message: QueuePayload::Invoke(Box::new(message)),
                opts: QueueOptions::default(),
            };
            let run_id = run.run_id.0;
            if let Err(error) = jobs
                .queue(input, Some(format!("startup-recovery:{run_id}")))
                .await
            {
                tracing::warn!(
                    run_id,
                    "[world-postgres] Failed to re-enqueue run {run_id}: {}",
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
    config: Arc<Config>,
    storage: Storage,
    jobs: Jobs,
    capabilities: Capabilities,
    spec_version: u32,
    /// How deliveries reach the app, once the World is opened.
    target: Mutex<Option<Target>>,
    /// The running worker, and the Graphile Worker that runs the retention
    /// sweep's cron.
    worker: tokio::sync::Mutex<Option<Running>>,
    /// The live event feeds.
    feeds: feeds::Feeds,
    /// Whether the World closed its pool.
    closed: std::sync::atomic::AtomicBool,
}

/// A started worker.
struct Running {
    runner: Runner,
    cron: Option<(Arc<Worker>, tokio::task::JoinHandle<()>)>,
    orphans: tokio::task::JoinHandle<()>,
}

/// How often a process with workers recovers the run delivery leases whose
/// owner can no longer run, as world-postgres's orphan recovery does.
const ORPHAN_RECOVERY_INTERVAL: Duration = Duration::from_secs(60);

impl PostgresWorld {
    /// Opens the World [`Config::from_env`] configures.
    pub async fn open_default(executor: impl Executor) -> Result<Self, Error> {
        Self::open(Config::from_env()?, executor).await
    }

    /// Opens a World on the database `config` names: migrates its tables
    /// and Graphile Worker's, then [starts](Self::start) it, delivering
    /// with `executor` (or over HTTP with [`Config::deliver_over_http`]).
    pub async fn open(config: Config, executor: impl Executor) -> Result<Self, Error> {
        let world = Self::connect(config).await?;
        let target = if world.inner.config.deliver_over_http {
            Target::Http {
                client: reqwest::Client::new(),
                base_url: world.inner.config.resolved_base_url(),
            }
        } else {
            Target::Executor(BoundExecutor::new(executor, Runtime::new(world.clone())))
        };
        *lock(&world.inner.target) = Some(target);
        world.start_worker().await?;
        Ok(world)
    }

    /// Connects and migrates, without starting.
    async fn connect(config: Config) -> Result<Self, Error> {
        let flows_task = config.flows_task()?;
        let storage = Storage::connect(&config).await?;
        let pool = storage.db.pool.clone();
        let utils = WorkerUtils::new(pool.clone(), config.graphile_schema.as_str());
        utils.migrate().await.map_err(|error| {
            Error::new(format!(
                "world-postgres: migrating Graphile Worker: {error}"
            ))
        })?;
        let config = Arc::new(Config {
            // The World's own pool, which it closes, isn't the caller's.
            pool: config.pool.clone(),
            ..config
        });
        let jobs = Jobs {
            pool: pool.clone(),
            graphile_schema: config.graphile_schema.clone(),
            config: config.clone(),
            flows_task,
            own_prefix: crate::client::queue_prefix_for(config.namespace.as_deref()),
        };
        Ok(PostgresWorld {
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
                    max_concurrency: true,
                    deployment_affinity: config.deployment_id.is_some(),
                    ..Capabilities::default()
                },
                spec_version: config.spec_version,
                feeds: feeds::Feeds::new(config.worker_concurrency),
                config,
                storage,
                jobs,
                target: Mutex::new(None),
                worker: tokio::sync::Mutex::new(None),
                closed: Default::default(),
            }),
        })
    }

    /// Starts the World's worker, unless it runs or [`Config::skip_workers`]
    /// is set, then queues again the runs that have not ended, as
    /// world-postgres's `start` does. Without workers the default World is
    /// set to this one, and nothing is recovered: the processes with
    /// workers recover their runs.
    pub async fn start(&self) -> Result<(), Error> {
        self.start_worker().await
    }

    async fn start_worker(&self) -> Result<(), Error> {
        let config = self.inner.config.clone();
        if config.skip_workers {
            tracing::info!(
                "[world-postgres] skipWorkers: this process runs no workers. Its runs execute on processes with workers on the same database, jobPrefix {:?} and deploymentId {:?}.",
                config.base_job_prefix(),
                config.reported_deployment_id()
            );
            crate::client::set_default_world(Arc::new(self.clone()), false);
            return Ok(());
        }
        let mut worker = self.inner.worker.lock().await;
        if worker.is_some() {
            return Ok(());
        }
        let Some(target) = lock(&self.inner.target).clone() else {
            return Err(Error::new("world-postgres: the World has no executor"));
        };
        let pool = self.inner.storage.db.pool.clone();
        let retained = config.data_retention.is_some() || config.metadata_retention.is_some();
        let sweep_task = config.retention_sweep_task();
        let leases = RunLeases::new(pool.clone(), &config.graphile_schema, &config.schema);
        let delivery = Delivery {
            target,
            jobs: self.inner.jobs.clone(),
            sweep: retained.then(|| self.inner.storage.clone()),
            sweep_task: sweep_task.clone(),
            leases: leases.clone(),
            dedup: Arc::new(Dedup::default()),
        };
        let mut tasks = vec![self.inner.jobs.flows_task.clone()];
        if retained {
            tasks.push(sweep_task.clone());
        }
        let policy = LockPolicy::of(config.job_lock_stale_seconds);
        let runner = Runner::start(
            RunnerOptions {
                pool: pool.clone(),
                graphile_schema: config.graphile_schema.clone(),
                tasks,
                concurrency: config.worker_concurrency.max(1),
                poll_interval: config.poll_interval,
                shutdown_grace: config.shutdown_grace,
                lock_policy: policy,
                locks: JobLocks::new(pool.clone(), &config.graphile_schema, &config.schema),
                notifications: self.inner.storage.notifications.clone(),
            },
            Arc::new(move |claimed| {
                let delivery = delivery.clone();
                Box::pin(async move { delivery.run(claimed).await })
            }),
        )
        .await
        .map_err(|error| Error::new(format!("world-postgres: starting the worker: {error}")))?;
        // Graphile Worker's cron adds the sweep's jobs, which the runner
        // takes: this worker defines no task of its own.
        let cron = if retained {
            let options = WorkerOptions::default()
                .pg_pool(pool.clone())
                .schema(config.graphile_schema.as_str())
                .concurrency(1)
                .poll_interval(Duration::from_secs(3600))
                .listen_os_shutdown_signals(false)
                .with_cron(&queue::retention_sweep_crontab(&sweep_task))
                .map_err(|error| {
                    Error::new(format!("world-postgres: the sweep's crontab: {error}"))
                })?;
            let cron = Arc::new(options.init().await.map_err(|error| {
                Error::new(format!(
                    "world-postgres: starting the sweep's cron: {error}"
                ))
            })?);
            let running = cron.clone();
            let handle = tokio::spawn(async move {
                if let Err(error) = running.run().await {
                    tracing::error!("world-postgres: the sweep's cron stopped: {error}");
                }
            });
            Some((cron, handle))
        } else {
            None
        };
        let orphans = tokio::spawn(async move {
            loop {
                let jitter = Duration::from_millis(u64::from(rand_byte()) * 40);
                tokio::time::sleep(ORPHAN_RECOVERY_INTERVAL + jitter).await;
                match leases.recover_orphans().await {
                    Ok((0, _)) => {}
                    Ok((leases, jobs)) => tracing::info!(
                        "[world-postgres] Recovered {leases} orphaned run lease(s), re-adding {jobs} job(s)"
                    ),
                    Err(error) => {
                        tracing::debug!("world-postgres: recovering orphaned run leases: {error}")
                    }
                }
            }
        });
        *worker = Some(Running {
            runner,
            cron,
            orphans,
        });
        drop(worker);
        self.inner
            .storage
            .recover(&self.inner.jobs, config.namespace.as_deref())
            .await
    }

    /// The pool the World's tables are read and written through.
    pub fn pool(&self) -> &PgPool {
        &self.inner.storage.db.pool
    }

    /// The Graphile worker IDs of the worker's slots, while it runs.
    pub async fn worker_ids(&self) -> Vec<String> {
        match &*self.inner.worker.lock().await {
            Some(running) => running.runner.worker_ids().to_vec(),
            None => Vec::new(),
        }
    }

    /// Stops the worker, waiting up to [`Config::shutdown_grace`] for the
    /// deliveries it is running and failing the rest for a retry.
    pub async fn stop(&self) {
        let running = self.inner.worker.lock().await.take();
        if let Some(running) = running {
            running.orphans.abort();
            if let Some((cron, handle)) = running.cron {
                cron.request_shutdown();
                let abort = handle.abort_handle();
                if tokio::time::timeout(Duration::from_secs(5), handle)
                    .await
                    .is_err()
                {
                    abort.abort();
                }
            }
            running.runner.stop().await;
        }
    }

    /// Stops the worker as [`stop`](Self::stop) does, then closes the pool
    /// the World opened, as world-postgres's `close` does; a pool passed in
    /// [`Config::pool`] is left open. The World is not used after.
    pub async fn close(&self) {
        self.stop().await;
        if self.inner.config.pool.is_none()
            && !self
                .inner
                .closed
                .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            self.inner.storage.db.pool.close().await;
        }
    }

    /// Runs one pass of the retention sweep now, as its cron job does.
    pub async fn sweep(&self) -> Result<(), Error> {
        self.inner
            .storage
            .sweep(self.inner.config.clock.timestamp(), Some(&self.inner.jobs))
            .await
            .map_err(Error::new)
    }

    /// The configuration the World was opened with.
    pub fn config(&self) -> &Config {
        &self.inner.config
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn rand_byte() -> u8 {
    let mut byte = [0u8; 1];
    let _ = getrandom::fill(&mut byte);
    byte[0]
}

impl World for PostgresWorld {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities.clone()
    }

    fn spec_version(&self) -> u32 {
        self.inner.spec_version
    }

    fn get_deployment_id(&self) -> String {
        self.inner.config.reported_deployment_id().to_owned()
    }

    fn base_url(&self) -> String {
        self.inner.config.resolved_base_url()
    }

    fn start(&self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            PostgresWorld::start(self)
                .await
                .map_err(|error| errors::internal(error.to_string()))
        })
    }

    fn close(&self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            PostgresWorld::close(self).await;
            Ok(())
        })
    }

    crate::worlds::namespace_accessors!();
}

impl PostgresWorld {
    /// The World's features apart from its batch reads and event feed.
    fn base_features(&self) -> Features {
        Features {
            set_attributes: true,
            delete_data: true,
            analytics: true,
            // Long waits hop as the Workflow SDK's do on every World.
            max_queue_delay_ms: Some(WAIT_CONTINUATION_MAX_DELAY_MS),
            ..Features::default()
        }
    }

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
                call => {
                    let now = self.inner.config.clock.timestamp();
                    self.inner.storage.call(now, call).await
                }
            }
        })
    }

    pub(crate) fn dispatch_client(
        &self,
        call: ClientCall,
    ) -> BoxFuture<'_, Result<ClientResult, WorldError>> {
        Box::pin(
            self.inner
                .storage
                .client_call(self.inner.config.clock.timestamp(), call),
        )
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

    /// `runs.getMany`: the runs in one query, in the order asked, `None`
    /// for each that doesn't exist.
    fn get_many_runs(
        &self,
        input: RunsGetManyInput,
    ) -> BoxFuture<'_, Result<Vec<Option<Run>>, WorldError>> {
        Box::pin(self.inner.storage.db.get_many_runs(input))
    }

    /// `runs.waitForTerminalStatus`, woken by the `NOTIFY` of the run's end.
    fn wait_for_run(
        &self,
        input: RunsWaitForTerminalStatusInput,
    ) -> BoxFuture<'_, Result<Run, WorldError>> {
        Box::pin(feeds::wait_for_terminal_status(
            &self.inner.storage.db,
            &self.inner.storage.notifications,
            input,
        ))
    }

    /// `events.subscribe`: a live feed of the run's events.
    fn subscribe_events(
        &self,
        input: EventsSubscribeInput,
    ) -> BoxFuture<'_, Result<Option<EventFeed>, WorldError>> {
        let feed = self.inner.feeds.subscribe(
            &self.inner.storage.db,
            &self.inner.storage.notifications,
            input,
        );
        Box::pin(std::future::ready(Ok(feed)))
    }
}

crate::worlds::serve_namespaces!(
    PostgresWorld,
    get_many = get_many_runs,
    wait_for_terminal_status = wait_for_run,
    subscribe = subscribe_events
);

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
