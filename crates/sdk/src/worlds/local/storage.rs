//! The Workflow SDK's Local World, `@workflow/world-local`: runs stored in
//! SQLite, in the database world-local keeps in its data directory, so the
//! SDK's CLI and web UI read the runs it stores.
//!
//! [`Storage`] answers the protocol's World calls the way world-local's
//! storage does. It is a Store ([`crate::worlds::Store`]): the core's
//! sessions decide each write, and each is one SQLite transaction that
//! answers their reads from its rows, appends the events they commit and
//! updates the run, step, wait, hook, rate limit and lock rows they write.
//! SQLite's write lock serializes writers, so several processes may share a
//! data directory. It holds no
//! queue: the host delivers its messages, and after a restart re-enqueues
//! the messages [`Storage::recovery`] lists.
//!
//! [`Storage::client_call`] answers the calls tools make as world-local
//! does: listings, attribute writes, data deletion, stream reads and
//! analytics.

use std::path::PathBuf;
use std::time::Duration;
use workflow_sdk_rs_protocol::world::{EventsGetInput, RunsGetInput, StreamsWriteMultiInput};

use rusqlite::{Connection, TransactionBehavior};
use workflow_sdk_rs_protocol::entities::{Hook, Run};
use workflow_sdk_rs_protocol::event::{CreateEventRequest, Event, EventKind, StepResultData};
use workflow_sdk_rs_protocol::payload::Payload;
use workflow_sdk_rs_protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_sdk_rs_protocol::rules::{RulesCall, RulesLimits};
use workflow_sdk_rs_protocol::status::{Status, WaitStatus};
use workflow_sdk_rs_protocol::store::{StoreAnswer, StoreConfig};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{
    Active, EventResult, EventsCreateInput, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use workflow_sdk_rs_protocol::{SPEC_VERSION_LEGACY, SPEC_VERSION_LOCKS};

use workflow_sdk_rs_core::rules::{self, errors};

use super::records::{Store, StoreError, StoreResult};
use super::schema::{MIGRATIONS, SCHEMA_VERSION};
use super::store::{Fail, Limits};
use super::{codec, records, store};
use crate::clock::Clock;
use crate::worlds::{StoreTransaction, WorldCapabilities};

/// The data directory world-local uses when none is set.
pub const DEFAULT_DATA_DIR: &str = ".workflow-data";

/// The environment variable that sets the data directory.
pub const DATA_DIR_ENV: &str = "WORKFLOW_LOCAL_DATA_DIR";

/// The database's file in the data directory.
pub const DATABASE_FILE_NAME: &str = "world.db";

/// The most events a run records unless `WORKFLOW_MAX_EVENTS` says
/// otherwise.
pub const DEFAULT_MAX_EVENTS: u32 = 25_000;

/// The longest a hook's token is kept past its run, unless
/// `WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS` says otherwise.
pub const DEFAULT_HOOK_RETENTION_LIMIT: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// The spec version new runs get unless `WORKFLOW_SPEC_VERSION` says
/// otherwise: world-local declares the fence, rate limits and locks.
pub const DEFAULT_SPEC_VERSION: u32 = SPEC_VERSION_LOCKS;

/// How long a write waits for another connection's lock, in milliseconds.
pub(super) const BUSY_TIMEOUT_MS: u32 = 30_000;

/// The queue's longest timer: a backstop wake of a wait due later is not
/// sent.
const MAX_TIMER_MS: i64 = 2_147_483_647;

/// The lowest spec version `WORKFLOW_SPEC_VERSION` may ask for.
const SPEC_VERSION_SUPPORTS_SLOT_IDENTITY: u32 = 6;

/// The spec version an unreadable `WORKFLOW_SPEC_VERSION` falls back to.
const SPEC_VERSION_DEFAULT_MINTED: u32 = 8;

/// The error a step released after a restart records, devalue-encoded.
const ORPHANED_STEP_ERROR: &[u8] = br#"devl[["Error",1],{"name":2,"message":3},"Error","The process running this step exited before it finished."]"#;

/// How the Local World is set up.
#[derive(Clone, Debug)]
pub struct Config {
    /// The data directory.
    pub data_dir: PathBuf,
    /// The tag the World's runs carry. A tagged World sees untagged runs and
    /// its own; an untagged World sees untagged runs only.
    pub tag: Option<String>,
    /// The spec version new runs get.
    pub spec_version: u32,
    /// The most events a run records.
    pub max_events: u32,
    /// The longest a hook's token is kept past its run.
    pub hook_retention_limit: Duration,
    /// Declares that the World's executor delivers each message to the
    /// deployment it is addressed to, such as a remote executor that posts
    /// to each deployment's flow route. Runs then replay only on the
    /// deployment they are pinned to.
    pub deployment_affinity: bool,
    /// Whether opening the World queues the runs of its tag that have not
    /// ended, which an earlier process's in-memory queue lost. Tests that
    /// start from a clean data directory may turn it off.
    pub recover_active_runs: bool,
    /// Whether the World serves the `analytics.*` calls. Off, tools list
    /// runs, steps, events and hooks from storage; run usage is still
    /// served.
    pub analytics: bool,
    /// The app's base URL, which webhook URLs are made under. Without one,
    /// the World uses `WORKFLOW_LOCAL_BASE_URL` as it reads it when asked,
    /// and otherwise [`default_base_url`](crate::worlds::default_base_url)'s.
    pub base_url: Option<String>,
    /// The most deliveries the World's queue runs at once.
    pub queue_concurrency: usize,
    /// The time the World decides its calls by, such as the time it records
    /// an event at or a lock's lease runs out by. Deliveries, the queue's timers and waiting reads keep
    /// to the system time, which a paused Tokio clock moves with the
    /// `testing` feature.
    pub clock: Clock,
}

/// The deliveries the queue runs at once unless
/// `WORKFLOW_LOCAL_QUEUE_CONCURRENCY` says otherwise.
pub const DEFAULT_QUEUE_CONCURRENCY: usize = 1000;

/// Reads a boolean setting as world-local does: `0` or `false` is off, `1`
/// or `true` on, in any case, and anything else is `default`.
fn flag(value: Option<String>, default: bool) -> bool {
    match value.map(|value| value.to_ascii_lowercase()).as_deref() {
        Some("0" | "false") => false,
        Some("1" | "true") => true,
        _ => default,
    }
}

impl Config {
    /// The default configuration for a data directory.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Config {
            data_dir: data_dir.into(),
            tag: None,
            spec_version: DEFAULT_SPEC_VERSION,
            max_events: DEFAULT_MAX_EVENTS,
            hook_retention_limit: DEFAULT_HOOK_RETENTION_LIMIT,
            deployment_affinity: false,
            recover_active_runs: true,
            analytics: true,
            base_url: None,
            queue_concurrency: DEFAULT_QUEUE_CONCURRENCY,
            clock: Clock::system(),
        }
    }

    /// The configuration world-local reads from the environment:
    /// `WORKFLOW_LOCAL_DATA_DIR`, `WORKFLOW_SPEC_VERSION`,
    /// `WORKFLOW_MAX_EVENTS`, `WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS`,
    /// `WORKFLOW_LOCAL_RECOVER_ACTIVE_RUNS`, `WORKFLOW_LOCAL_ANALYTICS` and
    /// `WORKFLOW_LOCAL_QUEUE_CONCURRENCY`. The base URL is left to
    /// `WORKFLOW_LOCAL_BASE_URL` as the World reads it when asked.
    pub fn from_env() -> Self {
        let var = |name: &str| {
            std::env::var(name)
                .ok()
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        let data_dir = var(DATA_DIR_ENV).unwrap_or_else(|| DEFAULT_DATA_DIR.into());
        Config {
            spec_version: var("WORKFLOW_SPEC_VERSION").map_or(DEFAULT_SPEC_VERSION, |value| {
                value
                    .parse()
                    .ok()
                    .filter(|version| {
                        (SPEC_VERSION_SUPPORTS_SLOT_IDENTITY..=SPEC_VERSION_LOCKS).contains(version)
                    })
                    .unwrap_or(SPEC_VERSION_DEFAULT_MINTED)
            }),
            max_events: var("WORKFLOW_MAX_EVENTS")
                .and_then(|value| value.parse().ok())
                .filter(|max| *max > 0)
                .unwrap_or(DEFAULT_MAX_EVENTS),
            hook_retention_limit: var("WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS")
                .and_then(|value| value.parse::<f64>().ok())
                .and_then(|days| Duration::try_from_secs_f64(days * 86_400.0).ok())
                .unwrap_or(DEFAULT_HOOK_RETENTION_LIMIT),
            recover_active_runs: flag(var("WORKFLOW_LOCAL_RECOVER_ACTIVE_RUNS"), true),
            analytics: flag(var("WORKFLOW_LOCAL_ANALYTICS"), true),
            queue_concurrency: var("WORKFLOW_LOCAL_QUEUE_CONCURRENCY")
                .and_then(|value| value.parse().ok())
                .filter(|concurrency| *concurrency > 0)
                .unwrap_or(DEFAULT_QUEUE_CONCURRENCY),
            ..Config::new(data_dir)
        }
    }
}

/// A database that cannot be opened, read or written.
#[derive(Debug)]
pub struct Error(String);

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "world-local: {}", self.0)
    }
}

impl std::error::Error for Error {}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Error(error.to_string())
    }
}

impl From<StoreError> for Error {
    fn from(error: StoreError) -> Self {
        Error(error.to_string())
    }
}

/// The Local World: one connection to a data directory's database.
pub struct Storage {
    pub(super) db: Connection,
    pub(super) config: Config,
    pub(super) limits: Limits,
    /// When this World opened: a step started inline before it belongs to a
    /// process that is gone.
    booted_at: Timestamp,
}

impl Storage {
    /// Opens a data directory, creating it and its database when missing,
    /// and brings the database's schema up to date. `now` is the World's
    /// clock as it opens.
    pub fn open(config: Config, now: Timestamp) -> Result<Self, Error> {
        std::fs::create_dir_all(&config.data_dir).map_err(|error| {
            Error(format!(
                "cannot create the data directory {}: {error}",
                config.data_dir.display()
            ))
        })?;
        let db = Connection::open(config.data_dir.join(DATABASE_FILE_NAME))?;
        db.execute_batch(&format!(
            "PRAGMA busy_timeout = {BUSY_TIMEOUT_MS};
             PRAGMA auto_vacuum = INCREMENTAL;
             PRAGMA journal_size_limit = 67108864;
             PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA secure_delete = ON;
             PRAGMA foreign_keys = ON;"
        ))?;
        migrate(&db)?;
        let limits = Limits {
            max_events: config.max_events,
            hook_retention_days: config.hook_retention_limit.as_secs_f64() / 86_400.0,
        };
        Ok(Storage {
            db,
            config,
            limits,
            booted_at: now,
        })
    }

    /// The spec version new runs get.
    pub fn spec_version(&self) -> u32 {
        self.config.spec_version
    }

    /// The capabilities world-local declares for its storage. The queue's,
    /// such as `maxConcurrency`, are its host's.
    pub fn capabilities(&self) -> WorldCapabilities {
        WorldCapabilities {
            hook_retention: Some(Active { active: true }),
            atomic_start_hook: Some(Active { active: true }),
            in_band_fence: true,
            consumed_through: true,
            rate_limits: true,
            locks: true,
            hook_resume_dedup: true,
            hook_force_claim: true,
            deployment_affinity: self.config.deployment_affinity,
            ..WorldCapabilities::default()
        }
    }

    /// Answers a World call made when the World's clock reads `now`. Queue
    /// calls and `runs.getEncryptionKey` are the host's: the Local World holds
    /// no queue and encrypts nothing.
    pub fn call(&mut self, now: Timestamp, call: WorldCall) -> Result<WorldResult, WorldError> {
        match call {
            WorldCall::RunsGet(RunsGetInput {
                run_id,
                resolve_data,
            }) => {
                let mut row = self
                    .store()
                    .get_run(&run_id.0)
                    .map_err(store_error)?
                    .ok_or_else(|| errors::run_not_found(&run_id.0))?;
                if resolve_data.is_none() {
                    row.run.strip_data();
                }
                Ok(WorldResult::Run(Box::new(row.run)))
            }
            WorldCall::EventsList(input) => self.list_events(input).map(WorldResult::Events),
            WorldCall::EventsGet(EventsGetInput { run_id, event_id }) => {
                let store = self.store();
                let event = match event_id.slot() {
                    Some(seq) => store.get_event_at(&run_id.0, seq).map_err(store_error)?,
                    None => None,
                };
                let event = event.ok_or_else(|| {
                    errors::world_error(
                        404,
                        "",
                        format!("Event {event_id} in run {run_id} not found"),
                    )
                })?;
                Ok(WorldResult::Event(Box::new(event_result(event))))
            }
            WorldCall::EventsCreate(input) => self.decide(now, RulesCall::EventsCreate(input)),
            WorldCall::EventsCreateBatch(input) => {
                self.decide(now, RulesCall::EventsCreateBatch(input))
            }
            WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
                run_id,
                name,
                chunks,
            }) => {
                if !chunks.is_empty() {
                    self.append_stream(now, &run_id.0, &name, &chunks, false, None)
                        .map_err(store_error)?;
                }
                Ok(WorldResult::Done)
            }
            other => Err(errors::unimplemented(other.method())),
        }
    }

    /// Up to `limit` of a run's events after the slot `after`, in log order
    /// and with their data: what a live feed of the run reads next.
    pub fn events_after(&self, run_id: &str, after: u64, limit: u64) -> Result<Vec<Event>, Error> {
        let events = self
            .store()
            .events_page(run_id, None, Some(after), false, limit)?;
        Ok(events.into_iter().map(|(_, _, event)| event).collect())
    }

    /// The database's data version, which changes when another connection
    /// commits a write: how a waiter learns of another process's writes
    /// without reading what they changed.
    pub fn data_version(&self) -> Result<i64, Error> {
        Ok(self
            .db
            .query_row("PRAGMA data_version", [], |row| row.get(0))?)
    }

    /// The live hook that holds `token`, with its run's resume context.
    pub fn hook_by_token(&self, token: &str) -> Result<Option<Hook>, Error> {
        let store = self.store();
        let Some(hook) = store.hook_by_token(token)? else {
            return Ok(None);
        };
        Ok(Some(store::with_context(&store, hook)?))
    }

    /// Prepares the runs a restart left behind, as world-local's `start`
    /// does, and returns the messages to queue. Each run of this World's own
    /// tag that has not ended has the steps an earlier process ran inline
    /// released, then gets a recovery message and, as a backstop, a wake for
    /// each open wait due within the queue's longest timer. It assumes no
    /// other process runs workflows on this data directory and tag.
    pub fn recovery(&mut self, now: Timestamp) -> Result<Vec<QueueInput>, Error> {
        let mut messages = Vec::new();
        for run in self.active_runs()? {
            self.release_orphaned_steps(now, &run)?;
            // The run's messages travel on the queue namespace its start
            // recorded, else this process's.
            let prefix = crate::runs::run_queue_prefix(&run, None);
            let wake = |message: WorkflowInvokePayload, opts: QueueOptions| QueueInput {
                queue_name: workflow_queue_name(&prefix, &run.workflow_name),
                message: QueuePayload::Invoke(Box::new(message)),
                opts: QueueOptions {
                    deployment_id: run.deployment_id.clone(),
                    spec_version: Some(run.spec_version).filter(|v| *v > 0),
                    ..opts
                },
            };
            let message = WorkflowInvokePayload {
                run_id: run.run_id.clone(),
                run_spec_version: run.spec_version,
                ..WorkflowInvokePayload::default()
            };
            let waits = self.store().waits(&run.run_id.0)?;
            messages.push(wake(
                WorkflowInvokePayload {
                    recovery: true,
                    ..message.clone()
                },
                QueueOptions::default(),
            ));
            for wait in waits {
                if wait.status != WaitStatus::Waiting {
                    continue;
                }
                let resume_at = wait.resume_at.map_or(now.0, |at| at.0);
                let Some(delay_s) = backstop_wake_delay_seconds(resume_at, now.0) else {
                    continue;
                };
                messages.push(wake(
                    message.clone(),
                    QueueOptions {
                        idempotency_key: format!(
                            "recovery-wait:{}:{}:{resume_at}",
                            run.run_id, wait.wait_id
                        ),
                        delay_seconds: Some(delay_s as f64),
                        ..QueueOptions::default()
                    },
                ));
            }
        }
        Ok(messages)
    }

    /// One `events.create` in its own transaction.
    fn create(
        &mut self,
        now: Timestamp,
        input: EventsCreateInput,
    ) -> Result<EventResult, WorldError> {
        match self.decide(now, RulesCall::EventsCreate(Box::new(input)))? {
            WorldResult::Event(result) => Ok(*result),
            _ => Err(errors::internal(
                "world-local: events.create answered without its event".into(),
            )),
        }
    }

    /// Decides a write in a call session on the World's database, a
    /// transaction per write it commits: a write refused after recording
    /// its refusal commits the record.
    pub(super) fn decide(
        &mut self,
        now: Timestamp,
        call: RulesCall,
    ) -> Result<WorldResult, WorldError> {
        crate::worlds::store::call_now(&StorageStore(std::sync::Mutex::new(self)), now, call).0
    }

    /// How the World serves as a Store: untagged or of its tag, with its
    /// limits, and without conditions, since every write reads in an
    /// immediate transaction that no other write runs beside.
    pub fn store_config(&self) -> StoreConfig {
        StoreConfig {
            tag: self.config.tag.clone(),
            limits: RulesLimits {
                max_events: self.limits.max_events,
                hook_retention_days: self.limits.hook_retention_days,
                max_lock_waiters: None,
                max_lock_concurrency: None,
                max_run_end_records: None,
                data_retention_ms: None,
                metadata_retention_ms: None,
            },
            conditions: false,
        }
    }

    /// Runs one write's Store transaction: an immediate SQLite transaction
    /// that answers the session's reads and commits what it asks to
    /// commit. A failure answers the session with it, rolled back.
    pub fn serve(&mut self, tx: &mut (dyn StoreTransaction + Send)) {
        let result = (|| -> StoreResult<bool> {
            let sqlite = self
                .db
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let store = Store {
                db: &sqlite,
                tag: self.config.tag.as_deref(),
            };
            let commit = store::serve(&store, tx)?;
            if commit {
                sqlite.commit()?;
            }
            Ok(commit)
        })();
        match result {
            Ok(true) => tx.answer(StoreAnswer::Committed),
            Ok(false) => {}
            Err(error) => tx.answer(StoreAnswer::Failed {
                error: Box::new(store_error(error)),
            }),
        }
    }

    /// Every run of this World's own tag that has not ended, oldest first.
    fn active_runs(&self) -> Result<Vec<Run>, Error> {
        let mut select = self.db.prepare(
            "SELECT doc, seq, seq_in_band FROM runs
             WHERE (tag = ?1 OR (tag IS NULL AND ?1 IS NULL)) AND status IN ('pending', 'running')
             ORDER BY created_at, run_id",
        )?;
        let rows: Vec<(String, i64, i64)> = select
            .query_map([&self.config.tag], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        rows.into_iter()
            .map(|row| Ok(records::run_row(row)?.run))
            .collect()
    }

    /// `releaseOrphanedSteps`: each orphaned step of `run` gets a
    /// `step_retrying`, so the run's next delivery dispatches it at once
    /// instead of waiting out its inline-ownership lease. A
    /// single-orchestrator run's starts carry no owner: its recovered
    /// orchestrator starts the step again on its own.
    fn release_orphaned_steps(&mut self, now: Timestamp, run: &Run) -> Result<(), Error> {
        let run_id = run.run_id.0.as_str();
        let mut orphaned = Vec::new();
        for step in self.store().steps(run_id)? {
            if step.status != Status::Running {
                continue;
            }
            let ownership = step_ownership(&self.db, run_id, &step.step_id.0)?;
            if ownership.is_orphaned(self.booted_at) {
                orphaned.push((step.step_id.0, ownership.step_name));
            }
        }
        // The run's own version, so a reader of an older run never meets an
        // event stamped above what it supports.
        let spec_version = run
            .spec_version
            .clamp(SPEC_VERSION_LEGACY, rules::SPEC_VERSION_MAX_SUPPORTED);
        for (step_id, step_name) in orphaned {
            let input = EventsCreateInput {
                run_id: run.run_id.clone(),
                event: CreateEventRequest {
                    kind: EventKind::StepRetrying(StepResultData {
                        step_name,
                        error: Some(Payload::from(ORPHANED_STEP_ERROR)),
                        ..StepResultData::default()
                    }),
                    correlation_id: step_id,
                    occurred_at: None,
                    consumed_through: None,
                    spec_version,
                },
                options: Default::default(),
            };
            // A step another process moved on meanwhile is left as it is.
            if let Err(error) = self.create(now, input)
                && error.code != WorldErrorCode::Conflict
            {
                return Err(Error(error.message));
            }
        }
        Ok(())
    }

    pub(super) fn store(&self) -> Store<'_> {
        Store {
            db: &self.db,
            tag: self.config.tag.as_deref(),
        }
    }
}

/// Brings the database's schema up to world-local's in one transaction,
/// refusing a database a newer release migrated.
fn migrate(db: &Connection) -> Result<(), Error> {
    db.execute_batch("BEGIN IMMEDIATE")?;
    let migrated = (|| {
        let version: i64 = db.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        let version = version.max(0) as usize;
        if version > SCHEMA_VERSION {
            return Err(Error(format!(
                "the workflow database has schema {version}, newer than this Local World's schema {SCHEMA_VERSION}"
            )));
        }
        for migration in &MIGRATIONS[version..] {
            db.execute_batch(migration)?;
        }
        db.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION}"))?;
        Ok(())
    })();
    match migrated {
        Ok(()) => db.execute_batch("COMMIT").map_err(Error::from),
        Err(error) => {
            let _ = db.execute_batch("ROLLBACK");
            Err(error)
        }
    }
}

/// What a step's events say about who runs it.
#[derive(Default)]
struct StepOwnership {
    /// The `ownerMessageId` of the latest `step_started`.
    owner: Option<String>,
    /// When the latest `step_started` was written.
    started_at: Option<Timestamp>,
    step_name: String,
    retried: bool,
    finished: bool,
}

impl StepOwnership {
    /// `isOrphaned`: started inline by a process that is gone, and neither
    /// retried nor finished since.
    fn is_orphaned(&self, booted_at: Timestamp) -> bool {
        self.owner.is_some()
            && !self.retried
            && !self.finished
            && self.started_at.is_some_and(|at| at < booted_at)
    }
}

/// Reads a step's events in log order into its [`StepOwnership`]. The
/// owner is read from the stored document, since the protocol's events don't
/// carry it.
fn step_ownership(db: &Connection, run_id: &str, step_id: &str) -> Result<StepOwnership, Error> {
    let mut select = db.prepare_cached(
        "SELECT event_type, doc FROM events INDEXED BY events_by_correlation
         WHERE run_id = ? AND correlation_id = ? ORDER BY seq",
    )?;
    let rows: Vec<(String, String)> = select
        .query_map([run_id, step_id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut step = StepOwnership::default();
    for (event_type, doc) in rows {
        let value = codec::decode(&doc).map_err(|error| Error(error.to_string()))?;
        let data = value.get("data");
        if step.step_name.is_empty()
            && let Some(name) = data
                .and_then(|data| data.get("stepName"))
                .and_then(|name| name.as_str())
        {
            step.step_name = name.to_owned();
        }
        match event_type.as_str() {
            "step_started" => {
                // The latest start wins: an unstamped one leaves the step
                // queue-owned.
                step.owner = data
                    .and_then(|data| data.get("ownerMessageId"))
                    .and_then(|owner| owner.as_str())
                    .map(str::to_owned);
                step.started_at = value
                    .get("createdAt")
                    .and_then(serde_json::Value::as_i64)
                    .map(Timestamp);
            }
            "step_retrying" => step.retried = true,
            "step_completed" | "step_failed" => step.finished = true,
            _ => {}
        }
    }
    Ok(step)
}

/// `backstopWakeDelaySeconds`: the delay of a recovered wait's wake, or
/// `None` past the queue's longest timer.
fn backstop_wake_delay_seconds(resume_at: i64, now: i64) -> Option<i64> {
    let delay = (resume_at - now).max(0);
    (delay <= MAX_TIMER_MS).then_some((delay + 999) / 1000)
}

fn event_result(event: Event) -> EventResult {
    EventResult {
        event: Some(event),
        events: Vec::new(),
        has_more: false,
        cursor: None,
        run: None,
        step: None,
        hook: None,
        wait: None,
        step_created: false,
        allocated: None,
        max_events: None,
        lock_handoffs: Vec::new(),
        lock_tick: None,
    }
}

pub(super) fn store_error(error: StoreError) -> WorldError {
    errors::internal(format!("world-local: {error}"))
}

pub(super) fn fail_error(fail: Fail) -> WorldError {
    match fail {
        Fail::Refuse(error) => error,
        Fail::Store(error) => store_error(error),
    }
}

/// The Local World's storage as a [`crate::worlds::Store`], for a call
/// session run while the storage is held.
struct StorageStore<'a>(std::sync::Mutex<&'a mut Storage>);

impl crate::worlds::Store for StorageStore<'_> {
    fn store_config(&self) -> StoreConfig {
        lock(&self.0).store_config()
    }

    fn serve<'b>(
        &'b self,
        tx: &'b mut (dyn StoreTransaction + Send),
    ) -> crate::worlds::BoxFuture<'b, ()> {
        lock(&self.0).serve(tx);
        Box::pin(std::future::ready(()))
    }
}

fn lock<T>(mutex: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
#[path = "storage_tests.rs"]
mod tests;
