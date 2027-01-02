//! The Workflow SDK's Local World, `@workflow/world-local`: runs stored in
//! SQLite, in world-local's tables, and in a database of its own: world-local
//! can't open it.
//!
//! [`Storage`] answers the protocol's World calls the way world-local's
//! storage does. The SDK decides its writes: each is one SQLite transaction
//! ([`crate::worlds::Transactions`]) that reads the rows it is decided from,
//! appends its events and updates the run, step, wait, hook, rate limit and
//! lock rows it writes. SQLite's write lock serializes writers, so several
//! processes may share a data directory. It holds no queue: the host
//! delivers its messages, and after a restart re-enqueues the messages
//! [`Database::recovery`] lists.
//!
//! Reads have a connection of their own, so they never wait for a
//! transaction in this process to end.
//!
//! [`Storage::client_call`] answers the calls tools make as world-local
//! does: listings, attribute writes, data deletion, stream reads and
//! analytics.

use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use workflow_sdk_rs_protocol::world::{EventsGetInput, RunsGetInput, StreamsWriteMultiInput};

use rusqlite::Connection;
use rusqlite::config::DbConfig;
use tokio::sync::watch;
use workflow_sdk_rs_protocol::client::{ClientCall, ClientResult, DeleteDataOutcome};
use workflow_sdk_rs_protocol::entities::Hook;
use workflow_sdk_rs_protocol::event::Event;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{Active, EventResult, WorldCall, WorldError, WorldResult};

use workflow_sdk_rs_core::rules::errors;

use super::events::{self, Fail, Limits};
use super::records::{Store, StoreError};
use super::schema::{MIGRATIONS, SCHEMA_VERSION};
use crate::clock::Clock;
use crate::worlds::{Executor, WorldCapabilities, env, worldkit};

/// The data directory world-local uses when none is set.
pub const DEFAULT_DATA_DIR: &str = ".workflow-data";

/// The database's file in the data directory.
pub const DATABASE_FILE_NAME: &str = "world.db";

/// The most events a run records unless `WORKFLOW_MAX_EVENTS` says
/// otherwise.
pub const DEFAULT_MAX_EVENTS: u32 = 25_000;

/// The longest a hook's token is kept past its run, unless
/// `WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS` says otherwise.
pub const DEFAULT_HOOK_RETENTION_LIMIT: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// How long a write waits for another connection's lock.
pub(super) const BUSY_TIMEOUT: Duration = Duration::from_secs(30);

/// The deliveries the queue runs at once unless
/// `WORKFLOW_LOCAL_QUEUE_CONCURRENCY` says otherwise.
pub const DEFAULT_QUEUE_CONCURRENCY: usize = 1000;

/// How the Local World is set up. A field left `None` reads the variable its
/// documentation names, and otherwise has the default.
#[derive(Clone, Debug, Default)]
pub struct Config {
    /// The data directory, or `WORKFLOW_LOCAL_DATA_DIR`'s, or
    /// `.workflow-data`.
    pub data_dir: Option<PathBuf>,
    /// Executes the World's deliveries in this process, such as a
    /// [`Registry`](crate::Registry). `None` posts each to the app's flow
    /// route, under [`base_url`](Self::base_url).
    pub executor: Option<Arc<dyn Executor>>,
    /// The base URL whose flow route, `/.well-known/workflow/v1/flow` under
    /// it, deliveries are posted to without an
    /// [`executor`](Self::executor), or `WORKFLOW_LOCAL_BASE_URL`'s, or
    /// `http://localhost:$PORT`, port 3000 when unset.
    pub base_url: Option<String>,
    /// The app's absolute public URL, its origin and any base path, which
    /// webhook URLs are made under. `None` is
    /// [`default_public_url`](crate::worlds::default_public_url)'s.
    pub public_url: Option<String>,
    /// The tag the World's runs carry. A tagged World sees untagged runs and
    /// its own; an untagged World sees untagged runs only.
    pub tag: Option<String>,
    /// The longest a hook's token is kept past its run, or
    /// `WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS`'s, or 30 days.
    pub hook_retention_limit: Option<Duration>,
    /// Declares that the World's executor delivers each message to the
    /// deployment it is addressed to, such as a remote executor that posts
    /// to each deployment's flow route. Runs then replay only on the
    /// deployment they are pinned to.
    pub deployment_affinity: bool,
    /// Whether opening the World queues the runs of its tag that have not
    /// ended, which an earlier process's in-memory queue lost, or
    /// `WORKFLOW_LOCAL_RECOVER_ACTIVE_RUNS`'s, or `true`. Tests that start
    /// from a clean data directory may turn it off.
    pub recover_active_runs: Option<bool>,
    /// Whether the World serves the `analytics.*` calls, or
    /// `WORKFLOW_LOCAL_ANALYTICS`'s, or `true`. Off, tools list runs, steps,
    /// events and hooks from storage; run usage is still served.
    pub analytics: Option<bool>,
    /// The most deliveries the World's queue runs at once, or
    /// `WORKFLOW_LOCAL_QUEUE_CONCURRENCY`'s, or 1000.
    pub queue_concurrency: Option<usize>,
    /// The time the World decides its calls by, such as the time it records
    /// an event at or a lock's lease runs out by. Deliveries, the queue's timers and waiting reads keep
    /// to the system time, which a paused Tokio clock moves with the
    /// `testing` feature.
    pub clock: Clock,
}

/// Reads a boolean setting as world-local does: `0` or `false` is off, `1`
/// or `true` on, in any case, and anything else is on.
pub(super) fn flag(name: &str) -> bool {
    !env::var(name).is_some_and(|value| value == "0" || value.eq_ignore_ascii_case("false"))
}

/// What the storage is set up with.
pub(super) struct Settings {
    pub(super) data_dir: PathBuf,
    pub(super) tag: Option<String>,
    max_events: u32,
    hook_retention_limit: Duration,
    deployment_affinity: bool,
}

impl From<&Config> for Settings {
    fn from(config: &Config) -> Self {
        Settings {
            data_dir: config
                .data_dir
                .clone()
                .or_else(|| env::var("WORKFLOW_LOCAL_DATA_DIR").map(PathBuf::from))
                .unwrap_or_else(|| DEFAULT_DATA_DIR.into()),
            tag: config.tag.clone(),
            max_events: env::positive("WORKFLOW_MAX_EVENTS").unwrap_or(DEFAULT_MAX_EVENTS),
            hook_retention_limit: config
                .hook_retention_limit
                .or_else(|| env::days("WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS"))
                .unwrap_or(DEFAULT_HOOK_RETENTION_LIMIT),
            deployment_affinity: config.deployment_affinity,
        }
    }
}

/// A database that cannot be opened, read or written.
#[derive(Debug)]
pub struct Error(pub(super) String);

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

/// The Local World's storage: a connection for reads, and one every write
/// goes through, one at a time.
pub struct Storage {
    reader: std::sync::Mutex<Database>,
    writer: tokio::sync::Mutex<Database>,
    pub(super) config: Arc<Settings>,
    pub(super) limits: Limits,
    /// The time writes are decided by.
    clock: Clock,
    /// Counts the writes this process committed, which waiters watch. Each
    /// counter is shared by the runs and streams whose names hash to it, so
    /// a write wakes few of the waiters of others.
    changes: [watch::Sender<u64>; 64],
}

/// One connection to a data directory's database.
pub struct Database {
    pub(super) db: Connection,
    pub(super) config: Arc<Settings>,
    pub(super) limits: Limits,
}

impl Storage {
    /// Opens a data directory, creating it and its database when missing,
    /// and brings the database's schema up to date.
    pub fn open(config: &Config) -> Result<Self, Error> {
        let clock = config.clock.clone();
        let config = Arc::new(Settings::from(config));
        std::fs::create_dir_all(&config.data_dir).map_err(|error| {
            Error(format!(
                "cannot create the data directory {}: {error}",
                config.data_dir.display()
            ))
        })?;
        let writer = Database::connect(&config)?;
        migrate(&writer.db)?;
        Ok(Storage {
            reader: std::sync::Mutex::new(Database::connect(&config)?),
            limits: writer.limits.clone(),
            writer: tokio::sync::Mutex::new(writer),
            config,
            clock,
            changes: std::array::from_fn(|_| watch::channel(0).0),
        })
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

    /// The time a call made now is decided by.
    pub(super) fn now(&self) -> Timestamp {
        self.clock.timestamp()
    }

    /// Reads from one snapshot of the database, whatever commits meanwhile.
    pub(super) fn read<T, E: From<StoreError>>(
        &self,
        read: impl FnOnce(&Database) -> Result<T, E>,
    ) -> Result<T, E> {
        self.reader().snapshot(read)
    }

    /// The database's data version, which changes when another connection
    /// commits a write: how a waiter learns of another process's writes
    /// without reading what they changed.
    pub(super) fn data_version(&self) -> Option<i64> {
        self.reader()
            .db
            .prepare_cached("PRAGMA data_version")
            .and_then(|mut select| select.query_row([], |row| row.get(0)))
            .ok()
    }

    /// The connection for reads. It is held only while one reads, never
    /// across an await.
    fn reader(&self) -> std::sync::MutexGuard<'_, Database> {
        self.reader
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The connection for writes, once every write before this one ended.
    pub(super) async fn writer(&self) -> tokio::sync::MutexGuard<'_, Database> {
        self.writer.lock().await
    }

    /// Signals the waiters for the run or stream `name` that a write to it
    /// committed.
    pub(super) fn signal(&self, name: &str) {
        self.changes_of(name).send_modify(|count| *count += 1);
    }

    /// The writes this process commits to the run or stream `name` from now
    /// on, and to those that share its counter.
    pub(super) fn changes(&self, name: &str) -> watch::Receiver<u64> {
        self.changes_of(name).subscribe()
    }

    fn changes_of(&self, name: &str) -> &watch::Sender<u64> {
        let mut hasher = DefaultHasher::new();
        name.hash(&mut hasher);
        &self.changes[hasher.finish() as usize % self.changes.len()]
    }

    /// Answers a World call. Queue calls and `runs.getEncryptionKey` are the
    /// host's: the Local World holds no queue and encrypts nothing.
    pub async fn call(&self, call: WorldCall) -> Result<WorldResult, WorldError> {
        match call {
            WorldCall::EventsCreate(input) => worldkit::events_create(self, *input)
                .await
                .map(|result| WorldResult::Event(Box::new(result))),
            WorldCall::EventsCreateBatch(input) => worldkit::events_create_batch(self, input)
                .await
                .map(WorldResult::EventBatch),
            WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
                run_id,
                name,
                chunks,
            }) => {
                if !chunks.is_empty() {
                    let now = self.now();
                    self.writer()
                        .await
                        .append_stream(now, &run_id.0, &name, &chunks, false, None)
                        .map_err(store_error)?;
                    self.signal(&name);
                }
                Ok(WorldResult::Done)
            }
            call => self.read(|database| database.call(call)),
        }
    }

    /// Answers a client call, as world-local's storage, streamer and analytics answer it.
    /// `streams.getChunks` answers at once; it never waits.
    pub async fn client_call(&self, call: ClientCall) -> Result<ClientResult, WorldError> {
        let now = self.now();
        match call {
            ClientCall::RunsSetAttributes(input) => {
                let attributes = self.writer().await.set_attributes(now, &input)?;
                self.signal(&input.run_id.0);
                Ok(ClientResult::Attributes(attributes))
            }
            ClientCall::RunsDeleteDataMany(input) => {
                let deleted = worldkit::runs_delete_data_many(self, input).await?;
                if deleted.results.iter().any(|result| {
                    matches!(
                        result.outcome,
                        DeleteDataOutcome::Deleted | DeleteDataOutcome::AlreadyDeleted
                    )
                }) {
                    self.writer().await.checkpoint();
                }
                Ok(ClientResult::DeletedData(deleted))
            }
            ClientCall::StreamsClose(stream) => {
                self.writer()
                    .await
                    .close_stream(now, &stream.run_id.0, &stream.name)
                    .map_err(store_error)?;
                self.signal(&stream.name);
                Ok(ClientResult::Done)
            }
            // It creates its index the first time.
            call @ ClientCall::AnalyticsHooksList(_) => self
                .writer()
                .await
                .snapshot(|database| database.client_call(now, call)),
            call => self.read(|database| database.client_call(now, call)),
        }
    }
}

impl Database {
    fn connect(config: &Arc<Settings>) -> Result<Self, Error> {
        let db = Connection::open(config.data_dir.join(DATABASE_FILE_NAME))?;
        db.busy_timeout(BUSY_TIMEOUT)?;
        // Otherwise SQLite compiles some cached statements again for each
        // use, to plan them by the values bound to them.
        db.set_db_config(DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG, true)?;
        db.execute_batch(
            "PRAGMA auto_vacuum = INCREMENTAL;
             PRAGMA journal_size_limit = 67108864;
             PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA secure_delete = ON;
             PRAGMA foreign_keys = ON;",
        )?;
        Ok(Database {
            db,
            config: config.clone(),
            limits: Limits {
                max_events: config.max_events,
                hook_retention_days: config.hook_retention_limit.as_secs_f64() / 86_400.0,
            },
        })
    }

    /// Starts a write transaction, or fails at once while another
    /// connection holds SQLite's write lock.
    pub(super) fn begin(&self) -> rusqlite::Result<()> {
        self.db.busy_timeout(Duration::ZERO)?;
        let begun = self.db.execute_batch("BEGIN IMMEDIATE");
        self.db.busy_timeout(BUSY_TIMEOUT)?;
        begun
    }

    /// Runs `read` in one transaction, so all its statements see the
    /// database as of its first.
    fn snapshot<T, E: From<StoreError>>(
        &self,
        read: impl FnOnce(&Database) -> Result<T, E>,
    ) -> Result<T, E> {
        // Dropped before its commit, it rolls back.
        let transaction = self.db.unchecked_transaction().map_err(StoreError::from)?;
        let result = read(self)?;
        transaction.commit().map_err(StoreError::from)?;
        Ok(result)
    }

    /// Answers a World call that reads.
    fn call(&self, call: WorldCall) -> Result<WorldResult, WorldError> {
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

    /// The live hook that holds `token`, with its run's resume context.
    pub fn hook_by_token(&self, token: &str) -> Result<Option<Hook>, Error> {
        let store = self.store();
        let Some(hook) = store.hook_by_token(token)? else {
            return Ok(None);
        };
        Ok(Some(events::with_context(&store, hook)?))
    }

    pub(super) fn store(&self) -> Store<'_> {
        Store {
            db: &self.db,
            tag: self.config.tag.as_deref(),
        }
    }
}

/// Brings the database's schema up to [`SCHEMA_VERSION`] in one transaction,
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

impl From<StoreError> for WorldError {
    fn from(error: StoreError) -> Self {
        store_error(error)
    }
}

pub(super) fn fail_error(fail: Fail) -> WorldError {
    match fail {
        Fail::Refuse(error) => error,
        Fail::Store(error) => store_error(error),
    }
}

#[cfg(test)]
#[path = "db_tests.rs"]
mod tests;
