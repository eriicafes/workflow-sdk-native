//! The Workflow SDK's Local World (`@workflow/world-local`): runs stored in
//! SQLite, in the database world-local keeps (`world.db` in its data
//! directory), so the SDK's CLI and web UI read the runs it stores.
//!
//! [`LocalWorld`] answers the protocol's World calls the way world-local's
//! storage does: each write is one SQLite transaction that checks it against
//! the stored run, appends its events and updates the run, step, wait, hook,
//! rate limit and lock rows that follow. SQLite's write lock serializes
//! writers, so several processes may share a data directory. It holds no
//! queue: the host delivers its messages, and after a restart re-enqueues
//! the messages [`LocalWorld::recovery`] lists.
//!
//! Documents are stored as world-local stores them (see [`codec`]).

mod attributes;
pub mod codec;
mod errors;
mod events;
mod locks;
mod rates;
mod retention;
mod schema;
mod store;
mod ulid;

use std::path::{Path, PathBuf};

use rusqlite::{Connection, TransactionBehavior, params};
use workflow_native_protocol::entities::{Hook, Run};
use workflow_native_protocol::event::{Event, EventKind, NewEvent, StepResultData};
use workflow_native_protocol::payload::Payload;
use workflow_native_protocol::queue::QueueMessage;
use workflow_native_protocol::status::{Status, WaitStatus};
use workflow_native_protocol::time::Timestamp;
use workflow_native_protocol::world::{
    Capabilities, EventResult, EventsCreateInput, EventsCreateRunInput, WorldCall, WorldError,
    WorldErrorCode, WorldResult,
};
use workflow_native_protocol::{SPEC_VERSION_LEGACY, SPEC_VERSION_LOCKS};

pub use schema::{MIGRATIONS, SCHEMA_VERSION};

use crate::events::{Created, Ctx, Fail, Limits, Params};
use crate::store::{Store, StoreError};

/// The data directory world-local uses when none is set.
pub const DEFAULT_DATA_DIR: &str = ".workflow-data";

/// The environment variable that sets the data directory.
pub const DATA_DIR_ENV: &str = "WORKFLOW_LOCAL_DATA_DIR";

/// The database's file in the data directory.
pub const DATABASE_FILE_NAME: &str = "world.db";

/// The most events a run records unless `WORKFLOW_MAX_EVENTS` says
/// otherwise.
pub const DEFAULT_MAX_EVENTS: u32 = 25_000;

/// The longest a hook's token is kept past its run, in days, unless
/// `WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS` says otherwise.
pub const DEFAULT_HOOK_RETENTION_LIMIT_DAYS: f64 = 30.0;

/// The spec version new runs get unless `WORKFLOW_SPEC_VERSION` says
/// otherwise: world-local declares the fence, rate limits and locks.
pub const DEFAULT_SPEC_VERSION: u32 = SPEC_VERSION_LOCKS;

/// How long a write waits for another connection's lock, in milliseconds.
const BUSY_TIMEOUT_MS: u32 = 30_000;

/// The queue's longest timer (`MAX_TIMER_MS`): a backstop wake of a wait due
/// later is not sent.
const MAX_TIMER_MS: i64 = 2_147_483_647;

/// The lowest spec version `WORKFLOW_SPEC_VERSION` may ask for.
const SPEC_VERSION_SUPPORTS_SLOT_IDENTITY: u32 = 6;

/// The spec version an unreadable `WORKFLOW_SPEC_VERSION` falls back to
/// (`SPEC_VERSION_DEFAULT_MINTED`).
const SPEC_VERSION_DEFAULT_MINTED: u32 = 8;

/// The error a step released after a restart records, devalue-encoded.
const ORPHANED_STEP_ERROR: &[u8] = br#"devl[["Error",1],{"name":2,"message":3},"Error","The process running this step exited before it finished."]"#;

/// How a [`LocalWorld`] is set up.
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
    /// The longest a hook's token is kept past its run, in days.
    pub hook_retention_limit_days: f64,
}

impl Config {
    /// The default configuration for a data directory.
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Config {
            data_dir: data_dir.into(),
            tag: None,
            spec_version: DEFAULT_SPEC_VERSION,
            max_events: DEFAULT_MAX_EVENTS,
            hook_retention_limit_days: DEFAULT_HOOK_RETENTION_LIMIT_DAYS,
        }
    }

    /// The configuration world-local reads from the environment:
    /// `WORKFLOW_LOCAL_DATA_DIR`, `WORKFLOW_SPEC_VERSION`,
    /// `WORKFLOW_MAX_EVENTS` and `WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS`.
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
            hook_retention_limit_days: var("WORKFLOW_LOCAL_HOOK_RETENTION_LIMIT_DAYS")
                .and_then(|value| value.parse().ok())
                .filter(|days: &f64| days.is_finite() && *days >= 0.0)
                .unwrap_or(DEFAULT_HOOK_RETENTION_LIMIT_DAYS),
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
pub struct LocalWorld {
    db: Connection,
    config: Config,
    limits: Limits,
    /// When this World opened: a step started inline before it belongs to a
    /// process that is gone.
    booted_at: Timestamp,
}

impl LocalWorld {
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
            hook_retention_days: config.hook_retention_limit_days,
        };
        Ok(LocalWorld {
            db,
            config,
            limits,
            booted_at: now,
        })
    }

    /// The data directory.
    pub fn data_dir(&self) -> &Path {
        &self.config.data_dir
    }

    /// The capabilities world-local declares: the in-band fence, hook token
    /// retention and forced hook claims. Its rate limits and locks need no
    /// capability: the World decides them in its writes.
    pub fn capabilities(&self) -> Capabilities {
        Capabilities {
            in_band_fence: true,
            hook_retention: true,
            hook_force_claim: true,
            ..Capabilities::default()
        }
    }

    /// Answers a World call made when the World's clock reads `now`. Queue
    /// calls and `runs.encryptionKey` are the host's: the Local World holds
    /// no queue and encrypts nothing.
    pub fn call(&mut self, now: Timestamp, call: WorldCall) -> Result<WorldResult, WorldError> {
        match call {
            WorldCall::RunsGet { run_id } => {
                let row = self
                    .store()
                    .get_run(&run_id.0)
                    .map_err(store_error)?
                    .ok_or_else(|| errors::run_not_found(&run_id.0))?;
                Ok(WorldResult::Run(Box::new(row.run)))
            }
            WorldCall::EventsList(input) => events::list(
                &self.store(),
                &self.limits,
                &input.run_id.0,
                input.cursor.as_deref(),
                input.limit,
            )
            .map(WorldResult::Events)
            .map_err(fail_error),
            WorldCall::EventsGet { run_id, event_id } => {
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
                let in_band_count = store
                    .get_run(&run_id.0)
                    .map_err(store_error)?
                    .map_or(events::IN_BAND_SEQ_AT_RUN_CREATION, |row| row.seq_in_band);
                Ok(WorldResult::Event(Box::new(EventResult {
                    in_band_count,
                    ..event_result(event)
                })))
            }
            WorldCall::EventsCreateRun(input) => {
                let input = create_run_input(input, self.config.spec_version);
                self.create(now, input)
                    .map(|result| WorldResult::Event(Box::new(result)))
            }
            WorldCall::EventsCreate(input) => self
                .create(now, input)
                .map(|result| WorldResult::Event(Box::new(result))),
            WorldCall::StreamsWrite {
                run_id,
                name,
                chunks,
            } => {
                self.write_stream(&run_id.0, &name, &chunks)
                    .map_err(store_error)?;
                Ok(WorldResult::Done)
            }
            other => Err(errors::unimplemented(method(&other))),
        }
    }

    /// The live hook that holds `token`, with its run's resume context.
    pub fn hook_by_token(&self, token: &str) -> Result<Option<Hook>, Error> {
        let store = self.store();
        let Some(hook) = store.hook_by_token(token)? else {
            return Ok(None);
        };
        Ok(Some(events::with_context(&store, hook)?))
    }

    /// Prepares the runs a restart left behind, as world-local's `start()`
    /// does, and returns the messages to queue. Each run of this World's own
    /// tag that has not ended first has its steps that were running inline
    /// in an earlier process released with a `step_retrying`; it then gets a
    /// recovery message, followed by a wake of its own for each open wait
    /// due within the queue's longest timer, as a backstop. It assumes no
    /// other process runs workflows on this data directory and tag.
    pub fn recovery(&mut self, now: Timestamp) -> Result<Vec<QueueMessage>, Error> {
        let mut messages = Vec::new();
        for run in self.active_runs()? {
            self.release_orphaned_steps(now, &run)?;
            let message = QueueMessage {
                run_id: run.run_id.clone(),
                workflow_name: run.workflow_name.clone(),
                deployment_id: run.deployment_id.clone(),
                run_spec_version: run.spec_version,
                ..QueueMessage::default()
            };
            let waits = self.store().waits(&run.run_id.0)?;
            messages.push(QueueMessage {
                recovery: true,
                ..message.clone()
            });
            for wait in waits {
                if wait.status != WaitStatus::Waiting {
                    continue;
                }
                let resume_at = wait.resume_at.map_or(now.0, |at| at.0);
                let Some(delay_s) = backstop_wake_delay_seconds(resume_at, now.0) else {
                    continue;
                };
                messages.push(QueueMessage {
                    not_before: Some(Timestamp(now.0 + delay_s * 1000)),
                    idempotency_key: format!(
                        "recovery-wait:{}:{}:{resume_at}",
                        run.run_id, wait.wait_id
                    ),
                    ..message.clone()
                });
            }
        }
        Ok(messages)
    }

    /// Deletes this World's runs and everything they stored: a tagged
    /// World's own tag, an untagged World's untagged runs. Other runs stay.
    pub fn clear(&mut self) -> Result<(), Error> {
        let tag = self.config.tag.clone();
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let runs = match tag {
            Some(_) => "SELECT run_id FROM runs WHERE tag = ?1",
            None => "SELECT run_id FROM runs WHERE tag IS NULL AND ?1 = ''",
        };
        let tag_key = tag.clone().unwrap_or_default();
        for table in [
            "events",
            "steps",
            "waits",
            "hooks",
            "hook_resumes",
            "hook_disposals",
            "hook_tokens",
            "lock_calls",
            "snapshots",
            "stream_chunks",
            "start_hook_rejections",
        ] {
            tx.execute(
                &format!("DELETE FROM {table} WHERE run_id IN ({runs})"),
                [&tag_key],
            )?;
        }
        retention::delete_purged_usage(&tx, runs, &tag_key)?;
        tx.execute(
            &format!("DELETE FROM runs WHERE run_id IN ({runs})"),
            [&tag_key],
        )?;
        tx.execute("DELETE FROM rate_limits WHERE tag = ?", [&tag_key])?;
        tx.execute("DELETE FROM locks WHERE tag = ?", [&tag_key])?;
        tx.commit()?;
        Ok(())
    }

    /// One `events.create` in its own transaction.
    fn create(
        &mut self,
        now: Timestamp,
        input: EventsCreateInput,
    ) -> Result<EventResult, WorldError> {
        let EventsCreateInput {
            run_id,
            event,
            options,
        } = input;
        let params = Params {
            in_band: options.in_band_count.is_some(),
            expected_seq_in_band: options.in_band_count,
            occurred_at: event.occurred_at,
            event_count: options.event_count,
            resume_id: options.resume_id,
            resume_payload_digest: options.resume_payload_digest,
        };
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| store_error(error.into()))?;
        let ctx = Ctx {
            store: Store {
                db: &tx,
                tag: self.config.tag.as_deref(),
            },
            now,
            limits: &self.limits,
        };
        let outcome = events::create(&ctx, &run_id.0, event, &params);
        let in_band_count = match &outcome {
            Ok(_) => ctx
                .store
                .get_run(&run_id.0)
                .map_err(store_error)?
                .map_or(events::IN_BAND_SEQ_AT_RUN_CREATION, |row| row.seq_in_band),
            Err(_) => 0,
        };
        let created = match outcome {
            Ok(created) => created,
            Err(Fail::Recorded(error)) => {
                tx.commit().map_err(|error| store_error(error.into()))?;
                return Err(error);
            }
            Err(Fail::Refuse(error)) => return Err(error),
            Err(Fail::Store(error)) => return Err(store_error(error)),
        };
        tx.commit().map_err(|error| store_error(error.into()))?;
        let Created {
            event,
            run,
            step,
            hook,
            wait,
            step_created,
            max_events,
            lock_handoffs,
            events,
            more_events,
        } = created;
        let Some(event) = event else {
            return Err(errors::run_already_started(&run_id.0));
        };
        Ok(EventResult {
            event,
            events,
            more_events,
            run: run.map(|run| Run {
                in_band_count,
                ..run
            }),
            step,
            hook,
            wait,
            step_created,
            in_band_count,
            max_events,
            lock_handoffs,
            lock_tick: None,
        })
    }

    /// Appends chunks to a stream, as world-local's streamer does: indexes
    /// continue from the stream's last chunk, nothing is appended after its
    /// end, and the stream of a run whose data was deleted is ended instead.
    fn write_stream(
        &mut self,
        run_id: &str,
        name: &str,
        chunks: &[Payload],
    ) -> Result<(), StoreError> {
        let tag = self.config.tag.as_deref();
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let ended: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM stream_chunks WHERE name = ? AND eof = 1)",
            [name],
            |row| row.get(0),
        )?;
        if !ended {
            let purged = Store { db: &tx, tag }
                .get_run_any_tag(run_id)?
                .is_some_and(|row| row.run.expired_at.is_some());
            let mut next: i64 = tx.query_row(
                "SELECT COALESCE(MAX(idx), -1) + 1 FROM stream_chunks WHERE name = ?",
                [name],
                |row| row.get(0),
            )?;
            let mut insert = tx.prepare_cached(
                "INSERT INTO stream_chunks (name, idx, run_id, tag, data, eof) VALUES (?, ?, ?, ?, ?, ?)",
            )?;
            if purged {
                insert.execute(params![name, next, run_id, tag, Vec::<u8>::new(), true])?;
            } else {
                for chunk in chunks {
                    insert.execute(params![name, next, run_id, tag, chunk.0, false])?;
                    next += 1;
                }
            }
        }
        tx.commit()?;
        Ok(())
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
            .map(|row| Ok(store::run_row(row)?.run))
            .collect()
    }

    /// `releaseOrphanedSteps`: a running step that an earlier process ran
    /// inline gets a `step_retrying`, so the run's next delivery dispatches
    /// it at once instead of waiting out its inline-ownership lease. That is
    /// a step whose latest `step_started` carries an owner
    /// (`ownerMessageId`, which spec 8 runs stamp on inline starts), was
    /// written before this World opened, and has no `step_retrying` or
    /// result. A single-orchestrator run's starts carry no owner: its
    /// recovered orchestrator starts the step again on its own.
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
            .clamp(SPEC_VERSION_LEGACY, events::SPEC_VERSION_MAX_SUPPORTED);
        for (step_id, step_name) in orphaned {
            let input = EventsCreateInput {
                run_id: run.run_id.clone(),
                event: NewEvent {
                    kind: EventKind::StepRetrying(StepResultData {
                        step_name,
                        error: Some(Payload(ORPHANED_STEP_ERROR.to_vec())),
                        ..StepResultData::default()
                    }),
                    correlation_id: step_id,
                    occurred_at: None,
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

    fn store(&self) -> Store<'_> {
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
                "the workflow database was written by a newer version of world-local (schema {version}; this version knows schema {SCHEMA_VERSION})"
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

/// The `events.create` an `events.createRun` makes, stamping the run with
/// the World's spec version.
fn create_run_input(input: EventsCreateRunInput, spec_version: u32) -> EventsCreateInput {
    let EventsCreateRunInput {
        run_id,
        data,
        from_run_started,
    } = input;
    let kind = if from_run_started {
        EventKind::RunStarted(Some(data))
    } else {
        EventKind::RunCreated(data)
    };
    EventsCreateInput {
        run_id,
        event: NewEvent {
            kind,
            correlation_id: String::new(),
            occurred_at: None,
            spec_version,
        },
        options: Default::default(),
    }
}

/// What a step's events say about who runs it (`StepOwnership`).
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
    /// `isOrphaned`: owned by a queue message of a process that is gone.
    fn is_orphaned(&self, booted_at: Timestamp) -> bool {
        self.owner.is_some()
            && !self.retried
            && !self.finished
            && self.started_at.is_some_and(|at| at < booted_at)
    }
}

/// Reads a step's events in log order into its [`StepOwnership`]. The
/// owner is read from the stored document: the protocol's events don't carry
/// it, since only spec 8 runs, which the JavaScript SDK drives, stamp it.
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
    (delay <= MAX_TIMER_MS).then(|| (delay + 999) / 1000)
}

fn event_result(event: Event) -> EventResult {
    EventResult {
        event,
        events: Vec::new(),
        more_events: false,
        run: None,
        step: None,
        hook: None,
        wait: None,
        step_created: false,
        in_band_count: 0,
        max_events: None,
        lock_handoffs: Vec::new(),
        lock_tick: None,
    }
}

fn store_error(error: StoreError) -> WorldError {
    errors::internal(format!("world-local: {error}"))
}

fn fail_error(fail: Fail) -> WorldError {
    match fail {
        Fail::Refuse(error) | Fail::Recorded(error) => error,
        Fail::Store(error) => store_error(error),
    }
}

fn method(call: &WorldCall) -> &'static str {
    match call {
        WorldCall::RunsGet { .. } => "runs.get",
        WorldCall::EventsList(_) => "events.list",
        WorldCall::EventsGet { .. } => "events.get",
        WorldCall::EventsCreateRun(_) => "events.createRun",
        WorldCall::EventsCreate(_) => "events.create",
        WorldCall::EventsCreateBatch(_) => "events.createBatch",
        WorldCall::Queue(_) => "queue.queue",
        WorldCall::QueueLockTick { .. } => "queue.lockTick",
        WorldCall::LocksTick(_) => "locks.tick",
        WorldCall::QueueBatch { .. } => "queue.queueBatch",
        WorldCall::EncryptionKey { .. } => "runs.encryptionKey",
        WorldCall::StreamsWrite { .. } => "streams.writeMulti",
    }
}
