//! The Local World: runs stored on disk, in the database the Workflow SDK's
//! Local World (`@workflow/world-local`) keeps, so its tools read them.
//!
//! [`LocalWorld`] stores every run in `world.db` in its data directory and
//! delivers its queue's messages to this process. It holds every run in
//! memory too, so one process opens a data directory at a time. Its queue
//! is in memory: opening a data directory queues every run that has not
//! ended again, as world-local does after a restart.
//!
//! ```ignore
//! let world = workflow::local::LocalWorld::open_default()?;
//! let worker = workflow::Worker::new(world);
//! worker.run().await;
//! ```

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use rusqlite::{Connection, params_from_iter};
use workflow_native_core::protocol::entities::Hook;
use workflow_native_core::protocol::queue::QueueMessage;
use workflow_native_core::protocol::world::{
    Capabilities, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use workflow_native_world_local::{
    DATA_DIR_ENV, DATABASE_FILE_NAME, DEFAULT_DATA_DIR, LocalWorld as Store, SCHEMA_VERSION,
    SELECT_EVENTS, SELECT_IN_BAND, SqlValue, Statement, migration_script,
};

use crate::Error;
use crate::queue::MemoryQueue;
use crate::runtime::now;
use crate::world::{BoxFuture, Received, World, world_error};

/// How long a write waits for another connection's lock.
const BUSY_TIMEOUT_MS: u32 = 5000;

/// A World stored in a data directory. Clones share it.
#[derive(Clone)]
pub struct LocalWorld {
    inner: Arc<Inner>,
    queue: MemoryQueue,
}

struct Inner {
    dir: PathBuf,
    state: Mutex<State>,
}

struct State {
    db: Connection,
    store: Store,
}

impl LocalWorld {
    /// Opens the data directory `WORKFLOW_LOCAL_DATA_DIR` names, or
    /// `.workflow-data`, as world-local does.
    pub fn open_default() -> Result<Self, Error> {
        let dir = std::env::var_os(DATA_DIR_ENV)
            .filter(|dir| !dir.is_empty())
            .map_or_else(|| PathBuf::from(DEFAULT_DATA_DIR), PathBuf::from);
        Self::open(dir)
    }

    /// Opens a data directory, creating it and its database when missing,
    /// and queues every run that has not ended.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, Error> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir).map_err(|error| {
            Error::new(format!(
                "cannot create the data directory {}: {error}",
                dir.display()
            ))
        })?;
        let db = Connection::open(dir.join(DATABASE_FILE_NAME)).map_err(sql_error)?;
        db.execute_batch(&format!(
            "PRAGMA busy_timeout = {BUSY_TIMEOUT_MS};
             PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;"
        ))
        .map_err(sql_error)?;
        migrate(&db)?;
        let store = restore(&db)?;
        let queue = MemoryQueue::default();
        for run in store.runs().filter(|run| !run.status.is_terminal()) {
            queue.enqueue(QueueMessage {
                run_id: run.run_id,
                workflow_name: run.workflow_name,
                deployment_id: run.deployment_id,
                ..QueueMessage::default()
            });
        }
        Ok(LocalWorld {
            inner: Arc::new(Inner {
                dir,
                state: Mutex::new(State { db, store }),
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

    fn store(&self, call: WorldCall) -> Result<WorldResult, WorldError> {
        let mut state = self.lock();
        let (result, statements) = state.store.call(now(), call);
        if statements.is_empty() {
            return result;
        }
        if let Err(error) = write(&mut state.db, &statements) {
            // The store holds what the database refused: read it back.
            match restore(&state.db) {
                Ok(store) => state.store = store,
                Err(error) => tracing::error!("world-local: cannot read the database: {error}"),
            }
            return Err(world_error(
                WorldErrorCode::Internal,
                format!("world-local: cannot write the database: {error}"),
            ));
        }
        result
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl World for LocalWorld {
    fn capabilities(&self) -> Capabilities {
        self.lock().store.capabilities()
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
            call => self.store(call),
        };
        Box::pin(std::future::ready(result))
    }

    fn hook_by_token<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Hook, WorldError>> {
        let hook = self.lock().store.hook_by_token(token).cloned();
        Box::pin(std::future::ready(hook.ok_or_else(|| {
            world_error(
                WorldErrorCode::NotFound,
                format!("Hook with token {token} not found"),
            )
        })))
    }

    fn receive(&self) -> BoxFuture<'_, Option<Received>> {
        Box::pin(self.queue.receive())
    }
}

/// Brings the database's schema up to world-local's.
fn migrate(db: &Connection) -> Result<(), Error> {
    let version: i64 = db
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(sql_error)?;
    if version as usize == SCHEMA_VERSION {
        return Ok(());
    }
    let script =
        migration_script(version.max(0) as usize).map_err(|error| Error::new(error.to_string()))?;
    db.execute_batch(&format!("BEGIN IMMEDIATE; {script} COMMIT;"))
        .map_err(|error| {
            let _ = db.execute_batch("ROLLBACK");
            sql_error(error)
        })
}

fn restore(db: &Connection) -> Result<Store, Error> {
    let events: Vec<String> = db
        .prepare(SELECT_EVENTS)
        .and_then(|mut select| select.query_map([], |row| row.get(0))?.collect())
        .map_err(sql_error)?;
    let in_band: Vec<(String, i64)> = db
        .prepare(SELECT_IN_BAND)
        .and_then(|mut select| {
            select
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect()
        })
        .map_err(sql_error)?;
    Store::restore(events, in_band).map_err(|error| Error::new(error.to_string()))
}

/// Runs a call's statements in one transaction.
fn write(db: &mut Connection, statements: &[Statement]) -> rusqlite::Result<()> {
    let transaction = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    for statement in statements {
        let params = statement.params.iter().map(|value| match value {
            SqlValue::Null => rusqlite::types::Value::Null,
            SqlValue::Integer(value) => rusqlite::types::Value::Integer(*value),
            SqlValue::Text(value) => rusqlite::types::Value::Text(value.clone()),
            SqlValue::Blob(value) => rusqlite::types::Value::Blob(value.clone()),
        });
        transaction
            .prepare_cached(statement.sql)?
            .execute(params_from_iter(params))?;
    }
    transaction.commit()
}

fn sql_error(error: rusqlite::Error) -> Error {
    Error::new(format!("world-local: {error}"))
}
