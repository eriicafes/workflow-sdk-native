//! The Workflow SDK's Local World (`@workflow/world-local`) as a sans-IO
//! store: it answers the protocol's World calls as world-sim does and says
//! what to write to world-local's SQLite database, `world.db` in the data
//! directory, so the Workflow SDK's tools read the runs it stores.
//!
//! The host owns the database: it creates it with [`MIGRATIONS`], rebuilds
//! the store from it with [`LocalWorld::restore`], and runs the
//! [`Statement`]s each call returns in one transaction before it answers
//! the call. The store holds every run in memory and is the database's only
//! writer while it is open.
//!
//! It keeps world-local's tables and documents (see [`codec`]) for runs,
//! events, steps, waits, hooks, hook tokens, hook disposals and stream
//! chunks. It answers what world-sim answers, so it serves no batches,
//! rate limits or locks; the core does without them.

pub mod codec;
mod schema;

use std::collections::BTreeMap;

use serde_json::Value;
use workflow_native_protocol::entities::{Hook, Run};
use workflow_native_protocol::event::{Event, EventType};
use workflow_native_protocol::ids::RunId;
use workflow_native_protocol::payload::Payload;
use workflow_native_protocol::time::Timestamp;
use workflow_native_protocol::world::{Capabilities, WorldCall, WorldError, WorldResult};
use workflow_native_world_sim::{SPEC_VERSION_SINGLE_ORCHESTRATOR, SimWorld};

pub use schema::{MIGRATIONS, SCHEMA_VERSION};

/// The data directory world-local uses when none is set.
pub const DEFAULT_DATA_DIR: &str = ".workflow-data";

/// The environment variable that sets the data directory.
pub const DATA_DIR_ENV: &str = "WORKFLOW_LOCAL_DATA_DIR";

/// The database's file in the data directory.
pub const DATABASE_FILE_NAME: &str = "world.db";

/// Reads every stored event's document, for [`LocalWorld::restore`].
pub const SELECT_EVENTS: &str = "SELECT doc FROM events";

/// Reads each run's ID and in-band count, for [`LocalWorld::restore`].
pub const SELECT_IN_BAND: &str = "SELECT run_id, seq_in_band FROM runs";

/// A value bound to a statement's parameter.
#[derive(Clone, Debug, PartialEq)]
pub enum SqlValue {
    /// NULL.
    Null,
    /// An integer.
    Integer(i64),
    /// Text.
    Text(String),
    /// Bytes.
    Blob(Vec<u8>),
}

/// A statement for the host to run, with its parameters bound in order.
#[derive(Clone, Debug, PartialEq)]
pub struct Statement {
    /// The SQL, with `?` for each parameter.
    pub sql: &'static str,
    /// The parameters.
    pub params: Vec<SqlValue>,
}

/// A stored document the store cannot read.
#[derive(Debug)]
pub struct RestoreError(String);

impl std::fmt::Display for RestoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "world-local: {}", self.0)
    }
}

impl std::error::Error for RestoreError {}

/// The store: every run, in memory, and the events of each already written.
#[derive(Clone, Debug)]
pub struct LocalWorld {
    sim: SimWorld,
    /// How many of each run's events the database holds.
    written: BTreeMap<RunId, usize>,
}

impl Default for LocalWorld {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalWorld {
    /// Returns an empty store whose runs have the single-orchestrator spec
    /// version.
    pub fn new() -> Self {
        LocalWorld {
            sim: SimWorld::new(),
            written: BTreeMap::new(),
        }
    }

    /// Rebuilds the store from the documents [`SELECT_EVENTS`] reads and the
    /// rows [`SELECT_IN_BAND`] reads.
    pub fn restore(
        events: impl IntoIterator<Item = String>,
        in_band: impl IntoIterator<Item = (String, i64)>,
    ) -> Result<Self, RestoreError> {
        let mut read = Vec::new();
        for doc in events {
            let value = codec::decode(&doc).map_err(|error| RestoreError(error.to_string()))?;
            let event: Event = serde_json::from_value(value)
                .map_err(|error| RestoreError(format!("an event does not read: {error}")))?;
            read.push(event);
        }
        // The order events were committed in: by time, then by their run's
        // log.
        read.sort_by(|a, b| {
            (a.created_at, &a.run_id, a.event_id.slot()).cmp(&(
                b.created_at,
                &b.run_id,
                b.event_id.slot(),
            ))
        });
        let mut written = BTreeMap::new();
        for event in &read {
            *written.entry(event.run_id.clone()).or_insert(0) += 1;
        }
        let in_band = in_band
            .into_iter()
            .map(|(run_id, count)| (RunId(run_id), count.max(0) as u64));
        Ok(LocalWorld {
            sim: SimWorld::restore(SPEC_VERSION_SINGLE_ORCHESTRATOR, read, in_band),
            written,
        })
    }

    /// The capabilities the store declares: world-sim's.
    pub fn capabilities(&self) -> Capabilities {
        self.sim.capabilities()
    }

    /// Returns the live hook that holds `token`.
    pub fn hook_by_token(&self, token: &str) -> Option<&Hook> {
        self.sim.hook_by_token(token)
    }

    /// Returns every run.
    pub fn runs(&self) -> impl Iterator<Item = Run> + '_ {
        self.sim.runs()
    }

    /// Answers a World call made when the clock reads `now`, with the
    /// statements that store what it changed. The host runs them before it
    /// answers; when they fail, it rebuilds the store from the database.
    pub fn call(
        &mut self,
        now: Timestamp,
        call: WorldCall,
    ) -> (Result<WorldResult, WorldError>, Vec<Statement>) {
        if let WorldCall::StreamsWrite {
            run_id,
            name,
            chunks,
        } = &call
        {
            return (Ok(WorldResult::Done), stream_writes(run_id, name, chunks));
        }
        // Other calls world-sim answers, refusing those it does not serve.
        let run_id = match &call {
            WorldCall::EventsCreate(input) => Some(input.run_id.clone()),
            WorldCall::EventsCreateRun(input) => Some(input.run_id.clone()),
            _ => None,
        };
        let result = self.sim.call(now, call);
        let statements = match run_id {
            Some(run_id) => self.writes(&run_id),
            None => Vec::new(),
        };
        (result, statements)
    }

    /// The statements that store a run after a write: its row, its new
    /// events, its steps and waits, and the hooks and tokens of every run,
    /// which a write to one run can change.
    fn writes(&mut self, run_id: &RunId) -> Vec<Statement> {
        let mut statements = Vec::new();
        let events = self.sim.events(run_id);
        let written = self.written.entry(run_id.clone()).or_insert(0);
        if events.len() == *written {
            return statements;
        }
        let Some(run) = self.sim.run(run_id) else {
            return statements;
        };
        let seq = events
            .iter()
            .filter_map(|event| event.event_id.slot())
            .max()
            .unwrap_or(events.len() as u64);
        statements.push(Statement {
            sql: "INSERT INTO runs (run_id, tag, workflow_name, status, created_at, seq, seq_in_band, doc)
                  VALUES (?, NULL, ?, ?, ?, ?, ?, ?)
                  ON CONFLICT (run_id) DO UPDATE SET status = excluded.status, seq = excluded.seq,
                  seq_in_band = excluded.seq_in_band, doc = excluded.doc",
            params: vec![
                text(&run.run_id.0),
                text(&run.workflow_name),
                text(&json_text(&run.status)),
                SqlValue::Integer(run.created_at.0),
                SqlValue::Integer(seq as i64),
                SqlValue::Integer(run.in_band_count as i64),
                text(&codec::encode_entity(to_json(&run))),
            ],
        });
        for (index, event) in events.iter().enumerate().skip(*written) {
            let seq = event.event_id.slot().unwrap_or(index as u64 + 1);
            statements.push(Statement {
                sql: "INSERT INTO events (run_id, seq, event_type, correlation_id, doc) VALUES (?, ?, ?, ?, ?)",
                params: vec![
                    text(&event.run_id.0),
                    SqlValue::Integer(seq as i64),
                    text(&json_text(&event.kind.event_type())),
                    if event.correlation_id.is_empty() {
                        SqlValue::Null
                    } else {
                        text(&event.correlation_id)
                    },
                    text(&codec::encode_event(to_json(event))),
                ],
            });
            if event.kind.event_type() == EventType::HookDisposed {
                statements.push(Statement {
                    sql: "INSERT OR IGNORE INTO hook_disposals (hook_id, run_id, force_claimed_by) VALUES (?, ?, NULL)",
                    params: vec![text(&event.correlation_id), text(&event.run_id.0)],
                });
            }
        }
        *written = events.len();
        statements.push(Statement {
            sql: "DELETE FROM steps WHERE run_id = ?",
            params: vec![text(&run_id.0)],
        });
        for step in self.sim.steps(run_id) {
            statements.push(Statement {
                sql: "INSERT INTO steps (run_id, step_id, created_at, doc) VALUES (?, ?, ?, ?)",
                params: vec![
                    text(&step.run_id.0),
                    text(&step.step_id.0),
                    SqlValue::Integer(step.created_at.0),
                    text(&codec::encode_entity(to_json(step))),
                ],
            });
        }
        statements.push(Statement {
            sql: "DELETE FROM waits WHERE run_id = ?",
            params: vec![text(&run_id.0)],
        });
        for wait in self.sim.waits(run_id) {
            statements.push(Statement {
                sql: "INSERT INTO waits (run_id, wait_id, doc) VALUES (?, ?, ?)",
                params: vec![
                    text(&wait.run_id.0),
                    text(&wait.wait_id),
                    text(&codec::encode_entity(to_json(wait))),
                ],
            });
        }
        statements.push(Statement {
            sql: "DELETE FROM hooks",
            params: Vec::new(),
        });
        let mut hook_runs = BTreeMap::new();
        for hook in self.sim.hooks() {
            hook_runs.insert(hook.hook_id.clone(), hook);
            statements.push(Statement {
                sql: "INSERT INTO hooks (hook_id, run_id, token, tag, created_at, doc) VALUES (?, ?, ?, NULL, ?, ?)",
                params: vec![
                    text(&hook.hook_id.0),
                    text(&hook.run_id.0),
                    text(&hook.token),
                    SqlValue::Integer(hook.created_at.0),
                    text(&codec::encode_entity(to_json(hook))),
                ],
            });
        }
        statements.push(Statement {
            sql: "DELETE FROM hook_tokens",
            params: Vec::new(),
        });
        for (token, hook_id) in self.sim.token_owners() {
            let Some(hook) = hook_runs.get(hook_id) else {
                continue;
            };
            statements.push(Statement {
                sql: "INSERT INTO hook_tokens (token, hook_id, run_id, retention_until) VALUES (?, ?, ?, ?)",
                params: vec![
                    text(token),
                    text(&hook_id.0),
                    text(&hook.run_id.0),
                    hook.token_retention_until
                        .map_or(SqlValue::Null, |until| SqlValue::Integer(until.0)),
                ],
            });
        }
        statements
    }
}

/// Returns the migrations a database at `PRAGMA user_version` still needs,
/// as one script that ends by setting it to [`SCHEMA_VERSION`], or refuses
/// a database a newer release migrated. The host runs it in a transaction.
pub fn migration_script(user_version: usize) -> Result<String, RestoreError> {
    if user_version > SCHEMA_VERSION {
        return Err(RestoreError(format!(
            "the workflow database was written by a newer version of world-local (schema {user_version}; this version knows schema {SCHEMA_VERSION})"
        )));
    }
    let mut script: String = MIGRATIONS[user_version..].concat();
    script.push_str(&format!("PRAGMA user_version = {SCHEMA_VERSION};"));
    Ok(script)
}

fn stream_writes(run_id: &RunId, name: &str, chunks: &[Payload]) -> Vec<Statement> {
    chunks
        .iter()
        .map(|chunk| Statement {
            sql: "INSERT INTO stream_chunks (name, idx, run_id, tag, data, eof)
                  VALUES (?, (SELECT COALESCE(MAX(idx), -1) + 1 FROM stream_chunks WHERE name = ?), ?, NULL, ?, 0)",
            params: vec![
                text(name),
                text(name),
                text(&run_id.0),
                SqlValue::Blob(chunk.0.clone()),
            ],
        })
        .collect()
}

fn text(value: &str) -> SqlValue {
    SqlValue::Text(value.to_owned())
}

fn to_json(value: &impl serde::Serialize) -> Value {
    serde_json::to_value(value).expect("protocol types serialize")
}

/// A unit enum's JSON name, such as a status's.
fn json_text(value: &impl serde::Serialize) -> String {
    match to_json(value) {
        Value::String(text) => text,
        other => other.to_string(),
    }
}
