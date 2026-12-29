//! Row access: a port of world-local's `storage/store.ts`. The event log
//! and the entities materialized from it, read and written inside the
//! transaction a call runs in, as world-local's documents.

use std::fmt;

use rusqlite::{Connection, OptionalExtension, params};
use serde::de::{DeserializeOwned, MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Value, json};
use workflow_sdk_rs_protocol::entities::{Hook, Run, Step, Wait};
use workflow_sdk_rs_protocol::event::Event;
use workflow_sdk_rs_protocol::ids::{HookId, RunId};
use workflow_sdk_rs_protocol::status::Status;
use workflow_sdk_rs_protocol::time::Timestamp;

use workflow_sdk_rs_protocol::rules::{
    HookDisposal, HookResume, LockCallClosed, LockCallRecord, LockClosedReason, LockEntry,
    LockKeyState, RateKeyState, RunRecord, StartHookRejection, TokenOwner,
};

use super::codec;

/// A store failure: SQLite's, or a document it cannot read.
#[derive(Debug)]
pub(crate) enum StoreError {
    Sql(rusqlite::Error),
    Doc(String),
}

impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        StoreError::Sql(error)
    }
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::Sql(error) => write!(f, "{error}"),
            StoreError::Doc(message) => f.write_str(message),
        }
    }
}

pub(crate) type StoreResult<T> = Result<T, StoreError>;

/// Rows of one database, as a World of one tag sees them.
pub(crate) struct Store<'a> {
    pub(crate) db: &'a Connection,
    pub(crate) tag: Option<&'a str>,
}

impl Store<'_> {
    // ---------------------------------------------------------------- runs

    /// A run this World sees: its own tag's or an untagged one.
    pub(crate) fn get_run(&self, run_id: &str) -> StoreResult<Option<RunRecord>> {
        let row = match self.tag {
            None => self
                .db
                .prepare_cached(
                    "SELECT doc, seq, seq_in_band FROM runs WHERE run_id = ? AND tag IS NULL",
                )?
                .query_row(params![run_id], run_columns)
                .optional()?,
            Some(tag) => self
                .db
                .prepare_cached(
                    "SELECT doc, seq, seq_in_band FROM runs WHERE run_id = ? AND (tag IS NULL OR tag = ?)",
                )?
                .query_row(params![run_id, tag], run_columns)
                .optional()?,
        };
        row.map(run_row).transpose()
    }

    /// A run regardless of tag: the owner of a hook token can be any run.
    pub(crate) fn get_run_any_tag(&self, run_id: &str) -> StoreResult<Option<RunRecord>> {
        self.db
            .prepare_cached("SELECT doc, seq, seq_in_band FROM runs WHERE run_id = ?")?
            .query_row(params![run_id], run_columns)
            .optional()?
            .map(run_row)
            .transpose()
    }

    /// Writes a run's record: its row, with the slots its log holds and its
    /// in-band count. A new run takes this World's tag.
    pub(crate) fn put_run(&self, record: &RunRecord) -> StoreResult<()> {
        let run = &record.run;
        self.db
            .prepare_cached(
                "INSERT INTO runs (run_id, tag, workflow_name, status, created_at, seq, seq_in_band, doc)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT (run_id) DO UPDATE SET status = excluded.status, seq = excluded.seq,
                   seq_in_band = excluded.seq_in_band, doc = excluded.doc",
            )?
            .execute(params![
                run.run_id.0,
                self.tag,
                run.workflow_name,
                status_text(run.status),
                run.created_at.0,
                record.event_count as i64,
                record.seq_in_band as i64,
                encode_run(run)?,
            ])?;
        Ok(())
    }

    pub(crate) fn update_run(&self, run: &Run) -> StoreResult<()> {
        self.db
            .prepare_cached("UPDATE runs SET status = ?, doc = ? WHERE run_id = ?")?
            .execute(params![
                status_text(run.status),
                encode_run(run)?,
                run.run_id.0
            ])?;
        Ok(())
    }

    // -------------------------------------------------------------- events

    /// The highest position in a run's log, 0 when it has none.
    pub(crate) fn top_seq(&self, run_id: &str) -> StoreResult<u64> {
        let seq: Option<i64> = self
            .db
            .prepare_cached("SELECT MAX(seq) FROM events WHERE run_id = ?")?
            .query_row(params![run_id], |row| row.get(0))?;
        Ok(seq.unwrap_or(0) as u64)
    }

    /// Writes an event at the slot its ID names, and counts it in its run's
    /// row.
    pub(crate) fn insert_event(&self, event: &Event) -> StoreResult<()> {
        let seq = event
            .event_id
            .slot()
            .ok_or_else(|| StoreError::Doc(format!("event {} has no slot", event.event_id)))?;
        self.db
            .prepare_cached(
                "INSERT INTO events (run_id, seq, event_type, correlation_id, doc) VALUES (?, ?, ?, ?, ?)",
            )?
            .execute(params![
                event.run_id.0,
                seq as i64,
                event.kind.event_type().as_str(),
                (!event.correlation_id.is_empty()).then_some(&event.correlation_id),
                encode_event(event)?,
            ])?;
        self.db
            .prepare_cached("UPDATE runs SET seq = MAX(seq, ?) WHERE run_id = ?")?
            .execute(params![seq as i64, event.run_id.0])?;
        Ok(())
    }

    pub(crate) fn get_event_at(&self, run_id: &str, seq: u64) -> StoreResult<Option<Event>> {
        self.db
            .prepare_cached("SELECT doc FROM events WHERE run_id = ? AND seq = ?")?
            .query_row(params![run_id, seq as i64], |row| row.get::<_, String>(0))
            .optional()?
            .map(|doc| decode_event(&doc))
            .transpose()
    }

    /// The first event of a type a correlation ID has.
    pub(crate) fn find_event(
        &self,
        run_id: &str,
        correlation_id: &str,
        event_type: &str,
    ) -> StoreResult<Option<Event>> {
        self.db
            .prepare_cached(
                "SELECT doc FROM events INDEXED BY events_by_correlation
                 WHERE run_id = ? AND correlation_id = ? AND event_type = ? ORDER BY seq LIMIT 1",
            )?
            .query_row(params![run_id, correlation_id, event_type], |row| {
                row.get::<_, String>(0)
            })
            .optional()?
            .map(|doc| decode_event(&doc))
            .transpose()
    }

    /// The first slot after `seq` a correlation ID has an event at.
    pub(crate) fn correlation_after(
        &self,
        run_id: &str,
        correlation_id: &str,
        seq: u64,
    ) -> StoreResult<Option<u64>> {
        let slot: Option<i64> = self
            .db
            .prepare_cached(
                "SELECT seq FROM events INDEXED BY events_by_correlation
                 WHERE run_id = ? AND correlation_id = ? AND seq > ? ORDER BY seq LIMIT 1",
            )?
            .query_row(params![run_id, correlation_id, seq as i64], |row| {
                row.get(0)
            })
            .optional()?;
        Ok(slot.map(|slot| slot as u64))
    }

    /// Up to `limit` of a run's events past position `from` in the order
    /// asked, of one correlation ID when given, each with its stored size.
    /// Without `from`, from the log's start or, descending, its end.
    pub(crate) fn events_page(
        &self,
        run_id: &str,
        correlation_id: Option<&str>,
        from: Option<u64>,
        descending: bool,
        limit: u64,
    ) -> StoreResult<Vec<(u64, usize, Event)>> {
        let source = match correlation_id {
            Some(_) => "events INDEXED BY events_by_correlation",
            None => "events",
        };
        let mut clauses = vec!["run_id = ?".to_owned()];
        let mut values: Vec<rusqlite::types::Value> = vec![run_id.to_owned().into()];
        if let Some(correlation_id) = correlation_id {
            clauses.push("correlation_id = ?".into());
            values.push(correlation_id.to_owned().into());
        }
        if let Some(from) = from {
            clauses.push(if descending { "seq < ?" } else { "seq > ?" }.into());
            values.push((from as i64).into());
        }
        values.push((limit as i64).into());
        let sql = format!(
            "SELECT seq, doc FROM {source} WHERE {} ORDER BY seq {} LIMIT ?",
            clauses.join(" AND "),
            if descending { "DESC" } else { "ASC" }
        );
        let rows = self
            .db
            .prepare_cached(&sql)?
            .query_map(rusqlite::params_from_iter(values), |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(seq, doc)| Ok((seq as u64, doc.len(), decode_event(&doc)?)))
            .collect()
    }

    /// Events strictly between two positions, in order.
    pub(crate) fn events_between(
        &self,
        run_id: &str,
        after: u64,
        before: u64,
    ) -> StoreResult<Vec<Event>> {
        let mut select = self.db.prepare_cached(
            "SELECT doc FROM events WHERE run_id = ? AND seq > ? AND seq < ? ORDER BY seq",
        )?;
        let docs = select
            .query_map(params![run_id, after as i64, before as i64], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        docs.iter().map(|doc| decode_event(doc)).collect()
    }

    // --------------------------------------------------------------- steps

    pub(crate) fn get_step(&self, run_id: &str, step_id: &str) -> StoreResult<Option<Step>> {
        self.db
            .prepare_cached("SELECT doc FROM steps WHERE run_id = ? AND step_id = ?")?
            .query_row(params![run_id, step_id], |row| row.get::<_, String>(0))
            .optional()?
            .map(|doc| decode_entity(&doc))
            .transpose()
    }

    pub(crate) fn put_step(&self, step: &Step) -> StoreResult<()> {
        self.db
            .prepare_cached(
                "INSERT INTO steps (run_id, step_id, created_at, doc) VALUES (?, ?, ?, ?)
                 ON CONFLICT (run_id, step_id) DO UPDATE SET doc = excluded.doc",
            )?
            .execute(params![
                step.run_id.0,
                step.step_id.0,
                step.created_at.0,
                encode_entity(step)?
            ])?;
        Ok(())
    }

    /// A run's steps.
    pub(crate) fn steps(&self, run_id: &str) -> StoreResult<Vec<Step>> {
        let mut select = self.db.prepare_cached(
            "SELECT doc FROM steps WHERE run_id = ? ORDER BY created_at, step_id",
        )?;
        let docs = select
            .query_map(params![run_id], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        docs.iter().map(|doc| decode_entity(doc)).collect()
    }

    // --------------------------------------------------------------- waits

    pub(crate) fn get_wait(&self, run_id: &str, correlation_id: &str) -> StoreResult<Option<Wait>> {
        self.db
            .prepare_cached("SELECT doc FROM waits WHERE run_id = ? AND wait_id = ?")?
            .query_row(params![run_id, correlation_id], |row| {
                row.get::<_, String>(0)
            })
            .optional()?
            .map(|doc| decode_entity(&doc))
            .transpose()
    }

    pub(crate) fn put_wait(&self, correlation_id: &str, wait: &Wait) -> StoreResult<()> {
        self.db
            .prepare_cached(
                "INSERT INTO waits (run_id, wait_id, doc) VALUES (?, ?, ?)
                 ON CONFLICT (run_id, wait_id) DO UPDATE SET doc = excluded.doc",
            )?
            .execute(params![wait.run_id.0, correlation_id, encode_entity(wait)?])?;
        Ok(())
    }

    pub(crate) fn delete_run_waits(&self, run_id: &str) -> StoreResult<()> {
        self.db
            .prepare_cached("DELETE FROM waits WHERE run_id = ?")?
            .execute(params![run_id])?;
        Ok(())
    }

    /// A run's waits.
    pub(crate) fn waits(&self, run_id: &str) -> StoreResult<Vec<Wait>> {
        let mut select = self
            .db
            .prepare_cached("SELECT doc FROM waits WHERE run_id = ? ORDER BY wait_id")?;
        let docs = select
            .query_map(params![run_id], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        docs.iter().map(|doc| decode_entity(doc)).collect()
    }

    // --------------------------------------------------------- rate limits

    /// A rate limit key's next free slot in epoch microseconds, if it has one.
    pub(crate) fn get_rate_key(&self, key: &str) -> StoreResult<Option<RateKeyState>> {
        Ok(self
            .db
            .prepare_cached("SELECT tat_us FROM rate_limits WHERE tag = ? AND key = ?")?
            .query_row(params![self.tag.unwrap_or(""), key], |row| {
                Ok(RateKeyState {
                    tat_us: row.get(0)?,
                })
            })
            .optional()?)
    }

    pub(crate) fn set_rate_tat(&self, key: &str, tat_us: i64) -> StoreResult<()> {
        self.db
            .prepare_cached(
                "INSERT INTO rate_limits (tag, key, tat_us) VALUES (?, ?, ?)
                 ON CONFLICT (tag, key) DO UPDATE SET tat_us = excluded.tat_us",
            )?
            .execute(params![self.tag.unwrap_or(""), key, tat_us])?;
        Ok(())
    }

    // --------------------------------------------------------------- locks

    /// A lock key's state, if a call has used it.
    pub(crate) fn get_lock_state(&self, key: &str, tag: &str) -> StoreResult<Option<LockKeyState>> {
        let state: Option<String> = self
            .db
            .prepare_cached("SELECT state FROM locks WHERE tag = ? AND key = ?")?
            .query_row(params![tag, key], |row| row.get(0))
            .optional()?;
        state
            .map(|state| {
                serde_json::from_str::<StoredLockState>(&state)
                    .map(LockKeyState::from)
                    .map_err(|error| StoreError::Doc(format!("lock state of {key:?}: {error}")))
            })
            .transpose()
    }

    pub(crate) fn set_lock_state(
        &self,
        key: &str,
        tag: &str,
        state: &LockKeyState,
    ) -> StoreResult<()> {
        let state = serde_json::to_string(&StoredLockState::from(state))
            .map_err(|error| StoreError::Doc(format!("lock state of {key:?}: {error}")))?;
        self.db
            .prepare_cached(
                "INSERT INTO locks (tag, key, state) VALUES (?, ?, ?)
                 ON CONFLICT (tag, key) DO UPDATE SET state = excluded.state",
            )?
            .execute(params![tag, key, state])?;
        Ok(())
    }

    /// Writes a run's lock call: what it asked for and how it ended.
    pub(crate) fn put_lock_call(&self, call: &LockCallRecord) -> StoreResult<()> {
        let closed = call.closed.as_ref();
        self.db
            .prepare_cached(
                "INSERT INTO lock_calls (run_id, correlation_id, tag, key, concurrency, lease_ttl_ms,
                   closed_reason, fencing_token, closed_at_ms)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                 ON CONFLICT (run_id, correlation_id) DO UPDATE SET closed_reason = excluded.closed_reason,
                   fencing_token = excluded.fencing_token, closed_at_ms = excluded.closed_at_ms",
            )?
            .execute(params![
                call.run_id.0,
                call.correlation_id,
                call.tag,
                call.key,
                call.concurrency as i64,
                call.lease_ttl_ms as i64,
                closed.map(|closed| closed.reason.as_str()),
                closed.and_then(|closed| closed.fencing_token).map(|token| token as i64),
                closed.map(|closed| closed.closed_at_ms),
            ])?;
        Ok(())
    }

    pub(crate) fn get_lock_call(
        &self,
        run_id: &str,
        correlation_id: &str,
    ) -> StoreResult<Option<LockCallRecord>> {
        Ok(self
            .db
            .prepare_cached(
                "SELECT correlation_id, key, tag, concurrency, lease_ttl_ms, closed_reason, fencing_token, closed_at_ms
                 FROM lock_calls WHERE run_id = ? AND correlation_id = ?",
            )?
            .query_row(params![run_id, correlation_id], |row| lock_call(run_id, row))
            .optional()?)
    }

    /// Every lock call a run made.
    pub(crate) fn list_lock_calls(&self, run_id: &str) -> StoreResult<Vec<LockCallRecord>> {
        let mut select = self.db.prepare_cached(
            "SELECT correlation_id, key, tag, concurrency, lease_ttl_ms, closed_reason, fencing_token, closed_at_ms
             FROM lock_calls WHERE run_id = ? ORDER BY correlation_id",
        )?;
        Ok(select
            .query_map(params![run_id], |row| lock_call(run_id, row))?
            .collect::<Result<Vec<_>, _>>()?)
    }

    // --------------------------------------------------------------- hooks

    /// A hook as stored. Its resume context is the default: callers fill it
    /// from its run with [`workflow_sdk_rs_core::rules::resume_context`].
    pub(crate) fn get_hook(&self, hook_id: &str) -> StoreResult<Option<Hook>> {
        self.db
            .prepare_cached("SELECT doc FROM hooks WHERE hook_id = ?")?
            .query_row(params![hook_id], |row| row.get::<_, String>(0))
            .optional()?
            .map(|doc| decode_hook(&doc))
            .transpose()
    }

    /// The hooks of a run, as stored.
    pub(crate) fn run_hooks(&self, run_id: &str) -> StoreResult<Vec<Hook>> {
        let mut select = self
            .db
            .prepare_cached("SELECT doc FROM hooks WHERE run_id = ? ORDER BY hook_id")?;
        let docs = select
            .query_map(params![run_id], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        docs.iter().map(|doc| decode_hook(doc)).collect()
    }

    /// The live hook holding a token, as stored.
    pub(crate) fn hook_by_token(&self, token: &str) -> StoreResult<Option<Hook>> {
        let Some(owner) = self.get_token_owner(token)? else {
            return Ok(None);
        };
        self.get_hook(&owner.hook_id.0)
    }

    pub(crate) fn upsert_hook(&self, hook: &Hook) -> StoreResult<()> {
        self.db
            .prepare_cached(
                "INSERT INTO hooks (hook_id, run_id, token, tag, created_at, doc) VALUES (?, ?, ?, ?, ?, ?)
                 ON CONFLICT (hook_id) DO UPDATE SET run_id = excluded.run_id, token = excluded.token,
                   tag = excluded.tag, created_at = excluded.created_at, doc = excluded.doc",
            )?
            .execute(params![
                hook.hook_id.0,
                hook.run_id.0,
                hook.token,
                self.tag,
                hook.created_at.0,
                encode_hook(hook)?,
            ])?;
        Ok(())
    }

    pub(crate) fn delete_hook(&self, hook_id: &str) -> StoreResult<()> {
        self.db
            .prepare_cached("DELETE FROM hooks WHERE hook_id = ?")?
            .execute(params![hook_id])?;
        Ok(())
    }

    pub(crate) fn get_disposal(&self, hook_id: &str) -> StoreResult<Option<HookDisposal>> {
        let row: Option<(String, Option<String>)> = self
            .db
            .prepare_cached(
                "SELECT run_id, force_claimed_by FROM hook_disposals WHERE hook_id = ?",
            )?
            .query_row(params![hook_id], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?;
        row.map(|(run_id, claimed)| {
            let force_claimed_by = claimed
                .map(|text| {
                    serde_json::from_str(&text)
                        .map_err(|error| StoreError::Doc(format!("disposal of {hook_id}: {error}")))
                })
                .transpose()?;
            Ok(HookDisposal {
                run_id: RunId(run_id),
                force_claimed_by,
            })
        })
        .transpose()
    }

    /// Records a hook's disposal. A forced claim keeps the hook that took
    /// the token.
    pub(crate) fn put_disposal(&self, hook_id: &str, disposal: &HookDisposal) -> StoreResult<()> {
        let claimed = disposal
            .force_claimed_by
            .as_ref()
            .map(|claim| json!({"runId": claim.run_id.0, "hookId": claim.hook_id.0}).to_string());
        self.db
            .prepare_cached(
                "INSERT INTO hook_disposals (hook_id, run_id, force_claimed_by) VALUES (?, ?, ?)
                 ON CONFLICT (hook_id) DO NOTHING",
            )?
            .execute(params![hook_id, disposal.run_id.0, claimed])?;
        Ok(())
    }

    /// A `hook_received` accepted under a resume ID.
    pub(crate) fn get_resume(
        &self,
        run_id: &str,
        resume_id: &str,
    ) -> StoreResult<Option<HookResume>> {
        Ok(self
            .db
            .prepare_cached(
                "SELECT hook_id, seq, payload_digest FROM hook_resumes WHERE run_id = ? AND resume_id = ?",
            )?
            .query_row(params![run_id, resume_id], |row| {
                Ok(HookResume {
                    hook_id: HookId(row.get(0)?),
                    slot: row.get::<_, i64>(1)? as u64,
                    payload_digest: row.get(2)?,
                })
            })
            .optional()?)
    }

    pub(crate) fn put_resume(
        &self,
        run_id: &str,
        resume_id: &str,
        resume: &HookResume,
    ) -> StoreResult<()> {
        self.db
            .prepare_cached(
                "INSERT INTO hook_resumes (run_id, resume_id, hook_id, seq, payload_digest) VALUES (?, ?, ?, ?, ?)",
            )?
            .execute(params![
                run_id,
                resume_id,
                resume.hook_id.0,
                resume.slot as i64,
                resume.payload_digest,
            ])?;
        Ok(())
    }

    /// A refused `start({ hook })` candidate.
    pub(crate) fn get_rejection(&self, run_id: &str) -> StoreResult<Option<StartHookRejection>> {
        Ok(self
            .db
            .prepare_cached(
                "SELECT token, conflicting_run_id FROM start_hook_rejections WHERE run_id = ?",
            )?
            .query_row(params![run_id], |row| {
                Ok(StartHookRejection {
                    token: row.get(0)?,
                    conflicting_run_id: RunId(row.get(1)?),
                })
            })
            .optional()?)
    }

    pub(crate) fn put_rejection(
        &self,
        run_id: &str,
        rejection: &StartHookRejection,
    ) -> StoreResult<()> {
        self.db
            .prepare_cached(
                "INSERT INTO start_hook_rejections (run_id, tag, token, conflicting_run_id)
                 VALUES (?, ?, ?, ?) ON CONFLICT (run_id) DO NOTHING",
            )?
            .execute(params![
                run_id,
                self.tag,
                rejection.token,
                rejection.conflicting_run_id.0
            ])?;
        Ok(())
    }

    pub(crate) fn get_token_owner(&self, token: &str) -> StoreResult<Option<TokenOwner>> {
        Ok(self
            .db
            .prepare_cached(
                "SELECT hook_id, run_id, retention_until FROM hook_tokens WHERE token = ?",
            )?
            .query_row(params![token], |row| {
                Ok(TokenOwner {
                    hook_id: HookId(row.get(0)?),
                    run_id: RunId(row.get(1)?),
                    retention_until: row.get::<_, Option<i64>>(2)?.map(Timestamp),
                })
            })
            .optional()?)
    }

    pub(crate) fn set_token_owner(&self, token: &str, owner: &TokenOwner) -> StoreResult<()> {
        self.db
            .prepare_cached(
                "INSERT INTO hook_tokens (token, hook_id, run_id, retention_until) VALUES (?, ?, ?, ?)
                 ON CONFLICT (token) DO UPDATE SET hook_id = excluded.hook_id, run_id = excluded.run_id,
                   retention_until = excluded.retention_until",
            )?
            .execute(params![
                token,
                owner.hook_id.0,
                owner.run_id.0,
                owner.retention_until.map(|at| at.0)
            ])?;
        Ok(())
    }

    pub(crate) fn delete_token(&self, token: &str) -> StoreResult<()> {
        self.db
            .prepare_cached("DELETE FROM hook_tokens WHERE token = ?")?
            .execute(params![token])?;
        Ok(())
    }
}

/// A run's status as its row's column holds it.
pub(crate) fn status_text(status: Status) -> &'static str {
    workflow_sdk_rs_core::rules::errors::status_name(status)
}

pub(crate) fn encode_run(run: &Run) -> StoreResult<String> {
    Ok(codec::encode_entity(to_value(run)?))
}

pub(crate) fn encode_entity<T: Serialize>(entity: &T) -> StoreResult<String> {
    Ok(codec::encode_entity(to_value(entity)?))
}

pub(crate) fn decode_entity<T: DeserializeOwned>(doc: &str) -> StoreResult<T> {
    from_value(decode(doc)?)
}

/// A hook as world-local stores it: with the fields its own records carry
/// and without the resume context, which is its run's.
pub(crate) fn encode_hook(hook: &Hook) -> StoreResult<String> {
    let mut value = to_value(hook)?;
    if let Value::Object(fields) = &mut value {
        fields.remove("resumeContext");
        fields.insert("ownerId".into(), "local-owner".into());
        fields.insert("projectId".into(), "local-project".into());
        fields.insert("environment".into(), "local".into());
    }
    Ok(codec::encode_entity(value))
}

pub(crate) fn decode_hook(doc: &str) -> StoreResult<Hook> {
    let mut value = decode(doc)?;
    if let Value::Object(fields) = &mut value {
        fields
            .entry("resumeContext")
            .or_insert_with(|| json!({"workflowName": "", "runSpecVersion": 0}));
    }
    from_value(value)
}

/// An event as world-local stores it: without data when it has none.
pub(crate) fn encode_event(event: &Event) -> StoreResult<String> {
    let mut value = to_value(event)?;
    if let Value::Object(fields) = &mut value
        && fields.get("data").is_some_and(Value::is_null)
    {
        fields.remove("data");
    }
    Ok(codec::encode_event(value))
}

pub(crate) fn decode_event(doc: &str) -> StoreResult<Event> {
    from_value(decode(doc)?)
}

fn decode(doc: &str) -> StoreResult<Value> {
    codec::decode(doc).map_err(|error| StoreError::Doc(format!("stored document: {error}")))
}

fn to_value<T: Serialize>(value: &T) -> StoreResult<Value> {
    serde_json::to_value(value).map_err(|error| StoreError::Doc(error.to_string()))
}

fn from_value<T: DeserializeOwned>(value: Value) -> StoreResult<T> {
    serde_json::from_value(value)
        .map_err(|error| StoreError::Doc(format!("stored document: {error}")))
}

fn run_columns(row: &rusqlite::Row<'_>) -> rusqlite::Result<(String, i64, i64)> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
}

/// A run's record. world-local stamps a run's `expiredAt` only in the write
/// that purges its data, so a run with one has its data purged.
pub(crate) fn run_row((doc, seq, seq_in_band): (String, i64, i64)) -> StoreResult<RunRecord> {
    let run: Run = from_value(decode(&doc)?)?;
    Ok(RunRecord {
        data_purged: run.expired_at.is_some(),
        run,
        event_count: seq as u64,
        seq_in_band: seq_in_band as u64,
    })
}

fn lock_call(run_id: &str, row: &rusqlite::Row<'_>) -> rusqlite::Result<LockCallRecord> {
    let reason: Option<String> = row.get(5)?;
    let fencing_token: Option<i64> = row.get(6)?;
    let closed_at_ms: Option<i64> = row.get(7)?;
    Ok(LockCallRecord {
        run_id: RunId(run_id.into()),
        correlation_id: row.get(0)?,
        tag: row.get(2)?,
        key: row.get(1)?,
        concurrency: row.get::<_, i64>(3)? as u64,
        lease_ttl_ms: row.get::<_, i64>(4)? as u64,
        closed: reason
            .as_deref()
            .and_then(LockClosedReason::parse)
            .map(|reason| LockCallClosed {
                reason,
                fencing_token: fencing_token.map(|token| token as u64),
                closed_at_ms: closed_at_ms.unwrap_or(0),
            }),
    })
}

/// A lock key's state as the `locks` table keeps it: its entries in a map
/// by `<runId>#<correlationId>`, in the order the key holds them.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredLockState {
    last_token: u64,
    last_seq: u64,
    entries: StoredEntries,
}

struct StoredEntries(Vec<LockEntry>);

impl From<StoredLockState> for LockKeyState {
    fn from(state: StoredLockState) -> Self {
        LockKeyState {
            last_token: state.last_token,
            last_seq: state.last_seq,
            entries: state.entries.0,
        }
    }
}

impl From<&LockKeyState> for StoredLockState {
    fn from(state: &LockKeyState) -> Self {
        StoredLockState {
            last_token: state.last_token,
            last_seq: state.last_seq,
            entries: StoredEntries(state.entries.clone()),
        }
    }
}

impl Serialize for StoredEntries {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for entry in &self.0 {
            map.serialize_entry(&format!("{}#{}", entry.run_id, entry.correlation_id), entry)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for StoredEntries {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EntriesVisitor;

        impl<'de> Visitor<'de> for EntriesVisitor {
            type Value = StoredEntries;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a map of lock entries")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<StoredEntries, A::Error> {
                let mut entries = Vec::new();
                while let Some((_, entry)) = map.next_entry::<String, LockEntry>()? {
                    entries.push(entry);
                }
                Ok(StoredEntries(entries))
            }
        }

        deserializer.deserialize_map(EntriesVisitor)
    }
}
