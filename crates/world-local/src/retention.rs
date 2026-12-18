//! Zero retention: a port of world-local's `storage/run-retention.ts`. A
//! run that ends with `$retention: "0"` has its payloads deleted in the
//! transaction that ends it, and a step still running then has what it
//! writes later deleted too.
//!
//! world-local also keeps the sizes of what it deleted, for its usage
//! analytics (`run_usage_purged`); this World serves no analytics and does
//! not.

use rusqlite::{Connection, params};
use serde_json::Value;
use workflow_native_protocol::entities::Run;
use workflow_native_protocol::time::Timestamp;

use crate::attributes::purges_on_finish;
use crate::store::{StoreResult, decode_entity, decode_hook, encode_entity, encode_hook};

/// The fields of an event's data that hold its payloads, by event type
/// (`getEventDataRefFields`).
pub(crate) fn payload_fields(event_type: &str) -> &'static [&'static str] {
    match event_type {
        "run_created" | "run_started" | "step_created" | "step_started" => &["input"],
        "run_completed" => &["output"],
        "run_failed" | "step_failed" | "step_retrying" => &["error"],
        "step_completed" => &["result"],
        "hook_created" => &["metadata"],
        "hook_received" => &["payload"],
        _ => &[],
    }
}

/// `ranPurge`: whether a run's data was deleted: it ended with zero
/// retention, or its retention ran out.
pub(crate) fn ran_purge(run: &Run, now: Timestamp) -> bool {
    if !run.status.is_terminal() {
        return false;
    }
    purges_on_finish(&run.attributes) || run.expired_at.is_some_and(|at| at <= now)
}

/// `withRunPayloadsPurged`: a terminal run without its own payloads.
pub(crate) fn run_without_payloads(mut run: Run, purged_at: Timestamp) -> Run {
    run.input = None;
    run.output = None;
    run.error = None;
    if let Some(start_hook) = &mut run.start_hook {
        start_hook.metadata = None;
    }
    run.expired_at = Some(purged_at);
    run
}

/// `purgeRunData`: deletes the payloads of a run's steps, events and hooks,
/// ends its streams empty, and drops its snapshot.
pub(crate) fn purge_run(db: &Connection, run_id: &str) -> StoreResult<()> {
    let steps: Vec<(String, String)> = db
        .prepare("SELECT step_id, doc FROM steps WHERE run_id = ?")?
        .query_map(params![run_id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?;
    for (step_id, doc) in steps {
        let mut step: workflow_native_protocol::entities::Step = decode_entity(&doc)?;
        step.input = None;
        step.output = None;
        step.error = None;
        db.execute(
            "UPDATE steps SET doc = ? WHERE run_id = ? AND step_id = ?",
            params![encode_entity(&step)?, run_id, step_id],
        )?;
    }
    let events: Vec<(i64, String)> = db
        .prepare("SELECT seq, doc FROM events WHERE run_id = ?")?
        .query_map(params![run_id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?;
    for (seq, doc) in events {
        scrub_event(db, run_id, seq, &doc)?;
    }
    let hooks: Vec<(String, String)> = db
        .prepare("SELECT hook_id, doc FROM hooks WHERE run_id = ?")?
        .query_map(params![run_id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?;
    for (hook_id, doc) in hooks {
        let mut hook = decode_hook(&doc)?;
        hook.metadata = None;
        db.execute(
            "UPDATE hooks SET doc = ? WHERE hook_id = ?",
            params![encode_hook(&hook)?, hook_id],
        )?;
    }
    let streams: Vec<(String, Option<String>)> = db
        .prepare("SELECT DISTINCT name, tag FROM stream_chunks WHERE run_id = ?")?
        .query_map(params![run_id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<_, _>>()?;
    db.execute(
        "DELETE FROM stream_chunks WHERE run_id = ?",
        params![run_id],
    )?;
    for (name, tag) in streams {
        db.execute(
            "INSERT INTO stream_chunks (name, idx, run_id, tag, data, eof) VALUES (?, 0, ?, ?, NULL, 1)",
            params![name, run_id, tag],
        )?;
    }
    db.execute("DELETE FROM snapshots WHERE run_id = ?", params![run_id])?;
    Ok(())
}

/// `purgeLateStepWrite`: deletes what a step still running when its run's
/// data was deleted wrote since: its step's output and error, and its
/// event's payload.
pub(crate) fn purge_late_step_write(
    db: &Connection,
    run_id: &str,
    step_id: &str,
    seq: u64,
) -> StoreResult<()> {
    let doc: Option<String> = db
        .query_row(
            "SELECT doc FROM steps WHERE run_id = ? AND step_id = ?",
            params![run_id, step_id],
            |row| row.get(0),
        )
        .ok();
    if let Some(doc) = doc {
        let mut step: workflow_native_protocol::entities::Step = decode_entity(&doc)?;
        step.output = None;
        step.error = None;
        db.execute(
            "UPDATE steps SET doc = ? WHERE run_id = ? AND step_id = ?",
            params![encode_entity(&step)?, run_id, step_id],
        )?;
    }
    let doc: Option<String> = db
        .query_row(
            "SELECT doc FROM events WHERE run_id = ? AND seq = ?",
            params![run_id, seq as i64],
            |row| row.get(0),
        )
        .ok();
    if let Some(doc) = doc {
        scrub_event(db, run_id, seq as i64, &doc)?;
    }
    Ok(())
}

/// Deletes the payload fields of an event's data, in its document.
fn scrub_event(db: &Connection, run_id: &str, seq: i64, doc: &str) -> StoreResult<()> {
    let Ok(mut value) = serde_json::from_str::<Value>(doc) else {
        return Ok(());
    };
    let event_type = value
        .get("eventType")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let Some(Value::Object(data)) = value.get_mut("eventData") else {
        return Ok(());
    };
    for field in payload_fields(&event_type) {
        data.remove(*field);
    }
    db.execute(
        "UPDATE events SET doc = ? WHERE run_id = ? AND seq = ?",
        params![value.to_string(), run_id, seq],
    )?;
    Ok(())
}
