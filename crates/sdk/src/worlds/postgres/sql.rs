//! The SQL of the World's reads: each record as a `jsonb` object in the
//! protocol's JSON, and the conversion of such an object to the protocol's
//! value.

use serde_json::Value as Json;
use workflow_native_protocol::entities::{Hook, Run, Step, Wait};
use workflow_native_protocol::event::Event;
use workflow_native_protocol::ids::EventId;
use workflow_native_protocol::rules::{LockCallRecord, LockEntry, LockKeyState, RunRecord};

use super::codec::{self, base64, millis};

/// A run as a `jsonb` object, from the row `r` of `workflow_runs`, with
/// its payloads when `payloads`.
pub(super) fn run_object(payloads: bool) -> String {
    let mut fields = format!(
        "'runId', r.id, 'workflowName', r.name, 'status', r.status, 'errorCode', r.error_code,
         'attributes', r.attributes, 'deploymentId', r.deployment_id,
         'encryptionPublicKey', r.encryption_public_key,
         'specVersion', COALESCE(r.spec_version, 1),
         'createdAt', {}, 'updatedAt', {}, 'startedAt', {}, 'completedAt', {}, 'expiredAt', {},
         'executionContext', {}, 'startHook', {}",
        millis("r.created_at"),
        millis("r.updated_at"),
        millis("r.started_at"),
        millis("r.completed_at"),
        millis("r.expired_at"),
        base64("r.execution_context_cbor"),
        base64("r.start_hook_cbor"),
    );
    if payloads {
        fields.push_str(&format!(
            ", 'input', {}, 'output', {}, 'error', {}",
            base64("r.input_cbor"),
            base64("r.output_cbor"),
            base64("r.error_cbor")
        ));
    }
    format!("jsonb_strip_nulls(jsonb_build_object({fields}))")
}

/// A run's record as a `jsonb` object, from the row `r` of
/// `workflow_runs`: the run, with its payloads when `payloads`, its log's
/// counts and whether its data was deleted.
pub(super) fn run_record_object(payloads: bool) -> String {
    format!(
        "jsonb_build_object('run', {},
            'eventCount', COALESCE((SELECT substr(max(e.id), 6)::int8 FROM workflow.workflow_events e WHERE e.run_id = r.id), 0),
            'seqInBand', COALESCE((SELECT s.seq_in_band FROM workflow.workflow_event_slots s WHERE s.run_id = r.id), 1),
            'dataPurged', r.expired_at IS NOT NULL)",
        run_object(payloads)
    )
}

/// A step as a `jsonb` object, from the row `s` of `workflow_steps`.
pub(super) fn step_object(payloads: bool) -> String {
    let mut fields = format!(
        "'runId', s.run_id, 'stepId', s.step_id, 'stepName', s.step_name, 'status', s.status,
         'attempt', s.attempt, 'specVersion', COALESCE(s.spec_version, 1),
         'createdAt', {}, 'updatedAt', {}, 'startedAt', {}, 'completedAt', {}, 'retryAfter', {}",
        millis("s.created_at"),
        millis("s.updated_at"),
        millis("s.started_at"),
        millis("s.completed_at"),
        millis("s.retry_after"),
    );
    if payloads {
        fields.push_str(&format!(
            ", 'input', {}, 'output', {}, 'error', {}",
            base64("s.input_cbor"),
            base64("s.output_cbor"),
            base64("s.error_cbor")
        ));
    }
    format!("jsonb_strip_nulls(jsonb_build_object({fields}))")
}

/// A wait as a `jsonb` object, from the row `w` of `workflow_waits`.
pub(super) fn wait_object() -> String {
    format!(
        "jsonb_strip_nulls(jsonb_build_object('waitId', w.wait_id, 'runId', w.run_id,
            'status', w.status, 'resumeAt', {}, 'completedAt', {}, 'createdAt', {},
            'updatedAt', {}, 'specVersion', COALESCE(w.spec_version, 1)))",
        millis("w.resume_at"),
        millis("w.completed_at"),
        millis("w.created_at"),
        millis("w.updated_at"),
    )
}

/// A hook as a `jsonb` object, from the row `h` of `workflow_hooks`.
pub(super) fn hook_object(payloads: bool) -> String {
    let mut fields = format!(
        "'runId', h.run_id, 'hookId', h.hook_id, 'token', h.token,
         'resumeContext', {}, 'isWebhook', COALESCE(h.is_webhook, true),
         'isSystem', COALESCE(h.is_system, false), 'tokenRetentionUntil', {},
         'claimedFrom', {}, 'specVersion', COALESCE(h.spec_version, 1), 'createdAt', {}",
        base64("h.resume_context"),
        millis("h.token_retention_until"),
        base64("h.claimed_from"),
        millis("h.created_at"),
    );
    if payloads {
        fields.push_str(&format!(", 'metadata', {}", base64("h.metadata_cbor")));
    }
    format!("jsonb_strip_nulls(jsonb_build_object({fields}))")
}

/// An event as a `jsonb` object, from the row `e` of `workflow_events`,
/// with its data when `data`.
pub(super) fn event_object(data: bool) -> String {
    format!(
        "jsonb_strip_nulls(jsonb_build_object('runId', e.run_id, 'eventId', e.id,
            'eventType', e.type, 'correlationId', e.correlation_id, 'createdAt', {},
            'occurredAt', {}, 'resumeId', e.resume_id,
            'specVersion', COALESCE(e.spec_version, 1), 'consumedThrough', e.consumed_through,
            'data', {}))",
        millis("e.created_at"),
        millis("e.occurred_at"),
        if data {
            base64("e.payload_cbor")
        } else {
            "NULL".into()
        },
    )
}

/// A lock call as a `jsonb` object, from the row `c` of
/// `workflow_lock_calls`.
pub(super) fn lock_call_object() -> &'static str {
    "jsonb_strip_nulls(jsonb_build_object('runId', c.run_id, 'correlationId', c.correlation_id,
        'key', c.key, 'concurrency', c.concurrency, 'leaseTtlMs', c.lease_ttl_ms,
        'closed', CASE WHEN c.closed_reason IS NULL THEN NULL ELSE jsonb_build_object(
            'reason', c.closed_reason, 'fencingToken', c.fencing_token,
            'closedAtMs', COALESCE(c.closed_at_ms, 0)) END))"
}

/// The event ID of a slot, for comparing with `workflow_events.id`.
pub(super) fn event_id(slot: u64) -> String {
    EventId::for_slot(slot).to_string()
}

/// Reads a run from its object.
pub(super) fn run(mut value: Json) -> Result<Run, String> {
    codec::cbor_field(&mut value, "executionContext")?;
    codec::cbor_field(&mut value, "startHook")?;
    for field in ["input", "output", "error"] {
        codec::payload_field(&mut value, field)?;
    }
    codec::from_json(value, "run")
}

/// Reads a run's record from its object.
pub(super) fn run_record(mut value: Json) -> Result<RunRecord, String> {
    let run = run(value
        .as_object_mut()
        .and_then(|object| object.remove("run"))
        .unwrap_or_default())?;
    let number = |name: &str| value.get(name).and_then(Json::as_u64).unwrap_or_default();
    Ok(RunRecord {
        event_count: number("eventCount"),
        seq_in_band: number("seqInBand"),
        data_purged: value
            .get("dataPurged")
            .and_then(Json::as_bool)
            .unwrap_or_default(),
        run,
    })
}

/// Reads a step from its object.
pub(super) fn step(mut value: Json) -> Result<Step, String> {
    for field in ["input", "output", "error"] {
        codec::payload_field(&mut value, field)?;
    }
    codec::from_json(value, "step")
}

/// Reads a wait from its object.
pub(super) fn wait(value: Json) -> Result<Wait, String> {
    codec::from_json(value, "wait")
}

/// Reads a hook from its object.
pub(super) fn hook(mut value: Json) -> Result<Hook, String> {
    codec::cbor_field(&mut value, "resumeContext")?;
    codec::cbor_field(&mut value, "claimedFrom")?;
    codec::payload_field(&mut value, "metadata")?;
    if let Some(object) = value.as_object_mut() {
        object
            .entry("resumeContext")
            .or_insert_with(|| serde_json::json!({"workflowName": "", "runSpecVersion": 0}));
    }
    codec::from_json(value, "hook")
}

/// Reads an event from its object.
pub(super) fn event(mut value: Json) -> Result<Event, String> {
    codec::cbor_field(&mut value, "data")?;
    if let Some(object) = value.as_object_mut()
        && object
            .get("data")
            .is_some_and(|data| data.as_object().is_some_and(serde_json::Map::is_empty))
    {
        object.remove("data");
    }
    codec::from_json(value, "event")
}

/// Reads a lock call from its object.
pub(super) fn lock_call(value: Json) -> Result<LockCallRecord, String> {
    codec::from_json(value, "lock call")
}

/// Reads a lock key's state as world-postgres stores it: its entries in an
/// object by `<runId>#<correlationId>`, which the rules order by place.
pub(super) fn lock_state(value: Json) -> Result<LockKeyState, String> {
    let number = |name: &str| value.get(name).and_then(Json::as_u64).unwrap_or_default();
    let mut entries = Vec::new();
    if let Some(Json::Object(stored)) = value.get("entries") {
        for (id, entry) in stored {
            let entry: LockEntry = codec::from_json(entry.clone(), "lock entry")?;
            entries.push((entry.seq.unwrap_or(0), id.clone(), entry));
        }
    }
    entries.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    Ok(LockKeyState {
        last_token: number("lastToken"),
        last_seq: number("lastSeq"),
        entries: entries.into_iter().map(|(_, _, entry)| entry).collect(),
    })
}

/// A lock key's state as world-postgres stores it.
pub(super) fn lock_state_json(state: &LockKeyState) -> Json {
    let entries: serde_json::Map<String, Json> = state
        .entries
        .iter()
        .map(|entry| {
            (
                format!("{}#{}", entry.run_id, entry.correlation_id),
                serde_json::to_value(entry).unwrap_or_default(),
            )
        })
        .collect();
    serde_json::json!({
        "lastToken": state.last_token,
        "lastSeq": state.last_seq,
        "entries": entries,
    })
}
