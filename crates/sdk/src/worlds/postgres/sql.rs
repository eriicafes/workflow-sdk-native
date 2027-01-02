//! The World's rows as the protocol's values: the columns each query
//! selects, and what reads them in that order.

use serde::de::DeserializeOwned;
use serde_json::Value as Json;
use tokio_postgres::Row;
use tokio_postgres::types::FromSql;
use workflow_sdk_rs_protocol::entities::{Hook, Run, Step, Wait};
use workflow_sdk_rs_protocol::event::Event;
use workflow_sdk_rs_protocol::ids::{EventId, HookId, RunId, StepId};
use workflow_sdk_rs_protocol::payload::Payload;
use workflow_sdk_rs_protocol::rules::{
    LockCallClosed, LockCallRecord, LockClosedReason, LockEntry, LockKeyState, RunRecord,
};
use workflow_sdk_rs_protocol::status::WaitStatus;
use workflow_sdk_rs_protocol::time::Timestamp;

use super::codec;
use super::statement::{Int, Time};

/// The payload columns of a run or step, or `NULL`s in their place.
fn payload_columns(table: &str, payloads: bool) -> String {
    if payloads {
        format!("{table}.input_cbor, {table}.output_cbor, {table}.error_cbor")
    } else {
        "NULL::bytea, NULL::bytea, NULL::bytea".into()
    }
}

/// The columns [`run`] reads, of the row `r` of `workflow_runs`, with its
/// payloads when `payloads`.
pub(super) fn run_columns(payloads: bool) -> String {
    format!(
        "r.id, r.name, r.status::text, r.error_code, r.attributes, r.deployment_id, r.encryption_public_key, r.spec_version::int4, r.created_at, r.updated_at, r.started_at, r.completed_at, r.expired_at, r.execution_context_cbor, r.start_hook_cbor, {}",
        payload_columns("r", payloads)
    )
}

/// The columns [`run_record`] reads, of the row `r` of `workflow_runs`: the
/// run's, and its log's counts.
pub(super) fn run_record_columns(payloads: bool) -> String {
    format!(
        "{}, (SELECT substr(max(e.id), 6)::int8 FROM workflow.workflow_events e WHERE e.run_id = r.id), (SELECT s.seq_in_band FROM workflow.workflow_event_slots s WHERE s.run_id = r.id)",
        run_columns(payloads)
    )
}

/// The columns [`step`] reads, of the row `s` of `workflow_steps`.
pub(super) fn step_columns(payloads: bool) -> String {
    format!(
        "s.run_id, s.step_id, s.step_name, s.status::text, s.attempt, s.spec_version, s.created_at, s.updated_at, s.started_at, s.completed_at, s.retry_after, {}",
        payload_columns("s", payloads)
    )
}

/// The columns [`wait`] reads, of the row `w` of `workflow_waits`.
pub(super) const WAIT_COLUMNS: &str = "w.wait_id, w.run_id, w.status::text, w.resume_at, w.completed_at, w.created_at, w.updated_at, w.spec_version";

/// The columns [`hook`] reads, of the row `h` of `workflow_hooks`.
pub(super) fn hook_columns(payloads: bool) -> String {
    format!(
        "h.run_id, h.hook_id, h.token, h.resume_context, h.is_webhook, h.is_system, h.token_retention_until, h.claimed_from, h.spec_version, h.created_at, {}",
        if payloads {
            "h.metadata_cbor"
        } else {
            "NULL::bytea"
        }
    )
}

/// The columns [`event`] reads, of the row `e` of `workflow_events`.
pub(super) const EVENT_COLUMNS: &str = "e.run_id, e.id, e.type, e.payload_cbor, e.correlation_id, e.created_at, e.resume_id, e.spec_version, e.consumed_through";

/// The columns [`lock_call`] reads, of the row `c` of
/// `workflow_lock_calls`.
pub(super) const LOCK_CALL_COLUMNS: &str = "c.run_id, c.correlation_id, c.key, c.concurrency, c.lease_ttl_ms, c.closed_reason, c.fencing_token, c.closed_at_ms";

/// The event ID of a slot, for comparing with `workflow_events.id`.
pub(super) fn event_id(slot: u64) -> String {
    EventId::for_slot(slot).to_string()
}

/// A row's columns, read in order.
pub(super) struct Columns<'a> {
    row: &'a Row,
    next: usize,
}

impl<'a> Columns<'a> {
    pub(super) fn new(row: &'a Row) -> Self {
        Columns { row, next: 0 }
    }

    /// The next column.
    pub(super) fn read<T: FromSql<'a>>(&mut self) -> Result<T, String> {
        let index = self.next;
        self.next += 1;
        self.row.try_get(index).map_err(|error| {
            let cause = std::error::Error::source(&error)
                .map(|cause| format!(": {cause}"))
                .unwrap_or_default();
            format!("{error}{cause}")
        })
    }

    /// Text, empty for `NULL`.
    pub(super) fn text(&mut self) -> Result<String, String> {
        Ok(self.read::<Option<String>>()?.unwrap_or_default())
    }

    /// A count, or `None` for `NULL`.
    pub(super) fn opt_number(&mut self) -> Result<Option<u64>, String> {
        let number = self.read::<Option<Int>>()?;
        number
            .map(|number| u64::try_from(number.0).map_err(|_| "a stored number is negative".into()))
            .transpose()
    }

    /// A count, `default` for `NULL`.
    pub(super) fn number(&mut self, default: u64) -> Result<u64, String> {
        Ok(self.opt_number()?.unwrap_or(default))
    }

    /// A small count, `default` for `NULL`.
    fn small(&mut self, default: u32) -> Result<u32, String> {
        u32::try_from(self.number(default.into())?)
            .map_err(|_| "a stored number is too large".into())
    }

    /// A time, or `None` for `NULL`.
    pub(super) fn opt_time(&mut self) -> Result<Option<Timestamp>, String> {
        Ok(self.read::<Option<Time>>()?.map(|time| time.0))
    }

    /// A time.
    pub(super) fn time(&mut self) -> Result<Timestamp, String> {
        Ok(self.read::<Time>()?.0)
    }

    /// A payload, or `None` for `NULL`.
    fn payload(&mut self) -> Result<Option<Payload>, String> {
        self.read::<Option<&[u8]>>()?
            .map(|bytes| codec::payload_bytes(bytes).map(Payload::from))
            .transpose()
    }

    /// A CBOR column's value as the protocol's JSON, or `None` for `NULL`.
    pub(super) fn cbor(&mut self) -> Result<Option<Json>, String> {
        let value = self.read::<Option<&[u8]>>()?.map(codec::cbor_json);
        Ok(value.transpose()?.filter(|value| !value.is_null()))
    }

    /// A CBOR column's value, or `None` for `NULL`.
    fn decoded<T: DeserializeOwned>(&mut self, what: &str) -> Result<Option<T>, String> {
        self.cbor()?
            .map(|value| codec::from_json(value, what))
            .transpose()
    }

    /// A status or another name the protocol gives a value of its own.
    fn named<T: DeserializeOwned>(&mut self, what: &str) -> Result<T, String> {
        codec::from_json(Json::String(self.read()?), what)
    }
}

/// A row's last column.
pub(super) fn last<'a, T: FromSql<'a>>(row: &'a Row) -> Result<T, String> {
    let next = row.len().saturating_sub(1);
    Columns { row, next }.read()
}

/// Reads a run from its [`run_columns`].
pub(super) fn run(row: &Row) -> Result<Run, String> {
    run_from(&mut Columns::new(row))
}

fn run_from(row: &mut Columns<'_>) -> Result<Run, String> {
    Ok(Run {
        run_id: RunId(row.read()?),
        workflow_name: row.read()?,
        status: row.named("run status")?,
        error_code: row.text()?,
        attributes: codec::from_json(row.read()?, "run's attributes")?,
        deployment_id: row.read()?,
        encryption_public_key: row.text()?,
        spec_version: row.small(1)?,
        created_at: row.time()?,
        updated_at: row.time()?,
        started_at: row.opt_time()?,
        completed_at: row.opt_time()?,
        expired_at: row.opt_time()?,
        execution_context: row.decoded("run's execution context")?.unwrap_or_default(),
        start_hook: row.decoded("run's start hook")?,
        input: row.payload()?,
        output: row.payload()?,
        error: row.payload()?,
    })
}

/// Reads a run's record from its [`run_record_columns`].
pub(super) fn run_record(row: &Row) -> Result<RunRecord, String> {
    let mut row = Columns::new(row);
    let run = run_from(&mut row)?;
    Ok(RunRecord {
        event_count: row.number(0)?,
        seq_in_band: row.number(1)?,
        data_purged: run.expired_at.is_some(),
        run,
    })
}

/// Reads a step from its [`step_columns`].
pub(super) fn step(row: &Row) -> Result<Step, String> {
    let mut row = Columns::new(row);
    Ok(Step {
        run_id: RunId(row.read()?),
        step_id: StepId(row.read()?),
        step_name: row.read()?,
        status: row.named("step status")?,
        attempt: row.small(0)?,
        spec_version: row.small(1)?,
        created_at: row.time()?,
        updated_at: row.time()?,
        started_at: row.opt_time()?,
        completed_at: row.opt_time()?,
        retry_after: row.opt_time()?,
        input: row.payload()?,
        output: row.payload()?,
        error: row.payload()?,
    })
}

/// Reads a wait from its [`WAIT_COLUMNS`].
pub(super) fn wait(row: &Row) -> Result<Wait, String> {
    let mut row = Columns::new(row);
    Ok(Wait {
        wait_id: row.read()?,
        run_id: RunId(row.read()?),
        status: row.named::<WaitStatus>("wait status")?,
        resume_at: row.opt_time()?,
        completed_at: row.opt_time()?,
        created_at: row.time()?,
        updated_at: row.time()?,
        spec_version: row.small(1)?,
    })
}

/// Reads a hook from its [`hook_columns`].
pub(super) fn hook(row: &Row) -> Result<Hook, String> {
    let mut row = Columns::new(row);
    Ok(Hook {
        run_id: RunId(row.read()?),
        hook_id: HookId(row.read()?),
        token: row.read()?,
        resume_context: row.decoded("hook's resume context")?.unwrap_or_default(),
        is_webhook: row.read::<Option<bool>>()?.unwrap_or(true),
        is_system: row.read::<Option<bool>>()?.unwrap_or(false),
        token_retention_until: row.opt_time()?,
        claimed_from: row.decoded("hook's claim")?,
        resume_capabilities: None,
        spec_version: row.small(1)?,
        created_at: row.time()?,
        metadata: row.payload()?,
    })
}

/// Reads an event from its [`EVENT_COLUMNS`].
pub(super) fn event(row: &Row) -> Result<Event, String> {
    let mut row = Columns::new(row);
    let (run_id, event_id) = (row.read()?, row.read::<String>()?);
    let mut kind = serde_json::json!({ "eventType": row.read::<String>()? });
    let data = row.cbor()?;
    if let Some(data) = data.filter(|data| data.as_object().is_none_or(|data| !data.is_empty())) {
        kind["data"] = data;
    }
    Ok(Event {
        run_id: RunId(run_id),
        event_id: EventId(event_id),
        kind: codec::from_json(kind, "event")?,
        correlation_id: row.text()?,
        created_at: row.time()?,
        occurred_at: None,
        resume_id: row.read()?,
        spec_version: row.small(1)?,
        consumed_through: row.opt_number()?,
    })
}

/// Reads a lock call from its [`LOCK_CALL_COLUMNS`].
pub(super) fn lock_call(row: &Row) -> Result<LockCallRecord, String> {
    let mut row = Columns::new(row);
    Ok(LockCallRecord {
        run_id: RunId(row.read()?),
        correlation_id: row.read()?,
        tag: String::new(),
        key: row.read()?,
        concurrency: row.number(0)?,
        lease_ttl_ms: row.number(0)?,
        closed: match row.read::<Option<&str>>()? {
            Some(reason) => Some(LockCallClosed {
                reason: LockClosedReason::parse(reason)
                    .ok_or_else(|| format!("a stored lock call's reason: {reason}"))?,
                fencing_token: row.opt_number()?,
                closed_at_ms: row.read::<Option<i64>>()?.unwrap_or(0),
            }),
            None => None,
        },
    })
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
