//! The event-log reads, and what they share with the other calls: a page of
//! a log, its cursors, and why a read did not answer.

use workflow_sdk_rs_core::rules::{self, errors};
use workflow_sdk_rs_protocol::entities::{Hook, Run};
use workflow_sdk_rs_protocol::event::Event;
use workflow_sdk_rs_protocol::ids::EventId;
use workflow_sdk_rs_protocol::world::WorldError;

use super::records::{Store, StoreError, StoreResult};

/// The most bytes of stored events an events page holds, unless one event
/// is larger.
const MAX_EVENT_PAGE_BYTES: usize = 8 * 1024 * 1024;
/// How many events a page reads at a time.
const EVENT_READ_BATCH: u64 = 64;

/// What the World is configured with.
#[derive(Clone, Debug)]
pub(crate) struct Limits {
    /// The most events a run records.
    pub(crate) max_events: u32,
    /// The longest a hook's token is kept past its run, in days.
    pub(crate) hook_retention_days: f64,
}

/// Why a read did not answer.
pub(crate) enum Fail {
    /// Refused.
    Refuse(WorldError),
    /// The database failed.
    Store(StoreError),
}

impl From<StoreError> for Fail {
    fn from(error: StoreError) -> Self {
        Fail::Store(error)
    }
}

impl From<WorldError> for Fail {
    fn from(error: WorldError) -> Self {
        Fail::Refuse(error)
    }
}

/// `Store.listEvents` with its byte cap: up to `limit` events after the
/// cursor, of one correlation ID when given, ending early once the page
/// holds [`MAX_EVENT_PAGE_BYTES`]. Returns the events and whether more
/// follow.
pub(crate) fn page(
    store: &Store<'_>,
    run_id: &str,
    correlation_id: Option<&str>,
    cursor: Option<&str>,
    limit: u32,
    descending: bool,
) -> Result<(Vec<Event>, bool), Fail> {
    let limit = u64::from(limit.max(1));
    let mut from = parse_event_cursor(cursor);
    let mut data = Vec::new();
    let mut bytes = 0;
    loop {
        let take = EVENT_READ_BATCH.min(limit - data.len() as u64 + 1);
        let rows = store.events_page(run_id, correlation_id, from, descending, take)?;
        let read = rows.len() as u64;
        for (seq, size, event) in rows {
            if data.len() as u64 == limit
                || (!data.is_empty() && bytes + size > MAX_EVENT_PAGE_BYTES)
            {
                return Ok((data, true));
            }
            bytes += size;
            data.push(event);
            from = Some(seq);
        }
        if read < take {
            return Ok((data, false));
        }
    }
}

/// An events cursor: `key:<eventId>`.
pub(crate) fn event_cursor(event_id: &EventId) -> String {
    format!("key:{event_id}")
}

/// A run's hook as a reader sees it, with its run's resume context.
pub(crate) fn with_context(store: &Store<'_>, mut hook: Hook) -> StoreResult<Hook> {
    if let Some(record) = store.get_run_any_tag(&hook.run_id.0)? {
        hook.resume_context = rules::resume_context(&record.run);
    }
    Ok(hook)
}

/// `getMaxEventsForRun`: the most events a run records.
pub(crate) fn max_events_for(run: &Run, limits: &Limits) -> u32 {
    rules::max_events_for(run, limits.max_events)
}

/// `assertSafeEntityId`.
pub(crate) fn check_id(kind: &str, value: &str) -> Result<(), Fail> {
    errors::check_id(kind, value).map_err(Fail::Refuse)
}

/// The position an events cursor stands for: `key:<eventId>`, a bare event
/// ID, or `<iso>|<eventId>`.
pub(crate) fn parse_event_cursor(cursor: Option<&str>) -> Option<u64> {
    let cursor = cursor.filter(|cursor| !cursor.is_empty())?;
    let id = match cursor.strip_prefix("key:") {
        Some(id) => id,
        None => cursor.split_once('|').map_or(cursor, |(_, id)| id),
    };
    EventId::from(id).slot()
}
