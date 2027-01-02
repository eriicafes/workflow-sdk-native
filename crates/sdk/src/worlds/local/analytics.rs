//! `world.analytics` for the Local World, as world-local's
//! `analytics-storage.ts` serves it: metadata-only reads of runs, attribute
//! keys, steps, events, hooks and waits, projected in SQL from the stored
//! documents, so payloads and hook tokens are never decoded.
//!
//! `runs.get` sees only this World's tag and untagged runs; the listings
//! read every tag. There is no plan window, so no listing returns a page
//! info.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::types::Value;
use rusqlite::{Connection, OptionalExtension, params_from_iter};
use workflow_sdk_rs_protocol::client::AnalyticsHookStatus;
use workflow_sdk_rs_protocol::event::EventType;
use workflow_sdk_rs_protocol::ids::{EventId, HookId, RunId, StepId};
use workflow_sdk_rs_protocol::status::{Status, WaitStatus};
use workflow_sdk_rs_protocol::time::Timestamp;

use super::codec;
use super::db::{Database, Storage, fail_error};
use super::events::{Fail, check_id, event_cursor, parse_event_cursor};
use super::records::StoreError;
use super::storage::{
    direction, entity_cursor, entity_cursor_clause, parse_entity_cursor, where_clause,
};
use crate::worlds::{
    AnalyticsAttributeKey, AnalyticsAttributes, AnalyticsAttributesListInput, AnalyticsEvent,
    AnalyticsEvents, AnalyticsEventsGetInput, AnalyticsEventsGetManyInput,
    AnalyticsEventsListByCorrelationIdInput, AnalyticsEventsListInput, AnalyticsHook,
    AnalyticsHooks, AnalyticsHooksGetInput, AnalyticsHooksListInput, AnalyticsRun, AnalyticsRuns,
    AnalyticsRunsGetInput, AnalyticsRunsListInput, AnalyticsStep, AnalyticsSteps,
    AnalyticsStepsGetInput, AnalyticsStepsListInput, AnalyticsWait, AnalyticsWaits,
    AnalyticsWaitsGetInput, AnalyticsWaitsListInput, BoxFuture, PaginatedResponse,
    PaginationOptions, SortOrder, WorldError,
};
use workflow_sdk_rs_core::rules::errors;

/// `pagination.limit` when the call gives none.
const DEFAULT_PAGE_LIMIT: u32 = 40;

/// The most a listing of runs, attribute keys or hooks returns.
const PAGE_LIMIT: u32 = 100;

/// The most a listing of a run's steps, events or waits returns.
const RUN_SCOPED_PAGE_LIMIT: u32 = 1000;

/// The most events `events.getMany` reads.
const EVENTS_GET_MANY_LIMIT: usize = 100;

/// The most attribute pairs `runs.list` filters by.
const MAX_ATTRIBUTE_FILTERS: usize = 8;

/// The longest attribute key, in UTF-16 code units.
const ATTRIBUTE_KEY_MAX_LENGTH: usize = 256;

/// The longest attribute value, in UTF-8 bytes.
const ATTRIBUTE_VALUE_MAX_BYTES: usize = 256;

/// The partial index of hook creation events by run and time, created on
/// first use, as world-local creates it.
const HOOK_CREATIONS_INDEX: &str = "events_hook_creations";

type Result<T> = std::result::Result<T, Fail>;

impl crate::worlds::Analytics for Storage {
    fn runs(&self) -> &dyn AnalyticsRuns {
        self
    }

    fn attributes(&self) -> &dyn AnalyticsAttributes {
        self
    }

    fn steps(&self) -> &dyn AnalyticsSteps {
        self
    }

    fn events(&self) -> &dyn AnalyticsEvents {
        self
    }

    fn hooks(&self) -> &dyn AnalyticsHooks {
        self
    }

    fn waits(&self) -> &dyn AnalyticsWaits {
        self
    }
}

impl AnalyticsRuns for Storage {
    fn get(
        &self,
        input: AnalyticsRunsGetInput,
    ) -> BoxFuture<'_, std::result::Result<AnalyticsRun, WorldError>> {
        Box::pin(async move { self.read_analytics(|analytics| analytics.run(&input.run_id.0)) })
    }

    fn list(
        &self,
        input: AnalyticsRunsListInput,
    ) -> BoxFuture<'_, std::result::Result<PaginatedResponse<AnalyticsRun>, WorldError>> {
        Box::pin(async move { self.read_analytics(|analytics| analytics.runs(input)) })
    }
}

impl AnalyticsAttributes for Storage {
    fn list(
        &self,
        input: AnalyticsAttributesListInput,
    ) -> BoxFuture<'_, std::result::Result<PaginatedResponse<AnalyticsAttributeKey>, WorldError>>
    {
        Box::pin(async move { self.read_analytics(|analytics| analytics.attributes(input)) })
    }
}

impl AnalyticsSteps for Storage {
    fn get(
        &self,
        input: AnalyticsStepsGetInput,
    ) -> BoxFuture<'_, std::result::Result<AnalyticsStep, WorldError>> {
        Box::pin(async move { self.read_analytics(|analytics| analytics.step(input)) })
    }

    fn list(
        &self,
        input: AnalyticsStepsListInput,
    ) -> BoxFuture<'_, std::result::Result<PaginatedResponse<AnalyticsStep>, WorldError>> {
        Box::pin(async move { self.read_analytics(|analytics| analytics.steps(input)) })
    }
}

impl AnalyticsEvents for Storage {
    fn get(
        &self,
        input: AnalyticsEventsGetInput,
    ) -> BoxFuture<'_, std::result::Result<AnalyticsEvent, WorldError>> {
        Box::pin(async move { self.read_analytics(|analytics| analytics.event(input)) })
    }

    fn get_many(
        &self,
        input: AnalyticsEventsGetManyInput,
    ) -> BoxFuture<'_, std::result::Result<Vec<AnalyticsEvent>, WorldError>> {
        Box::pin(async move { self.read_analytics(|analytics| analytics.events_by_ids(input)) })
    }

    fn list(
        &self,
        input: AnalyticsEventsListInput,
    ) -> BoxFuture<'_, std::result::Result<PaginatedResponse<AnalyticsEvent>, WorldError>> {
        Box::pin(async move { self.read_analytics(|analytics| analytics.events(input)) })
    }

    fn list_by_correlation_id(
        &self,
        input: AnalyticsEventsListByCorrelationIdInput,
    ) -> BoxFuture<'_, std::result::Result<PaginatedResponse<AnalyticsEvent>, WorldError>> {
        Box::pin(async move { self.read_analytics(|analytics| analytics.correlated_events(input)) })
    }
}

impl AnalyticsHooks for Storage {
    fn get(
        &self,
        input: AnalyticsHooksGetInput,
    ) -> BoxFuture<'_, std::result::Result<AnalyticsHook, WorldError>> {
        Box::pin(async move { self.read_analytics(|analytics| analytics.hook(input)) })
    }

    /// On the write connection, since it creates its index the first time.
    fn list(
        &self,
        input: AnalyticsHooksListInput,
    ) -> BoxFuture<'_, std::result::Result<PaginatedResponse<AnalyticsHook>, WorldError>> {
        Box::pin(async move {
            let writer = self.writer().await;
            writer.snapshot(|database| database.analytics().hooks(input).map_err(fail_error))
        })
    }
}

impl AnalyticsWaits for Storage {
    fn get(
        &self,
        input: AnalyticsWaitsGetInput,
    ) -> BoxFuture<'_, std::result::Result<AnalyticsWait, WorldError>> {
        Box::pin(async move { self.read_analytics(|analytics| analytics.wait(input)) })
    }

    fn list(
        &self,
        input: AnalyticsWaitsListInput,
    ) -> BoxFuture<'_, std::result::Result<PaginatedResponse<AnalyticsWait>, WorldError>> {
        Box::pin(async move { self.read_analytics(|analytics| analytics.waits(input)) })
    }
}

impl Storage {
    fn read_analytics<T>(
        &self,
        read: impl FnOnce(&Analytics<'_>) -> Result<T>,
    ) -> std::result::Result<T, WorldError> {
        self.read(|database| read(&database.analytics()).map_err(fail_error))
    }
}

impl Database {
    fn analytics(&self) -> Analytics<'_> {
        Analytics {
            db: &self.db,
            tag: self.config.tag.as_deref(),
        }
    }
}

/// A run's projection.
const RUN_COLUMNS: &str = "run_id, status, workflow_name, created_at,
  json_extract(doc, '$.deploymentId') AS deployment_id,
  json_extract(doc, '$.specVersion') AS spec_version,
  json_extract(doc, '$.attributes') AS attributes,
  COALESCE(json_extract(doc, '$.updatedAt.value'), json_extract(doc, '$.updatedAt')) AS updated_at,
  COALESCE(json_extract(doc, '$.startedAt.value'), json_extract(doc, '$.startedAt')) AS started_at,
  COALESCE(json_extract(doc, '$.completedAt.value'), json_extract(doc, '$.completedAt')) AS completed_at,
  json_extract(doc, '$.errorCode') AS error_code,
  json_extract(doc, '$.executionContext.workflowCoreVersion') AS core_version";

/// A step's projection.
const STEP_COLUMNS: &str = "run_id, step_id, created_at,
  json_extract(doc, '$.stepName') AS step_name,
  json_extract(doc, '$.status') AS status,
  json_extract(doc, '$.attempt') AS attempt,
  COALESCE(json_extract(doc, '$.updatedAt.value'), json_extract(doc, '$.updatedAt')) AS updated_at,
  COALESCE(json_extract(doc, '$.startedAt.value'), json_extract(doc, '$.startedAt')) AS started_at,
  COALESCE(json_extract(doc, '$.completedAt.value'), json_extract(doc, '$.completedAt')) AS completed_at,
  COALESCE(json_extract(doc, '$.retryAfter.value'), json_extract(doc, '$.retryAfter')) AS retry_after";

/// An event's projection from the table or alias `source`.
fn event_columns(source: &str) -> String {
    let doc = format!("{source}.doc");
    format!(
        "{source}.seq AS seq,
  {source}.event_type AS event_type,
  {source}.correlation_id AS correlation_id,
  json_extract({doc}, '$.eventId') AS event_id,
  json_extract({doc}, '$.specVersion') AS spec_version,
  {} AS created_at,
  {} AS resume_at,
  {} AS retry_after,
  json_extract({doc}, '$.eventData.errorCode') AS error_code,
  json_extract({doc}, '$.eventData.stepName') AS step_name,
  json_extract({doc}, '$.eventData.isWebhook') AS is_webhook,
  json_extract({doc}, '$.eventData.isSystem') AS is_system,
  json_extract({doc}, '$.eventData.startHook.token') IS NOT NULL AS has_start_hook",
        date_sql(&doc, "$.createdAt"),
        date_sql(&doc, "$.eventData.resumeAt"),
        date_sql(&doc, "$.eventData.retryAfter"),
    )
}

/// An event's projected columns.
struct EventRow {
    seq: i64,
    event_type: String,
    correlation_id: Option<String>,
    event_id: Value,
    spec_version: Value,
    created_at: Value,
    resume_at: Value,
    retry_after: Value,
    error_code: Value,
    step_name: Value,
    is_webhook: Value,
    is_system: Value,
    has_start_hook: Value,
}

/// What an event of a run needs from the run.
struct RunContext {
    run_id: String,
    workflow_name: String,
    deployment_id: String,
    created_at: Timestamp,
}

struct Analytics<'a> {
    db: &'a Connection,
    tag: Option<&'a str>,
}

impl Analytics<'_> {
    fn runs(&self, input: AnalyticsRunsListInput) -> Result<PaginatedResponse<AnalyticsRun>> {
        let method = "analytics.runs.list";
        let window = date_window(method, input.start_time, input.end_time)?;
        let limit = page_limit(method, &input.pagination, PAGE_LIMIT)?;
        let order = input.pagination.sort_order.unwrap_or(SortOrder::Desc);
        let mut clauses = Vec::new();
        let mut values: Vec<Value> = Vec::new();
        if let Some(name) = input.workflow_name {
            clauses.push("workflow_name = ?".to_owned());
            values.push(name.into());
        }
        if let Some(status) = input.status {
            clauses.push("status = ?".to_owned());
            values.push(errors::status_name(status).to_owned().into());
        }
        if let Some((start, end)) = window {
            let completed = date_sql("doc", "$.completedAt");
            clauses.push(format!(
                "created_at <= ? AND ({completed} IS NULL OR {completed} >= ?)"
            ));
            values.push(end.into());
            values.push(codec::iso(start).into());
        }
        if !input.attributes.is_empty() {
            check_attribute_filters(method, &input.attributes)?;
            for (key, value) in input.attributes {
                clauses.push(
                    "EXISTS (SELECT 1 FROM json_each(runs.doc, '$.attributes') AS attr
                          WHERE attr.key = ? AND attr.type = 'text' AND attr.value = ?)"
                        .to_owned(),
                );
                values.push(key.into());
                values.push(value.into());
            }
        }
        if let Some((sql, params)) = entity_cursor_clause(
            input.pagination.cursor.as_deref(),
            order,
            "created_at",
            "run_id",
        ) {
            clauses.push(sql);
            values.extend(params);
        }
        let direction = direction(order);
        let order_by = format!("ORDER BY created_at {direction}, run_id {direction}");
        values.push(i64::from(limit + 1).into());
        let runs = self.query(
            &format!(
                "SELECT {RUN_COLUMNS} FROM runs WHERE run_id IN (
                       SELECT run_id FROM runs {} {order_by} LIMIT ?)
                     {order_by}",
                where_clause(&clauses)
            ),
            values,
            run_of_row,
        )?;
        Ok(page(runs, limit, |run| {
            entity_cursor(run.created_at, &run.run_id.0)
        }))
    }

    fn attributes(
        &self,
        input: AnalyticsAttributesListInput,
    ) -> Result<PaginatedResponse<AnalyticsAttributeKey>> {
        let method = "analytics.attributes.list";
        let window = date_window(method, input.start_time, input.end_time)?;
        let limit = page_limit(method, &input.pagination, PAGE_LIMIT)?;
        let order = input.pagination.sort_order.unwrap_or(SortOrder::Asc);
        let updated = date_sql("r.doc", "$.updatedAt");
        let mut clauses = vec!["attr.type = 'text'".to_owned()];
        let mut values: Vec<Value> = Vec::new();
        if let Some(name) = input.workflow_name {
            clauses.push("r.workflow_name = ?".to_owned());
            values.push(name.into());
        }
        if let Some((start, end)) = window {
            let completed = date_sql("r.doc", "$.completedAt");
            clauses.push(format!(
                "r.created_at <= ? AND ({completed} IS NULL OR {completed} >= ?)"
            ));
            values.push(end.into());
            values.push(codec::iso(start).into());
        }
        if let Some(cursor) = input.pagination.cursor.filter(|cursor| !cursor.is_empty()) {
            clauses.push(
                if order == SortOrder::Asc {
                    "attr.key > ?"
                } else {
                    "attr.key < ?"
                }
                .to_owned(),
            );
            values.push(cursor.into());
        }
        values.push(i64::from(limit + 1).into());
        let direction = direction(order);
        let keys = self.query(
            &format!(
                "SELECT attr.key AS key, COUNT(*) AS run_count,
                       MIN(r.created_at) AS first_seen, MAX({updated}) AS last_seen
                     FROM runs AS r, json_each(r.doc, '$.attributes') AS attr
                     {} GROUP BY attr.key ORDER BY attr.key {direction} LIMIT ?",
                where_clause(&clauses)
            ),
            values,
            |row| {
                let first_seen_at = Timestamp(row.get(2)?);
                Ok(AnalyticsAttributeKey {
                    key: row.get(0)?,
                    run_count: row.get::<_, i64>(1)? as u64,
                    first_seen_at,
                    last_seen_at: to_date(row.get(3)?).unwrap_or(first_seen_at),
                })
            },
        )?;
        Ok(page(keys, limit, |last| last.key.clone()))
    }

    fn step(&self, input: AnalyticsStepsGetInput) -> Result<AnalyticsStep> {
        check_id("runId", &input.run_id.0)?;
        check_id("stepId", &input.step_id.0)?;
        let step = self
            .query(
                &format!("SELECT {STEP_COLUMNS} FROM steps WHERE run_id = ? AND step_id = ?"),
                vec![
                    input.run_id.0.clone().into(),
                    input.step_id.0.clone().into(),
                ],
                step_of_row,
            )?
            .pop()
            .ok_or_else(|| {
                not_found(format!(
                    "Step {} in run {} not found",
                    input.step_id, input.run_id
                ))
            })?;
        Ok(step)
    }

    fn steps(&self, input: AnalyticsStepsListInput) -> Result<PaginatedResponse<AnalyticsStep>> {
        let method = "analytics.steps.list";
        check_id("runId", &input.run_id.0)?;
        let limit = page_limit(method, &input.pagination, RUN_SCOPED_PAGE_LIMIT)?;
        let order = input.pagination.sort_order.unwrap_or(SortOrder::Desc);
        let mut clauses = vec!["run_id = ?".to_owned()];
        let mut values: Vec<Value> = vec![input.run_id.0.clone().into(), input.run_id.0.into()];
        if let Some((sql, params)) = entity_cursor_clause(
            input.pagination.cursor.as_deref(),
            order,
            "created_at",
            "step_id",
        ) {
            clauses.push(sql);
            values.extend(params);
        }
        values.push(i64::from(limit + 1).into());
        let direction = direction(order);
        let order_by = format!("ORDER BY created_at {direction}, step_id {direction}");
        let steps = self.query(
            &format!(
                "SELECT {STEP_COLUMNS} FROM steps WHERE run_id = ? AND step_id IN (
                       SELECT step_id FROM steps {} {order_by} LIMIT ?)
                     {order_by}",
                where_clause(&clauses)
            ),
            values,
            step_of_row,
        )?;
        Ok(page(steps, limit, |step| {
            entity_cursor(step.created_at, &step.step_id.0)
        }))
    }

    fn event(&self, input: AnalyticsEventsGetInput) -> Result<AnalyticsEvent> {
        check_id("runId", &input.run_id.0)?;
        check_id("eventId", &input.event_id.0)?;
        let run = self.run_context(&input.run_id.0)?;
        let event = match (run, input.event_id.slot()) {
            (Some(run), Some(seq)) => {
                let rows = self.query(
                    &format!(
                        "SELECT {} FROM events WHERE run_id = ? AND seq = ?",
                        event_columns("events")
                    ),
                    vec![input.run_id.0.clone().into(), (seq as i64).into()],
                    event_row,
                )?;
                self.events_of(&run, rows)?.pop()
            }
            _ => None,
        };
        let event = event.ok_or_else(|| {
            not_found(format!(
                "Event {} in run {} not found",
                input.event_id, input.run_id
            ))
        })?;
        Ok(event)
    }

    fn events_by_ids(&self, input: AnalyticsEventsGetManyInput) -> Result<Vec<AnalyticsEvent>> {
        let method = "analytics.events.getMany";
        check_id("runId", &input.run_id.0)?;
        let mut seen = BTreeSet::new();
        let unique: Vec<&EventId> = input
            .event_ids
            .iter()
            .filter(|id| seen.insert(id.0.as_str()))
            .collect();
        if unique.is_empty() {
            return Err(invalid_argument(
                method,
                "eventIds",
                "must contain at least one id".into(),
            ));
        }
        if unique.len() > EVENTS_GET_MANY_LIMIT {
            return Err(invalid_argument(
                method,
                "eventIds",
                format!(
                    "must contain at most {EVENTS_GET_MANY_LIMIT} unique ids (received {})",
                    unique.len()
                ),
            ));
        }
        for id in &unique {
            check_id("eventId", &id.0)?;
        }
        let seqs: Vec<u64> = unique.iter().filter_map(|id| id.slot()).collect();
        let events = match self.run_context(&input.run_id.0)? {
            Some(run) if !seqs.is_empty() => {
                let mut values: Vec<Value> = vec![input.run_id.0.clone().into()];
                values.extend(seqs.iter().map(|seq| Value::from(*seq as i64)));
                let rows = self.query(
                    &format!(
                        "SELECT {} FROM events WHERE run_id = ? AND seq IN ({}) ORDER BY seq",
                        event_columns("events"),
                        vec!["?"; seqs.len()].join(", ")
                    ),
                    values,
                    event_row,
                )?;
                self.events_of(&run, rows)?
            }
            _ => Vec::new(),
        };
        Ok(events)
    }

    fn events(&self, input: AnalyticsEventsListInput) -> Result<PaginatedResponse<AnalyticsEvent>> {
        let method = "analytics.events.list";
        check_id("runId", &input.run_id.0)?;
        if let Some(correlation_id) = &input.correlation_id {
            check_id("correlationId", correlation_id)?;
        }
        let limit = page_limit(method, &input.pagination, RUN_SCOPED_PAGE_LIMIT)?;
        self.read_events(
            &input.run_id.0,
            input.correlation_id.as_deref(),
            input.event_type,
            &input.pagination,
            limit,
        )
    }

    fn correlated_events(
        &self,
        input: AnalyticsEventsListByCorrelationIdInput,
    ) -> Result<PaginatedResponse<AnalyticsEvent>> {
        let method = "analytics.events.listByCorrelationId";
        check_id("runId", &input.run_id.0)?;
        check_id("correlationId", &input.correlation_id)?;
        let limit = page_limit(method, &input.pagination, RUN_SCOPED_PAGE_LIMIT)?;
        self.read_events(
            &input.run_id.0,
            Some(&input.correlation_id),
            None,
            &input.pagination,
            limit,
        )
    }

    fn hook(&self, input: AnalyticsHooksGetInput) -> Result<AnalyticsHook> {
        check_id("hookId", &input.hook_id.0)?;
        if let Some(run_id) = &input.run_id {
            check_id("runId", &run_id.0)?;
        }
        let run_id = match input.run_id {
            Some(run_id) => Some(run_id.0),
            None => self.run_of_hook(&input.hook_id.0)?,
        };
        let hook = match run_id {
            Some(run_id) => self.hook_creation(&run_id, &input.hook_id.0)?,
            None => None,
        };
        let hook = match hook {
            Some(hook) => self.with_latest_hook_event(hook)?,
            None => return Err(errors::hook_not_found().into()),
        };
        Ok(hook)
    }

    fn hooks(&self, input: AnalyticsHooksListInput) -> Result<PaginatedResponse<AnalyticsHook>> {
        let method = "analytics.hooks.list";
        check_id("runId", &input.run_id.0)?;
        let limit = page_limit(method, &input.pagination, PAGE_LIMIT)?;
        let order = input.pagination.sort_order.unwrap_or(SortOrder::Asc);
        let page = if self.ensure_hook_creations_index() {
            let hooks = self.hook_creations_page(
                &input.run_id.0,
                order,
                input.pagination.cursor.as_deref(),
                limit + 1,
            )?;
            page(hooks, limit, |last| {
                entity_cursor(last.created_at, &last.hook_id.0)
            })
        } else {
            // Without the index, the run's live hooks, as storage lists
            // them, rather than a scan of its history.
            let hooks = self.live_hook_creations(&input.run_id.0)?;
            page_in_memory(
                hooks,
                |hook| (hook.created_at, &hook.hook_id.0),
                &input.pagination,
                limit,
            )
        };
        let PaginatedResponse {
            data,
            cursor,
            has_more,
            page_info,
        } = page;
        Ok(PaginatedResponse {
            data: data
                .into_iter()
                .map(|hook| self.with_latest_hook_event(hook))
                .collect::<Result<_>>()?,
            cursor,
            has_more,
            page_info,
        })
    }

    fn wait(&self, input: AnalyticsWaitsGetInput) -> Result<AnalyticsWait> {
        check_id("runId", &input.run_id.0)?;
        check_id("waitId", &input.wait_id)?;
        let wait = self
            .run_waits(&input.run_id.0)?
            .into_iter()
            .find(|wait| wait.wait_id == input.wait_id)
            .ok_or_else(|| {
                not_found(format!(
                    "Wait {} in run {} not found",
                    input.wait_id, input.run_id
                ))
            })?;
        Ok(wait)
    }

    fn waits(&self, input: AnalyticsWaitsListInput) -> Result<PaginatedResponse<AnalyticsWait>> {
        let method = "analytics.waits.list";
        check_id("runId", &input.run_id.0)?;
        let limit = page_limit(method, &input.pagination, RUN_SCOPED_PAGE_LIMIT)?;
        let mut waits = self.run_waits(&input.run_id.0)?;
        if let Some(status) = input.status {
            waits.retain(|wait| wait.status == status);
        }
        Ok(page_in_memory(
            waits,
            |wait| (wait.created_at, &wait.wait_id),
            &input.pagination,
            limit,
        ))
    }

    /// `runs.get`: a run of this World's tag or an untagged one.
    fn run(&self, run_id: &str) -> Result<AnalyticsRun> {
        check_id("runId", run_id)?;
        let (sql, values): (String, Vec<Value>) = match self.tag {
            None => (
                format!("SELECT {RUN_COLUMNS} FROM runs WHERE run_id = ? AND tag IS NULL"),
                vec![run_id.to_owned().into()],
            ),
            Some(tag) => (
                format!(
                    "SELECT {RUN_COLUMNS} FROM runs WHERE run_id = ? AND (tag IS NULL OR tag = ?)"
                ),
                vec![run_id.to_owned().into(), tag.to_owned().into()],
            ),
        };
        self.query(&sql, values, run_of_row)?
            .pop()
            .ok_or_else(|| errors::run_not_found(run_id).into())
    }

    /// The rows `sql` reads, each read by `read`.
    fn query<T>(
        &self,
        sql: &str,
        values: Vec<Value>,
        read: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Vec<T>> {
        let rows = self
            .db
            .prepare_cached(sql)
            .and_then(|mut select| {
                select
                    .query_map(params_from_iter(values), read)?
                    .collect::<rusqlite::Result<Vec<T>>>()
            })
            .map_err(StoreError::from)?;
        Ok(rows)
    }

    /// The run an event belongs to, of any tag.
    fn run_context(&self, run_id: &str) -> Result<Option<RunContext>> {
        let row = self
            .db
            .prepare_cached(
                "SELECT workflow_name, created_at, json_extract(doc, '$.deploymentId') FROM runs WHERE run_id = ?",
            )
            .and_then(|mut select| {
                select
                    .query_row([run_id], |row| {
                        Ok(RunContext {
                            run_id: run_id.to_owned(),
                            workflow_name: row.get(0)?,
                            created_at: Timestamp(row.get(1)?),
                            deployment_id: to_str(row.get(2)?).unwrap_or_default(),
                        })
                    })
                    .optional()
            })
            .map_err(StoreError::from)?;
        Ok(row)
    }

    /// The events of `rows`, with the names of their steps.
    fn events_of(&self, run: &RunContext, rows: Vec<EventRow>) -> Result<Vec<AnalyticsEvent>> {
        let ids: BTreeSet<&str> = rows
            .iter()
            .filter(|row| row.event_type.starts_with("step_"))
            .filter_map(|row| row.correlation_id.as_deref())
            .collect();
        let mut names = BTreeMap::new();
        if !ids.is_empty() {
            let mut values: Vec<Value> = vec![run.run_id.clone().into()];
            values.extend(ids.iter().map(|id| Value::from((*id).to_owned())));
            for (step_id, name) in self.query(
                &format!(
                    "SELECT step_id, json_extract(doc, '$.stepName') FROM steps
                     WHERE run_id = ? AND step_id IN ({})",
                    vec!["?"; ids.len()].join(", ")
                ),
                values,
                |row| Ok((row.get::<_, String>(0)?, to_str(row.get(1)?))),
            )? {
                if let Some(name) = name {
                    names.insert(step_id, name);
                }
            }
        }
        rows.into_iter()
            .map(|row| {
                let event_type: EventType =
                    serde_json::from_value(serde_json::Value::String(row.event_type.clone()))
                        .map_err(|error| StoreError::Doc(error.to_string()))?;
                let step_name = row
                    .correlation_id
                    .as_ref()
                    .and_then(|id| names.get(id))
                    .filter(|name| !name.is_empty())
                    .cloned()
                    .or_else(|| to_str(row.step_name.clone()));
                let hook_created = event_type == EventType::HookCreated;
                Ok(AnalyticsEvent {
                    run_id: RunId(run.run_id.clone()),
                    event_id: to_str(row.event_id)
                        .map(EventId)
                        .unwrap_or_else(|| EventId::for_slot(row.seq as u64)),
                    event_type,
                    correlation_id: row.correlation_id,
                    entity_id: None,
                    step_name,
                    workflow_name: run.workflow_name.clone(),
                    deployment_id: run.deployment_id.clone(),
                    spec_version: to_num(row.spec_version),
                    run_created_at: run.created_at,
                    created_at: to_date(row.created_at).unwrap_or(run.created_at),
                    region: None,
                    vercel_id: None,
                    request_id: None,
                    compute_instance_id: None,
                    resume_at: to_date(row.resume_at),
                    retry_after: to_date(row.retry_after),
                    error_code: to_str(row.error_code),
                    workflow_core_version: None,
                    is_webhook: hook_created.then(|| to_bool(&row.is_webhook).unwrap_or(false)),
                    is_system: hook_created.then(|| to_bool(&row.is_system).unwrap_or(false)),
                    workflow_encryption_enabled: None,
                })
            })
            .collect()
    }

    /// `readEvents`: a page of a run's events, of one correlation ID or
    /// event type when given; an empty page for a run that does not exist.
    fn read_events(
        &self,
        run_id: &str,
        correlation_id: Option<&str>,
        event_type: Option<EventType>,
        pagination: &PaginationOptions,
        limit: u32,
    ) -> Result<PaginatedResponse<AnalyticsEvent>> {
        let Some(run) = self.run_context(run_id)? else {
            return Ok(PaginatedResponse::default());
        };
        let order = pagination.sort_order.unwrap_or(SortOrder::Asc);
        let source = match correlation_id {
            Some(_) => "events INDEXED BY events_by_correlation",
            None => "events",
        };
        let mut clauses = vec!["run_id = ?".to_owned()];
        let mut values: Vec<Value> = vec![run_id.to_owned().into()];
        if let Some(correlation_id) = correlation_id {
            clauses.push("correlation_id = ?".into());
            values.push(correlation_id.to_owned().into());
        }
        if let Some(event_type) = event_type {
            clauses.push("event_type = ?".into());
            values.push(event_type.as_str().to_owned().into());
        }
        if let Some(after) = parse_event_cursor(pagination.cursor.as_deref()) {
            clauses.push(
                if order == SortOrder::Asc {
                    "seq > ?"
                } else {
                    "seq < ?"
                }
                .into(),
            );
            values.push((after as i64).into());
        }
        values.push(i64::from(limit + 1).into());
        let mut rows = self.query(
            &format!(
                "SELECT {} FROM {source} WHERE {} ORDER BY seq {} LIMIT ?",
                event_columns("events"),
                clauses.join(" AND "),
                direction(order)
            ),
            values,
            event_row,
        )?;
        let has_more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let data = self.events_of(&run, rows)?;
        Ok(PaginatedResponse {
            cursor: data.last().map(|event| event_cursor(&event.event_id)),
            data,
            has_more,
            page_info: None,
        })
    }

    /// A hook's newest event of `types`: its type and time.
    fn latest_hook_event(
        &self,
        run_id: &str,
        hook_id: &str,
        types: &[&str],
    ) -> Result<Option<(String, Value)>> {
        let mut values: Vec<Value> = vec![run_id.to_owned().into(), hook_id.to_owned().into()];
        values.extend(types.iter().map(|kind| Value::from((*kind).to_owned())));
        Ok(self
            .query(
                &format!(
                    "SELECT event_type, {} FROM events INDEXED BY events_by_correlation
                     WHERE run_id = ? AND correlation_id = ? AND event_type IN ({})
                     ORDER BY seq DESC LIMIT 1",
                    date_sql("doc", "$.createdAt"),
                    vec!["?"; types.len()].join(", ")
                ),
                values,
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?
            .pop())
    }

    /// `withLatestHookEvent`: a created hook brought up to date from its
    /// newest delivery or disposal.
    fn with_latest_hook_event(&self, mut hook: AnalyticsHook) -> Result<AnalyticsHook> {
        let Some((kind, at)) = self.latest_hook_event(
            &hook.run_id.0,
            &hook.hook_id.0,
            &["hook_received", "hook_disposed"],
        )?
        else {
            return Ok(hook);
        };
        let Some(at) = to_date(at) else {
            return Ok(hook);
        };
        if kind == "hook_disposed" {
            let received = self
                .latest_hook_event(&hook.run_id.0, &hook.hook_id.0, &["hook_received"])?
                .and_then(|(_, at)| to_date(at));
            hook.status = AnalyticsHookStatus::Disposed;
            hook.disposed_at = Some(at);
            hook.updated_at = at;
            if received.is_some() {
                hook.received_at = received;
            }
        } else {
            hook.status = AnalyticsHookStatus::Received;
            hook.received_at = Some(at);
            hook.updated_at = at;
        }
        Ok(hook)
    }

    /// Creates the index of hook creations once; false when it cannot be
    /// created, such as in a read-only data directory.
    fn ensure_hook_creations_index(&self) -> bool {
        self.db
            .execute_batch(&format!(
                "CREATE INDEX IF NOT EXISTS {HOOK_CREATIONS_INDEX}
                 ON events (run_id, {}, correlation_id)
                 WHERE event_type IN ('hook_created', 'hook_conflict')",
                date_sql("doc", "$.createdAt")
            ))
            .is_ok()
    }

    /// The run's live hooks, as created.
    fn live_hook_creations(&self, run_id: &str) -> Result<Vec<AnalyticsHook>> {
        let ids = self.query(
            "SELECT hook_id FROM hooks WHERE run_id = ?",
            vec![run_id.to_owned().into()],
            |row| row.get::<_, String>(0),
        )?;
        let mut hooks = Vec::new();
        for hook_id in ids {
            if let Some(hook) = self.hook_creation(run_id, &hook_id)? {
                hooks.push(hook);
            }
        }
        Ok(hooks)
    }

    /// The run's start Hook, created by its run_created, if it has one.
    fn start_hook_creation(&self, run_id: &str) -> Result<Option<AnalyticsHook>> {
        let row = self
            .query(
                &format!(
                    "SELECT {} FROM events WHERE run_id = ? ORDER BY seq LIMIT 1",
                    event_columns("events")
                ),
                vec![run_id.to_owned().into()],
                event_row,
            )?
            .pop();
        Ok(fold_one(run_id, row))
    }

    /// A hook as created, from its creation event or the run's start.
    fn hook_creation(&self, run_id: &str, hook_id: &str) -> Result<Option<AnalyticsHook>> {
        if let Some(start) = self.start_hook_creation(run_id)?
            && start.hook_id.0 == hook_id
        {
            return Ok(Some(start));
        }
        let row = self
            .query(
                &format!(
                    "SELECT {} FROM events INDEXED BY events_by_correlation
                     WHERE run_id = ? AND correlation_id = ?
                       AND event_type IN ('hook_created', 'hook_conflict')
                     ORDER BY seq LIMIT 1",
                    event_columns("events")
                ),
                vec![run_id.to_owned().into(), hook_id.to_owned().into()],
                event_row,
            )?
            .pop();
        Ok(fold_one(run_id, row))
    }

    /// Up to `count` of the run's hooks as created, after `cursor`, in
    /// `(createdAt, hookId)` order, the start Hook among them.
    fn hook_creations_page(
        &self,
        run_id: &str,
        order: SortOrder,
        cursor: Option<&str>,
        count: u32,
    ) -> Result<Vec<AnalyticsHook>> {
        let created_at = date_sql("doc", "$.createdAt");
        let direction = direction(order);
        let op = if order == SortOrder::Asc { ">" } else { "<" };
        let parsed = parse_entity_cursor(cursor);
        let mut values: Vec<Value> = vec![run_id.to_owned().into()];
        let clause = match parsed {
            None => String::new(),
            Some((time, None)) => {
                values.push(codec::iso(time).into());
                format!("AND {created_at} {op} ?")
            }
            Some((time, Some(id))) => {
                values.push(codec::iso(time).into());
                values.push(codec::iso(time).into());
                values.push(id.to_owned().into());
                format!("AND ({created_at} {op} ? OR ({created_at} = ? AND correlation_id {op} ?))")
            }
        };
        values.push(i64::from(count).into());
        let rows = self.query(
            &format!(
                "SELECT {} FROM events AS e INDEXED BY {HOOK_CREATIONS_INDEX}
                 WHERE e.run_id = ? AND e.event_type IN ('hook_created', 'hook_conflict')
                   AND e.seq = (
                     SELECT MIN(f.seq) FROM events AS f INDEXED BY events_by_correlation
                     WHERE f.run_id = e.run_id AND f.correlation_id = e.correlation_id
                       AND f.event_type IN ('hook_created', 'hook_conflict')
                   ) {clause}
                 ORDER BY {created_at} {direction}, correlation_id {direction} LIMIT ?",
                event_columns("e")
            ),
            values,
            event_row,
        )?;
        let mut hooks: Vec<AnalyticsHook> = Vec::new();
        for row in rows {
            fold_hook_event(&mut hooks, run_id, row);
        }
        let ordered = |hook: &AnalyticsHook| (hook.created_at, hook.hook_id.0.clone());
        if let Some(start) = self.start_hook_creation(run_id)?
            && !hooks.iter().any(|hook| hook.hook_id == start.hook_id)
        {
            let after_cursor = match parsed {
                None => true,
                Some((time, id)) => {
                    let by_time = start.created_at.0.cmp(&time);
                    let by_time = if order == SortOrder::Asc {
                        by_time
                    } else {
                        by_time.reverse()
                    };
                    by_time.is_gt()
                        || id.is_some_and(|id| {
                            let by_id = start.hook_id.0.as_str().cmp(id);
                            let by_id = if order == SortOrder::Asc {
                                by_id
                            } else {
                                by_id.reverse()
                            };
                            start.created_at.0 == time && by_id.is_gt()
                        })
                }
            };
            if after_cursor {
                hooks.push(start);
                hooks.sort_by_key(ordered);
                if order == SortOrder::Desc {
                    hooks.reverse();
                }
            }
        }
        hooks.truncate(count as usize);
        Ok(hooks)
    }

    /// `runOfHook`: the run of a hook, found without its run's ID.
    fn run_of_hook(&self, hook_id: &str) -> Result<Option<String>> {
        let single = |sql: &str, value: String| -> Result<Option<String>> {
            Ok(self.query(sql, vec![value.into()], |row| row.get(0))?.pop())
        };
        if let Some(run_id) = single(
            "SELECT run_id FROM hooks WHERE hook_id = ?",
            hook_id.to_owned(),
        )? {
            return Ok(Some(run_id));
        }
        if let Some(run_id) = single(
            "SELECT run_id FROM hook_disposals WHERE hook_id = ?",
            hook_id.to_owned(),
        )? {
            return Ok(Some(run_id));
        }
        if let Some(body) = hook_id.strip_prefix("hook_") {
            let start_run = format!("wrun_{body}");
            if single(
                "SELECT run_id FROM runs WHERE run_id = ? AND json_extract(doc, '$.startHook.token') IS NOT NULL",
                start_run.clone(),
            )?
            .is_some()
            {
                return Ok(Some(start_run));
            }
        }
        single(
            "SELECT run_id FROM events WHERE correlation_id = ? AND event_type IN ('hook_created', 'hook_conflict') LIMIT 1",
            hook_id.to_owned(),
        )
    }

    /// Every wait of a run, rebuilt from its wait events.
    fn run_waits(&self, run_id: &str) -> Result<Vec<AnalyticsWait>> {
        let rows = self.query(
            &format!(
                "SELECT {} FROM events WHERE run_id = ? AND event_type IN ('wait_created', 'wait_completed') ORDER BY seq",
                event_columns("events")
            ),
            vec![run_id.to_owned().into()],
            event_row,
        )?;
        let mut waits: Vec<AnalyticsWait> = Vec::new();
        for row in rows {
            let (Some(at), Some(wait_id)) = (to_date(row.created_at), row.correlation_id) else {
                continue;
            };
            let wait = waits.iter_mut().find(|wait| wait.wait_id == wait_id);
            if row.event_type == "wait_created" {
                if wait.is_none() {
                    waits.push(AnalyticsWait {
                        run_id: RunId(run_id.to_owned()),
                        wait_id,
                        status: WaitStatus::Waiting,
                        resume_at: to_date(row.resume_at),
                        created_at: at,
                        updated_at: at,
                        completed_at: None,
                        workflow_core_version: None,
                        workflow_encryption_enabled: None,
                    });
                }
            } else if let Some(wait) = wait
                && wait.status == WaitStatus::Waiting
            {
                wait.status = WaitStatus::Completed;
                wait.completed_at = Some(at);
                wait.updated_at = at;
            }
        }
        Ok(waits)
    }
}

/// `foldHookEvent`: applies one hook event, or a run_created that admitted
/// a start Hook, to `hooks`.
fn fold_hook_event(hooks: &mut Vec<AnalyticsHook>, run_id: &str, row: EventRow) {
    let Some(at) = to_date(row.created_at.clone()) else {
        return;
    };
    let start_hook = start_hook_of(run_id, &row);
    let created = start_hook.clone().or_else(|| {
        matches!(row.event_type.as_str(), "hook_created" | "hook_conflict")
            .then(|| row.correlation_id.clone())
            .flatten()
    });
    if let Some(created) = created {
        if hooks.iter().any(|hook| hook.hook_id.0 == created) {
            return;
        }
        let is_start = start_hook.is_some();
        hooks.push(AnalyticsHook {
            run_id: RunId(run_id.to_owned()),
            hook_id: HookId(created),
            status: if row.event_type == "hook_conflict" {
                AnalyticsHookStatus::Conflict
            } else {
                AnalyticsHookStatus::Created
            },
            created_at: at,
            updated_at: at,
            received_at: None,
            disposed_at: None,
            is_webhook: Some(!is_start && to_bool(&row.is_webhook).unwrap_or(false)),
            is_system: Some(!is_start && to_bool(&row.is_system).unwrap_or(false)),
            workflow_core_version: None,
            workflow_encryption_enabled: None,
        });
        return;
    }
    let Some(hook) = row
        .correlation_id
        .as_ref()
        .and_then(|id| hooks.iter_mut().find(|hook| hook.hook_id.0 == *id))
    else {
        return;
    };
    match row.event_type.as_str() {
        "hook_received" => {
            if hook.status != AnalyticsHookStatus::Disposed {
                hook.status = AnalyticsHookStatus::Received;
            }
            hook.received_at = Some(at);
            hook.updated_at = at;
        }
        "hook_disposed" => {
            hook.status = AnalyticsHookStatus::Disposed;
            hook.disposed_at = Some(at);
            hook.updated_at = at;
        }
        _ => {}
    }
}

/// One hook from its creation event.
fn fold_one(run_id: &str, row: Option<EventRow>) -> Option<AnalyticsHook> {
    let mut hooks = Vec::new();
    fold_hook_event(&mut hooks, run_id, row?);
    hooks.pop()
}

/// The start Hook's ID, when `row` is a run_created that admitted one.
fn start_hook_of(run_id: &str, row: &EventRow) -> Option<String> {
    if row.event_type != "run_created" || to_bool(&row.has_start_hook) != Some(true) {
        return None;
    }
    run_id
        .strip_prefix("wrun_")
        .filter(|body| !body.is_empty())
        .map(|body| format!("hook_{body}"))
}

/// The page of the first `limit` of `rows`, which hold at most one more.
fn page<T>(mut rows: Vec<T>, limit: u32, cursor_of: impl Fn(&T) -> String) -> PaginatedResponse<T> {
    let has_more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    PaginatedResponse {
        cursor: rows.last().map(cursor_of),
        data: rows,
        has_more,
        page_info: None,
    }
}

/// `pageInMemory`: a page of rows rebuilt in memory, ordered by
/// `(createdAt, id)`, oldest first unless asked otherwise, and paged with
/// `<ISO time>|<id>` cursors.
fn page_in_memory<T>(
    mut rows: Vec<T>,
    key: impl Fn(&T) -> (Timestamp, &str),
    pagination: &PaginationOptions,
    limit: u32,
) -> PaginatedResponse<T> {
    let descending = pagination.sort_order == Some(SortOrder::Desc);
    let compare = |a: (Timestamp, &str), b: (Timestamp, &str)| {
        let ordering = a.cmp(&b);
        if descending {
            ordering.reverse()
        } else {
            ordering
        }
    };
    rows.sort_by(|a, b| compare(key(a), key(b)));
    if let Some((time, id)) = parse_entity_cursor(pagination.cursor.as_deref()) {
        rows.retain(|row| {
            let (at, row_id) = key(row);
            match id {
                None => compare((at, ""), (Timestamp(time), "")).is_gt(),
                Some(id) => compare((at, row_id), (Timestamp(time), id)).is_gt(),
            }
        });
    }
    rows.truncate(limit as usize + 1);
    page(rows, limit, |last| {
        let (at, id) = key(last);
        entity_cursor(at, id)
    })
}

/// The run of a projected row.
fn run_of_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AnalyticsRun> {
    let created_at = Timestamp(row.get(3)?);
    let attributes = to_str(row.get(6)?)
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default();
    Ok(AnalyticsRun {
        run_id: RunId(row.get(0)?),
        status: parse_status(row.get(1)?)?,
        workflow_name: row.get(2)?,
        created_at,
        deployment_id: to_str(row.get(4)?).unwrap_or_default(),
        spec_version: to_num(row.get(5)?),
        attributes,
        updated_at: to_date(row.get(7)?).unwrap_or(created_at),
        started_at: to_date(row.get(8)?),
        completed_at: to_date(row.get(9)?),
        error_code: to_str(row.get(10)?),
        workflow_core_version: to_str(row.get(11)?),
        workflow_encryption_enabled: None,
    })
}

/// The step of a projected row.
fn step_of_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AnalyticsStep> {
    let created_at = Timestamp(row.get(2)?);
    Ok(AnalyticsStep {
        run_id: RunId(row.get(0)?),
        step_id: StepId(row.get(1)?),
        step_name: to_str(row.get(3)?),
        status: parse_status(row.get(4)?)?,
        attempt: to_num(row.get(5)?),
        created_at,
        updated_at: to_date(row.get(6)?).unwrap_or(created_at),
        started_at: to_date(row.get(7)?),
        completed_at: to_date(row.get(8)?),
        retry_after: to_date(row.get(9)?),
        error_code: None,
        workflow_core_version: None,
        workflow_encryption_enabled: None,
        compute_instance_id: None,
    })
}

/// The columns of [`event_columns`].
fn event_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<EventRow> {
    Ok(EventRow {
        seq: row.get(0)?,
        event_type: row.get(1)?,
        correlation_id: row.get(2)?,
        event_id: row.get(3)?,
        spec_version: row.get(4)?,
        created_at: row.get(5)?,
        resume_at: row.get(6)?,
        retry_after: row.get(7)?,
        error_code: row.get(8)?,
        step_name: row.get(9)?,
        is_webhook: row.get(10)?,
        is_system: row.get(11)?,
        has_start_hook: row.get(12)?,
    })
}

/// `pageLimit`: the call's limit, 1 to `max`, or the default.
fn page_limit(method: &str, pagination: &PaginationOptions, max: u32) -> Result<u32> {
    match pagination.limit {
        None => Ok(DEFAULT_PAGE_LIMIT),
        Some(limit) if (1..=max).contains(&limit) => Ok(limit),
        Some(limit) => Err(invalid_argument(
            method,
            "pagination.limit",
            format!("must be an integer between 1 and {max} (received {limit})"),
        )),
    }
}

/// `dateWindow`: the window as milliseconds, both ends or neither.
fn date_window(
    method: &str,
    start: Option<Timestamp>,
    end: Option<Timestamp>,
) -> Result<Option<(i64, i64)>> {
    match (start, end) {
        (None, None) => Ok(None),
        (None, Some(_)) => Err(invalid_argument(
            method,
            "startTime",
            "is required when endTime is provided; supply both or neither".into(),
        )),
        (Some(_), None) => Err(invalid_argument(
            method,
            "endTime",
            "is required when startTime is provided; supply both or neither".into(),
        )),
        (Some(start), Some(end)) if start > end => Err(invalid_argument(
            method,
            "startTime",
            format!(
                "must be before or equal to endTime (received startTime=\"{}\", endTime=\"{}\")",
                codec::iso(start.0),
                codec::iso(end.0)
            ),
        )),
        (Some(start), Some(end)) => Ok(Some((start.0, end.0))),
    }
}

/// `assertAttributeFilters`: at most 8 pairs of valid keys and values.
fn check_attribute_filters(method: &str, attributes: &BTreeMap<String, String>) -> Result<()> {
    if attributes.len() > MAX_ATTRIBUTE_FILTERS {
        return Err(invalid_argument(
            method,
            "attributes",
            format!(
                "may filter by at most {MAX_ATTRIBUTE_FILTERS} pairs (received {})",
                attributes.len()
            ),
        ));
    }
    for (key, value) in attributes {
        let length = key.encode_utf16().count();
        if length == 0 || length > ATTRIBUTE_KEY_MAX_LENGTH {
            return Err(invalid_argument(
                method,
                "attributes",
                format!(
                    "key must be 1 to {ATTRIBUTE_KEY_MAX_LENGTH} characters, received {length} in {}",
                    json_string(key)
                ),
            ));
        }
        if value.len() > ATTRIBUTE_VALUE_MAX_BYTES {
            return Err(invalid_argument(
                method,
                "attributes",
                format!(
                    "value for {} must be at most {ATTRIBUTE_VALUE_MAX_BYTES} UTF-8 bytes",
                    json_string(key)
                ),
            ));
        }
    }
    Ok(())
}

/// A date field of a stored document: a tagged `Date`'s value, or the
/// field as it is.
fn date_sql(doc: &str, path: &str) -> String {
    format!("COALESCE(json_extract({doc}, '{path}.value'), json_extract({doc}, '{path}'))")
}

/// A refusal of a malformed call, with world-local's `INVALID_ARGUMENT`.
fn invalid_argument(method: &str, field: &str, detail: String) -> Fail {
    errors::world_error(
        400,
        "INVALID_ARGUMENT",
        format!("{method}: {field} {detail}"),
    )
    .into()
}

/// A `WorkflowWorldError` with status 404.
fn not_found(message: String) -> Fail {
    errors::world_error(404, "", message).into()
}

fn parse_status(text: String) -> rusqlite::Result<Status> {
    serde_json::from_value(serde_json::Value::String(text)).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}

fn to_date(value: Value) -> Option<Timestamp> {
    match value {
        Value::Text(text) => codec::parse_iso(&text).map(Timestamp),
        Value::Integer(millis) => Some(Timestamp(millis)),
        Value::Real(millis) if millis.is_finite() => Some(Timestamp(millis as i64)),
        _ => None,
    }
}

fn to_str(value: Value) -> Option<String> {
    match value {
        Value::Text(text) => Some(text),
        _ => None,
    }
}

fn to_num(value: Value) -> Option<u32> {
    match value {
        Value::Integer(number) => u32::try_from(number).ok(),
        Value::Real(number) if number >= 0.0 && number <= f64::from(u32::MAX) => {
            Some(number as u32)
        }
        _ => None,
    }
}

fn to_bool(value: &Value) -> Option<bool> {
    match value {
        Value::Integer(1) => Some(true),
        Value::Integer(0) => Some(false),
        _ => None,
    }
}

/// A string as a JSON string literal.
fn json_string(text: &str) -> String {
    serde_json::Value::String(text.into()).to_string()
}
