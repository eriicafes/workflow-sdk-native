//! `world.analytics`: metadata-only reads of runs, attribute keys, steps,
//! events, hooks and waits, as the Local World serves them, from the World's tables. Runs, attribute keys and
//! steps are read from their tables; events from the log; hooks and waits
//! are rebuilt from their events, since their rows go when they end.
//!
//! The listings read runs of every job prefix and deployment. No listing
//! returns a page info.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value as Json;
use sqlx::Row;
use workflow_sdk_rs_core::rules::errors;
use workflow_sdk_rs_protocol::client::{
    AnalyticsAttributeKey, AnalyticsEvent, AnalyticsHook, AnalyticsHookStatus, AnalyticsRun,
    AnalyticsStep, AnalyticsWait, ClientCall, ClientResult, PaginatedResponse, PaginationOptions,
    SortOrder,
};
use workflow_sdk_rs_protocol::entities::{Run, Step};
use workflow_sdk_rs_protocol::event::{Event, EventType};
use workflow_sdk_rs_protocol::ids::{EventId, HookId, RunId};
use workflow_sdk_rs_protocol::status::WaitStatus;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::WorldError;

use super::codec::Sql;
use super::sql;
use super::store::{Db, Fail};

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

type Result<T> = std::result::Result<T, WorldError>;

/// Answers an analytics call, or `None` for any other call.
pub(super) async fn call(db: &Db, call: &ClientCall) -> Option<Result<ClientResult>> {
    let analytics = Analytics { db };
    Some(match call {
        ClientCall::AnalyticsRunsGet(input) => analytics
            .run(&input.run_id.0)
            .await
            .map(|run| ClientResult::AnalyticsRun(Box::new(run))),
        ClientCall::AnalyticsRunsList(input) => analytics.runs(input).await,
        ClientCall::AnalyticsAttributesList(input) => analytics.attributes(input).await,
        ClientCall::AnalyticsStepsGet(input) => analytics
            .step(&input.run_id.0, &input.step_id.0)
            .await
            .map(|step| ClientResult::AnalyticsStep(Box::new(step))),
        ClientCall::AnalyticsStepsList(input) => {
            analytics.steps(&input.run_id.0, &input.pagination).await
        }
        ClientCall::AnalyticsEventsGet(input) => analytics
            .event(&input.run_id.0, &input.event_id)
            .await
            .map(|event| ClientResult::AnalyticsEvent(Box::new(event))),
        ClientCall::AnalyticsEventsGetMany(input) => analytics
            .events_by_ids(&input.run_id.0, &input.event_ids)
            .await
            .map(ClientResult::AnalyticsEventsByIds),
        ClientCall::AnalyticsEventsList(input) => {
            let method = "analytics.events.list";
            match check_run(&input.run_id.0).and_then(|()| {
                if let Some(id) = &input.correlation_id {
                    errors::check_id("correlationId", id)?;
                }
                page_limit(method, &input.pagination, RUN_SCOPED_PAGE_LIMIT)
            }) {
                Ok(limit) => analytics
                    .read_events(
                        &input.run_id.0,
                        input.correlation_id.as_deref(),
                        input.event_type,
                        &input.pagination,
                        limit,
                    )
                    .await
                    .map(ClientResult::AnalyticsEvents),
                Err(error) => Err(error),
            }
        }
        ClientCall::AnalyticsEventsListByCorrelationId(input) => {
            let method = "analytics.events.listByCorrelationId";
            match check_run(&input.run_id.0).and_then(|()| {
                errors::check_id("correlationId", &input.correlation_id)?;
                page_limit(method, &input.pagination, RUN_SCOPED_PAGE_LIMIT)
            }) {
                Ok(limit) => analytics
                    .read_events(
                        &input.run_id.0,
                        Some(&input.correlation_id),
                        None,
                        &input.pagination,
                        limit,
                    )
                    .await
                    .map(ClientResult::AnalyticsEvents),
                Err(error) => Err(error),
            }
        }
        ClientCall::AnalyticsHooksGet(input) => analytics
            .hook(
                &input.hook_id.0,
                input.run_id.as_ref().map(|id| id.0.as_str()),
            )
            .await
            .map(|hook| ClientResult::AnalyticsHook(Box::new(hook))),
        ClientCall::AnalyticsHooksList(input) => {
            let method = "analytics.hooks.list";
            match check_run(&input.run_id.0)
                .and_then(|()| page_limit(method, &input.pagination, PAGE_LIMIT))
            {
                Ok(limit) => analytics.run_hooks(&input.run_id.0).await.map(|hooks| {
                    let pagination = PaginationOptions {
                        sort_order: Some(input.pagination.sort_order.unwrap_or(SortOrder::Asc)),
                        ..input.pagination.clone()
                    };
                    ClientResult::AnalyticsHooks(page_in_memory(
                        hooks,
                        |hook| (hook.created_at, hook.hook_id.0.as_str()),
                        &pagination,
                        limit,
                    ))
                }),
                Err(error) => Err(error),
            }
        }
        ClientCall::AnalyticsWaitsGet(input) => {
            match check_run(&input.run_id.0)
                .and_then(|()| errors::check_id("waitId", &input.wait_id))
            {
                Ok(()) => analytics
                    .run_waits(&input.run_id.0)
                    .await
                    .and_then(|waits| {
                        waits
                            .into_iter()
                            .find(|wait| wait.wait_id == input.wait_id)
                            .map(|wait| ClientResult::AnalyticsWait(Box::new(wait)))
                            .ok_or_else(|| {
                                not_found(format!(
                                    "Wait {} in run {} not found",
                                    input.wait_id, input.run_id
                                ))
                            })
                    }),
                Err(error) => Err(error),
            }
        }
        ClientCall::AnalyticsWaitsList(input) => {
            let method = "analytics.waits.list";
            match check_run(&input.run_id.0)
                .and_then(|()| page_limit(method, &input.pagination, RUN_SCOPED_PAGE_LIMIT))
            {
                Ok(limit) => analytics.run_waits(&input.run_id.0).await.map(|mut waits| {
                    if let Some(status) = input.status {
                        waits.retain(|wait| wait.status == status);
                    }
                    ClientResult::AnalyticsWaits(page_in_memory(
                        waits,
                        |wait| (wait.created_at, wait.wait_id.as_str()),
                        &input.pagination,
                        limit,
                    ))
                }),
                Err(error) => Err(error),
            }
        }
        _ => return None,
    })
}

/// What an event of a run needs from the run.
struct RunContext {
    run_id: String,
    workflow_name: String,
    deployment_id: String,
    created_at: Timestamp,
}

struct Analytics<'a> {
    db: &'a Db,
}

impl Analytics<'_> {
    async fn objects(&self, sql: Sql) -> Result<Vec<Json>> {
        self.db.objects(sql).await.map_err(Fail::into_world)
    }

    /// `runs.get`.
    async fn run(&self, run_id: &str) -> Result<AnalyticsRun> {
        check_run(run_id)?;
        let mut sql = self.db.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_runs r WHERE r.id = ",
            sql::run_object(false)
        ))
        .text(run_id);
        match self.objects(sql).await?.pop() {
            Some(value) => Ok(analytics_run(read(sql::run(value))?)),
            None => Err(errors::run_not_found(run_id)),
        }
    }

    /// `runs.list`: newest first unless asked otherwise.
    async fn runs(
        &self,
        input: &workflow_sdk_rs_protocol::client::AnalyticsRunsListInput,
    ) -> Result<ClientResult> {
        let method = "analytics.runs.list";
        let window = date_window(method, input.start_time, input.end_time)?;
        let limit = page_limit(method, &input.pagination, PAGE_LIMIT)?;
        check_attribute_filters(method, &input.attributes)?;
        let order = input.pagination.sort_order.unwrap_or(SortOrder::Desc);
        let mut sql = self.db.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_runs r WHERE true",
            sql::run_object(false)
        ));
        if let Some(name) = &input.workflow_name {
            sql.push(" AND r.name = ").text(name);
        }
        if let Some(status) = input.status {
            sql.push(" AND r.status = ")
                .text(errors::status_name(status));
        }
        if let Some((start, end)) = window {
            sql.push(" AND r.created_at <= ")
                .time(end)
                .push(" AND (r.completed_at IS NULL OR r.completed_at >= ")
                .time(start)
                .push(")");
        }
        if !input.attributes.is_empty() {
            sql.push(" AND r.attributes @> ")
                .json(&serde_json::to_value(&input.attributes).unwrap_or_default());
        }
        cursor_clause(
            &mut sql,
            input.pagination.cursor.as_deref(),
            order,
            "r.created_at",
            "r.id",
        );
        let direction = direction(order);
        sql.push(&format!(
            " ORDER BY r.created_at {direction}, r.id {direction} LIMIT "
        ))
        .int(i64::from(limit) + 1);
        let runs = self
            .objects(sql)
            .await?
            .into_iter()
            .map(|value| read(sql::run(value)).map(analytics_run))
            .collect::<Result<Vec<_>>>()?;
        Ok(ClientResult::AnalyticsRuns(page(runs, limit, |run| {
            entity_cursor(run.created_at, &run.run_id.0)
        })))
    }

    /// `attributes.list`: the attribute keys of the runs, by key.
    async fn attributes(
        &self,
        input: &workflow_sdk_rs_protocol::client::AnalyticsAttributesListInput,
    ) -> Result<ClientResult> {
        let method = "analytics.attributes.list";
        let window = date_window(method, input.start_time, input.end_time)?;
        let limit = page_limit(method, &input.pagination, PAGE_LIMIT)?;
        let order = input.pagination.sort_order.unwrap_or(SortOrder::Asc);
        let mut sql = self.db.sql();
        sql.push(&format!(
            "SELECT jsonb_build_object('key', key, 'runCount', count(*), 'firstSeenAt', {}, 'lastSeenAt', {}) FROM workflow.workflow_runs r, jsonb_object_keys(r.attributes) AS key WHERE true",
            super::codec::millis("min(r.created_at)"),
            super::codec::millis("max(r.updated_at)"),
        ));
        if let Some(name) = &input.workflow_name {
            sql.push(" AND r.name = ").text(name);
        }
        if let Some((start, end)) = window {
            sql.push(" AND r.created_at <= ")
                .time(end)
                .push(" AND (r.completed_at IS NULL OR r.completed_at >= ")
                .time(start)
                .push(")");
        }
        if let Some(cursor) = input.pagination.cursor.as_deref().filter(|c| !c.is_empty()) {
            sql.push(if order == SortOrder::Asc {
                " AND key COLLATE \"C\" > "
            } else {
                " AND key COLLATE \"C\" < "
            })
            .text(cursor);
        }
        sql.push(&format!(
            " GROUP BY key ORDER BY key COLLATE \"C\" {} LIMIT ",
            direction(order)
        ))
        .int(i64::from(limit) + 1);
        let keys = self
            .objects(sql)
            .await?
            .into_iter()
            .map(|value| {
                Ok(AnalyticsAttributeKey {
                    key: value["key"].as_str().unwrap_or_default().to_owned(),
                    run_count: value["runCount"].as_u64().unwrap_or(0),
                    first_seen_at: Timestamp(value["firstSeenAt"].as_i64().unwrap_or(0)),
                    last_seen_at: Timestamp(
                        value["lastSeenAt"]
                            .as_i64()
                            .or(value["firstSeenAt"].as_i64())
                            .unwrap_or(0),
                    ),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(ClientResult::AnalyticsAttributes(page(
            keys,
            limit,
            |last| last.key.clone(),
        )))
    }

    /// `steps.get`.
    async fn step(&self, run_id: &str, step_id: &str) -> Result<AnalyticsStep> {
        check_run(run_id)?;
        errors::check_id("stepId", step_id)?;
        let mut sql = self.db.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_steps s WHERE s.run_id = ",
            sql::step_object(false)
        ))
        .text(run_id)
        .push(" AND s.step_id = ")
        .text(step_id);
        match self.objects(sql).await?.pop() {
            Some(value) => Ok(analytics_step(read(sql::step(value))?)),
            None => Err(not_found(format!(
                "Step {step_id} in run {run_id} not found"
            ))),
        }
    }

    /// `steps.list`: newest first unless asked otherwise.
    async fn steps(&self, run_id: &str, pagination: &PaginationOptions) -> Result<ClientResult> {
        check_run(run_id)?;
        let limit = page_limit("analytics.steps.list", pagination, RUN_SCOPED_PAGE_LIMIT)?;
        let order = pagination.sort_order.unwrap_or(SortOrder::Desc);
        let mut sql = self.db.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_steps s WHERE s.run_id = ",
            sql::step_object(false)
        ))
        .text(run_id);
        cursor_clause(
            &mut sql,
            pagination.cursor.as_deref(),
            order,
            "s.created_at",
            "s.step_id",
        );
        let direction = direction(order);
        sql.push(&format!(
            " ORDER BY s.created_at {direction}, s.step_id {direction} LIMIT "
        ))
        .int(i64::from(limit) + 1);
        let steps = self
            .objects(sql)
            .await?
            .into_iter()
            .map(|value| read(sql::step(value)).map(analytics_step))
            .collect::<Result<Vec<_>>>()?;
        Ok(ClientResult::AnalyticsSteps(page(steps, limit, |step| {
            entity_cursor(step.created_at, &step.step_id.0)
        })))
    }

    /// The run an event belongs to.
    async fn run_context(&self, run_id: &str) -> Result<Option<RunContext>> {
        let row = self
            .db
            .queries
            .fetch_optional(
                sqlx::query(sqlx::AssertSqlSafe(super::schema::qualify(
                    &format!(
                        "SELECT name, deployment_id, {} FROM workflow.workflow_runs WHERE id = $1",
                        super::codec::millis("created_at")
                    ),
                    &self.db.schema,
                )))
                .bind(run_id),
            )
            .await
            .map_err(|error| Fail::from(error).into_world())?;
        Ok(row.map(|row| RunContext {
            run_id: run_id.to_owned(),
            workflow_name: row.try_get(0).unwrap_or_default(),
            deployment_id: row.try_get(1).unwrap_or_default(),
            created_at: Timestamp(row.try_get(2).unwrap_or_default()),
        }))
    }

    /// The events `sql` selects, with their data.
    async fn read_log(&self, sql: Sql) -> Result<Vec<Event>> {
        self.objects(sql)
            .await?
            .into_iter()
            .map(|value| read(sql::event(value)))
            .collect()
    }

    /// The analytics events of `events`, with the names of their steps.
    async fn events_of(&self, run: &RunContext, events: Vec<Event>) -> Result<Vec<AnalyticsEvent>> {
        let ids: BTreeSet<&str> = events
            .iter()
            .filter(|event| event.kind.event_type().as_str().starts_with("step_"))
            .map(|event| event.correlation_id.as_str())
            .filter(|id| !id.is_empty())
            .collect();
        let mut names = BTreeMap::new();
        if !ids.is_empty() {
            let ids: Vec<&str> = ids.into_iter().collect();
            let mut sql = self.db.sql();
            sql.push("SELECT jsonb_build_object('stepId', step_id, 'stepName', step_name) FROM workflow.workflow_steps WHERE run_id = ")
                .text(&run.run_id)
                .push(" AND step_id = ANY(")
                .text_array(&ids)
                .push(")");
            for value in self.objects(sql).await? {
                if let (Some(id), Some(name)) =
                    (value["stepId"].as_str(), value["stepName"].as_str())
                {
                    names.insert(id.to_owned(), name.to_owned());
                }
            }
        }
        Ok(events
            .into_iter()
            .map(|event| analytics_event(run, event, &names))
            .collect())
    }

    /// `events.get`.
    async fn event(&self, run_id: &str, event_id: &EventId) -> Result<AnalyticsEvent> {
        check_run(run_id)?;
        errors::check_id("eventId", &event_id.0)?;
        let missing = || not_found(format!("Event {event_id} in run {run_id} not found"));
        let Some(run) = self.run_context(run_id).await? else {
            return Err(missing());
        };
        let mut sql = self.db.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_events e WHERE e.run_id = ",
            sql::event_object(true)
        ))
        .text(run_id)
        .push(" AND e.id = ")
        .text(&event_id.0);
        let events = self.read_log(sql).await?;
        self.events_of(&run, events)
            .await?
            .pop()
            .ok_or_else(missing)
    }

    /// `events.getMany`: the events of the IDs that exist, in log order.
    async fn events_by_ids(
        &self,
        run_id: &str,
        event_ids: &[EventId],
    ) -> Result<Vec<AnalyticsEvent>> {
        let method = "analytics.events.getMany";
        check_run(run_id)?;
        let mut seen = BTreeSet::new();
        let unique: Vec<&str> = event_ids
            .iter()
            .map(|id| id.0.as_str())
            .filter(|id| seen.insert(*id))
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
            errors::check_id("eventId", id)?;
        }
        let Some(run) = self.run_context(run_id).await? else {
            return Ok(Vec::new());
        };
        let mut sql = self.db.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_events e WHERE e.run_id = ",
            sql::event_object(true)
        ))
        .text(run_id)
        .push(" AND e.id = ANY(")
        .text_array(&unique)
        .push(") ORDER BY e.id");
        let events = self.read_log(sql).await?;
        self.events_of(&run, events).await
    }

    /// A page of a run's events, of one correlation ID or event type when
    /// given; an empty page for a run that does not exist.
    async fn read_events(
        &self,
        run_id: &str,
        correlation_id: Option<&str>,
        event_type: Option<EventType>,
        pagination: &PaginationOptions,
        limit: u32,
    ) -> Result<PaginatedResponse<AnalyticsEvent>> {
        let Some(run) = self.run_context(run_id).await? else {
            return Ok(PaginatedResponse::default());
        };
        let order = pagination.sort_order.unwrap_or(SortOrder::Asc);
        let mut sql = self.db.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_events e WHERE e.run_id = ",
            sql::event_object(true)
        ))
        .text(run_id);
        if let Some(correlation_id) = correlation_id {
            sql.push(" AND e.correlation_id = ").text(correlation_id);
        }
        if let Some(event_type) = event_type {
            sql.push(" AND e.type = ").text(event_type.as_str());
        }
        if let Some(after) = parse_event_cursor(pagination.cursor.as_deref()) {
            sql.push(if order == SortOrder::Asc {
                " AND e.id > "
            } else {
                " AND e.id < "
            })
            .text(&sql::event_id(after));
        }
        sql.push(&format!(" ORDER BY e.id {} LIMIT ", direction(order)))
            .int(i64::from(limit) + 1);
        let mut events = self.read_log(sql).await?;
        let has_more = events.len() > limit as usize;
        events.truncate(limit as usize);
        let data = self.events_of(&run, events).await?;
        Ok(PaginatedResponse {
            cursor: data.last().map(|event| format!("key:{}", event.event_id)),
            data,
            has_more,
            page_info: None,
        })
    }

    /// The events of a run's hooks, and its first event, in log order.
    async fn hook_events(&self, run_id: &str, hook_id: Option<&str>) -> Result<Vec<Event>> {
        let mut sql = self.db.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_events e WHERE e.run_id = ",
            sql::event_object(true)
        ))
        .text(run_id)
        .push(
            " AND (e.type IN ('hook_created', 'hook_conflict', 'hook_received', 'hook_disposed')",
        );
        if let Some(hook_id) = hook_id {
            sql.push(" AND e.correlation_id = ").text(hook_id);
        }
        sql.push(" OR e.id = ")
            .text(&sql::event_id(1))
            .push(") ORDER BY e.id");
        self.read_log(sql).await
    }

    /// Every hook of a run, rebuilt from its events.
    async fn run_hooks(&self, run_id: &str) -> Result<Vec<AnalyticsHook>> {
        let mut hooks = Vec::new();
        for event in self.hook_events(run_id, None).await? {
            fold_hook_event(&mut hooks, run_id, &event);
        }
        Ok(hooks)
    }

    /// `hooks.get`: a hook of its run, or of the run found by its ID.
    async fn hook(&self, hook_id: &str, run_id: Option<&str>) -> Result<AnalyticsHook> {
        errors::check_id("hookId", hook_id)?;
        if let Some(run_id) = run_id {
            check_run(run_id)?;
        }
        let run_id = match run_id {
            Some(run_id) => Some(run_id.to_owned()),
            None => self.run_of_hook(hook_id).await?,
        };
        let Some(run_id) = run_id else {
            return Err(errors::hook_not_found());
        };
        let mut hooks = Vec::new();
        for event in self.hook_events(&run_id, Some(hook_id)).await? {
            fold_hook_event(&mut hooks, &run_id, &event);
        }
        hooks
            .into_iter()
            .find(|hook| hook.hook_id.0 == hook_id)
            .ok_or_else(errors::hook_not_found)
    }

    /// The run of a hook, found without its run's ID.
    async fn run_of_hook(&self, hook_id: &str) -> Result<Option<String>> {
        let mut sql = self.db.sql();
        sql.push("SELECT to_jsonb(run_id) FROM (SELECT run_id FROM workflow.workflow_hooks WHERE hook_id = ")
            .text(hook_id)
            .push(" UNION ALL SELECT run_id FROM workflow.workflow_events WHERE correlation_id = ")
            .text(hook_id)
            .push(" AND type IN ('hook_created', 'hook_conflict') LIMIT 1) found");
        if let Some(Json::String(run_id)) = self.objects(sql).await?.pop() {
            return Ok(Some(run_id));
        }
        // A start Hook's run: `wrun_` and the hook's ULID.
        if let Some(body) = hook_id.strip_prefix("hook_") {
            let run_id = format!("wrun_{body}");
            let mut sql = self.db.sql();
            sql.push("SELECT to_jsonb(id) FROM workflow.workflow_runs WHERE id = ")
                .text(&run_id)
                .push(" AND start_hook_cbor IS NOT NULL");
            if !self.objects(sql).await?.is_empty() {
                return Ok(Some(run_id));
            }
        }
        Ok(None)
    }

    /// Every wait of a run, rebuilt from its wait events.
    async fn run_waits(&self, run_id: &str) -> Result<Vec<AnalyticsWait>> {
        let mut sql = self.db.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_events e WHERE e.run_id = ",
            sql::event_object(true)
        ))
        .text(run_id)
        .push(" AND e.type IN ('wait_created', 'wait_completed') ORDER BY e.id");
        let mut waits: Vec<AnalyticsWait> = Vec::new();
        for event in self.read_log(sql).await? {
            let wait_id = event.correlation_id.clone();
            if wait_id.is_empty() {
                continue;
            }
            let at = event.created_at;
            let existing = waits.iter_mut().find(|wait| wait.wait_id == wait_id);
            if event.kind.event_type() == EventType::WaitCreated {
                if existing.is_none() {
                    waits.push(AnalyticsWait {
                        run_id: RunId(run_id.to_owned()),
                        wait_id,
                        status: WaitStatus::Waiting,
                        resume_at: event_data(&event, "resumeAt").and_then(timestamp),
                        created_at: at,
                        updated_at: at,
                        completed_at: None,
                        workflow_core_version: None,
                        workflow_encryption_enabled: None,
                    });
                }
            } else if let Some(wait) = existing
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

/// A run's analytics projection.
fn analytics_run(run: Run) -> AnalyticsRun {
    let workflow_core_version = match run.execution_context.get("workflowCoreVersion") {
        Some(workflow_sdk_rs_protocol::value::Value::String(version)) => Some(version.clone()),
        _ => None,
    };
    AnalyticsRun {
        run_id: run.run_id,
        status: run.status,
        deployment_id: run.deployment_id,
        workflow_name: run.workflow_name,
        spec_version: Some(run.spec_version),
        attributes: run.attributes,
        created_at: run.created_at,
        updated_at: run.updated_at,
        started_at: run.started_at,
        completed_at: run.completed_at,
        error_code: Some(run.error_code).filter(|code| !code.is_empty()),
        workflow_core_version,
        workflow_encryption_enabled: None,
    }
}

/// A step's analytics projection.
fn analytics_step(step: Step) -> AnalyticsStep {
    AnalyticsStep {
        run_id: step.run_id,
        step_id: step.step_id,
        step_name: Some(step.step_name).filter(|name| !name.is_empty()),
        status: step.status,
        attempt: Some(step.attempt),
        created_at: step.created_at,
        updated_at: step.updated_at,
        started_at: step.started_at,
        completed_at: step.completed_at,
        retry_after: step.retry_after,
        error_code: None,
        workflow_core_version: None,
        workflow_encryption_enabled: None,
        compute_instance_id: None,
    }
}

/// A field of an event's data, as the event's JSON transport carries it.
fn event_data(event: &Event, field: &str) -> Option<Json> {
    let kind = serde_json::to_value(&event.kind).ok()?;
    kind.get("data")?.get(field).cloned()
}

fn timestamp(value: Json) -> Option<Timestamp> {
    value.as_i64().map(Timestamp)
}

/// An event's analytics projection.
fn analytics_event(
    run: &RunContext,
    event: Event,
    names: &BTreeMap<String, String>,
) -> AnalyticsEvent {
    let event_type = event.kind.event_type();
    let data = serde_json::to_value(&event.kind)
        .ok()
        .and_then(|kind| kind.get("data").cloned())
        .unwrap_or(Json::Null);
    let field = |name: &str| data.get(name).cloned();
    let hook_created = event_type == EventType::HookCreated;
    let step_name = names
        .get(&event.correlation_id)
        .filter(|name| !name.is_empty())
        .cloned()
        .or_else(|| field("stepName").and_then(|name| name.as_str().map(str::to_owned)));
    AnalyticsEvent {
        run_id: RunId(run.run_id.clone()),
        event_id: event.event_id,
        event_type,
        correlation_id: Some(event.correlation_id).filter(|id| !id.is_empty()),
        entity_id: None,
        step_name,
        workflow_name: run.workflow_name.clone(),
        deployment_id: run.deployment_id.clone(),
        spec_version: Some(event.spec_version),
        run_created_at: run.created_at,
        created_at: event.created_at,
        region: None,
        vercel_id: None,
        request_id: None,
        compute_instance_id: None,
        resume_at: field("resumeAt").and_then(timestamp),
        retry_after: field("retryAfter").and_then(timestamp),
        error_code: field("errorCode")
            .and_then(|code| code.as_str().map(str::to_owned))
            .filter(|code| !code.is_empty()),
        workflow_core_version: None,
        is_webhook: hook_created.then(|| {
            field("isWebhook")
                .and_then(|v| v.as_bool())
                .unwrap_or(false)
        }),
        is_system: hook_created
            .then(|| field("isSystem").and_then(|v| v.as_bool()).unwrap_or(false)),
        workflow_encryption_enabled: None,
    }
}

/// Applies one hook event, or a run_created that admitted a start Hook, to
/// `hooks`.
fn fold_hook_event(hooks: &mut Vec<AnalyticsHook>, run_id: &str, event: &Event) {
    let at = event.created_at;
    let event_type = event.kind.event_type();
    let start_hook = (event_type == EventType::RunCreated
        && event_data(event, "startHook").is_some_and(|hook| !hook.is_null()))
    .then(|| {
        run_id
            .strip_prefix("wrun_")
            .map(|body| format!("hook_{body}"))
    })
    .flatten();
    let created = start_hook.clone().or_else(|| {
        matches!(event_type, EventType::HookCreated | EventType::HookConflict)
            .then(|| event.correlation_id.clone())
    });
    if let Some(created) = created {
        if hooks.iter().any(|hook| hook.hook_id.0 == created) {
            return;
        }
        let is_start = start_hook.is_some();
        let flag = |name: &str| {
            !is_start
                && event_data(event, name)
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
        };
        hooks.push(AnalyticsHook {
            run_id: RunId(run_id.to_owned()),
            hook_id: HookId(created),
            status: if event_type == EventType::HookConflict {
                AnalyticsHookStatus::Conflict
            } else {
                AnalyticsHookStatus::Created
            },
            created_at: at,
            updated_at: at,
            received_at: None,
            disposed_at: None,
            is_webhook: Some(flag("isWebhook")),
            is_system: Some(flag("isSystem")),
            workflow_core_version: None,
            workflow_encryption_enabled: None,
        });
        return;
    }
    let Some(hook) = hooks
        .iter_mut()
        .find(|hook| hook.hook_id.0 == event.correlation_id)
    else {
        return;
    };
    match event_type {
        EventType::HookReceived => {
            if hook.status != AnalyticsHookStatus::Disposed {
                hook.status = AnalyticsHookStatus::Received;
            }
            hook.received_at = Some(at);
            hook.updated_at = at;
        }
        EventType::HookDisposed => {
            hook.status = AnalyticsHookStatus::Disposed;
            hook.disposed_at = Some(at);
            hook.updated_at = at;
        }
        _ => {}
    }
}

/// A store read's result as the call's.
fn read<T>(result: std::result::Result<T, String>) -> Result<T> {
    result.map_err(|error| Fail::Store(error).into_world())
}

fn check_run(run_id: &str) -> Result<()> {
    errors::check_id("runId", run_id)
}

fn direction(order: SortOrder) -> &'static str {
    match order {
        SortOrder::Asc => "ASC",
        SortOrder::Desc => "DESC",
    }
}

/// An entity cursor: `<ISO time>|<id>`.
fn entity_cursor(at: Timestamp, id: &str) -> String {
    format!("{}|{id}", crate::wire::format_iso(at.0))
}

/// A cursor's time and ID, or `None` for no cursor or one whose time does
/// not parse.
fn parse_entity_cursor(cursor: Option<&str>) -> Option<(i64, Option<&str>)> {
    let cursor = cursor.filter(|cursor| !cursor.is_empty())?;
    let mut parts = cursor.split('|');
    let time = crate::wire::parse_iso(parts.next()?)?;
    let id = parts.next().filter(|id| !id.is_empty());
    Some((time, id))
}

/// Appends the condition a `(time, id)` cursor adds.
fn cursor_clause(sql: &mut Sql, cursor: Option<&str>, order: SortOrder, time: &str, id: &str) {
    let Some((at, after)) = parse_entity_cursor(cursor) else {
        return;
    };
    let op = if order == SortOrder::Asc { ">" } else { "<" };
    match after {
        None => {
            sql.push(&format!(" AND {time} {op} ")).time(at);
        }
        Some(after) => {
            sql.push(&format!(" AND ({time}, {id}) {op} ("))
                .time(at)
                .push(", ")
                .text(after)
                .push(")");
        }
    }
}

/// The slot an events cursor stands for: `key:<eventId>` or a bare event
/// ID.
fn parse_event_cursor(cursor: Option<&str>) -> Option<u64> {
    let cursor = cursor.filter(|cursor| !cursor.is_empty())?;
    let id = cursor.strip_prefix("key:").unwrap_or(cursor);
    let id = id.rsplit('|').next().unwrap_or(id);
    EventId(id.to_owned()).slot()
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

/// A page of rows rebuilt in memory, ordered by `(createdAt, id)`, oldest
/// first unless asked otherwise, and paged with `<ISO time>|<id>` cursors.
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

/// The call's limit, 1 to `max`, or the default.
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

/// The window as milliseconds, both ends or neither.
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
                crate::wire::format_iso(start.0),
                crate::wire::format_iso(end.0)
            ),
        )),
        (Some(start), Some(end)) => Ok(Some((start.0, end.0))),
    }
}

/// At most 8 pairs of valid keys and values.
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
                    Json::String(key.clone())
                ),
            ));
        }
        if value.len() > ATTRIBUTE_VALUE_MAX_BYTES {
            return Err(invalid_argument(
                method,
                "attributes",
                format!(
                    "value for {} must be at most {ATTRIBUTE_VALUE_MAX_BYTES} UTF-8 bytes",
                    Json::String(key.clone())
                ),
            ));
        }
    }
    Ok(())
}

/// A refusal of a malformed call, with `INVALID_ARGUMENT`.
fn invalid_argument(method: &str, field: &str, detail: String) -> WorldError {
    errors::world_error(
        400,
        "INVALID_ARGUMENT",
        format!("{method}: {field} {detail}"),
    )
}

/// A `WorkflowWorldError` with status 404.
fn not_found(message: String) -> WorldError {
    errors::world_error(404, "", message)
}
