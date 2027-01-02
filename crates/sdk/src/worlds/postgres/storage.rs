//! The World's runs, steps, events and hooks, as world-postgres's storage
//! serves them.

use std::collections::BTreeMap;

use serde_json::Value as Json;
use tokio_postgres::Row;
use workflow_sdk_rs_core::rules::{self, errors};
use workflow_sdk_rs_protocol::ids::EventId;
use workflow_sdk_rs_protocol::rules::RunRecord;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::EventLogSnapshot;

use super::db::{Db, Fail};
use super::statement::Sql;
use super::world::Storage;
use super::{codec, events_feed, sql};
use crate::worlds::errors::hook_token_not_found;
use crate::worlds::{
    BoxFuture, DeleteRunsDataResult, Event, EventBatchResult, EventFeed, EventListResponse,
    EventResult, Events, EventsCreateBatchInput, EventsCreateInput, EventsGetInput,
    EventsListByCorrelationIdInput, EventsListInput, EventsSubscribeInput, Hook, Hooks,
    HooksGetByTokenInput, HooksGetInput, HooksListInput, PaginatedResponse, PaginationOptions, Run,
    Runs, RunsDeleteDataManyInput, RunsGetInput, RunsGetManyInput, RunsListInput,
    RunsSetAttributesInput, RunsWaitForTerminalStatusInput, SortOrder, Step, Steps, StepsGetInput,
    StepsListInput, Transactions, WorldError, worldkit,
};

/// The page size of `runs.list` and `steps.list` when the call names none,
/// as world-postgres's.
const DEFAULT_PAGE_LIMIT: u32 = 20;

/// The page size of `hooks.list` and `events.listByCorrelationId` when the
/// call names none, as world-postgres's.
const LONG_PAGE_LIMIT: u32 = 100;

impl crate::worlds::Storage for Storage {
    fn runs(&self) -> &dyn Runs {
        self
    }

    fn steps(&self) -> &dyn Steps {
        self
    }

    fn events(&self) -> &dyn Events {
        self
    }

    fn hooks(&self) -> &dyn Hooks {
        self
    }
}

impl Runs for Storage {
    fn get(&self, input: RunsGetInput) -> BoxFuture<'_, Result<Run, WorldError>> {
        Box::pin(async move {
            let mut run = self.db.get_run(&input.run_id.0).await?;
            if input.resolve_data.is_none() {
                run.strip_data();
            }
            Ok(run)
        })
    }

    fn list(
        &self,
        input: RunsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Run>, WorldError>> {
        Box::pin(self.db.list_runs(input))
    }

    fn get_many(
        &self,
        input: RunsGetManyInput,
    ) -> BoxFuture<'_, Result<Vec<Option<Run>>, WorldError>> {
        Box::pin(self.db.get_many_runs(input))
    }

    fn wait_for_terminal_status(
        &self,
        input: RunsWaitForTerminalStatusInput,
    ) -> BoxFuture<'_, Result<Run, WorldError>> {
        Box::pin(events_feed::wait_for_terminal_status(
            &self.db,
            &self.notifications,
            input,
        ))
    }

    fn set_attributes(
        &self,
        input: RunsSetAttributesInput,
    ) -> BoxFuture<'_, Result<BTreeMap<String, String>, WorldError>> {
        Box::pin(async move { self.db.set_attributes(self.db.now(), &input).await })
    }

    fn delete_data_many(
        &self,
        input: RunsDeleteDataManyInput,
    ) -> BoxFuture<'_, Result<DeleteRunsDataResult, WorldError>> {
        Box::pin(worldkit::runs_delete_data_many(&self.db, input))
    }
}

impl Steps for Storage {
    fn get(&self, input: StepsGetInput) -> BoxFuture<'_, Result<Step, WorldError>> {
        Box::pin(self.db.get_step(input))
    }

    fn list(
        &self,
        input: StepsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Step>, WorldError>> {
        Box::pin(self.db.list_steps(input))
    }
}

impl Events for Storage {
    fn create(&self, input: EventsCreateInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
        Box::pin(worldkit::events_create(&self.db, input))
    }

    fn create_batch(
        &self,
        input: EventsCreateBatchInput,
    ) -> BoxFuture<'_, Result<EventBatchResult, WorldError>> {
        Box::pin(worldkit::events_create_batch(&self.db, input))
    }

    fn get(&self, input: EventsGetInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
        Box::pin(self.db.get_event(input))
    }

    fn list(&self, input: EventsListInput) -> BoxFuture<'_, Result<EventListResponse, WorldError>> {
        Box::pin(self.db.list_events(input))
    }

    fn list_by_correlation_id(
        &self,
        input: EventsListByCorrelationIdInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Event>, WorldError>> {
        Box::pin(self.db.list_correlated_events(input))
    }

    fn subscribe(
        &self,
        input: EventsSubscribeInput,
    ) -> BoxFuture<'_, Result<Option<EventFeed>, WorldError>> {
        Box::pin(async move { Ok(self.feeds.subscribe(&self.db, &self.notifications, input)) })
    }
}

impl Hooks for Storage {
    fn get(&self, input: HooksGetInput) -> BoxFuture<'_, Result<Hook, WorldError>> {
        Box::pin(self.db.get_hook(input))
    }

    fn get_by_token(&self, input: HooksGetByTokenInput) -> BoxFuture<'_, Result<Hook, WorldError>> {
        Box::pin(async move {
            let found = self
                .db
                .hook_by_token(&input.token)
                .await
                .map_err(Fail::into_world)?;
            let mut hook = found.ok_or_else(|| hook_token_not_found(&input.token))?;
            if input.resolve_data.is_none() {
                hook.strip_data();
            }
            Ok(hook)
        })
    }

    fn list(
        &self,
        input: HooksListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Hook>, WorldError>> {
        Box::pin(self.db.list_hooks(input))
    }
}

impl Db {
    /// A run's record, with its payloads.
    pub(super) async fn run_record(&self, run_id: &str) -> Result<Option<RunRecord>, Fail> {
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_runs r WHERE r.id = ",
            sql::run_record_columns(true)
        ))
        .text(run_id);
        let rows = self.fetch(sql).await?;
        Ok(rows.first().map(sql::run_record).transpose()?)
    }

    /// `runs.get`.
    pub(super) async fn get_run(&self, run_id: &str) -> Result<Run, WorldError> {
        self.run_record(run_id)
            .await
            .map_err(Fail::into_world)?
            .map(|record| record.run)
            .ok_or_else(|| errors::run_not_found(run_id))
    }

    /// `runs.getMany`: the runs in one query, in the order asked, `None`
    /// for each that doesn't exist.
    pub(super) async fn get_many_runs(
        &self,
        input: RunsGetManyInput,
    ) -> Result<Vec<Option<Run>>, WorldError> {
        if input.run_ids.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<&str> = input.run_ids.iter().map(|id| id.0.as_str()).collect();
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_runs r WHERE r.id = ANY(",
            sql::run_columns(true)
        ))
        .text_array(&ids)
        .push(")");
        let mut runs: BTreeMap<String, Run> = BTreeMap::new();
        for row in self.fetch(sql).await.map_err(Fail::into_world)? {
            let mut run = sql::run(&row).map_err(|e| Fail::Data(e).into_world())?;
            if input.resolve_data.is_none() {
                run.strip_data();
            }
            runs.insert(run.run_id.0.clone(), run);
        }
        Ok(ids.iter().map(|id| runs.get(*id).cloned()).collect())
    }

    /// The hook that holds `token`, with its metadata.
    pub(super) async fn hook_by_token(&self, token: &str) -> Result<Option<Hook>, Fail> {
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_hooks h WHERE h.claims_token AND h.token = ",
            sql::hook_columns(true)
        ))
        .text(token);
        let rows = self.fetch(sql).await?;
        Ok(rows.first().map(sql::hook).transpose()?)
    }

    /// `events.get`.
    pub(super) async fn get_event(&self, input: EventsGetInput) -> Result<EventResult, WorldError> {
        let EventsGetInput { run_id, event_id } = input;
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_events e WHERE e.run_id = ",
            sql::EVENT_COLUMNS
        ))
        .text(&run_id.0)
        .push(" AND e.id = ")
        .text(&event_id.to_string());
        let event = match self.fetch(sql).await.map_err(Fail::into_world)?.first() {
            Some(row) => sql::event(row).map_err(|e| Fail::Data(e).into_world())?,
            None => {
                return Err(errors::world_error(
                    404,
                    "",
                    format!("Event {event_id} in run {run_id} not found"),
                ));
            }
        };
        Ok(event_result(event))
    }

    /// `events.list`: a page of a run's events, with the log's counts as of
    /// the read.
    pub(super) async fn list_events(
        &self,
        input: EventsListInput,
    ) -> Result<EventListResponse, WorldError> {
        errors::check_id("runId", &input.run_id.0)?;
        // Read before the page: a load that follows its cursor to the end
        // sees every in-band write this count stands for.
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_runs r WHERE r.id = ",
            sql::run_record_columns(false)
        ))
        .text(&input.run_id.0);
        let record = match self.fetch(sql).await.map_err(Fail::into_world)?.first() {
            Some(row) => Some(sql::run_record(row).map_err(|e| Fail::Data(e).into_world())?),
            None => None,
        };
        let snapshot = EventLogSnapshot {
            seq: record.as_ref().map_or(0, |record| record.event_count),
            seq_in_band: record
                .as_ref()
                .map_or(rules::IN_BAND_SEQ_AT_RUN_CREATION, |record| {
                    record.seq_in_band
                }),
        };
        let pagination = &input.pagination;
        let (mut data, has_more) = self
            .events_page(
                &input.run_id.0,
                None,
                pagination,
                pagination.limit.unwrap_or(self.limits.max_events),
            )
            .await
            .map_err(Fail::into_world)?;
        if input.resolve_data.is_none() {
            data.iter_mut().for_each(Event::strip_data);
        }
        Ok(EventListResponse {
            cursor: data.last().map(|event| event_cursor(&event.event_id)),
            data,
            has_more,
            snapshot: Some(snapshot),
            max_events: record
                .map(|record| rules::max_events_for(&record.run, self.limits.max_events)),
        })
    }

    /// Up to `limit` events of a run after the pagination's cursor, of one
    /// correlation ID when given, and whether more follow.
    pub(super) async fn events_page(
        &self,
        run_id: &str,
        correlation_id: Option<&str>,
        pagination: &PaginationOptions,
        limit: u32,
    ) -> Result<(Vec<Event>, bool), Fail> {
        let limit = i64::from(limit.max(1));
        let descending = pagination.sort_order == Some(SortOrder::Desc);
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_events e WHERE e.run_id = ",
            sql::EVENT_COLUMNS
        ))
        .text(run_id);
        if let Some(correlation_id) = correlation_id {
            sql.push(" AND e.correlation_id = ").text(correlation_id);
        }
        if let Some(slot) = parse_event_cursor(pagination.cursor.as_deref()) {
            sql.push(if descending {
                " AND e.id < "
            } else {
                " AND e.id > "
            })
            .text(&sql::event_id(slot));
        }
        sql.push(if descending {
            " ORDER BY e.id DESC LIMIT "
        } else {
            " ORDER BY e.id LIMIT "
        })
        .int(limit + 1);
        let rows = self.fetch(sql).await?;
        let mut events = rows
            .iter()
            .map(sql::event)
            .collect::<Result<Vec<_>, String>>()?;
        let has_more = events.len() as i64 > limit;
        events.truncate(limit as usize);
        Ok((events, has_more))
    }

    /// `steps.get`.
    async fn get_step(&self, input: StepsGetInput) -> Result<Step, WorldError> {
        errors::check_id("runId", &input.run_id.0)?;
        errors::check_id("stepId", &input.step_id.0)?;
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_steps s WHERE s.step_id = ",
            sql::step_columns(true)
        ))
        .text(&input.step_id.0)
        .push(" AND s.run_id = ")
        .text(&input.run_id.0);
        let row = self
            .fetch(sql)
            .await
            .map_err(Fail::into_world)?
            .pop()
            .ok_or_else(|| {
                errors::world_error(
                    404,
                    "",
                    format!("Step {} in run {} not found", input.step_id, input.run_id),
                )
            })?;
        let mut step = sql::step(&row).map_err(|e| Fail::Data(e).into_world())?;
        if input.resolve_data.is_none() {
            step.strip_data();
        }
        Ok(step)
    }

    /// `steps.list`: a run's steps by ID, the last first unless asked otherwise.
    async fn list_steps(
        &self,
        input: StepsListInput,
    ) -> Result<PaginatedResponse<Step>, WorldError> {
        errors::check_id("runId", &input.run_id.0)?;
        let filter = |sql: &mut Sql| {
            sql.push("s.run_id = ").text(&input.run_id.0);
        };
        let (rows, has_more) = self
            .entity_page(
                &format!("{} FROM workflow.workflow_steps s", sql::step_columns(true)),
                "s.step_id",
                filter,
                &input.pagination,
                DEFAULT_PAGE_LIMIT,
            )
            .await
            .map_err(Fail::into_world)?;
        let mut data = rows
            .iter()
            .map(sql::step)
            .collect::<Result<Vec<Step>, String>>()
            .map_err(|e| Fail::Data(e).into_world())?;
        if input.resolve_data.is_none() {
            data.iter_mut().for_each(Step::strip_data);
        }
        let mut page = page_of(data, has_more);
        page.cursor = page.data.last().map(|step| step.step_id.0.clone());
        Ok(page)
    }

    /// `events.listByCorrelationId`.
    async fn list_correlated_events(
        &self,
        input: EventsListByCorrelationIdInput,
    ) -> Result<PaginatedResponse<Event>, WorldError> {
        errors::check_id("runId", &input.run_id.0)?;
        errors::check_id("correlationId", &input.correlation_id)?;
        let pagination = &input.pagination;
        let (mut data, has_more) = self
            .events_page(
                &input.run_id.0,
                Some(&input.correlation_id),
                pagination,
                pagination.limit.unwrap_or(LONG_PAGE_LIMIT),
            )
            .await
            .map_err(Fail::into_world)?;
        if input.resolve_data.is_none() {
            data.iter_mut().for_each(Event::strip_data);
        }
        Ok(PaginatedResponse {
            cursor: data.last().map(|event| event_cursor(&event.event_id)),
            data,
            has_more,
            page_info: None,
        })
    }

    /// `hooks.get`.
    async fn get_hook(&self, input: HooksGetInput) -> Result<Hook, WorldError> {
        errors::check_id("hookId", &input.hook_id.0)?;
        let mut sql = self.sql();
        sql.push(&format!(
            "SELECT {} FROM workflow.workflow_hooks h WHERE h.hook_id = ",
            sql::hook_columns(true)
        ))
        .text(&input.hook_id.0)
        .push(" AND ");
        available(&mut sql, self.now());
        let row = self
            .fetch(sql)
            .await
            .map_err(Fail::into_world)?
            .pop()
            .ok_or_else(errors::hook_not_found)?;
        let mut hook = sql::hook(&row).map_err(|e| Fail::Data(e).into_world())?;
        if input.resolve_data.is_none() {
            hook.strip_data();
        }
        Ok(hook)
    }

    /// `hooks.list`: available hooks, of one run when given, by ID.
    async fn list_hooks(
        &self,
        input: HooksListInput,
    ) -> Result<PaginatedResponse<Hook>, WorldError> {
        let now = self.now();
        let run_id = input.run_id.filter(|run_id| !run_id.0.is_empty());
        let filter = |sql: &mut Sql| {
            available(sql, now);
            if let Some(run_id) = &run_id {
                sql.push(" AND h.run_id = ").text(&run_id.0);
            }
        };
        let mut pagination = input.pagination.clone();
        pagination.sort_order.get_or_insert(SortOrder::Asc);
        let (rows, has_more) = self
            .entity_page(
                &format!("{} FROM workflow.workflow_hooks h", sql::hook_columns(true)),
                "h.hook_id",
                filter,
                &pagination,
                LONG_PAGE_LIMIT,
            )
            .await
            .map_err(Fail::into_world)?;
        let mut data = rows
            .iter()
            .map(sql::hook)
            .collect::<Result<Vec<Hook>, String>>()
            .map_err(|e| Fail::Data(e).into_world())?;
        if input.resolve_data.is_none() {
            data.iter_mut().for_each(Hook::strip_data);
        }
        let mut page = page_of(data, has_more);
        page.cursor = page.data.last().map(|hook| hook.hook_id.0.clone());
        Ok(page)
    }

    /// `runs.list`: runs by ID, the last first unless asked otherwise. Run
    /// IDs are ULIDs, so that is newest first.
    async fn list_runs(&self, input: RunsListInput) -> Result<PaginatedResponse<Run>, WorldError> {
        if input.status.as_ref().is_some_and(Vec::is_empty) {
            return Ok(PaginatedResponse::default());
        }
        let filter = |sql: &mut Sql| {
            sql.push("true");
            if let Some(name) = input
                .workflow_name
                .as_deref()
                .filter(|name| !name.is_empty())
            {
                sql.push(" AND r.name = ").text(name);
            }
            // Compared as the enum, so the index on it serves the list: a
            // text array would need a cast of the column.
            for (index, status) in input.status.iter().flatten().enumerate() {
                sql.push(if index == 0 {
                    " AND r.status IN ("
                } else {
                    ", "
                })
                .text(errors::status_name(*status));
            }
            if input.status.is_some() {
                sql.push(")");
            }
        };
        let (rows, has_more) = self
            .entity_page(
                &format!("{} FROM workflow.workflow_runs r", sql::run_columns(true)),
                "r.id",
                filter,
                &input.pagination,
                DEFAULT_PAGE_LIMIT,
            )
            .await
            .map_err(Fail::into_world)?;
        let mut data = rows
            .iter()
            .map(sql::run)
            .collect::<Result<Vec<Run>, String>>()
            .map_err(|e| Fail::Data(e).into_world())?;
        if input.resolve_data.is_none() {
            data.iter_mut().for_each(Run::strip_data);
        }
        let mut page = page_of(data, has_more);
        page.cursor = page.data.last().map(|run| run.run_id.0.clone());
        Ok(page)
    }

    /// A page of an entity table in descending order unless asked otherwise,
    /// and whether more follow. It is ordered by ID and its cursors are bare
    /// IDs. The database compares a cursor's ID and orders the rows by the ID
    /// column's one collation, so they agree.
    async fn entity_page(
        &self,
        select: &str,
        id: &str,
        filter: impl FnOnce(&mut Sql),
        pagination: &PaginationOptions,
        default_limit: u32,
    ) -> Result<(Vec<Row>, bool), Fail> {
        let order = pagination.sort_order.unwrap_or(SortOrder::Desc);
        let limit = i64::from(pagination.limit.unwrap_or(default_limit).max(1));
        let direction = if order == SortOrder::Asc {
            "ASC"
        } else {
            "DESC"
        };
        let op = if order == SortOrder::Asc { ">" } else { "<" };
        let mut sql = self.sql();
        sql.push("SELECT ").push(select).push(" WHERE ");
        filter(&mut sql);
        let cursor = pagination.cursor.as_deref();
        if let Some(cursor) = cursor.filter(|cursor| !cursor.is_empty()) {
            sql.push(&format!(" AND {id} {op} ")).text(cursor);
        }
        sql.push(&format!(" ORDER BY {id} {direction} LIMIT "))
            .int(limit + 1);
        let mut rows = self.fetch(sql).await?;
        let has_more = rows.len() as i64 > limit;
        rows.truncate(limit as usize);
        Ok((rows, has_more))
    }

    /// `experimentalSetAttributes`: validates and applies the changes under
    /// the run's lock, and answers the run's attributes after them.
    async fn set_attributes(
        &self,
        now: Timestamp,
        input: &RunsSetAttributesInput,
    ) -> Result<BTreeMap<String, String>, WorldError> {
        errors::check_id("runId", &input.run_id.0)?;
        self.update_attributes(now, input)
            .await
            .map_err(Fail::into_world)
    }

    async fn update_attributes(
        &self,
        now: Timestamp,
        input: &RunsSetAttributesInput,
    ) -> Result<BTreeMap<String, String>, Fail> {
        let run_id = &input.run_id.0;
        let mut session = self.queries.begin().await?;
        let mut sql = self.sql();
        sql.push("SELECT count(pg_advisory_xact_lock(hashtextextended(")
            .text(&format!("{}:r:{run_id}", self.schema))
            .push(", 0)));\nSELECT attributes FROM workflow.workflow_runs WHERE id = ")
            .text(run_id);
        let changed = match session.run(sql).await?.pop().unwrap_or_default().first() {
            Some(row) => sql::last::<Json>(row)
                .and_then(|stored| codec::from_json(stored, "run's attributes"))
                .map_err(Fail::from)
                .and_then(|stored: BTreeMap<String, String>| {
                    worldkit::change_attributes(&stored, input)
                        .map_err(|error| Fail::Refuse(Box::new(error)))
                }),
            None => Err(Fail::Refuse(Box::new(errors::run_not_found(run_id)))),
        };
        let attributes = match changed {
            Ok(attributes) => attributes,
            Err(fail) => {
                session.abort().await;
                return Err(fail);
            }
        };
        let mut sql = self.sql();
        sql.push("UPDATE workflow.workflow_runs SET attributes = ")
            .json(&serde_json::to_value(&attributes).unwrap_or_default())
            .push(", updated_at = ")
            .time(now.0)
            .push(" WHERE id = ")
            .text(run_id);
        session.commit(sql).await?;
        Ok(attributes)
    }
}

/// Appends the condition of an available hook, of the row `h`: with its
/// token retained or its run not ended, and not disposed of. `OFFSET 0`
/// keeps the planner from reading every active run and every disposal in the
/// log to join them: a page looks up its own hooks'.
fn available(sql: &mut Sql, now: Timestamp) {
    sql.push("(h.token_retention_until > ")
        .time(now.0)
        .push(" OR EXISTS (SELECT 1 FROM workflow.workflow_runs hr WHERE hr.id = h.run_id AND hr.status IN ('pending', 'running') OFFSET 0)) AND NOT EXISTS (SELECT 1 FROM workflow.workflow_events d WHERE d.type = 'hook_disposed' AND d.correlation_id = h.hook_id OFFSET 0)");
}

/// A page of `data` without a cursor yet.
fn page_of<T>(data: Vec<T>, has_more: bool) -> PaginatedResponse<T> {
    PaginatedResponse {
        data,
        cursor: None,
        has_more,
        page_info: None,
    }
}

/// An events cursor: `key:<eventId>`.
fn event_cursor(event_id: &EventId) -> String {
    format!("key:{event_id}")
}

/// The slot an events cursor stands for: `key:<eventId>`, a bare event ID,
/// or `<iso>|<eventId>`.
fn parse_event_cursor(cursor: Option<&str>) -> Option<u64> {
    let cursor = cursor.filter(|cursor| !cursor.is_empty())?;
    let id = match cursor.strip_prefix("key:") {
        Some(id) => id,
        None => cursor.split_once('|').map_or(cursor, |(_, id)| id),
    };
    EventId::from(id).slot()
}

/// `events.get`'s answer.
pub(super) fn event_result(event: Event) -> EventResult {
    EventResult {
        event: Some(event),
        events: Vec::new(),
        has_more: false,
        cursor: None,
        run: None,
        step: None,
        hook: None,
        wait: None,
        step_created: false,
        allocated: None,
        max_events: None,
        lock_handoffs: Vec::new(),
        lock_tick: None,
    }
}

#[cfg(test)]
#[path = "storage_tests.rs"]
mod tests;
