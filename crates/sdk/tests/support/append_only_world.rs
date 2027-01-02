//! An in-memory World for the tests that aren't about a real World's
//! behaviour, as the Workflow SDK's `test-support/append-only-world.ts` is
//! for its runtime's tests.
//!
//! [`AppendOnlyWorld`] is a Store World built only on the SDK's public
//! [`World`] and [`Store`] traits. The core decides every write: the World
//! keeps the records the World rules read and write, and the run's append-only
//! event log, in memory, and answers each Store transaction under one lock.
//! Its reads (`runs.get`, `events.list`, `hooks.getByToken`, …) answer from
//! those records, its streams are in memory, and its queue delivers each
//! message on a task of its own to the executor the World was made with:
//! one delivery of a run's orchestrator at a time, a handoff (`timeoutSeconds`
//! of 0) delivered again at once, a failed delivery retried after a short
//! delay, and a message dropped after 256 deliveries.
//!
//! It has no tags, no retention and no analytics, and its capabilities are
//! the Local World's.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::{Notify, watch};
use workflow::worlds::store::call;
use workflow::worlds::{
    BoundExecutor, BoxFuture, Clock, DeleteDataOutcome, DeleteDataSummary, DeleteRunDataResult,
    DeleteRunsDataResult, Event, EventListResponse, EventResult, Events, EventsCreateInput,
    EventsGetInput, EventsListByCorrelationIdInput, EventsListInput, Executor, Features, Hook,
    Hooks, HooksGetByTokenInput, HooksGetInput, HooksListInput, PaginatedResponse,
    PaginationOptions, Payload, QueueHandlerResult, QueueInput, QueueMeta, QueuePayload,
    QueueResult, ResolveData, Run, Runs, RunsDeleteDataManyInput, RunsGetInput, RunsListInput,
    RunsSetAttributesInput, Runtime, SortOrder, Step, Steps, StepsGetInput, StepsListInput,
    Storage, Store, StoreTransaction, StreamChunksResponse, StreamInfoResponse, Streamer, Streams,
    StreamsCloseInput, StreamsGetChunksInput, StreamsGetInfoInput, StreamsListInput,
    StreamsWriteMultiInput, World, WorldCapabilities, WorldError, WorldErrorCode, WorldResult,
    world_error,
};
use workflow_sdk_rs_core::protocol::client::StreamChunk;
use workflow_sdk_rs_core::protocol::entities::Wait;
use workflow_sdk_rs_core::protocol::event::EventKind;
use workflow_sdk_rs_core::protocol::ids::{EventId, RunId};
use workflow_sdk_rs_core::protocol::rules::{
    HookDisposal, HookResume, LockCallRecord, LockKeyState, LockTickRecord, RateKeyState,
    RulesCall, RulesLimits, RulesRead, RulesRecord, RulesWrite, RunRecord, RunsDeleteDataParams,
    StartHookRejection, TokenOwner,
};
use workflow_sdk_rs_core::protocol::store::{StoreAnswer, StoreCommit, StoreConfig, StoreRequest};
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::world::{Active, EventLogSnapshot};
use workflow_sdk_rs_core::pure::route;
use workflow_sdk_rs_core::rules::{self, errors};

/// The most events a run records.
const MAX_EVENTS: u32 = 25_000;

/// The most items a page of runs, steps, hooks or events holds when the
/// read names no limit.
const PAGE_LIMIT: u32 = 100;

/// The most chunks a page of a stream holds when the read names no limit.
const CHUNKS_PAGE_LIMIT: u32 = 1000;

/// The longest a read of a stream's chunks waits for one.
const MAX_STREAM_WAIT: Duration = Duration::from_secs(30);

/// The most deliveries of one message, handoffs aside.
const MAX_DELIVERIES: u32 = 256;

/// An in-memory Store World. Clones share it.
#[derive(Clone)]
pub struct AppendOnlyWorld {
    inner: Arc<Inner>,
}

struct Inner {
    clock: Clock,
    records: Mutex<Records>,
    streams: Mutex<BTreeMap<String, Stream>>,
    /// Counts the World's writes, which waiters watch.
    changes: watch::Sender<u64>,
    /// The step whose outcomes wait for a payload of the run's hooks.
    held_step: Mutex<Option<String>>,
    /// Whether one waited.
    held: watch::Sender<bool>,
    /// What the commits of step outcomes wait for.
    gate: Mutex<Option<Arc<Gate>>>,
    queue: Arc<Queue>,
}

/// Holds the commits of step outcomes, outside the World's lock.
#[derive(Default)]
pub struct Gate {
    open: watch::Sender<bool>,
    /// The next held commit fails without committing.
    fails: AtomicBool,
    /// The commits that came.
    pub commits: AtomicU32,
    /// The most events one of them appended.
    pub largest: AtomicUsize,
}

#[allow(dead_code)]
impl Gate {
    /// Lets the commits through.
    pub fn open(&self) {
        self.open.send_replace(true);
    }

    /// Lets the commits through but for the first, which fails.
    pub fn fail(&self) {
        self.fails.store(true, Ordering::SeqCst);
        self.open();
    }
}

/// A stream's chunks, by name.
struct Stream {
    run_id: String,
    chunks: Vec<Payload>,
    done: bool,
}

impl AppendOnlyWorld {
    /// An empty World whose queue delivers to `executor`, deciding its
    /// calls by the system time, which follows a paused Tokio clock.
    pub fn new(executor: impl Executor) -> Self {
        let world = AppendOnlyWorld {
            inner: Arc::new(Inner {
                clock: Clock::system(),
                records: Mutex::new(Records::default()),
                streams: Mutex::new(BTreeMap::new()),
                changes: watch::channel(0).0,
                held_step: Mutex::new(None),
                held: watch::channel(false).0,
                gate: Mutex::new(None),
                queue: Arc::new(Queue::default()),
            }),
        };
        let runtime = Runtime::new(world.clone());
        *lock(&world.inner.queue.executor) = Some(BoundExecutor::new(executor, runtime));
        world
    }

    /// Has another writer's payload of a hook land below each completion of
    /// the step named `step`: its commit conflicts until its run holds one.
    #[allow(dead_code)]
    pub fn hold_step(&self, step: &str) {
        *lock(&self.inner.held_step) = Some(step.to_owned());
    }

    /// Has each commit of a step's outcome wait until the gate opens.
    #[allow(dead_code)]
    pub fn gate_outcomes(&self) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *lock(&self.inner.gate) = Some(gate.clone());
        gate
    }

    /// Waits until a commit [`Self::hold_step`] holds came.
    #[allow(dead_code)]
    pub async fn held(&self) {
        let mut held = self.inner.held.subscribe();
        held.wait_for(|held| *held).await.unwrap();
    }

    /// Reports whether `commit` is one [`Self::hold_step`] holds.
    fn holds(&self, records: &Records, commit: &StoreCommit) -> bool {
        let held = lock(&self.inner.held_step);
        commit.events.iter().any(|event| {
            matches!(&event.kind, EventKind::StepCompleted(data) if Some(&data.step_name) == held.as_ref())
                && !records.received(&event.run_id)
        })
    }

    /// The time the World decides a call by.
    fn now(&self) -> Timestamp {
        let elapsed = self
            .inner
            .clock
            .now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        Timestamp(elapsed.as_millis() as i64)
    }

    fn records(&self) -> MutexGuard<'_, Records> {
        lock(&self.inner.records)
    }

    /// Signals the waiters that a write committed.
    fn signal(&self) {
        self.inner.changes.send_modify(|count| *count += 1);
    }

    /// Decides a client's write through the core.
    async fn decide(&self, rules_call: RulesCall) -> Result<WorldResult, WorldError> {
        call(self, self.now(), rules_call).await.0
    }

    /// Waits until a write after `changes` was taken, or `deadline`.
    async fn wait_change(&self, mut changes: watch::Receiver<u64>, deadline: tokio::time::Instant) {
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => {}
            _ = changes.changed() => {}
        }
    }

    fn read_chunks(&self, input: &StreamsGetChunksInput) -> StreamChunksResponse {
        let streams = lock(&self.inner.streams);
        let (chunks, done) = streams
            .get(&input.name)
            .map_or((&[][..], false), |stream| (&stream.chunks[..], stream.done));
        let count = chunks.len() as i64;
        let start = match input.cursor.as_deref().filter(|cursor| !cursor.is_empty()) {
            Some(cursor) => cursor.parse::<i64>().unwrap_or(0),
            None => match input.start_index.unwrap_or(0) {
                start if start < 0 => count + start,
                start => start,
            },
        }
        .clamp(0, count) as usize;
        let limit = input.limit.unwrap_or(CHUNKS_PAGE_LIMIT) as usize;
        let data: Vec<StreamChunk> = chunks[start..]
            .iter()
            .take(limit)
            .enumerate()
            .map(|(offset, data)| StreamChunk {
                index: (start + offset) as u64,
                data: data.clone(),
            })
            .collect();
        let next = start + data.len();
        let has_more = next < chunks.len();
        StreamChunksResponse {
            cursor: has_more.then(|| next.to_string()),
            data,
            has_more,
            done: done && !has_more,
        }
    }

    /// Appends chunks to a stream, and ends it when `close`. A stream
    /// first written after its run's data was deleted is created ended.
    fn append_stream(&self, run_id: &RunId, name: &str, chunks: Vec<Payload>, close: bool) {
        let purged = self
            .records()
            .runs
            .get(&run_id.0)
            .is_some_and(|record| rules::ran_purge(&record.run, self.now()));
        let mut streams = lock(&self.inner.streams);
        let stream = streams.entry(name.to_owned()).or_insert_with(|| Stream {
            run_id: run_id.0.clone(),
            chunks: Vec::new(),
            done: purged,
        });
        if !stream.done {
            stream.chunks.extend(chunks);
            stream.done = close;
        }
        drop(streams);
        self.signal();
    }

    /// A hook as a reader sees it, with its run's resume context.
    fn hook_view(records: &Records, mut hook: Hook, resolve_data: ResolveData) -> Hook {
        if let Some(record) = records.runs.get(&hook.run_id.0) {
            hook.resume_context = rules::resume_context(&record.run);
        }
        if resolve_data.is_none() {
            hook.strip_data();
        }
        hook
    }
}

impl World for AppendOnlyWorld {
    fn capabilities(&self) -> WorldCapabilities {
        WorldCapabilities {
            hook_retention: Some(Active { active: true }),
            atomic_start_hook: Some(Active { active: true }),
            max_concurrency: true,
            in_band_fence: true,
            consumed_through: true,
            batch_outcome_barrier: true,
            rate_limits: true,
            locks: true,
            hook_resume_dedup: true,
            hook_force_claim: true,
            ..WorldCapabilities::default()
        }
    }

    fn features(&self) -> Features {
        Features {
            set_attributes: true,
            delete_data: true,
            create_batch: true,
            ..Features::default()
        }
    }

    fn store(&self) -> Option<&dyn Store> {
        Some(self)
    }

    /// Stops the queue and waits for the deliveries running.
    fn close(&self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            self.inner.queue.close().await;
            Ok(())
        })
    }
}

impl Storage for AppendOnlyWorld {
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

impl workflow::worlds::Queue for AppendOnlyWorld {
    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>> {
        let result = self.inner.queue.enqueue(input, self.now());
        Box::pin(std::future::ready(result))
    }
}

impl Streamer for AppendOnlyWorld {
    fn streams(&self) -> &dyn Streams {
        self
    }
}

impl Store for AppendOnlyWorld {
    fn store_config(&self) -> StoreConfig {
        StoreConfig {
            tag: None,
            limits: limits(),
        }
    }

    /// Answers the transaction's reads and commits its write under the
    /// World's lock, then signals the waiters.
    fn serve<'a>(&'a self, tx: &'a mut (dyn StoreTransaction + Send)) -> BoxFuture<'a, ()> {
        if let Some(gate) = lock(&self.inner.gate).clone() {
            return Box::pin(self.serve_gated(gate, tx));
        }
        let changes = self.inner.changes.subscribe();
        let mut held = false;
        let committed = {
            let mut records = self.records();
            let mut answer = None;
            while let Some(request) = tx.request() {
                match request {
                    StoreRequest::Read { reads } => {
                        let found = reads.iter().map(|read| records.read(read)).collect();
                        tx.answer(StoreAnswer::Records { records: found });
                    }
                    StoreRequest::Commit { commit } => {
                        held = self.holds(&records, &commit);
                        answer = Some(match held {
                            true => StoreAnswer::Conflict,
                            false => records.commit(commit),
                        });
                        break;
                    }
                }
            }
            answer
        };
        if let Some(answer) = committed {
            let purged = matches!(answer, StoreAnswer::Committed);
            tx.answer(answer);
            if purged {
                self.close_purged_streams();
            }
            if held {
                self.inner.held.send_replace(true);
                let deadline = tokio::time::Instant::now() + MAX_STREAM_WAIT;
                return Box::pin(self.wait_change(changes, deadline));
            }
            self.signal();
        }
        Box::pin(std::future::ready(()))
    }
}

impl AppendOnlyWorld {
    /// Answers a transaction whose commit waits for `gate` when it appends a
    /// step's outcome. One delivery writes at a time, so the records it read
    /// stay as they are.
    async fn serve_gated(&self, gate: Arc<Gate>, tx: &mut (dyn StoreTransaction + Send)) {
        while let Some(request) = tx.request() {
            let commit = match request {
                StoreRequest::Read { reads } => {
                    let records = self.records();
                    let found = reads.iter().map(|read| records.read(read)).collect();
                    drop(records);
                    tx.answer(StoreAnswer::Records { records: found });
                    continue;
                }
                StoreRequest::Commit { commit } => commit,
            };
            if commit
                .events
                .iter()
                .any(|event| matches!(event.kind, EventKind::StepCompleted(_)))
            {
                gate.commits.fetch_add(1, Ordering::SeqCst);
                gate.largest
                    .fetch_max(commit.events.len(), Ordering::SeqCst);
                let mut open = gate.open.subscribe();
                let _ = open.wait_for(|open| *open).await;
                if gate.fails.swap(false, Ordering::SeqCst) {
                    return tx.answer(StoreAnswer::Failed {
                        error: Box::new(errors::world_error(500, "", "connection lost".to_owned())),
                    });
                }
            }
            let answer = self.records().commit(commit);
            tx.answer(answer);
            self.signal();
            return;
        }
    }

    /// Ends the streams of the runs whose data was deleted.
    fn close_purged_streams(&self) {
        let purged: Vec<String> = self
            .records()
            .runs
            .values()
            .filter(|record| record.data_purged)
            .map(|record| record.run.run_id.0.clone())
            .collect();
        if purged.is_empty() {
            return;
        }
        for stream in lock(&self.inner.streams).values_mut() {
            if purged.contains(&stream.run_id) {
                stream.chunks.clear();
                stream.done = true;
            }
        }
    }
}

impl Runs for AppendOnlyWorld {
    fn get(&self, input: RunsGetInput) -> BoxFuture<'_, Result<Run, WorldError>> {
        let run = self
            .records()
            .runs
            .get(&input.run_id.0)
            .map(|record| {
                let mut run = record.run.clone();
                if input.resolve_data.is_none() {
                    run.strip_data();
                }
                run
            })
            .ok_or_else(|| errors::run_not_found(&input.run_id.0));
        Box::pin(std::future::ready(run))
    }

    fn list(
        &self,
        input: RunsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Run>, WorldError>> {
        let records = self.records();
        let name = input.workflow_name.filter(|name| !name.is_empty());
        let mut runs: Vec<Run> = records
            .runs
            .values()
            .map(|record| record.run.clone())
            .filter(|run| name.as_ref().is_none_or(|name| run.workflow_name == *name))
            .filter(|run| {
                input
                    .status
                    .as_ref()
                    .is_none_or(|statuses| statuses.contains(&run.status))
            })
            .collect();
        drop(records);
        if input.resolve_data.is_none() {
            runs.iter_mut().for_each(Run::strip_data);
        }
        let page = entity_page(runs, &input.pagination, SortOrder::Desc, |run| {
            (run.created_at, run.run_id.0.clone())
        });
        Box::pin(std::future::ready(Ok(page)))
    }

    /// Applies the changes to the run alone, appending no event.
    fn set_attributes(
        &self,
        input: RunsSetAttributesInput,
    ) -> BoxFuture<'_, Result<BTreeMap<String, String>, WorldError>> {
        let mut records = self.records();
        let attributes = match records.runs.get_mut(&input.run_id.0) {
            Some(record) => {
                let attributes = &mut record.run.attributes;
                for change in input.changes {
                    match change.value {
                        Some(value) => attributes.insert(change.key, value),
                        None => attributes.remove(&change.key),
                    };
                }
                Ok(attributes.clone())
            }
            None => Err(errors::run_not_found(&input.run_id.0)),
        };
        Box::pin(std::future::ready(attributes))
    }

    fn delete_data_many(
        &self,
        input: RunsDeleteDataManyInput,
    ) -> BoxFuture<'_, Result<DeleteRunsDataResult, WorldError>> {
        Box::pin(async move {
            let mut results = Vec::with_capacity(input.run_ids.len());
            for run_id in input.run_ids {
                let rules_call = RulesCall::RunsDeleteData(RunsDeleteDataParams {
                    run_id: run_id.clone(),
                });
                results.push(match self.decide(rules_call).await {
                    Ok(WorldResult::RunDataDeleted(result)) => result,
                    _ => DeleteRunDataResult::new(run_id, DeleteDataOutcome::Failed),
                });
            }
            Ok(DeleteRunsDataResult {
                summary: DeleteDataSummary::of(&results),
                results,
            })
        })
    }
}

impl Steps for AppendOnlyWorld {
    fn get(&self, input: StepsGetInput) -> BoxFuture<'_, Result<Step, WorldError>> {
        let step = self
            .records()
            .steps
            .get(&(input.run_id.0.clone(), input.step_id.0.clone()))
            .cloned()
            .map(|mut step| {
                if input.resolve_data.is_none() {
                    step.strip_data();
                }
                step
            })
            .ok_or_else(|| {
                errors::internal(format!(
                    "Step {} in run {} not found",
                    input.step_id, input.run_id
                ))
            });
        Box::pin(std::future::ready(step))
    }

    fn list(
        &self,
        input: StepsListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Step>, WorldError>> {
        let mut steps: Vec<Step> = self
            .records()
            .steps
            .values()
            .filter(|step| step.run_id == input.run_id)
            .cloned()
            .collect();
        if input.resolve_data.is_none() {
            steps.iter_mut().for_each(Step::strip_data);
        }
        let page = entity_page(steps, &input.pagination, SortOrder::Desc, |step| {
            (step.created_at, step.step_id.0.clone())
        });
        Box::pin(std::future::ready(Ok(page)))
    }
}

impl Events for AppendOnlyWorld {
    fn create(&self, input: EventsCreateInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
        Box::pin(async move {
            match self
                .decide(RulesCall::EventsCreate(Box::new(input)))
                .await?
            {
                WorldResult::Event(result) => Ok(*result),
                other => Err(errors::internal(format!(
                    "events.create answered {other:?}"
                ))),
            }
        })
    }

    fn get(&self, input: EventsGetInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
        let event = input
            .event_id
            .slot()
            .and_then(|slot| {
                self.records()
                    .events
                    .get(&(input.run_id.0.clone(), slot))
                    .cloned()
            })
            .map(|event| EventResult {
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
            })
            .ok_or_else(|| {
                errors::world_error(
                    404,
                    "",
                    format!("Event {} in run {} not found", input.event_id, input.run_id),
                )
            });
        Box::pin(std::future::ready(event))
    }

    fn list(&self, input: EventsListInput) -> BoxFuture<'_, Result<EventListResponse, WorldError>> {
        let records = self.records();
        let record = records.runs.get(&input.run_id.0);
        let snapshot = EventLogSnapshot {
            seq: record.map_or(0, |record| record.event_count),
            seq_in_band: record.map_or(rules::IN_BAND_SEQ_AT_RUN_CREATION, |record| {
                record.seq_in_band
            }),
        };
        let max_events = record.map(|record| rules::max_events_for(&record.run, MAX_EVENTS));
        let events: Vec<Event> = records
            .slots(&input.run_id.0)
            .into_iter()
            .map(|(_, event)| event.clone())
            .collect();
        drop(records);
        let (data, has_more) =
            events_page(events, &input.pagination, MAX_EVENTS, input.resolve_data);
        Box::pin(std::future::ready(Ok(EventListResponse {
            cursor: data.last().map(|event| event_cursor(&event.event_id)),
            data,
            has_more,
            snapshot: Some(snapshot),
            max_events,
        })))
    }

    fn list_by_correlation_id(
        &self,
        input: EventsListByCorrelationIdInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Event>, WorldError>> {
        let events: Vec<Event> = self
            .records()
            .slots(&input.run_id.0)
            .into_iter()
            .map(|(_, event)| event)
            .filter(|event| event.correlation_id == input.correlation_id)
            .cloned()
            .collect();
        let (data, has_more) =
            events_page(events, &input.pagination, PAGE_LIMIT, input.resolve_data);
        Box::pin(std::future::ready(Ok(PaginatedResponse {
            cursor: data.last().map(|event| event_cursor(&event.event_id)),
            data,
            has_more,
            page_info: None,
        })))
    }
}

impl Hooks for AppendOnlyWorld {
    fn get(&self, input: HooksGetInput) -> BoxFuture<'_, Result<Hook, WorldError>> {
        let records = self.records();
        let hook = match records.hooks.get(&input.hook_id.0) {
            Some(hook) if records.hook_available(hook, self.now()) => {
                Ok(Self::hook_view(&records, hook.clone(), input.resolve_data))
            }
            _ => Err(errors::hook_not_found()),
        };
        Box::pin(std::future::ready(hook))
    }

    fn get_by_token(&self, input: HooksGetByTokenInput) -> BoxFuture<'_, Result<Hook, WorldError>> {
        let records = self.records();
        let hook = records
            .tokens
            .get(&input.token)
            .and_then(|owner| records.hooks.get(&owner.hook_id.0))
            .filter(|hook| hook.token == input.token && records.hook_available(hook, self.now()))
            .map(|hook| Self::hook_view(&records, hook.clone(), input.resolve_data))
            .ok_or_else(|| {
                world_error(
                    WorldErrorCode::NotFound,
                    format!("Hook with token {} not found", input.token),
                )
            });
        Box::pin(std::future::ready(hook))
    }

    fn list(
        &self,
        input: HooksListInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Hook>, WorldError>> {
        let records = self.records();
        let now = self.now();
        let run_id = input.run_id.filter(|run_id| !run_id.0.is_empty());
        let hooks: Vec<Hook> = records
            .hooks
            .values()
            .filter(|hook| run_id.as_ref().is_none_or(|run_id| hook.run_id == *run_id))
            .filter(|hook| records.hook_available(hook, now))
            .map(|hook| Self::hook_view(&records, hook.clone(), input.resolve_data))
            .collect();
        drop(records);
        let page = entity_page(hooks, &input.pagination, SortOrder::Asc, |hook| {
            (hook.created_at, hook.hook_id.0.clone())
        });
        Box::pin(std::future::ready(Ok(page)))
    }
}

impl Streams for AppendOnlyWorld {
    fn write_multi(&self, input: StreamsWriteMultiInput) -> BoxFuture<'_, Result<(), WorldError>> {
        if !input.chunks.is_empty() {
            self.append_stream(&input.run_id, &input.name, input.chunks, false);
        }
        Box::pin(std::future::ready(Ok(())))
    }

    fn close(&self, input: StreamsCloseInput) -> BoxFuture<'_, Result<(), WorldError>> {
        self.append_stream(&input.run_id, &input.name, Vec::new(), true);
        Box::pin(std::future::ready(Ok(())))
    }

    /// Reads a page of the stream's chunks, reading again after each write
    /// until the read's `wait` passes while there is no chunk and the
    /// stream is open.
    fn get_chunks(
        &self,
        input: StreamsGetChunksInput,
    ) -> BoxFuture<'_, Result<StreamChunksResponse, WorldError>> {
        Box::pin(async move {
            let wait = input
                .wait
                .map_or(Duration::ZERO, |wait| Duration::from_millis(wait.0))
                .min(MAX_STREAM_WAIT);
            let deadline = tokio::time::Instant::now() + wait;
            loop {
                let changes = self.inner.changes.subscribe();
                let page = self.read_chunks(&input);
                if !page.data.is_empty() || page.done || tokio::time::Instant::now() >= deadline {
                    return Ok(page);
                }
                self.wait_change(changes, deadline).await;
            }
        })
    }

    fn get_info(
        &self,
        input: StreamsGetInfoInput,
    ) -> BoxFuture<'_, Result<StreamInfoResponse, WorldError>> {
        let info = lock(&self.inner.streams).get(&input.name).map_or(
            StreamInfoResponse {
                tail_index: -1,
                done: false,
            },
            |stream| StreamInfoResponse {
                tail_index: stream.chunks.len() as i64 - 1,
                done: stream.done,
            },
        );
        Box::pin(std::future::ready(Ok(info)))
    }

    fn list(&self, input: StreamsListInput) -> BoxFuture<'_, Result<Vec<String>, WorldError>> {
        let names = lock(&self.inner.streams)
            .iter()
            .filter(|(_, stream)| stream.run_id == input.run_id.0)
            .map(|(name, _)| name.clone())
            .collect();
        Box::pin(std::future::ready(Ok(names)))
    }
}

/// The World's limits.
fn limits() -> RulesLimits {
    RulesLimits {
        max_events: MAX_EVENTS,
        hook_retention_days: 30.0,
        max_lock_waiters: None,
        max_lock_concurrency: None,
        max_run_end_records: None,
        data_retention_ms: None,
        metadata_retention_ms: None,
    }
}

/// A page of entities ordered by `(created_at, id)`, paged with
/// `<millis>|<id>` cursors.
fn entity_page<T>(
    mut items: Vec<T>,
    pagination: &PaginationOptions,
    default_order: SortOrder,
    key: impl Fn(&T) -> (Timestamp, String),
) -> PaginatedResponse<T> {
    let descending = pagination.sort_order.unwrap_or(default_order) == SortOrder::Desc;
    items.sort_by_key(|item| key(item));
    if descending {
        items.reverse();
    }
    if let Some((at, id)) = pagination
        .cursor
        .as_deref()
        .and_then(|cursor| cursor.split_once('|'))
    {
        let after = (Timestamp(at.parse().unwrap_or_default()), id.to_owned());
        items.retain(|item| {
            let item = key(item);
            if descending {
                item < after
            } else {
                item > after
            }
        });
    }
    let limit = pagination.limit.unwrap_or(PAGE_LIMIT) as usize;
    let has_more = items.len() > limit;
    items.truncate(limit);
    let cursor = items.last().map(|item| {
        let (at, id) = key(item);
        format!("{}|{id}", at.0)
    });
    PaginatedResponse {
        data: items,
        cursor,
        has_more,
        page_info: None,
    }
}

/// A page of a run's events, in log order unless the pagination says
/// otherwise, after the event its `key:<event ID>` cursor names.
fn events_page(
    mut events: Vec<Event>,
    pagination: &PaginationOptions,
    default_limit: u32,
    resolve_data: ResolveData,
) -> (Vec<Event>, bool) {
    if pagination.sort_order == Some(SortOrder::Desc) {
        events.reverse();
    }
    let after = pagination
        .cursor
        .as_deref()
        .map(|cursor| cursor.strip_prefix("key:").unwrap_or(cursor));
    if let Some(after) = after
        && let Some(position) = events.iter().position(|event| event.event_id.0 == after)
    {
        events.drain(..=position);
    }
    let limit = pagination.limit.unwrap_or(default_limit) as usize;
    let has_more = events.len() > limit;
    events.truncate(limit);
    if resolve_data.is_none() {
        events.iter_mut().for_each(Event::strip_data);
    }
    (events, has_more)
}

fn event_cursor(event_id: &EventId) -> String {
    format!("key:{event_id}")
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The records the World rules read and write, and the event log.
#[derive(Default)]
struct Records {
    lock_ticks: BTreeMap<String, LockTickRecord>,
    runs: BTreeMap<String, RunRecord>,
    events: BTreeMap<(String, u64), Event>,
    steps: BTreeMap<(String, String), Step>,
    waits: BTreeMap<(String, String), Wait>,
    hooks: BTreeMap<String, Hook>,
    tokens: BTreeMap<String, TokenOwner>,
    disposals: BTreeMap<String, HookDisposal>,
    resumes: BTreeMap<(String, String), HookResume>,
    rejections: BTreeMap<String, StartHookRejection>,
    lock_keys: BTreeMap<(String, String), LockKeyState>,
    lock_calls: BTreeMap<(String, String), LockCallRecord>,
    rate_keys: BTreeMap<String, RateKeyState>,
}

impl Records {
    /// Reports whether the run holds a payload of a hook.
    fn received(&self, run_id: &RunId) -> bool {
        self.events.values().any(|event| {
            event.run_id == *run_id && matches!(event.kind, EventKind::HookReceived(_))
        })
    }

    /// `isAvailable`: a hook not disposed of whose token is retained or
    /// whose run has not ended.
    fn hook_available(&self, hook: &Hook, now: Timestamp) -> bool {
        if self.disposals.contains_key(&hook.hook_id.0) {
            return false;
        }
        if hook.token_retention_until.is_some_and(|until| until > now) {
            return true;
        }
        self.runs
            .get(&hook.run_id.0)
            .is_some_and(|record| !record.run.status.is_terminal())
    }

    /// Commits a session's write.
    fn commit(&mut self, commit: StoreCommit) -> StoreAnswer {
        for event in commit.events {
            self.append(event);
        }
        for write in commit.writes {
            self.write(write);
        }
        StoreAnswer::Committed
    }

    /// Answers one of the rules' reads.
    fn read(&self, read: &RulesRead) -> RulesRecord {
        let some = |record: Option<RulesRecord>| record.unwrap_or(RulesRecord::None);
        match read {
            RulesRead::Run { run_id }
            | RulesRead::RunAnyTag { run_id }
            | RulesRead::RunPayloads { run_id } => {
                some(self.runs.get(&run_id.0).map(|record| RulesRecord::Run {
                    record: Box::new(record.clone()),
                }))
            }
            RulesRead::LastSlot { run_id } => some(
                self.slots(&run_id.0)
                    .last()
                    .map(|(slot, _)| RulesRecord::Slot { slot: *slot }),
            ),
            RulesRead::Step { run_id, step_id } | RulesRead::StepPayloads { run_id, step_id } => {
                some(
                    self.steps
                        .get(&(run_id.0.clone(), step_id.0.clone()))
                        .map(|step| RulesRecord::Step {
                            step: Box::new(step.clone()),
                        }),
                )
            }
            RulesRead::Wait {
                run_id,
                correlation_id,
            } => some(
                self.waits
                    .get(&(run_id.0.clone(), correlation_id.clone()))
                    .map(|wait| RulesRecord::Wait { wait: wait.clone() }),
            ),
            RulesRead::Hook { hook_id } | RulesRead::HookPayloads { hook_id } => {
                some(self.hooks.get(&hook_id.0).map(|hook| RulesRecord::Hook {
                    hook: Box::new(hook.clone()),
                }))
            }
            RulesRead::RunHooks { run_id } => RulesRecord::Hooks {
                hooks: self
                    .hooks
                    .values()
                    .filter(|hook| hook.run_id == *run_id)
                    .cloned()
                    .collect(),
            },
            RulesRead::Token { token } => {
                some(self.tokens.get(token).map(|owner| RulesRecord::Token {
                    owner: owner.clone(),
                }))
            }
            RulesRead::Disposal { hook_id } => some(self.disposals.get(&hook_id.0).map(
                |disposal| RulesRecord::Disposal {
                    disposal: disposal.clone(),
                },
            )),
            RulesRead::Resume { run_id, resume_id } => some(
                self.resumes
                    .get(&(run_id.0.clone(), resume_id.clone()))
                    .map(|resume| RulesRecord::Resume {
                        resume: resume.clone(),
                    }),
            ),
            RulesRead::StartHookRejection { run_id } => {
                some(self.rejections.get(&run_id.0).map(|rejection| {
                    RulesRecord::StartHookRejection {
                        rejection: rejection.clone(),
                    }
                }))
            }
            RulesRead::EventAt { run_id, slot } => some(
                self.events
                    .get(&(run_id.0.clone(), *slot))
                    .map(event_record),
            ),
            RulesRead::FindEvent {
                run_id,
                correlation_id,
                event_type,
            } => some(
                self.slots(&run_id.0)
                    .into_iter()
                    .map(|(_, event)| event)
                    .find(|event| {
                        event.correlation_id == *correlation_id
                            && event.kind.event_type() == *event_type
                    })
                    .map(event_record),
            ),
            RulesRead::CorrelationAfter {
                run_id,
                correlation_id,
                after,
            } => some(
                self.slots(&run_id.0)
                    .into_iter()
                    .find(|(slot, event)| *slot > *after && event.correlation_id == *correlation_id)
                    .map(|(slot, _)| RulesRecord::Slot { slot }),
            ),
            RulesRead::Events {
                run_id,
                after,
                before,
            } => RulesRecord::Events {
                events: self
                    .slots(&run_id.0)
                    .into_iter()
                    .filter(|(slot, _)| slot > after && slot < before)
                    .map(|(_, event)| event.clone())
                    .collect(),
            },
            RulesRead::LockKey { key, tag } => some(
                self.lock_keys
                    .get(&(key.clone(), tag.clone()))
                    .map(|state| RulesRecord::LockKey {
                        state: state.clone(),
                    }),
            ),
            RulesRead::LockCall {
                run_id,
                correlation_id,
            } => some(
                self.lock_calls
                    .get(&(run_id.0.clone(), correlation_id.clone()))
                    .map(|call| RulesRecord::LockCall { call: call.clone() }),
            ),
            RulesRead::RunLockCalls { run_id } => RulesRecord::LockCalls {
                calls: self
                    .lock_calls
                    .values()
                    .filter(|call| call.run_id == *run_id)
                    .cloned()
                    .collect(),
            },
            RulesRead::RateKey { key } => some(
                self.rate_keys
                    .get(key)
                    .map(|state| RulesRecord::RateKey { state: *state }),
            ),
            RulesRead::LockTick { id } => some(
                self.lock_ticks
                    .get(id)
                    .map(|tick| RulesRecord::LockTick { tick: tick.clone() }),
            ),
        }
    }

    /// A run's events, by slot.
    fn slots(&self, run_id: &str) -> Vec<(u64, &Event)> {
        self.events
            .range((run_id.to_owned(), 0)..(run_id.to_owned(), u64::MAX))
            .map(|((_, slot), event)| (*slot, event))
            .collect()
    }

    fn append(&mut self, event: Event) {
        let slot = event.event_id.slot().expect("a slot-numbered event");
        let run_id = event.run_id.0.clone();
        self.events.insert((run_id.clone(), slot), event);
        if let Some(record) = self.runs.get_mut(&run_id) {
            record.event_count = record.event_count.max(slot);
        }
    }

    fn write(&mut self, write: RulesWrite) {
        match write {
            // A write leaves out the payloads the record already holds.
            RulesWrite::PutRun { mut record } => {
                if let Some(stored) = self.runs.remove(&record.run.run_id.0) {
                    record.run.input = record.run.input.or(stored.run.input);
                    record.run.output = record.run.output.or(stored.run.output);
                    record.run.error = record.run.error.or(stored.run.error);
                }
                self.runs.insert(record.run.run_id.0.clone(), *record);
            }
            RulesWrite::PutStep { mut step } => {
                let key = (step.run_id.0.clone(), step.step_id.0.clone());
                if let Some(stored) = self.steps.remove(&key) {
                    step.input = step.input.or(stored.input);
                    step.output = step.output.or(stored.output);
                    step.error = step.error.or(stored.error);
                }
                self.steps.insert(key, *step);
            }
            RulesWrite::PutWait {
                correlation_id,
                wait,
            } => {
                self.waits
                    .insert((wait.run_id.0.clone(), correlation_id), wait);
            }
            RulesWrite::DeleteRunWaits { run_id } => {
                self.waits.retain(|(run, _), _| *run != run_id.0);
            }
            RulesWrite::PutHook { hook } => {
                self.hooks.insert(hook.hook_id.0.clone(), *hook);
            }
            RulesWrite::DeleteHook { hook_id } => {
                self.hooks.remove(&hook_id.0);
            }
            RulesWrite::PutToken { token, owner } => {
                self.tokens.insert(token, owner);
            }
            RulesWrite::DeleteToken { token } => {
                self.tokens.remove(&token);
            }
            RulesWrite::PutDisposal { hook_id, disposal } => {
                self.disposals.insert(hook_id.0, disposal);
            }
            RulesWrite::PutResume {
                run_id,
                resume_id,
                resume,
            } => {
                self.resumes.insert((run_id.0, resume_id), resume);
            }
            RulesWrite::PutStartHookRejection { run_id, rejection } => {
                self.rejections.insert(run_id.0, rejection);
            }
            RulesWrite::PutLockKey { key, tag, state } => {
                self.lock_keys.insert((key, tag), state);
            }
            RulesWrite::PutLockCall { call } => {
                self.lock_calls
                    .insert((call.run_id.0.clone(), call.correlation_id.clone()), call);
            }
            RulesWrite::PutRateKey { key, state } => {
                self.rate_keys.insert(key, state);
            }
            RulesWrite::PurgeRun { run_id, .. } => {
                for ((run, _), step) in &mut self.steps {
                    if *run == run_id.0 {
                        step.input = None;
                        step.output = None;
                        step.error = None;
                    }
                }
                for hook in self.hooks.values_mut() {
                    if hook.run_id == run_id {
                        hook.metadata = None;
                    }
                }
                for ((run, _), event) in &mut self.events {
                    if *run == run_id.0 {
                        scrub(event);
                    }
                }
            }
            RulesWrite::PurgeStepWrite {
                run_id,
                step_id,
                slot,
            } => {
                if let Some(step) = self.steps.get_mut(&(run_id.0.clone(), step_id.0)) {
                    step.output = None;
                    step.error = None;
                }
                if let Some(event) = self.events.get_mut(&(run_id.0, slot)) {
                    scrub(event);
                }
            }
            RulesWrite::PutLockTick { id, key, tag, .. } => {
                self.lock_ticks
                    .entry(id)
                    .or_insert(LockTickRecord { key, tag });
            }
            RulesWrite::DeleteRun { run_id } => {
                let run = run_id.0.as_str();
                self.runs.remove(run);
                self.events.retain(|(of, _), _| of != run);
                self.steps.retain(|(of, _), _| of != run);
                self.waits.retain(|(of, _), _| of != run);
                self.hooks.retain(|_, hook| hook.run_id != run_id);
                self.tokens.retain(|_, owner| owner.run_id != run_id);
                self.disposals
                    .retain(|_, disposal| disposal.run_id != run_id);
                self.resumes.retain(|(of, _), _| of != run);
                self.rejections.remove(run);
                self.lock_calls.retain(|(of, _), _| of != run);
            }
        }
    }
}

fn event_record(event: &Event) -> RulesRecord {
    RulesRecord::Event {
        event: Box::new(event.clone()),
    }
}

/// Deletes an event's payloads.
fn scrub(event: &mut Event) {
    match &mut event.kind {
        EventKind::RunCreated(data) | EventKind::RunStarted(Some(data)) => {
            data.input = Default::default();
            if let Some(start_hook) = &mut data.start_hook {
                start_hook.metadata = None;
            }
        }
        EventKind::RunCompleted(data) => data.output = None,
        EventKind::RunFailed(data) => data.error = None,
        EventKind::StepCreated(data) => data.input = Default::default(),
        EventKind::StepStarted(data) => data.input = None,
        EventKind::StepCompleted(data)
        | EventKind::StepFailed(data)
        | EventKind::StepRetrying(data) => {
            data.result = None;
            data.error = None;
        }
        EventKind::HookCreated(data) => data.metadata = None,
        EventKind::HookReceived(data) => data.payload = None,
        _ => {}
    }
}

/// The World's queue: each message delivered by a task of its own.
#[derive(Default)]
struct Queue {
    /// The executor, until the queue closes.
    executor: Mutex<Option<BoundExecutor>>,
    /// The IDs of the messages in flight, by their idempotency keys.
    keys: Mutex<HashMap<String, String>>,
    /// The gate of each run's orchestrator and each lock tick, which lets
    /// one of their messages be delivered at a time.
    gates: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    next_id: AtomicU64,
    closed: watch::Sender<bool>,
    /// The delivery tasks that have not ended, which `close` waits for.
    tasks: AtomicUsize,
    ended: Notify,
}

/// One message in flight.
struct Message {
    payload: QueuePayload,
    meta: QueueMeta,
    delay: Duration,
    key: Option<String>,
}

impl Queue {
    /// Queues a message, or refuses it once the queue is closed.
    fn enqueue(
        self: &Arc<Self>,
        input: QueueInput,
        now: Timestamp,
    ) -> Result<QueueResult, WorldError> {
        let Some(executor) = lock(&self.executor).clone() else {
            return Err(world_error(
                WorldErrorCode::Cancelled,
                "the World is closed",
            ));
        };
        let QueueInput {
            queue_name,
            message,
            opts,
        } = input;
        let message_id = {
            let mut keys = lock(&self.keys);
            if let Some(message_id) = keys.get(&opts.idempotency_key) {
                return Ok(QueueResult {
                    message_id: message_id.clone(),
                });
            }
            let message_id = format!("msg_{}", self.next_id.fetch_add(1, Ordering::Relaxed));
            if !opts.idempotency_key.is_empty() {
                keys.insert(opts.idempotency_key.clone(), message_id.clone());
            }
            message_id
        };
        let message = Message {
            payload: message,
            meta: QueueMeta {
                queue_name,
                message_id: message_id.clone(),
                attempt: 0,
                delivery_count: 0,
                created_at: Some(now),
                deployment_id: opts.deployment_id,
                request_id: None,
                invocation_started_at: None,
            },
            delay: Duration::from_secs_f64(opts.delay_seconds.unwrap_or_default().max(0.0)),
            key: (!opts.idempotency_key.is_empty()).then_some(opts.idempotency_key),
        };
        self.tasks.fetch_add(1, Ordering::SeqCst);
        let queue = self.clone();
        tokio::spawn(async move {
            queue.deliver(executor, &message).await;
            if let Some(key) = &message.key {
                let mut keys = lock(&queue.keys);
                if keys.get(key) == Some(&message.meta.message_id) {
                    keys.remove(key);
                }
            }
            queue.tasks.fetch_sub(1, Ordering::SeqCst);
            queue.ended.notify_waiters();
        });
        Ok(QueueResult { message_id })
    }

    /// Delivers a message until a delivery acknowledges it, it reaches its
    /// last delivery or the queue closes.
    async fn deliver(&self, executor: BoundExecutor, message: &Message) {
        if !self.sleep(message.delay).await {
            return;
        }
        let gate = route(&message.payload, None).gate_key.map(|key| {
            lock(&self.gates)
                .entry(key)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        });
        let (mut deliveries, mut handoffs, mut failed) = (0u32, 0u32, 0u32);
        let mut held = None;
        while deliveries - handoffs < MAX_DELIVERIES {
            if held.is_none()
                && let Some(gate) = &gate
            {
                let mut closed = self.closed.subscribe();
                held = tokio::select! {
                    guard = gate.clone().lock_owned() => Some(guard),
                    _ = closed.wait_for(|closed| *closed) => return,
                };
            }
            deliveries += 1;
            let mut meta = message.meta.clone();
            meta.delivery_count = deliveries;
            meta.attempt = deliveries - handoffs;
            let result = executor.execute(message.payload.clone(), meta).await;
            if *self.closed.borrow() {
                return;
            }
            let delay = match result {
                Ok(QueueHandlerResult {
                    timeout_seconds: None,
                }) => return,
                Ok(QueueHandlerResult {
                    timeout_seconds: Some(seconds),
                }) if seconds <= 0.0 => {
                    // A handoff keeps the gate and is not an attempt.
                    handoffs += 1;
                    continue;
                }
                Ok(QueueHandlerResult {
                    timeout_seconds: Some(seconds),
                }) => Duration::from_secs_f64(seconds),
                Err(_) => {
                    failed += 1;
                    (Duration::from_millis(20) * failed).min(Duration::from_secs(1))
                }
            };
            held = None;
            if !self.sleep(delay).await {
                return;
            }
        }
    }

    /// Sleeps `delay`, and reports whether it passed before the queue
    /// closed.
    async fn sleep(&self, delay: Duration) -> bool {
        let mut closed = self.closed.subscribe();
        if *closed.borrow() {
            return false;
        }
        if delay.is_zero() {
            return true;
        }
        tokio::select! {
            _ = tokio::time::sleep(delay) => true,
            _ = closed.wait_for(|closed| *closed) => false,
        }
    }

    /// Stops delivering and waits for the deliveries running to end.
    async fn close(&self) {
        // The executor holds the World, which holds the queue.
        lock(&self.executor).take();
        self.closed.send_replace(true);
        loop {
            let ended = self.ended.notified();
            if self.tasks.load(Ordering::SeqCst) == 0 {
                return;
            }
            ended.await;
        }
    }
}
