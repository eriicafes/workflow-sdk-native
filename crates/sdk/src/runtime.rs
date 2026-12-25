//! The host: executors and the runtime that runs deliveries through the
//! core.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream::{FuturesUnordered, StreamExt};
use futures_util::{FutureExt, future::BoxFuture as LocalCall};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use workflow_native_core::protocol::entities::Run;
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::queue::{
    HealthCheckPayload, QueueHandlerResult, QueueMeta, QueuePayload, QueueResult,
    queue_workflow_name,
};
use workflow_native_core::protocol::rules::{RulesRecord, RulesWrite};
use workflow_native_core::protocol::store::{StoreAnswer, StoreCommit, StoreRequest};
use workflow_native_core::protocol::time::{Millis, Timestamp};
use workflow_native_core::protocol::worker::{
    Action, Answer, DeliveryOutcome, DeliveryStart, Feed, Job, ParentNotice, ReplayResult,
    StepInvocation, StepOutcome,
};
use workflow_native_core::protocol::world::{
    EventBatchResult, EventResult, StreamsWriteMultiInput, WorldCall, WorldError, WorldResult,
};
use workflow_native_core::session::Session as Machine;

use crate::error::timestamp;
use crate::registry::Registry;
use crate::warnings::RunLog;
use crate::worlds::{BoxFuture, EventsSubscribeInput, StoreTransaction, StreamRef, World};
use crate::{Error, executor, lifecycle, step, telemetry};

/// Executes each message a World's queue delivers, as a queue handler.
/// [`Registry`] executes it with the workflows and steps it lists on a
/// [`Runtime`], and [`RemoteExecutor`](crate::server::RemoteExecutor) sends
/// it to an app's flow route instead.
///
/// An empty result acknowledges the message, `timeout_seconds` has it
/// delivered again after that many seconds, and an error has the World
/// retry it as its queue retries failures.
pub trait Executor: Send + Sync + 'static {
    /// Executes a message on `runtime`.
    fn execute<'a>(
        &'a self,
        runtime: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>>;
}

impl Executor for Registry {
    fn execute<'a>(
        &'a self,
        runtime: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
        Box::pin(runtime.execute(self, message, meta))
    }
}

impl<E: Executor + ?Sized> Executor for Arc<E> {
    fn execute<'a>(
        &'a self,
        runtime: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
        (**self).execute(runtime, message, meta)
    }
}

/// Executes a World's deliveries through the core: starts the core's
/// session for each and carries out each turn's actions as they come: makes
/// the World calls, replays workflow code, runs step functions on tokio,
/// arms timers and follows the World's push of the run's events, feeding
/// back each answer once it has one. A World builds one and hands it to its
/// [`Executor`].
pub struct Runtime {
    pub(crate) world: Arc<dyn World>,
    /// The near-due timers this process sent, by key.
    sent_timers: Mutex<SentKeys>,
}

impl Runtime {
    /// Returns a runtime of `world`. The first World a runtime is made for
    /// becomes the one [`start`](crate::start) uses, unless
    /// [`set_world`](crate::set_world) set one.
    pub fn new(world: impl World) -> Self {
        Self::from_arc(Arc::new(world))
    }

    pub(crate) fn from_arc(world: Arc<dyn World>) -> Self {
        crate::client::set_default_world(world.clone(), false);
        Runtime {
            world,
            sent_timers: Mutex::default(),
        }
    }

    /// Executes a message with the workflows and steps `registry` lists,
    /// and answers a health check.
    pub async fn execute(
        &self,
        registry: &Registry,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> Result<QueueHandlerResult, Error> {
        if let QueuePayload::HealthCheck(check) = &message {
            return self
                .health_check(check)
                .await
                .map(|()| QueueHandlerResult::default())
                .map_err(|error| Error::new(error.message));
        }
        match self.deliver(registry, message, meta).await {
            DeliveryOutcome::Ack => Ok(QueueHandlerResult::default()),
            DeliveryOutcome::Redeliver { after } => Ok(QueueHandlerResult {
                timeout_seconds: Some(after.0 as f64 / 1000.0),
            }),
            DeliveryOutcome::Retry { message } => Err(Error::new(message)),
        }
    }
}

/// An [`Executor`] with the [`Runtime`] it executes on, as a World holds
/// them. Clones share both.
#[derive(Clone)]
pub struct BoundExecutor {
    executor: Arc<dyn Executor>,
    runtime: Arc<Runtime>,
}

impl BoundExecutor {
    /// Binds `executor` to `runtime`.
    pub fn new(executor: impl Executor, runtime: Runtime) -> Self {
        BoundExecutor {
            executor: Arc::new(executor),
            runtime: Arc::new(runtime),
        }
    }

    /// Executes a message.
    pub async fn execute(
        &self,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> Result<QueueHandlerResult, Error> {
        self.executor.execute(&self.runtime, message, meta).await
    }
}

/// What a delivery records as it runs: its spans, the run's log it read
/// and the run ends it wrote.
struct Watch {
    trace: telemetry::DeliveryTrace,
    /// The `workflow.run` span of the workflow the delivery holds.
    run_span: Mutex<Option<telemetry::RunSpan>>,
    log: Mutex<RunLog>,
    ends: Mutex<Vec<lifecycle::RunEnd>>,
}

impl Watch {
    /// Records what a World call returned. `created` reports that the call
    /// appended events.
    fn observe(&self, created: bool, result: &WorldResult) {
        self.trace.observe(result);
        lock(&self.log).observe(result);
        if created {
            lifecycle::observe(&mut lock(&self.ends), result);
        }
    }

    /// Ends the span of the workflow the delivery holds, with its result
    /// when it returned or failed.
    fn end_workflow(&self, result: Option<&ReplayResult>) {
        if let Some(span) = lock(&self.run_span).take() {
            span.end(result, lock(&self.log).count());
        }
    }
}

/// A delivery's writes as a Store transaction: the reads and commits its
/// session asks of the Store, and the events it committed, which the host
/// observes as it would a World's answer.
struct DeliveryWrite<'a> {
    delivery: &'a Arc<Mutex<Machine>>,
    /// The Store's reads and commits the session asked for, in order.
    asked: VecDeque<Action>,
    /// The turns' other actions, which the delivery carries out after.
    rest: Vec<Action>,
    /// The commit asked for last.
    commit: Option<StoreCommit>,
    observed: Vec<WorldResult>,
    /// The session's refusal of an answer.
    failed: Option<String>,
}

impl StoreTransaction for DeliveryWrite<'_> {
    fn request(&mut self) -> Option<StoreRequest> {
        if self.failed.is_some() {
            return None;
        }
        match self.asked.pop_front()? {
            Action::Read { reads } => Some(StoreRequest::Read { reads }),
            Action::Commit { commit } => {
                self.commit = Some(commit.clone());
                Some(StoreRequest::Commit { commit })
            }
            _ => None,
        }
    }

    fn answer(&mut self, answer: StoreAnswer) {
        match &answer {
            StoreAnswer::Committed => {
                if let Some(commit) = self.commit.take() {
                    self.observed.extend(committed(commit));
                }
            }
            StoreAnswer::Records { records } => {
                for record in records {
                    if let RulesRecord::Events { events } = record
                        && !events.is_empty()
                    {
                        self.observed
                            .push(WorldResult::EventBatch(EventBatchResult {
                                results: Vec::new(),
                                events: events.clone(),
                                has_more: false,
                                allocated: None,
                            }));
                    }
                }
            }
            _ => {}
        }
        let turn = lock(self.delivery).feed(Feed {
            now: now(),
            answers: vec![Answer::Store { answer }],
        });
        match turn {
            Ok(turn) => {
                for action in turn.actions {
                    if matches!(action, Action::Read { .. } | Action::Commit { .. }) {
                        self.asked.push_back(action);
                    } else {
                        self.rest.push(action);
                    }
                }
            }
            Err(error) => self.failed = Some(error.to_string()),
        }
    }
}

/// A commit's events as the answer the host observes: each appended event
/// with the run the commit wrote, by run.
fn committed(commit: StoreCommit) -> Vec<WorldResult> {
    let runs: std::collections::HashMap<RunId, Run> = commit
        .writes
        .iter()
        .filter_map(|write| match write {
            RulesWrite::PutRun { record } => Some((record.run.run_id.clone(), record.run.clone())),
            _ => None,
        })
        .collect();
    commit
        .events
        .into_iter()
        .map(|event| {
            let result = EventResult {
                run: runs.get(&event.run_id).cloned(),
                event: Some(event),
                events: Vec::new(),
                has_more: false,
                step: None,
                hook: None,
                wait: None,
                step_created: false,
                allocated: None,
                max_events: None,
                lock_handoffs: Vec::new(),
                lock_tick: None,
            };
            WorldResult::Event(Box::new(result))
        })
        .collect()
}

impl Runtime {
    /// Runs a delivery, then ends its spans, logs the warnings its run's log
    /// calls for and hands the run ends it wrote to the lifecycle hooks.
    async fn deliver(
        &self,
        registry: &Registry,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> DeliveryOutcome {
        let queue_name = meta.queue_name.clone();
        let watch = Watch {
            trace: telemetry::DeliveryTrace::start(&message, &meta),
            run_span: Mutex::new(None),
            log: Mutex::default(),
            ends: Mutex::default(),
        };
        let outcome = watch
            .trace
            .instrument(self.drive(registry, message, meta, &watch))
            .await;
        watch.end_workflow(None);
        let workflow_name = queue_workflow_name(&queue_name).unwrap_or_default();
        lock(&watch.log).warn(registry, workflow_name);
        let ends = std::mem::take(&mut *lock(&watch.ends));
        lifecycle::dispatch(&self.world, &queue_name, ends);
        watch.trace.end(&outcome);
        outcome
    }

    async fn drive(
        &self,
        registry: &Registry,
        message: QueuePayload,
        meta: QueueMeta,
        watch: &Watch,
    ) -> DeliveryOutcome {
        let run_id = message
            .invoke()
            .map(|message| message.run_id.clone())
            .unwrap_or_default();
        let mut entropy = vec![0u8; 32];
        getrandom::fill(&mut entropy).expect("the system has no randomness");
        let features = self.world.features();
        let start = DeliveryStart {
            protocol_version: workflow_native_core::PROTOCOL_VERSION,
            message,
            meta,
            now: now(),
            entropy: Payload::from(entropy),
            deployment_id: self.world.get_deployment_id(),
            environment: self.world.get_environment(),
            base_url: self.world.base_url(),
            capabilities: self.world.capabilities(),
            methods: features.methods(),
            max_queue_delay_ms: features.max_queue_delay_ms.map(Millis),
            store: self.world.store().map(|store| store.store_config()),
            registry: registry.protocol(),
            limits: crate::limits::with_env(&registry.limits),
        };
        let (machine, first) = Machine::start(start);
        let delivery = Arc::new(Mutex::new(machine));
        let mut actions: VecDeque<Action> = first.actions.into();
        // The World calls in flight.
        let mut calls: FuturesUnordered<LocalCall<'_, Answer>> = FuturesUnordered::new();
        // The steps, timers and push send their answers here; dropping the
        // tasks stops the timers and the push.
        let (answer_tx, mut answer_rx) = mpsc::unbounded_channel();
        let mut tasks = JoinSet::new();
        let mut answers = Vec::new();
        // The delivery's workflow, held between its replays and discarded
        // with the delivery.
        let mut workflow: Option<executor::Workflow> = None;
        loop {
            while let Some(action) = actions.pop_front() {
                match action {
                    Action::WorldCall { id, call } => {
                        calls.push(Box::pin(async move {
                            let result = self.call(watch, call).await;
                            Answer::WorldResult { id, result }
                        }));
                    }
                    action @ (Action::Read { .. } | Action::Commit { .. }) => {
                        let Some(store) = self.world.store() else {
                            return DeliveryOutcome::Retry {
                                message: "the core asked a World without a Store to read"
                                    .to_owned(),
                            };
                        };
                        let mut tx = DeliveryWrite {
                            delivery: &delivery,
                            asked: VecDeque::from([action]),
                            rest: Vec::new(),
                            commit: None,
                            observed: Vec::new(),
                            failed: None,
                        };
                        store.serve(&mut tx).await;
                        if let Some(error) = tx.failed {
                            return DeliveryOutcome::Retry { message: error };
                        }
                        for result in &tx.observed {
                            watch.observe(true, result);
                        }
                        actions.extend(tx.rest);
                    }
                    Action::Replay { jobs } => {
                        if let Some(Job::StartWorkflow { run, .. }) = jobs.first() {
                            // A fresh replay discards the workflow held before.
                            watch.end_workflow(None);
                            *lock(&watch.run_span) = Some(watch.trace.workflow_run(run));
                        }
                        if let Some(span) = lock(&watch.run_span).as_mut() {
                            span.replayed(jobs.len());
                        }
                        let workflow = workflow
                            .get_or_insert_with(|| executor::Workflow::new(&self.world, &delivery));
                        let Some(result) = workflow.replay(registry, jobs).await else {
                            return DeliveryOutcome::Retry {
                                message: "the workflow's thread ended".to_owned(),
                            };
                        };
                        if !matches!(result, ReplayResult::Suspended) {
                            watch.end_workflow(Some(&result));
                        }
                        answers.push(Answer::Replayed { result });
                    }
                    Action::StartStep(invocation) => {
                        self.spawn_step(
                            registry,
                            invocation,
                            &delivery,
                            &watch.trace,
                            answer_tx.clone(),
                        );
                    }
                    Action::Timer { id, at } => {
                        let fired = answer_tx.clone();
                        tasks.spawn(async move {
                            tokio::time::sleep(until_duration(at)).await;
                            let _ = fired.send(Answer::Fired { id });
                        });
                    }
                    Action::Watch { run_id, after_slot } => {
                        tasks.spawn(push(
                            self.world.clone(),
                            EventsSubscribeInput { run_id, after_slot },
                            answer_tx.clone(),
                        ));
                    }
                    Action::Done {
                        outcome,
                        notify_parent,
                        refusal,
                    } => {
                        if let Some(notice) = notify_parent {
                            self.notify_parent(notice).await;
                        }
                        if let Some(refusal) = refusal {
                            tracing::error!(run_id = %run_id, "{refusal}");
                        }
                        return outcome;
                    }
                }
            }
            if answers.is_empty() {
                tokio::select! {
                    Some(answer) = calls.next(), if !calls.is_empty() => answers.push(answer),
                    Some(answer) = answer_rx.recv() => answers.push(answer),
                }
            }
            // Everything else already answered goes in the same feed.
            while let Some(Some(answer)) = calls.next().now_or_never() {
                answers.push(answer);
            }
            while let Ok(answer) = answer_rx.try_recv() {
                answers.push(answer);
            }
            let fed = lock(&delivery).feed(Feed {
                now: now(),
                answers: std::mem::take(&mut answers),
            });
            match fed {
                Ok(turn) => actions.extend(turn.actions),
                Err(error) => {
                    return DeliveryOutcome::Retry {
                        message: error.to_string(),
                    };
                }
            }
        }
    }

    fn spawn_step(
        &self,
        registry: &Registry,
        invocation: StepInvocation,
        delivery: &Arc<Mutex<Machine>>,
        trace: &telemetry::DeliveryTrace,
        answers: mpsc::UnboundedSender<Answer>,
    ) {
        let step_id = invocation.step_id.clone();
        let Some(entry) = registry.step_entry(&invocation.step_name) else {
            // The core checks the registry first, so this only happens when
            // it changed under the delivery.
            let error =
                crate::Error::new(format!("step {:?} is not registered", invocation.step_name));
            let _ = answers.send(Answer::StepDone {
                step_id,
                outcome: StepOutcome::Failed {
                    error: executor::encoded(error.to_devalue()),
                    message: error.to_string(),
                    fatal: true,
                    retry_after: None,
                },
            });
            return;
        };
        self.world.record_step_execution(&step_id.0);
        let world = self.world.clone();
        let delivery = delivery.clone();
        let span = trace.step(&invocation);
        tokio::spawn(async move {
            let outcome = span
                .instrument(step::run(entry, invocation, world, delivery))
                .await;
            span.end(&outcome);
            let _ = answers.send(Answer::StepDone { step_id, outcome });
        });
    }

    /// Makes a World call of a delivery in its span: the run messages it
    /// queues carry the delivery's trace context, and the delivery records
    /// what it returned.
    async fn call(&self, watch: &Watch, mut call: WorldCall) -> Result<WorldResult, WorldError> {
        watch.trace.prepare(&mut call);
        let created = matches!(
            call,
            WorldCall::EventsCreate(_) | WorldCall::EventsCreateBatch(_)
        );
        let span = watch.trace.call(&call);
        let result = span.instrument(self.call_world(call)).await;
        span.end(&result);
        if let Ok(result) = &result {
            watch.observe(created, result);
        }
        result
    }

    /// Makes a World call, skipping a near-due timer this process already
    /// sent, as the Workflow SDK's `sendNearDueTimerOnce` does: the queue
    /// would drop the repeat by its key anyway.
    async fn call_world(&self, call: WorldCall) -> Result<WorldResult, WorldError> {
        let key = match &call {
            WorldCall::Queue(input) if near_due_key(&input.opts.idempotency_key) => {
                Some(input.opts.idempotency_key.clone())
            }
            _ => None,
        };
        if let Some(key) = &key
            && !lock(&self.sent_timers).add(key)
        {
            return Ok(WorldResult::Queued(QueueResult::default()));
        }
        let result = crate::worlds::call(&*self.world, call).await;
        if let (Some(key), Err(_)) = (&key, &result) {
            lock(&self.sent_timers).remove(key);
        }
        result
    }

    /// Resumes the child-run completion hook of the run that started the
    /// run this delivery ended. The delivery never fails for it.
    async fn notify_parent(&self, notice: ParentNotice) {
        crate::runs::resume_parent(&self.world, notice).await;
    }
}

impl Runtime {
    /// Answers a health check as the Workflow SDK's
    /// `handleHealthCheckMessage` does: writes the result to the check's
    /// stream and closes it.
    async fn health_check(&self, check: &HealthCheckPayload) -> Result<(), WorldError> {
        let run_id = RunId(check.stream_run_id());
        let name = check.stream_name();
        let result = health_check_answer(check);
        let streams = self.world.streams();
        streams
            .write_multi(StreamsWriteMultiInput {
                run_id: run_id.clone(),
                name: name.clone(),
                chunks: vec![Payload::from(result.into_bytes())],
            })
            .await?;
        streams.close(StreamRef { run_id, name }).await
    }
}

/// A health check's answer: `{"healthy":true,"correlationId":…,
/// "specVersion":…,"timestamp":…}`.
fn health_check_answer(check: &HealthCheckPayload) -> String {
    let mut id = String::with_capacity(check.correlation_id.len() + 2);
    id.push('"');
    for char in check.correlation_id.chars() {
        match char {
            '"' => id.push_str("\\\""),
            '\\' => id.push_str("\\\\"),
            char if (char as u32) < 0x20 => id.push_str(&format!("\\u{:04x}", char as u32)),
            char => id.push(char),
        }
    }
    id.push('"');
    format!(
        "{{\"healthy\":true,\"correlationId\":{id},\"specVersion\":{},\"timestamp\":{}}}",
        workflow_native_core::protocol::SPEC_VERSION,
        now().0,
    )
}

/// Follows the World's push of a run's events, `events.subscribe`, and
/// sends the core what it pushes and whether it is up.
async fn push(
    world: Arc<dyn World>,
    input: EventsSubscribeInput,
    answers: mpsc::UnboundedSender<Answer>,
) {
    let run_id = input.run_id.clone();
    let mut feed = match world.events().subscribe(input).await {
        Ok(Some(feed)) => feed,
        Ok(None) => {
            let _ = answers.send(Answer::Watched { live: false });
            return;
        }
        Err(error) => {
            tracing::debug!(run_id = %run_id, error = %error.message, "live event feed unavailable; polling only");
            let _ = answers.send(Answer::Watched { live: false });
            return;
        }
    };
    let _ = answers.send(Answer::Watched { live: true });
    let error = loop {
        match feed.next().await {
            Some(Ok(event)) => {
                let _ = answers.send(Answer::Events {
                    events: vec![event],
                });
            }
            Some(Err(error)) => break Some(error),
            None => break None,
        }
    };
    tracing::debug!(run_id = %run_id, error = ?error.map(|error| error.message), "live event feed stopped; polling only");
    let _ = answers.send(Answer::Watched { live: false });
}

/// Reports whether `key` is a timer's key by the second it was sent,
/// `wait:<id>:<resumeAtMs>:s<second>`.
fn near_due_key(key: &str) -> bool {
    let Some(rest) = key.strip_prefix("wait:") else {
        return false;
    };
    match rest.rfind(":s") {
        Some(index) => {
            let digits = &rest[index + 2..];
            !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
        }
        None => false,
    }
}

/// A set of the newest keys, as the SDK's `SENT_NEAR_DUE_TIMER_KEYS_LIMIT`
/// bounds it.
#[derive(Default)]
struct SentKeys {
    keys: HashSet<String>,
    order: VecDeque<String>,
}

impl SentKeys {
    const LIMIT: usize = 10_000;

    fn add(&mut self, key: &str) -> bool {
        if !self.keys.insert(key.to_owned()) {
            return false;
        }
        self.order.push_back(key.to_owned());
        while self.keys.len() > Self::LIMIT {
            if let Some(oldest) = self.order.pop_front() {
                self.keys.remove(&oldest);
            }
        }
        true
    }

    fn remove(&mut self, key: &str) {
        self.keys.remove(key);
    }
}

/// The system time, which follows a paused Tokio clock with the `testing`
/// feature.
pub(crate) fn now() -> Timestamp {
    timestamp(crate::clock::system_now())
}

fn until_duration(until: Timestamp) -> Duration {
    Duration::from_millis(until.0.saturating_sub(now().0).max(0) as u64)
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn near_due_keys() {
        assert!(near_due_key("wait:wait_1:100:s5"));
        assert!(!near_due_key("wait:wait_1:100:200"));
        assert!(!near_due_key("wait:wait_1:100:s"));
        assert!(!near_due_key("hook-force-claim-x"));
    }
}
