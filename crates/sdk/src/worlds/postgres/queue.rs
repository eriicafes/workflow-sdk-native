//! The queue: Graphile Worker jobs in world-postgres's shape.
//!
//! Every message is a job of the World's flows task
//! (`<jobPrefix>[<deploymentId>_]flows`, see [`Config::flows_task`]), or of
//! the flows task of the deployment its run is pinned to when that is
//! another, whose payload is world-postgres's `MessageData`: the queue's ID
//! and prefix, the route registered for the prefix, the message's ID,
//! creation time, attempt and idempotency key, and the message itself as
//! base64 of its JSON transport. Its Graphile job key is the message's
//! idempotency key, or its ID. A step's message, and a keyed orchestrator
//! message of a run of spec 9 or later, dedupes on its key while any job
//! holds it (`unsafe_dedupe`); any other keyed message replaces a job not
//! yet taken and keeps its due time (`preserve_run_at`). A delayed message
//! is due `delaySeconds` after it is queued.
//!
//! A delivery that asks to be redelivered (`{ timeoutSeconds }`) adds a new
//! job for the same message, due after the timeout, before its own job
//! completes: a handoff (`0` on a spec 9 orchestrator message) keeps its
//! attempt, goes ahead of other work and takes the run's delivery lease
//! over; a spec 9 orchestrator's other redeliveries count as its next
//! attempt; any other starts its attempt over. A delivery that fails fails
//! its job, which Graphile Worker retries with its backoff, up to
//! [`MAX_JOB_ATTEMPTS`].
//!
//! A spec 9 run's orchestrator deliveries hold the run's delivery lease
//! (see [`leases`](super::leases)): a delivery that finds it held leaves
//! its message for the holder, which re-runs for a wake up to
//! [`MAX_COALESCED_RERUNS`] times, and re-adds what else was left when it
//! releases the lease. The lease is what runs a run's orchestrator
//! deliveries one at a time across every worker, as in world-postgres: its
//! orchestrator jobs are in no Graphile queue, and a wake due while a
//! delivery runs is coalesced into it rather than run beside it, so a step
//! the delivery still runs is never run again by another. A keyed message being delivered in the process
//! makes another job of the same key wait for that delivery, and a key
//! whose delivery completed is acknowledged without running again, as
//! world-postgres's in-process dedup does.
//!
//! A lock tick's message is a job keyed `lock-tick:<id>` in place of its
//! idempotency key, `lock-tick:<id>:<gridMs>`, and in the Graphile queue of
//! the same name, due at the grid point the key names. Every arm of a tick
//! while its job waits is that one job, due at the earliest time any of
//! them asked for, so a tick has at most one job waiting; an arm from the
//! tick's own delivery, whose job is taken, adds the next. The queue runs
//! one of its jobs at a time, so two workers never run one tick at once.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use sqlx::{PgPool, Row};
use tokio::sync::watch;
use workflow_sdk_rs_core::protocol::queue::{
    QueueHandlerResult, QueueInput, QueueMeta, QueuePayload, QueueResult,
};
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::world::WorldError;

use super::config::Config;
use super::leases::{Claim, Continuation, LeftJob, LeftKind, RunLeases};
use super::runner::Claimed;
use crate::runtime::{BoundExecutor, now};
use crate::wire::delivery::{MAX_REDELIVERY_SECONDS, decode_message, encode_message};
use workflow_sdk_rs_core::pure::run_spec_version;

/// The Graphile task of the World's messages with the default job prefix
/// and no deployment: world-postgres's `${jobPrefix}flows`.
pub const FLOWS_TASK: &str = "workflow_flows";

/// The Graphile task of the retention sweep with the default job prefix.
pub const RETENTION_SWEEP_TASK: &str = "workflow_retention_sweep";

/// The most attempts a job gets: the delivery after which the runtime
/// records `MAX_DELIVERIES_EXCEEDED` (49), and 24 more for its terminal
/// write, as world-postgres allows.
pub const MAX_JOB_ATTEMPTS: i16 = 73;

/// The most times a delivery holding its run's lease re-runs for the wakes
/// other deliveries left on it, as world-postgres's
/// `MAX_COALESCED_RERUNS`.
pub const MAX_COALESCED_RERUNS: u32 = 32;

/// The most completed idempotency keys a process remembers, as
/// world-postgres's `COMPLETED_IDEMPOTENCY_CACHE_LIMIT`.
pub const COMPLETED_IDEMPOTENCY_CACHE_LIMIT: usize = 10_000;

/// The Graphile priority of a handoff's job: ahead of the default 0.
const HANDOFF_PRIORITY: i16 = -1;

/// The start of a lock tick's job key and Graphile queue name.
pub(super) const LOCK_TICK_JOB_PREFIX: &str = "lock-tick:";

/// The spec version from which a run's orchestrator messages are
/// serialized: a `{ timeoutSeconds: 0 }` is a handoff.
const SPEC_VERSION_SINGLE_ORCHESTRATOR: u32 = 9;

/// The retention sweep's crontab line for `task`: every 5 minutes, one job
/// per tick across every worker on the database, with no catch-up and no
/// retries.
pub(super) fn retention_sweep_crontab(task: &str) -> String {
    format!("*/5 * * * * {task} ?fill=0s&max=1")
}

/// world-postgres's `MessageData`: a job's payload.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct MessageData {
    /// The message's attempt when the job was added.
    pub(super) attempt: u32,
    /// Attempts made by the jobs before this one, counted in its attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) attempt_offset: Option<u32>,
    /// Deliveries made by the jobs before this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) delivery_offset: Option<u32>,
    /// The message's ID.
    pub(super) message_id: String,
    /// When the message was first queued, in ISO 8601.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) created_at: Option<String>,
    /// The message's idempotency key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) idempotency_key: Option<String>,
    /// The job key the message was queued under in place of its key or ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) job_key: Option<String>,
    /// The message's headers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) headers: Option<serde_json::Map<String, Json>>,
    /// The queue's ID: its name after the prefix.
    pub(super) id: String,
    /// The queue's prefix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) prefix: Option<String>,
    /// The route the producer registered for the prefix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) route: Option<String>,
    /// The message: base64 of its JSON transport.
    pub(super) data: String,
}

impl MessageData {
    /// The message's transport bytes.
    fn body(&self) -> Result<Vec<u8>, String> {
        STANDARD
            .decode(self.data.as_bytes())
            .map_err(|error| format!("a message's data is not base64: {error}"))
    }

    /// The message, on the queue `queue_name`.
    fn message(&self, queue_name: &str) -> Result<QueuePayload, String> {
        let json: Json = serde_json::from_slice(&self.body()?)
            .map_err(|error| format!("a message's data is not JSON: {error}"))?;
        decode_message(queue_name, json)
    }

    /// The Graphile key of the jobs that continue this message's.
    fn follow_up_key(&self) -> String {
        self.job_key
            .clone()
            .or_else(|| self.idempotency_key.clone())
            .unwrap_or_else(|| self.message_id.clone())
    }
}

/// A new job.
pub(super) struct NewJob {
    /// Its Graphile task: the World's flows task unless set.
    pub(super) task: Option<String>,
    pub(super) data: MessageData,
    pub(super) delay_seconds: Option<f64>,
    /// When the job is due, in epoch milliseconds, in place of its delay.
    pub(super) run_at_ms: Option<i64>,
    pub(super) job_key: String,
    pub(super) mode: &'static str,
    pub(super) priority: Option<i16>,
    pub(super) max_attempts: i16,
    /// The Graphile queue the job runs in, one job at a time.
    pub(super) queue_name: Option<String>,
    /// Moves a waiting job of the same key to the job's due time when it is
    /// earlier.
    pub(super) earliest: bool,
}

impl NewJob {
    /// When the job is due, when not now.
    fn run_at(&self) -> Option<time::OffsetDateTime> {
        match self.run_at_ms {
            Some(ms) => {
                time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000).ok()
            }
            None => self
                .delay_seconds
                .filter(|delay| *delay > 0.0 && delay.is_finite())
                .map(|delay| {
                    time::OffsetDateTime::now_utc()
                        + time::Duration::milliseconds((delay * 1000.0).ceil() as i64)
                }),
        }
    }
}

/// The queue's side of the database: adding jobs, and where they go.
#[derive(Clone)]
pub(super) struct Jobs {
    pub(super) pool: PgPool,
    /// The schema of Graphile Worker's tables.
    pub(super) graphile_schema: String,
    /// The World's configuration: its tasks, deployment and routes.
    pub(super) config: Arc<Config>,
    /// The World's own flows task.
    pub(super) flows_task: String,
    /// The prefix of the World's own workflow queues, under its namespace.
    pub(super) own_prefix: String,
}

impl Jobs {
    /// Adds a job through Graphile Worker's `add_job`, and returns its ID.
    pub(super) async fn add(&self, job: NewJob) -> Result<i64, String> {
        let run_at = job.run_at();
        let task = job.task.clone().unwrap_or_else(|| self.flows_task.clone());
        let payload = serde_json::to_value(&job.data).map_err(|error| error.to_string())?;
        let graphile = super::schema::ident(&self.graphile_schema);
        let added: i64 = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT ({graphile}.add_job(identifier => $1, payload => $2::json, queue_name => $3, run_at => $4::timestamptz, max_attempts => $5::int, job_key => $6, priority => $7::int, job_key_mode => $8)).id"
        )))
        .bind(&task)
        .bind(&payload)
        .bind(job.queue_name.as_deref())
        .bind(run_at)
        .bind(i32::from(job.max_attempts))
        .bind(&job.job_key)
        .bind(job.priority.map(i32::from))
        .bind(job.mode)
        .fetch_one(&self.pool)
        .await
        .and_then(|row| row.try_get(0))
        .map_err(|error| format!("adding a Graphile Worker job: {error}"))?;
        if job.earliest {
            // `preserve_run_at` kept the waiting job's due time: take this
            // job's when it is earlier. The job is the waiting one only while
            // no worker has taken it.
            let run_at = run_at.unwrap_or_else(time::OffsetDateTime::now_utc);
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {graphile}._private_jobs SET run_at = $1 WHERE id = $2 AND locked_at IS NULL AND run_at > $1"
            )))
            .bind(run_at)
            .bind(added)
            .execute(&self.pool)
            .await
            .map_err(|error| format!("moving a lock tick's job: {error}"))?;
        }
        Ok(added)
    }

    /// Queues a message, as world-postgres's `queue`. `job_key` replaces
    /// the message's key as its job's. A message whose options name another
    /// deployment goes to that deployment's flows task.
    pub(super) async fn queue(
        &self,
        input: QueueInput,
        job_key: Option<String>,
    ) -> Result<QueueResult, WorldError> {
        let QueueInput {
            queue_name,
            message,
            opts,
        } = input;
        let prefix =
            workflow_sdk_rs_core::protocol::queue::queue_prefix(&queue_name).map(str::to_owned);
        let id = match &prefix {
            Some(prefix) => queue_name[prefix.len()..].to_owned(),
            None => queue_name.clone(),
        };
        let route = prefix
            .as_deref()
            .and_then(|prefix| self.config.routes.get(prefix).cloned());
        let task = self.config.deployment_task(&opts.deployment_id);
        let json = encode_message(&message, &queue_name);
        let data = STANDARD.encode(serde_json::to_vec(&json).unwrap_or_default());
        let message_id = format!("msg_{}", crate::client::ulid());
        let idempotency_key = Some(opts.idempotency_key).filter(|key| !key.is_empty());
        let tick = match &message {
            QueuePayload::LockTick(tick) => Some(format!("{LOCK_TICK_JOB_PREFIX}{}", tick.id)),
            _ => None,
        };
        // The grid point a tick's arm names.
        let run_at_ms = tick.as_ref().and_then(|key| {
            idempotency_key
                .as_deref()?
                .strip_prefix(key.as_str())?
                .strip_prefix(':')?
                .parse::<i64>()
                .ok()
        });
        let job_key = job_key.or_else(|| tick.clone());
        let mode = if tick.is_some() {
            "preserve_run_at"
        } else if idempotency_key.is_some()
            && (is_single_orchestrator(&message) || is_step(&message))
        {
            "unsafe_dedupe"
        } else {
            "preserve_run_at"
        };
        let key = job_key
            .clone()
            .or_else(|| idempotency_key.clone())
            .unwrap_or_else(|| message_id.clone());
        self.add(NewJob {
            task,
            data: MessageData {
                attempt: 1,
                message_id: message_id.clone(),
                created_at: Some(crate::wire::format_iso(now().0)),
                idempotency_key,
                job_key,
                id,
                prefix,
                route,
                data,
                ..MessageData::default()
            },
            delay_seconds: opts.delay_seconds,
            run_at_ms,
            job_key: key,
            mode,
            priority: None,
            max_attempts: MAX_JOB_ATTEMPTS,
            earliest: tick.is_some(),
            queue_name: tick,
        })
        .await
        .map_err(workflow_sdk_rs_core::rules::errors::internal)?;
        Ok(QueueResult { message_id })
    }
}

/// Whether a message is a step's.
fn is_step(message: &QueuePayload) -> bool {
    message
        .invoke()
        .is_some_and(|message| message.step_id.is_some())
}

/// The run of an orchestrator message.
fn orchestrator_run_id(message: &QueuePayload) -> Option<&str> {
    message
        .invoke()
        .filter(|message| message.step_id.is_none())
        .map(|message| message.run_id.0.as_str())
}

/// Whether a message is an orchestrator message of a run of spec 9 or
/// later, by the spec version it carries in any of its fields, as
/// world-postgres reads it: a run's start carries its run's in its input.
fn is_single_orchestrator(message: &QueuePayload) -> bool {
    message.invoke().is_some_and(|message| {
        message.step_id.is_none()
            && run_spec_version(message)
                .is_some_and(|spec| spec >= SPEC_VERSION_SINGLE_ORCHESTRATOR)
    })
}

/// The run of a job's orchestrator message on the queue prefix `own`, from
/// the job's payload.
pub(super) fn orchestrator_run_of_job(payload: Json, own: &str) -> Option<String> {
    let data: MessageData = serde_json::from_value(payload).ok()?;
    let prefix = data.prefix.clone().unwrap_or_else(|| own.to_owned());
    if prefix != own {
        return None;
    }
    let message = data.message(&format!("{prefix}{}", data.id)).ok()?;
    orchestrator_run_id(&message).map(str::to_owned)
}

/// Whether a later delivery of a message's run covers it, so that it can be
/// left on the run's lease as its wake: every message but a start carrying
/// the run's input and a hook's input.
fn is_covered_wake(message: &QueuePayload) -> bool {
    message
        .invoke()
        .is_none_or(|message| message.run_input.is_none() && message.hook_input.is_none())
}

/// How a delivery's message reaches the app.
#[derive(Clone)]
pub(super) enum Target {
    /// Executed in process with the World's executor.
    Executor(BoundExecutor),
    /// Posted to the app's flow route under the base URL, or to the route
    /// registered for its queue prefix.
    Http {
        client: reqwest::Client,
        base_url: String,
    },
}

/// The idempotency keys being delivered in the process, and those whose
/// delivery completed.
#[derive(Default)]
pub(super) struct Dedup {
    state: Mutex<DedupState>,
}

#[derive(Default)]
struct DedupState {
    /// Completed keys, with their place in `order`.
    completed: HashMap<String, u64>,
    /// Completed keys, oldest first.
    order: BTreeMap<u64, String>,
    next: u64,
    /// Keys being delivered: their outcome once settled, `true` when the
    /// delivery completed.
    inflight: HashMap<String, watch::Receiver<Option<bool>>>,
}

impl Dedup {
    fn lock(&self) -> std::sync::MutexGuard<'_, DedupState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Whether the key's delivery completed, as far as the cache remembers.
    #[cfg(test)]
    pub(super) fn completed(&self, key: &str) -> bool {
        self.lock().completed.contains_key(key)
    }

    /// Remembers that the key's delivery completed.
    pub(super) fn complete(&self, key: &str) {
        let mut state = self.lock();
        let at = state.next;
        state.next += 1;
        if let Some(old) = state.completed.insert(key.to_owned(), at) {
            state.order.remove(&old);
        }
        state.order.insert(at, key.to_owned());
        while state.completed.len() > COMPLETED_IDEMPOTENCY_CACHE_LIMIT {
            let Some((_, oldest)) = state.order.pop_first() else {
                break;
            };
            state.completed.remove(&oldest);
        }
    }
}

/// What a worker's jobs are delivered with.
#[derive(Clone)]
pub(super) struct Delivery {
    pub(super) target: Target,
    pub(super) jobs: Jobs,
    /// The storage the retention sweep sweeps, when the World keeps runs for
    /// a limited time.
    pub(super) sweep: Option<super::world::Storage>,
    /// The retention sweep's task.
    pub(super) sweep_task: String,
    pub(super) leases: RunLeases,
    pub(super) dedup: Arc<Dedup>,
}

impl fmt::Debug for Delivery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Delivery")
    }
}

/// How a delivery settled.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Settled {
    /// The message is done.
    Completed,
    /// The message continues in another job.
    Rescheduled,
}

/// A job's counts, as the delivery reports them.
#[derive(Clone, Copy)]
struct Counts {
    attempt: u32,
    delivery_count: u32,
    /// The attempts the job has left, its own included.
    remaining: i16,
}

impl Delivery {
    /// Runs a claimed job.
    pub(super) async fn run(&self, claimed: Claimed) -> Result<(), String> {
        if claimed.job.task_identifier() == &self.sweep_task {
            return match &self.sweep {
                Some(storage) => storage.sweep(now(), Some(&self.jobs)).await,
                None => Ok(()),
            };
        }
        let data: MessageData = serde_json::from_value(claimed.job.payload().clone())
            .map_err(|error| format!("a job's payload is not a message: {error}"))?;
        let attempts = u32::try_from(*claimed.job.attempts()).unwrap_or(1).max(1);
        let counts = Counts {
            attempt: attempts + data.attempt_offset.unwrap_or(0),
            delivery_count: attempts + data.delivery_offset.or(data.attempt_offset).unwrap_or(0),
            remaining: (*claimed.job.max_attempts() - *claimed.job.attempts() + 1).max(1),
        };
        // A job without a stored prefix predates it and is the worker's own.
        let prefix = data
            .prefix
            .clone()
            .unwrap_or_else(|| self.jobs.own_prefix.clone());
        let queue_name = format!("{prefix}{}", data.id);
        let message = data.message(&queue_name)?;
        let own = prefix == self.jobs.own_prefix;
        if own && self.stamp(&claimed, &data, &message, counts).await? {
            return Ok(());
        }
        let Some(key) = data.idempotency_key.clone() else {
            return self
                .execute_task(&claimed, &data, &message, &queue_name, own, counts)
                .await
                .map(|_| ());
        };
        // A job whose key is being delivered in this process waits for that
        // delivery, and is acknowledged without its own only if that
        // delivery completed.
        let sender = loop {
            let waiting = {
                let mut state = self.dedup.lock();
                if state.completed.contains_key(&key) {
                    return Ok(());
                }
                match state.inflight.get(&key) {
                    Some(receiver) => receiver.clone(),
                    None => {
                        let (sender, receiver) = watch::channel(None);
                        state.inflight.insert(key.clone(), receiver);
                        break sender;
                    }
                }
            };
            let mut waiting = waiting;
            let outcome = waiting
                .wait_for(Option::is_some)
                .await
                .ok()
                .and_then(|v| *v);
            if outcome == Some(true) {
                return Ok(());
            }
            // Wait for its entry to go before taking the key.
            tokio::task::yield_now().await;
        };
        let result = self
            .execute_task(&claimed, &data, &message, &queue_name, own, counts)
            .await;
        let completed = matches!(result, Ok(Settled::Completed));
        if completed {
            self.dedup.complete(&key);
        }
        self.dedup.lock().inflight.remove(&key);
        let _ = sender.send(Some(completed));
        result.map(|_| ())
    }

    /// Stamps an orchestrator message without a spec version, of a run of
    /// spec 9 or later, with the run's version, and re-adds it, so it takes
    /// the run's lease. `true` when it did.
    async fn stamp(
        &self,
        claimed: &Claimed,
        data: &MessageData,
        message: &QueuePayload,
        counts: Counts,
    ) -> Result<bool, String> {
        let Some(invoke) = message.invoke() else {
            return Ok(false);
        };
        if invoke.step_id.is_some() || run_spec_version(invoke).is_some() {
            return Ok(false);
        }
        let schema = self.leases_schema();
        let spec: Option<i32> = sqlx::query(sqlx::AssertSqlSafe(super::schema::qualify(
            "SELECT spec_version FROM workflow.workflow_runs WHERE id = $1",
            &schema,
        )))
        .bind(&invoke.run_id.0)
        .fetch_optional(&self.jobs.pool)
        .await
        .map_err(|error| format!("reading a run's spec version: {error}"))?
        .and_then(|row| row.try_get::<Option<i32>, _>(0).ok().flatten());
        let Some(spec) = spec.filter(|spec| *spec >= SPEC_VERSION_SINGLE_ORCHESTRATOR as i32)
        else {
            return Ok(false);
        };
        let mut stamped = invoke.clone();
        stamped.run_spec_version = spec as u32;
        let queue_name = format!(
            "{}{}",
            data.prefix.as_deref().unwrap_or(&self.jobs.own_prefix),
            data.id
        );
        let body = encode_message(&QueuePayload::Invoke(Box::new(stamped)), &queue_name);
        self.jobs
            .add(NewJob {
                task: None,
                data: MessageData {
                    attempt: counts.attempt,
                    attempt_offset: Some(counts.attempt - 1),
                    delivery_offset: Some(counts.delivery_count - 1),
                    data: STANDARD.encode(serde_json::to_vec(&body).unwrap_or_default()),
                    ..data.clone()
                },
                delay_seconds: None,
                run_at_ms: None,
                job_key: format!("{}:stamped:{}", self.jobs.flows_task, data.message_id),
                mode: "preserve_run_at",
                priority: None,
                max_attempts: MAX_JOB_ATTEMPTS,
                queue_name: None,
                earliest: false,
            })
            .await?;
        let _ = claimed;
        Ok(true)
    }

    /// The World's schema.
    fn leases_schema(&self) -> String {
        self.jobs.config.schema.clone()
    }

    /// Delivers a message under its run's lease when it takes one.
    async fn execute_task(
        &self,
        claimed: &Claimed,
        data: &MessageData,
        message: &QueuePayload,
        queue_name: &str,
        own: bool,
        counts: Counts,
    ) -> Result<Settled, String> {
        let job_id = *claimed.job.id();
        let worker_id = claimed.worker_id.as_str();
        let lease_run = own
            .then(|| orchestrator_run_id(message))
            .flatten()
            .filter(|_| is_single_orchestrator(message))
            .map(str::to_owned);
        let mut leased = false;
        if let Some(run_id) = &lease_run {
            let left = LeftJob {
                task: claimed.job.task_identifier().clone(),
                payload: serde_json::to_value(MessageData {
                    attempt: counts.attempt,
                    attempt_offset: Some(counts.attempt - 1),
                    delivery_offset: Some(counts.delivery_count - 1),
                    ..data.clone()
                })
                .unwrap_or_default(),
                job_key: Some(data.follow_up_key()),
                max_attempts: Some(counts.remaining),
            };
            let kind = if is_covered_wake(message) {
                LeftKind::Wake
            } else {
                LeftKind::Deferred
            };
            let claim = self
                .leases
                .claim(run_id, job_id, &left, kind, false)
                .await
                .map_err(|error| format!("claiming run {run_id}'s delivery lease: {error}"))?;
            match claim {
                Claim::Left => return Ok(Settled::Rescheduled),
                Claim::Busy => {
                    let age_ms = data
                        .created_at
                        .as_deref()
                        .and_then(crate::wire::parse_iso)
                        .map(|at| now().0 - at);
                    let delay =
                        age_ms.map_or(5.0, |age| ((age as f64 / 2000.0).round()).clamp(1.0, 60.0));
                    self.jobs
                        .add(NewJob {
                            task: Some(claimed.job.task_identifier().clone()),
                            data: MessageData {
                                attempt: counts.attempt,
                                attempt_offset: Some(counts.attempt - 1),
                                delivery_offset: Some(counts.delivery_count - 1),
                                ..data.clone()
                            },
                            delay_seconds: Some(delay),
                            run_at_ms: None,
                            job_key: data.follow_up_key(),
                            mode: "preserve_run_at",
                            priority: None,
                            max_attempts: counts.remaining,
                            queue_name: None,
                            earliest: false,
                        })
                        .await?;
                    return Ok(Settled::Rescheduled);
                }
                Claim::Owner => leased = true,
                Claim::Unserialized => {}
            }
        }
        let mut handed_off = false;
        let result = self
            .deliver_leased(
                claimed,
                data,
                message,
                queue_name,
                counts,
                lease_run.as_deref().filter(|_| leased),
                &mut handed_off,
            )
            .await;
        if leased
            && !handed_off
            && let Some(run_id) = &lease_run
            && let Err(error) = self.leases.release(run_id, job_id, worker_id).await
        {
            tracing::warn!(
                run_id,
                job_id,
                %error,
                "[world-postgres] failed to release a run's delivery lease"
            );
            return Err(format!("releasing run {run_id}'s delivery lease: {error}"));
        }
        result
    }

    /// Delivers a message, re-running for the wakes left on its run's lease
    /// while it holds it, and adds the job that continues it when the
    /// delivery asks for one.
    #[allow(clippy::too_many_arguments)]
    async fn deliver_leased(
        &self,
        claimed: &Claimed,
        data: &MessageData,
        message: &QueuePayload,
        queue_name: &str,
        counts: Counts,
        lease_run: Option<&str>,
        handed_off: &mut bool,
    ) -> Result<Settled, String> {
        let job_id = *claimed.job.id();
        let worker_id = claimed.worker_id.as_str();
        let started_at = crate::runtime::now();
        let mut rerun = 0u32;
        let result = loop {
            let meta = QueueMeta {
                queue_name: queue_name.to_owned(),
                message_id: data.message_id.clone(),
                attempt: counts.attempt,
                // A coalesced re-run reports the next delivery count and the
                // same attempt, so the runtime reads the log as on a
                // redelivery.
                delivery_count: counts.delivery_count + rerun,
                created_at: data
                    .created_at
                    .as_deref()
                    .and_then(crate::wire::parse_iso)
                    .map(Timestamp),
                deployment_id: String::new(),
                request_id: None,
                invocation_started_at: Some(started_at),
            };
            let result = self.execute(data, message, meta).await;
            let Some(run_id) = lease_run else {
                break result;
            };
            if !matches!(
                result,
                Ok(QueueHandlerResult {
                    timeout_seconds: None
                })
            ) || rerun >= MAX_COALESCED_RERUNS
            {
                break result;
            }
            match self.leases.take_wake(run_id, job_id, worker_id).await {
                Ok(Some(_)) => rerun += 1,
                Ok(None) => break result,
                Err(error) => {
                    return Err(format!(
                        "checking run {run_id}'s delivery lease for a wake: {error}"
                    ));
                }
            }
        };
        match result {
            Ok(QueueHandlerResult {
                timeout_seconds: None,
            }) => {
                if let Some(run_id) = orchestrator_run_id(message)
                    && data
                        .prefix
                        .as_deref()
                        .is_none_or(|p| p == self.jobs.own_prefix)
                {
                    // The run consumed the wakes it had: startup recovery may
                    // treat it as parked again. Best effort.
                    let cleared = sqlx::query(sqlx::AssertSqlSafe(super::schema::qualify(
                        "UPDATE workflow.workflow_runs SET wake_pending = false WHERE id = $1 AND wake_pending IS TRUE",
                        &self.leases_schema(),
                    )))
                    .bind(run_id)
                    .execute(&self.jobs.pool)
                    .await;
                    if let Err(error) = cleared {
                        tracing::warn!(
                            run_id,
                            "[world-postgres] Could not clear wake_pending for run {run_id}: {error}"
                        );
                    }
                }
                Ok(Settled::Completed)
            }
            Ok(QueueHandlerResult {
                timeout_seconds: Some(seconds),
            }) => {
                let seconds = seconds.max(0.0);
                let single = is_single_orchestrator(message);
                let handoff = seconds == 0.0 && single;
                let counted = !handoff && single && orchestrator_run_id(message).is_some();
                let attempt = counts.attempt;
                let job_key = data.follow_up_key();
                let queue = matches!(message, QueuePayload::LockTick(_)).then(|| job_key.clone());
                let next = MessageData {
                    attempt: if handoff { attempt } else { attempt + 1 },
                    attempt_offset: if handoff {
                        Some(attempt - 1)
                    } else if counted {
                        Some(attempt)
                    } else {
                        data.attempt_offset
                    },
                    delivery_offset: Some(counts.delivery_count + rerun),
                    ..data.clone()
                };
                if handoff && let Some(run_id) = lease_run {
                    let continuation = Continuation {
                        task: claimed.job.task_identifier().clone(),
                        payload: serde_json::to_value(&next).unwrap_or_default(),
                        job_key: Some(job_key),
                        job_key_mode: "preserve_run_at",
                        max_attempts: MAX_JOB_ATTEMPTS,
                        priority: Some(HANDOFF_PRIORITY),
                        run_at: None,
                    };
                    *handed_off = self
                        .leases
                        .handoff(run_id, job_id, worker_id, &continuation)
                        .await
                        .map_err(|error| format!("handing run {run_id}'s lease off: {error}"))?;
                    return Ok(Settled::Rescheduled);
                }
                self.jobs
                    .add(NewJob {
                        task: Some(claimed.job.task_identifier().clone()),
                        data: next,
                        delay_seconds: Some(seconds),
                        run_at_ms: None,
                        job_key,
                        mode: "preserve_run_at",
                        priority: handoff.then_some(HANDOFF_PRIORITY),
                        max_attempts: MAX_JOB_ATTEMPTS,
                        queue_name: queue,
                        earliest: false,
                    })
                    .await?;
                Ok(Settled::Rescheduled)
            }
            Err(error) => Err(format!("[world-postgres] Queue execution failed: {error}")),
        }
    }

    /// One delivery of a message: to the World's executor, or over HTTP.
    async fn execute(
        &self,
        data: &MessageData,
        message: &QueuePayload,
        meta: QueueMeta,
    ) -> Result<QueueHandlerResult, String> {
        match &self.target {
            Target::Executor(executor) => executor
                .execute(message.clone(), meta)
                .await
                .map_err(|error| error.to_string()),
            Target::Http { client, base_url } => {
                let prefix = data.prefix.as_deref().unwrap_or(&self.jobs.own_prefix);
                let route = self.jobs.config.routes.get(prefix).or(data.route.as_ref());
                post(client, base_url, route.map(String::as_str), data, &meta).await
            }
        }
    }
}

/// The URL a delivery is posted to: the route under the base URL, or the
/// flow route.
pub(super) fn delivery_url(base_url: &str, route: Option<&str>) -> String {
    let base = base_url.trim_end_matches('/');
    match route {
        Some(route) => format!("{base}{route}"),
        None => format!("{base}/.well-known/workflow/v1/flow"),
    }
}

/// Posts a message to the app, as world-postgres does without an
/// in-process handler, and reads its answer.
async fn post(
    client: &reqwest::Client,
    base_url: &str,
    route: Option<&str>,
    data: &MessageData,
    meta: &QueueMeta,
) -> Result<QueueHandlerResult, String> {
    let mut request = client.post(delivery_url(base_url, route));
    if let Some(headers) = &data.headers {
        for (name, value) in headers {
            if let Some(value) = value.as_str() {
                request = request.header(name.as_str(), value);
            }
        }
    }
    request = request
        .header("content-type", "application/json")
        .header("x-vqs-queue-name", &meta.queue_name)
        .header("x-vqs-message-id", &meta.message_id)
        .header("x-vqs-message-attempt", meta.attempt.to_string())
        .header(
            "x-vqs-message-delivery-count",
            meta.delivery_count.to_string(),
        );
    if let Some(created_at) = &data.created_at {
        request = request.header("x-vqs-message-created-at", created_at);
    }
    let response = request
        .body(data.body()?)
        .send()
        .await
        .map_err(|error| format!("the workflow endpoint did not answer: {error}"))?;
    let status = response.status();
    let text = response.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(format!("({}): {text}", status.as_u16()));
    }
    let seconds = serde_json::from_str::<Json>(&text)
        .ok()
        .and_then(|json| json.get("timeoutSeconds")?.as_f64())
        .filter(|seconds| seconds.is_finite() && *seconds >= 0.0);
    Ok(QueueHandlerResult {
        timeout_seconds: seconds.map(|seconds| seconds.min(MAX_REDELIVERY_SECONDS as f64)),
    })
}

#[cfg(test)]
mod tests {
    use workflow_sdk_rs_core::protocol::ids::{RunId, StepId};
    use workflow_sdk_rs_core::protocol::queue::{RunInput, WorkflowInvokePayload};

    use super::*;

    fn invoke(change: impl FnOnce(&mut WorkflowInvokePayload)) -> QueuePayload {
        let mut message = WorkflowInvokePayload {
            run_id: RunId("wrun_1".to_owned()),
            ..WorkflowInvokePayload::default()
        };
        change(&mut message);
        QueuePayload::Invoke(Box::new(message))
    }

    /// A run's start takes its run's lease by the spec version its input
    /// carries, before its run exists to be read.
    #[test]
    fn a_start_of_a_spec_9_run_is_serialized() {
        let start = |spec| {
            invoke(|message| {
                message.run_input = Some(RunInput {
                    spec_version: spec,
                    ..RunInput::default()
                });
            })
        };
        assert!(is_single_orchestrator(&start(11)));
        assert!(!is_single_orchestrator(&start(8)));
        assert!(is_single_orchestrator(&invoke(|message| message
            .run_spec_version =
            9)));
        assert!(!is_single_orchestrator(&invoke(|_| {})));
        assert!(!is_single_orchestrator(&invoke(|message| {
            message.run_spec_version = 11;
            message.step_id = Some(StepId("step_1".to_owned()));
        })));
    }
}
