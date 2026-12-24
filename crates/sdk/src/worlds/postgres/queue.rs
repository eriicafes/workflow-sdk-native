//! The queue: Graphile Worker jobs in world-postgres's shape.
//!
//! Every message is a job of the task [`FLOWS_TASK`], whose payload is
//! world-postgres's `MessageData`: the queue's ID and prefix, the message's
//! ID, creation time, attempt and idempotency key, and the message itself
//! as base64 of its JSON transport. Its Graphile job key is the message's
//! idempotency key, or its ID. A step's message, and a keyed orchestrator
//! message of a run of spec 9 or later, dedupes on its key while any job
//! holds it (`unsafe_dedupe`); any other keyed message replaces a job not
//! yet taken and keeps its due time (`preserve_run_at`). A delayed message
//! is due `delaySeconds` after it is queued.
//!
//! A delivery that asks to be redelivered (`{ timeoutSeconds }`) adds a new
//! job for the same message, due after the timeout, before its own job
//! completes: a handoff (`0` on a spec 9 orchestrator message) keeps its
//! attempt and goes ahead of other work, any other one counts as the next
//! attempt. A delivery that fails fails its job, which Graphile Worker
//! retries with its backoff, up to [`MAX_JOB_ATTEMPTS`].
//!
//! A lock tick's message is a job keyed `lock-tick:<id>` in place of its
//! idempotency key, `lock-tick:<id>:<gridMs>`, and in the Graphile queue of
//! the same name, due at the grid point the key names. Every arm of a tick while its job waits is
//! that one job, due at the earliest time any of them asked for, so a tick
//! has at most one job waiting; an arm from the tick's own delivery, whose
//! job is taken, adds the next. The queue runs one of its jobs at a time,
//! so two workers never run one tick at once.
//!
//! A run's orchestrator messages, but for intermediate hops of a wait's
//! timer, are jobs in the Graphile queue named by the run's ID, so the
//! run's orchestrator deliveries go one at a time across every worker: the
//! queue half of the single-writer guarantee (see
//! [`crate::worlds::serial`]). Unlike world-postgres's run delivery leases,
//! a wake due while the run's delivery runs is delivered after it rather
//! than coalesced into it.

use std::fmt;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use graphile_worker::{
    IntoTaskHandlerResult, JobKeyMode, JobSpec, TaskHandler, WorkerContext, WorkerUtils,
};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use sqlx::PgPool;
use workflow_native_core::protocol::queue::{
    QueueHandlerResult, QueueInput, QueueMeta, QueuePayload, QueueResult,
};
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_core::protocol::world::WorldError;

use crate::runtime::{BoundExecutor, now};
use crate::wire::delivery::{decode_message, encode_message};
use crate::worlds::serial::gate_key;

/// The Graphile task every message is a job of: world-postgres's
/// `${jobPrefix}flows` with its default job prefix.
pub const FLOWS_TASK: &str = "workflow_flows";

/// The Graphile task of the retention sweep, scheduled by Graphile
/// Worker's cron.
pub const RETENTION_SWEEP_TASK: &str = "workflow_retention_sweep";

/// The retention sweep's crontab: every 5 minutes, one job per tick across
/// every worker on the database, with no catch-up and no retries.
pub(super) const RETENTION_SWEEP_CRONTAB: &str =
    "*/5 * * * * workflow_retention_sweep ?fill=0s&max=1";

/// The most attempts a job gets: the delivery after which the runtime
/// records `MAX_DELIVERIES_EXCEEDED` (49), and 24 more for its terminal
/// write, as world-postgres allows.
pub const MAX_JOB_ATTEMPTS: i16 = 73;

/// The Graphile priority of a handoff's job: ahead of the default 0.
const HANDOFF_PRIORITY: i16 = -1;

/// The start of a lock tick's job key and Graphile queue name.
pub(super) const LOCK_TICK_JOB_PREFIX: &str = "lock-tick:";

/// The spec version from which a run's orchestrator messages are
/// serialized: a `{ timeoutSeconds: 0 }` is a handoff.
const SPEC_VERSION_SINGLE_ORCHESTRATOR: u32 = 9;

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
    /// The queue's name.
    fn queue_name(&self) -> String {
        format!(
            "{}{}",
            self.prefix
                .as_deref()
                .unwrap_or(workflow_native_core::protocol::queue::WORKFLOW_QUEUE_PREFIX),
            self.id
        )
    }

    /// The message.
    fn message(&self) -> Result<QueuePayload, String> {
        let bytes = STANDARD
            .decode(self.data.as_bytes())
            .map_err(|error| format!("a message's data is not base64: {error}"))?;
        let json: Json = serde_json::from_slice(&bytes)
            .map_err(|error| format!("a message's data is not JSON: {error}"))?;
        decode_message(&self.queue_name(), json)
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
    pub(super) data: MessageData,
    pub(super) delay_seconds: Option<f64>,
    /// When the job is due, in epoch milliseconds, in place of its delay.
    pub(super) run_at_ms: Option<i64>,
    pub(super) job_key: String,
    pub(super) mode: JobKeyMode,
    pub(super) priority: Option<i16>,
    pub(super) max_attempts: i16,
    /// The Graphile queue the job runs in, one job at a time.
    pub(super) queue_name: Option<String>,
    /// Moves a waiting job of the same key to the job's due time when it is
    /// earlier.
    pub(super) earliest: bool,
}

/// The queue's side of the database: adding jobs.
#[derive(Clone)]
pub(super) struct Jobs {
    pub(super) utils: Arc<WorkerUtils>,
    pub(super) pool: PgPool,
    /// The schema of Graphile Worker's tables.
    pub(super) graphile_schema: String,
}

impl Jobs {
    /// Adds a job.
    pub(super) async fn add(&self, job: NewJob) -> Result<(), String> {
        let run_at = match job.run_at_ms {
            Some(ms) => {
                time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000).ok()
            }
            None => job
                .delay_seconds
                .filter(|delay| *delay > 0.0 && delay.is_finite())
                .map(|delay| {
                    time::OffsetDateTime::now_utc()
                        + time::Duration::milliseconds((delay * 1000.0).ceil() as i64)
                }),
        };
        let spec = JobSpec {
            queue_name: job.queue_name,
            run_at,
            max_attempts: Some(job.max_attempts),
            job_key: Some(job.job_key.clone()),
            job_key_mode: Some(job.mode),
            priority: job.priority,
            flags: None,
        };
        let payload = serde_json::to_value(&job.data).map_err(|error| error.to_string())?;
        let added = self
            .utils
            .add_raw_job(FLOWS_TASK, payload, spec)
            .await
            .map_err(|error| format!("adding a Graphile Worker job: {error}"))?;
        if job.earliest {
            // `preserve_run_at` kept the waiting job's due time: take this
            // job's when it is earlier. The job is the waiting one only while
            // no worker has taken it.
            let run_at = run_at.unwrap_or_else(time::OffsetDateTime::now_utc);
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {}._private_jobs SET run_at = $1 WHERE id = $2 AND locked_at IS NULL AND run_at > $1",
                super::schema::ident(&self.graphile_schema)
            )))
            .bind(run_at)
            .bind(*added.id())
            .execute(&self.pool)
            .await
            .map_err(|error| format!("moving a lock tick's job: {error}"))?;
        }
        Ok(())
    }

    /// Queues a message, as world-postgres's `queue`. `job_key` replaces
    /// the message's key as its job's.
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
            workflow_native_core::protocol::queue::queue_prefix(&queue_name).map(str::to_owned);
        let id = match &prefix {
            Some(prefix) => queue_name[prefix.len()..].to_owned(),
            None => queue_name.clone(),
        };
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
            JobKeyMode::PreserveRunAt
        } else if idempotency_key.is_some()
            && (is_single_orchestrator(&message) || is_step(&message))
        {
            JobKeyMode::UnsafeDedupe
        } else {
            JobKeyMode::PreserveRunAt
        };
        let key = job_key
            .clone()
            .or_else(|| idempotency_key.clone())
            .unwrap_or_else(|| message_id.clone());
        self.add(NewJob {
            data: MessageData {
                attempt: 1,
                message_id: message_id.clone(),
                created_at: Some(crate::wire::format_iso(now().0)),
                idempotency_key,
                job_key,
                id,
                prefix,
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
            // A run's orchestrator jobs run in its Graphile queue, one at a
            // time, as a tick's do in its own.
            queue_name: gate_key(&message),
        })
        .await
        .map_err(workflow_native_core::rules::errors::internal)?;
        Ok(QueueResult { message_id })
    }
}

/// Whether a message is a step's.
fn is_step(message: &QueuePayload) -> bool {
    message
        .invoke()
        .is_some_and(|message| message.step_id.is_some())
}

/// Whether a message is an orchestrator message of a run of spec 9 or
/// later.
fn is_single_orchestrator(message: &QueuePayload) -> bool {
    message.invoke().is_some_and(|message| {
        message.step_id.is_none() && message.run_spec_version >= SPEC_VERSION_SINGLE_ORCHESTRATOR
    })
}

/// What a worker's jobs are delivered with: the World's executor, bound to
/// its runtime, and its jobs.
#[derive(Clone)]
pub(super) struct Delivery {
    pub(super) executor: BoundExecutor,
    pub(super) jobs: Jobs,
    /// The storage the retention sweep sweeps, when the World keeps runs for
    /// a limited time.
    pub(super) sweep: Option<super::Storage>,
}

impl fmt::Debug for Delivery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Delivery")
    }
}

/// A job of [`FLOWS_TASK`]: a message, delivered to the World's executor.
#[derive(Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct FlowsJob(Json);

impl TaskHandler for FlowsJob {
    const IDENTIFIER: &'static str = FLOWS_TASK;

    async fn run(self, ctx: WorkerContext) -> impl IntoTaskHandlerResult {
        let Some(delivery) = ctx.get_ext::<Delivery>().cloned() else {
            return Err("the worker has no executor".to_owned());
        };
        let data: MessageData = serde_json::from_value(self.0)
            .map_err(|error| format!("a job's payload is not a message: {error}"))?;
        let attempts = u32::try_from(*ctx.job().attempts()).unwrap_or(1).max(1);
        deliver(&delivery, data, attempts).await
    }
}

/// Delivers a job's message, and adds the job that redelivers it when the
/// delivery asks for one.
async fn deliver(delivery: &Delivery, data: MessageData, attempts: u32) -> Result<(), String> {
    let attempt = attempts + data.attempt_offset.unwrap_or(0);
    let delivery_count = attempts + data.delivery_offset.or(data.attempt_offset).unwrap_or(0);
    let message = data.message()?;
    let meta = QueueMeta {
        queue_name: data.queue_name(),
        message_id: data.message_id.clone(),
        attempt,
        delivery_count,
        created_at: data
            .created_at
            .as_deref()
            .and_then(crate::wire::parse_iso)
            .map(Timestamp),
        deployment_id: String::new(),
    };
    let result = delivery.executor.execute(message.clone(), meta).await;
    match result {
        Ok(QueueHandlerResult {
            timeout_seconds: None,
        }) => Ok(()),
        Ok(QueueHandlerResult {
            timeout_seconds: Some(seconds),
        }) => {
            let seconds = seconds.max(0.0);
            let handoff = seconds == 0.0 && is_single_orchestrator(&message);
            let counted = !handoff && is_single_orchestrator(&message);
            let job_key = data.follow_up_key();
            let queue_name = gate_key(&message);
            delivery
                .jobs
                .add(NewJob {
                    data: MessageData {
                        attempt: if handoff { attempt } else { attempt + 1 },
                        attempt_offset: if handoff {
                            Some(attempt - 1)
                        } else if counted {
                            Some(attempt)
                        } else {
                            data.attempt_offset
                        },
                        delivery_offset: Some(delivery_count),
                        ..data
                    },
                    delay_seconds: Some(seconds),
                    run_at_ms: None,
                    job_key,
                    mode: JobKeyMode::PreserveRunAt,
                    priority: handoff.then_some(HANDOFF_PRIORITY),
                    max_attempts: MAX_JOB_ATTEMPTS,
                    queue_name,
                    earliest: false,
                })
                .await
        }
        Err(error) => Err(format!("[postgres world] Queue execution failed: {error}")),
    }
}

/// The retention sweep's job.
#[derive(Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct RetentionSweepJob(Json);

impl TaskHandler for RetentionSweepJob {
    const IDENTIFIER: &'static str = RETENTION_SWEEP_TASK;

    async fn run(self, ctx: WorkerContext) -> impl IntoTaskHandlerResult {
        let Some(delivery) = ctx.get_ext::<Delivery>().cloned() else {
            return Ok(());
        };
        match &delivery.sweep {
            Some(storage) => storage.sweep(now(), Some(&delivery.jobs)).await,
            None => Ok(()),
        }
    }
}
