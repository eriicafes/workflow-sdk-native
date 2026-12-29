//! What a restarted World queues again: a message for each active run, and
//! the retries of the steps a stopped process left running.

use super::db::{Error, Storage};
use super::{codec, records};
use rusqlite::Connection;
use workflow_sdk_rs_core::rules;
use workflow_sdk_rs_protocol::SPEC_VERSION_LEGACY;
use workflow_sdk_rs_protocol::entities::Run;
use workflow_sdk_rs_protocol::event::{CreateEventRequest, EventKind, StepResultData};
use workflow_sdk_rs_protocol::payload::Payload;
use workflow_sdk_rs_protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_sdk_rs_protocol::status::{Status, WaitStatus};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{EventsCreateInput, WorldErrorCode};

/// The error a step released after a restart records, devalue-encoded.
const ORPHANED_STEP_ERROR: &[u8] = br#"devl[["Error",1],{"name":2,"message":3},"Error","The process running this step exited before it finished."]"#;

/// The queue's longest timer: a backstop wake of a wait due later is not
/// sent.
const MAX_TIMER_MS: i64 = 2_147_483_647;

impl Storage {
    /// Prepares the runs a restart left behind, as world-local's `start`
    /// does, and returns the messages to queue. Each run of this World's own
    /// tag that has not ended has the steps an earlier process ran inline
    /// released, then gets a recovery message and, as a backstop, a wake for
    /// each open wait due within the queue's longest timer. It assumes no
    /// other process runs workflows on this data directory and tag.
    pub fn recovery(&mut self, now: Timestamp) -> Result<Vec<QueueInput>, Error> {
        let mut messages = Vec::new();
        for run in self.active_runs()? {
            self.release_orphaned_steps(now, &run)?;
            // The run's messages travel on the queue namespace its start
            // recorded, else this process's.
            let prefix = crate::runs::run_queue_prefix(&run, None);
            let wake = |message: WorkflowInvokePayload, opts: QueueOptions| QueueInput {
                queue_name: workflow_queue_name(&prefix, &run.workflow_name),
                message: QueuePayload::Invoke(Box::new(message)),
                opts: QueueOptions {
                    deployment_id: run.deployment_id.clone(),
                    spec_version: Some(run.spec_version).filter(|v| *v > 0),
                    ..opts
                },
            };
            let message = WorkflowInvokePayload {
                run_id: run.run_id.clone(),
                run_spec_version: run.spec_version,
                ..WorkflowInvokePayload::default()
            };
            let waits = self.store().waits(&run.run_id.0)?;
            messages.push(wake(
                WorkflowInvokePayload {
                    recovery: true,
                    ..message.clone()
                },
                QueueOptions::default(),
            ));
            for wait in waits {
                if wait.status != WaitStatus::Waiting {
                    continue;
                }
                let resume_at = wait.resume_at.map_or(now.0, |at| at.0);
                let Some(delay_s) = backstop_wake_delay_seconds(resume_at, now.0) else {
                    continue;
                };
                messages.push(wake(
                    message.clone(),
                    QueueOptions {
                        idempotency_key: format!(
                            "recovery-wait:{}:{}:{resume_at}",
                            run.run_id, wait.wait_id
                        ),
                        delay_seconds: Some(delay_s as f64),
                        ..QueueOptions::default()
                    },
                ));
            }
        }
        Ok(messages)
    }

    /// Every run of this World's own tag that has not ended, oldest first.
    fn active_runs(&self) -> Result<Vec<Run>, Error> {
        let mut select = self.db.prepare(
            "SELECT doc, seq, seq_in_band FROM runs
             WHERE (tag = ?1 OR (tag IS NULL AND ?1 IS NULL)) AND status IN ('pending', 'running')
             ORDER BY created_at, run_id",
        )?;
        let rows: Vec<(String, i64, i64)> = select
            .query_map([&self.config.tag], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        rows.into_iter()
            .map(|row| Ok(records::run_row(row)?.run))
            .collect()
    }

    /// `releaseOrphanedSteps`: each orphaned step of `run` gets a
    /// `step_retrying`, so the run's next delivery dispatches it at once
    /// instead of waiting out its inline-ownership lease. A
    /// single-orchestrator run's starts carry no owner: its recovered
    /// orchestrator starts the step again on its own.
    fn release_orphaned_steps(&mut self, now: Timestamp, run: &Run) -> Result<(), Error> {
        let run_id = run.run_id.0.as_str();
        let mut orphaned = Vec::new();
        for step in self.store().steps(run_id)? {
            if step.status != Status::Running {
                continue;
            }
            let ownership = step_ownership(&self.db, run_id, &step.step_id.0)?;
            if ownership.is_orphaned(self.booted_at) {
                orphaned.push((step.step_id.0, ownership.step_name));
            }
        }
        // The run's own version, so a reader of an older run never meets an
        // event stamped above what it supports.
        let spec_version = run
            .spec_version
            .clamp(SPEC_VERSION_LEGACY, rules::SPEC_VERSION_MAX_SUPPORTED);
        for (step_id, step_name) in orphaned {
            let input = EventsCreateInput {
                run_id: run.run_id.clone(),
                event: CreateEventRequest {
                    kind: EventKind::StepRetrying(StepResultData {
                        step_name,
                        error: Some(Payload::from(ORPHANED_STEP_ERROR)),
                        ..StepResultData::default()
                    }),
                    correlation_id: step_id,
                    occurred_at: None,
                    consumed_through: None,
                    spec_version,
                },
                options: Default::default(),
            };
            // A step another process moved on meanwhile is left as it is.
            if let Err(error) = self.create(now, input)
                && error.code != WorldErrorCode::Conflict
            {
                return Err(Error(error.message));
            }
        }
        Ok(())
    }
}

/// What a step's events say about who runs it.
#[derive(Default)]
struct StepOwnership {
    /// The `ownerMessageId` of the latest `step_started`.
    owner: Option<String>,
    /// When the latest `step_started` was written.
    started_at: Option<Timestamp>,
    step_name: String,
    retried: bool,
    finished: bool,
}

impl StepOwnership {
    /// `isOrphaned`: started inline by a process that is gone, and neither
    /// retried nor finished since.
    fn is_orphaned(&self, booted_at: Timestamp) -> bool {
        self.owner.is_some()
            && !self.retried
            && !self.finished
            && self.started_at.is_some_and(|at| at < booted_at)
    }
}

/// Reads a step's events in log order into its [`StepOwnership`]. The
/// owner is read from the stored document, since the protocol's events don't
/// carry it.
fn step_ownership(db: &Connection, run_id: &str, step_id: &str) -> Result<StepOwnership, Error> {
    let mut select = db.prepare_cached(
        "SELECT event_type, doc FROM events INDEXED BY events_by_correlation
         WHERE run_id = ? AND correlation_id = ? ORDER BY seq",
    )?;
    let rows: Vec<(String, String)> = select
        .query_map([run_id, step_id], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut step = StepOwnership::default();
    for (event_type, doc) in rows {
        let value = codec::decode(&doc).map_err(|error| Error(error.to_string()))?;
        let data = value.get("data");
        if step.step_name.is_empty()
            && let Some(name) = data
                .and_then(|data| data.get("stepName"))
                .and_then(|name| name.as_str())
        {
            step.step_name = name.to_owned();
        }
        match event_type.as_str() {
            "step_started" => {
                // The latest start wins: an unstamped one leaves the step
                // queue-owned.
                step.owner = data
                    .and_then(|data| data.get("ownerMessageId"))
                    .and_then(|owner| owner.as_str())
                    .map(str::to_owned);
                step.started_at = value
                    .get("createdAt")
                    .and_then(serde_json::Value::as_i64)
                    .map(Timestamp);
            }
            "step_retrying" => step.retried = true,
            "step_completed" | "step_failed" => step.finished = true,
            _ => {}
        }
    }
    Ok(step)
}

/// `backstopWakeDelaySeconds`: the delay of a recovered wait's wake, or
/// `None` past the queue's longest timer.
fn backstop_wake_delay_seconds(resume_at: i64, now: i64) -> Option<i64> {
    let delay = (resume_at - now).max(0);
    (delay <= MAX_TIMER_MS).then_some((delay + 999) / 1000)
}
