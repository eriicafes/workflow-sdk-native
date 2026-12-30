//! What a restarted World queues again: a message for each active run.

use super::db::{Error, Storage};
use super::records;
use workflow_sdk_rs_protocol::entities::Run;
use workflow_sdk_rs_protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_sdk_rs_protocol::status::WaitStatus;
use workflow_sdk_rs_protocol::time::Timestamp;

/// The queue's longest timer: a backstop wake of a wait due later is not
/// sent.
const MAX_TIMER_MS: i64 = 2_147_483_647;

impl Storage {
    /// Prepares the runs a restart left behind, as world-local's `start`
    /// does, and returns the messages to queue. Each run of this World's own
    /// tag that has not ended gets a recovery message and, as a backstop, a
    /// wake for each open wait due within the queue's longest timer. It assumes no
    /// other process runs workflows on this data directory and tag.
    pub fn recovery(&mut self, now: Timestamp) -> Result<Vec<QueueInput>, Error> {
        let mut messages = Vec::new();
        for run in self.active_runs()? {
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
}

/// `backstopWakeDelaySeconds`: the delay of a recovered wait's wake, or
/// `None` past the queue's longest timer.
fn backstop_wake_delay_seconds(resume_at: i64, now: i64) -> Option<i64> {
    let delay = (resume_at - now).max(0);
    (delay <= MAX_TIMER_MS).then_some((delay + 999) / 1000)
}
