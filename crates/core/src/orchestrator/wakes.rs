//! Wakes that come without their run's spec version.
//!
//! A World that serializes a run's messages does so by the spec version the
//! message is stamped with, so an unstamped wake, as an older SDK's
//! `resumeHook()` sends, can be delivered beside the delivery that holds the
//! run and start the inline step that one is running again. As the SDK, the
//! core queues such a wake again with the stamp before it replays anything.

use super::{OrchestratorDelivery, SINGLE_ORCHESTRATOR_SPEC, State, retryable};
use crate::delivery::{Action, retry, retry_call};
use crate::protocol::entities::Run;
use crate::protocol::queue::{QueueOptions, WorkflowInvokePayload};
use crate::protocol::worker::{DeliveryOutcome, LogLevel, LogRecord};
use crate::protocol::world::{WorldCall, WorldError, WorldResult};

impl OrchestratorDelivery {
    /// Whether the delivery's message names no spec version.
    pub(super) fn unstamped(&self) -> bool {
        crate::pure::run_spec_version(&self.message).is_none()
    }

    /// Whether the World can deliver an unstamped message beside the
    /// delivery that holds its run. One that serves `invoke()` already holds
    /// the run for the request.
    pub(super) fn delivers_unstamped_beside_holder(&self) -> bool {
        let capabilities = self.start.host.capabilities();
        capabilities.max_concurrency && !capabilities.invoke
    }

    /// Whether the message only wakes its run: what it is about is already
    /// durable, so any replay covers it.
    fn only_wakes(&self) -> bool {
        self.message
            == WorkflowInvokePayload {
                run_id: self.message.run_id.clone(),
                trace_carrier: self.message.trace_carrier.clone(),
                wake_event_id: self.message.wake_event_id.clone(),
                hook_resume_timing: self.message.hook_resume_timing.clone(),
                deployment_mismatch_retry_count: self.message.deployment_mismatch_retry_count,
                ..Default::default()
            }
    }

    /// Whether the delivery's message is an unstamped wake to queue again
    /// for a run of this orchestrator's spec versions.
    pub(super) fn forwards_wake(&self) -> bool {
        self.delivers_unstamped_beside_holder() && self.only_wakes()
    }

    /// Queues an unstamped wake of `run` again with its spec version. A
    /// message on another deployment than the run's is left to the
    /// deployment guard.
    pub(super) fn forward_wake(&mut self, run: &Run) -> Option<Action> {
        let here = !self.start.host.capabilities().deployment_affinity
            || run.deployment_id == self.start.deployment_id;
        if run.spec_version < SINGLE_ORCHESTRATOR_SPEC || !here {
            return None;
        }
        let message = self.queue_input(
            &run.workflow_name,
            WorkflowInvokePayload {
                run_spec_version: run.spec_version,
                ..self.message.clone()
            },
            QueueOptions {
                deployment_id: run.deployment_id.clone(),
                spec_version: Some(run.spec_version),
                ..Default::default()
            },
        );
        self.run = Some(run.clone());
        self.state = State::ForwardWake;
        Some(Action::Effects(vec![WorldCall::Queue(Box::new(message))]))
    }

    /// Acknowledges the wake once it is queued again. A failed send is
    /// retried, past the most deliveries only when it may yet succeed: the
    /// run is live, so the wake is dropped rather than the run failed.
    pub(super) fn wake_forwarded(
        &mut self,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        let run_id = self.message.run_id.0.clone();
        let error = match result {
            Some(Ok(_)) => {
                let spec_version = self.run().spec_version;
                self.info(
                    "Forwarded an unstamped wake from an older SDK to the serialized queue",
                    vec![
                        ("workflowRunId", run_id.into()),
                        ("specVersion", spec_version.into()),
                    ],
                );
                return Action::Done(DeliveryOutcome::Ack);
            }
            Some(Err(error)) => error,
            None => return retry("queue.queue returned no result"),
        };
        if self.past_max_deliveries.is_none() || retryable(&error) {
            return retry_call("queue.queue", &error);
        }
        self.log(
            LogRecord::new(
                LogLevel::Error,
                "Could not route an unstamped wake within the delivery limit. The run is unchanged. Check the queue and re-enqueue the run if it is waiting for this wake.",
            )
            .with("workflowRunId", run_id)
            .with("attempt", self.start.meta.attempt)
            .with("phase", "forward"),
        );
        Action::Done(DeliveryOutcome::Ack)
    }
}
