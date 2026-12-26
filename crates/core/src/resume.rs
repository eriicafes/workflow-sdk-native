//! Hook-resume time to resume (TTR): the Workflow SDK's
//! `runtime/resume-latency.ts`.
//!
//! A hook resume's wake carries when the resume started (T0) and queued the
//! wake (T1). The delivery the wake brings tracks when it started (T2),
//! first began to replay the workflow (T3) and first reached a step to run
//! (T4). The first step that follows reports the resume's TTR as it is
//! about to run its code: the write of its start (T5), that write's answer
//! (T6) and the start of its code (T7). A step that runs inline reports in
//! that delivery; otherwise the first step message the delivery queues
//! carries T0 to T4 to the step's delivery, which reports with its own T5
//! to T7. The core sees time only in the host's feeds, so each instant is
//! the `now` of the feed it acted on, and the step's code starts when the
//! core has the host start it.

use std::collections::BTreeMap;

use crate::protocol::queue::HookResumeTiming;
use crate::protocol::time::Timestamp;
use crate::protocol::value::Value as JsonValue;

/// How the step that reports a resume runs, as the SDK's
/// `ResumeStepExecution`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StepExecution {
    /// In the delivery the wake brought.
    Inline,
    /// In a delivery of its own message.
    Dispatched,
}

impl StepExecution {
    fn as_str(self) -> &'static str {
        match self {
            StepExecution::Inline => "inline",
            StepExecution::Dispatched => "dispatched",
        }
    }
}

/// A resume being measured, as the SDK's `ResumeTtrTracking`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Tracking {
    strategy: Option<String>,
    resume_requested: i64,
    queue_publish_requested: i64,
    consumer_started: Option<i64>,
    replay_started: Option<i64>,
    next_step_encountered: Option<i64>,
    setup_source: Option<&'static str>,
    step_execution: StepExecution,
}

/// How the step's start was written, for its TTR.
pub(crate) struct Claim {
    /// The attempt, from 1: only a first attempt reports.
    pub(crate) attempt: u32,
    /// When the write of the step's start was sent (T5).
    pub(crate) started: Option<Timestamp>,
    /// When that write was answered (T6), if before the code started.
    pub(crate) completed: Option<Timestamp>,
    /// When the step's code started (T7).
    pub(crate) code_started: Timestamp,
}

impl Tracking {
    /// Tracks the resume a message's `hookResumeTiming` reports, as the
    /// SDK's `resumeTrackingFromMessage`: an orchestrator message's
    /// delivery started at `consumer_started`; a step message carries when
    /// its sender's did, and without it reports nothing.
    pub(crate) fn from_message(
        timing: Option<&HookResumeTiming>,
        step_execution: StepExecution,
        consumer_started: Option<Timestamp>,
    ) -> Option<Tracking> {
        let timing = timing?;
        let consumer_started = match step_execution {
            StepExecution::Inline => consumer_started,
            StepExecution::Dispatched => timing.consumer_started_at_ms,
        };
        Some(Tracking {
            strategy: matches!(timing.strategy.as_str(), "lazy" | "parallel" | "sequential")
                .then(|| timing.strategy.clone()),
            resume_requested: timing.resume_requested_at_ms.0,
            queue_publish_requested: timing.queue_publish_requested_at_ms.0,
            consumer_started: Some(consumer_started?.0),
            replay_started: timing.replay_started_at_ms.map(|at| at.0),
            next_step_encountered: timing.next_step_encountered_at_ms.map(|at| at.0),
            setup_source: match timing.setup_source.as_str() {
                "hook_preload" => Some("hook_preload"),
                "run_started" => Some("run_started"),
                "event_load" => Some("event_load"),
                _ => None,
            },
            step_execution,
        })
    }

    /// Records how the delivery has the run in hand: `run_started` when it
    /// wrote the run's start, `event_load` when it read the run's log.
    pub(crate) fn set_setup_source(&mut self, source: &'static str) {
        self.setup_source = Some(source);
    }

    /// Records the delivery's first replay of the workflow (T3).
    pub(crate) fn replay_started(&mut self, at: Timestamp) {
        self.replay_started.get_or_insert(at.0);
    }

    /// Records the first replay that reached a step to run (T4).
    pub(crate) fn next_step_encountered(&mut self, at: Timestamp) {
        self.next_step_encountered.get_or_insert(at.0);
    }

    /// The timing a step message carries to the delivery that runs the
    /// step, as the SDK's `resumeTimingForMessage`.
    pub(crate) fn for_message(&self) -> Option<HookResumeTiming> {
        Some(HookResumeTiming {
            resume_requested_at_ms: Timestamp(self.resume_requested),
            queue_publish_requested_at_ms: Timestamp(self.queue_publish_requested),
            strategy: self.strategy.clone().unwrap_or_default(),
            consumer_started_at_ms: Some(Timestamp(self.consumer_started?)),
            replay_started_at_ms: self.replay_started.map(Timestamp),
            next_step_encountered_at_ms: self.next_step_encountered.map(Timestamp),
            setup_source: self.setup_source.unwrap_or_default().to_owned(),
        })
    }

    /// The `workflow.resume.*` attributes of the step that reports the
    /// resume, as the SDK's `computeResumeTtrAttributes`: `None` unless it
    /// is a first attempt, every boundary is known, and they never go
    /// back.
    pub(crate) fn attributes(&self, claim: &Claim) -> Option<BTreeMap<String, JsonValue>> {
        if claim.attempt != 1 {
            return None;
        }
        let t0 = self.resume_requested;
        let t1 = self.queue_publish_requested;
        let t2 = self.consumer_started?;
        let t3 = self.replay_started?;
        let t4 = self.next_step_encountered?;
        let t5 = claim.started?.0;
        let t6 = claim.completed.map(|at| at.0);
        let t7 = claim.code_started.0;
        let mut ordered = vec![t0, t1, t2, t3, t4, t5];
        ordered.extend(t6);
        ordered.push(t7);
        if ordered.windows(2).any(|pair| pair[1] < pair[0]) {
            return None;
        }
        let mut attributes: Vec<(&str, JsonValue)> = vec![
            ("workflow.resume.total_ms", (t7 - t0).into()),
            ("workflow.resume.phase.producer_prep_ms", (t1 - t0).into()),
            ("workflow.resume.phase.queue_delivery_ms", (t2 - t1).into()),
            ("workflow.resume.phase.resume_setup_ms", (t3 - t2).into()),
            ("workflow.resume.phase.replay_ms", (t4 - t3).into()),
            ("workflow.resume.phase.step_dispatch_ms", (t5 - t4).into()),
        ];
        if let Some(t6) = t6 {
            attributes.push(("workflow.resume.phase.step_claim_ms", (t6 - t5).into()));
        }
        attributes.push((
            "workflow.resume.phase.step_prepare_ms",
            (t7 - t6.unwrap_or(t5)).into(),
        ));
        attributes.push(("workflow.resume.trigger", "hook".into()));
        if let Some(strategy) = &self.strategy {
            attributes.push(("workflow.resume.strategy", strategy.as_str().into()));
        }
        if let Some(source) = self.setup_source {
            attributes.push(("workflow.resume.setup_source", source.into()));
        }
        attributes.push((
            "workflow.resume.step_execution",
            self.step_execution.as_str().into(),
        ));
        Some(
            attributes
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value))
                .collect(),
        )
    }
}
