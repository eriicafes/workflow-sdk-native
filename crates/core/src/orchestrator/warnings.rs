//! What an orchestrator delivery reports for the host to log, as the
//! Workflow SDK's runtime logger logs it: the warnings the SDK logs about a
//! run's log before each replay, in its order: a run nearing its event limit
//! (`maybeWarnApproachingEventLimit`), a step the run keeps repeating
//! (`maybeWarnRepeatedSteps`), and a step that keeps running out of retries
//! (`maybeWarnRepeatedRetryExhaustion`), each once, with the key the host
//! logs it once per process by; and the info records of how the delivery
//! went.

use std::collections::{BTreeMap, HashMap, HashSet};

use super::OrchestratorDelivery;
use crate::protocol::event::JsonValue;
use crate::protocol::event::{EventKind, EventType};
use crate::protocol::sandbox::WorkflowVm;
use crate::protocol::worker::{LogLevel, LogRecord};

/// The step count at which the repeated-step warning is first logged, as
/// the SDK's `DEFAULT_REPEATED_STEP_WARNING_THRESHOLD`.
const REPEATED_STEP_THRESHOLD: u32 = 100;

/// The multiples of the threshold the repeated-step warning is logged at,
/// as the SDK's `REPEATED_STEP_WARNING_MULTIPLIERS`.
const REPEATED_STEP_MULTIPLIERS: [u32; 3] = [1, 5, 10];

/// The exhaustions of one step after which its retry-exhaustion warning is
/// logged, as the SDK's `DEFAULT_RETRY_EXHAUSTION_WARNING_THRESHOLD`.
const RETRY_EXHAUSTION_THRESHOLD: u32 = 10;

/// The fractions of a run's event limit the event-limit warning is logged
/// at, as the SDK's `EVENT_LIMIT_WARNING_FRACTIONS`.
const EVENT_LIMIT_FRACTIONS: [f64; 3] = [0.5, 0.8, 0.95];

const REPEATED_STEP_DOCS: &str = "https://workflow-sdk.dev/err/timeout-in-workflow";

const EVENT_LIMIT_DOCS: &str = "https://workflow-sdk.dev/err/max-events-exceeded";

const RETRY_EXHAUSTION_DOCS: &str =
    "https://workflow-sdk.dev/docs/foundations/errors-and-retries#intentional-errors";

/// The SDK's `QUICKJS_SNAPSHOT_REMEDIATION`, which ends its event-limit
/// warning.
const QUICKJS_SNAPSHOT_REMEDIATION: &str = "Run long-running workflows on the QuickJS VM with \
     snapshotting by setting WORKFLOW_VM=quickjs in the environment that starts runs. Snapshotted \
     QuickJS runs resume without replaying the full event log and are exempt from the default \
     per-run event limit. Runs keep the VM they started with.";

/// The hint the SDK's event-limit warning gives a run on QuickJS, which
/// still has a ceiling.
const QUICKJS_CEILING_HINT: &str = "This QuickJS run is still subject to the limit because it was \
     not started with a positive snapshot threshold (WORKFLOW_SNAPSHOT_THRESHOLD=0, or \
     WORKFLOW_VM=quickjs was not set where the run was started). If you are intending to use the \
     QuickJS runtime, ensure WORKFLOW_VM is set consistently and `WORKFLOW_SNAPSHOT_THRESHOLD` is \
     set to a positive value.";

impl OrchestratorDelivery {
    /// Adds the warnings the run's log calls for to the delivery's, as the
    /// SDK checks the log before each replay.
    pub(super) fn warn(&mut self) {
        let mut warnings: Vec<LogRecord> = self.event_limit_warning().into_iter().collect();
        warnings.extend(self.repeated_step_warnings());
        warnings.extend(self.retry_exhaustion_warnings());
        for warning in warnings {
            if !self.logs.iter().any(|known| known.once == warning.once) {
                self.logs.push(warning);
            }
        }
    }

    /// Adds an info record about the delivery, as the SDK's
    /// `runtimeLogger.info` logs it.
    pub(super) fn info(&mut self, message: &str, attributes: Vec<(&str, JsonValue)>) {
        self.logs.push(LogRecord {
            level: LogLevel::Info,
            once: None,
            message: message.to_owned(),
            attributes: attributes
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value))
                .collect(),
        });
    }

    /// A record about the run, as the SDK's run logger
    /// (`runtimeLogger.forRun`) logs it: with the run and its workflow.
    pub(super) fn run_log(
        &self,
        level: LogLevel,
        message: &str,
        attributes: Vec<(&str, JsonValue)>,
    ) -> LogRecord {
        let mut all: BTreeMap<String, JsonValue> = BTreeMap::new();
        all.insert("workflowRunId".into(), self.message.run_id.0.clone().into());
        all.insert(
            "workflowName".into(),
            self.workflow_name().to_owned().into(),
        );
        all.extend(
            attributes
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value)),
        );
        LogRecord {
            level,
            once: None,
            message: message.to_owned(),
            attributes: all,
        }
    }

    /// Adds a record the delivery reports, such as one its feed logs.
    pub(crate) fn log(&mut self, record: LogRecord) {
        self.logs.push(record);
    }

    /// Takes the records the delivery reports.
    pub(crate) fn take_logs(&mut self) -> Vec<LogRecord> {
        std::mem::take(&mut self.logs)
    }

    /// Why the delivery ended early or restarted in place, and whether it
    /// handed its run to the next delivery.
    pub(crate) fn exit(&self) -> (Option<String>, bool) {
        (self.exit.clone(), self.handoff)
    }

    /// A warning about the run, logged once per process by `key`, with the
    /// run and its workflow, as the SDK's `runtimeLogger.forRun` logs it.
    fn run_warning(
        &self,
        key: String,
        message: String,
        attributes: Vec<(&str, JsonValue)>,
    ) -> LogRecord {
        let mut all: BTreeMap<String, JsonValue> = BTreeMap::new();
        all.insert("workflowRunId".into(), self.message.run_id.0.clone().into());
        all.insert(
            "workflowName".into(),
            self.workflow_name().to_owned().into(),
        );
        all.extend(
            attributes
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value)),
        );
        LogRecord {
            level: LogLevel::Warn,
            once: Some(key),
            message,
            attributes: all,
        }
    }

    fn repeated_step_warnings(&self) -> Vec<LogRecord> {
        let threshold = self
            .start
            .limits
            .repeated_step_warning_threshold
            .unwrap_or(REPEATED_STEP_THRESHOLD);
        if threshold == 0 {
            return Vec::new();
        }
        let run_id = &self.message.run_id.0;
        let event_count = self.workflow_events();
        let mut counts: Vec<(&str, u32)> = self.repeated_steps().into_iter().collect();
        counts.sort();
        counts
            .into_iter()
            .filter_map(|(step_name, count)| {
                let milestone = REPEATED_STEP_MULTIPLIERS
                    .iter()
                    .map(|multiplier| threshold.saturating_mul(*multiplier))
                    .rfind(|milestone| count >= *milestone)?;
                Some(self.run_warning(
                    format!("repeated:{run_id}:{step_name}:{milestone}"),
                    format!(
                        "Step \"{step_name}\" has run {count} times in this workflow run, which has \
                         {event_count} events so far. If the workflow keeps repeating this step, \
                         check its loop for a missing stop condition or deadline: every step and \
                         sleep adds events to the run. See {REPEATED_STEP_DOCS} for a bounded \
                         polling loop. Set WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD to change when \
                         this warning is logged, or to 0 to turn it off."
                    ),
                    vec![
                        ("stepName", step_name.to_owned().into()),
                        ("stepCount", count.into()),
                        ("eventCount", event_count.into()),
                        ("milestone", milestone.into()),
                        ("docs", REPEATED_STEP_DOCS.into()),
                    ],
                ))
            })
            .collect()
    }

    /// Counts the times each step was run one after another, as the SDK's
    /// `maybeWarnRepeatedSteps` does: steps of one name that run
    /// concurrently count once.
    fn repeated_steps(&self) -> HashMap<&str, u32> {
        let mut counts: HashMap<&str, u32> = HashMap::new();
        let mut open_by_name: HashMap<&str, HashSet<&str>> = HashMap::new();
        let mut open: HashMap<&str, &str> = HashMap::new();
        let mut closed: HashSet<&str> = HashSet::new();
        // Events read before a restored checkpoint were counted when the
        // log first held them.
        for event in &self.log.events[self.log.hydrated..] {
            let id = event.correlation_id.as_str();
            if id.is_empty() {
                continue;
            }
            let step_name = match &event.kind {
                EventKind::StepCompleted(_) | EventKind::StepFailed(_) => {
                    if let Some(name) = open.remove(id) {
                        if let Some(set) = open_by_name.get_mut(name) {
                            set.remove(id);
                        }
                        closed.insert(id);
                    }
                    continue;
                }
                // What creates a step: its step_created, or an inline
                // step's first step_started.
                EventKind::StepCreated(data) => data.step_name.as_str(),
                EventKind::StepStarted(data) if data.inline => data.step_name.as_str(),
                _ => continue,
            };
            if open.contains_key(id) || closed.contains(id) {
                continue;
            }
            let set = open_by_name.entry(step_name).or_default();
            if set.is_empty() {
                *counts.entry(step_name).or_default() += 1;
            }
            set.insert(id);
            open.insert(id, step_name);
        }
        counts
    }

    fn retry_exhaustion_warnings(&self) -> Vec<LogRecord> {
        let threshold = self
            .start
            .limits
            .retry_exhaustion_warning_threshold
            .unwrap_or(RETRY_EXHAUSTION_THRESHOLD);
        if threshold == 0 {
            return Vec::new();
        }
        let run_id = &self.message.run_id.0;
        let mut counts: Vec<(&str, u32)> = self.retry_exhaustions().into_iter().collect();
        counts.sort();
        counts
            .into_iter()
            .filter(|(_, count)| *count >= threshold)
            .map(|(step_name, count)| {
                self.run_warning(
                    format!("retries:{run_id}:{step_name}"),
                    format!(
                    "Step \"{}\" has run out of retries {count} times in this workflow run. If it \
                     fails with an error that retrying will not fix (bad input, a missing \
                     permission, a 4xx response), throw FatalError from the step so it fails on \
                     the first attempt instead of using every retry. Also check that the step is \
                     idempotent: every retry runs its body again.",
                        display_name(step_name)
                    ),
                    vec![
                        ("stepName", step_name.to_owned().into()),
                        ("retryExhaustions", count.into()),
                        ("threshold", threshold.into()),
                        ("docs", RETRY_EXHAUSTION_DOCS.into()),
                    ],
                )
            })
            .collect()
    }

    /// Counts the steps of each name that failed after using every attempt,
    /// as the SDK's `scanRetryExhaustions` does: a step_failed that follows
    /// a retry and a new start, with its attempt past the step's retries.
    fn retry_exhaustions(&self) -> HashMap<&str, u32> {
        let mut counts: HashMap<&str, u32> = HashMap::new();
        let mut names: HashMap<&str, &str> = HashMap::new();
        let mut retried: HashSet<&str> = HashSet::new();
        let mut last: HashMap<&str, EventType> = HashMap::new();
        let mut starts: HashMap<&str, u32> = HashMap::new();
        // Events read before a restored checkpoint were counted when the
        // log first held them.
        for event in &self.log.events[self.log.hydrated..] {
            let id = event.correlation_id.as_str();
            if id.is_empty() {
                continue;
            }
            let (step_name, attempt) = match &event.kind {
                EventKind::StepCreated(data) => (data.step_name.as_str(), 0),
                EventKind::StepStarted(data) => (data.step_name.as_str(), data.attempt),
                EventKind::StepCompleted(data)
                | EventKind::StepFailed(data)
                | EventKind::StepRetrying(data) => (data.step_name.as_str(), data.attempt),
                _ => continue,
            };
            if !step_name.is_empty() {
                names.entry(id).or_insert(step_name);
            }
            match event.kind.event_type() {
                EventType::StepRetrying => {
                    retried.insert(id);
                    last.insert(id, EventType::StepRetrying);
                }
                EventType::StepStarted => {
                    *starts.entry(id).or_default() += 1;
                    if retried.contains(id) {
                        last.insert(id, EventType::StepStarted);
                    }
                }
                EventType::StepFailed => {
                    let was_retried = retried.remove(id);
                    let after_start = last.remove(id) == Some(EventType::StepStarted);
                    let started = starts.remove(id).unwrap_or(0);
                    if !was_retried || !after_start {
                        continue;
                    }
                    let Some(name) = names.get(id).copied() else {
                        continue;
                    };
                    let attempt = if attempt > 0 { attempt } else { started };
                    let registered = self
                        .start
                        .registry
                        .steps
                        .iter()
                        .any(|step| step.name == name);
                    if !registered || attempt > self.max_retries(name) {
                        *counts.entry(name).or_default() += 1;
                    }
                }
                EventType::StepCompleted => {
                    retried.remove(id);
                    last.remove(id);
                    starts.remove(id);
                }
                _ => {}
            }
        }
        counts
    }

    fn event_limit_warning(&self) -> Option<LogRecord> {
        let limit = self
            .event_limit()
            .filter(|limit| *limit > 0 && *limit < u32::MAX)?;
        let count = self.workflow_events();
        let milestone = EVENT_LIMIT_FRACTIONS
            .iter()
            .copied()
            .rfind(|fraction| count as f64 >= (f64::from(limit) * fraction).ceil())?;
        let run_id = &self.message.run_id.0;
        // Only a host that runs the SDK's QuickJS VM suggests it; a run on
        // it is told why it still has a ceiling.
        let hint = if self.engine() == Ok(WorkflowVm::Quickjs) {
            format!(" {QUICKJS_CEILING_HINT}")
        } else if self.start.workflow_vms.contains(&WorkflowVm::Quickjs) {
            format!(" {QUICKJS_SNAPSHOT_REMEDIATION}")
        } else {
            String::new()
        };
        Some(self.run_warning(
            format!("events:{run_id}:{milestone}"),
            format!(
                "Workflow run is approaching the per-run event limit ({count} of {limit} events, \
                 {}%). The run will fail with MAX_EVENTS_EXCEEDED when it reaches the limit. If \
                 this run keeps looping over the same steps, hooks or sleeps, check the loop for a \
                 missing stop condition or deadline (see {REPEATED_STEP_DOCS}).{hint}",
                (milestone * 100.0).round()
            ),
            vec![
                ("eventCount", count.into()),
                ("maxEvents", limit.into()),
                ("milestone", milestone.into()),
                ("docs", EVENT_LIMIT_DOCS.into()),
            ],
        ))
    }
}

/// The short name the SDK's `stepDisplayName` gives a step: the function
/// after the last `//` and `/`, so `step//app::flows//charge` displays as
/// `charge`.
fn display_name(name: &str) -> &str {
    let name = name.rsplit_once("//").map_or(name, |(_, after)| after);
    name.rsplit_once('/').map_or(name, |(_, after)| after)
}

/// The warning the SDK's `readWithDeadline` logs for an attempt of the read
/// `label` of `run_id` that ran out of its `timeout_ms`.
pub(crate) fn read_timed_out(
    run_id: &str,
    label: &str,
    timeout_ms: i64,
    attempt: u32,
    attempts: u32,
) -> LogRecord {
    let attributes: [(&str, JsonValue); 5] = [
        ("workflowRunId", run_id.into()),
        ("read", label.into()),
        ("timeoutMs", timeout_ms.into()),
        ("attempt", attempt.into()),
        ("attempts", attempts.into()),
    ];
    LogRecord {
        level: LogLevel::Warn,
        once: None,
        message: "Event log read timed out".into(),
        attributes: attributes
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    }
}
