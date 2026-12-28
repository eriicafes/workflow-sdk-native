//! What an orchestrator delivery reports for the host to log, as the
//! Workflow SDK's runtime logger logs it: the warnings the SDK logs about a
//! run's log before each replay, in its order: a run nearing its event limit
//! (`maybeWarnApproachingEventLimit`), a step the run keeps repeating
//! (`maybeWarnRepeatedSteps`), and a step that keeps running out of retries
//! (`maybeWarnRepeatedRetryExhaustion`), each once, with the key the host
//! logs it once per process by; and the info records of how the delivery
//! went.

#[cfg(test)]
use serde_json::json;

use super::OrchestratorDelivery;
use crate::hash::HashSet;
use crate::ordered::{Map, sort_by_number};
use crate::protocol::event::JsonValue;
use crate::protocol::event::{Event, EventKind, EventType};
use crate::protocol::sandbox::WorkflowVm;
use crate::protocol::worker::{LogLevel, LogRecord, RepeatedSteps, StepNameCount};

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
        self.logs
            .push(LogRecord::new(LogLevel::Info, message).with_all(attributes));
    }

    /// A record about the run, as the SDK's run logger
    /// (`runtimeLogger.forRun`) logs it: with the run and its workflow.
    pub(super) fn run_log(
        &self,
        level: LogLevel,
        message: &str,
        attributes: Vec<(&str, JsonValue)>,
    ) -> LogRecord {
        LogRecord::new(level, message)
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("workflowName", self.workflow_name().to_owned())
            .with_all(attributes)
    }

    /// Adds a record the delivery reports, such as one its feed logs.
    pub(crate) fn log(&mut self, record: LogRecord) {
        self.logs.push(record);
    }

    /// Takes the records the host logs before the delivery ends.
    pub(crate) fn take_live_logs(&mut self) -> Vec<LogRecord> {
        if std::mem::take(&mut self.live_logs) {
            self.take_logs()
        } else {
            Vec::new()
        }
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
        LogRecord {
            once: Some(key),
            ..self.run_log(LogLevel::Warn, &message, attributes)
        }
    }

    /// Counts the steps of the log the delivery hasn't counted, into what
    /// the process remembers of the run, and warns about each step name
    /// created among them that reached a milestone, as the SDK's
    /// `maybeWarnRepeatedSteps`. A log after a restored checkpoint is a
    /// partial slice of the run's.
    fn repeated_step_warnings(&mut self) -> Vec<LogRecord> {
        let threshold = self
            .start
            .limits
            .repeated_step_warning_threshold
            .unwrap_or(REPEATED_STEP_THRESHOLD);
        if threshold == 0 {
            return Vec::new();
        }
        let partial = self.log.hydrated > 0;
        let events = &self.log.events[self.log.hydrated..];
        let kept = self.repeated.take();
        let (mut tracker, from) = match kept {
            Some(kept) => match resume_index(&kept, events, partial) {
                Some(from) => (kept, from),
                None if partial => (kept, 0),
                None => (RepeatedSteps::default(), 0),
            },
            None => (RepeatedSteps::default(), 0),
        };
        let created = if from < events.len() {
            count_slice(&mut tracker, events, from, partial)
        } else {
            Vec::new()
        };
        self.repeated = Some(tracker);
        let tracker = self.repeated.as_ref().expect("the tracker was kept");
        let run_id = &self.message.run_id.0;
        let event_count = self.workflow_events();
        created
            .into_iter()
            .filter_map(|step_name| {
                let count = tracker
                    .by_name
                    .iter()
                    .find(|entry| entry.step_name == step_name)
                    .map_or(0, |entry| entry.count);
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
                        ("stepName", step_name.clone().into()),
                        ("stepCount", count.into()),
                        ("eventCount", event_count.into()),
                        ("milestone", milestone.into()),
                        ("docs", REPEATED_STEP_DOCS.into()),
                    ],
                ))
            })
            .collect()
    }

    /// The exhaustions of one step at which the run warns; 0 turns the
    /// warning off.
    pub(super) fn retry_warning_threshold(&self) -> u32 {
        self.start
            .limits
            .retry_exhaustion_warning_threshold
            .unwrap_or(RETRY_EXHAUSTION_THRESHOLD)
    }

    fn retry_exhaustion_warnings(&self) -> Vec<LogRecord> {
        let threshold = self.retry_warning_threshold();
        if threshold == 0 {
            return Vec::new();
        }
        let run_id = &self.message.run_id.0;
        self.retry_exhaustions()
            .iter()
            .map(|(name, count)| (name.as_str(), *count))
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

    /// The run's scan for retry exhaustions through the log the delivery
    /// holds, as the SDK's `scanRetryExhaustions`: continued from the scan
    /// a parked heap carried when the delivery restores from it, and over
    /// the events after a restored checkpoint otherwise.
    pub(super) fn retry_scan(&self, through_slot: Option<u64>) -> RetryScan {
        // Events read before a restored checkpoint were counted when the
        // log first held them.
        let events = self.log.events[self.log.hydrated..].iter().filter(|event| {
            through_slot
                .is_none_or(|through| event.event_id.slot().is_none_or(|slot| slot <= through))
        });
        self.scan_retries(events)
    }

    /// Continues the scan a parked heap carried over `events`.
    fn scan_retries<'a>(&self, events: impl Iterator<Item = &'a Event>) -> RetryScan {
        let from = if self.restoring_parked() {
            self.start
                .quickjs
                .as_ref()
                .and_then(|settings| settings.parked.as_ref())
                .and_then(|parked| parked.scan.as_ref())
                .and_then(RetryScan::from_value)
        } else {
            None
        };
        RetryScan::scan(from.unwrap_or_default(), events, |name| {
            self.start
                .host
                .registry
                .steps
                .iter()
                .any(|step| step.name == name)
                .then(|| self.max_retries(name))
        })
    }

    /// The steps of each name that failed after using every attempt: the
    /// counts of [`Self::retry_scan`], which only the events of the steps
    /// that failed change.
    fn retry_exhaustions(&self) -> Map<String, u32> {
        let failed: HashSet<&str> = self
            .log
            .events
            .of(&[EventType::StepFailed])
            .map(|(_, event)| event.correlation_id.as_str())
            .collect();
        let mut events: Vec<(usize, &Event)> = failed
            .into_iter()
            .flat_map(|id| self.log.events.about(id))
            .filter(|(at, _)| *at >= self.log.hydrated)
            .collect();
        sort_by_number(&mut events, |(at, _)| *at as u64);
        self.scan_retries(events.into_iter().map(|(_, event)| event))
            .counts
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
/// after the last `//` and `/`, so `step//app/flows//charge` displays as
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
    LogRecord::new(LogLevel::Warn, "Event log read timed out")
        .with("workflowRunId", run_id)
        .with("read", label)
        .with("timeoutMs", timeout_ms)
        .with("attempt", attempt)
        .with("attempts", attempts)
}

/// Where a scan of a run's log for retry exhaustions stopped, as the SDK's
/// `RetryExhaustionScan`, so a later scan of the events after it continues
/// it: the counts so far, and what it knows of the steps still open. A
/// parked QuickJS heap carries it, because a restore from that heap reads
/// only the log after it.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct RetryScan {
    /// The steps of each name that ran out of retries.
    pub(crate) counts: Map<String, u32>,
    /// The steps that retried, with their name when an event carried it.
    retried: Map<String, Option<String>>,
    /// The last lifecycle event of each step that retried.
    last_step_event: Map<String, String>,
    /// The `step_started` events of each open step.
    starts: Map<String, StartCounts>,
    /// The highest log position scanned: a continuing scan skips events at
    /// or below it.
    through_slot: Option<u64>,
}

/// The starts of one step, as the SDK's scan counts them.
#[derive(Clone, Debug, Default, PartialEq)]
struct StartCounts {
    /// Starts written without an owner message.
    bare: u32,
    /// Starts by the message that owned them. The core's events carry no
    /// owner, so only a scan the SDK carried fills it.
    by_owner: Map<String, u32>,
}

fn count(value: &JsonValue) -> Option<u32> {
    match value {
        JsonValue::Integer(n) => u32::try_from(*n).ok(),
        _ => None,
    }
}

/// An object of a map's entries.
fn object<V>(map: &Map<String, V>, value: impl Fn(&V) -> JsonValue) -> JsonValue {
    let fields = map.iter().map(|(key, v)| (key.as_str(), value(v)));
    JsonValue::Object(JsonValue::fields(fields.collect()))
}

/// The entries of an object whose values `read` reads, and none of anything
/// else.
fn entries<V>(value: Option<&JsonValue>, read: impl Fn(&JsonValue) -> Option<V>) -> Map<String, V> {
    let mut map = Map::default();
    if let Some(JsonValue::Object(entries)) = value {
        for (key, value) in entries {
            if let Some(value) = read(value) {
                map.insert(key.clone(), value);
            }
        }
    }
    map
}

impl RetryScan {
    /// The scan as the SDK's parked cache holds it, with each map as an
    /// object.
    pub(crate) fn to_value(&self) -> JsonValue {
        let mut scan = vec![
            ("counts", object(&self.counts, |n| (*n).into())),
            (
                "retried",
                object(&self.retried, |name| {
                    name.as_deref().map_or(JsonValue::Null, Into::into)
                }),
            ),
            (
                "lastStepEvent",
                object(&self.last_step_event, |event| event.as_str().into()),
            ),
            (
                "starts",
                object(&self.starts, |starts| {
                    JsonValue::Object(JsonValue::fields(vec![
                        ("bare", starts.bare.into()),
                        ("byOwner", object(&starts.by_owner, |n| (*n).into())),
                    ]))
                }),
            ),
        ];
        if let Some(through) = self.through_slot {
            scan.push(("throughSlot", through.into()));
        }
        JsonValue::Object(JsonValue::fields(scan))
    }

    /// Reads a scan a parked heap carried; `None` when it isn't one.
    fn from_value(value: &JsonValue) -> Option<Self> {
        let JsonValue::Object(scan) = value else {
            return None;
        };
        let text = |value: &JsonValue| match value {
            JsonValue::String(text) => Some(text.clone()),
            _ => None,
        };
        Some(Self {
            counts: entries(scan.get("counts"), count),
            retried: entries(scan.get("retried"), |name| Some(text(name))),
            last_step_event: entries(scan.get("lastStepEvent"), text),
            starts: entries(scan.get("starts"), |starts| {
                let JsonValue::Object(starts) = starts else {
                    return Some(StartCounts::default());
                };
                Some(StartCounts {
                    bare: starts.get("bare").and_then(count).unwrap_or(0),
                    by_owner: entries(starts.get("byOwner"), count),
                })
            }),
            through_slot: scan.get("throughSlot").and_then(|slot| match slot {
                JsonValue::Integer(slot) => u64::try_from(*slot).ok(),
                _ => None,
            }),
        })
    }

    /// Continues `self` over `events`, as the SDK's `scanRetryExhaustions`
    /// counts a step that failed on its last attempt after a retry and a
    /// new start. `max_retries` is the step's retries, `None` when the
    /// step isn't registered, which counts any such failure.
    fn scan<'a>(
        mut self,
        events: impl Iterator<Item = &'a Event>,
        max_retries: impl Fn(&str) -> Option<u32>,
    ) -> Self {
        let from_through = self.through_slot;
        let mut unnamed: Vec<(String, u32)> = Vec::new();
        let mut scanned: Vec<&Event> = Vec::new();
        for event in events {
            if let Some(slot) = event.event_id.slot() {
                if from_through.is_some_and(|through| slot <= through) {
                    continue;
                }
                if self.through_slot.is_none_or(|through| slot > through) {
                    self.through_slot = Some(slot);
                }
            }
            scanned.push(event);
            let id = event.correlation_id.as_str();
            if id.is_empty() {
                continue;
            }
            let (step_name, attempt) = match &event.kind {
                EventKind::StepStarted(data) => (data.step_name.as_str(), data.attempt),
                EventKind::StepCompleted(data)
                | EventKind::StepFailed(data)
                | EventKind::StepRetrying(data) => (data.step_name.as_str(), data.attempt),
                _ => continue,
            };
            let name = (!step_name.is_empty()).then(|| step_name.to_owned());
            match event.kind.event_type() {
                EventType::StepRetrying => {
                    let known = self.retried.get(id).cloned().flatten();
                    self.retried.insert(id.to_owned(), name.or(known));
                    self.last_step_event
                        .insert(id.to_owned(), "step_retrying".to_owned());
                }
                EventType::StepStarted => {
                    self.starts.or_default(id.to_owned()).bare += 1;
                    if let Some(known) = self.retried.get_mut(id) {
                        self.last_step_event
                            .insert(id.to_owned(), "step_started".to_owned());
                        if known.is_none() {
                            *known = name;
                        }
                    }
                }
                EventType::StepFailed => {
                    let retried = self.retried.remove(id);
                    let last = self.last_step_event.remove(id);
                    let starts = self.starts.remove(id);
                    let Some(retried_name) = retried else {
                        continue;
                    };
                    if last.as_deref() != Some("step_started") {
                        continue;
                    }
                    let attempt = if attempt > 0 {
                        attempt
                    } else {
                        starts.map_or(0, |starts| {
                            starts.bare + starts.by_owner.values().copied().max().unwrap_or(0)
                        })
                    };
                    match name.or(retried_name) {
                        Some(name) => self.count(name, attempt, &max_retries),
                        None => unnamed.push((id.to_owned(), attempt)),
                    }
                }
                EventType::StepCompleted => {
                    self.retried.remove(id);
                    self.last_step_event.remove(id);
                    self.starts.remove(id);
                }
                _ => {}
            }
        }
        // A failure no retry, start or failure event named takes the name
        // of its step_created or first step_started.
        for (id, attempt) in unnamed {
            let name = scanned.iter().find_map(|event| {
                if event.correlation_id.as_str() != id {
                    return None;
                }
                let name = match &event.kind {
                    EventKind::StepCreated(data) => data.step_name.as_str(),
                    EventKind::StepStarted(data) => data.step_name.as_str(),
                    _ => return None,
                };
                (!name.is_empty()).then(|| name.to_owned())
            });
            if let Some(name) = name {
                self.count(name, attempt, &max_retries);
            }
        }
        self
    }

    /// Counts a failure of `name` on `attempt` when it used every attempt.
    fn count(&mut self, name: String, attempt: u32, max_retries: &impl Fn(&str) -> Option<u32>) {
        if max_retries(&name).is_none_or(|retries| attempt > retries) {
            *self.counts.or_default(name) += 1;
        }
    }
}

/// The recently closed steps a run remembers, as the SDK's
/// `MAX_RECENTLY_CLOSED`.
const MAX_RECENTLY_CLOSED: usize = 256;

/// Where `events` continues `tracker`, as the SDK's `resumeIndex`: after
/// the last event it counted, when a full log holds it at the same index
/// (a pure append), or wherever a partial slice holds it.
fn resume_index(tracker: &RepeatedSteps, events: &[Event], partial: bool) -> Option<usize> {
    let Some(last) = &tracker.last_event_id else {
        return Some(0);
    };
    let processed = tracker.processed as usize;
    if let Some(i) = processed.checked_sub(1)
        && events.get(i).is_some_and(|event| event.event_id == *last)
    {
        return Some(processed);
    }
    if !partial {
        return None;
    }
    events
        .iter()
        .rposition(|event| event.event_id == *last)
        .map(|j| j + 1)
}

/// Counts one event, as the SDK's `observe`: a step's creation counts only
/// when no other step of its name is open.
fn observe(tracker: &mut RepeatedSteps, event: &Event) {
    let id = event.correlation_id.as_str();
    if id.is_empty() {
        return;
    }
    if matches!(
        event.kind,
        EventKind::StepCompleted(_) | EventKind::StepFailed(_)
    ) {
        let Some(name) = tracker.open_names.remove(id) else {
            return;
        };
        if let Some(entry) = tracker.by_name.iter_mut().find(|e| e.step_name == name) {
            entry.open.retain(|open| open != id);
        }
        tracker.recently_closed.retain(|closed| closed != id);
        tracker.recently_closed.push(id.to_owned());
        if tracker.recently_closed.len() > MAX_RECENTLY_CLOSED {
            tracker.recently_closed.remove(0);
        }
        return;
    }
    if tracker.open_names.contains_key(id) || tracker.recently_closed.iter().any(|c| c == id) {
        return;
    }
    // What creates a step: its step_created, or an inline step's first
    // step_started.
    let step_name = match &event.kind {
        EventKind::StepCreated(data) => data.step_name.as_str(),
        EventKind::StepStarted(data) if data.inline && !data.step_name.is_empty() => {
            data.step_name.as_str()
        }
        _ => return,
    };
    let index = match tracker
        .by_name
        .iter()
        .position(|e| e.step_name == step_name)
    {
        Some(index) => index,
        None => {
            tracker.by_name.push(StepNameCount {
                step_name: step_name.to_owned(),
                ..StepNameCount::default()
            });
            tracker.by_name.len() - 1
        }
    };
    let entry = &mut tracker.by_name[index];
    if entry.open.is_empty() {
        entry.count += 1;
    }
    entry.open.push(id.to_owned());
    tracker
        .open_names
        .insert(id.to_owned(), step_name.to_owned());
}

/// Counts `events[from..]`, as the SDK's `countSlice`, returning the step
/// names created among them in the order first seen.
fn count_slice(
    tracker: &mut RepeatedSteps,
    events: &[Event],
    from: usize,
    partial: bool,
) -> Vec<String> {
    let mut created: Vec<String> = Vec::new();
    for event in &events[from..] {
        observe(tracker, event);
        if let Some(name) = tracker.open_names.get(event.correlation_id.as_str())
            && !created.contains(name)
        {
            created.push(name.clone());
        }
    }
    tracker.processed = if partial {
        tracker.processed + (events.len() - from) as u64
    } else {
        events.len() as u64
    };
    tracker.last_event_id = events.last().map(|event| event.event_id.clone());
    created
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A trackable event of the run: a step's creation or end.
    fn event(seq: usize, event_type: &str, correlation_id: &str, step_name: &str) -> Event {
        let data = if event_type == "step_created" {
            json!({ "stepName": step_name, "input": "" })
        } else {
            json!({})
        };
        serde_json::from_value(json!({
            "runId": "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX",
            "eventId": format!("evnt_01JQ8Z5K3M{seq:016}"),
            "eventType": event_type,
            "eventData": data,
            "correlationId": correlation_id,
            "createdAt": 0,
            "specVersion": 9,
        }))
        .expect("an event")
    }

    /// `n` steps of `name`, each created and completed before the next.
    fn sequential(seq: &mut usize, name: &str, n: usize, prefix: &str) -> Vec<Event> {
        let mut events = Vec::new();
        for i in 0..n {
            let id = format!("{prefix}_{i}");
            for kind in ["step_created", "step_completed"] {
                *seq += 1;
                events.push(event(*seq, kind, &id, name));
            }
        }
        events
    }

    /// Counts `events` into `tracker` as a delivery does, returning the
    /// count of `name`.
    fn count(
        tracker: &mut Option<RepeatedSteps>,
        events: &[Event],
        partial: bool,
        name: &str,
    ) -> u32 {
        let kept = tracker.take();
        let (mut kept, from) = match kept {
            Some(kept) => match resume_index(&kept, events, partial) {
                Some(from) => (kept, from),
                None if partial => (kept, 0),
                None => (RepeatedSteps::default(), 0),
            },
            None => (RepeatedSteps::default(), 0),
        };
        if from < events.len() {
            count_slice(&mut kept, events, from, partial);
        }
        let count = kept
            .by_name
            .iter()
            .find(|entry| entry.step_name == name)
            .map_or(0, |entry| entry.count);
        *tracker = Some(kept);
        count
    }

    #[test]
    fn continues_a_log_that_grew_and_recounts_one_that_did_not() {
        let mut seq = 0;
        let all = sequential(&mut seq, "poll", 75, "s");
        let mut tracker = None;
        assert_eq!(count(&mut tracker, &all[..100], false, "poll"), 50);
        assert_eq!(count(&mut tracker, &all, false, "poll"), 75);
        // Run-ahead repair dropped counted events: the log is counted again.
        assert_eq!(count(&mut tracker, &all[..60], false, "poll"), 30);
    }

    #[test]
    fn adds_partial_slices_without_counting_a_step_twice() {
        let mut seq = 0;
        let all = sequential(&mut seq, "poll", 99, "s");
        let mut tracker = None;
        assert_eq!(count(&mut tracker, &all, false, "poll"), 99);
        // A snapshot delta that overlaps the events counted.
        assert_eq!(
            count(&mut tracker, &all[all.len() - 30..], true, "poll"),
            99
        );
        let more = sequential(&mut seq, "poll", 1, "t");
        assert_eq!(count(&mut tracker, &more, true, "poll"), 100);
        // A slice that doesn't continue the counts adds to them.
        let other = sequential(&mut seq, "poll", 5, "u");
        assert_eq!(count(&mut tracker, &other, true, "poll"), 105);
    }

    #[test]
    fn counts_a_fan_out_once() {
        let mut events = Vec::new();
        for (seq, kind) in (1..).zip([
            "step_created",
            "step_created",
            "step_completed",
            "step_completed",
        ]) {
            let id = if seq % 2 == 1 { "a" } else { "b" };
            events.push(event(seq, kind, id, "item"));
        }
        let mut tracker = None;
        assert_eq!(count(&mut tracker, &events, false, "item"), 1);
    }
}
