//! The warnings the Workflow SDK logs about a run's log: a step the run
//! keeps repeating, a step that keeps running out of retries, and a run
//! nearing its event limit. A delivery reads them from the events its World
//! calls returned, and logs each warning once per process.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Mutex;

use workflow_sdk_rs_core::protocol::event::{Event, EventKind, EventType};
use workflow_sdk_rs_core::protocol::world::WorldResult;
use workflow_sdk_rs_core::step::DEFAULT_MAX_RETRIES;

use crate::registry::Registry;

/// The step count at which the repeated-step warning is first logged, as
/// the SDK's `DEFAULT_REPEATED_STEP_WARNING_THRESHOLD`; the environment's
/// `WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD` overrides it, and 0 turns it
/// off.
const REPEATED_STEP_THRESHOLD: u32 = 100;

/// The multiples of the threshold the repeated-step warning is logged at.
const REPEATED_STEP_MULTIPLIERS: [u32; 3] = [1, 5, 10];

/// The exhaustions after which a step's retry-exhaustion warning is logged,
/// as the SDK's `DEFAULT_RETRY_EXHAUSTION_WARNING_THRESHOLD`;
/// `WORKFLOW_RETRY_EXHAUSTION_WARNING_THRESHOLD` overrides it, and 0 turns
/// it off.
const RETRY_EXHAUSTION_THRESHOLD: u32 = 10;

/// The fractions of a run's event limit the event-limit warning is logged
/// at.
const EVENT_LIMIT_FRACTIONS: [f64; 3] = [0.5, 0.8, 0.95];

/// The most warnings remembered as logged before the memory is cleared.
const MAX_WARNED_KEYS: usize = 10_000;

const REPEATED_STEP_DOCS: &str = "https://workflow-sdk.dev/err/timeout-in-workflow";

/// What a delivery read of a run's log.
#[derive(Default)]
pub(crate) struct RunLog {
    /// The run's events, by ID, so the scan reads them in log order once
    /// each.
    events: BTreeMap<String, Seen>,
    /// The most events the World lets the run record.
    max_events: Option<u32>,
    run_id: String,
    workflow_name: String,
}

/// What the warnings read of an event.
struct Seen {
    kind: EventType,
    correlation_id: String,
    step_name: String,
    attempt: u32,
    /// The event creates its step: a step_created, or an inline step's
    /// first step_started.
    creates: bool,
}

impl RunLog {
    /// Reads the events and the event limit in a World call's result.
    pub(crate) fn observe(&mut self, result: &WorldResult) {
        match result {
            WorldResult::Events(page) => {
                page.data.iter().for_each(|event| self.add(event));
                self.limit(page.max_events);
            }
            WorldResult::Event(result) => {
                result.event.iter().for_each(|event| self.add(event));
                result.events.iter().for_each(|event| self.add(event));
                self.limit(result.max_events);
                if let Some(run) = &result.run {
                    self.workflow_name.clone_from(&run.workflow_name);
                }
            }
            WorldResult::EventBatch(batch) => {
                for result in batch.results.iter().flatten() {
                    result.event.iter().for_each(|event| self.add(event));
                    result.events.iter().for_each(|event| self.add(event));
                    self.limit(result.max_events);
                }
                batch.events.iter().for_each(|event| self.add(event));
            }
            WorldResult::Run(run) => self.workflow_name.clone_from(&run.workflow_name),
            _ => {}
        }
    }

    /// The number of the run's events the delivery read.
    pub(crate) fn count(&self) -> usize {
        self.events.len()
    }

    fn limit(&mut self, max_events: Option<u32>) {
        if max_events.is_some() {
            self.max_events = max_events;
        }
    }

    fn add(&mut self, event: &Event) {
        if self.run_id.is_empty() {
            self.run_id.clone_from(&event.run_id.0);
        } else if self.run_id != event.run_id.0 {
            return;
        }
        if self.events.contains_key(&event.event_id.0) {
            return;
        }
        let (step_name, attempt, creates) = match &event.kind {
            EventKind::StepCreated(data) => {
                if self.workflow_name.is_empty() {
                    self.workflow_name.clone_from(&data.workflow_name);
                }
                (data.step_name.clone(), 0, true)
            }
            EventKind::StepStarted(data) => (data.step_name.clone(), data.attempt, data.inline),
            EventKind::StepCompleted(data)
            | EventKind::StepFailed(data)
            | EventKind::StepRetrying(data) => (data.step_name.clone(), data.attempt, false),
            EventKind::RunCreated(data) => {
                self.workflow_name.clone_from(&data.workflow_name);
                (String::new(), 0, false)
            }
            _ => (String::new(), 0, false),
        };
        self.events.insert(
            event.event_id.0.clone(),
            Seen {
                kind: event.kind.event_type(),
                correlation_id: event.correlation_id.clone(),
                step_name,
                attempt,
                creates,
            },
        );
    }

    /// Logs the warnings the run's log calls for that this process has not
    /// logged yet. `workflow_name` names the run's workflow when the log
    /// did not.
    pub(crate) fn warn(&self, registry: &Registry, workflow_name: &str) {
        if self.run_id.is_empty() {
            return;
        }
        let workflow_name = if self.workflow_name.is_empty() {
            workflow_name
        } else {
            &self.workflow_name
        };
        self.warn_repeated_steps(workflow_name);
        self.warn_retry_exhaustion(registry, workflow_name);
        self.warn_event_limit(workflow_name);
    }

    /// Counts the times each step was run one after another, as the SDK's
    /// `maybeWarnRepeatedSteps` does: steps of one name that run
    /// concurrently count once.
    fn repeated_steps(&self) -> HashMap<&str, u32> {
        let mut counts: HashMap<&str, u32> = HashMap::new();
        let mut open_by_name: HashMap<&str, HashSet<&str>> = HashMap::new();
        let mut open: HashMap<&str, &str> = HashMap::new();
        let mut closed: HashSet<&str> = HashSet::new();
        for event in self.events.values() {
            let id = event.correlation_id.as_str();
            if id.is_empty() {
                continue;
            }
            if matches!(event.kind, EventType::StepCompleted | EventType::StepFailed) {
                if let Some(name) = open.remove(id) {
                    if let Some(set) = open_by_name.get_mut(name) {
                        set.remove(id);
                    }
                    closed.insert(id);
                }
                continue;
            }
            if !event.creates || open.contains_key(id) || closed.contains(id) {
                continue;
            }
            let name = event.step_name.as_str();
            let set = open_by_name.entry(name).or_default();
            if set.is_empty() {
                *counts.entry(name).or_default() += 1;
            }
            set.insert(id);
            open.insert(id, name);
        }
        counts
    }

    fn warn_repeated_steps(&self, workflow_name: &str) {
        let threshold = threshold(
            "WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD",
            REPEATED_STEP_THRESHOLD,
        );
        if threshold == 0 {
            return;
        }
        for (step_name, count) in self.repeated_steps() {
            let Some(milestone) = REPEATED_STEP_MULTIPLIERS
                .iter()
                .map(|multiplier| threshold.saturating_mul(*multiplier))
                .rfind(|milestone| count >= *milestone)
            else {
                continue;
            };
            if !claim(format!("repeated:{}:{step_name}:{milestone}", self.run_id)) {
                continue;
            }
            tracing::warn!(
                run_id = %self.run_id,
                workflow_name,
                step_name,
                step_count = count,
                event_count = self.count(),
                milestone,
                docs = REPEATED_STEP_DOCS,
                "Step \"{step_name}\" has run {count} times in this workflow run, which has {} events so far. \
                 If the workflow keeps repeating this step, check its loop for a missing stop condition or deadline: \
                 every step and sleep adds events to the run. See {REPEATED_STEP_DOCS} for a bounded polling loop. \
                 Set WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD to change when this warning is logged, or to 0 to turn it off.",
                self.count(),
            );
        }
    }

    /// Counts the steps of each name that failed after using every attempt,
    /// as the SDK's `scanRetryExhaustions` does: a step_failed that follows
    /// a retry and a new start, with its attempt past the step's retries.
    fn retry_exhaustions(&self, registry: &Registry) -> HashMap<String, u32> {
        let mut counts: HashMap<String, u32> = HashMap::new();
        let mut names: HashMap<&str, &str> = HashMap::new();
        let mut retried: HashSet<&str> = HashSet::new();
        let mut last: HashMap<&str, EventType> = HashMap::new();
        let mut starts: HashMap<&str, u32> = HashMap::new();
        for event in self.events.values() {
            let id = event.correlation_id.as_str();
            if id.is_empty() {
                continue;
            }
            if !event.step_name.is_empty() {
                names.entry(id).or_insert(event.step_name.as_str());
            }
            match event.kind {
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
                    let Some(name) = names.get(id) else {
                        continue;
                    };
                    let attempt = if event.attempt > 0 {
                        event.attempt
                    } else {
                        started
                    };
                    let used_every_attempt = registry.step_entry(name).is_none_or(|entry| {
                        attempt > entry.max_retries.unwrap_or(DEFAULT_MAX_RETRIES)
                    });
                    if used_every_attempt {
                        *counts.entry((*name).to_owned()).or_default() += 1;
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

    fn warn_retry_exhaustion(&self, registry: &Registry, workflow_name: &str) {
        let threshold = threshold(
            "WORKFLOW_RETRY_EXHAUSTION_WARNING_THRESHOLD",
            RETRY_EXHAUSTION_THRESHOLD,
        );
        if threshold == 0 {
            return;
        }
        for (step_name, count) in self.retry_exhaustions(registry) {
            if count < threshold || !claim(format!("retries:{}:{step_name}", self.run_id)) {
                continue;
            }
            let short_name = crate::telemetry::display_name(&step_name);
            tracing::warn!(
                run_id = %self.run_id,
                workflow_name,
                step_name = %step_name,
                retry_exhaustions = count,
                threshold,
                "Step \"{short_name}\" has run out of retries {count} times in this workflow run. \
                 If it fails with an error that retrying will not fix (bad input, a missing permission, a 4xx response), \
                 return a workflow::FatalError from the step so it fails on the first attempt instead of using every retry. \
                 Also check that the step is idempotent: every retry runs its body again.",
            );
        }
    }

    fn warn_event_limit(&self, workflow_name: &str) {
        let Some(limit) = self
            .max_events
            .filter(|limit| *limit > 0 && *limit < u32::MAX)
        else {
            return;
        };
        let count = self.count();
        let Some(milestone) = EVENT_LIMIT_FRACTIONS
            .iter()
            .copied()
            .rfind(|fraction| count as f64 >= (f64::from(limit) * fraction).ceil())
        else {
            return;
        };
        if !claim(format!("events:{}:{milestone}", self.run_id)) {
            return;
        }
        tracing::warn!(
            run_id = %self.run_id,
            workflow_name,
            event_count = count,
            max_events = limit,
            milestone,
            docs = "https://workflow-sdk.dev/err/max-events-exceeded",
            "Workflow run is approaching the per-run event limit ({count} of {limit} events, {}%). \
             The run will fail with MAX_EVENTS_EXCEEDED when it reaches the limit. \
             If this run keeps looping over the same steps, hooks or sleeps, check the loop for a missing stop condition or deadline \
             (see {REPEATED_STEP_DOCS}).",
            (milestone * 100.0).round(),
        );
    }
}

/// Reads a warning threshold from the environment variable `name`, or
/// `default` when it is unset or not a nonnegative integer.
fn threshold(name: &str, default: u32) -> u32 {
    let Ok(raw) = std::env::var(name) else {
        return default;
    };
    if raw.is_empty() {
        return default;
    }
    match raw.parse() {
        Ok(value) => value,
        Err(_) => {
            if claim(format!("env:{name}:{raw}")) {
                tracing::warn!(
                    raw = %raw,
                    default_value = default,
                    "Ignoring {name}: not a nonnegative integer; using default"
                );
            }
            default
        }
    }
}

/// Records a warning as logged, and reports whether it was not before.
fn claim(key: String) -> bool {
    static WARNED: Mutex<Option<HashSet<String>>> = Mutex::new(None);
    let mut warned = WARNED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let warned = warned.get_or_insert_with(HashSet::new);
    if warned.contains(&key) {
        return false;
    }
    if warned.len() >= MAX_WARNED_KEYS {
        warned.clear();
    }
    warned.insert(key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use workflow_sdk_rs_core::protocol::event::{StepCreatedData, StepResultData, StepStartedData};
    use workflow_sdk_rs_core::protocol::ids::{EventId, RunId};
    use workflow_sdk_rs_core::protocol::time::Timestamp;
    use workflow_sdk_rs_core::protocol::world::EventsPage;

    fn event(slot: u64, step: &str, kind: EventKind) -> Event {
        Event {
            run_id: RunId("wrun_1".into()),
            event_id: EventId::for_slot(slot),
            kind,
            correlation_id: step.to_owned(),
            created_at: Timestamp(0),
            occurred_at: None,
            resume_id: None,
            spec_version: 9,
            consumed_through: None,
        }
    }

    fn created(name: &str) -> EventKind {
        EventKind::StepCreated(StepCreatedData {
            step_name: name.into(),
            ..Default::default()
        })
    }

    fn result(name: &str, attempt: u32) -> StepResultData {
        StepResultData {
            step_name: name.into(),
            attempt,
            ..Default::default()
        }
    }

    fn log(events: Vec<Event>) -> RunLog {
        let mut log = RunLog::default();
        log.observe(&WorldResult::Events(EventsPage {
            data: events,
            max_events: Some(10),
            ..Default::default()
        }));
        log
    }

    #[test]
    fn concurrent_steps_count_once_and_sequential_ones_each() {
        let log = log(vec![
            event(1, "step_a", created("poll")),
            event(2, "step_b", created("poll")),
            event(3, "step_a", EventKind::StepCompleted(result("poll", 1))),
            event(4, "step_b", EventKind::StepCompleted(result("poll", 1))),
            event(5, "step_c", created("poll")),
            event(6, "step_c", EventKind::StepCompleted(result("poll", 1))),
            // A repeat of an event the log already gave counts once.
            event(5, "step_c", created("poll")),
        ]);
        assert_eq!(log.repeated_steps().get("poll"), Some(&2));
        assert_eq!(log.count(), 6);
    }

    #[test]
    fn exhausted_retries_are_counted_by_step() {
        let started = |attempt| {
            EventKind::StepStarted(StepStartedData {
                step_name: "flaky".into(),
                attempt,
                ..Default::default()
            })
        };
        let log = log(vec![
            event(1, "step_a", created("flaky")),
            event(2, "step_a", started(1)),
            event(3, "step_a", EventKind::StepRetrying(result("flaky", 1))),
            event(4, "step_a", started(2)),
            event(5, "step_a", EventKind::StepFailed(result("flaky", 4))),
            // A fatal failure on the first attempt used no retries.
            event(6, "step_b", created("flaky")),
            event(7, "step_b", started(1)),
            event(8, "step_b", EventKind::StepFailed(result("flaky", 1))),
        ]);
        let counts = log.retry_exhaustions(&Registry::new());
        assert_eq!(counts.get("flaky"), Some(&1));
    }

    #[test]
    fn warnings_are_claimed_once() {
        assert!(claim("test:once".into()));
        assert!(!claim("test:once".into()));
    }
}
