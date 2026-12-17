//! Step deliveries.
//!
//! A step delivery runs one attempt of one step by its registered name,
//! without replaying the workflow, as the Workflow SDK's step handler does.
//! It reads the run and its log, decides from the log what the delivery may
//! do, writes `step_started`, has the SDK run the step, writes the outcome,
//! and queues a flow to consume it. Every write is out-of-band.

use crate::delivery::{Action, call_failed, iso_8601, redeliver_after, retry, wake_message};
use crate::devalue::Spliceable;
use crate::envelope::{self, Compression, Encryption, Entropy, RunKeys};
use crate::error::ErrorRecord;
use crate::protocol::entities::Run;
use crate::protocol::event::{Event, EventKind, NewEvent, StepResultData, StepStartedData};
use crate::protocol::ids::StepId;
use crate::protocol::payload::{EncodedValue, Payload};
use crate::protocol::status::Status;
use crate::protocol::time::Timestamp;
use crate::protocol::worker::{
    DeliveryOutcome, DeliveryStart, RunInfo, StepInvocation, StepOutcome,
};
use crate::protocol::world::{
    EventsCreateInput, EventsCreateOptions, EventsListInput, WorldCall, WorldError, WorldResult,
};

/// Retries after a step's first attempt when its registration names none.
pub const DEFAULT_MAX_RETRIES: u32 = 3;
/// The most deliveries of a message.
pub const MAX_DELIVERIES: u32 = 48;
/// How long a step message delivered past the most deliveries may show no
/// activity in the log before its step is failed.
pub const STALL_WINDOW: i64 = 60 * 60 * 1000;
/// How long after a failed attempt its retry is due, when the error named no
/// time.
pub const DEFAULT_RETRY_DELAY: i64 = 1000;
/// The spec version from which a run's payloads are compressed.
const SPEC_VERSION_COMPRESSION: u32 = 5;
const DAY: i64 = 24 * 60 * 60 * 1000;
/// How long a queue keeps the message of a step with retries, and of one
/// without.
const RETENTION_WITH_RETRIES: i64 = 7 * DAY;
const RETENTION_WITHOUT_RETRIES: i64 = DAY;
/// How long before its message expires a retry may still be due.
const RETRY_EXPIRY_SLACK: i64 = 30 * 60 * 1000;

/// The machine of one step delivery.
pub(crate) struct StepDelivery {
    start: DeliveryStart,
    step_id: StepId,
    step_name: String,
    max_retries: u32,
    registered: bool,
    entropy: Entropy,
    run: Option<Run>,
    keys: Option<RunKeys>,
    events: Vec<Event>,
    state: State,
}

enum State {
    /// Waiting for `runs.get`.
    ReadRun,
    /// Waiting for a page of the log, and on the first page for the run's key.
    ReadLog { first: bool },
    /// Waiting for `step_started`.
    Start {
        attempt: u32,
        first_started_at: Option<Timestamp>,
        input: EncodedValue,
    },
    /// Waiting for the SDK to run the step.
    Running { attempt: u32 },
    /// Waiting for the outcome's event; then wake the flow and end with
    /// `then`.
    Outcome { then: DeliveryOutcome },
    /// Waiting for the flow message; then end with `then`.
    Wake { then: DeliveryOutcome },
}

/// What the log says a delivery may do.
enum Decision {
    Ack,
    Wake,
    Redeliver(i64),
    Fail {
        attempt: u32,
        error: ErrorRecord,
    },
    Run {
        attempt: u32,
        first_started_at: Option<Timestamp>,
    },
}

impl StepDelivery {
    /// Starts the machine; the message has a step ID.
    pub(crate) fn start(start: DeliveryStart) -> Result<(Self, Action), String> {
        let step_id = start
            .message
            .step_id
            .clone()
            .expect("a step delivery's message has a step ID");
        let seed: [u8; 32] = start.entropy.0.as_slice().try_into().map_err(|_| {
            format!(
                "the host's entropy is {} bytes, not 32",
                start.entropy.0.len()
            )
        })?;
        let step_name = start.message.step_name.clone();
        let registration = start
            .registry
            .steps
            .iter()
            .find(|step| step.name == step_name);
        let machine = StepDelivery {
            step_id,
            max_retries: registration
                .and_then(|step| step.max_retries)
                .unwrap_or(DEFAULT_MAX_RETRIES),
            registered: registration.is_some(),
            step_name,
            entropy: Entropy::new(seed),
            run: None,
            keys: None,
            events: Vec::new(),
            state: State::ReadRun,
            start,
        };
        let call = WorldCall::RunsGet {
            run_id: machine.start.message.run_id.clone(),
        };
        Ok((machine, Action::Effects(vec![call])))
    }

    /// Takes the results of the effects the machine asked for, in order.
    pub(crate) fn on_effects(
        &mut self,
        now: Timestamp,
        results: Vec<Result<WorldResult, WorldError>>,
    ) -> Action {
        let mut results = results.into_iter();
        match std::mem::replace(&mut self.state, State::ReadRun) {
            State::ReadRun => match results.next() {
                Some(Ok(WorldResult::Run(run))) => {
                    if run.status != Status::Running {
                        return Action::Done(DeliveryOutcome::Ack);
                    }
                    let calls = vec![
                        self.list_events(None),
                        WorldCall::EncryptionKey {
                            run_id: run.run_id.clone(),
                            deployment_id: run.deployment_id.clone(),
                        },
                    ];
                    self.run = Some(*run);
                    self.state = State::ReadLog { first: true };
                    Action::Effects(calls)
                }
                Some(Err(error)) => retry(call_failed("runs.get", &error)),
                _ => retry("runs.get returned no run"),
            },
            State::ReadLog { first } => {
                let page = match results.next() {
                    Some(Ok(WorldResult::Events(page))) => page,
                    Some(Err(error)) => return retry(call_failed("events.list", &error)),
                    _ => return retry("events.list returned no events"),
                };
                if first {
                    match results.next() {
                        Some(Ok(WorldResult::EncryptionKey(key))) => match key {
                            None => {}
                            Some(Payload(key)) => match <[u8; 32]>::try_from(key.as_slice()) {
                                Ok(key) => self.keys = Some(RunKeys::new(&key)),
                                Err(_) => {
                                    return retry(format!(
                                        "the run's key is {} bytes, not 32",
                                        key.len()
                                    ));
                                }
                            },
                        },
                        Some(Err(error)) => {
                            return retry(call_failed("runs.encryptionKey", &error));
                        }
                        _ => return retry("runs.encryptionKey returned no key"),
                    }
                }
                self.events.extend(page.data);
                if let Some(cursor) = page.cursor {
                    self.state = State::ReadLog { first: false };
                    return Action::Effects(vec![self.list_events(Some(cursor))]);
                }
                self.decide(now)
            }
            State::Start {
                attempt,
                first_started_at,
                input,
            } => match results.next() {
                Some(Ok(WorldResult::Event(result))) => {
                    let run = self.run.as_ref().expect("the run was read");
                    self.state = State::Running { attempt };
                    Action::RunStep(StepInvocation {
                        run: RunInfo {
                            run_id: run.run_id.clone(),
                            workflow_name: run.workflow_name.clone(),
                            deployment_id: run.deployment_id.clone(),
                            created_at: run.created_at,
                        },
                        step_id: self.step_id.clone(),
                        step_name: self.step_name.clone(),
                        input,
                        attempt,
                        max_attempts: self.max_retries + 1,
                        started_at: first_started_at.unwrap_or(result.event.created_at),
                        inline: false,
                    })
                }
                Some(Err(error)) => match error.sentinel.as_str() {
                    "throttled" | "too_early" => {
                        redeliver_after(error.retry_after.map_or(1000, |after| after.0 as i64))
                    }
                    "run_expired" => Action::Done(DeliveryOutcome::Ack),
                    _ => retry(call_failed("events.create", &error)),
                },
                _ => retry("events.create returned no event"),
            },
            State::Running { .. } => unreachable!("a running step waits for the SDK"),
            State::Outcome { then } => match results.next() {
                Some(Ok(_)) => self.wake(then),
                Some(Err(error)) if error.sentinel == "run_expired" => {
                    Action::Done(DeliveryOutcome::Ack)
                }
                Some(Err(error)) => retry(call_failed("events.create", &error)),
                None => retry("events.create returned nothing"),
            },
            State::Wake { then } => match results.next() {
                Some(Ok(_)) => Action::Done(then),
                Some(Err(error)) => retry(call_failed("queue.queue", &error)),
                None => retry("queue.queue returned nothing"),
            },
        }
    }

    /// Takes the outcome of the attempt the SDK ran.
    pub(crate) fn on_step(&mut self, now: Timestamp, outcome: StepOutcome) -> Action {
        let State::Running { attempt } = self.state else {
            unreachable!("only a running step completes");
        };
        match outcome {
            StepOutcome::Completed { output } => {
                let result = self.wrap(&output.0);
                let run = self.run.as_ref().expect("the run was read");
                let data = StepResultData {
                    step_name: self.step_name.clone(),
                    workflow_name: run.workflow_name.clone(),
                    result: Some(result),
                    ..Default::default()
                };
                self.write_outcome(EventKind::StepCompleted(data), false, DeliveryOutcome::Ack)
            }
            StepOutcome::Failed {
                error,
                message,
                fatal,
                retry_after,
            } => {
                if fatal {
                    let error = self.wrap(&error.0);
                    return self.write_failure(attempt, error, true);
                }
                let retries = self.max_retries;
                if attempt > retries {
                    let message = format!(
                        "Step \"{}\" failed after {retries} {}: {message}",
                        self.step_name,
                        if retries == 1 { "retry" } else { "retries" }
                    );
                    return self.write_wrapped_failure(attempt, message, &error);
                }
                let retry_at = retry_after.unwrap_or(Timestamp(now.0 + DEFAULT_RETRY_DELAY));
                if self.retry_outlives_message(retry_at) {
                    let message = format!(
                        "Step \"{}\" could not be retried: its next attempt at {} is past the retention of its queue message: {message}",
                        self.step_name,
                        iso_8601(retry_at)
                    );
                    return self.write_wrapped_failure(attempt, message, &error);
                }
                let error = self.wrap(&error.0);
                let data = StepResultData {
                    step_name: self.step_name.clone(),
                    attempt,
                    error: Some(error),
                    retry_after: Some(retry_at),
                    ..Default::default()
                };
                let redeliver = match redeliver_after(retry_at.0 - now.0) {
                    Action::Done(outcome) => outcome,
                    _ => unreachable!("redeliver_after ends the delivery"),
                };
                self.write_outcome(EventKind::StepRetrying(data), false, redeliver)
            }
        }
    }

    /// Decides from the log what the delivery does, as the Workflow SDK's
    /// step handler does.
    fn decide(&mut self, now: Timestamp) -> Action {
        match self.decision(now) {
            Decision::Ack => Action::Done(DeliveryOutcome::Ack),
            Decision::Wake => self.wake(DeliveryOutcome::Ack),
            Decision::Redeliver(after) => redeliver_after(after),
            Decision::Fail { attempt, error } => {
                let error = self.wrap(error.to_devalue().as_bytes());
                self.write_failure(attempt, error, false)
            }
            Decision::Run {
                attempt,
                first_started_at,
            } => self.begin(attempt, first_started_at),
        }
    }

    fn decision(&self, now: Timestamp) -> Decision {
        let mut starts = 0u32;
        let mut first_started_at = None;
        let mut last_started_at = None;
        let mut pending_retry = None;
        for event in &self.events {
            if matches!(
                event.kind,
                EventKind::RunCompleted(_) | EventKind::RunFailed(_) | EventKind::RunCancelled(_)
            ) {
                return Decision::Ack;
            }
            if event.correlation_id != self.step_id.0 {
                continue;
            }
            match &event.kind {
                EventKind::StepCompleted(_) | EventKind::StepFailed(_) => return Decision::Wake,
                EventKind::StepStarted(_) => {
                    starts += 1;
                    first_started_at.get_or_insert(event.created_at);
                    last_started_at = Some(event.created_at);
                    pending_retry = None;
                }
                EventKind::StepRetrying(data) => pending_retry = Some(data.retry_after),
                _ => {}
            }
        }
        if let Some(Some(retry_at)) = pending_retry {
            if retry_at > now {
                return Decision::Redeliver(retry_at.0 - now.0);
            }
        }
        let attempt = starts + 1;
        let retries = self.max_retries;
        if attempt > retries + 1 {
            let mut message = format!(
                "Step \"{}\" exceeded max retries ({retries} {})",
                self.step_name,
                if retries == 1 { "retry" } else { "retries" }
            );
            if let Some(started_at) = last_started_at {
                message.push_str(&format!(
                    ": attempt {} started at {} and never recorded a result. The invocation running it likely crashed, ran out of memory, hit its timeout, or was stopped before it could record the result. Check that invocation's logs for the cause.",
                    attempt - 1,
                    iso_8601(started_at)
                ));
            }
            return Decision::Fail {
                attempt,
                error: ErrorRecord::typed("FatalError", message),
            };
        }
        let deliveries = self
            .start
            .message
            .delivery
            .as_ref()
            .map_or(0, |delivery| delivery.attempt);
        let max_deliveries = self
            .start
            .limits
            .max_deliveries
            .map_or(MAX_DELIVERIES, |limit| limit.clamp(1, MAX_DELIVERIES));
        if deliveries > max_deliveries && self.stalled(now) {
            let message = format!(
                "Step \"{}\" failed with MAX_DELIVERIES_EXCEEDED: its queue message was delivered {deliveries} times (more than {max_deliveries}) without the step starting",
                self.step_name
            );
            return Decision::Fail {
                attempt,
                error: ErrorRecord::typed("FatalError", message),
            };
        }
        Decision::Run {
            attempt,
            first_started_at,
        }
    }

    /// Reports that none of the step's events, and no pending retry, falls
    /// within the stall window before `now`.
    fn stalled(&self, now: Timestamp) -> bool {
        let mut last = None;
        for event in self.step_events() {
            let time = match &event.kind {
                EventKind::StepCreated(_) | EventKind::StepStarted(_) => event.created_at,
                EventKind::StepRetrying(data) => data
                    .retry_after
                    .map_or(event.created_at, |at| at.max(event.created_at)),
                _ => continue,
            };
            last = last.max(Some(time));
        }
        last.is_none_or(|last| last.0 < now.0 - STALL_WINDOW)
    }

    /// Writes `step_started` for an attempt the log lets the delivery run.
    fn begin(&mut self, attempt: u32, first_started_at: Option<Timestamp>) -> Action {
        // The step's input, from the event that created it: its step_created,
        // or an inline step's first step_started.
        let creation = self.step_events().find_map(|event| match &event.kind {
            EventKind::StepCreated(data) => Some((data.input.clone(), Some(event.created_at))),
            EventKind::StepStarted(StepStartedData {
                input: Some(input), ..
            }) => Some((input.clone(), None)),
            _ => None,
        });
        let Some((input, created_at)) = creation else {
            return retry(format!(
                "step {} of run {} has no creation event",
                self.step_id.0, self.start.message.run_id.0
            ));
        };
        if !self.registered {
            let message = format!(
                "Step \"{}\" is not registered in the current deployment. This usually indicates a build or bundling issue that caused the step to not be included in the deployment.",
                self.step_name
            );
            let error = self.wrap(
                ErrorRecord::typed("FatalError", message)
                    .to_devalue()
                    .as_bytes(),
            );
            return self.write_failure(attempt, error, false);
        }
        let input = match envelope::open(&input.0, self.keys.as_ref()) {
            Ok(text) => EncodedValue(text),
            Err(error) => return retry(format!("step {}'s input: {error}", self.step_id.0)),
        };
        let step_created_at = if attempt == 1 {
            self.start.message.step_created_at.or(created_at)
        } else {
            None
        };
        let event = self.new_event(EventKind::StepStarted(StepStartedData {
            step_name: self.step_name.clone(),
            attempt,
            ..Default::default()
        }));
        self.state = State::Start {
            attempt,
            first_started_at,
            input,
        };
        Action::Effects(vec![self.create_event(
            event,
            EventsCreateOptions {
                step_created_at,
                ..Default::default()
            },
        )])
    }

    /// Writes a `step_failed` whose error is the core's own, with the step's
    /// error as its cause.
    fn write_wrapped_failure(
        &mut self,
        attempt: u32,
        message: String,
        error: &EncodedValue,
    ) -> Action {
        let mut record = ErrorRecord::typed("FatalError", message);
        if let Ok(cause) = Spliceable::parse(&error.0) {
            record = record.with_encoded_cause(cause);
        }
        let error = self.wrap(record.to_devalue().as_bytes());
        self.write_failure(attempt, error, true)
    }

    fn write_failure(&mut self, attempt: u32, error: Payload, after_step_body: bool) -> Action {
        let run = self.run.as_ref().expect("the run was read");
        let data = StepResultData {
            step_name: self.step_name.clone(),
            workflow_name: run.workflow_name.clone(),
            attempt,
            error: Some(error),
            ..Default::default()
        };
        self.write_outcome(
            EventKind::StepFailed(data),
            after_step_body,
            DeliveryOutcome::Ack,
        )
    }

    fn write_outcome(
        &mut self,
        kind: EventKind,
        after_step_body: bool,
        then: DeliveryOutcome,
    ) -> Action {
        let event = self.new_event(kind);
        self.state = State::Outcome { then };
        Action::Effects(vec![self.create_event(
            event,
            EventsCreateOptions {
                after_step_body,
                ..Default::default()
            },
        )])
    }

    /// Queues a flow to consume what the delivery recorded, then ends with
    /// `then`.
    fn wake(&mut self, then: DeliveryOutcome) -> Action {
        let run = self.run.as_ref().expect("the run was read");
        let call = WorldCall::Queue(wake_message(run));
        self.state = State::Wake { then };
        Action::Effects(vec![call])
    }

    /// Reports that a retry at `retry_at` would be due after the step's
    /// queue message expires.
    fn retry_outlives_message(&self, retry_at: Timestamp) -> bool {
        let Some(created_at) = self
            .start
            .message
            .delivery
            .as_ref()
            .and_then(|delivery| delivery.created_at)
        else {
            return false;
        };
        let retention = if self.max_retries > 0 {
            RETENTION_WITH_RETRIES
        } else {
            RETENTION_WITHOUT_RETRIES
        };
        retry_at.0 > created_at.0 + retention - RETRY_EXPIRY_SLACK
    }

    /// Wraps devalue text in the run's envelope.
    fn wrap(&mut self, text: &[u8]) -> Payload {
        let run = self.run.as_ref().expect("the run was read");
        let compression = if run.spec_version >= SPEC_VERSION_COMPRESSION {
            Compression::Zstd
        } else {
            Compression::None
        };
        let encryption = self.keys.as_ref().map_or(Encryption::None, Encryption::Run);
        Payload(envelope::wrap(
            text,
            compression,
            encryption,
            &mut self.entropy,
        ))
    }

    fn step_events(&self) -> impl Iterator<Item = &Event> {
        self.events
            .iter()
            .filter(|event| event.correlation_id == self.step_id.0)
    }

    fn list_events(&self, cursor: Option<String>) -> WorldCall {
        WorldCall::EventsList(EventsListInput {
            run_id: self.start.message.run_id.clone(),
            cursor,
            limit: None,
        })
    }

    fn new_event(&self, kind: EventKind) -> NewEvent {
        NewEvent {
            kind,
            correlation_id: self.step_id.0.clone(),
            occurred_at: None,
            spec_version: crate::protocol::SPEC_VERSION,
        }
    }

    fn create_event(&self, event: NewEvent, options: EventsCreateOptions) -> WorldCall {
        WorldCall::EventsCreate(EventsCreateInput {
            run_id: self.start.message.run_id.clone(),
            event,
            options,
        })
    }
}
