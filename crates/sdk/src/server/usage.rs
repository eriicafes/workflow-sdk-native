//! `analytics.usage.getRun`: what a run used, counted from its events and
//! streams through any World's client calls.

use ciborium::value::Value;
use workflow_native_core::protocol::client::{
    ClientCall, ClientResult, Pagination, ResolveData, RunRef, StreamsGetChunksInput,
};
use workflow_native_core::protocol::event::{Event, EventKind};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::world::{WorldCall, WorldError, WorldErrorCode, WorldResult};

use crate::wire::{Failure, int, map, rpc_sentinel, to_wire};
use crate::world::{World, world_error};

/// Counts a run's usage as the Workflow SDK's `RunUsageAggregates`.
pub(crate) async fn run_usage(world: &dyn World, run_id: &RunId) -> Result<Value, Failure> {
    let call = WorldCall::RunsGet {
        run_id: run_id.clone(),
    };
    let run = match world.call(call).await? {
        WorldResult::Run(run) => run,
        other => return Err(read_failed(unexpected("runs.get", &other))),
    };
    let mut counts = Counts::default();
    let mut cursor = None;
    loop {
        let call = WorldCall::EventsList(workflow_native_core::protocol::world::EventsListInput {
            run_id: run_id.clone(),
            pagination: Pagination {
                cursor: cursor.take(),
                ..Pagination::default()
            },
            resolve_data: ResolveData::All,
        });
        let page = match world.call(call).await.map_err(read_failed)? {
            WorldResult::Events(page) => page,
            other => return Err(read_failed(unexpected("events.list", &other))),
        };
        for event in &page.data {
            counts.add(event);
        }
        match page.cursor {
            Some(next) if page.has_more => cursor = Some(next),
            _ => break,
        }
    }
    let stream_bytes = stream_bytes(world, run_id).await?;
    Ok(map(vec![
        ("runId", Value::Text(run.run_id.0.clone())),
        ("status", to_wire(&run.status)),
        ("workflowName", Value::Text(run.workflow_name.clone())),
        ("eventGroups", counts.event_groups()),
        ("stepGroups", counts.step_groups()),
        ("hookGroups", counts.hook_groups(run_id)),
        ("streamBytes", int(stream_bytes as i64)),
        ("calls", map(vec![("wait", int(counts.waits.len() as i64))])),
        ("dataPurged", Value::Bool(run.expired_at.is_some())),
    ]))
}

/// The bytes written to a run's streams.
async fn stream_bytes(world: &dyn World, run_id: &RunId) -> Result<u64, Failure> {
    let call = ClientCall::StreamsList(RunRef {
        run_id: run_id.clone(),
    });
    let names = match world.client_call(call).await.map_err(read_failed)? {
        ClientResult::StreamNames(names) => names,
        _ => return Err(read_failed(unexpected_client("streams.list"))),
    };
    let mut total = 0;
    for name in names {
        let mut cursor = None;
        loop {
            let call = ClientCall::StreamsGetChunks(StreamsGetChunksInput {
                run_id: run_id.clone(),
                name: name.clone(),
                cursor: cursor.take(),
                ..StreamsGetChunksInput::default()
            });
            let page = match world.client_call(call).await.map_err(read_failed)? {
                ClientResult::StreamChunks(page) => page,
                _ => return Err(read_failed(unexpected_client("streams.getChunks"))),
            };
            total += page
                .data
                .iter()
                .map(|chunk| chunk.data.0.len() as u64)
                .sum::<u64>();
            match page.cursor {
                Some(next) if page.has_more && !next.is_empty() => cursor = Some(next),
                _ => break,
            }
        }
    }
    Ok(total)
}

/// The counts of a run's events.
#[derive(Default)]
struct Counts {
    /// Events other than steps', by type in the order first seen.
    types: Vec<(&'static str, u64, u64)>,
    /// Steps by correlation ID, in the order first seen.
    steps: Vec<(String, Step)>,
    /// Hooks by ID, in the order first seen, with their token.
    hooks: Vec<(String, Option<String>, u64)>,
    /// The distinct waits.
    waits: Vec<String>,
    /// The token of the run's start hook.
    start_token: Option<String>,
}

#[derive(Default)]
struct Step {
    name: Option<String>,
    events: u64,
    created: u64,
    started: u64,
    completed: u64,
    failed: u64,
    retries: u64,
    bytes: u64,
}

impl Counts {
    fn add(&mut self, event: &Event) {
        let bytes = payload_bytes(&event.kind);
        let kind = event.kind.event_type().as_str();
        let correlation = &event.correlation_id;
        if kind.starts_with("step_") {
            let index = match self.steps.iter().position(|(id, _)| id == correlation) {
                Some(index) => index,
                None => {
                    self.steps.push((correlation.clone(), Step::default()));
                    self.steps.len() - 1
                }
            };
            let step = &mut self.steps[index].1;
            if step.name.is_none() {
                step.name = step_name(&event.kind).map(str::to_owned);
            }
            step.events += 1;
            step.bytes += bytes;
            match &event.kind {
                EventKind::StepCreated(_) => step.created += 1,
                EventKind::StepStarted(_) => step.started += 1,
                EventKind::StepCompleted(_) => step.completed += 1,
                EventKind::StepFailed(_) => step.failed += 1,
                EventKind::StepRetrying(_) => step.retries += 1,
                _ => {}
            }
            return;
        }
        if kind.starts_with("hook_") && !correlation.is_empty() {
            let index = match self.hooks.iter().position(|(id, ..)| id == correlation) {
                Some(index) => index,
                None => {
                    self.hooks.push((correlation.clone(), None, 0));
                    self.hooks.len() - 1
                }
            };
            let hook = &mut self.hooks[index];
            let token = match &event.kind {
                EventKind::HookCreated(data) => Some(&data.token),
                EventKind::HookConflict(data) => Some(&data.token),
                _ => None,
            };
            if let Some(token) = token.filter(|token| !token.is_empty())
                && hook.1.is_none()
            {
                hook.1 = Some(token.clone());
            }
            hook.2 += 1;
        } else if kind.starts_with("wait_") && !correlation.is_empty() {
            if !self.waits.contains(correlation) {
                self.waits.push(correlation.clone());
            }
        } else if let EventKind::RunCreated(data) = &event.kind
            && self.start_token.is_none()
        {
            self.start_token = data
                .start_hook
                .as_ref()
                .map(|hook| hook.token.clone())
                .filter(|token| !token.is_empty());
        }
        match self.types.iter_mut().find(|(name, ..)| *name == kind) {
            Some(group) => {
                group.1 += 1;
                group.2 += bytes;
            }
            None => self.types.push((kind, 1, bytes)),
        }
    }

    fn event_groups(&self) -> Value {
        Value::Array(
            self.types
                .iter()
                .map(|(kind, events, bytes)| {
                    map(vec![
                        ("eventType", Value::Text((*kind).to_owned())),
                        ("events", int(*events as i64)),
                        ("bytes", int(*bytes as i64)),
                    ])
                })
                .collect(),
        )
    }

    fn step_groups(&self) -> Value {
        let mut groups: Vec<(Option<&str>, [u64; 9])> = Vec::new();
        for (_, step) in &self.steps {
            let name = step.name.as_deref();
            let index = match groups.iter().position(|(group, _)| *group == name) {
                Some(index) => index,
                None => {
                    groups.push((name, [0; 9]));
                    groups.len() - 1
                }
            };
            let counts = &mut groups[index].1;
            let restarts = step.retries.min(step.started.saturating_sub(1));
            for (count, add) in counts.iter_mut().zip([
                1,
                step.events,
                step.created,
                step.started,
                step.completed,
                step.failed,
                step.retries,
                restarts,
                step.bytes,
            ]) {
                *count += add;
            }
        }
        Value::Array(
            groups
                .into_iter()
                .map(|(name, counts)| {
                    let mut entries = vec![(
                        "stepName",
                        name.map_or(Value::Null, |name| Value::Text(name.to_owned())),
                    )];
                    for (key, count) in [
                        "steps",
                        "events",
                        "created",
                        "started",
                        "completed",
                        "failed",
                        "retries",
                        "restarts",
                        "bytes",
                    ]
                    .into_iter()
                    .zip(counts)
                    {
                        entries.push((key, int(count as i64)));
                    }
                    map(entries)
                })
                .collect(),
        )
    }

    fn hook_groups(&self, run_id: &RunId) -> Value {
        let start_hook = format!(
            "hook_{}",
            run_id.0.strip_prefix("wrun_").unwrap_or(&run_id.0)
        );
        Value::Array(
            self.hooks
                .iter()
                .map(|(id, token, events)| {
                    let token = match token {
                        None if *id == start_hook => self.start_token.clone(),
                        token => token.clone(),
                    };
                    map(vec![
                        ("hookId", Value::Text(id.clone())),
                        ("token", token.map_or(Value::Null, Value::Text)),
                        ("events", int(*events as i64)),
                    ])
                })
                .collect(),
        )
    }
}

/// The bytes of the payloads an event carries.
fn payload_bytes(kind: &EventKind) -> u64 {
    let len = |payload: Option<&workflow_native_core::protocol::payload::Payload>| {
        payload.map_or(0, |payload| payload.0.len() as u64)
    };
    match kind {
        EventKind::RunCreated(data) | EventKind::RunStarted(Some(data)) => {
            len(Some(&data.input))
                + len(data
                    .start_hook
                    .as_ref()
                    .and_then(|hook| hook.metadata.as_ref()))
        }
        EventKind::RunCompleted(data) => len(data.output.as_ref()),
        EventKind::RunFailed(data) => len(data.error.as_ref()),
        EventKind::StepCreated(data) => len(Some(&data.input)),
        EventKind::StepStarted(data) => len(data.input.as_ref()),
        EventKind::StepCompleted(data) => len(data.result.as_ref()),
        EventKind::StepFailed(data) | EventKind::StepRetrying(data) => len(data.error.as_ref()),
        EventKind::HookCreated(data) => len(data.metadata.as_ref()),
        EventKind::HookReceived(data) => len(data.payload.as_ref()),
        _ => 0,
    }
}

/// The step name a step event carries.
fn step_name(kind: &EventKind) -> Option<&str> {
    let name = match kind {
        EventKind::StepCreated(data) => &data.step_name,
        EventKind::StepStarted(data) => &data.step_name,
        EventKind::StepCompleted(data)
        | EventKind::StepFailed(data)
        | EventKind::StepRetrying(data) => &data.step_name,
        _ => return None,
    };
    (!name.is_empty()).then_some(name.as_str())
}

/// A read that failed: `usage_unavailable` for a World that cannot serve
/// it, and `usage_read_failed`, with the error's own sentinel, otherwise.
fn read_failed(error: WorldError) -> Failure {
    if error.sentinel == "run_not_found" {
        return Failure::from(error);
    }
    if error.code == WorldErrorCode::Unimplemented {
        return Failure::from(WorldError {
            sentinel: "usage_unavailable".into(),
            ..world_error(
                WorldErrorCode::Unimplemented,
                format!("workflow: run usage is not available: {}", error.message),
            )
        });
    }
    let also = KNOWN
        .iter()
        .copied()
        .filter(|known| *known == rpc_sentinel(&error.sentinel))
        .collect();
    Failure {
        error: Box::new(WorldError {
            sentinel: "usage_read_failed".into(),
            ..world_error(
                WorldErrorCode::Internal,
                format!("workflow: run usage could not be read: {}", error.message),
            )
        }),
        details: None,
        also,
    }
}

/// The sentinels a failed read may also be.
const KNOWN: [&str; 5] = [
    "stream_expired",
    "throttled",
    "cancelled",
    "deadline_exceeded",
    "corrupted_event_log",
];

fn unexpected(method: &str, result: &WorldResult) -> WorldError {
    world_error(
        WorldErrorCode::Internal,
        format!("{method} answered {result:?}"),
    )
}

fn unexpected_client(method: &str) -> WorldError {
    world_error(
        WorldErrorCode::Internal,
        format!("{method} answered another result"),
    )
}
