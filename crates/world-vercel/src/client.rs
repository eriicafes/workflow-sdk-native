//! The client calls of Vercel's World: the reads and admin writes of
//! `@workflow/world-vercel`'s `runs`, `steps`, `events`, `hooks`, `streams`
//! and `analytics`, over the same HTTP wire.
//!
//! A [`ClientOperation`] answers one [`ClientCall`] as an [`Operation`]
//! answers a World call: it starts with a request, and the host feeds it
//! the outcome of each request until it is done, sleeping when it asks to.
//! Reads retry server failures and lost connections as the SDK's HTTP agent
//! does, and a read of a run's whole event log waits out throttling; writes
//! are not retried.
//!
//! `streams.getChunks` answers at once: Vercel's World does not hold a read
//! open, so a reader that asked to wait reads again. It reads from the
//! start or after a cursor only.
//!
//! [`Operation`]: crate::Operation

use std::collections::BTreeSet;

use ciborium::value::Value;
use serde::Serialize;
use serde::de::DeserializeOwned;
use workflow_native_protocol::client::{
    AnalyticsAttributesListInput, AnalyticsRunsListInput, ClientCall, ClientResult,
    DeleteDataResult, DeleteRunDataResult, EventLogSnapshot, EventsPage, Page, Pagination,
    ResolveData, StreamChunksPage, StreamInfo,
};
use workflow_native_protocol::entities::{Hook, Run, Step as StepRecord};
use workflow_native_protocol::event::Event;
use workflow_native_protocol::ids::RunId;
use workflow_native_protocol::time::{Millis, Timestamp};
use workflow_native_protocol::world::WorldError;

use crate::errors::{self, refusal};
use crate::time::format_iso;
use crate::wire::{self, field, normalize, set_field, take_field, uint};
use crate::{
    Config, Method, Outcome, Request, Response, Step, body_value, component, entity, form,
    hook_entity, is_frames, read_frames, snapshot_headers,
};

/// The most run IDs one `runs.deleteDataMany` takes.
const DELETE_RUNS_DATA_MAX_RUN_IDS: usize = 100;

/// The largest page of the analytics lists that span runs.
const ANALYTICS_PAGE_LIMIT: u32 = 100;

/// The largest page of the analytics lists of one run.
const ANALYTICS_RUN_SCOPED_PAGE_LIMIT: u32 = 1000;

/// The most events one `analytics.events.getMany` reads.
const ANALYTICS_EVENTS_GET_MANY_LIMIT: usize = 100;

/// The most attribute pairs `analytics.runs.list` filters by.
const ANALYTICS_MAX_ATTRIBUTE_FILTERS: usize = 8;

/// The longest attribute key, in characters.
const ATTRIBUTE_KEY_MAX_LENGTH: usize = 256;

/// The longest attribute value, in UTF-8 bytes.
const ATTRIBUTE_VALUE_MAX_BYTES: usize = 256;

/// The most times a cut read of a whole event log resumes.
const MAX_PARTIAL_STREAM_RETRIES: u32 = 2;

/// One client call in progress.
pub struct ClientOperation {
    config: Config,
    call: Call,
    /// Retries of a read after a server failure or a lost connection.
    retries: u32,
    /// Time spent waiting out throttling.
    throttled: u64,
}

enum Call {
    /// Answered before sending.
    Refused(WorldError),
    /// One request and its response.
    Request {
        method: Method,
        path: String,
        body: Option<Value>,
        read: Read,
    },
    /// `runs.list`: the page, then each run's in-band count.
    Runs {
        path: String,
        strip: bool,
        listed: Option<ListedRuns>,
    },
    /// `events.list` and `events.listByCorrelationId`.
    Events(Box<EventsRead>),
}

/// A page of runs whose in-band counts are being read.
struct ListedRuns {
    runs: Vec<Value>,
    cursor: Option<String>,
    has_more: bool,
    counted: Vec<Run>,
}

/// A read of event frames.
struct EventsRead {
    run_id: RunId,
    /// The query before the cursor.
    head: Vec<(&'static str, String)>,
    /// The query after the cursor.
    tail: Vec<(&'static str, String)>,
    /// `/v4/runs/{id}/events` or `/v4/events`.
    path: String,
    /// The cursor the caller asked for.
    cursor: Option<String>,
    /// Lists one correlation ID's events, which the World may answer across
    /// runs.
    correlated: bool,
    /// Reads the whole log: no limit.
    full_log: bool,
    strip: bool,
    /// Events of a cut read kept across resumes, and where it resumes.
    events: Vec<Event>,
    resumed: Option<String>,
    resumes: u32,
}

/// What a single request's response is read as.
enum Read {
    Attributes(RunId),
    DeleteData(Vec<RunId>),
    Step { strip: bool },
    Steps { strip: bool },
    Hook { strip: bool },
    Hooks { strip: bool },
    Close,
    Chunks,
    Info,
    Names,
    AnalyticsRun,
    AnalyticsRuns,
    AnalyticsAttributes,
    AnalyticsStep,
    AnalyticsSteps,
    AnalyticsEvent,
    AnalyticsEventsByIds,
    AnalyticsEvents,
    AnalyticsHook,
    AnalyticsHooks,
    AnalyticsWait,
    AnalyticsWaits,
}

/// What a response came to.
enum Handled {
    Done(Result<ClientResult, WorldError>),
    /// Send the next request at once.
    Next,
    /// A failure the call may retry.
    Fault(Fault),
}

/// A failed attempt.
struct Fault {
    error: WorldError,
    status: Option<u16>,
    /// `Retry-After` in seconds.
    retry_after: Option<f64>,
}

impl ClientOperation {
    /// Prepares a client call.
    pub fn new(config: &Config, call: ClientCall) -> Self {
        let call = match prepare(call) {
            Ok(call) => call,
            Err(error) => Call::Refused(error),
        };
        Self {
            config: config.clone(),
            call,
            retries: 0,
            throttled: 0,
        }
    }

    /// Starts the call.
    pub fn start(&mut self, now: Timestamp) -> Step<ClientResult> {
        if let Call::Refused(error) = &self.call {
            return Step::Done(Err(error.clone()));
        }
        self.send(now)
    }

    /// Takes the outcome of the request the last step sent.
    pub fn receive(&mut self, now: Timestamp, outcome: impl Into<Outcome>) -> Step<ClientResult> {
        let handled = match outcome.into() {
            Outcome::Failed(failure) => Handled::Fault(Fault {
                error: errors::failure(failure.kind, &failure.message),
                status: None,
                retry_after: None,
            }),
            Outcome::Response(response) => self.handle(now, &response),
        };
        match handled {
            Handled::Done(result) => Step::Done(result),
            Handled::Next => {
                self.retries = 0;
                self.send(now)
            }
            Handled::Fault(fault) => match self.decide(now, &fault) {
                Some(wait) => Step::Sleep(Millis(wait)),
                None => Step::Done(Err(fault.error)),
            },
        }
    }

    /// Resumes after a [`Step::Sleep`].
    pub fn wake(&mut self, now: Timestamp) -> Step<ClientResult> {
        self.send(now)
    }

    /// The request the call needs now.
    fn send(&self, now: Timestamp) -> Step<ClientResult> {
        let base = &self.config.base_url;
        let mut headers = self.config.headers.clone();
        let (method, url, body) = match &self.call {
            Call::Refused(_) => unreachable!("answered at start"),
            Call::Request {
                method,
                path,
                body,
                read,
            } => {
                match read {
                    Read::Close => headers.push(("X-Stream-Done".into(), "true".into())),
                    Read::Names => {}
                    _ => headers.push(("Accept".into(), "application/cbor".into())),
                }
                let mut bytes = Vec::new();
                if let Some(body) = body {
                    headers.push(("Content-Type".into(), "application/cbor".into()));
                    wire::encode(body, &mut bytes);
                }
                (*method, format!("{base}{path}"), bytes)
            }
            Call::Runs { path, listed, .. } => match listed {
                None => {
                    headers.push(("Accept".into(), "application/cbor".into()));
                    (Method::Get, format!("{base}{path}"), Vec::new())
                }
                Some(listed) => {
                    // The next run's in-band count, from the snapshot of a
                    // one-event read.
                    let run = field(&listed.runs[listed.counted.len()], "runId")
                        .and_then(Value::as_text)
                        .unwrap_or_default();
                    let url = format!(
                        "{base}/{}/runs/{}/events?limit=1&sortOrder=asc&remoteRefBehavior=lazy",
                        Config::route(self.config.spec_version),
                        component(run)
                    );
                    (Method::Get, url, Vec::new())
                }
            },
            Call::Events(read) => {
                let cursor = read
                    .resumed
                    .clone()
                    .or_else(|| read.cursor.clone())
                    .filter(|cursor| !cursor.is_empty());
                let query: Vec<String> = read
                    .head
                    .iter()
                    .cloned()
                    .chain(cursor.map(|cursor| ("cursor", cursor)))
                    .chain(read.tail.iter().cloned())
                    .map(|(name, value)| format!("{name}={}", form(&value)))
                    .collect();
                (
                    Method::Get,
                    format!("{base}{}?{}", read.path, query.join("&")),
                    Vec::new(),
                )
            }
        };
        headers.push(("X-Request-Time".into(), now.0.to_string()));
        Step::Send(Request {
            method,
            url,
            headers,
            body,
        })
    }

    /// Reads a response.
    fn handle(&mut self, now: Timestamp, response: &Response) -> Handled {
        let ok = (200..300).contains(&response.status);
        match &mut self.call {
            Call::Refused(_) => unreachable!("answered at start"),
            Call::Request { read, .. } => {
                if !ok {
                    return Handled::Fault(refused(read, response, now));
                }
                match read_response(read, response) {
                    Ok(result) => Handled::Done(Ok(result)),
                    Err(error) => Handled::Done(Err(error)),
                }
            }
            Call::Runs {
                listed: listed @ None,
                ..
            } => {
                if !ok {
                    return Handled::Fault(fault(response, "GET /v2/runs", now));
                }
                let page = match body_value(response) {
                    Ok(page) => page,
                    Err(error) => return Handled::Done(Err(error)),
                };
                let (runs, cursor, has_more) = match page_parts(page) {
                    Ok(parts) => parts,
                    Err(error) => return Handled::Done(Err(error)),
                };
                if runs.is_empty() {
                    return Handled::Done(Ok(ClientResult::Runs(Page {
                        data: Vec::new(),
                        cursor,
                        has_more,
                        page_info: None,
                    })));
                }
                *listed = Some(ListedRuns {
                    runs,
                    cursor,
                    has_more,
                    counted: Vec::new(),
                });
                Handled::Next
            }
            Call::Runs {
                strip,
                listed: Some(listed),
                ..
            } => {
                if !ok {
                    return Handled::Fault(fault(response, "v4 listEvents", now));
                }
                let count = in_band_count(response);
                let mut run = normalize(listed.runs[listed.counted.len()].clone());
                set_field(&mut run, "inBandCount", Value::Integer(count.into()));
                let mut run: Run = match entity(run, "run") {
                    Ok(run) => run,
                    Err(error) => return Handled::Done(Err(error)),
                };
                if *strip {
                    run.strip_data();
                }
                listed.counted.push(run);
                if listed.counted.len() < listed.runs.len() {
                    return Handled::Next;
                }
                Handled::Done(Ok(ClientResult::Runs(Page {
                    data: std::mem::take(&mut listed.counted),
                    cursor: listed.cursor.take(),
                    has_more: listed.has_more,
                    page_info: None,
                })))
            }
            Call::Events(read) => {
                let operation = if read.correlated {
                    "v4 listEventsByCorrelationId"
                } else {
                    "v4 listEvents"
                };
                if !ok {
                    return Handled::Fault(fault(response, operation, now));
                }
                read_events(read, operation, response)
            }
        }
    }

    /// How long to wait before trying again, or `None` to give up.
    fn decide(&mut self, now: Timestamp, fault: &Fault) -> Option<u64> {
        let (agent, throttles) = match &self.call {
            Call::Request {
                method: Method::Put,
                ..
            } => (vec![429, 500, 502, 503, 504], false),
            Call::Request {
                method: Method::Get,
                ..
            }
            | Call::Runs { .. } => (vec![500, 502, 503, 504], false),
            Call::Events(read) => (vec![500, 502, 503, 504], read.full_log),
            _ => return None,
        };
        let retried = match fault.status {
            Some(status) => agent.contains(&status),
            None => fault.error.sentinel == "TRANSPORT",
        };
        if retried && self.retries < 5 {
            self.retries += 1;
            let backoff = match fault.retry_after {
                Some(seconds) if seconds > 0.0 => (seconds * 1000.0) as u64,
                _ => 500 << (self.retries - 1),
            };
            return Some(backoff.min(30_000));
        }
        if throttles && fault.status == Some(429) && fault.error.sentinel == "throttled" {
            let wait = (fault.retry_after.unwrap_or(1.0).max(1.0) * 1000.0) as u64;
            let before_deadline = self
                .config
                .deadline
                .is_none_or(|deadline| now.0 + wait as i64 <= deadline.0 - 15_000);
            if self.throttled + wait > 30_000 || !before_deadline {
                return None;
            }
            self.throttled += wait;
            return Some(wait);
        }
        None
    }
}

/// Builds the call's state, or refuses what world-vercel refuses before
/// sending.
fn prepare(call: ClientCall) -> Result<Call, WorldError> {
    let request = |method, path: String, body: Option<Value>, read| Call::Request {
        method,
        path,
        body,
        read,
    };
    let get = |path: String, read| request(Method::Get, path, None, read);
    let call = match call {
        ClientCall::RunsList(input) => {
            let mut query = Query::default();
            query.opt(
                "workflowName",
                input.workflow_name.filter(|n| !n.is_empty()),
            );
            match input.status.as_deref() {
                None => {}
                Some([status]) => query.set("status", name_of(status)),
                Some(_) => {
                    return Err(errors::invalid_argument(
                        "listWorkflowRuns",
                        "status",
                        "does not support an array of statuses on world-vercel yet; pass a single status",
                    ));
                }
            }
            query.limit(input.pagination.limit);
            query.opt("cursor", nonempty(input.pagination.cursor.clone()));
            query.sort(&input.pagination);
            query.set("remoteRefBehavior", ref_behavior(input.resolve_data));
            Call::Runs {
                path: format!("/v2/runs{}", query.string()),
                strip: input.resolve_data.is_none(),
                listed: None,
            }
        }
        ClientCall::RunsSetAttributes(input) => {
            let mut body = vec![(text("changes"), serialized(&input.changes)?)];
            if input.allow_reserved_attributes {
                body.push((text("allowReservedAttributes"), Value::Bool(true)));
            }
            request(
                Method::Post,
                format!("/v2/runs/{}/attributes", component(input.run_id.as_str())),
                Some(Value::Map(body)),
                Read::Attributes(input.run_id),
            )
        }
        ClientCall::RunsDeleteDataMany(input) => {
            let ids = input.run_ids;
            if ids.is_empty() || ids.len() > DELETE_RUNS_DATA_MAX_RUN_IDS {
                return Err(errors::invalid(format!(
                    "runIds must hold from 1 to {DELETE_RUNS_DATA_MAX_RUN_IDS} IDs"
                )));
            }
            if ids.iter().collect::<BTreeSet<_>>().len() != ids.len() {
                return Err(errors::invalid("runIds must not contain duplicates".into()));
            }
            let body = Value::Map(vec![(
                text("runIds"),
                Value::Array(ids.iter().map(|id| text(id.as_str())).collect()),
            )]);
            request(
                Method::Post,
                "/v4/runs/purge".into(),
                Some(body),
                Read::DeleteData(ids),
            )
        }
        ClientCall::StepsGet(input) => {
            let mut query = Query::default();
            query.set("remoteRefBehavior", ref_behavior(input.resolve_data));
            get(
                format!(
                    "/v2/runs/{}/steps/{}{}",
                    component(input.run_id.as_str()),
                    component(input.step_id.as_str()),
                    query.string()
                ),
                Read::Step {
                    strip: input.resolve_data.is_none(),
                },
            )
        }
        ClientCall::StepsList(input) => {
            let mut query = Query::default();
            query.opt("cursor", nonempty(input.pagination.cursor.clone()));
            query.limit(input.pagination.limit);
            query.sort(&input.pagination);
            query.set("remoteRefBehavior", ref_behavior(input.resolve_data));
            get(
                format!(
                    "/v2/runs/{}/steps{}",
                    component(input.run_id.as_str()),
                    query.string()
                ),
                Read::Steps {
                    strip: input.resolve_data.is_none(),
                },
            )
        }
        ClientCall::EventsList(input) => {
            let full_log = input.pagination.limit.is_none();
            let mut head = Vec::new();
            if full_log {
                head.push(("returnAll", "true".to_owned()));
            }
            Call::Events(Box::new(EventsRead {
                path: format!("/v4/runs/{}/events", component(input.run_id.as_str())),
                run_id: input.run_id,
                head,
                tail: list_tail(&input.pagination, input.resolve_data),
                cursor: input.pagination.cursor,
                correlated: false,
                full_log,
                strip: input.resolve_data.is_none(),
                events: Vec::new(),
                resumed: None,
                resumes: 0,
            }))
        }
        ClientCall::EventsListByCorrelationId(input) => Call::Events(Box::new(EventsRead {
            path: "/v4/events".into(),
            head: vec![
                ("correlationId", input.correlation_id),
                ("runId", input.run_id.as_str().to_owned()),
            ],
            run_id: input.run_id,
            tail: list_tail(&input.pagination, input.resolve_data),
            cursor: input.pagination.cursor,
            correlated: true,
            full_log: false,
            strip: input.resolve_data.is_none(),
            events: Vec::new(),
            resumed: None,
            resumes: 0,
        })),
        ClientCall::HooksGet(input) => get(
            format!("/v2/hooks/{}", component(input.hook_id.as_str())),
            Read::Hook {
                strip: input.resolve_data.is_none(),
            },
        ),
        ClientCall::HooksList(input) => {
            let mut query = Query::default();
            query.limit(input.pagination.limit);
            query.opt("cursor", nonempty(input.pagination.cursor.clone()));
            query.sort(&input.pagination);
            query.set("remoteRefBehavior", ref_behavior(input.resolve_data));
            query.opt(
                "runId",
                input
                    .run_id
                    .map(|run| run.as_str().to_owned())
                    .filter(|run| !run.is_empty()),
            );
            get(
                format!("/v2/hooks{}", query.string()),
                Read::Hooks {
                    strip: input.resolve_data.is_none(),
                },
            )
        }
        ClientCall::StreamsClose(stream) => request(
            Method::Put,
            stream_path(stream.run_id.as_str(), "stream", &stream.name, ""),
            None,
            Read::Close,
        ),
        ClientCall::StreamsGetChunks(input) => {
            let cursor = nonempty(input.cursor);
            if cursor.is_none() && input.start_index.is_some_and(|index| index != 0) {
                return Err(WorldError {
                    message: "streams.getChunks from a startIndex is not supported by world-vercel; read from the start or after a cursor".into(),
                    ..errors::unimplemented("streams.getChunks")
                });
            }
            let mut query = Query::default();
            query.opt("limit", input.limit.filter(|limit| *limit > 0));
            query.opt("cursor", cursor);
            get(
                stream_path(
                    input.run_id.as_str(),
                    "streams",
                    &input.name,
                    &format!("/chunks{}", query.string()),
                ),
                Read::Chunks,
            )
        }
        ClientCall::StreamsGetInfo(stream) => get(
            stream_path(stream.run_id.as_str(), "streams", &stream.name, "/info"),
            Read::Info,
        ),
        ClientCall::StreamsList(run) => get(
            format!("/v2/runs/{}/streams", component(run.run_id.as_str())),
            Read::Names,
        ),
        ClientCall::AnalyticsRunsGet(run) => {
            check_run_id("analytics.runs.get", run.run_id.as_str())?;
            get(
                format!("/v2/analytics/runs/{}", component(run.run_id.as_str())),
                Read::AnalyticsRun,
            )
        }
        ClientCall::AnalyticsRunsList(input) => get(
            format!(
                "/v2/analytics/runs{}",
                analytics_runs_query(input)?.string()
            ),
            Read::AnalyticsRuns,
        ),
        ClientCall::AnalyticsAttributesList(input) => get(
            format!(
                "/v2/analytics/attributes{}",
                attributes_query(input)?.string()
            ),
            Read::AnalyticsAttributes,
        ),
        ClientCall::AnalyticsStepsGet(input) => {
            let method = "analytics.steps.get";
            check_run_id(method, input.run_id.as_str())?;
            check_id(method, "stepId", &["step"], input.step_id.as_str())?;
            get(
                format!(
                    "/v2/analytics/runs/{}/steps/{}",
                    component(input.run_id.as_str()),
                    component(input.step_id.as_str())
                ),
                Read::AnalyticsStep,
            )
        }
        ClientCall::AnalyticsStepsList(input) => {
            let method = "analytics.steps.list";
            check_run_id(method, input.run_id.as_str())?;
            let mut query = Query::default();
            query.pagination(method, &input.pagination, ANALYTICS_RUN_SCOPED_PAGE_LIMIT)?;
            get(
                format!(
                    "/v2/analytics/runs/{}/steps{}",
                    component(input.run_id.as_str()),
                    query.string()
                ),
                Read::AnalyticsSteps,
            )
        }
        ClientCall::AnalyticsEventsGet(input) => {
            let method = "analytics.events.get";
            check_run_id(method, input.run_id.as_str())?;
            check_id(method, "eventId", &["evnt"], input.event_id.as_str())?;
            get(
                format!(
                    "/v2/analytics/runs/{}/events/{}",
                    component(input.run_id.as_str()),
                    component(input.event_id.as_str())
                ),
                Read::AnalyticsEvent,
            )
        }
        ClientCall::AnalyticsEventsGetMany(input) => {
            let method = "analytics.events.getMany";
            check_run_id(method, input.run_id.as_str())?;
            let mut seen = BTreeSet::new();
            let ids: Vec<&str> = input
                .event_ids
                .iter()
                .map(|id| id.as_str())
                .filter(|id| seen.insert(*id))
                .collect();
            if ids.is_empty() {
                return Err(errors::invalid_argument(
                    method,
                    "eventIds",
                    "must contain at least one id",
                ));
            }
            if ids.len() > ANALYTICS_EVENTS_GET_MANY_LIMIT {
                return Err(errors::invalid_argument(
                    method,
                    "eventIds",
                    &format!(
                        "must contain at most {ANALYTICS_EVENTS_GET_MANY_LIMIT} unique ids (received {})",
                        ids.len()
                    ),
                ));
            }
            for id in &ids {
                check_id(method, "eventId", &["evnt"], id)?;
            }
            let body = Value::Map(vec![(
                text("eventIds"),
                Value::Array(ids.into_iter().map(text).collect()),
            )]);
            request(
                Method::Post,
                format!(
                    "/v2/analytics/runs/{}/events/get-many",
                    component(input.run_id.as_str())
                ),
                Some(body),
                Read::AnalyticsEventsByIds,
            )
        }
        ClientCall::AnalyticsEventsList(input) => {
            let method = "analytics.events.list";
            check_run_id(method, input.run_id.as_str())?;
            let mut query = Query::default();
            query.opt(
                "eventType",
                input.event_type.map(|kind| kind.as_str().to_owned()),
            );
            if let Some(correlation_id) = input.correlation_id {
                check_correlation_id(method, &correlation_id)?;
                query.set("correlationId", correlation_id);
            }
            query.pagination(method, &input.pagination, ANALYTICS_RUN_SCOPED_PAGE_LIMIT)?;
            get(
                format!(
                    "/v2/analytics/runs/{}/events{}",
                    component(input.run_id.as_str()),
                    query.string()
                ),
                Read::AnalyticsEvents,
            )
        }
        ClientCall::AnalyticsEventsListByCorrelationId(input) => {
            let method = "analytics.events.listByCorrelationId";
            check_run_id(method, input.run_id.as_str())?;
            check_correlation_id(method, &input.correlation_id)?;
            let mut query = Query::default();
            query.set("correlationId", input.correlation_id);
            query.pagination(method, &input.pagination, ANALYTICS_RUN_SCOPED_PAGE_LIMIT)?;
            get(
                format!(
                    "/v2/analytics/runs/{}/events{}",
                    component(input.run_id.as_str()),
                    query.string()
                ),
                Read::AnalyticsEvents,
            )
        }
        ClientCall::AnalyticsHooksGet(input) => {
            let method = "analytics.hooks.get";
            check_id(method, "hookId", &["hook"], input.hook_id.as_str())?;
            let mut query = Query::default();
            if let Some(run_id) = input.run_id {
                check_run_id(method, run_id.as_str())?;
                query.set("runId", run_id.as_str().to_owned());
            }
            get(
                format!(
                    "/v2/analytics/hooks/{}{}",
                    component(input.hook_id.as_str()),
                    query.string()
                ),
                Read::AnalyticsHook,
            )
        }
        ClientCall::AnalyticsHooksList(input) => {
            let method = "analytics.hooks.list";
            check_run_id(method, input.run_id.as_str())?;
            let mut query = Query::default();
            query.set("runId", input.run_id.as_str().to_owned());
            query.pagination(method, &input.pagination, ANALYTICS_PAGE_LIMIT)?;
            get(
                format!("/v2/analytics/hooks{}", query.string()),
                Read::AnalyticsHooks,
            )
        }
        ClientCall::AnalyticsWaitsGet(input) => {
            let method = "analytics.waits.get";
            check_run_id(method, input.run_id.as_str())?;
            check_id(method, "waitId", &["wait"], &input.wait_id)?;
            get(
                format!(
                    "/v2/analytics/runs/{}/waits/{}",
                    component(input.run_id.as_str()),
                    component(&input.wait_id)
                ),
                Read::AnalyticsWait,
            )
        }
        ClientCall::AnalyticsWaitsList(input) => {
            let method = "analytics.waits.list";
            check_run_id(method, input.run_id.as_str())?;
            let mut query = Query::default();
            query.opt("status", input.status.as_ref().map(name_of));
            query.pagination(method, &input.pagination, ANALYTICS_RUN_SCOPED_PAGE_LIMIT)?;
            get(
                format!(
                    "/v2/analytics/runs/{}/waits{}",
                    component(input.run_id.as_str()),
                    query.string()
                ),
                Read::AnalyticsWaits,
            )
        }
    };
    Ok(call)
}

/// Reads the response to a single request.
fn read_response(read: &Read, response: &Response) -> Result<ClientResult, WorldError> {
    match read {
        Read::Close => return Ok(ClientResult::Done),
        Read::Names => {
            let names = body_value(response).map_err(|error| {
                errors::stream_error(
                    response.status,
                    format!("Failed to parse stream list response: {}", error.message),
                )
            })?;
            return parse(names, "stream list").map(ClientResult::StreamNames);
        }
        _ => {}
    }
    let value = normalize(body_value(response)?);
    Ok(match read {
        Read::Close | Read::Names => unreachable!("read above"),
        Read::Attributes(_) => {
            let attributes = field(&value, "attributes")
                .cloned()
                .ok_or_else(|| schema("set attributes: response has no attributes"))?;
            ClientResult::Attributes(parse(attributes, "attributes")?)
        }
        Read::DeleteData(ids) => ClientResult::DeletedData(deleted_data(value, ids)?),
        Read::Step { strip } => ClientResult::Step(Box::new(step(value, *strip)?)),
        Read::Steps { strip } => {
            let page = page(value, |item| step(item, *strip))?;
            ClientResult::Steps(page)
        }
        Read::Hook { strip } => ClientResult::Hook(Box::new(hook(value, *strip)?)),
        Read::Hooks { strip } => ClientResult::Hooks(page(value, |item| hook(item, *strip))?),
        Read::Chunks => ClientResult::StreamChunks(parse::<StreamChunksPage>(value, "chunks")?),
        Read::Info => ClientResult::StreamInfo(parse::<StreamInfo>(value, "stream info")?),
        Read::AnalyticsRun => ClientResult::AnalyticsRun(parse(value, "analytics run")?),
        Read::AnalyticsRuns => ClientResult::AnalyticsRuns(parse(value, "analytics runs")?),
        Read::AnalyticsAttributes => {
            ClientResult::AnalyticsAttributes(parse(value, "analytics attributes")?)
        }
        Read::AnalyticsStep => ClientResult::AnalyticsStep(parse(value, "analytics step")?),
        Read::AnalyticsSteps => ClientResult::AnalyticsSteps(parse(value, "analytics steps")?),
        Read::AnalyticsEvent => ClientResult::AnalyticsEvent(parse(value, "analytics event")?),
        Read::AnalyticsEventsByIds => {
            ClientResult::AnalyticsEventsByIds(parse(value, "analytics events")?)
        }
        Read::AnalyticsEvents => ClientResult::AnalyticsEvents(parse(value, "analytics events")?),
        Read::AnalyticsHook => ClientResult::AnalyticsHook(parse(value, "analytics hook")?),
        Read::AnalyticsHooks => ClientResult::AnalyticsHooks(parse(value, "analytics hooks")?),
        Read::AnalyticsWait => ClientResult::AnalyticsWait(parse(value, "analytics wait")?),
        Read::AnalyticsWaits => ClientResult::AnalyticsWaits(parse(value, "analytics waits")?),
    })
}

/// Reads a page of event frames, resuming a cut read of a whole log.
fn read_events(read: &mut EventsRead, operation: &str, response: &Response) -> Handled {
    if !is_frames(response) {
        return Handled::Done(Err(schema(&format!(
            "{operation}: unexpected content type"
        ))));
    }
    let (events, end) = match read_frames(&response.body) {
        Ok(read) => read,
        Err(error) => return Handled::Done(Err(error)),
    };
    let Some(end) = end else {
        // A cut stream: a full-log read resumes after the last event.
        if read.full_log && !events.is_empty() && read.resumes < MAX_PARTIAL_STREAM_RETRIES {
            read.resumed = events.last().map(|event| format!("eid:{}", event.event_id));
            read.events.extend(events);
            read.resumes += 1;
            return Handled::Next;
        }
        return Handled::Fault(Fault {
            error: errors::world_error(
                "TRANSPORT",
                format!("{operation}: event stream ended before its end frame"),
            ),
            status: None,
            retry_after: None,
        });
    };
    let has_more = field(&end, "hasMore") == Some(&Value::Bool(true));
    let next = field(&end, "next")
        .and_then(Value::as_text)
        .map(str::to_owned)
        .filter(|next| !next.is_empty());
    let asked = read.resumed.as_ref().or(read.cursor.as_ref());
    if !read.correlated
        && next.as_ref().is_none_or(|next| Some(next) == asked)
        && (!events.is_empty() || has_more)
    {
        return Handled::Done(Err(schema(
            "v4 listEvents: response did not advance cursor",
        )));
    }
    let mut data = std::mem::take(&mut read.events);
    data.extend(events);
    if read.correlated {
        // The run ID scopes the query; an older World ignores it.
        data.retain(|event| event.run_id == read.run_id);
    }
    if read.strip {
        for event in &mut data {
            event.strip_data();
        }
    }
    let cursor = next.or_else(|| read.resumed.clone());
    if read.correlated {
        return Handled::Done(Ok(ClientResult::CorrelatedEvents(Page {
            data,
            cursor,
            has_more,
            page_info: None,
        })));
    }
    let snapshot = field(&end, "snapshot")
        .and_then(|snapshot| {
            let event_count = uint(field(snapshot, "seq"))?;
            let in_band_count = uint(field(snapshot, "seqInBand"))?;
            (in_band_count <= event_count).then_some(EventLogSnapshot {
                event_count,
                in_band_count,
            })
        })
        .or_else(|| snapshot_counts(response));
    Handled::Done(Ok(ClientResult::Events(EventsPage {
        data,
        cursor,
        has_more,
        snapshot,
        max_events: response
            .header("x-wf-max-events")
            .and_then(|value| value.parse().ok())
            .filter(|max| *max > 0),
    })))
}

/// The log's counts from the `x-wf-snapshot-*` headers.
fn snapshot_counts(response: &Response) -> Option<EventLogSnapshot> {
    let in_band_count = snapshot_headers(response)?;
    let event_count = response.header("x-wf-snapshot-seq")?.parse().ok()?;
    Some(EventLogSnapshot {
        event_count,
        in_band_count,
    })
}

/// A run's in-band count from a one-event read, 0 when it reports none.
fn in_band_count(response: &Response) -> u64 {
    let snapshot = match read_frames(&response.body) {
        Ok((_, Some(end))) => field(&end, "snapshot").and_then(|s| uint(field(s, "seqInBand"))),
        _ => None,
    };
    snapshot.or_else(|| snapshot_headers(response)).unwrap_or(0)
}

/// The answer of `runs.deleteDataMany`, the World's purge outcomes in the
/// SDK's words.
fn deleted_data(mut value: Value, ids: &[RunId]) -> Result<DeleteDataResult, WorldError> {
    let Some(Value::Array(items)) = take_field(&mut value, "results") else {
        return Err(schema("delete-data response has no results"));
    };
    let mut results = Vec::with_capacity(items.len());
    for mut item in items {
        let outcome = match field(&item, "outcome").and_then(Value::as_text) {
            Some("purged") => Some("deleted"),
            Some("already_purged") => Some("already_deleted"),
            _ => None,
        };
        if let Some(outcome) = outcome {
            set_field(&mut item, "outcome", text(outcome));
        }
        results.push(parse::<DeleteRunDataResult>(item, "delete-data result")?);
    }
    let requested: BTreeSet<&RunId> = ids.iter().collect();
    let answered: BTreeSet<&RunId> = results.iter().map(|result| &result.run_id).collect();
    if answered.len() != results.len() || results.len() != ids.len() || answered != requested {
        return Err(errors::world_error(
            "",
            format!(
                "Delete-data response did not contain exactly one result per requested run ID (requested {}, received {}).",
                ids.len(),
                results.len()
            ),
        ));
    }
    let summary = field(&value, "summary").cloned().unwrap_or(Value::Null);
    let count = |name: &str| uint(field(&summary, name)).and_then(|n| u32::try_from(n).ok());
    let summary = workflow_native_protocol::client::DeleteDataSummary {
        requested: count("requested").ok_or_else(|| schema("delete-data summary"))?,
        deleted: count("purged").ok_or_else(|| schema("delete-data summary"))?,
        already_deleted: count("alreadyPurged").ok_or_else(|| schema("delete-data summary"))?,
        skipped: count("skipped").ok_or_else(|| schema("delete-data summary"))?,
        not_created: count("notCreated").ok_or_else(|| schema("delete-data summary"))?,
        not_found: count("notFound").ok_or_else(|| schema("delete-data summary"))?,
        failed: count("failed").ok_or_else(|| schema("delete-data summary"))?,
    };
    let mut by_id: Vec<Option<DeleteRunDataResult>> = results.into_iter().map(Some).collect();
    let results = ids
        .iter()
        .map(|id| {
            by_id
                .iter_mut()
                .find(|result| result.as_ref().is_some_and(|r| &r.run_id == id))
                .and_then(Option::take)
                .expect("every requested run has a result")
        })
        .collect();
    Ok(DeleteDataResult { summary, results })
}

fn step(value: Value, strip: bool) -> Result<StepRecord, WorldError> {
    let mut step: StepRecord = entity(normalize(value), "step")?;
    if strip {
        step.strip_data();
    }
    Ok(step)
}

fn hook(value: Value, strip: bool) -> Result<Hook, WorldError> {
    let mut hook = hook_entity(normalize(value))?;
    if strip {
        hook.strip_data();
    }
    Ok(hook)
}

/// Reads a page whose items need more than decoding.
fn page<T>(
    value: Value,
    item: impl Fn(Value) -> Result<T, WorldError>,
) -> Result<Page<T>, WorldError> {
    let (items, cursor, has_more) = page_parts(value)?;
    Ok(Page {
        data: items.into_iter().map(item).collect::<Result<_, _>>()?,
        cursor,
        has_more,
        page_info: None,
    })
}

/// A page's items, cursor and `hasMore`.
fn page_parts(mut value: Value) -> Result<(Vec<Value>, Option<String>, bool), WorldError> {
    let Some(Value::Array(items)) = take_field(&mut value, "data") else {
        return Err(schema("page has no data"));
    };
    let cursor = field(&value, "cursor")
        .and_then(Value::as_text)
        .map(str::to_owned);
    let has_more = field(&value, "hasMore") == Some(&Value::Bool(true));
    Ok((items, cursor, has_more))
}

/// Maps a failed response, and the call's own remaps.
fn refused(read: &Read, response: &Response, now: Timestamp) -> Fault {
    let operation = match read {
        Read::Attributes(_) => "POST /v2/runs/attributes",
        Read::DeleteData(_) => "POST /v4/runs/purge",
        Read::Step { .. } | Read::Steps { .. } => "GET /v2/runs/steps",
        Read::Hook { .. } | Read::Hooks { .. } => "GET /v2/hooks",
        Read::Close => "PUT /v2/runs/stream",
        Read::Chunks | Read::Info => "GET /v2/runs/streams",
        Read::Names => {
            return Fault {
                error: errors::stream_error(
                    response.status,
                    format!("Failed to list streams: {}", response.status),
                ),
                status: Some(response.status),
                retry_after: None,
            };
        }
        _ => "GET /v2/analytics",
    };
    let mut fault = fault(response, operation, now);
    if let Read::Attributes(run_id) = read
        && response.status == 404
    {
        fault.error = errors::run_not_found(run_id.as_str());
    }
    fault
}

fn fault(response: &Response, operation: &str, now: Timestamp) -> Fault {
    let refused = refusal(response, operation, now);
    Fault {
        error: refused.error,
        status: Some(refused.status),
        retry_after: refused.retry_after,
    }
}

/// The query of `analytics.runs.list`.
fn analytics_runs_query(input: AnalyticsRunsListInput) -> Result<Query, WorldError> {
    let method = "analytics.runs.list";
    check_window(method, input.start_time, input.end_time)?;
    let mut query = Query::default();
    query.opt("workflowName", input.workflow_name);
    query.opt("status", input.status.as_ref().map(name_of));
    if let (Some(start), Some(end)) = (input.start_time, input.end_time) {
        query.set("startTime", format_iso(start.0));
        query.set("endTime", format_iso(end.0));
    }
    if !input.attributes.is_empty() {
        check_attribute_filters(method, &input.attributes)?;
        let json =
            serde_json::to_string(&input.attributes).map_err(|error| schema(&error.to_string()))?;
        query.set("attributes", json);
    }
    query.pagination(method, &input.pagination, ANALYTICS_PAGE_LIMIT)?;
    Ok(query)
}

/// The query of `analytics.attributes.list`.
fn attributes_query(input: AnalyticsAttributesListInput) -> Result<Query, WorldError> {
    let method = "analytics.attributes.list";
    check_window(method, input.start_time, input.end_time)?;
    let mut query = Query::default();
    query.opt("workflowName", input.workflow_name);
    if let (Some(start), Some(end)) = (input.start_time, input.end_time) {
        query.set("startTime", format_iso(start.0));
        query.set("endTime", format_iso(end.0));
    }
    query.pagination(method, &input.pagination, ANALYTICS_PAGE_LIMIT)?;
    Ok(query)
}

/// `assertDateWindow`: both ends or neither, in order.
fn check_window(
    method: &str,
    start: Option<Timestamp>,
    end: Option<Timestamp>,
) -> Result<(), WorldError> {
    match (start, end) {
        (None, None) => Ok(()),
        (None, Some(_)) => Err(errors::invalid_argument(
            method,
            "startTime",
            "is required when endTime is provided; supply both or neither",
        )),
        (Some(_), None) => Err(errors::invalid_argument(
            method,
            "endTime",
            "is required when startTime is provided; supply both or neither",
        )),
        (Some(start), Some(end)) if start > end => Err(errors::invalid_argument(
            method,
            "startTime",
            &format!(
                "must be before or equal to endTime (received startTime={:?}, endTime={:?})",
                format_iso(start.0),
                format_iso(end.0)
            ),
        )),
        _ => Ok(()),
    }
}

/// `assertAttributeFilters`.
fn check_attribute_filters(
    method: &str,
    attributes: &std::collections::BTreeMap<String, String>,
) -> Result<(), WorldError> {
    if attributes.len() > ANALYTICS_MAX_ATTRIBUTE_FILTERS {
        return Err(errors::invalid_argument(
            method,
            "attributes",
            &format!(
                "may filter by at most {ANALYTICS_MAX_ATTRIBUTE_FILTERS} pairs (received {})",
                attributes.len()
            ),
        ));
    }
    for (key, value) in attributes {
        let length = key.encode_utf16().count();
        if length == 0 || length > ATTRIBUTE_KEY_MAX_LENGTH {
            return Err(errors::invalid_argument(
                method,
                "attributes",
                &format!(
                    "key must be 1 to {ATTRIBUTE_KEY_MAX_LENGTH} characters, received {length} in {key:?}"
                ),
            ));
        }
        if value.len() > ATTRIBUTE_VALUE_MAX_BYTES {
            return Err(errors::invalid_argument(
                method,
                "attributes",
                &format!(
                    "value for {key:?} must be at most {ATTRIBUTE_VALUE_MAX_BYTES} UTF-8 bytes (received {})",
                    value.len()
                ),
            ));
        }
    }
    Ok(())
}

fn check_run_id(method: &str, run_id: &str) -> Result<(), WorldError> {
    if is_id(run_id, &["wrun"]) {
        return Ok(());
    }
    Err(errors::invalid_argument(
        method,
        "runId",
        &format!("must be a workflow run id ('wrun_' followed by a ULID), received {run_id:?}"),
    ))
}

fn check_correlation_id(method: &str, id: &str) -> Result<(), WorldError> {
    if is_id(id, &["step", "hook", "wait", "attr"]) {
        return Ok(());
    }
    Err(errors::invalid_argument(
        method,
        "correlationId",
        &format!("must be a step, hook, wait, or attribute id, received {id:?}"),
    ))
}

/// Checks an ID of one prefix: `stepId`, `eventId`, `hookId` or `waitId`.
fn check_id(method: &str, name: &str, prefixes: &[&str], id: &str) -> Result<(), WorldError> {
    if is_id(id, prefixes) {
        return Ok(());
    }
    let (kind, prefix) = match name {
        "stepId" => ("step", "step_"),
        "eventId" => ("event", "evnt_"),
        "hookId" => ("hook", "hook_"),
        _ => ("wait", "wait_"),
    };
    Err(errors::invalid_argument(
        method,
        name,
        &format!("must be a {kind} id ('{prefix}' followed by a ULID), received {id:?}"),
    ))
}

/// Whether `id` is one of the prefixes, `_`, and a ULID.
fn is_id(id: &str, prefixes: &[&str]) -> bool {
    let Some((prefix, ulid)) = id.split_once('_') else {
        return false;
    };
    let crockford = |b: u8| b.is_ascii_digit() || (b.is_ascii_uppercase() && !b"ILOU".contains(&b));
    prefixes.contains(&prefix)
        && ulid.len() == 26
        && (b'0'..=b'7').contains(&ulid.as_bytes()[0])
        && ulid.bytes().all(crockford)
}

/// The query after the cursor of an events read.
fn list_tail(pagination: &Pagination, resolve: ResolveData) -> Vec<(&'static str, String)> {
    let mut tail = Vec::new();
    if let Some(limit) = pagination.limit {
        tail.push(("limit", limit.to_string()));
    }
    if let Some(order) = &pagination.sort_order {
        tail.push(("sortOrder", name_of(order)));
    }
    tail.push(("remoteRefBehavior", ref_behavior(resolve)));
    tail
}

fn stream_path(run_id: &str, route: &str, name: &str, rest: &str) -> String {
    format!(
        "/v2/runs/{}/{route}/{}{rest}",
        component(run_id),
        component(name)
    )
}

/// A query in the order its parameters are set, as `URLSearchParams`
/// writes it.
#[derive(Default)]
struct Query(Vec<(&'static str, String)>);

impl Query {
    fn set(&mut self, name: &'static str, value: String) {
        self.0.push((name, value));
    }

    fn opt(&mut self, name: &'static str, value: Option<impl ToString>) {
        if let Some(value) = value {
            self.set(name, value.to_string());
        }
    }

    /// A limit the SDK sends only when it is set and not 0.
    fn limit(&mut self, limit: Option<u32>) {
        self.opt("limit", limit.filter(|limit| *limit > 0));
    }

    fn sort(&mut self, pagination: &Pagination) {
        self.opt("sortOrder", pagination.sort_order.as_ref().map(name_of));
    }

    /// `appendPagination` of the analytics calls.
    fn pagination(
        &mut self,
        method: &str,
        pagination: &Pagination,
        max: u32,
    ) -> Result<(), WorldError> {
        if let Some(limit) = pagination.limit {
            if limit < 1 || limit > max {
                return Err(errors::invalid_argument(
                    method,
                    "pagination.limit",
                    &format!("must be an integer between 1 and {max} (received {limit})"),
                ));
            }
            self.set("limit", limit.to_string());
        }
        self.opt("cursor", nonempty(pagination.cursor.clone()));
        self.sort(pagination);
        Ok(())
    }

    fn string(&self) -> String {
        if self.0.is_empty() {
            return String::new();
        }
        let pairs: Vec<String> = self
            .0
            .iter()
            .map(|(name, value)| format!("{name}={}", form(value)))
            .collect();
        format!("?{}", pairs.join("&"))
    }
}

fn ref_behavior(resolve: ResolveData) -> String {
    if resolve.is_none() { "lazy" } else { "resolve" }.to_owned()
}

/// A value's name on the wire, such as a status's.
fn name_of(value: &impl Serialize) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(name)) => name,
        _ => String::new(),
    }
}

fn nonempty(text: Option<String>) -> Option<String> {
    text.filter(|text| !text.is_empty())
}

fn text(text: &str) -> Value {
    Value::Text(text.to_owned())
}

fn serialized(value: &impl Serialize) -> Result<Value, WorldError> {
    Value::serialized(value).map_err(|error| schema(&error.to_string()))
}

fn parse<T: DeserializeOwned>(value: Value, what: &str) -> Result<T, WorldError> {
    value
        .deserialized()
        .map_err(|error| schema(&format!("invalid {what}: {error}")))
}

fn schema(message: &str) -> WorldError {
    errors::world_error("SCHEMA_VALIDATION", message.to_owned())
}
