//! The World calls Vercel's workflow API serves: `runs.get`,
//! `events.list`, `events.get`, `events.create`, `events.createBatch`,
//! `locks.tick` and `streams.writeMulti`, over the HTTP wire of
//! `@workflow/world-vercel`, with its routes, frame encoding, error mapping
//! and retries. Reads retry server failures and lost connections, and event
//! writes wait out throttling and retry transient failures where the SDK
//! does. Other calls answer `unimplemented`.

use std::time::Duration;

use crate::worlds::WorldCapabilities;
use ciborium::value::Value;
use serde::de::DeserializeOwned;
use workflow_sdk_rs_protocol::SPEC_VERSION_SINGLE_ORCHESTRATOR;
use workflow_sdk_rs_protocol::client::ResolveData;
use workflow_sdk_rs_protocol::entities::{Hook, Run};
use workflow_sdk_rs_protocol::event::{Event, EventKind, EventType};
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::payload::Payload;
use workflow_sdk_rs_protocol::time::{Millis, Timestamp};
use workflow_sdk_rs_protocol::world::{
    Active, EventBatchResult, EventListResponse, EventLogSnapshot, EventResult,
    EventsCreateBatchInput, EventsCreateInput, EventsGetInput, EventsListInput, Features,
    LockTickRef, LockTickResult, LocksTickInput, RunsGetInput, StreamsWriteMultiInput,
    WAIT_CONTINUATION_MAX_DELAY_MS, WorldCall, WorldError, WorldResult,
};

use super::VercelWorld;
use super::backend::{Failure, FailureKind, Method, Request, Response, component, form};
use super::client;
use super::errors::{self, Refusal, refusal};
use super::frames::{self, FRAMES_CONTENT_TYPE, Frames};
use super::meta::{Params, payload_field, split};
use crate::runtime::now;
use crate::wire::cbor_x::{self, field, normalize, set_field, take_field, uint};

/// Vercel's API, which proxies the World for a project.
pub const DEFAULT_API_URL: &str = "https://api.vercel.com";

/// The World's server, reached directly.
pub const DEFAULT_SERVER_URL: &str = "https://vercel-workflow.com";

/// The furthest ahead Vercel Queues delivers an orchestrator message: its
/// default retention less an hour's buffer, as world-vercel clamps delays.
pub const MAX_QUEUE_DELAY: Millis = Millis(WAIT_CONTINUATION_MAX_DELAY_MS);

/// The capabilities Vercel's World declares, as `@workflow/world-vercel`
/// declares them.
pub fn capabilities() -> WorldCapabilities {
    WorldCapabilities {
        hook_retention: Some(Active { active: true }),
        atomic_start_hook: Some(Active { active: true }),
        max_concurrency: true,
        in_band_fence: true,
        consumed_through: true,
        batch_outcome_barrier: true,
        rate_limits: true,
        rate_events_in_batch: true,
        locks: true,
        lock_ticks: true,
        resolved_hook_resume: true,
        hook_force_claim: true,
        deployment_affinity: true,
        ..WorldCapabilities::default()
    }
}

/// The optional members Vercel's World has, as `@workflow/world-vercel`
/// declares them.
pub fn features() -> Features {
    Features {
        analytics: true,
        set_attributes: true,
        delete_data: true,
        regional_run_ids: true,
        create_batch: true,
        max_queue_delay_ms: Some(MAX_QUEUE_DELAY.0),
        ..Features::default()
    }
}

/// How long a backend's refusal to leave step inputs out of a log is
/// remembered.
const SKIP_STEP_INPUTS_REPROBE: Duration = Duration::from_secs(10 * 60);

/// The spec version an entity has when the World names none.
const SPEC_VERSION_LEGACY: u32 = 1;

/// Where requests go and the headers every request carries.
#[derive(Clone, Debug, PartialEq)]
pub struct RequestConfig {
    /// The URL every route is under, such as
    /// `https://api.vercel.com/v1/workflow`.
    pub base_url: String,
    /// Headers every request carries: the user agent, the project and the
    /// credentials.
    pub headers: Vec<(String, String)>,
    /// The spec version of the runs this client reads and creates.
    pub spec_version: u32,
    /// When the invocation must end. Throttle waits stop 15 seconds before
    /// it, as the SDK's do.
    pub deadline: Option<Timestamp>,
}

/// The Vercel project a World acts for from outside a deployment.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ProjectConfig {
    /// The project's ID.
    pub project_id: String,
    /// The ID of the team that owns the project. With one, requests go
    /// through Vercel's API; without one, they go to the workflow server,
    /// and Vercel's API answers for the token's default team.
    pub team_id: String,
    /// The environment, `production` when empty.
    pub environment: String,
    /// The git branch whose newest ready deployment is the latest one when
    /// the environment is `preview`.
    pub git_branch: String,
}

impl RequestConfig {
    /// A client of the World at `base_url`, with only a user agent.
    pub fn new(base_url: impl Into<String>, spec_version: u32) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            headers: vec![(
                "User-Agent".into(),
                concat!("workflow-sdk-rs/", env!("CARGO_PKG_VERSION")).into(),
            )],
            spec_version,
            deadline: None,
        }
    }

    /// A client through Vercel's API at `<api_url>/v1/workflow` for a
    /// project, with a Vercel token, unless the API authenticates requests
    /// itself.
    pub fn proxy(
        api_url: &str,
        project: &ProjectConfig,
        token: Option<&str>,
        spec_version: u32,
    ) -> Self {
        let api_url = if api_url.is_empty() {
            DEFAULT_API_URL
        } else {
            api_url
        };
        let config = Self::new(
            format!("{}/v1/workflow", api_url.trim_end_matches('/')),
            spec_version,
        )
        .project(project);
        match token {
            Some(token) => config.header("Authorization", &format!("Bearer {token}")),
            None => config,
        }
    }

    /// A client of the World's server at `<server_url>/api`, authorized by a
    /// token or the deployment's OIDC token, as the SDK is inside a Vercel
    /// deployment.
    pub fn direct(
        server_url: &str,
        token: Option<&str>,
        oidc_token: Option<&str>,
        spec_version: u32,
    ) -> Self {
        let server_url = if server_url.is_empty() {
            DEFAULT_SERVER_URL
        } else {
            server_url
        };
        let mut config = Self::new(
            format!("{}/api", server_url.trim_end_matches('/')),
            spec_version,
        );
        if let Some(bearer) = token.or(oidc_token) {
            config = config.header("Authorization", &format!("Bearer {bearer}"));
        }
        if let Some(oidc) = oidc_token {
            config = config.header("x-vercel-trusted-oidc-idp-token", oidc);
        }
        config
    }

    /// Adds the project's headers.
    pub fn project(self, project: &ProjectConfig) -> Self {
        let environment = if project.environment.is_empty() {
            "production"
        } else {
            &project.environment
        };
        let mut config = self.header("x-vercel-environment", environment);
        if !project.project_id.is_empty() {
            config = config.header("x-vercel-project-id", &project.project_id);
        }
        if !project.team_id.is_empty() {
            config = config.header("x-vercel-team-id", &project.team_id);
        }
        config
    }

    /// Sets a header every request carries, replacing one of the same name.
    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers
            .retain(|(key, _)| !key.eq_ignore_ascii_case(name));
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }

    /// The version path of a run's events routes.
    fn route(spec_version: u32) -> &'static str {
        if spec_version >= SPEC_VERSION_SINGLE_ORCHESTRATOR {
            "v5"
        } else {
            "v4"
        }
    }
}

impl VercelWorld {
    /// Answers a World call Vercel's workflow API serves, sending its
    /// requests and retrying them as the SDK does.
    pub(super) async fn storage_call(&self, call: WorldCall) -> Result<WorldResult, WorldError> {
        let mut operation = Operation::new(self.request_config(), call, now());
        if let Call::Unimplemented(method) = &operation.call {
            return Err(errors::unimplemented(method));
        }
        operation.check()?;
        if matches!(&operation.call, Call::Stream { chunks, .. } if chunks.is_empty()) {
            return Ok(WorldResult::Done);
        }
        let skips = matches!(
            &operation.call,
            Call::List { input, .. } if input.resolve_data == ResolveData::SkipStepInputs
        );
        operation.skips_step_inputs = skips && !self.inner.keeps_step_inputs.active();
        loop {
            let handled = match self.send(&operation.request(now())).await {
                Ok(response) => operation.handle(now(), &response),
                Err(failure) => Handled::Fault(Fault::failed(failure)),
            };
            match handled {
                Handled::Done(result) => {
                    if operation.refused_skip && result.is_ok() {
                        self.inner.keeps_step_inputs.note(SKIP_STEP_INPUTS_REPROBE);
                    }
                    return result;
                }
                Handled::Resend => {}
                // A backend that doesn't know `skip-step-inputs` refuses the
                // read, which then asks for the inputs too.
                Handled::Fault(fault)
                    if operation.skips_step_inputs
                        && fault.status == Some(400)
                        && fault.code.as_deref() == Some("validation-error") =>
                {
                    operation.skips_step_inputs = false;
                    operation.refused_skip = true;
                }
                Handled::Fault(fault) => match operation.decide(now(), &fault) {
                    Some(wait) => tokio::time::sleep(Duration::from_millis(wait)).await,
                    None => return Err(fault.error),
                },
            }
        }
    }

    /// Appends at most [`MAX_CHUNKS_PER_STREAM_WRITE`] chunks to a stream in
    /// one request with `headers`, sending it again as long as it can't have
    /// been stored.
    pub(super) async fn stream_put(
        &self,
        run_id: &RunId,
        name: &str,
        chunks: &[Payload],
        headers: &[(&str, String)],
    ) -> Result<Response, Box<Fault>> {
        let mut config = self.request_config();
        for (name, value) in headers {
            config = config.header(name, value);
        }
        let call = WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
            run_id: run_id.clone(),
            name: name.to_owned(),
            chunks: chunks.to_vec(),
        });
        let mut operation = Operation::new(config, call, now());
        loop {
            let fault = match self.send(&operation.request(now())).await {
                Ok(response) if (200..300).contains(&response.status) => return Ok(response),
                Ok(response) => {
                    operation.refused(refusal(&response, operation.operation_name(), now()))
                }
                Err(failure) => Fault::failed(failure),
            };
            match operation.decide(now(), &fault) {
                Some(wait) => tokio::time::sleep(Duration::from_millis(wait)).await,
                None => return Err(Box::new(fault)),
            }
        }
    }

    /// Reads the hook of `token`: `GET /v2/hooks/by-token`. A hook an older
    /// server answers without its `resumeContext` has an empty one, whose
    /// `workflowName` the caller reads from the hook's run.
    pub(super) async fn hook_of_token(&self, token: &str) -> Result<Hook, WorldError> {
        let config = self.request_config();
        let mut headers = config.headers.clone();
        headers.push(("Accept".into(), "application/cbor".into()));
        headers.push(("X-Request-Time".into(), now().0.to_string()));
        let request = Request {
            method: Method::Get,
            url: format!(
                "{}/v2/hooks/by-token?token={}",
                config.base_url,
                component(token)
            ),
            headers,
            body: Vec::new(),
        };
        let response = self.respond(&request).await?;
        if response.status == 404 {
            return Err(errors::hook_not_found(token));
        }
        if !(200..300).contains(&response.status) {
            return Err(refusal(&response, "GET /v2/hooks/by-token", now()).error);
        }
        hook_entity(normalize(body_value(&response)?))
    }
}

/// One World call in progress.
struct Operation {
    config: RequestConfig,
    call: Call,
    /// Transient retries of a write.
    retries: u32,
    /// Retries of a read after a server failure or a lost connection.
    read_retries: u32,
    /// Time spent waiting out throttling.
    throttled: u64,
    /// When the call started.
    started: Timestamp,
    /// The read of a log asks for it without step inputs.
    skips_step_inputs: bool,
    /// The backend refused to leave step inputs out.
    refused_skip: bool,
}

enum Call {
    RunsGet(RunId, ResolveData),
    List {
        input: EventsListInput,
        /// Events of a full-log read whose stream was cut, kept across
        /// resumes.
        events: Vec<Event>,
        resumes: u32,
    },
    Get(RunId, String),
    Create(Box<EventsCreateInput>),
    Batch(EventsCreateBatchInput),
    LockTick(LocksTickInput),
    Stream {
        run_id: RunId,
        name: String,
        chunks: Vec<Payload>,
        /// The chunks the pages sent so far hold.
        sent: usize,
    },
    Unimplemented(String),
}

/// What a response came to.
enum Handled {
    Done(Result<WorldResult, WorldError>),
    /// Send the call again at once.
    Resend,
    /// A failure the call may retry.
    Fault(Fault),
}

/// A failed attempt.
pub(super) struct Fault {
    pub(super) error: WorldError,
    pub(super) status: Option<u16>,
    /// The request was never sent.
    unsent: bool,
    code: Option<String>,
    /// `Retry-After` in seconds.
    retry_after: Option<f64>,
    /// The SDK retries a write of it.
    transient: bool,
    /// The SDK's HTTP agent retries a read of it.
    agent: bool,
}

impl Fault {
    /// A request that got no response. The SDK retries a write of it, and
    /// its HTTP agent a read of a broken connection.
    fn failed(failure: Failure) -> Self {
        Fault {
            error: errors::failure(failure.kind, &failure.message),
            status: None,
            unsent: failure.kind == FailureKind::Connect,
            code: None,
            retry_after: None,
            transient: true,
            agent: failure.kind != FailureKind::Timeout,
        }
    }

    /// Whether the write that failed may be stored: it was sent, and the
    /// backend did not answer or answered a 5xx.
    pub(super) fn outcome_unknown(&self) -> bool {
        match self.status {
            Some(status) => status >= 500,
            None => !self.unsent,
        }
    }
}

impl Operation {
    /// Prepares a World call.
    fn new(config: RequestConfig, call: WorldCall, now: Timestamp) -> Self {
        let call = match call {
            WorldCall::RunsGet(RunsGetInput {
                run_id,
                resolve_data,
            }) => Call::RunsGet(run_id, resolve_data),
            WorldCall::EventsList(input) => Call::List {
                input,
                events: Vec::new(),
                resumes: 0,
            },
            WorldCall::EventsGet(EventsGetInput { run_id, event_id }) => {
                Call::Get(run_id, event_id.to_string())
            }
            WorldCall::EventsCreate(input) => Call::Create(input),
            WorldCall::EventsCreateBatch(input) => Call::Batch(input),
            WorldCall::LocksTick(tick) => Call::LockTick(tick),
            WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
                run_id,
                name,
                chunks,
            }) => Call::Stream {
                run_id,
                name,
                chunks,
                sent: 0,
            },
            other => Call::Unimplemented(method_name(&other)),
        };
        Self {
            config,
            call,
            retries: 0,
            read_retries: 0,
            throttled: 0,
            started: now,
            skips_step_inputs: false,
            refused_skip: false,
        }
    }

    /// Refuses a call the SDK refuses before sending.
    fn check(&self) -> Result<(), WorldError> {
        let Call::Batch(input) = &self.call else {
            return Ok(());
        };
        if input.events.is_empty() {
            return Err(errors::invalid(
                "world-vercel: createBatch requires at least one event".into(),
            ));
        }
        if input
            .events
            .iter()
            .any(|e| e.kind.event_type() == EventType::HookReceived)
        {
            return Err(errors::invalid(
                "world-vercel: hook_received cannot be batched (it has no entity condition, so a batch retry would append the delivery twice); send it through the single-event path".into(),
            ));
        }
        if let Some(event) = input.events.iter().find(|e| is_lock(e.kind.event_type())) {
            return Err(errors::invalid(format!(
                "world-vercel: {} cannot be batched; send it through the single-event path",
                event.kind.event_type().as_str()
            )));
        }
        Ok(())
    }

    /// The request the call sends now.
    fn request(&self, now: Timestamp) -> Request {
        let base = &self.config.base_url;
        let read = RequestConfig::route(self.config.spec_version);
        let request = |method, url: String, body: Vec<u8>| {
            let mut headers = self.config.headers.clone();
            match (method, &self.call) {
                (Method::Post, Call::LockTick(_)) => {
                    headers.push(("Content-Type".into(), "application/cbor".into()));
                    headers.push(("Accept".into(), "application/cbor".into()));
                }
                (Method::Post, _) => {
                    headers.push(("Content-Type".into(), "application/octet-stream".into()))
                }
                (Method::Put, _) => headers.push(("X-Stream-Multi".into(), "true".into())),
                (Method::Get, Call::RunsGet(..)) => {
                    headers.push(("Accept".into(), "application/cbor".into()))
                }
                _ => {}
            }
            headers.push(("X-Request-Time".into(), now.0.to_string()));
            Request {
                method,
                url,
                headers,
                body,
            }
        };
        match &self.call {
            Call::RunsGet(run, resolve) => request(
                Method::Get,
                format!(
                    "{base}/v2/runs/{}?remoteRefBehavior={}",
                    component(run.as_str()),
                    client::ref_behavior(*resolve)
                ),
                Vec::new(),
            ),
            Call::List { input, events, .. } => {
                let pagination = &input.pagination;
                let mut query = Vec::new();
                if pagination.limit.is_none() {
                    query.push(("returnAll", "true".to_owned()));
                }
                let resumed = events.last().map(|event| format!("eid:{}", event.event_id));
                if let Some(cursor) = resumed
                    .or_else(|| pagination.cursor.clone())
                    .filter(|c| !c.is_empty())
                {
                    query.push(("cursor", cursor));
                }
                if let Some(limit) = pagination.limit {
                    query.push(("limit", limit.to_string()));
                }
                let order = pagination
                    .sort_order
                    .unwrap_or(workflow_sdk_rs_protocol::client::SortOrder::Asc);
                query.push(("sortOrder", client::name_of(&order)));
                let refs = if self.skips_step_inputs {
                    "skip-step-inputs".to_owned()
                } else {
                    client::ref_behavior(input.resolve_data)
                };
                query.push(("remoteRefBehavior", refs));
                let query: Vec<String> = query
                    .iter()
                    .map(|(k, v)| format!("{k}={}", form(v)))
                    .collect();
                let url = format!(
                    "{base}/{read}/runs/{}/events?{}",
                    component(input.run_id.as_str()),
                    query.join("&")
                );
                request(Method::Get, url, Vec::new())
            }
            Call::Get(run, event) => request(
                Method::Get,
                format!(
                    "{base}/{read}/runs/{}/events/{}?remoteRefBehavior=resolve",
                    component(run.as_str()),
                    component(event)
                ),
                Vec::new(),
            ),
            Call::Create(input) => {
                let event_type = input.event.kind.event_type();
                let spec = input.event.spec_version;
                let executor = (event_type == EventType::RunStarted).then(|| {
                    if spec >= SPEC_VERSION_SINGLE_ORCHESTRATOR {
                        self.config.spec_version
                    } else {
                        self.config.spec_version.min(8)
                    }
                });
                let route = RequestConfig::route(spec.max(executor.unwrap_or(0)));
                let resolve = matches!(event_type, EventType::RunCreated | EventType::RunStarted)
                    || (event_type == EventType::StepStarted
                        && spec < SPEC_VERSION_SINGLE_ORCHESTRATOR);
                let options = &input.options;
                let params = Params {
                    executor_spec_version: executor,
                    occurred_at: input.event.occurred_at.unwrap_or(now),
                    remote_ref_behavior: if resolve { "resolve" } else { "lazy" },
                    step_created_at: options.step_created_at,
                    max_slot: options.event_count,
                    in_band: options.expected_seq_in_band.filter(|_| options.in_band),
                    resume_id: options.resume_id.clone().filter(|id| !id.is_empty()),
                    resume_payload_digest: options
                        .resume_payload_digest
                        .clone()
                        .filter(|d| !d.is_empty()),
                    skip_preload: event_type == EventType::RunStarted,
                    workflow_name: None,
                    replay_divergence: options.replay_divergence_count.map(|count| {
                        let ids = options.replay_divergence_event_ids.iter();
                        (count, ids.map(|id| id.0.clone()).collect())
                    }),
                };
                let (meta, payload) = split(&input.event, &params);
                let mut body = Vec::new();
                frames::frame(&meta, &payload, &mut body);
                let url = format!(
                    "{base}/{route}/runs/{}/events/{}",
                    component(input.run_id.as_str()),
                    event_type.as_str()
                );
                request(Method::Post, url, body)
            }
            Call::Batch(input) => {
                let route = RequestConfig::route(
                    input
                        .events
                        .iter()
                        .map(|e| e.spec_version)
                        .max()
                        .unwrap_or(0),
                );
                let workflow_name = input.events.iter().find_map(|event| {
                    let data = field(&Value::serialized(&event.kind).ok()?, "data")?.clone();
                    field(&data, "workflowName")?.as_text().map(str::to_owned)
                });
                let mut body = Vec::new();
                for event in &input.events {
                    let params = Params {
                        occurred_at: event.occurred_at.unwrap_or(now),
                        remote_ref_behavior: "lazy",
                        max_slot: input.event_count,
                        in_band: input.expected_seq_in_band.filter(|_| input.in_band),
                        workflow_name: workflow_name.clone(),
                        ..Params::default()
                    };
                    let (meta, payload) = split(event, &params);
                    frames::frame(&meta, &payload, &mut body);
                }
                let url = format!(
                    "{base}/{route}/runs/{}/events/batch",
                    component(input.run_id.as_str())
                );
                request(Method::Post, url, body)
            }
            Call::LockTick(tick) => {
                let mut body = Vec::new();
                cbor_x::encode(
                    &Value::Map(vec![
                        (Value::Text("id".into()), Value::Text(tick.id.clone())),
                        (
                            Value::Text("deploymentId".into()),
                            Value::Text(tick.deployment_id.clone()),
                        ),
                    ]),
                    &mut body,
                );
                request(Method::Post, format!("{base}/v5/lock-ticks"), body)
            }
            Call::Stream {
                run_id,
                name,
                chunks,
                sent,
            } => {
                let mut body = Vec::new();
                for chunk in chunks.iter().skip(*sent).take(MAX_CHUNKS_PER_STREAM_WRITE) {
                    body.extend_from_slice(&(chunk.0.len() as u32).to_be_bytes());
                    body.extend_from_slice(&chunk.0);
                }
                request(Method::Put, stream_url(base, run_id.as_str(), name), body)
            }
            Call::Unimplemented(_) => unreachable!("refused before sending"),
        }
    }

    /// Reads a response to the call's own request.
    fn handle(&mut self, now: Timestamp, response: &Response) -> Handled {
        if !(200..300).contains(&response.status) {
            return Handled::Fault(self.refused(refusal(response, self.operation_name(), now)));
        }
        match &mut self.call {
            Call::RunsGet(_, resolve) => {
                let value = match body_value(response) {
                    Ok(value) => normalize(value),
                    Err(error) => return Handled::Fault(parse_fault(error)),
                };
                let strip = resolve.is_none();
                Handled::Done(entity(value, "run").map(|mut run: Run| {
                    if strip {
                        run.strip_data();
                    }
                    WorldResult::Run(Box::new(run))
                }))
            }
            Call::List {
                input,
                events,
                resumes,
            } => {
                if !is_frames(response) {
                    return Handled::Done(Err(schema(
                        "v4 listEvents: unexpected content type".into(),
                    )));
                }
                let (read, end) = match read_frames(&response.body) {
                    Ok(read) => read,
                    Err(error) => return Handled::Done(Err(error)),
                };
                let Some(end) = end else {
                    // A cut stream: a full-log read resumes after the last
                    // event, twice at most.
                    if input.pagination.limit.is_none() && !read.is_empty() && *resumes < 2 {
                        events.extend(read);
                        *resumes += 1;
                        return Handled::Resend;
                    }
                    return Handled::Fault(parse_fault(errors::world_error(
                        "TRANSPORT",
                        "v4 listEvents: event stream ended before its end frame".into(),
                    )));
                };
                let mut data = std::mem::take(events);
                data.extend(read);
                let has_more = field(&end, "hasMore") == Some(&Value::Bool(true));
                if input.resolve_data.is_none() {
                    data.iter_mut().for_each(Event::strip_data);
                }
                let snapshot = field(&end, "snapshot")
                    .and_then(|snapshot| {
                        let seq = uint(field(snapshot, "seq"))?;
                        let seq_in_band = uint(field(snapshot, "seqInBand"))?;
                        (seq_in_band <= seq).then_some(EventLogSnapshot { seq, seq_in_band })
                    })
                    .or_else(|| client::snapshot_counts(response));
                Handled::Done(Ok(WorldResult::Events(EventListResponse {
                    data,
                    cursor: field(&end, "next")
                        .and_then(Value::as_text)
                        .filter(|cursor| !cursor.is_empty())
                        .map(str::to_owned),
                    has_more,
                    snapshot,
                    max_events: response
                        .header("x-wf-max-events")
                        .and_then(|value| value.parse().ok())
                        .filter(|max| *max > 0),
                })))
            }
            Call::Get(..) => {
                if !is_frames(response) {
                    return Handled::Done(Err(schema(
                        "v4 getEvent: unexpected content type".into(),
                    )));
                }
                let event = match frames::frames(&response.body) {
                    Ok(Frames::Whole(frames) | Frames::Cut(frames)) => {
                        match frames.into_iter().next() {
                            Some(frame) => control(&frame.meta)
                                .unwrap_or_else(|| event(frame.meta, frame.body)),
                            None => Err(errors::world_error(
                                "",
                                "v4 getEvent: empty frame stream".into(),
                            )),
                        }
                    }
                    Err(error) => Err(errors::world_error("PARSE_ERROR", error)),
                };
                match event {
                    Ok(event) => Handled::Done(Ok(WorldResult::Event(Box::new(result(event))))),
                    Err(error) => Handled::Done(Err(error)),
                }
            }
            Call::Create(input) => {
                let requested = input.event.kind.event_type();
                let body = match materialized(response) {
                    Ok(body) => body,
                    Err(error) => return Handled::Fault(parse_fault(error)),
                };
                let answer = match event_result(body, requested) {
                    Ok(answer) => answer,
                    Err(error) => return Handled::Done(Err(error)),
                };
                if requested == EventType::RunCreated && answer.run.is_none() {
                    return Handled::Done(Err(schema(
                        "run_created answered without its run".into(),
                    )));
                }
                if requested == EventType::RunStarted
                    && !answer
                        .run
                        .as_ref()
                        .is_some_and(|run| field(run, "startedAt").is_some())
                {
                    return Handled::Done(Err(schema(
                        "run_started answered without its run's startedAt".into(),
                    )));
                }
                Handled::Done(answer.build().map(|r| WorldResult::Event(Box::new(r))))
            }
            Call::Batch(input) => {
                let count = input.events.len();
                let types: Vec<EventType> =
                    input.events.iter().map(|e| e.kind.event_type()).collect();
                let mut body = match materialized(response) {
                    Ok(body) => body,
                    Err(error) => return Handled::Fault(parse_fault(error)),
                };
                let Some(Value::Array(items)) = take_field(&mut body, "results") else {
                    return Handled::Done(Err(schema(
                        "v4 createEventBatch: response has no results".into(),
                    )));
                };
                if items.len() != count {
                    return Handled::Done(Err(schema(format!(
                        "v4 createEventBatch: response `results` length ({}) != {count} submitted frames",
                        items.len()
                    ))));
                }
                let mut results = Vec::with_capacity(count);
                for (index, item) in items.into_iter().enumerate() {
                    let status = uint(field(&item, "status")).unwrap_or_default() as u16;
                    if status != 200 {
                        let code = field(&item, "error")
                            .and_then(Value::as_text)
                            .unwrap_or_default();
                        let message = field(&item, "message")
                            .and_then(Value::as_text)
                            .unwrap_or_default();
                        if status == 412 && code == "in-band-superseded" {
                            return Handled::Done(Err(errors::item_error(status, code, message)));
                        }
                        results.push(Err(errors::item_error(status, code, message)));
                        continue;
                    }
                    match event_result(item, types[index]) {
                        Ok(answer) => results.push(Ok(answer)),
                        Err(error) => return Handled::Done(Err(error)),
                    }
                }
                let report = match events_of(field(&body, "events")) {
                    Ok(report) => report,
                    Err(error) => return Handled::Done(Err(error)),
                };
                let more = field(&body, "reportIncomplete") == Some(&Value::Bool(true))
                    || field(&body, "hasMore") == Some(&Value::Bool(true));
                let allocated = uint(field(&body, "allocated"));
                let results = results
                    .into_iter()
                    .map(|item| item.and_then(Answer::build))
                    .collect();
                Handled::Done(Ok(WorldResult::EventBatch(EventBatchResult {
                    results,
                    events: report,
                    has_more: more,
                    allocated,
                })))
            }
            Call::LockTick(tick) => {
                let body = match body_value(response) {
                    Ok(body) => normalize(body),
                    Err(error) => return Handled::Fault(parse_fault(error)),
                };
                let next = field(&body, "next")
                    .and_then(|next| uint(field(next, "at")))
                    .map(|at| LockTickRef {
                        id: tick.id.clone(),
                        at: Timestamp(at as i64),
                    });
                Handled::Done(Ok(WorldResult::LockTick(LockTickResult {
                    lock_handoffs: errors::lock_handoffs(field(&body, "lockHandoffs")),
                    next,
                })))
            }
            Call::Stream { chunks, sent, .. } => {
                *sent += MAX_CHUNKS_PER_STREAM_WRITE;
                if *sent < chunks.len() {
                    return Handled::Resend;
                }
                Handled::Done(Ok(WorldResult::Done))
            }
            Call::Unimplemented(_) => unreachable!("refused before sending"),
        }
    }

    /// Maps a refused response, then the call's own remaps.
    fn refused(&self, refused: Refusal) -> Fault {
        let Refusal {
            mut error,
            status,
            code,
            retry_after,
        } = refused;
        {
            match &self.call {
                Call::RunsGet(run, _) if status == 404 => {
                    error = errors::run_not_found(run.as_str())
                }
                Call::Create(input)
                    if status == 404
                        && code.is_some()
                        && !input.event.correlation_id.is_empty()
                        && matches!(
                            input.event.kind.event_type(),
                            EventType::HookReceived | EventType::HookDisposed
                        ) =>
                {
                    error = errors::hook_not_found(&input.event.correlation_id)
                }
                // The backend's refusal names no token: it is the one the
                // delivery carried.
                Call::Create(input) if error.sentinel == "hook_force_claimed" => {
                    if let EventKind::HookReceived(data) = &input.event.kind {
                        error.token = Some(data.token.as_str().into());
                    }
                }
                _ => {}
            }
        }
        Fault {
            error,
            status: Some(status),
            unsent: false,
            code,
            retry_after,
            transient: status >= 500,
            agent: matches!(status, 500 | 502 | 503 | 504),
        }
    }

    /// How long to wait before trying again, or `None` to give up.
    fn decide(&mut self, now: Timestamp, fault: &Fault) -> Option<u64> {
        let throttled = fault.status == Some(429) && fault.error.sentinel == "throttled";
        if self.is_read() {
            if fault.agent && self.read_retries < 5 {
                self.read_retries += 1;
                let backoff = match fault.retry_after {
                    Some(seconds) if seconds > 0.0 => (seconds * 1000.0) as u64,
                    _ => 500 << (self.read_retries - 1),
                };
                return Some(backoff.min(30_000));
            }
            let full_log =
                matches!(&self.call, Call::List { input, .. } if input.pagination.limit.is_none());
            if throttled && full_log {
                return self.throttle(now, fault, 30_000);
            }
            return None;
        }
        if throttled {
            return self.throttle(now, fault, self.throttle_budget());
        }
        if fault.status == Some(503) && fault.code.as_deref() == Some("start-hook-run-pending") {
            let wait = (fault.retry_after.unwrap_or(1.0) * 1000.0) as u64;
            let elapsed = (now.0 - self.started.0).max(0) as u64;
            return (elapsed + wait <= 30_000 && self.before_deadline(now, wait)).then_some(wait);
        }
        // A stream append is not idempotent, so it is sent again only when
        // it was never sent.
        if fault.unsent && matches!(self.call, Call::Stream { .. }) && self.retries < 5 {
            let backoff = 500 << self.retries;
            self.retries += 1;
            return Some(backoff);
        }
        if fault.transient && self.retry_eligible() && self.retries < 2 {
            let backoff = 100 << self.retries;
            self.retries += 1;
            return Some(backoff);
        }
        None
    }

    /// A wait out of throttling, within the budget.
    fn throttle(&mut self, now: Timestamp, fault: &Fault, budget: u64) -> Option<u64> {
        let wait = (fault.retry_after.unwrap_or(1.0).max(1.0) * 1000.0) as u64;
        if self.throttled + wait > budget || !self.before_deadline(now, wait) {
            return None;
        }
        self.throttled += wait;
        Some(wait)
    }

    fn before_deadline(&self, now: Timestamp, wait: u64) -> bool {
        self.config
            .deadline
            .is_none_or(|deadline| now.0 + wait as i64 <= deadline.0 - 15_000)
    }

    /// The SDK waits out throttling of a step's outcome for the rest of the
    /// invocation, else for 30 seconds.
    fn throttle_budget(&self) -> u64 {
        match &self.call {
            Call::Create(input)
                if input.options.after_step_body
                    || matches!(
                        input.event.kind.event_type(),
                        EventType::StepCompleted | EventType::StepRetrying
                    ) =>
            {
                15 * 60_000
            }
            _ => 30_000,
        }
    }

    /// Whether a transient failure of the write may be retried: never an
    /// in-band write, and only event types whose retry converges.
    fn retry_eligible(&self) -> bool {
        match &self.call {
            Call::Create(input) => {
                if input.options.in_band {
                    return false;
                }
                use EventType::*;
                match input.event.kind.event_type() {
                    HookReceived => {
                        input
                            .options
                            .resume_id
                            .as_deref()
                            .is_some_and(|id| !id.is_empty())
                            && input
                                .options
                                .resume_payload_digest
                                .as_deref()
                                .is_some_and(|d| !d.is_empty())
                    }
                    RunCreated | StepCreated | WaitCreated | HookCreated | RunStarted
                    | RunCompleted | RunFailed | RunCancelled | StepCompleted | StepFailed
                    | WaitCompleted | HookDisposed | RateCreated | RateAcquired | AttrSet => true,
                    _ => false,
                }
            }
            Call::Batch(input) => {
                !input.in_band
                    && input.events.iter().all(|event| {
                        !matches!(
                            event.kind.event_type(),
                            EventType::StepStarted | EventType::StepRetrying
                        )
                    })
            }
            _ => false,
        }
    }

    fn is_read(&self) -> bool {
        matches!(
            self.call,
            Call::RunsGet(..) | Call::List { .. } | Call::Get(..)
        )
    }

    fn operation_name(&self) -> &'static str {
        match &self.call {
            Call::RunsGet(..) => "GET /v2/runs",
            Call::List { .. } => "v4 listEvents",
            Call::Get(..) => "v4 getEvent",
            Call::Create(_) => "v4 createEvent",
            Call::Batch(_) => "v4 createEventBatch",
            Call::LockTick(_) => "POST /v5/lock-ticks",
            Call::Stream { .. } => "PUT /v2/runs/stream",
            Call::Unimplemented(_) => "",
        }
    }
}

/// Decodes a hook, defaulting what an older server leaves out.
pub(super) fn hook_entity(mut hook: Value) -> Result<Hook, WorldError> {
    if field(&hook, "isWebhook").is_none() {
        set_field(&mut hook, "isWebhook", Value::Bool(false));
    }
    if field(&hook, "resumeContext").is_none() {
        let empty = Value::Map(vec![
            (
                Value::Text("workflowName".into()),
                Value::Text(String::new()),
            ),
            (
                Value::Text("runSpecVersion".into()),
                Value::Integer(0.into()),
            ),
        ]);
        set_field(&mut hook, "resumeContext", empty);
    }
    entity(hook, "hook")
}

/// The most chunks one stream write sends.
pub(super) const MAX_CHUNKS_PER_STREAM_WRITE: usize = 1000;

fn stream_url(base: &str, run_id: &str, name: &str) -> String {
    format!(
        "{base}/v2/runs/{}/stream/{}",
        component(run_id),
        component(name)
    )
}

/// An event write's answer, before its entities are decoded.
struct Answer {
    event: Event,
    events: Vec<Event>,
    has_more: bool,
    allocated: Option<u64>,
    run: Option<Value>,
    step: Option<Value>,
    hook: Option<Value>,
    wait: Option<Value>,
    step_created: bool,
    max_events: Option<u32>,
    lock_handoffs: Vec<workflow_sdk_rs_protocol::world::LockHandoff>,
    lock_tick: Option<workflow_sdk_rs_protocol::world::LockTickRef>,
}

impl Answer {
    fn build(self) -> Result<EventResult, WorldError> {
        Ok(EventResult {
            event: Some(self.event),
            events: self.events,
            has_more: self.has_more,
            cursor: None,
            run: self.run.map(|run| entity(run, "run")).transpose()?,
            step: self.step.map(|step| entity(step, "step")).transpose()?,
            hook: self.hook.map(|hook| entity(hook, "hook")).transpose()?,
            wait: self.wait.map(|wait| entity(wait, "wait")).transpose()?,
            step_created: self.step_created,
            allocated: self.allocated,
            max_events: self.max_events,
            lock_handoffs: self.lock_handoffs,
            lock_tick: self.lock_tick,
        })
    }
}

/// Reads an event write's materialized answer.
fn event_result(mut body: Value, requested: EventType) -> Result<Answer, WorldError> {
    let event = take_field(&mut body, "event")
        .ok_or_else(|| schema("event write answered without its event".into()))?;
    let event: Event = entity(event, "event")?;
    let landed = event.kind.event_type();
    if !commits_in_place_of(requested, landed) {
        return Err(schema(format!(
            "event write answered with a {} event, expected {}",
            landed.as_str(),
            requested.as_str()
        )));
    }
    let events = events_of(field(&body, "events"))?;
    let has_more = field(&body, "hasMore") == Some(&Value::Bool(true));
    Ok(Answer {
        allocated: uint(field(&body, "allocated")),
        has_more: field(&body, "reportIncomplete") == Some(&Value::Bool(true))
            || (field(&body, "events").is_some() && has_more),
        event,
        events,
        run: take_field(&mut body, "run"),
        step: take_field(&mut body, "step"),
        hook: take_field(&mut body, "hook"),
        wait: take_field(&mut body, "wait"),
        step_created: field(&body, "stepCreated") == Some(&Value::Bool(true)),
        max_events: uint(field(&body, "maxEvents"))
            .and_then(|max| u32::try_from(max).ok())
            .filter(|max| *max > 0),
        lock_handoffs: errors::lock_handoffs(field(&body, "lockHandoffs")),
        lock_tick: errors::lock_tick(field(&body, "lockTick")),
    })
}

/// The event types the World may answer a write of `requested` with.
fn commits_in_place_of(requested: EventType, landed: EventType) -> bool {
    use EventType::*;
    requested == landed
        || matches!(
            (requested, landed),
            (HookCreated, HookConflict)
                | (RateCreated, RateAcquired | RateFailed)
                | (RateAcquired, RateCreated | RateFailed)
                | (LockCreated, LockAcquired | LockFailed)
                | (LockAcquired, LockFailed)
        )
}

/// Decodes a materialized write answer: a CBOR map.
fn materialized(response: &Response) -> Result<Value, WorldError> {
    if is_frames(response) {
        return Err(schema("v4 createEvent: unexpected event page".into()));
    }
    if response.body.is_empty() {
        return Err(errors::world_error(
            "PARSE_ERROR",
            "v4 createEvent: empty response body".into(),
        ));
    }
    match cbor_x::decode(&response.body) {
        Ok(value) if value.is_map() => Ok(normalize(value)),
        Ok(_) => Err(errors::world_error(
            "PARSE_ERROR",
            "v4 createEvent: body is not a map".into(),
        )),
        Err(error) => Err(errors::world_error("PARSE_ERROR", error)),
    }
}

/// Decodes a list of events in a write answer.
fn events_of(value: Option<&Value>) -> Result<Vec<Event>, WorldError> {
    match value.and_then(Value::as_array) {
        Some(items) => items
            .iter()
            .map(|item| entity(item.clone(), "event"))
            .collect(),
        None => Ok(Vec::new()),
    }
}

/// Reads a frame stream: its events, and its end frame when it has one.
pub(super) fn read_frames(body: &[u8]) -> Result<(Vec<Event>, Option<Value>), WorldError> {
    let (frames, whole) = match frames::frames(body) {
        Ok(Frames::Whole(frames)) => (frames, true),
        Ok(Frames::Cut(frames)) => (frames, false),
        Err(error) => return Err(errors::world_error("PARSE_ERROR", error)),
    };
    let mut events = Vec::new();
    for frame in frames {
        if field(&frame.meta, "_end").is_some() {
            if !whole {
                break;
            }
            return Ok((events, Some(frame.meta)));
        }
        if let Some(error) = control(&frame.meta) {
            return Err(error
                .err()
                .unwrap_or_else(|| schema("unexpected control frame".into())));
        }
        events.push(event(frame.meta, frame.body)?);
    }
    Ok((events, None))
}

/// The error of a control frame: an `_error` frame or an unknown one.
fn control(meta: &Value) -> Option<Result<Event, WorldError>> {
    let entries = meta.as_map()?;
    if field(meta, "_error").is_some() {
        let code = field(meta, "code")
            .and_then(Value::as_text)
            .unwrap_or_default();
        let message = field(meta, "message")
            .and_then(Value::as_text)
            .unwrap_or(code)
            .to_owned();
        let error = if code == "payload-missing" {
            WorldError {
                name: Some("CorruptedEventLogError".into()),
                ..errors::world_error("payload-missing", message)
            }
        } else {
            errors::world_error("WORLD_CONTRACT_ERROR", message)
        };
        return Some(Err(error));
    }
    let control = entries
        .iter()
        .any(|(key, _)| key.as_text().is_some_and(|key| key.starts_with('_')));
    control.then(|| Err(schema("unexpected control frame".into())))
}

/// Decodes an event frame: its meta, with the body as the payload field.
fn event(meta: Value, body: Vec<u8>) -> Result<Event, WorldError> {
    let mut meta = normalize(meta);
    if !body.is_empty() {
        let event_type = field(&meta, "eventType")
            .and_then(Value::as_text)
            .and_then(|name| serde_json::from_value::<EventType>(name.into()).ok());
        let Some(name) = event_type.and_then(payload_field) else {
            return Err(schema(
                "event frame carries a body its type has no field for".into(),
            ));
        };
        let mut data = take_field(&mut meta, "data").unwrap_or(Value::Map(Vec::new()));
        set_field(&mut data, name, Value::Bytes(body));
        set_field(&mut meta, "data", data);
    }
    entity(meta, "event")
}

/// Decodes an entity, its spec version the legacy one when it names none.
pub(super) fn entity<T: DeserializeOwned>(mut value: Value, what: &str) -> Result<T, WorldError> {
    if what == "event" && field(&value, "consumedThrough").is_none() {
        let lifted = field(&value, "data")
            .and_then(|data| field(data, "consumedThrough"))
            .cloned();
        if let Some(through) = lifted {
            set_field(&mut value, "consumedThrough", through);
        }
    }
    if field(&value, "specVersion").is_none() {
        set_field(
            &mut value,
            "specVersion",
            Value::Integer(SPEC_VERSION_LEGACY.into()),
        );
    }
    value
        .deserialized()
        .map_err(|error| schema(format!("invalid {what}: {error}")))
}

fn result(event: Event) -> EventResult {
    EventResult {
        event: Some(event),
        events: Vec::new(),
        has_more: false,
        cursor: None,
        run: None,
        step: None,
        hook: None,
        wait: None,
        step_created: false,
        allocated: None,
        max_events: None,
        lock_handoffs: Vec::new(),
        lock_tick: None,
    }
}

/// Decodes a `runs.get` body: CBOR or JSON by its content type.
pub(super) fn body_value(response: &Response) -> Result<Value, WorldError> {
    let cbor = response
        .header("content-type")
        .is_some_and(|kind| kind.contains("application/cbor"));
    let decoded = if cbor {
        cbor_x::decode(&response.body)
    } else {
        serde_json::from_slice(&response.body)
            .map(cbor_x::from_json)
            .map_err(|error| error.to_string())
    };
    decoded.map_err(|error| errors::world_error("PARSE_ERROR", error))
}

/// The in-band count from the `x-wf-snapshot-*` headers.
pub(super) fn snapshot_headers(response: &Response) -> Option<u64> {
    let counter = |name| {
        let value = response.header(name)?;
        value
            .bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| value.parse::<u64>().ok())?
    };
    let seq = counter("x-wf-snapshot-seq")?;
    let in_band = counter("x-wf-snapshot-seq-in-band")?;
    (in_band <= seq).then_some(in_band)
}

pub(super) fn is_frames(response: &Response) -> bool {
    response
        .header("content-type")
        .is_some_and(|kind| kind.starts_with(FRAMES_CONTENT_TYPE))
}

/// A failed attempt with no response to read. The SDK retries a write of
/// one only when the body could not be read or the stream broke.
fn parse_fault(error: WorldError) -> Fault {
    Fault {
        transient: matches!(error.sentinel.as_str(), "PARSE_ERROR" | "TRANSPORT"),
        error,
        status: None,
        unsent: false,
        code: None,
        retry_after: None,
        agent: false,
    }
}

fn schema(message: String) -> WorldError {
    errors::world_error("SCHEMA_VALIDATION", message)
}

fn is_lock(event_type: EventType) -> bool {
    matches!(
        event_type,
        EventType::LockCreated
            | EventType::LockAcquired
            | EventType::LockReleased
            | EventType::LockFailed
    )
}

fn method_name(call: &WorldCall) -> String {
    serde_json::to_value(call)
        .ok()
        .and_then(|value| value.get("method")?.as_str().map(str::to_owned))
        .unwrap_or_else(|| "call".into())
}

#[cfg(test)]
#[path = "storage_tests.rs"]
mod tests;
