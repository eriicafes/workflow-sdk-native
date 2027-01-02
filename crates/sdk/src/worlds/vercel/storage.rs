//! The World's events and locks, and the reads and writes of runs and
//! streams the runtime makes, over the HTTP wire of
//! `@workflow/world-vercel`, with its routes, frame encoding, error mapping
//! and retries. Reads retry server failures and lost connections, and event
//! writes wait out throttling and retry transient failures where the SDK
//! does.

use std::time::Duration;

use ciborium::value::Value;
use serde::de::DeserializeOwned;
use workflow_sdk_rs_protocol::SPEC_VERSION_SINGLE_ORCHESTRATOR;
use workflow_sdk_rs_protocol::event::{EventKind, EventType};
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::payload::Payload;
use workflow_sdk_rs_protocol::time::{Millis, Timestamp};
use workflow_sdk_rs_protocol::world::{
    Active, EventLogSnapshot, Features, LockTickRef, WAIT_CONTINUATION_MAX_DELAY_MS,
};

use super::VercelWorld;
use super::backend::{Failure, FailureKind, Method, Request, Response, component, form};
use super::client;
use super::errors::{self, Refusal, refusal};
use super::frames::{self, FRAMES_CONTENT_TYPE, Frames};
use super::meta::{Params, payload_field, split};
use crate::runtime::now;
use crate::wire::cbor_x::{self, field, normalize, set_field, take_field, uint};
use crate::worlds::{
    BoxFuture, Event, EventBatchResult, EventFeed, EventListResponse, EventResult, Events,
    EventsCreateBatchInput, EventsCreateInput, EventsGetInput, EventsListByCorrelationIdInput,
    EventsListInput, EventsSubscribeInput, Hook, Hooks, LockTickResult, LocksTickInput,
    PaginatedResponse, ResolveData, Run, Runs, RunsGetInput, SortOrder, Steps,
    StreamsWriteMultiInput, WorldCapabilities, WorldError, WorldLocks,
};

/// Vercel's API, which proxies the World for a project.
pub const DEFAULT_API_URL: &str = "https://api.vercel.com";

/// The World's server, reached directly.
pub const DEFAULT_SERVER_URL: &str = "https://vercel-workflow.com";

/// The headers of an event write, whose body is frames.
const FRAMES: &[(&str, &str)] = &[("Content-Type", "application/octet-stream")];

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
        get_many: true,
        cancel_many: true,
        events_feed: true,
        max_queue_delay_ms: Some(MAX_QUEUE_DELAY.0),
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

    /// A request to `path` with the call's own `headers`.
    fn request(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: Vec<u8>,
        now: Timestamp,
    ) -> Request {
        let own = headers
            .iter()
            .map(|(name, value)| ((*name).into(), (*value).into()));
        let mut headers = self.headers.clone();
        headers.extend(own);
        headers.push(("X-Request-Time".into(), now.0.to_string()));
        Request {
            method,
            url: format!("{}{path}", self.base_url),
            headers,
            body,
        }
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

impl crate::worlds::Storage for VercelWorld {
    fn runs(&self) -> &dyn Runs {
        self
    }

    fn steps(&self) -> &dyn Steps {
        self
    }

    fn events(&self) -> &dyn Events {
        self
    }

    fn hooks(&self) -> &dyn Hooks {
        self
    }
}

impl Events for VercelWorld {
    fn create(&self, input: EventsCreateInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
        Box::pin(self.complete(CreateEvent(input)))
    }

    fn create_batch(
        &self,
        input: EventsCreateBatchInput,
    ) -> BoxFuture<'_, Result<EventBatchResult, WorldError>> {
        Box::pin(async move {
            check_batch(&input)?;
            self.complete(CreateEvents(input)).await
        })
    }

    fn get(&self, input: EventsGetInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
        Box::pin(self.complete(GetEvent(input)))
    }

    fn list(&self, input: EventsListInput) -> BoxFuture<'_, Result<EventListResponse, WorldError>> {
        Box::pin(async move {
            let skips = input.resolve_data == ResolveData::SkipStepInputs;
            let call = ListEvents {
                input,
                events: Vec::new(),
                resumes: 0,
                skips_step_inputs: skips && !self.inner.keeps_step_inputs.active(),
                refused_skip: false,
            };
            let mut operation = Operation::new(self.request_config(), call, now());
            let page = self.run(&mut operation).await?;
            if operation.call.refused_skip {
                self.inner.keeps_step_inputs.note(SKIP_STEP_INPUTS_REPROBE);
            }
            Ok(page)
        })
    }

    fn list_by_correlation_id(
        &self,
        input: EventsListByCorrelationIdInput,
    ) -> BoxFuture<'_, Result<PaginatedResponse<Event>, WorldError>> {
        Box::pin(self.list_correlated_events(input))
    }

    fn subscribe(
        &self,
        input: EventsSubscribeInput,
    ) -> BoxFuture<'_, Result<Option<EventFeed>, WorldError>> {
        self.subscribe_events(input)
    }
}

impl WorldLocks for VercelWorld {
    fn tick(&self, input: LocksTickInput) -> BoxFuture<'_, Result<LockTickResult, WorldError>> {
        Box::pin(self.complete(TickLock(input)))
    }
}

impl VercelWorld {
    /// `runs.get`.
    pub(super) async fn get_run(&self, input: RunsGetInput) -> Result<Run, WorldError> {
        self.complete(GetRun(input)).await
    }

    /// `streams.writeMulti`: appends the chunks, a page of them at a time.
    pub(super) async fn write_stream(
        &self,
        input: StreamsWriteMultiInput,
    ) -> Result<(), WorldError> {
        if input.chunks.is_empty() {
            return Ok(());
        }
        self.complete(WriteStream { input, sent: 0 }).await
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
        let input = StreamsWriteMultiInput {
            run_id: run_id.clone(),
            name: name.to_owned(),
            chunks: chunks.to_vec(),
        };
        let mut operation = Operation::new(config, WriteStream { input, sent: 0 }, now());
        self.respond_to(&mut operation).await
    }

    /// Makes a call, sending its requests and retrying them as the SDK
    /// does.
    async fn complete<C: Call>(&self, call: C) -> Result<C::Output, WorldError> {
        self.run(&mut Operation::new(self.request_config(), call, now()))
            .await
    }

    /// Runs an operation to its answer.
    async fn run<C: Call>(&self, operation: &mut Operation<C>) -> Result<C::Output, WorldError> {
        loop {
            let response = match self.respond_to(operation).await {
                Ok(response) => response,
                Err(fault) => return Err(fault.error),
            };
            match operation.call.read(&response) {
                Ok(Some(answer)) => return Ok(answer),
                Ok(None) => {}
                Err(fault) => match operation.decide(now(), &fault) {
                    Some(wait) => tokio::time::sleep(Duration::from_millis(wait)).await,
                    None => return Err(fault.error),
                },
            }
        }
    }

    /// Sends an operation's request until the API accepts it.
    async fn respond_to<C: Call>(
        &self,
        operation: &mut Operation<C>,
    ) -> Result<Response, Box<Fault>> {
        loop {
            let fault = match self.send(&operation.request(now())).await {
                Ok(response) if (200..300).contains(&response.status) => return Ok(response),
                Ok(response) => operation.refused(refusal(&response, C::NAME, now())),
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

/// Refuses a batch the SDK refuses before sending.
fn check_batch(input: &EventsCreateBatchInput) -> Result<(), WorldError> {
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

/// A call of the World: the requests it sends and how it reads their
/// responses.
trait Call: Send + Sync {
    type Output: Send;

    /// The call's name in errors.
    const NAME: &'static str;

    /// Whether the call reads, so the SDK's HTTP agent retries it.
    const READS: bool = false;

    /// The request the call sends now.
    fn request(&self, config: &RequestConfig, now: Timestamp) -> Request;

    /// Reads a response the API accepted the request with; `None` sends the
    /// call's next request.
    fn read(&mut self, response: &Response) -> Result<Option<Self::Output>, Box<Fault>>;

    /// The error of a refused request, in the call's own terms.
    fn refused(&self, refused: &Refusal) -> WorldError {
        refused.error.clone()
    }

    /// Changes what the call asks for after a fault that names it, so it
    /// may be sent again at once.
    fn adjust(&mut self, fault: &Fault) -> bool {
        let _ = fault;
        false
    }

    /// The milliseconds the call may spend waiting out throttling.
    fn throttle_budget(&self) -> u64 {
        if Self::READS { 0 } else { 30_000 }
    }

    /// Whether a transient failure of the write may be retried: never an
    /// in-band write, and only writes whose retry converges.
    fn retry_eligible(&self) -> bool {
        false
    }

    /// Whether the write is sent again when it was never sent.
    fn retries_unsent(&self) -> bool {
        false
    }
}

/// `runs.get`.
struct GetRun(RunsGetInput);

impl Call for GetRun {
    type Output = Run;
    const NAME: &'static str = "GET /v2/runs";
    const READS: bool = true;

    fn request(&self, config: &RequestConfig, now: Timestamp) -> Request {
        let path = format!(
            "/v2/runs/{}?remoteRefBehavior={}",
            component(self.0.run_id.as_str()),
            client::ref_behavior(self.0.resolve_data)
        );
        let headers = &[("Accept", "application/cbor")];
        config.request(Method::Get, &path, headers, Vec::new(), now)
    }

    fn read(&mut self, response: &Response) -> Result<Option<Run>, Box<Fault>> {
        let value = normalize(body_value(response).map_err(parse_fault)?);
        let mut run: Run = entity(value, "run")?;
        if self.0.resolve_data.is_none() {
            run.strip_data();
        }
        Ok(Some(run))
    }

    fn refused(&self, refused: &Refusal) -> WorldError {
        match refused.status {
            404 => errors::run_not_found(self.0.run_id.as_str()),
            _ => refused.error.clone(),
        }
    }
}

/// `events.list`.
struct ListEvents {
    input: EventsListInput,
    /// Events of a full-log read whose stream was cut, kept across resumes.
    events: Vec<Event>,
    resumes: u32,
    /// The read asks for the log without step inputs.
    skips_step_inputs: bool,
    /// The backend refused to leave step inputs out.
    refused_skip: bool,
}

impl ListEvents {
    fn full_log(&self) -> bool {
        self.input.pagination.limit.is_none()
    }
}

impl Call for ListEvents {
    type Output = EventListResponse;
    const NAME: &'static str = "v4 listEvents";
    const READS: bool = true;

    fn request(&self, config: &RequestConfig, now: Timestamp) -> Request {
        let pagination = &self.input.pagination;
        let mut query = Vec::new();
        if self.full_log() {
            query.push(("returnAll", "true".to_owned()));
        }
        let resumed = self.events.last().map(|e| format!("eid:{}", e.event_id));
        if let Some(cursor) = resumed
            .or_else(|| pagination.cursor.clone())
            .filter(|c| !c.is_empty())
        {
            query.push(("cursor", cursor));
        }
        if let Some(limit) = pagination.limit {
            query.push(("limit", limit.to_string()));
        }
        let order = pagination.sort_order.unwrap_or(SortOrder::Asc);
        query.push(("sortOrder", client::name_of(&order)));
        let refs = if self.skips_step_inputs {
            "skip-step-inputs".to_owned()
        } else {
            client::ref_behavior(self.input.resolve_data)
        };
        query.push(("remoteRefBehavior", refs));
        let query: Vec<String> = query
            .iter()
            .map(|(k, v)| format!("{k}={}", form(v)))
            .collect();
        let path = format!(
            "/{}/runs/{}/events?{}",
            RequestConfig::route(config.spec_version),
            component(self.input.run_id.as_str()),
            query.join("&")
        );
        config.request(Method::Get, &path, &[], Vec::new(), now)
    }

    fn read(&mut self, response: &Response) -> Result<Option<EventListResponse>, Box<Fault>> {
        if !is_frames(response) {
            return Err(schema("v4 listEvents: unexpected content type".into()).into());
        }
        let (read, end) = read_frames(&response.body)?;
        let Some(end) = end else {
            // A cut stream: a full-log read resumes after the last event,
            // twice at most.
            if self.full_log() && !read.is_empty() && self.resumes < 2 {
                self.events.extend(read);
                self.resumes += 1;
                return Ok(None);
            }
            return Err(parse_fault(errors::world_error(
                "TRANSPORT",
                "v4 listEvents: event stream ended before its end frame".into(),
            )));
        };
        let mut data = std::mem::take(&mut self.events);
        data.extend(read);
        let has_more = field(&end, "hasMore") == Some(&Value::Bool(true));
        if self.input.resolve_data.is_none() {
            data.iter_mut().for_each(Event::strip_data);
        }
        let snapshot = field(&end, "snapshot")
            .and_then(|snapshot| {
                let seq = uint(field(snapshot, "seq"))?;
                let seq_in_band = uint(field(snapshot, "seqInBand"))?;
                (seq_in_band <= seq).then_some(EventLogSnapshot { seq, seq_in_band })
            })
            .or_else(|| client::snapshot_counts(response));
        Ok(Some(EventListResponse {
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
        }))
    }

    /// A backend that doesn't know `skip-step-inputs` refuses the read,
    /// which then asks for the inputs too.
    fn adjust(&mut self, fault: &Fault) -> bool {
        let refused = self.skips_step_inputs
            && fault.status == Some(400)
            && fault.code.as_deref() == Some("validation-error");
        if refused {
            self.skips_step_inputs = false;
            self.refused_skip = true;
        }
        refused
    }

    fn throttle_budget(&self) -> u64 {
        if self.full_log() { 30_000 } else { 0 }
    }
}

/// `events.get`.
struct GetEvent(EventsGetInput);

impl Call for GetEvent {
    type Output = EventResult;
    const NAME: &'static str = "v4 getEvent";
    const READS: bool = true;

    fn request(&self, config: &RequestConfig, now: Timestamp) -> Request {
        let path = format!(
            "/{}/runs/{}/events/{}?remoteRefBehavior=resolve",
            RequestConfig::route(config.spec_version),
            component(self.0.run_id.as_str()),
            component(self.0.event_id.as_str())
        );
        config.request(Method::Get, &path, &[], Vec::new(), now)
    }

    fn read(&mut self, response: &Response) -> Result<Option<EventResult>, Box<Fault>> {
        if !is_frames(response) {
            return Err(schema("v4 getEvent: unexpected content type".into()).into());
        }
        let (Frames::Whole(frames) | Frames::Cut(frames)) = frames::frames(&response.body)
            .map_err(|error| errors::world_error("PARSE_ERROR", error))?;
        let frame = frames
            .into_iter()
            .next()
            .ok_or_else(|| errors::world_error("", "v4 getEvent: empty frame stream".into()))?;
        let event = control(&frame.meta).unwrap_or_else(|| event(frame.meta, frame.body))?;
        Ok(Some(result(event)))
    }
}

/// `events.create`.
struct CreateEvent(EventsCreateInput);

impl Call for CreateEvent {
    type Output = EventResult;
    const NAME: &'static str = "v4 createEvent";

    fn request(&self, config: &RequestConfig, now: Timestamp) -> Request {
        let input = &self.0;
        let event_type = input.event.kind.event_type();
        let spec = input.event.spec_version;
        let executor = (event_type == EventType::RunStarted).then(|| {
            if spec >= SPEC_VERSION_SINGLE_ORCHESTRATOR {
                config.spec_version
            } else {
                config.spec_version.min(8)
            }
        });
        let route = RequestConfig::route(spec.max(executor.unwrap_or(0)));
        let resolve = matches!(event_type, EventType::RunCreated | EventType::RunStarted)
            || (event_type == EventType::StepStarted && spec < SPEC_VERSION_SINGLE_ORCHESTRATOR);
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
        let path = format!(
            "/{route}/runs/{}/events/{}",
            component(input.run_id.as_str()),
            event_type.as_str()
        );
        config.request(Method::Post, &path, FRAMES, body, now)
    }

    fn read(&mut self, response: &Response) -> Result<Option<EventResult>, Box<Fault>> {
        let requested = self.0.event.kind.event_type();
        let body = materialized(response).map_err(parse_fault)?;
        let answer = event_result(body, requested)?;
        if requested == EventType::RunCreated && answer.run.is_none() {
            return Err(schema("run_created answered without its run".into()).into());
        }
        if requested == EventType::RunStarted
            && !answer
                .run
                .as_ref()
                .is_some_and(|run| field(run, "startedAt").is_some())
        {
            return Err(schema("run_started answered without its run's startedAt".into()).into());
        }
        Ok(Some(answer.build()?))
    }

    fn refused(&self, refused: &Refusal) -> WorldError {
        let event = &self.0.event;
        let of_hook = matches!(
            event.kind.event_type(),
            EventType::HookReceived | EventType::HookDisposed
        );
        if refused.status == 404
            && refused.code.is_some()
            && !event.correlation_id.is_empty()
            && of_hook
        {
            return errors::hook_not_found(&event.correlation_id);
        }
        let mut error = refused.error.clone();
        // The backend's refusal names no token: it is the one the delivery
        // carried.
        if error.sentinel == "hook_force_claimed"
            && let EventKind::HookReceived(data) = &event.kind
        {
            error.token = Some(data.token.as_str().into());
        }
        error
    }

    /// The SDK waits out throttling of a step's outcome for the rest of the
    /// invocation, else for 30 seconds.
    fn throttle_budget(&self) -> u64 {
        let of_step = matches!(
            self.0.event.kind.event_type(),
            EventType::StepCompleted | EventType::StepRetrying
        );
        if self.0.options.after_step_body || of_step {
            15 * 60_000
        } else {
            30_000
        }
    }

    fn retry_eligible(&self) -> bool {
        use EventType::*;
        let options = &self.0.options;
        if options.in_band {
            return false;
        }
        let given = |text: &Option<String>| text.as_deref().is_some_and(|text| !text.is_empty());
        match self.0.event.kind.event_type() {
            HookReceived => given(&options.resume_id) && given(&options.resume_payload_digest),
            RunCreated | StepCreated | WaitCreated | HookCreated | RunStarted | RunCompleted
            | RunFailed | RunCancelled | StepCompleted | StepFailed | WaitCompleted
            | HookDisposed | RateCreated | RateAcquired | AttrSet => true,
            _ => false,
        }
    }
}

/// `events.createBatch`.
struct CreateEvents(EventsCreateBatchInput);

impl Call for CreateEvents {
    type Output = EventBatchResult;
    const NAME: &'static str = "v4 createEventBatch";

    fn request(&self, config: &RequestConfig, now: Timestamp) -> Request {
        let input = &self.0;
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
        let path = format!(
            "/{route}/runs/{}/events/batch",
            component(input.run_id.as_str())
        );
        config.request(Method::Post, &path, FRAMES, body, now)
    }

    fn read(&mut self, response: &Response) -> Result<Option<EventBatchResult>, Box<Fault>> {
        let events = &self.0.events;
        let mut body = materialized(response).map_err(parse_fault)?;
        let Some(Value::Array(items)) = take_field(&mut body, "results") else {
            return Err(schema("v4 createEventBatch: response has no results".into()).into());
        };
        if items.len() != events.len() {
            return Err(schema(format!(
                "v4 createEventBatch: response `results` length ({}) != {} submitted frames",
                items.len(),
                events.len()
            ))
            .into());
        }
        let mut answers = Vec::with_capacity(events.len());
        for (event, item) in events.iter().zip(items) {
            let status = uint(field(&item, "status")).unwrap_or_default() as u16;
            if status == 200 {
                answers.push(Ok(event_result(item, event.kind.event_type())?));
                continue;
            }
            let named = |name: &str| {
                field(&item, name)
                    .and_then(Value::as_text)
                    .unwrap_or_default()
            };
            let code = named("error");
            let error = errors::item_error(status, code, named("message"));
            if status == 412 && code == "in-band-superseded" {
                return Err(error.into());
            }
            answers.push(Err(error));
        }
        Ok(Some(EventBatchResult {
            events: events_of(field(&body, "events"))?,
            has_more: field(&body, "reportIncomplete") == Some(&Value::Bool(true))
                || field(&body, "hasMore") == Some(&Value::Bool(true)),
            allocated: uint(field(&body, "allocated")),
            results: answers
                .into_iter()
                .map(|answer| answer.and_then(Answer::build))
                .collect(),
        }))
    }

    fn retry_eligible(&self) -> bool {
        !self.0.in_band
            && self.0.events.iter().all(|event| {
                !matches!(
                    event.kind.event_type(),
                    EventType::StepStarted | EventType::StepRetrying
                )
            })
    }
}

/// `locks.tick`.
struct TickLock(LocksTickInput);

impl Call for TickLock {
    type Output = LockTickResult;
    const NAME: &'static str = "POST /v5/lock-ticks";

    fn request(&self, config: &RequestConfig, now: Timestamp) -> Request {
        let named = |name: &str, value: &str| (Value::Text(name.into()), Value::Text(value.into()));
        let mut body = Vec::new();
        cbor_x::encode(
            &Value::Map(vec![
                named("id", &self.0.id),
                named("deploymentId", &self.0.deployment_id),
            ]),
            &mut body,
        );
        let headers = &[
            ("Content-Type", "application/cbor"),
            ("Accept", "application/cbor"),
        ];
        config.request(Method::Post, "/v5/lock-ticks", headers, body, now)
    }

    fn read(&mut self, response: &Response) -> Result<Option<LockTickResult>, Box<Fault>> {
        let body = normalize(body_value(response).map_err(parse_fault)?);
        let next = field(&body, "next")
            .and_then(|next| uint(field(next, "at")))
            .map(|at| LockTickRef {
                id: self.0.id.clone(),
                at: Timestamp(at as i64),
            });
        Ok(Some(LockTickResult {
            lock_handoffs: errors::lock_handoffs(field(&body, "lockHandoffs")),
            next,
        }))
    }
}

/// `streams.writeMulti`.
struct WriteStream {
    input: StreamsWriteMultiInput,
    /// The chunks the pages sent so far hold.
    sent: usize,
}

impl Call for WriteStream {
    type Output = ();
    const NAME: &'static str = "PUT /v2/runs/stream";

    fn request(&self, config: &RequestConfig, now: Timestamp) -> Request {
        let input = &self.input;
        let mut body = Vec::new();
        for chunk in input
            .chunks
            .iter()
            .skip(self.sent)
            .take(MAX_CHUNKS_PER_STREAM_WRITE)
        {
            body.extend_from_slice(&(chunk.0.len() as u32).to_be_bytes());
            body.extend_from_slice(&chunk.0);
        }
        let path = format!(
            "/v2/runs/{}/stream/{}",
            component(input.run_id.as_str()),
            component(&input.name)
        );
        let headers = &[("X-Stream-Multi", "true")];
        config.request(Method::Put, &path, headers, body, now)
    }

    fn read(&mut self, _: &Response) -> Result<Option<()>, Box<Fault>> {
        self.sent += MAX_CHUNKS_PER_STREAM_WRITE;
        Ok((self.sent >= self.input.chunks.len()).then_some(()))
    }

    /// A stream append is not idempotent, so it is sent again only when it
    /// was never sent.
    fn retries_unsent(&self) -> bool {
        true
    }
}

/// One call in progress.
struct Operation<C> {
    config: RequestConfig,
    call: C,
    /// Transient retries of a write.
    retries: u32,
    /// Retries of a read after a server failure or a lost connection.
    read_retries: u32,
    /// Time spent waiting out throttling.
    throttled: u64,
    /// When the call started.
    started: Timestamp,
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

/// An answer that is an error, which no retry changes.
impl From<WorldError> for Box<Fault> {
    fn from(error: WorldError) -> Self {
        Box::new(Fault {
            error,
            status: None,
            unsent: false,
            code: None,
            retry_after: None,
            transient: false,
            agent: false,
        })
    }
}

impl<C: Call> Operation<C> {
    fn new(config: RequestConfig, call: C, now: Timestamp) -> Self {
        Self {
            config,
            call,
            retries: 0,
            read_retries: 0,
            throttled: 0,
            started: now,
        }
    }

    /// The request the call sends now.
    fn request(&self, now: Timestamp) -> Request {
        self.call.request(&self.config, now)
    }

    /// The fault of a refused request.
    fn refused(&self, refused: Refusal) -> Fault {
        Fault {
            error: self.call.refused(&refused),
            status: Some(refused.status),
            unsent: false,
            code: refused.code,
            retry_after: refused.retry_after,
            transient: refused.status >= 500,
            agent: matches!(refused.status, 500 | 502 | 503 | 504),
        }
    }

    /// How long to wait before trying again, or `None` to give up.
    fn decide(&mut self, now: Timestamp, fault: &Fault) -> Option<u64> {
        if self.call.adjust(fault) {
            return Some(0);
        }
        if C::READS && fault.agent && self.read_retries < 5 {
            self.read_retries += 1;
            let backoff = match fault.retry_after {
                Some(seconds) if seconds > 0.0 => (seconds * 1000.0) as u64,
                _ => 500 << (self.read_retries - 1),
            };
            return Some(backoff.min(30_000));
        }
        if fault.status == Some(429) && fault.error.sentinel == "throttled" {
            return self.throttle(now, fault);
        }
        if C::READS {
            return None;
        }
        if fault.status == Some(503) && fault.code.as_deref() == Some("start-hook-run-pending") {
            let wait = (fault.retry_after.unwrap_or(1.0) * 1000.0) as u64;
            let elapsed = (now.0 - self.started.0).max(0) as u64;
            return (elapsed + wait <= 30_000 && self.before_deadline(now, wait)).then_some(wait);
        }
        if fault.unsent && self.call.retries_unsent() && self.retries < 5 {
            let backoff = 500 << self.retries;
            self.retries += 1;
            return Some(backoff);
        }
        if fault.transient && self.call.retry_eligible() && self.retries < 2 {
            let backoff = 100 << self.retries;
            self.retries += 1;
            return Some(backoff);
        }
        None
    }

    /// A wait out of throttling, within the call's budget.
    fn throttle(&mut self, now: Timestamp, fault: &Fault) -> Option<u64> {
        let wait = (fault.retry_after.unwrap_or(1.0).max(1.0) * 1000.0) as u64;
        if self.throttled + wait > self.call.throttle_budget() || !self.before_deadline(now, wait) {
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
fn parse_fault(error: WorldError) -> Box<Fault> {
    Box::new(Fault {
        transient: matches!(error.sentinel.as_str(), "PARSE_ERROR" | "TRANSPORT"),
        error,
        status: None,
        unsent: false,
        code: None,
        retry_after: None,
        agent: false,
    })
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

#[cfg(test)]
#[path = "storage_tests.rs"]
mod tests;
