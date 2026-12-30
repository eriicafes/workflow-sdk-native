//! The Vercel World: its configuration, its requests and the queue's
//! deliveries.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use workflow_sdk_rs_core::protocol::client::ResolveData;
use workflow_sdk_rs_core::protocol::world::{RunsGetEncryptionKeyInput, RunsGetInput};

use super::backend::{Failure, Request, Response};
use super::queue::{Ack, Delivery, Outgoing, Queue, Route, SendFailure};
use super::run_id::RunIds;
use super::storage::RequestConfig;
use super::{Project, backend, deployments, keys, queue, run_id, step_ids, storage, stream_writer};
use crate::Error;
use crate::limits::timeout;
use crate::runtime::now;
use crate::wire::delivery::Envelope;
use crate::worlds::urls::configured_public_url;
use crate::worlds::{BoundExecutor, BoxFuture, World, WorldCapabilities, env, world_error};
use bytes::Bytes;
use workflow_sdk_rs_core::protocol::client::{ClientCall, ClientResult};
use workflow_sdk_rs_core::protocol::entities::Hook;
use workflow_sdk_rs_core::protocol::payload::Payload as Chunk;
use workflow_sdk_rs_core::protocol::queue::{
    QueueBatchInput, QueueHandlerResult, QueueInput, QueueMeta, QueueOptions, QueuePayload,
    QueueResult,
};
use workflow_sdk_rs_core::protocol::time::{Millis, Timestamp};
use workflow_sdk_rs_core::protocol::world::{
    Features, WorldCall, WorldError, WorldErrorCode, WorldResult,
};

/// The OIDC token in the file `VERCEL_OIDC_TOKEN_FILE` names, else in
/// `VERCEL_OIDC_TOKEN`. As in the Workflow SDK, a file that is empty or
/// cannot be read gives no token, whatever the variable holds.
fn environment_oidc_token() -> Option<String> {
    let var = |name| std::env::var(name).ok().filter(|value| !value.is_empty());
    match var("VERCEL_OIDC_TOKEN_FILE") {
        Some(file) => read_token_file(&file),
        None => var("VERCEL_OIDC_TOKEN"),
    }
}

fn read_token_file(file: &str) -> Option<String> {
    match std::fs::read_to_string(file) {
        Ok(token) if !token.trim().is_empty() => Some(token.trim().to_owned()),
        Ok(_) => {
            tracing::warn!(file, "the Vercel OIDC token file is empty");
            None
        }
        Err(error) => {
            tracing::warn!(file, %error, "reading the Vercel OIDC token file failed");
            None
        }
    }
}

/// The header Vercel sends a function its OIDC token in.
const OIDC_TOKEN_HEADER: &str = "x-vercel-oidc-token";

/// Where a [`VercelWorld`] sends its requests and what it authorizes them
/// with. A field left empty reads the variable its documentation names, as
/// Vercel sets it in a deployment.
#[derive(Clone, Debug, Default)]
pub struct Config {
    /// The workflow server, or `VERCEL_WORKFLOW_SERVER_URL`'s, or
    /// `https://vercel-workflow.com`.
    pub server_url: String,
    /// The proxy a client with a project reaches the World through, or
    /// `WORKFLOW_VERCEL_BACKEND_URL`'s, or `<api_url>/v1/workflow`.
    pub backend_url: String,
    /// Vercel's API, `https://api.vercel.com` when empty.
    pub api_url: String,
    /// A Vercel Queues API at this URL instead of Vercel's, such as a
    /// test's. Empty for Vercel's.
    pub queue_url: String,
    /// A Vercel token, or `VERCEL_TOKEN`'s, which authorizes requests in
    /// place of the OIDC token.
    pub token: Option<String>,
    /// The project a client acts for. With a project and a team ID and a
    /// token, requests go through Vercel's API, as the Workflow SDK's
    /// tooling sends them.
    pub project: Option<Project>,
    /// The project whose run keys this World reads, or `VERCEL_PROJECT_ID`'s.
    /// Without one, runs are not encrypted.
    pub project_id: String,
    /// The deployment this process runs, or `VERCEL_DEPLOYMENT_ID`'s.
    pub deployment_id: String,
    /// The git branch whose newest ready preview deployment the latest
    /// deployment is resolved from when the project's environment is
    /// `preview`. It is only read outside a deployment, such as from a
    /// script: a deployment resolves from itself.
    pub git_branch: String,
    /// The environment it runs in, or `VERCEL_TARGET_ENV`'s, or
    /// `VERCEL_ENV`'s.
    pub environment: String,
    /// The region it runs in, where its runs are created, or
    /// `VERCEL_REGION`'s, or `iad1`.
    pub region: String,
    /// The longest delay a message is sent with, in seconds, or
    /// `VERCEL_QUEUE_MAX_DELAY_SECONDS`'s, or 23 hours.
    pub max_delay: u64,
    /// Whether stream writes stay on HTTP rather than the backend's stream
    /// socket, as they also do when `WORKFLOW_STREAMS_TRANSPORT` is `http`.
    pub streams_over_http: bool,
    /// Whether this process runs in a Vercel deployment, which derives the
    /// keys of its own runs from its deployment key, as it also does when
    /// `VERCEL` is `1`.
    pub inside_vercel: bool,
    /// The deployment's key, which run keys are derived from, or the one
    /// `VERCEL_DEPLOYMENT_KEY` holds in base64.
    pub deployment_key: Option<[u8; 32]>,
    /// The app's absolute public URL, its origin and any base path, which
    /// webhook URLs are made under. Empty uses `WORKFLOW_PUBLIC_URL`,
    /// `https://$VERCEL_URL` as it is when asked, as world-vercel does, or
    /// `http://localhost:$PORT`.
    pub public_url: String,
}

impl Config {
    /// Fills the fields left empty from the environment.
    fn or_env(mut self) -> Self {
        let var = |name: &str| std::env::var(name).unwrap_or_default();
        let some = |name: &str| Some(var(name)).filter(|value| !value.is_empty());
        for (field, name) in [
            (&mut self.server_url, "VERCEL_WORKFLOW_SERVER_URL"),
            (&mut self.backend_url, "WORKFLOW_VERCEL_BACKEND_URL"),
            (&mut self.project_id, "VERCEL_PROJECT_ID"),
            (&mut self.deployment_id, "VERCEL_DEPLOYMENT_ID"),
            (&mut self.region, "VERCEL_REGION"),
        ] {
            if field.is_empty() {
                *field = var(name);
            }
        }
        if self.environment.is_empty() {
            self.environment = some("VERCEL_TARGET_ENV").unwrap_or_else(|| var("VERCEL_ENV"));
        }
        self.token = self.token.or_else(|| some("VERCEL_TOKEN"));
        if self.max_delay == 0 {
            self.max_delay = var("VERCEL_QUEUE_MAX_DELAY_SECONDS")
                .parse()
                .unwrap_or_default();
        }
        self.streams_over_http |= var("WORKFLOW_STREAMS_TRANSPORT") == "http";
        self.inside_vercel |= var("VERCEL") == "1";
        self.deployment_key = self.deployment_key.or_else(|| {
            use base64::Engine;
            let key = base64::engine::general_purpose::STANDARD
                .decode(some("VERCEL_DEPLOYMENT_KEY")?)
                .ok()?;
            <[u8; 32]>::try_from(key).ok()
        });
        self
    }
}

/// Vercel's World. Clones share it.
#[derive(Clone)]
pub struct VercelWorld {
    pub(super) inner: Arc<Inner>,
}

pub(super) struct Inner {
    config: Config,
    spec_version: u32,
    http: reqwest::Client,
    /// How long one request to Vercel's APIs may take.
    pub(super) request_timeout: Duration,
    /// How long one request to Vercel Queues may take.
    queue_timeout: Duration,
    run_ids: Mutex<RunIds>,
    /// The OIDC token of the latest request that brought one.
    oidc_token: RwLock<Option<String>>,
    /// Run keys fetched from Vercel's API, by deployment and run.
    keys: Mutex<RunKeys>,
    /// When the backend last declined a stream socket.
    declined: crate::stream_socket::Declined,
    /// When the backend last refused to leave step inputs out of a log.
    pub(super) keeps_step_inputs: crate::stream_socket::Declined,
}

impl VercelWorld {
    /// Returns a World with `config`. A public URL that is not an absolute
    /// `http` or `https` URL is refused.
    pub fn new(config: Config) -> Result<Self, Error> {
        let mut config = config.or_env();
        config.public_url = configured_public_url(Some(&config.public_url))?.unwrap_or_default();
        if run_id::region_id(&config.region).is_none() {
            config.region = run_id::DEFAULT_REGION.to_owned();
        }
        if config.max_delay == 0 {
            config.max_delay = queue::MAX_DELAY_SECONDS;
        }
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("the HTTP client builds");
        Ok(VercelWorld {
            inner: Arc::new(Inner {
                oidc_token: RwLock::new(None),
                spec_version: env::spec_version(storage::capabilities().minted_spec_version())?,
                config,
                http,
                request_timeout: timeout(
                    "WORKFLOW_REQUEST_TIMEOUT_MS",
                    Duration::from_secs(60),
                    Duration::from_secs(10),
                    MAX_TIMEOUT,
                ),
                queue_timeout: timeout(
                    "WORKFLOW_VERCEL_QUEUE_TIMEOUT_MS",
                    Duration::from_secs(30),
                    Duration::from_secs(5),
                    MAX_TIMEOUT,
                ),
                run_ids: Mutex::new(RunIds::new()),
                keys: Mutex::default(),
                declined: Default::default(),
                keeps_step_inputs: Default::default(),
            }),
        })
    }

    /// Handles a delivery Vercel Queues pushed to the flow route: executes
    /// its message, then acknowledges it, delivers it again or retries it,
    /// as the Workflow SDK's queue handler does. The answer is the push's
    /// response.
    pub(super) async fn handle(
        &self,
        executor: &BoundExecutor,
        request: http::Request<Bytes>,
    ) -> http::Response<Bytes> {
        if request.method() != http::Method::POST {
            return reply(405, "method not allowed");
        }
        let headers: Vec<(String, String)> = request
            .headers()
            .iter()
            .filter_map(|(name, value)| {
                Some((name.as_str().to_owned(), value.to_str().ok()?.to_owned()))
            })
            .collect();
        if let Some((_, token)) = headers.iter().find(|(name, _)| name == OIDC_TOKEN_HEADER) {
            self.set_oidc_token(token);
        }
        let delivery = match queue::read_push(&headers, request.body(), &self.inner.config.region) {
            Ok(delivery) => delivery,
            Err(error) => return reply(400, &error),
        };
        let queue = self.queue();
        let delivery = if delivery.needs_receive() {
            let request = queue.receive_request(&delivery, now());
            let received = match self.send_queue(&request).await {
                Ok(response) => queue::read_received(delivery, &response, now()),
                Err(failure) => Err(failure.message),
            };
            match received {
                Ok(Some(delivery)) => delivery,
                Ok(None) => return success(),
                Err(error) => return reply(500, &error),
            }
        } else {
            delivery
        };
        let _lease = self.renew_lease(&queue, &delivery);
        // The platform's ID of this request, as the Workflow SDK reads it
        // from `x-vercel-id`.
        let request_id = headers
            .iter()
            .find(|(name, value)| name == "x-vercel-id" && !value.trim().is_empty())
            .map(|(_, value)| value.trim().to_owned());
        match self.process(executor, &queue, &delivery, request_id).await {
            Ok(()) => success(),
            Err(error) => {
                tracing::warn!(message_id = delivery.message_id, %error, "settling a Vercel Queues delivery failed");
                reply(500, &error)
            }
        }
    }

    /// Runs a delivery's message, again for each message Vercel Queues
    /// coalesced into it, and settles it as the Workflow SDK's
    /// `deliveryCallback` does.
    async fn process(
        &self,
        executor: &BoundExecutor,
        queue: &Queue,
        delivery: &Delivery,
        request_id: Option<String>,
    ) -> Result<(), String> {
        let envelope = match Envelope::decode(&delivery.body) {
            Ok(envelope) => envelope,
            Err(error) => {
                tracing::warn!(message_id = delivery.message_id, %error, "a Vercel Queues message does not decode");
                return self.retry(queue, delivery).await;
            }
        };
        let deployment_id = envelope
            .deployment_id
            .clone()
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| self.inner.config.deployment_id.clone());
        let message = envelope.payload;
        step_ids::collect_for(message.invoke().is_some_and(|run| run.step_id.is_some()));
        let single = message
            .invoke()
            .is_some_and(|run| queue::is_single_orchestrator(run) && queue::is_orchestrator(run));
        // Every coalesced re-run shares the invocation's start.
        let started_at = crate::runtime::now();
        let mut rerun = 0;
        let mut coalesced = 0;
        loop {
            let meta = QueueMeta {
                queue_name: envelope.queue_name.clone(),
                message_id: delivery.message_id.clone(),
                attempt: delivery.attempt(),
                delivery_count: delivery.delivery_count + rerun,
                created_at: delivery.created_at,
                deployment_id: deployment_id.clone(),
                request_id: request_id.clone(),
                invocation_started_at: Some(started_at),
            };
            match executor.execute(message.clone(), meta).await {
                Ok(QueueHandlerResult {
                    timeout_seconds: None,
                }) => match self.ack(queue, delivery, coalesced).await? {
                    Ack::Done => return Ok(()),
                    Ack::Coalesced(_) if rerun >= queue::MAX_COALESCED_RERUNS => {
                        return self
                            .hand_off(
                                queue,
                                delivery,
                                &envelope.queue_name,
                                &message,
                                &deployment_id,
                            )
                            .await;
                    }
                    Ack::Coalesced(count) => {
                        rerun += 1;
                        coalesced = count;
                    }
                },
                Ok(QueueHandlerResult {
                    timeout_seconds: Some(seconds),
                }) if !single => {
                    let again = QueueInput {
                        queue_name: envelope.queue_name.clone(),
                        message: message.clone(),
                        opts: QueueOptions {
                            deployment_id,
                            delay_seconds: Some(seconds).filter(|seconds| *seconds > 0.0),
                            ..QueueOptions::default()
                        },
                    };
                    self.send_message(queue, queue.message(&again))
                        .await
                        .map_err(|error| error.message)?;
                    return self.ack(queue, delivery, 0).await.map(|_| ());
                }
                Ok(QueueHandlerResult {
                    timeout_seconds: Some(seconds),
                }) => {
                    let seconds = seconds.max(0.0).ceil() as u64;
                    if seconds == 0 {
                        return self
                            .hand_off(
                                queue,
                                delivery,
                                &envelope.queue_name,
                                &message,
                                &deployment_id,
                            )
                            .await;
                    }
                    return self
                        .visibility(
                            queue,
                            delivery,
                            seconds.min(queue::MAX_VISIBILITY_SECONDS),
                            false,
                        )
                        .await;
                }
                Err(error) => {
                    tracing::warn!(message_id = delivery.message_id, %error, "a delivery failed; Vercel Queues retries it");
                    return self.retry(queue, delivery).await;
                }
            }
        }
    }

    /// Hands a single-orchestrator message off to its next delivery, or
    /// continues it on a new message when the old one nears its end.
    async fn hand_off(
        &self,
        queue: &Queue,
        delivery: &Delivery,
        queue_name: &str,
        message: &QueuePayload,
        deployment_id: &str,
    ) -> Result<(), String> {
        if queue::rotation(delivery, now()).is_some()
            && let Some(next) = message.invoke().and_then(queue::continuation)
        {
            let next = QueueInput {
                queue_name: queue_name.to_owned(),
                message: QueuePayload::Invoke(Box::new(next)),
                opts: QueueOptions {
                    deployment_id: deployment_id.to_owned(),
                    delay_seconds: Some(queue::ROTATION_DELAY_SECONDS as f64),
                    ..QueueOptions::default()
                },
            };
            self.send_message(queue, queue.message(&next))
                .await
                .map_err(|error| error.message)?;
            return self.ack(queue, delivery, 0).await.map(|_| ());
        }
        self.visibility(queue, delivery, 0, true).await
    }

    /// Delivers a failed message again after its backoff.
    async fn retry(&self, queue: &Queue, delivery: &Delivery) -> Result<(), String> {
        let seconds = queue::retry_seconds(delivery.delivery_count, None, random());
        self.visibility(queue, delivery, seconds, false).await
    }

    async fn ack(&self, queue: &Queue, delivery: &Delivery, coalesced: u32) -> Result<Ack, String> {
        self.directive(
            || queue.ack_request(delivery, coalesced, now()),
            queue::read_ack,
        )
        .await
    }

    async fn visibility(
        &self,
        queue: &Queue,
        delivery: &Delivery,
        seconds: u64,
        handoff: bool,
    ) -> Result<(), String> {
        self.directive(
            || queue.visibility_request(delivery, seconds, handoff, now()),
            |response| queue::read_visibility(response).map(|_| ()),
        )
        .await
    }

    /// Sends a request that settles a delivery, three times at most.
    async fn directive<T>(
        &self,
        request: impl Fn() -> Request,
        read: impl Fn(&Response) -> Result<T, String>,
    ) -> Result<T, String> {
        let mut attempt = 1;
        loop {
            let result = match self.send_queue(&request()).await {
                Ok(response) => read(&response),
                Err(failure) => Err(failure.message),
            };
            match result {
                Ok(value) => return Ok(value),
                Err(error) if attempt >= DIRECTIVE_ATTEMPTS => return Err(error),
                Err(_) => {
                    attempt += 1;
                    tokio::time::sleep(DIRECTIVE_DELAY).await;
                }
            }
        }
    }

    /// Keeps a delivery's lease while it runs: the guard stops renewing it
    /// when dropped.
    fn renew_lease(&self, queue: &Queue, delivery: &Delivery) -> LeaseGuard {
        let world = self.clone();
        let queue = queue.clone();
        let delivery = delivery.clone();
        LeaseGuard(tokio::spawn(async move {
            loop {
                tokio::time::sleep(LEASE_RENEWAL).await;
                let request =
                    queue.visibility_request(&delivery, queue::LEASE_SECONDS, false, now());
                if let Ok(response) = world.send_queue(&request).await
                    && let Err(error) = queue::read_visibility(&response)
                {
                    tracing::warn!(message_id = delivery.message_id, %error, "renewing a Vercel Queues lease failed");
                }
            }
        }))
    }

    /// The client of the World's storage, authorized by the latest token.
    pub(super) fn request_config(&self) -> RequestConfig {
        let config = &self.inner.config;
        let spec_version = self.inner.spec_version;
        if let Some((project, token)) = self.proxy() {
            let mut requests = RequestConfig::proxy(&config.api_url, project, token, spec_version);
            if !config.backend_url.is_empty() {
                requests.base_url = config.backend_url.trim_end_matches('/').to_owned();
            }
            if !config.server_url.is_empty() {
                requests = requests.header("x-vercel-workflow-api-url", &config.server_url);
            }
            return requests;
        }
        let oidc_token = self.oidc_token();
        let requests = RequestConfig::direct(
            &config.server_url,
            config.token.as_deref(),
            oidc_token.as_deref(),
            spec_version,
        );
        match &config.project {
            Some(project) => requests.project(project),
            None => requests,
        }
    }

    /// The project and token requests go through Vercel's API with, as the
    /// Workflow SDK's `usingProxy` sends them.
    pub(super) fn proxy(&self) -> Option<(&Project, &String)> {
        let config = &self.inner.config;
        let project = config.project.as_ref()?;
        let token = config.token.as_ref()?;
        (!project.project_id.is_empty() && !project.team_id.is_empty()).then_some((project, token))
    }

    /// The client of Vercel Queues: through Vercel's API, under the
    /// storage's URL, when requests go through it.
    fn queue(&self) -> Queue {
        let config = &self.inner.config;
        let requests = self.request_config();
        let route = if !config.queue_url.is_empty() {
            Route::Url(config.queue_url.clone())
        } else if self.proxy().is_some() {
            Route::Proxy(requests.base_url.clone())
        } else {
            Route::Direct
        };
        let headers = match &route {
            Route::Proxy(_) => requests.headers.clone(),
            _ => config
                .token
                .clone()
                .or_else(|| self.oidc_token())
                .map(|token| vec![("Authorization".to_owned(), format!("Bearer {token}"))])
                .unwrap_or_default(),
        };
        Queue {
            route,
            headers,
            deployment_id: config.deployment_id.clone(),
            region: config.region.clone(),
            max_delay: config.max_delay,
        }
    }

    /// Takes the deployment's OIDC token from the `headers` of a request to
    /// the app, for this World's requests from then on. Vercel sends a
    /// function its token with each request, so a route that uses the World
    /// calls this first; the World's own handlers do. Outside a deployment,
    /// where any client could send the header, it does nothing.
    pub fn use_request(&self, headers: &http::HeaderMap) {
        if self.inner.config.inside_vercel
            && let Some(token) = headers.get(OIDC_TOKEN_HEADER)
            && let Ok(token) = token.to_str()
        {
            self.set_oidc_token(token);
        }
    }

    pub(super) fn set_oidc_token(&self, token: &str) {
        if !token.is_empty() {
            *self
                .inner
                .oidc_token
                .write()
                .unwrap_or_else(|p| p.into_inner()) = Some(token.to_owned());
        }
    }

    /// The deployment's OIDC token, found where the Workflow SDK finds it: in
    /// the latest request to the app, else in the environment.
    fn oidc_token(&self) -> Option<String> {
        self.inner
            .oidc_token
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .or_else(environment_oidc_token)
    }

    /// Sends a message, retrying failures Vercel Queues may not repeat.
    async fn send_message(&self, queue: &Queue, outgoing: Outgoing) -> Result<String, WorldError> {
        let started = now();
        let mut attempt = 0;
        loop {
            let request = queue.send_request(&outgoing, now());
            let failure = match self.send_queue(&request).await {
                Ok(response) => match queue::read_send(&response, now()) {
                    Ok(id) => return Ok(id),
                    Err(failure) => failure,
                },
                Err(failure) => SendFailure::transport(failure.message),
            };
            attempt += 1;
            match send_backoff(&failure, attempt, started) {
                Some(delay) => tokio::time::sleep(delay).await,
                None => return Err(failure.error(&outgoing.deployment_id)),
            }
        }
    }

    /// Sends messages in batches of one region, deployment and topic.
    async fn send_batch(
        &self,
        queue: &Queue,
        batch: QueueBatchInput,
    ) -> Vec<Result<QueueResult, WorldError>> {
        let mut results: Vec<Option<Result<QueueResult, WorldError>>> =
            vec![None; batch.items.len()];
        let mut groups: BTreeMap<(String, String, String), Vec<(usize, Outgoing)>> =
            BTreeMap::new();
        for (index, item) in batch.items.into_iter().enumerate() {
            let outgoing = queue.message(&QueueInput {
                queue_name: batch.queue_name.clone(),
                message: item.message,
                opts: item.opts,
            });
            let key = (
                outgoing.region.clone(),
                outgoing.deployment_id.clone(),
                outgoing.topic.clone(),
            );
            groups.entry(key).or_default().push((index, outgoing));
        }
        for group in groups.into_values() {
            for chunk in group.chunks(queue::MAX_BATCH) {
                let (indices, messages): (Vec<usize>, Vec<Outgoing>) =
                    chunk.iter().cloned().unzip();
                for (index, result) in indices
                    .into_iter()
                    .zip(self.send_chunk(queue, &messages).await)
                {
                    results[index] = Some(result);
                }
            }
        }
        results
            .into_iter()
            .map(|result| result.expect("every message is sent"))
            .collect()
    }

    async fn send_chunk(
        &self,
        queue: &Queue,
        messages: &[Outgoing],
    ) -> Vec<Result<QueueResult, WorldError>> {
        let deployment_id = &messages[0].deployment_id;
        let boundary = format!("vqs-batch-{:016x}", u64::from_le_bytes(random_bytes()));
        let started = now();
        let mut attempt = 0;
        loop {
            let request = queue.batch_request(messages, &boundary, now());
            let failure = match self.send_queue(&request).await {
                Ok(response) => {
                    match queue::read_batch(&response, messages.len(), deployment_id, now()) {
                        Ok(results) => return results,
                        Err(failure) => failure,
                    }
                }
                Err(failure) => SendFailure::transport(failure.message),
            };
            attempt += 1;
            match send_backoff(&failure, attempt, started) {
                Some(delay) => tokio::time::sleep(delay).await,
                None => {
                    return messages
                        .iter()
                        .map(|_| Err(failure.error(deployment_id)))
                        .collect();
                }
            }
        }
    }

    /// A run's encryption key, as the Workflow SDK's
    /// `getEncryptionKeyForRun` reads it: derived from the deployment key
    /// for this deployment's runs inside Vercel, fetched from Vercel's API
    /// for another deployment's.
    async fn run_key(
        &self,
        run_id: &str,
        deployment_id: &str,
    ) -> Result<Option<Vec<u8>>, WorldError> {
        let config = &self.inner.config;
        let project_id = match &config.project {
            Some(project) if !project.project_id.is_empty() => project.project_id.clone(),
            _ => config.project_id.clone(),
        };
        if project_id.is_empty() {
            return Ok(None);
        }
        if config.inside_vercel
            && (deployment_id.is_empty() || deployment_id == config.deployment_id)
        {
            return Ok(config
                .deployment_key
                .map(|key| keys::derive_run_key(&key, &project_id, run_id).to_vec()));
        }
        let cache_key = (deployment_id.to_owned(), run_id.to_owned());
        if let Some(key) = lock(&self.inner.keys).get(&cache_key) {
            return Ok(key.clone());
        }
        let token = config.token.clone().or_else(|| self.oidc_token());
        let team_id = config
            .project
            .as_ref()
            .map(|project| project.team_id.as_str())
            .filter(|id| !id.is_empty());
        let request = keys::run_key_request(
            &config.api_url,
            token.as_deref(),
            deployment_id,
            &project_id,
            team_id,
            run_id,
        );
        let response = self.respond(&request).await?;
        let key = keys::read_run_key(&response, now())?;
        lock(&self.inner.keys).insert(cache_key, key.clone());
        Ok(key)
    }

    /// Resolves the latest deployment as the Workflow SDK's Vercel World
    /// does: Vercel's API answers for the current deployment, or, outside a
    /// deployment, for the newest ready deployment of the project in its
    /// environment, on `git_branch` for a preview. In a deployment the OIDC
    /// token, which names the deployment's own team, is preferred to a
    /// Vercel token, which may name another.
    async fn latest_deployment_id(&self) -> Result<String, WorldError> {
        let config = &self.inner.config;
        let project = config.project.as_ref();
        let project_id = project
            .map(|project| project.project_id.clone())
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| config.project_id.clone());
        let team_id = project
            .map(|project| project.team_id.as_str())
            .filter(|id| !id.is_empty());
        if config.deployment_id.is_empty() && project_id.is_empty() {
            return Err(world_error(
                WorldErrorCode::InvalidArgument,
                "resolving the latest deployment needs the current deployment \
                 (VERCEL_DEPLOYMENT_ID) or a project ID",
            ));
        }
        let token = if config.inside_vercel {
            self.oidc_token().or_else(|| config.token.clone())
        } else {
            config.token.clone().or_else(|| self.oidc_token())
        };
        if token.is_none() {
            return Err(world_error(
                WorldErrorCode::InvalidArgument,
                "Cannot resolve latest deployment: no OIDC token or VERCEL_TOKEN available",
            ));
        }
        let mut current = config.deployment_id.clone();
        if current.is_empty() {
            let environment = project
                .map(|project| project.environment.as_str())
                .filter(|environment| !environment.is_empty())
                .unwrap_or(&config.environment);
            let request = deployments::source_deployment_request(
                &config.api_url,
                token.as_deref(),
                &project_id,
                environment,
                Some(&config.git_branch),
                team_id,
            )?;
            let response = self.respond(&request).await?;
            current = deployments::read_source_deployment(&response, &project_id)?;
        }
        let request = deployments::latest_deployment_request(
            &config.api_url,
            token.as_deref(),
            &current,
            team_id,
        );
        let response = self.respond(&request).await?;
        deployments::read_latest_deployment(&response, &current)
    }

    /// Sends a request and answers its response, or a World error when none
    /// came.
    pub(super) async fn respond(&self, request: &Request) -> Result<Response, WorldError> {
        self.send(request)
            .await
            .map_err(|failure| world_error(WorldErrorCode::Internal, failure.message))
    }

    /// Sends a request.
    pub(super) async fn send(&self, request: &Request) -> Result<Response, Failure> {
        backend::send(&self.inner.http, request, self.inner.request_timeout).await
    }

    /// Sends a request to Vercel Queues.
    async fn send_queue(&self, request: &Request) -> Result<Response, Failure> {
        backend::send(&self.inner.http, request, self.inner.queue_timeout).await
    }
}

impl VercelWorld {
    /// Returns a writer that sends a stream's writes over the backend's
    /// stream socket, writing through HTTP while the socket opens and when
    /// it is declined or fails, and that settles the writes whose outcome is
    /// unknown. The socket is reachable with a deployment's OIDC token only,
    /// so through the API proxy, or with `streams_over_http`, writes go
    /// through the World's plain ones. For five minutes after the backend
    /// declined a socket, the writer opens none.
    pub(super) fn write_session(
        &self,
        input: crate::worlds::StreamsCreateWriteSessionInput,
    ) -> Option<Box<dyn crate::worlds::StreamWriteSession>> {
        if self.proxy().is_some() || self.inner.config.streams_over_http {
            return None;
        }
        use crate::stream_socket::{STREAM_SOCKET_PAUSE, escape, socket_url};
        let url = (!self.inner.declined.active())
            .then(|| {
                let path = format!(
                    "/websockets/v1/runs/{}/streams/{}?writerId={}",
                    escape(&input.run_id.0),
                    escape(&input.name),
                    escape(&input.writer_id)
                );
                socket_url(&self.request_config().base_url, &path)
            })
            .flatten();
        let (headers, declining) = (self.clone(), self.clone());
        Some(crate::stream_socket::open(
            crate::stream_socket::SocketOptions {
                url,
                headers: Box::new(move || headers.request_config().headers),
                fallback: Box::new(stream_writer::StreamWriter::new(self.clone(), input)),
                reply_timeout: Some(self.inner.request_timeout),
                on_decline: Some(Arc::new(move || {
                    declining.inner.declined.note(STREAM_SOCKET_PAUSE)
                })),
            },
        ))
    }
}

impl World for VercelWorld {
    fn capabilities(&self) -> WorldCapabilities {
        storage::capabilities()
    }

    fn spec_version(&self) -> u32 {
        self.inner.spec_version
    }

    /// The configured public URL, else
    /// [`default_public_url`](crate::worlds::default_public_url)'s.
    fn public_url(&self) -> String {
        match self.inner.config.public_url.as_str() {
            "" => crate::worlds::default_public_url(),
            url => url.to_owned(),
        }
    }

    fn get_environment(&self) -> String {
        self.inner.config.environment.clone()
    }

    fn use_request(&self, headers: &http::HeaderMap) {
        VercelWorld::use_request(self, headers)
    }

    fn resolve_latest_deployment_id(&self) -> Option<BoxFuture<'_, Result<String, WorldError>>> {
        Some(Box::pin(self.latest_deployment_id()))
    }

    fn create_run_id<'a>(&'a self, region: &'a str) -> BoxFuture<'a, Result<String, WorldError>> {
        let region = if run_id::region_id(region).is_some() {
            region
        } else {
            &self.inner.config.region
        };
        let id = lock(&self.inner.run_ids).next(region, now().0, random_bytes());
        Box::pin(std::future::ready(Ok(id)))
    }

    fn tag_run_id<'a>(
        &'a self,
        id: String,
        region: &'a str,
    ) -> BoxFuture<'a, Result<String, WorldError>> {
        let region = run_id::region_id(region)
            .or_else(|| run_id::region_id(&self.inner.config.region))
            .unwrap_or(1);
        let tagged = id
            .strip_prefix("wrun_")
            .and_then(|ulid| run_id::encode(ulid, region, run_id::CURRENT_VERSION))
            .map(|tagged| format!("wrun_{tagged}"));
        Box::pin(std::future::ready(Ok(tagged.unwrap_or(id))))
    }

    /// Collects the step for the flow route's response when it runs in
    /// the handling of an orchestrator message the route was pushed.
    fn record_step_execution(&self, step_id: &str) {
        step_ids::record(step_id);
    }

    crate::worlds::namespace_accessors!();
}

impl crate::worlds::Queue for VercelWorld {
    fn get_deployment_id(&self) -> String {
        self.inner.config.deployment_id.clone()
    }

    crate::worlds::queue_calls!();
}

impl VercelWorld {
    /// The World's features apart from its batch members and event feed.
    fn base_features(&self) -> Features {
        Features {
            max_queue_delay_ms: Some(self.inner.config.max_delay * 1000),
            ..storage::features()
        }
    }

    pub(crate) fn dispatch(
        &self,
        call: WorldCall,
    ) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
        Box::pin(async move {
            match call {
                WorldCall::Queue(input) => {
                    let queue = self.queue();
                    let outgoing = queue.message(&input);
                    let message_id = self.send_message(&queue, outgoing).await?;
                    Ok(WorldResult::Queued(QueueResult { message_id }))
                }
                WorldCall::QueueBatch(batch) => {
                    let queue = self.queue();
                    Ok(WorldResult::QueuedBatch(
                        self.send_batch(&queue, batch).await,
                    ))
                }
                WorldCall::RunsGetEncryptionKey(RunsGetEncryptionKeyInput {
                    run_id,
                    deployment_id,
                }) => {
                    let key = self.run_key(run_id.as_str(), &deployment_id).await?;
                    Ok(WorldResult::EncryptionKey(key.map(Chunk::from)))
                }
                call => self.storage_call(call).await,
            }
        })
    }

    pub(crate) fn dispatch_client(
        &self,
        call: ClientCall,
    ) -> BoxFuture<'_, Result<ClientResult, WorldError>> {
        Box::pin(self.client_call(call))
    }

    pub(crate) fn hook_by_token(
        &self,
        input: crate::worlds::HooksGetByTokenInput,
    ) -> BoxFuture<'_, Result<Hook, WorldError>> {
        let token = input.token;
        Box::pin(async move {
            let mut hook = self.hook_of_token(&token).await?;
            if hook.resume_context.workflow_name.is_empty() {
                let call = WorldCall::RunsGet(RunsGetInput {
                    run_id: hook.run_id.clone(),
                    resolve_data: ResolveData::None,
                });
                if let WorldResult::Run(run) = self.storage_call(call).await? {
                    hook.resume_context.workflow_name = run.workflow_name;
                    hook.resume_context.deployment_id = run.deployment_id;
                    hook.resume_context.run_spec_version = run.spec_version;
                }
            }
            Ok(hook)
        })
    }
}

crate::worlds::serve_namespaces!(
    VercelWorld,
    write_session = write_session,
    get_many = get_runs,
    wait_for_terminal_status = wait_run,
    cancel_many = cancel_runs,
    subscribe = subscribe_events
);

/// The longest a request's timeout may be set to.
const MAX_TIMEOUT: Duration = Duration::from_secs(120);

/// How often a delivery's lease is renewed while it runs.
const LEASE_RENEWAL: Duration = Duration::from_secs(60);

/// How many times a request that settles a delivery is sent.
const DIRECTIVE_ATTEMPTS: u32 = 3;

/// The wait between those attempts.
const DIRECTIVE_DELAY: Duration = Duration::from_millis(250);

/// Run keys by deployment and run; `None` for a run without one.
type RunKeys = BTreeMap<(String, String), Option<Vec<u8>>>;

/// Stops renewing a lease when dropped.
struct LeaseGuard(tokio::task::JoinHandle<()>);

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The wait before sending a message again, or `None` to give up.
fn send_backoff(failure: &SendFailure, attempt: u32, started: Timestamp) -> Option<Duration> {
    if attempt >= queue::SEND_MAX_ATTEMPTS {
        return None;
    }
    let jitter = Millis(u64::from(random_bytes::<1>()[0]) % 100);
    let delay = failure.retry_delay(attempt - 1, jitter)?;
    let elapsed = (now().0 - started.0).max(0) as u64;
    (elapsed + delay.0 <= queue::SEND_RETRY_BUDGET.0).then(|| Duration::from_millis(delay.0))
}

fn success() -> http::Response<Bytes> {
    respond_json(200, "{\"status\":\"success\"}".to_owned())
}

fn reply(status: u16, error: &str) -> http::Response<Bytes> {
    respond_json(status, format!("{{\"error\":{}}}", json_string(error)))
}

fn respond_json(status: u16, body: String) -> http::Response<Bytes> {
    http::Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(Bytes::from(body))
        .expect("a valid response")
}

fn json_string(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for char in text.chars() {
        match char {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            char if (char as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", char as u32)),
            char => out.push(char),
        }
    }
    out.push('"');
    out
}

fn random_bytes<const N: usize>() -> [u8; N] {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes).expect("the system has no randomness");
    bytes
}

/// A random number in `[0, 1)`.
fn random() -> f64 {
    (u64::from_le_bytes(random_bytes()) >> 11) as f64 / (1u64 << 53) as f64
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worlds::vercel::webhook;

    #[test]
    fn an_invalid_public_url_is_refused() {
        let open = |url: &str| {
            VercelWorld::new(Config {
                public_url: url.into(),
                ..Config::default()
            })
        };
        assert_eq!(
            open("https://app.example.com/").unwrap().public_url(),
            "https://app.example.com"
        );
        // A Vercel function's main returns the error as this type.
        let error: Box<dyn std::error::Error + Send + Sync> =
            open("app.example.com").err().unwrap().into();
        assert!(error.to_string().contains("app.example.com"));
    }

    #[tokio::test]
    async fn stream_writes_use_the_socket_unless_told_otherwise() {
        let input = crate::worlds::StreamsCreateWriteSessionInput {
            run_id: workflow_sdk_rs_core::protocol::ids::RunId("wrun_1".into()),
            name: "out".into(),
            writer_id: "wrtr_1".into(),
        };
        let config = Config {
            server_url: "http://127.0.0.1:9".into(),
            ..Config::default()
        };
        let world = VercelWorld::new(config.clone()).unwrap();
        world.set_oidc_token("t");
        assert!(world.write_session(input.clone()).is_some());
        world
            .inner
            .declined
            .note(crate::stream_socket::STREAM_SOCKET_PAUSE);
        assert!(world.write_session(input.clone()).is_some());
        let over_http = VercelWorld::new(Config {
            streams_over_http: true,
            ..config
        })
        .unwrap();
        assert!(over_http.write_session(input).is_none());
    }

    #[tokio::test]
    async fn a_request_ends_at_its_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let request = Request {
            method: backend::Method::Get,
            url: format!("http://{}", listener.local_addr().unwrap()),
            headers: Vec::new(),
            body: Vec::new(),
        };
        let client = reqwest::Client::new();
        let failure = backend::send(&client, &request, Duration::from_millis(50)).await;
        assert_eq!(failure.unwrap_err().kind, backend::FailureKind::Timeout);

        let world = VercelWorld::new(Config::default()).unwrap();
        assert_eq!(world.inner.request_timeout, Duration::from_secs(60));
        assert_eq!(world.inner.queue_timeout, Duration::from_secs(30));
    }

    #[test]
    fn requests_bring_the_oidc_token_inside_vercel() {
        let world = |inside_vercel| {
            let world = VercelWorld::new(Config {
                inside_vercel,
                ..Config::default()
            })
            .unwrap();
            world.set_oidc_token("first");
            world
        };
        let mut headers = http::HeaderMap::new();
        let deployed = world(true);
        deployed.use_request(&headers);
        assert_eq!(deployed.oidc_token().as_deref(), Some("first"));
        headers.insert(OIDC_TOKEN_HEADER, "second".parse().unwrap());
        deployed.use_request(&headers);
        assert_eq!(deployed.oidc_token().as_deref(), Some("second"));
        headers.insert(OIDC_TOKEN_HEADER, "".parse().unwrap());
        deployed.use_request(&headers);
        assert_eq!(deployed.oidc_token().as_deref(), Some("second"));

        headers.insert(OIDC_TOKEN_HEADER, "forged".parse().unwrap());
        let elsewhere = world(false);
        elsewhere.use_request(&headers);
        assert_eq!(elsewhere.oidc_token().as_deref(), Some("first"));
    }

    #[test]
    fn token_files_are_read_each_time() {
        let file = std::env::temp_dir().join(format!("workflow-oidc-{}", std::process::id()));
        let path = file.to_str().unwrap();
        let _ = std::fs::remove_file(&file);
        assert_eq!(read_token_file(path), None);
        for content in ["first\n", "rotated"] {
            std::fs::write(&file, content).unwrap();
            assert_eq!(read_token_file(path).as_deref(), Some(content.trim()));
        }
        std::fs::write(&file, " \n").unwrap();
        assert_eq!(read_token_file(path), None);
        std::fs::remove_file(&file).unwrap();
    }

    #[tokio::test]
    async fn handlers_take_the_request_token() {
        let world = VercelWorld::new(Config {
            server_url: "http://127.0.0.1:9".into(),
            inside_vercel: true,
            ..Config::default()
        })
        .unwrap();
        let request = |token: &str| {
            http::Request::post("/.well-known/workflow/v1/webhook/t")
                .header(OIDC_TOKEN_HEADER, token)
                .body(Bytes::new())
                .unwrap()
        };
        crate::rpc::Server::new(world.clone())
            .handle(request("rpc"))
            .await;
        assert_eq!(world.oidc_token().as_deref(), Some("rpc"));
        webhook(world.clone()).handle(request("webhook")).await;
        assert_eq!(world.oidc_token().as_deref(), Some("webhook"));
        World::use_request(&world, request("client").headers());
        assert_eq!(world.oidc_token().as_deref(), Some("client"));
        crate::set_world(world.clone());
        crate::use_request(request("free").headers());
        assert_eq!(world.oidc_token().as_deref(), Some("free"));
    }

    #[test]
    fn json_strings_escape_quotes_and_controls() {
        assert_eq!(json_string("a\"b\\c\n"), "\"a\\\"b\\\\c\\u000a\"");
    }

    #[test]
    fn sends_retry_within_their_attempts() {
        let started = now();
        let transport = SendFailure::transport("reset");
        assert!(send_backoff(&transport, 1, started).is_some());
        assert!(send_backoff(&transport, 2, started).is_some());
        assert_eq!(send_backoff(&transport, 3, started), None);
        let refused = SendFailure {
            status: Some(400),
            ..SendFailure::transport("bad")
        };
        assert_eq!(send_backoff(&refused, 1, started), None);
    }
}
