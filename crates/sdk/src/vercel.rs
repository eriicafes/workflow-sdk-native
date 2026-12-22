//! Vercel's World: runs stored by Vercel's workflow API and messages carried
//! by Vercel Queues, as `@workflow/world-vercel` runs them.
//!
//! Vercel Queues pushes each message to the function its queue trigger
//! names, the deployment's flow route. [`queue()`] returns the route's
//! handler, which executes each message with an executor, from any HTTP
//! framework, while the rest of the app uses the same World as its client:
//!
//! ```ignore
//! let world = workflow::vercel::VercelWorld::from_env();
//! let flow = workflow::vercel::queue(world.clone(), workflow::Registry::registered());
//! // In the flow route's function, with the request as `http::Request<Bytes>`:
//! let response = flow.handle(request).await;
//! ```
//!
//! Inside a Vercel deployment, [`Options::from_env`] reads everything from
//! the variables Vercel sets. Outside one, a client names a Vercel token
//! and its project in [`Options`].
//!
//! Its client calls go to the same API, analytics included. A read of a
//! stream's chunks answers at once, without waiting for a chunk.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use workflow_native_core::protocol::world::{RunsGetEncryptionKeyInput, RunsGetInput};

use bytes::Bytes;
use workflow_native_core::protocol::client::{ClientCall, ClientResult};
use workflow_native_core::protocol::entities::Hook;
use workflow_native_core::protocol::payload::Payload as Chunk;
use workflow_native_core::protocol::queue::{
    QueueBatchInput, QueueHandlerResult, QueueInput, QueueMeta, QueueOptions, QueuePayload,
    QueueResult,
};
use workflow_native_core::protocol::time::{Millis, Timestamp};
use workflow_native_core::protocol::world::{
    Capabilities, Features, WorldCall, WorldError, WorldErrorCode, WorldResult,
};
use workflow_native_world_vercel::deployments;
use workflow_native_world_vercel::queue::{
    self, Ack, Delivery, Envelope, Outgoing, Queue, Route, SendFailure,
};
use workflow_native_world_vercel::run_id::{self, RunIds};
use workflow_native_world_vercel::{
    ClientOperation, Config, Failure, FailureKind, Operation, Outcome, Request, Response, Step,
    keys,
};

pub use workflow_native_world_vercel::Project;

use crate::runtime::now;
use crate::world::{BoundExecutor, BoxFuture, Executor, Runtime, World, world_error};

/// Returns the handler of the flow route Vercel Queues pushes `world`'s
/// messages to, which executes each with `executor`.
pub fn queue(world: VercelWorld, executor: impl Executor) -> QueueHandler {
    let runtime = Runtime::new(world.clone());
    QueueHandler {
        executor: BoundExecutor::new(executor, runtime),
        world,
    }
}

/// Returns the routes `world` serves at the root of the app's base URL:
/// the World Remote client routes under `options.prefix`, `/v1/workflow`
/// when empty, and its webhooks at
/// [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH). The client routes can
/// read and change every run, and are open unless `options` protect them.
#[cfg(feature = "server")]
pub fn http(world: VercelWorld, options: crate::server::Options) -> axum::Router {
    crate::server::routes(world, options)
}

/// Returns the handler of `world`'s RPC, which answers on `http` types.
/// Mount it at `<prefix>/rpc` behind the app's own check.
pub fn rpc(world: VercelWorld) -> crate::handlers::RpcHandler {
    crate::handlers::RpcHandler::new(world)
}

/// Returns the handler of `world`'s webhooks, which answers on `http`
/// types. Mount it at [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH)`{token}`;
/// the hook token in the URL authorizes a request.
pub fn webhook(world: VercelWorld) -> crate::handlers::WebhookHandler {
    crate::handlers::WebhookHandler::new(world)
}

/// Returns the handler of `world`'s stream reads, which answers on `http`
/// types. Mount it at `<prefix>/runs/{runId}/streams/{name}` behind the
/// same check as the RPC, and have the RPC tell clients with
/// [`RpcHandler::stream_read`](crate::handlers::RpcHandler::stream_read).
pub fn stream_read(world: VercelWorld) -> crate::handlers::StreamReadHandler {
    crate::handlers::StreamReadHandler::new(world)
}

/// The flow route's handler, which [`queue()`] returns. Clones share it.
#[derive(Clone)]
pub struct QueueHandler {
    world: VercelWorld,
    executor: BoundExecutor,
}

impl QueueHandler {
    /// Handles a delivery Vercel Queues pushed: executes its message, then
    /// acknowledges it, delivers it again or retries it, as the Workflow
    /// SDK's queue handler does. The answer is the push's response.
    pub async fn handle(&self, request: http::Request<Bytes>) -> http::Response<Bytes> {
        self.world.handle(&self.executor, request).await
    }
}

/// Where a [`VercelWorld`] sends its requests and what it authorizes them
/// with.
#[derive(Clone, Debug, Default)]
pub struct Options {
    /// The workflow server, `https://vercel-workflow.com` when empty.
    /// `from_env` reads `VERCEL_WORKFLOW_SERVER_URL`.
    pub server_url: String,
    /// The proxy a client with a project reaches the World through,
    /// `<api_url>/v1/workflow` when empty. `from_env` reads
    /// `WORKFLOW_VERCEL_BACKEND_URL`.
    pub backend_url: String,
    /// Vercel's API, `https://api.vercel.com` when empty.
    pub api_url: String,
    /// A Vercel Queues API at this URL instead of Vercel's, such as a
    /// test's. Empty for Vercel's.
    pub queue_url: String,
    /// A Vercel token, which authorizes requests in place of the OIDC
    /// token. `from_env` reads `VERCEL_TOKEN`.
    pub token: Option<String>,
    /// The deployment's OIDC token, until a pushed request brings a newer
    /// one. `from_env` reads `VERCEL_OIDC_TOKEN`.
    pub oidc_token: Option<String>,
    /// The project a client acts for. With a project and a team ID and a
    /// token, requests go through Vercel's API, as the Workflow SDK's
    /// tooling sends them.
    pub project: Option<Project>,
    /// The project whose run keys this World reads. Without one, runs are
    /// not encrypted. `from_env` reads `VERCEL_PROJECT_ID`.
    pub project_id: String,
    /// The deployment this process runs. `from_env` reads
    /// `VERCEL_DEPLOYMENT_ID`.
    pub deployment_id: String,
    /// The git branch whose newest ready preview deployment the latest
    /// deployment is resolved from when the project's environment is
    /// `preview`. It is only read outside a deployment, such as from a
    /// script: a deployment resolves from itself.
    pub git_branch: String,
    /// The environment it runs in. `from_env` reads `VERCEL_TARGET_ENV` or
    /// `VERCEL_ENV`.
    pub environment: String,
    /// The region it runs in, where its runs are created, `iad1` when
    /// empty. `from_env` reads `VERCEL_REGION`.
    pub region: String,
    /// The longest delay a message is sent with, in seconds, 23 hours when
    /// zero. `from_env` reads `VERCEL_QUEUE_MAX_DELAY_SECONDS`.
    pub max_delay: u64,
    /// Whether stream writes stay on HTTP rather than the backend's stream
    /// socket. `from_env` sets it when `WORKFLOW_STREAMS_TRANSPORT` is
    /// `http`.
    pub streams_over_http: bool,
    /// Whether this process runs in a Vercel deployment, which derives the
    /// keys of its own runs from its deployment key. `from_env` sets it
    /// when `VERCEL` is `1`.
    pub inside_vercel: bool,
    /// The deployment's key, which run keys are derived from. `from_env`
    /// decodes it from the base64 in `VERCEL_DEPLOYMENT_KEY`.
    pub deployment_key: Option<[u8; 32]>,
}

impl Options {
    /// Reads the options from the environment, as the Workflow SDK reads
    /// them in a Vercel deployment.
    pub fn from_env() -> Self {
        let var = |name: &str| std::env::var(name).unwrap_or_default();
        let some = |name: &str| Some(var(name)).filter(|value| !value.is_empty());
        let environment = some("VERCEL_TARGET_ENV").unwrap_or_else(|| var("VERCEL_ENV"));
        Options {
            server_url: var("VERCEL_WORKFLOW_SERVER_URL"),
            backend_url: var("WORKFLOW_VERCEL_BACKEND_URL"),
            api_url: String::new(),
            queue_url: String::new(),
            token: some("VERCEL_TOKEN"),
            oidc_token: some("VERCEL_OIDC_TOKEN"),
            project: None,
            project_id: var("VERCEL_PROJECT_ID"),
            deployment_id: var("VERCEL_DEPLOYMENT_ID"),
            git_branch: String::new(),
            environment,
            region: var("VERCEL_REGION"),
            max_delay: var("VERCEL_QUEUE_MAX_DELAY_SECONDS")
                .parse()
                .unwrap_or_default(),
            streams_over_http: var("WORKFLOW_STREAMS_TRANSPORT") == "http",
            inside_vercel: var("VERCEL") == "1",
            deployment_key: some("VERCEL_DEPLOYMENT_KEY").and_then(|key| {
                use base64::Engine;
                let key = base64::engine::general_purpose::STANDARD.decode(key).ok()?;
                <[u8; 32]>::try_from(key).ok()
            }),
        }
    }
}

/// Vercel's World. Clones share it.
#[derive(Clone)]
pub struct VercelWorld {
    inner: Arc<Inner>,
}

struct Inner {
    options: Options,
    http: reqwest::Client,
    run_ids: Mutex<RunIds>,
    /// The latest OIDC token.
    oidc_token: RwLock<Option<String>>,
    /// Run keys fetched from Vercel's API, by deployment and run.
    keys: Mutex<RunKeys>,
    /// When the backend last declined a stream socket.
    declined: Declined,
}

impl VercelWorld {
    /// Returns a World with `options`.
    pub fn new(mut options: Options) -> Self {
        if run_id::region_id(&options.region).is_none() {
            options.region = run_id::DEFAULT_REGION.to_owned();
        }
        if options.max_delay == 0 {
            options.max_delay = queue::MAX_DELAY_SECONDS;
        }
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(REQUEST_TIMEOUT)
            .build()
            .expect("the HTTP client builds");
        VercelWorld {
            inner: Arc::new(Inner {
                oidc_token: RwLock::new(options.oidc_token.clone()),
                options,
                http,
                run_ids: Mutex::new(RunIds::new()),
                keys: Mutex::default(),
                declined: Default::default(),
            }),
        }
    }

    /// Returns a World with the options [`Options::from_env`] reads.
    pub fn from_env() -> Self {
        Self::new(Options::from_env())
    }

    /// Handles a delivery Vercel Queues pushed to the flow route: executes
    /// its message, then acknowledges it, delivers it again or retries it,
    /// as the Workflow SDK's queue handler does. The answer is the push's
    /// response.
    async fn handle(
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
        if let Some((_, token)) = headers
            .iter()
            .find(|(name, value)| name == "x-vercel-oidc-token" && !value.is_empty())
        {
            *self
                .inner
                .oidc_token
                .write()
                .unwrap_or_else(|p| p.into_inner()) = Some(token.clone());
        }
        let delivery = match queue::read_push(&headers, request.body(), &self.inner.options.region)
        {
            Ok(delivery) => delivery,
            Err(error) => return reply(400, &error),
        };
        let queue = self.queue();
        let delivery = if delivery.needs_receive() {
            let request = queue.receive_request(&delivery, now());
            let received = match self.send(&request).await {
                Outcome::Response(response) => queue::read_received(delivery, &response, now()),
                Outcome::Failed(failure) => Err(failure.message),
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
        match self.process(executor, &queue, &delivery).await {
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
            .unwrap_or_else(|| self.inner.options.deployment_id.clone());
        let message = envelope.payload;
        let single = message
            .invoke()
            .is_some_and(|run| queue::is_single_orchestrator(run) && queue::is_orchestrator(run));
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
            let result = match self.send(&request()).await {
                Outcome::Response(response) => read(&response),
                Outcome::Failed(failure) => Err(failure.message),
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
                if let Outcome::Response(response) = world.send(&request).await
                    && let Err(error) = queue::read_visibility(&response)
                {
                    tracing::warn!(message_id = delivery.message_id, %error, "renewing a Vercel Queues lease failed");
                }
            }
        }))
    }

    /// The client of the World's storage, authorized by the latest token.
    fn config(&self) -> Config {
        let options = &self.inner.options;
        let spec_version = workflow_native_core::protocol::SPEC_VERSION;
        if let Some((project, token)) = self.proxy() {
            let mut config = Config::proxy(&options.api_url, project, token, spec_version);
            if !options.backend_url.is_empty() {
                config.base_url = options.backend_url.trim_end_matches('/').to_owned();
            }
            if !options.server_url.is_empty() {
                config = config.header("x-vercel-workflow-api-url", &options.server_url);
            }
            return config;
        }
        let oidc_token = self.oidc_token();
        let config = Config::direct(
            &options.server_url,
            options.token.as_deref(),
            oidc_token.as_deref(),
            spec_version,
        );
        match &options.project {
            Some(project) => config.project(project),
            None => config,
        }
    }

    /// The project and token requests go through Vercel's API with, as the
    /// Workflow SDK's `usingProxy` sends them.
    fn proxy(&self) -> Option<(&Project, &String)> {
        let options = &self.inner.options;
        let project = options.project.as_ref()?;
        let token = options.token.as_ref()?;
        (!project.project_id.is_empty() && !project.team_id.is_empty()).then_some((project, token))
    }

    /// The client of Vercel Queues: through Vercel's API, under the
    /// storage's URL, when requests go through it.
    fn queue(&self) -> Queue {
        let options = &self.inner.options;
        let config = self.config();
        let route = if !options.queue_url.is_empty() {
            Route::Url(options.queue_url.clone())
        } else if self.proxy().is_some() {
            Route::Proxy(config.base_url.clone())
        } else {
            Route::Direct
        };
        let headers = match &route {
            Route::Proxy(_) => config.headers.clone(),
            _ => options
                .token
                .clone()
                .or_else(|| self.oidc_token())
                .map(|token| vec![("Authorization".to_owned(), format!("Bearer {token}"))])
                .unwrap_or_default(),
        };
        Queue {
            route,
            headers,
            deployment_id: options.deployment_id.clone(),
            region: options.region.clone(),
            max_delay: options.max_delay,
        }
    }

    fn oidc_token(&self) -> Option<String> {
        self.inner
            .oidc_token
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .or_else(|| {
                std::env::var("VERCEL_OIDC_TOKEN")
                    .ok()
                    .filter(|token| !token.is_empty())
            })
    }

    /// Answers a call the World's storage serves.
    async fn operate(&self, call: WorldCall) -> Result<WorldResult, WorldError> {
        let mut operation = Operation::new(&self.config(), call);
        let mut step = operation.start(now());
        loop {
            step = match step {
                Step::Send(request) => {
                    let outcome = self.send(&request).await;
                    operation.receive(now(), outcome)
                }
                Step::Sleep(millis) => {
                    tokio::time::sleep(Duration::from_millis(millis.0)).await;
                    operation.wake(now())
                }
                Step::Done(result) => return result,
            };
        }
    }

    /// Answers a client call the World's storage serves.
    async fn operate_client(&self, call: ClientCall) -> Result<ClientResult, WorldError> {
        let mut operation = ClientOperation::new(&self.config(), call);
        let mut step = operation.start(now());
        loop {
            step = match step {
                Step::Send(request) => {
                    let outcome = self.send(&request).await;
                    operation.receive(now(), outcome)
                }
                Step::Sleep(millis) => {
                    tokio::time::sleep(Duration::from_millis(millis.0)).await;
                    operation.wake(now())
                }
                Step::Done(result) => return result,
            };
        }
    }

    /// Sends a message, retrying failures Vercel Queues may not repeat.
    async fn send_message(&self, queue: &Queue, outgoing: Outgoing) -> Result<String, WorldError> {
        let started = now();
        let mut attempt = 0;
        loop {
            let request = queue.send_request(&outgoing, now());
            let failure = match self.send(&request).await {
                Outcome::Response(response) => match queue::read_send(&response, now()) {
                    Ok(id) => return Ok(id),
                    Err(failure) => failure,
                },
                Outcome::Failed(failure) => SendFailure::transport(failure.message),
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
            let failure = match self.send(&request).await {
                Outcome::Response(response) => {
                    match queue::read_batch(&response, messages.len(), deployment_id, now()) {
                        Ok(results) => return results,
                        Err(failure) => failure,
                    }
                }
                Outcome::Failed(failure) => SendFailure::transport(failure.message),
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
        let options = &self.inner.options;
        let project_id = match &options.project {
            Some(project) if !project.project_id.is_empty() => project.project_id.clone(),
            _ => options.project_id.clone(),
        };
        if project_id.is_empty() {
            return Ok(None);
        }
        if options.inside_vercel
            && (deployment_id.is_empty() || deployment_id == options.deployment_id)
        {
            return Ok(options
                .deployment_key
                .map(|key| keys::derive_run_key(&key, &project_id, run_id).to_vec()));
        }
        let cache_key = (deployment_id.to_owned(), run_id.to_owned());
        if let Some(key) = lock(&self.inner.keys).get(&cache_key) {
            return Ok(key.clone());
        }
        let token = options.token.clone().or_else(|| self.oidc_token());
        let team_id = options
            .project
            .as_ref()
            .map(|project| project.team_id.as_str())
            .filter(|id| !id.is_empty());
        let request = keys::run_key_request(
            &options.api_url,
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
        let options = &self.inner.options;
        let project = options.project.as_ref();
        let project_id = project
            .map(|project| project.project_id.clone())
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| options.project_id.clone());
        let team_id = project
            .map(|project| project.team_id.as_str())
            .filter(|id| !id.is_empty());
        if options.deployment_id.is_empty() && project_id.is_empty() {
            return Err(world_error(
                WorldErrorCode::InvalidArgument,
                "resolving the latest deployment needs the current deployment \
                 (VERCEL_DEPLOYMENT_ID) or a project ID",
            ));
        }
        let token = if options.inside_vercel {
            self.oidc_token().or_else(|| options.token.clone())
        } else {
            options.token.clone().or_else(|| self.oidc_token())
        };
        if token.is_none() {
            return Err(world_error(
                WorldErrorCode::InvalidArgument,
                "Cannot resolve latest deployment: no OIDC token or VERCEL_TOKEN available",
            ));
        }
        let mut current = options.deployment_id.clone();
        if current.is_empty() {
            let environment = project
                .map(|project| project.environment.as_str())
                .filter(|environment| !environment.is_empty())
                .unwrap_or(&options.environment);
            let request = deployments::source_deployment_request(
                &options.api_url,
                token.as_deref(),
                &project_id,
                environment,
                Some(&options.git_branch),
                team_id,
            )?;
            let response = self.respond(&request).await?;
            current = deployments::read_source_deployment(&response, &project_id)?;
        }
        let request = deployments::latest_deployment_request(
            &options.api_url,
            token.as_deref(),
            &current,
            team_id,
        );
        let response = self.respond(&request).await?;
        deployments::read_latest_deployment(&response, &current)
    }

    /// Sends a request and answers its response, or a World error when none
    /// came.
    async fn respond(&self, request: &Request) -> Result<Response, WorldError> {
        match self.send(request).await {
            Outcome::Response(response) => Ok(response),
            Outcome::Failed(failure) => Err(world_error(WorldErrorCode::Internal, failure.message)),
        }
    }

    /// Sends a request.
    async fn send(&self, request: &Request) -> Outcome {
        let method = reqwest::Method::from_bytes(request.method.as_str().as_bytes())
            .expect("a valid method");
        let mut builder = self.inner.http.request(method, &request.url);
        for (name, value) in &request.headers {
            builder = builder.header(name, value);
        }
        if !request.body.is_empty() {
            builder = builder.body(request.body.clone());
        }
        let failed = |error: reqwest::Error| {
            let kind = if error.is_timeout() {
                FailureKind::Timeout
            } else {
                FailureKind::Transport
            };
            Outcome::Failed(Failure {
                kind,
                message: error.to_string(),
            })
        };
        let response = match builder.send().await {
            Ok(response) => response,
            Err(error) => return failed(error),
        };
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    String::from_utf8_lossy(value.as_bytes()).into_owned(),
                )
            })
            .collect();
        match response.bytes().await {
            Ok(body) => Outcome::Response(Response {
                status,
                headers,
                body: body.to_vec(),
            }),
            Err(error) => failed(error),
        }
    }
}

impl VercelWorld {
    /// Returns a writer that sends a stream's writes over the backend's
    /// stream socket, writing through HTTP while the socket opens and when
    /// it is declined or fails. The socket is reachable with a deployment's
    /// OIDC token only, so through the API proxy, with
    /// `streams_over_http`, or for five minutes after the backend declined
    /// one, writes go through HTTP.
    fn write_session(
        &self,
        input: crate::world::StreamsCreateWriteSessionInput,
    ) -> Option<Box<dyn crate::world::StreamWriteSession>> {
        if self.proxy().is_some()
            || self.inner.options.streams_over_http
            || self.inner.declined.active()
        {
            return None;
        }
        let config = self.config();
        let url = crate::stream_socket::socket_url(
            &config.base_url,
            &input.run_id,
            &input.name,
            &input.writer_id,
        )?;
        let world = self.clone();
        let fallback = crate::world::direct_write_session(Arc::new(self.clone()), input);
        Some(crate::stream_socket::open(
            crate::stream_socket::SocketOptions {
                url,
                headers: config.headers,
                fallback,
                on_decline: Some(Box::new(move || world.inner.declined.note())),
            },
        ))
    }
}

impl World for VercelWorld {
    fn capabilities(&self) -> Capabilities {
        workflow_native_world_vercel::capabilities()
    }

    fn features(&self) -> Features {
        Features {
            max_queue_delay_ms: Some(self.inner.options.max_delay * 1000),
            ..workflow_native_world_vercel::features()
        }
    }

    fn deployment_id(&self) -> String {
        self.inner.options.deployment_id.clone()
    }

    fn environment(&self) -> String {
        self.inner.options.environment.clone()
    }

    fn resolve_latest_deployment_id(&self) -> Option<BoxFuture<'_, Result<String, WorldError>>> {
        Some(Box::pin(self.latest_deployment_id()))
    }

    fn create_run_id<'a>(&'a self, region: &'a str) -> BoxFuture<'a, Result<String, WorldError>> {
        let region = if run_id::region_id(region).is_some() {
            region
        } else {
            &self.inner.options.region
        };
        let id = lock(&self.inner.run_ids).next(region, now().0, random_bytes());
        Box::pin(std::future::ready(Ok(id)))
    }

    fn tag_run_id(&self, id: String, region: &str) -> String {
        let region = run_id::region_id(region)
            .or_else(|| run_id::region_id(&self.inner.options.region))
            .unwrap_or(1);
        id.strip_prefix("wrun_")
            .and_then(|ulid| run_id::encode(ulid, region, run_id::CURRENT_VERSION))
            .map_or(id.clone(), |tagged| format!("wrun_{tagged}"))
    }

    crate::world::namespace_accessors!();
}

impl VercelWorld {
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
                    Ok(WorldResult::EncryptionKey(key.map(Chunk)))
                }
                call => self.operate(call).await,
            }
        })
    }

    pub(crate) fn dispatch_client(
        &self,
        call: ClientCall,
    ) -> BoxFuture<'_, Result<ClientResult, WorldError>> {
        Box::pin(self.operate_client(call))
    }

    pub(crate) fn hook_by_token(
        &self,
        input: crate::world::HooksGetByTokenInput,
    ) -> BoxFuture<'_, Result<Hook, WorldError>> {
        let token = input.token;
        Box::pin(async move {
            let request = workflow_native_world_vercel::hook_request(&self.config(), &token, now());
            let response = self.respond(&request).await?;
            let mut hook = workflow_native_world_vercel::read_hook(&token, &response, now())?;
            if hook.resume_context.workflow_name.is_empty() {
                let call = WorldCall::RunsGet(RunsGetInput {
                    run_id: hook.run_id.clone(),
                });
                if let WorldResult::Run(run) = self.operate(call).await? {
                    hook.resume_context.workflow_name = run.workflow_name;
                    hook.resume_context.deployment_id = run.deployment_id;
                    hook.resume_context.run_spec_version = run.spec_version;
                }
            }
            Ok(hook)
        })
    }
}

crate::world::serve_namespaces!(VercelWorld, write_session = write_session);

/// How long one request may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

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

/// When the World may try a declined stream socket again.
#[derive(Default)]
struct Declined(Mutex<Option<std::time::Instant>>);

impl Declined {
    /// How long the World writes without a socket after a server declines
    /// one.
    const PAUSE: Duration = Duration::from_secs(5 * 60);

    /// Reports whether a socket was declined less than five minutes ago.
    fn active(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_some_and(|until| std::time::Instant::now() < until)
    }

    /// Notes that a server declined a socket.
    fn note(&self) {
        *self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) =
            Some(std::time::Instant::now() + Self::PAUSE);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stream_writes_use_the_socket_unless_told_otherwise() {
        let input = crate::world::StreamsCreateWriteSessionInput {
            run_id: workflow_native_core::protocol::ids::RunId("wrun_1".into()),
            name: "out".into(),
            writer_id: "wrtr_1".into(),
        };
        let options = Options {
            server_url: "http://127.0.0.1:9".into(),
            oidc_token: Some("t".into()),
            ..Options::default()
        };
        let world = VercelWorld::new(options.clone());
        assert!(world.write_session(input.clone()).is_some());
        world.inner.declined.note();
        assert!(world.write_session(input.clone()).is_none());
        let over_http = VercelWorld::new(Options {
            streams_over_http: true,
            ..options
        });
        assert!(over_http.write_session(input).is_none());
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
