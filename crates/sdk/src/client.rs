//! Starting runs, reading their results and resuming hooks.

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use workflow_native_core::envelope::{self, Compression, Encryption, Entropy, RunKeys};
use workflow_native_core::orchestrator::check_attribute_changes;
use workflow_native_core::protocol::entities::AttributeChange;
use workflow_native_core::protocol::event::{
    EventKind, HookReceivedData, JsonValue, NewEvent, RunCreatedData,
};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, RunInput, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_native_core::protocol::status::Status;
use workflow_native_core::protocol::time::Timestamp;
use workflow_native_core::protocol::world::{
    EventsCreateInput, EventsCreateOptions, RunsGetEncryptionKeyInput, RunsGetInput, WorldError,
    WorldErrorCode,
};
use workflow_native_core::protocol::{SPEC_VERSION, entities};

use crate::children::{Lineage, PARENT_RUN_ID_ATTRIBUTE, ROOT_RUN_ID_ATTRIBUTE};
use crate::registry::Workflow;
use crate::runtime::now;
use crate::world::{BoxFuture, HooksGetByTokenInput, World, world_error};
use crate::{Error, executor};

/// A client of a World: starts runs and resumes hooks.
#[derive(Clone)]
pub struct Client {
    world: Arc<dyn World>,
}

impl Client {
    /// Returns a client of a World.
    pub fn new(world: impl World) -> Self {
        Client::from_arc(Arc::new(world))
    }

    pub(crate) fn from_arc(world: Arc<dyn World>) -> Self {
        Client { world }
    }

    /// Starts a run of a workflow: await the [`Start`] to start it as it
    /// is, or set its options first, such as
    /// `client.start(workflow, args).deployment(DeploymentId::Latest).await`.
    pub fn start<W: Workflow>(&self, workflow: W, args: W::Args) -> Start<W> {
        Start::new(Ok(self.clone()), workflow, args)
    }

    /// Returns a run to read.
    pub fn run<T>(&self, run_id: impl Into<String>) -> Run<T> {
        Run {
            id: RunId(run_id.into()),
            world: self.world.clone(),
            parent: None,
            _output: PhantomData,
        }
    }

    /// Reports whether a run has finished. A run that cannot be found is
    /// reported as finished.
    pub(crate) async fn run_finished(&self, run_id: &str) -> Result<bool, Error> {
        let input = RunsGetInput {
            run_id: RunId(run_id.to_owned()),
        };
        match self.world.runs().get(input).await {
            Ok(run) => Ok(!matches!(run.status, Status::Pending | Status::Running)),
            Err(error) if error.code == WorldErrorCode::NotFound => Ok(true),
            Err(error) => Err(world_failure(error)),
        }
    }

    /// Sends a payload to the hook that holds `token`, which resumes its
    /// workflow.
    pub async fn resume_hook<T: Serialize + ?Sized>(
        &self,
        token: &str,
        payload: &T,
    ) -> Result<(), Error> {
        let text = crate::api::encode_payload(payload)?;
        self.resume_hook_text(token, text)
            .await
            .map_err(world_failure)
    }

    /// Starts a run of the workflow `name` with an argument list as devalue
    /// text, as the Workflow SDK's `start` does: it creates the run and
    /// queues its first delivery, which creates the run itself when the
    /// creation does not land.
    async fn start_text(
        &self,
        name: &str,
        text: String,
        options: StartOptions,
    ) -> Result<RunId, Error> {
        self.start_text_with(name, text, options, None).await
    }

    /// Starts a child run of the workflow `name` for the step of `lineage`.
    pub(crate) async fn start_child_text(
        &self,
        name: &str,
        text: String,
        options: StartOptions,
        lineage: Lineage,
    ) -> Result<RunId, Error> {
        self.start_text_with(name, text, options, Some(lineage))
            .await
    }

    async fn start_text_with(
        &self,
        name: &str,
        text: String,
        options: StartOptions,
        lineage: Option<Lineage>,
    ) -> Result<RunId, Error> {
        let hook = options.hook.map(StartHook::settle).transpose()?;
        if hook.is_some() && self.world.capabilities().atomic_start_hook.is_none() {
            return Err(Error::new(
                "workflow: StartOptions::hook: the World does not create start hooks",
            ));
        }
        if let Some(id) = &options.replayed_from_run_id
            && !is_run_id(id)
        {
            return Err(Error::new(format!(
                "workflow: invalid start options: replayed_from_run_id {:.64?} is not wrun_ and a ULID",
                id
            )));
        }
        if let Some(version) = options.spec_version
            && !(1..=SPEC_VERSION).contains(&version)
        {
            return Err(Error::new(format!(
                "workflow: invalid start options: spec_version {version} is outside 1 to {SPEC_VERSION}"
            )));
        }
        let spec_version = options
            .spec_version
            .unwrap_or_else(|| self.world.spec_version());
        if hook.is_some() && spec_version < SPEC_VERSION_START_HOOKS {
            return Err(invalid_start_options(format!(
                "hook needs spec version {SPEC_VERSION_START_HOOKS} or later, but the run would be stamped {spec_version}"
            )));
        }
        let mut attributes = options.attributes;
        if options.retention == Retention::None {
            attributes.insert(RETENTION_ATTRIBUTE.to_owned(), "0".to_owned());
        }
        if let Some(lineage) = &lineage {
            attributes.insert(PARENT_RUN_ID_ATTRIBUTE.to_owned(), lineage.parent.clone());
            attributes.insert(ROOT_RUN_ID_ATTRIBUTE.to_owned(), lineage.root.clone());
        }
        if !attributes.is_empty() && spec_version < SPEC_VERSION_ATTRIBUTES {
            return Err(invalid_start_options(format!(
                "attributes and retention need spec version {SPEC_VERSION_ATTRIBUTES} or later, but the run would be stamped {spec_version}"
            )));
        }
        // The retention and the lineage are reserved attributes the SDK
        // sets.
        let allow_reserved_attributes = options.allow_reserved_attributes
            || options.retention == Retention::None
            || lineage.is_some();
        let changes: Vec<_> = attributes
            .iter()
            .map(|(key, value)| AttributeChange {
                key: key.clone(),
                value: Some(value.clone()),
            })
            .collect();
        check_attribute_changes(&changes, allow_reserved_attributes)
            .map_err(|message| Error::named("AttributeValidationError", message))?;
        let region = options.region.as_deref().unwrap_or("");
        let run_id = match &lineage {
            // Tagging is deterministic, so every attempt of the start step
            // creates the same run.
            Some(lineage) => RunId(self.world.tag_run_id(lineage.run_id.0.clone(), region)),
            None => RunId(
                self.world
                    .create_run_id(region)
                    .await
                    .map_err(world_failure)?,
            ),
        };
        let deployment_id = start_deployment_id(&*self.world, options.deployment)
            .await
            .map_err(world_failure)?;
        let keys = self.run_keys(&run_id, &deployment_id).await?;
        let encryption = keys.as_ref().map_or(Encryption::None, Encryption::Run);
        let compression =
            if options.no_argument_compression || spec_version < SPEC_VERSION_COMPRESSION {
                Compression::None
            } else {
                Compression::Zstd
            };
        let start_hook = hook.map(|hook| entities::StartHook {
            token: hook.token,
            hook_id: None,
            token_retention_until: hook
                .min_retention
                .filter(|retention| !retention.is_zero())
                .map(|retention| Timestamp(now().0 + retention.as_millis() as i64)),
            metadata: hook
                .metadata
                .map(|text| wrap_compressed(&text, Compression::Zstd, encryption)),
        });
        let mut execution_context = BTreeMap::new();
        execution_context.insert(
            "traceCarrier".to_owned(),
            JsonValue::Object(
                trace_carrier()
                    .into_iter()
                    .map(|(key, value)| (key, JsonValue::String(value)))
                    .collect(),
            ),
        );
        execution_context.insert(
            "workflowCoreVersion".to_owned(),
            JsonValue::String(env!("CARGO_PKG_VERSION").to_owned()),
        );
        execution_context.insert(
            "features".to_owned(),
            JsonValue::Object(BTreeMap::from([(
                "encryption".to_owned(),
                JsonValue::Bool(keys.is_some()),
            )])),
        );
        if let Some(id) = options.replayed_from_run_id {
            execution_context.insert("replayedFromRunId".to_owned(), JsonValue::String(id));
        }
        if let Some(lineage) = &lineage {
            execution_context.insert(
                "completionParentRunId".to_owned(),
                JsonValue::String(lineage.parent.clone()),
            );
        }
        let data = RunCreatedData {
            workflow_name: name.to_owned(),
            input: wrap_compressed(&text, compression, encryption),
            attributes,
            deployment_id,
            encryption_public_key: keys
                .as_ref()
                .map(|keys| base64_encode(&keys.public_key()))
                .unwrap_or_default(),
            execution_context,
            start_hook,
            allow_reserved_attributes,
        };
        self.create_run(run_id.clone(), data, Some(spec_version))
            .await
            .map_err(|error| {
                // A start hook's refusal is decided, and a retry of the
                // start step cannot change it.
                let decided = matches!(
                    error.sentinel.as_str(),
                    "hook_conflict" | "start_hook_rejected"
                );
                let error = world_failure(error);
                if decided { error.into_fatal() } else { error }
            })?;
        Ok(run_id)
    }

    /// Creates a run and queues its first delivery at once, as the Workflow
    /// SDK's `start` does. The queued delivery's `run_started` creates the
    /// run when the creation does not land, so only a failure to queue, or
    /// a creation refused for good, fails.
    pub(crate) async fn create_run(
        &self,
        run_id: RunId,
        data: RunCreatedData,
        spec_version: Option<u32>,
    ) -> Result<(), WorldError> {
        let prefix = queue_prefix();
        let spec_version = spec_version.unwrap_or_else(|| self.world.spec_version());
        let hooked = data.start_hook.is_some();
        let trace_carrier = match data.execution_context.get("traceCarrier") {
            Some(JsonValue::Object(carrier)) if !carrier.is_empty() => Some(
                carrier
                    .iter()
                    .filter_map(|(key, value)| match value {
                        JsonValue::String(value) => Some((key.clone(), value.clone())),
                        _ => None,
                    })
                    .collect(),
            ),
            _ => None,
        };
        let message = WorkflowInvokePayload {
            run_id: run_id.clone(),
            trace_carrier,
            run_input: Some(RunInput {
                input: data.input.clone(),
                deployment_id: data.deployment_id.clone(),
                workflow_name: data.workflow_name.clone(),
                spec_version,
                execution_context: data.execution_context.clone(),
                attributes: data.attributes.clone(),
                allow_reserved_attributes: data.allow_reserved_attributes,
                encryption_public_key: data.encryption_public_key.clone(),
                start_hook: data.start_hook.clone(),
                environment: self.world.environment(),
            }),
            ..WorkflowInvokePayload::default()
        };
        let queue = QueueInput {
            queue_name: workflow_queue_name(&prefix, &data.workflow_name),
            message: QueuePayload::Invoke(Box::new(message)),
            opts: QueueOptions {
                deployment_id: data.deployment_id.clone(),
                spec_version: Some(spec_version),
                ..QueueOptions::default()
            },
        };
        let create = EventsCreateInput {
            run_id,
            event: NewEvent {
                kind: EventKind::RunCreated(data),
                correlation_id: String::new(),
                occurred_at: None,
                consumed_through: None,
                spec_version,
            },
            options: EventsCreateOptions::default(),
        };
        if hooked {
            return self.create_hooked_run(create, queue).await;
        }
        let (created, queued) =
            tokio::join!(self.world.events().create(create), self.world.queue(queue));
        queued?;
        match created {
            // The queued delivery's run_started creates the run when the
            // creation failed for now, or created it first.
            Err(error) if !retryable(&error) && error.code != WorldErrorCode::Conflict => {
                Err(error)
            }
            _ => Ok(()),
        }
    }

    /// Creates a run with a start hook as the Workflow SDK does: queues its
    /// first delivery, then asks the World to admit the run, which decides
    /// who holds the token. A token another run holds fails with the
    /// World's `hook_conflict` error. A failure that may pass is asked
    /// again after each of [`START_HOOK_CONFIRM_DELAYS`], as is an admission
    /// the World switched off, which recorded nothing; an admitted run whose
    /// first queueing failed is queued again. A start whose outcome stays
    /// unknown fails with a `WorkflowStartError` naming the stage.
    async fn create_hooked_run(
        &self,
        create: EventsCreateInput,
        queue: QueueInput,
    ) -> Result<(), WorldError> {
        let run_id = create.run_id.clone();
        let token = match &create.event.kind {
            EventKind::RunCreated(data) => data.start_hook.as_ref().map(|hook| hook.token.clone()),
            _ => None,
        };
        let mut queue_failure = match self.world.queue(queue.clone()).await {
            Ok(_) => None,
            Err(error) if retryable(&error) => Some(error),
            Err(error) => return Err(error),
        };
        let mut attempt = 0;
        let created = loop {
            match self.world.events().create(create.clone()).await {
                Ok(created) => break created,
                Err(error) if error.sentinel == "hook_conflict" => return Err(error),
                Err(error) if !retryable(&error) && error.sentinel != "start_hook_disabled" => {
                    return Err(error);
                }
                Err(error) => {
                    if let Some(delay) = START_HOOK_CONFIRM_DELAYS.get(attempt) {
                        tokio::time::sleep(*delay).await;
                        attempt += 1;
                        continue;
                    }
                    return Err(match queue_failure {
                        Some(queued) => start_error(&run_id, "queue", queued),
                        None => start_error(&run_id, "admission", error),
                    });
                }
            }
        };
        if let Some(run) = &created.run
            && run.start_hook.as_ref().map(|hook| &hook.token) != token.as_ref()
        {
            return Err(world_error(
                WorldErrorCode::Internal,
                format!(
                    "workflow run {:?} was created, but the World did not confirm reserving its start hook token, so the start was not idempotent; the run is queued and may execute",
                    run_id.0
                ),
            ));
        }
        let mut attempt = 0;
        while queue_failure.is_some() {
            match self.world.queue(queue.clone()).await {
                Ok(_) => queue_failure = None,
                Err(error) => match START_HOOK_CONFIRM_DELAYS.get(attempt) {
                    Some(delay) if retryable(&error) => {
                        tokio::time::sleep(*delay).await;
                        attempt += 1;
                    }
                    _ => return Err(start_error(&run_id, "queue", error)),
                },
            }
        }
        Ok(())
    }

    /// Resumes a hook with a payload as devalue text, as the Workflow SDK's
    /// `resumeHook` does: it appends the hook's `hook_received` and queues
    /// its run's orchestrator.
    pub(crate) async fn resume_hook_text(
        &self,
        token: &str,
        text: String,
    ) -> Result<(), WorldError> {
        let hook = self
            .world
            .hooks()
            .get_by_token(HooksGetByTokenInput {
                token: token.to_owned(),
                ..HooksGetByTokenInput::default()
            })
            .await?;
        let keys = self
            .run_keys(&hook.run_id, &hook.resume_context.deployment_id)
            .await
            .map_err(|error| world_error(WorldErrorCode::Internal, error.to_string()))?;
        self.resume(&hook, wrap(&text, keys.as_ref()), None).await
    }

    /// Resumes a hook with a payload, as the Workflow SDK's `resumeHook`
    /// does: it appends the hook's `hook_received`, deduplicated by
    /// `resume_id` when the World deduplicates resumes, and queues its
    /// run's orchestrator.
    pub(crate) async fn resume(
        &self,
        hook: &entities::Hook,
        payload: Payload,
        resume_id: Option<String>,
    ) -> Result<(), WorldError> {
        let event = NewEvent {
            kind: EventKind::HookReceived(HookReceivedData {
                payload: Some(payload),
                workflow_name: hook.resume_context.workflow_name.clone(),
                token: hook.token.clone(),
            }),
            correlation_id: hook.hook_id.0.clone(),
            occurred_at: None,
            consumed_through: None,
            spec_version: SPEC_VERSION,
        };
        let create = EventsCreateInput {
            run_id: hook.run_id.clone(),
            event,
            options: EventsCreateOptions {
                resume_id,
                ..EventsCreateOptions::default()
            },
        };
        self.world.events().create(create).await?;
        let context = &hook.resume_context;
        let mut opts = QueueOptions {
            spec_version: Some(context.run_spec_version).filter(|spec| *spec > 0),
            ..QueueOptions::default()
        };
        if self.world.capabilities().deployment_affinity {
            opts.deployment_id = context.deployment_id.clone();
        }
        let queue = QueueInput {
            queue_name: workflow_queue_name(&queue_prefix(), &context.workflow_name),
            message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                run_id: hook.run_id.clone(),
                run_spec_version: context.run_spec_version,
                ..WorkflowInvokePayload::default()
            })),
            opts,
        };
        self.world.queue(queue).await?;
        Ok(())
    }

    /// Reads a run's key, or `None` for a run that is not encrypted.
    pub(crate) async fn run_keys(
        &self,
        run_id: &RunId,
        deployment_id: &str,
    ) -> Result<Option<RunKeys>, Error> {
        let input = RunsGetEncryptionKeyInput {
            run_id: run_id.clone(),
            deployment_id: deployment_id.to_owned(),
        };
        match self.world.runs().get_encryption_key(input).await {
            Ok(Some(Payload(key))) => {
                let key = <[u8; 32]>::try_from(key.as_slice()).map_err(|_| {
                    Error::new(format!("the run's key is {} bytes, not 32", key.len()))
                })?;
                Ok(Some(RunKeys::new(&key)))
            }
            Ok(_) => Ok(None),
            Err(error) if error.code == WorldErrorCode::Unimplemented => Ok(None),
            Err(error) => Err(world_failure(error)),
        }
    }
}

/// A run of a workflow that returns `T`.
pub struct Run<T> {
    id: RunId,
    world: Arc<dyn World>,
    /// The run that started this one in workflow code.
    parent: Option<RunId>,
    _output: PhantomData<fn() -> T>,
}

impl<T> Clone for Run<T> {
    fn clone(&self) -> Self {
        Run {
            id: self.id.clone(),
            world: self.world.clone(),
            parent: self.parent.clone(),
            _output: PhantomData,
        }
    }
}

/// How a finished run ended: its output as devalue text, or the error it
/// failed or was cancelled with.
pub(crate) enum RunOutcome {
    Completed(String),
    Failed(Error),
}

/// Where a run is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunStatus {
    /// Queued, not started.
    Pending,
    /// Started.
    Running,
    /// Returned.
    Completed,
    /// Failed.
    Failed,
    /// Cancelled.
    Cancelled,
}

impl<T: DeserializeOwned> Run<T> {
    /// The run's ID.
    pub fn id(&self) -> &str {
        &self.id.0
    }

    /// Reads the run's status; in workflow code, in a step.
    pub async fn status(&self) -> Result<RunStatus, Error> {
        if executor::in_workflow() {
            return crate::children::status(&self.id).await;
        }
        self.read_status().await
    }

    /// Waits for the run to end and returns its result: what the workflow
    /// returned, or the error it failed with.
    ///
    /// In workflow code, a run this run started is waited for on the run's
    /// child-run completion hook, which every child resumes when it
    /// finishes, so waiting holds no worker; a step then reads its outcome.
    /// Any other run is waited for by a step.
    pub async fn result(&self) -> Result<T, Error> {
        if executor::in_workflow() {
            let current = executor::with_replay(|replay| replay.run.run_id.clone());
            let child = self.parent.is_some() && self.parent == current;
            let text = crate::children::wait(&self.id, child).await?;
            return Ok(crate::devalue::from_str(&text)?);
        }
        match self.outcome().await? {
            RunOutcome::Completed(text) => Ok(crate::devalue::from_str(&text)?),
            RunOutcome::Failed(error) => Err(error),
        }
    }

    pub(crate) fn with_parent(mut self, parent: RunId) -> Self {
        self.parent = Some(parent);
        self
    }
}

impl<T> Run<T> {
    pub(crate) async fn read_status(&self) -> Result<RunStatus, Error> {
        Ok(status(&self.read().await?))
    }

    /// Waits for the run to end and returns how it ended.
    pub(crate) async fn outcome(&self) -> Result<RunOutcome, Error> {
        let mut delay = Duration::from_millis(50);
        loop {
            match self.read().await {
                Ok(run) => match status(&run) {
                    RunStatus::Completed => {
                        let text = self.open(run.output.as_ref(), &run).await?;
                        return Ok(RunOutcome::Completed(
                            text.unwrap_or_else(|| "-1".to_owned()),
                        ));
                    }
                    RunStatus::Failed => {
                        let text = self.open(run.error.as_ref(), &run).await?;
                        return Ok(RunOutcome::Failed(match text {
                            Some(text) => Error::from_devalue(&text),
                            None => Error::new(format!("run {} failed", self.id)),
                        }));
                    }
                    RunStatus::Cancelled => {
                        return Ok(RunOutcome::Failed(Error::named(
                            "WorkflowRunCancelledError",
                            format!("run {} was cancelled", self.id),
                        )));
                    }
                    RunStatus::Pending | RunStatus::Running => {}
                },
                // A run whose creation did not land yet.
                Err(error) if error.name() == "WorkflowRunNotFoundError" => {}
                Err(error) => return Err(error),
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(1));
        }
    }

    async fn read(&self) -> Result<entities::Run, Error> {
        let input = RunsGetInput {
            run_id: self.id.clone(),
        };
        match self.world.runs().get(input).await {
            Ok(run) => Ok(run),
            Err(error) if error.code == WorldErrorCode::NotFound => Err(Error::named(
                "WorkflowRunNotFoundError",
                format!("run {} not found", self.id),
            )),
            Err(error) => Err(world_failure(error)),
        }
    }

    async fn open(
        &self,
        payload: Option<&Payload>,
        run: &entities::Run,
    ) -> Result<Option<String>, Error> {
        let Some(payload) = payload else {
            return Ok(None);
        };
        let client = Client::from_arc(self.world.clone());
        let keys = if run.encryption_public_key.is_empty() {
            None
        } else {
            client.run_keys(&run.run_id, &run.deployment_id).await?
        };
        let text = envelope::open(&payload.0, keys.as_ref())
            .map_err(|error| Error::new(format!("open the run's payload: {error}")))?;
        Ok(Some(String::from_utf8_lossy(&text).into_owned()))
    }
}

/// Starts a run of a workflow on the default World: the World of the
/// running step, or else the one [`set_world`] set or the first a
/// [`Runtime`](crate::Runtime) was made for, such as a World created with
/// its executor. Await the [`Start`] to start it as it is, or set its
/// options first:
///
/// ```ignore
/// let run = workflow::start(place_order, order)
///     .deployment(DeploymentId::Latest)
///     .attributes([("customer", customer_id)])
///     .await?;
/// ```
pub fn start<W: Workflow>(workflow: W, args: W::Args) -> Start<W> {
    Start::new(default_client(), workflow, args)
}

/// Returns a handle to the run `run_id`, as the Workflow SDK's `getRun`
/// does: in workflow code a run of the World the workflow runs in, and
/// elsewhere one of the default World, as [`start`] picks it.
pub fn get_run<T>(run_id: impl Into<String>) -> Result<Run<T>, Error> {
    if let Some(world) = executor::with_replay(|replay| replay.world.clone()) {
        return Ok(Client::from_arc(world).run(run_id));
    }
    Ok(default_client()?.run(run_id))
}

/// A run to start, as [`start`] and [`Client::start`] return it. Awaiting
/// it starts the run and returns a handle to it without waiting for it to
/// finish. Each method sets one of its [`StartOptions`].
#[must_use = "a run starts only when its Start is awaited"]
pub struct Start<W: Workflow> {
    client: Result<Client, Error>,
    args: W::Args,
    options: StartOptions,
}

impl<W: Workflow> Start<W> {
    fn new(client: Result<Client, Error>, workflow: W, args: W::Args) -> Self {
        let _ = workflow;
        Start {
            client,
            args,
            options: StartOptions::default(),
        }
    }

    /// Sets every option at once, replacing those set before.
    pub fn options(mut self, options: StartOptions) -> Self {
        self.options = options;
        self
    }

    /// Sets the deployment the run starts on and stays pinned to. See
    /// [`StartOptions::deployment`].
    pub fn deployment(mut self, deployment: DeploymentId) -> Self {
        self.options.deployment = deployment;
        self
    }

    /// Adds plain-text attributes to set on the run as it is created.
    pub fn attributes<K, V>(mut self, attributes: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: Into<String>,
    {
        self.options.attributes.extend(
            attributes
                .into_iter()
                .map(|(key, value)| (key.into(), value.into())),
        );
        self
    }

    /// Permits attribute keys that start with `$`, which are reserved for
    /// framework and library code.
    pub fn allow_reserved_attributes(mut self) -> Self {
        self.options.allow_reserved_attributes = true;
        self
    }

    /// Stores the run's arguments uncompressed, for arguments that do not
    /// compress, such as media or encrypted bytes.
    pub fn no_argument_compression(mut self) -> Self {
        self.options.no_argument_compression = true;
        self
    }

    /// Sets the region the run's data lives in. See [`StartOptions::region`].
    pub fn region(mut self, region: impl Into<String>) -> Self {
        self.options.region = Some(region.into());
        self
    }

    /// Creates a hook with the run, claiming its token: a token, or a
    /// [`StartHook`] with a retention and metadata. See
    /// [`StartOptions::hook`].
    pub fn hook(mut self, hook: impl Into<StartHook>) -> Self {
        self.options.hook = Some(hook.into());
        self
    }

    /// Sets how long the run's data is kept after it finishes.
    pub fn retention(mut self, retention: Retention) -> Self {
        self.options.retention = retention;
        self
    }

    /// Sets the spec version of the run. See [`StartOptions::spec_version`].
    pub fn spec_version(mut self, version: u32) -> Self {
        self.options.spec_version = Some(version);
        self
    }

    /// Records the run as a replay of the run `run_id`. See
    /// [`StartOptions::replayed_from_run_id`].
    pub fn replayed_from(mut self, run_id: impl Into<String>) -> Self {
        self.options.replayed_from_run_id = Some(run_id.into());
        self
    }

    async fn run(self) -> Result<Run<W::Output>, Error> {
        // In workflow code, the run is a child created in the run's World.
        if let Some((parent, world)) =
            executor::with_replay(|replay| (replay.run.run_id.clone(), replay.world.clone()))
        {
            let client = Client::from_arc(world);
            let text = W::encode_args(&self.args)?;
            if self.options.hook.is_some()
                && client.world.capabilities().atomic_start_hook.is_none()
            {
                return Err(Error::new(
                    "workflow: StartOptions::hook: the World does not create start hooks",
                ));
            }
            let run_id = crate::children::start(W::NAME, text, self.options).await?;
            return Ok(client.run(run_id.0).with_parent(parent));
        }
        let client = self.client?;
        let text = W::encode_args(&self.args)?;
        let run_id = client.start_text(W::NAME, text, self.options).await?;
        Ok(client.run(run_id.0))
    }
}

impl<W: Workflow> std::future::IntoFuture for Start<W>
where
    W::Args: 'static,
{
    type Output = Result<Run<W::Output>, Error>;
    type IntoFuture = BoxFuture<'static, Self::Output>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.run())
    }
}

/// The options of a run to start, as [`Start`] sets them one at a time or
/// [`Start::options`] all at once, as the Workflow SDK's `start` takes
/// them. The default starts a run as [`start`] without options does.
#[derive(Clone, Debug, Default)]
pub struct StartOptions {
    /// The deployment the run starts on and stays pinned to. With
    /// [`DeploymentId::Latest`], a workflow that starts its next run before
    /// it finishes, such as a daily chain, moves to new code at that
    /// boundary. Use it only for runs nothing waits on the output of, since
    /// a newer deployment may return a different output. On Worlds without
    /// deployment affinity it changes nothing.
    pub deployment: DeploymentId,
    /// How long the run's data is kept after it finishes, recorded as the
    /// `$retention` attribute, which it wins over in `attributes`.
    pub retention: Retention,
    /// Plain-text attributes set on the run as it is created, within the
    /// World's limits.
    pub attributes: BTreeMap<String, String>,
    /// Permits keys in `attributes` that start with `$`, which are reserved
    /// for framework and library code.
    pub allow_reserved_attributes: bool,
    /// Stores the run's arguments uncompressed, for arguments that do not
    /// compress, such as media or encrypted bytes.
    pub no_argument_compression: bool,
    /// The region the run's data lives in and its deliveries are routed
    /// to, one of the World's regions. Only a World with regional run IDs,
    /// such as Vercel's, uses it; `None` leaves it to the World.
    pub region: Option<String>,
    /// A hook created with the run, claiming its token. When another run
    /// holds the token, no run is created and the start fails with the
    /// World's `hook_conflict` error. The workflow opens the hook with the
    /// same token. It needs a World that creates start hooks.
    pub hook: Option<StartHook>,
    /// The spec version of the run, from 1 to the SDK's; `None` uses the
    /// World's.
    pub spec_version: Option<u32>,
    /// The ID of the run this run replays, `wrun_` and a ULID, recorded in
    /// the run's execution context, so tools such as the Workflow web UI
    /// link the replay to its source.
    pub replayed_from_run_id: Option<String>,
}

/// How long a finished run's data is kept, as the run's `$retention`
/// attribute records it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Retention {
    /// The World's retention.
    #[default]
    Default,
    /// The run's data is deleted as soon as the run finishes. Its metadata,
    /// such as its ID, status and attributes, is kept.
    None,
}

/// A hook created with its run. See [`StartOptions::hook`]. A token alone
/// converts into one.
#[derive(Clone, Debug)]
pub struct StartHook {
    token: String,
    min_retention: Option<Duration>,
    metadata: Option<Result<String, String>>,
}

impl StartHook {
    /// Returns a hook that claims `token`, which must not be empty.
    pub fn new(token: impl Into<String>) -> Self {
        StartHook {
            token: token.into(),
            min_retention: None,
            metadata: None,
        }
    }

    /// Keeps the token unavailable for at least `retention` from the start,
    /// even after the run ends. Disposing the hook releases it at once.
    pub fn min_retention(mut self, retention: Duration) -> Self {
        self.min_retention = Some(retention);
        self
    }

    /// Stores `metadata` with the hook, as a payload of the run. A value
    /// that does not encode fails the start.
    pub fn metadata<T: Serialize + ?Sized>(mut self, metadata: &T) -> Self {
        self.metadata = Some(crate::api::encode_payload(metadata).map_err(|e| e.to_string()));
        self
    }

    /// Sets the hook's metadata as devalue text.
    pub(crate) fn with_metadata_text(mut self, metadata: Option<String>) -> Self {
        self.metadata = metadata.map(Ok);
        self
    }

    /// Checks the hook and returns it with its metadata encoded.
    pub(crate) fn settle(self) -> Result<SettledHook, Error> {
        if self.token.is_empty() {
            return Err(Error::new(
                "workflow: invalid start options: the hook needs a token",
            ));
        }
        let metadata = self
            .metadata
            .transpose()
            .map_err(|error| Error::new(format!("workflow: encode hook metadata: {error}")))?;
        Ok(SettledHook {
            token: self.token,
            min_retention: self.min_retention,
            metadata,
        })
    }
}

impl From<&str> for StartHook {
    fn from(token: &str) -> Self {
        StartHook::new(token)
    }
}

impl From<String> for StartHook {
    fn from(token: String) -> Self {
        StartHook::new(token)
    }
}

/// A checked [`StartHook`], its metadata as devalue text.
pub(crate) struct SettledHook {
    pub(crate) token: String,
    pub(crate) min_retention: Option<Duration>,
    pub(crate) metadata: Option<String>,
}

/// How long a start with a hook waits before asking the World again, as
/// the Workflow SDK's `START_HOOK_CONFIRM_DELAYS_MS`.
const START_HOOK_CONFIRM_DELAYS: [Duration; 3] = [
    Duration::from_millis(100),
    Duration::from_millis(300),
    Duration::from_millis(900),
];

/// The spec version a start hook needs: it rides the queue's CBOR
/// transport.
const SPEC_VERSION_START_HOOKS: u32 = 3;
/// The spec version initial attributes and retention need.
const SPEC_VERSION_ATTRIBUTES: u32 = 4;
/// The spec version from which a run's input is stored compressed.
const SPEC_VERSION_COMPRESSION: u32 = 5;

/// The attribute that records a run's retention.
const RETENTION_ATTRIBUTE: &str = "$retention";

/// The deployment a run starts on, as the Workflow SDK's `deploymentId`
/// names it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum DeploymentId {
    /// The deployment of the process that starts the run.
    #[default]
    Current,
    /// The newest deployment in the same environment as the current one,
    /// `'latest'`, on a World that resolves it, such as Vercel's. Other
    /// Worlds start the run on the current deployment, and warn once.
    Latest,
    /// The deployment with this ID.
    Id(String),
}

/// Whether a start on the latest deployment of a World that cannot resolve
/// it has been warned about.
static LATEST_NO_OP_WARNED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// The deployment a new run is pinned to, as the Workflow SDK's `start`
/// picks it. On a World with deployment affinity, a named deployment or the
/// latest one the World resolves; otherwise, and for
/// [`DeploymentId::Current`], the current one. A start on the latest
/// deployment of a World that cannot resolve it warns once.
pub(crate) async fn start_deployment_id(
    world: &dyn World,
    deployment_id: DeploymentId,
) -> Result<String, WorldError> {
    if world.capabilities().deployment_affinity {
        match deployment_id {
            DeploymentId::Current => {}
            DeploymentId::Id(id) if !id.is_empty() => return Ok(id),
            DeploymentId::Id(_) => {}
            DeploymentId::Latest => {
                if let Some(resolve) = world.resolve_latest_deployment_id() {
                    return resolve.await;
                }
                warn_latest_ignored(world);
            }
        }
    } else if deployment_id == DeploymentId::Latest {
        warn_latest_ignored(world);
    }
    Ok(world.deployment_id())
}

fn warn_latest_ignored(world: &dyn World) {
    if !LATEST_NO_OP_WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
        tracing::warn!(
            current_deployment_id = world.deployment_id(),
            "DeploymentId::Latest has no effect in this world and was ignored. It is only \
             supported by worlds with atomic deployments, such as Vercel. The run will target \
             the current deployment."
        );
    }
}

/// Sends a payload to a hook on the default World.
pub async fn resume_hook<T: Serialize + ?Sized>(token: &str, payload: &T) -> Result<(), Error> {
    default_client()?.resume_hook(token, payload).await
}

/// Sets the World [`start`] and [`resume_hook`] use.
pub fn set_world(world: impl World) {
    set_default_world(Arc::new(world), true);
}

static DEFAULT_WORLD: RwLock<Option<Arc<dyn World>>> = RwLock::new(None);

pub(crate) fn set_default_world(world: Arc<dyn World>, replace: bool) {
    let mut default = DEFAULT_WORLD
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if replace || default.is_none() {
        *default = Some(world);
    }
}

fn default_client() -> Result<Client, Error> {
    if let Some(world) = crate::step::world() {
        return Ok(Client::from_arc(world));
    }
    let default = DEFAULT_WORLD
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    default.clone().map(Client::from_arc).ok_or_else(|| {
        Error::new("no World is set: call workflow::set_world or create a World with an executor")
    })
}

fn status(run: &entities::Run) -> RunStatus {
    match run.status {
        Status::Pending => RunStatus::Pending,
        Status::Running => RunStatus::Running,
        Status::Completed => RunStatus::Completed,
        Status::Failed => RunStatus::Failed,
        Status::Cancelled => RunStatus::Cancelled,
    }
}

/// Wraps devalue text in the payload envelope, as the core wraps the
/// payloads of runs of the current spec version.
fn wrap(text: &str, keys: Option<&RunKeys>) -> Payload {
    wrap_with(text, keys.map_or(Encryption::None, Encryption::Run))
}

/// Wraps devalue text in the payload envelope with an encryption.
pub(crate) fn wrap_with(text: &str, encryption: Encryption<'_>) -> Payload {
    wrap_compressed(text, Compression::Zstd, encryption)
}

/// Wraps devalue text in the payload envelope with a compression and an
/// encryption.
pub(crate) fn wrap_compressed(
    text: &str,
    compression: Compression,
    encryption: Encryption<'_>,
) -> Payload {
    let mut seed = [0u8; 32];
    getrandom::fill(&mut seed).expect("the system has no randomness");
    Payload(envelope::wrap(
        text.as_bytes(),
        compression,
        encryption,
        &mut Entropy::new(seed),
    ))
}

/// Whether `id` is shaped as a run ID: `wrun_` and a ULID.
fn is_run_id(id: &str) -> bool {
    id.strip_prefix("wrun_").is_some_and(|ulid| {
        ulid.len() == 26
            && ulid.bytes().all(|byte| {
                byte.is_ascii_digit()
                    || (byte.is_ascii_uppercase() && !matches!(byte, b'I' | b'L' | b'O' | b'U'))
            })
            && ulid.as_bytes()[0] <= b'7'
    })
}

fn retryable(error: &WorldError) -> bool {
    matches!(
        error.code,
        WorldErrorCode::Internal
            | WorldErrorCode::DeadlineExceeded
            | WorldErrorCode::ResourceExhausted
            | WorldErrorCode::Cancelled
    )
}

/// The trace context of the calling code, as OpenTelemetry's global
/// propagator writes it, and empty outside a trace or without the
/// `opentelemetry` feature.
fn trace_carrier() -> BTreeMap<String, String> {
    #[cfg(feature = "opentelemetry")]
    {
        let mut carrier = std::collections::HashMap::new();
        opentelemetry::global::get_text_map_propagator(|propagator| {
            propagator.inject_context(&opentelemetry::Context::current(), &mut carrier)
        });
        carrier.into_iter().collect()
    }
    #[cfg(not(feature = "opentelemetry"))]
    BTreeMap::new()
}

fn invalid_start_options(message: String) -> Error {
    Error::new(format!("workflow: invalid start options: {message}"))
}

pub(crate) fn world_failure(error: WorldError) -> Error {
    match (&error.name, error.sentinel.as_str()) {
        (Some(name), _) => Error::named(name.clone(), error.message),
        (None, "hook_conflict") => Error::named("HookConflictError", error.message),
        _ => Error::new(format!("{:?}: {}", error.code, error.message)),
    }
}

/// The `WorkflowStartError` of a start with a hook that could not confirm
/// whether its run was queued or admitted, at `stage`.
fn start_error(run_id: &RunId, stage: &str, cause: WorldError) -> WorldError {
    let outcome = if stage == "queue" {
        "queued"
    } else {
        "admitted"
    };
    let mut error = world_error(
        cause.code,
        format!(
            "workflow: could not confirm whether run {} was {outcome}: {}. Retrying with the same hook token is safe while the token is held",
            run_id.0, cause.message
        ),
    );
    error.name = Some("WorkflowStartError".to_owned());
    error
}

fn base64_encode(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// Returns a new ULID: 48 bits of the time in milliseconds and 80 random
/// bits, in Crockford's base32.
pub(crate) fn ulid() -> String {
    const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let time = crate::runtime::now().0.max(0) as u128;
    let mut random = [0u8; 10];
    getrandom::fill(&mut random).expect("the system has no randomness");
    let mut value = time << 80;
    for (index, byte) in random.iter().enumerate() {
        value |= (*byte as u128) << (8 * (9 - index));
    }
    (0..26)
        .rev()
        .map(|digit| ALPHABET[((value >> (5 * digit)) & 31) as usize] as char)
        .collect()
}

/// The prefix of the queues runs are sent to: under the namespace
/// `WORKFLOW_QUEUE_NAMESPACE` names, as the Workflow SDK's are.
pub(crate) fn queue_prefix() -> String {
    workflow_native_core::protocol::queue::workflow_queue_prefix(
        &std::env::var("WORKFLOW_QUEUE_NAMESPACE").unwrap_or_default(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "testing")]
    mod hooked {
        use std::sync::Mutex;

        use workflow_native_core::protocol::client::{ClientCall, ClientResult};
        use workflow_native_core::protocol::entities::Hook;
        use workflow_native_core::protocol::queue::{QueueHandlerResult, QueueMeta};
        use workflow_native_core::protocol::world::{WorldCall, WorldResult};

        use super::*;
        use crate::runtime::{Executor, Runtime};
        use crate::testing::TestWorld;
        use crate::world::{Capabilities, Features};

        /// Executes nothing, so the runs stay as the start left them.
        struct Idle;

        impl Executor for Idle {
            fn execute<'a>(
                &'a self,
                _: &'a Runtime,
                _: QueuePayload,
                _: QueueMeta,
            ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
                Box::pin(std::future::pending())
            }
        }

        /// A World that fails the first queueings and run creations it is
        /// told to with a retryable error, and counts them.
        #[derive(Clone)]
        struct Flaky {
            world: TestWorld,
            failures: Arc<Mutex<Failures>>,
        }

        #[derive(Default)]
        struct Failures {
            queues: u32,
            creates: u32,
            queued: u32,
        }

        impl Flaky {
            fn new(queues: u32, creates: u32) -> Self {
                Flaky {
                    world: TestWorld::new(Idle),
                    failures: Arc::new(Mutex::new(Failures {
                        queues,
                        creates,
                        queued: 0,
                    })),
                }
            }

            fn dispatch(&self, call: WorldCall) -> BoxFuture<'_, Result<WorldResult, WorldError>> {
                let failing = {
                    let mut failures = self.failures.lock().unwrap();
                    let left = match &call {
                        WorldCall::Queue(_) => {
                            failures.queued += 1;
                            &mut failures.queues
                        }
                        WorldCall::EventsCreate(_) => &mut failures.creates,
                        _ => &mut 0,
                    };
                    let failing = *left > 0;
                    *left = left.saturating_sub(1);
                    failing
                };
                if failing {
                    return Box::pin(std::future::ready(Err(world_error(
                        WorldErrorCode::Internal,
                        "unavailable",
                    ))));
                }
                self.world.dispatch(call)
            }

            fn dispatch_client(
                &self,
                call: ClientCall,
            ) -> BoxFuture<'_, Result<ClientResult, WorldError>> {
                self.world.dispatch_client(call)
            }

            fn hook_by_token(
                &self,
                input: HooksGetByTokenInput,
            ) -> BoxFuture<'_, Result<Hook, WorldError>> {
                self.world.hook_by_token(input)
            }
        }

        impl World for Flaky {
            fn capabilities(&self) -> Capabilities {
                self.world.capabilities()
            }

            fn spec_version(&self) -> u32 {
                self.world.spec_version()
            }

            fn features(&self) -> Features {
                self.world.features()
            }

            crate::world::namespace_accessors!();
        }

        crate::world::serve_namespaces!(Flaky);

        fn options(token: &str) -> StartOptions {
            StartOptions {
                hook: Some(token.into()),
                ..StartOptions::default()
            }
        }

        #[tokio::test]
        async fn an_admitted_run_whose_queueing_failed_is_queued_again() {
            let world = Flaky::new(2, 1);
            let client = Client::new(world.clone());
            let run_id = client
                .start_text("workflow//t//f", "[]".into(), options("tok_a"))
                .await
                .unwrap();
            let run = world
                .runs()
                .get(crate::world::RunsGetInput { run_id })
                .await
                .unwrap();
            assert_eq!(
                run.start_hook.map(|hook| hook.token).as_deref(),
                Some("tok_a")
            );
            assert_eq!(world.failures.lock().unwrap().queued, 3);
        }

        #[tokio::test]
        async fn a_start_that_cannot_confirm_admission_names_the_stage() {
            let error = Client::new(Flaky::new(0, 10))
                .start_text("workflow//t//f", "[]".into(), options("tok_b"))
                .await
                .unwrap_err();
            assert_eq!(error.name(), "WorkflowStartError");
            assert!(
                error.message().contains("was admitted"),
                "{}",
                error.message()
            );

            let error = Client::new(Flaky::new(1, 10))
                .start_text("workflow//t//f", "[]".into(), options("tok_c"))
                .await
                .unwrap_err();
            assert!(
                error.message().contains("was queued"),
                "{}",
                error.message()
            );
        }
    }

    #[test]
    fn ulids_hold_their_time() {
        let id = ulid();
        assert_eq!(id.len(), 26);
        let created = workflow_native_core::seed::ulid_time(&id).unwrap();
        assert!((created - crate::runtime::now().0).abs() < 1000);
    }
}
