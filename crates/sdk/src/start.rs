//! Starting runs: [`start`], [`start_with`] and [`start_on`] return a
//! [`Start`], the future of the run's handle.

use std::collections::BTreeMap;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use serde::Serialize;
use workflow_sdk_rs_core::envelope::{Compression, Encryption};
use workflow_sdk_rs_core::orchestrator::check_attribute_changes;
use workflow_sdk_rs_core::protocol::entities;
use workflow_sdk_rs_core::protocol::entities::AttributeChange;
use workflow_sdk_rs_core::protocol::event::{
    CreateEventRequest, EventKind, JsonValue, RunCreatedData,
};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, RunInput, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_sdk_rs_core::protocol::time::Timestamp;
use workflow_sdk_rs_core::protocol::world::{
    EventsCreateInput, EventsCreateOptions, WorldError, WorldErrorCode,
};

use crate::argument_streams::{self, ArgumentStreams, Target};
use crate::children::{Lineage, PARENT_RUN_ID_ATTRIBUTE, ROOT_RUN_ID_ATTRIBUTE};
use crate::client::{
    Client, Run, default_client, queue_namespace, queue_prefix, queue_prefix_for, world_failure,
    wrap_compressed,
};
use crate::registry::Workflow;
use crate::resume::WriteKey;
use crate::runtime::now;
use crate::worlds::{BoxFuture, World, world_error};
use crate::worlds::{SPEC_VERSION_MAX_SUPPORTED, SPEC_VERSION_MIN_SUPPORTED};
use crate::{Error, executor};

/// Starts a run of a workflow with `args`, as the Workflow SDK's
/// `start(workflow, args)` does: in workflow code a child run in the run's
/// World, in step code a run in the step's World, and elsewhere a run in
/// the World [`set_world`](crate::set_world) set, failing when none is set.
/// Await the [`Start`] for the run's handle:
///
/// ```ignore
/// let run = workflow::start(place_order, (order_id, 4_200)).await?;
/// ```
///
/// Code with several Worlds, such as a test, names the World with
/// [`start_on`] or [`with_world`](crate::with_world) instead.
pub fn start<W: Workflow>(workflow: W, args: W::Args) -> Start<W> {
    start_with(workflow, args, StartOptions::default())
}

/// Starts a run of a workflow with `args` and options, as the Workflow
/// SDK's `start(workflow, args, options)` does, in the World [`start`]
/// picks:
///
/// ```ignore
/// let options = StartOptions::new()
///     .deployment_id(DeploymentId::Latest)
///     .attributes([("customer", customer_id)]);
/// let run = workflow::start_with(place_order, order, options).await?;
/// ```
pub fn start_with<W: Workflow>(workflow: W, args: W::Args, options: StartOptions) -> Start<W> {
    let _ = workflow;
    Start::new(default_client(), args, options)
}

/// Starts a run of a workflow with `args` in `world`, as [`start`] does in
/// the World it picks. In workflow code the run is a child run in the run's
/// World. `#[workflow]` functions also take their arguments one by one with
/// `start_on`: `place_order.start_on(&world, id, 4_200)`.
///
/// ```ignore
/// let run = workflow::start_on(&world, place_order, (order_id, 4_200)).await?;
/// ```
pub fn start_on<W: Workflow>(world: &(impl World + Clone), workflow: W, args: W::Args) -> Start<W> {
    let _ = workflow;
    let client = Client::new(world.clone());
    Start::new(Ok(client), args, StartOptions::default())
}

/// The start of a run, as [`start`] and [`start_on`] return it: a
/// future of the run's handle, which resolves once the run is created,
/// without waiting for it to finish.
///
/// In workflow code the child run's start is recorded at the call, as a
/// step's is, so it keeps its place in the run whenever it is awaited, and
/// the child is started even when the `Start` is never awaited. Elsewhere,
/// nothing happens until it is awaited. It is a future, so
/// [`future::join_all`](crate::future::join_all) and the other combinators
/// take it as it is.
#[must_use = "outside workflow code, a run starts only when its Start is awaited"]
pub struct Start<W: Workflow> {
    future: BoxFuture<'static, Result<Run<W::Output>, Error>>,
    _workflow: PhantomData<fn() -> W>,
}

impl<W: Workflow> Start<W> {
    /// Starts a run with `client`, or in workflow code a child run in the
    /// run's World, whose start step is scheduled at once.
    pub(crate) fn new(client: Result<Client, Error>, args: W::Args, options: StartOptions) -> Self {
        let replay =
            executor::with_replay(|replay| (replay.run.run_id.clone(), replay.world.clone()));
        let future = match replay {
            Some((parent, world)) => start_child::<W>(parent, world, &args, options),
            None => Box::pin(async move {
                let client = client?;
                // The handles of sources and of runs' streams in the
                // arguments claim them, for the start to pipe once its run
                // is started.
                let (text, streams) =
                    argument_streams::collect(Target::Run(None), || W::encode_args(&args));
                let run_id = client.start_text(W::NAME, text?, options, streams).await?;
                Ok(client.get_run(run_id.0))
            }),
        };
        Start {
            future,
            _workflow: PhantomData,
        }
    }
}

impl<W: Workflow> Future for Start<W> {
    type Output = Result<Run<W::Output>, Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.future.as_mut().poll(cx)
    }
}

/// Starts a child run of `W` in workflow code: schedules its start step at
/// once, and returns the future of the child's handle.
fn start_child<W: Workflow>(
    parent: RunId,
    world: std::sync::Arc<dyn World>,
    args: &W::Args,
    options: StartOptions,
) -> BoxFuture<'static, Result<Run<W::Output>, Error>> {
    let client = Client::from_arc(world);
    // The handles of the run's streams name copies the start step makes,
    // named from the run's seed.
    let (text, streams) = argument_streams::collect(Target::Child, || W::encode_args(args));
    let text = match text {
        Ok(text) => text,
        Err(error) => return Box::pin(std::future::ready(Err(error.into()))),
    };
    if options.hook.is_some() && client.world.capabilities().atomic_start_hook.is_none() {
        return Box::pin(std::future::ready(Err(Error::new(
            "the World does not create start hooks",
        ))));
    }
    let started = crate::children::start(W::NAME, text, streams.into_children(), options);
    Box::pin(async move {
        let run_id = started.await?;
        Ok(client.get_run(run_id.0).with_parent(parent))
    })
}

/// The options of a run to start, as the Workflow SDK's `start` takes them,
/// for [`start_with`]. [`StartOptions::new`]
/// starts a run as [`start`] without options does; each method sets one
/// option.
#[derive(Clone, Debug)]
pub struct StartOptions {
    pub(crate) deployment_id: DeploymentId,
    pub(crate) retention: RunRetention,
    pub(crate) attributes: BTreeMap<String, String>,
    pub(crate) allow_reserved_attributes: bool,
    pub(crate) compress_arguments: bool,
    pub(crate) region: Option<String>,
    pub(crate) hook: Option<StartHookOptions>,
    pub(crate) spec_version: Option<u32>,
    pub(crate) replayed_from_run_id: Option<String>,
    pub(crate) namespace: Option<String>,
    pub(crate) allow_speculative_decisions: Option<bool>,
}

impl StartOptions {
    /// Returns the options of a start without options.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the deployment the run starts on and stays pinned to. With
    /// [`DeploymentId::Latest`], a workflow that starts its next run before
    /// it finishes, such as a daily chain, moves to new code at that
    /// boundary. Use it only for runs nothing waits on the output of, since
    /// a newer deployment may return a different output. On Worlds without
    /// deployment affinity it changes nothing.
    pub fn deployment_id(mut self, deployment_id: DeploymentId) -> Self {
        self.deployment_id = deployment_id;
        self
    }

    /// Sets how long the run's data is kept after it finishes, recorded as
    /// the `$retention` attribute, which it wins over in
    /// [`attributes`](Self::attributes), as the Workflow SDK's
    /// `experimental_retention` sets it.
    pub fn retention(mut self, retention: RunRetention) -> Self {
        self.retention = retention;
        self
    }

    /// Adds plain-text attributes to set on the run as it is created,
    /// within the World's limits.
    pub fn attributes<K, V>(mut self, attributes: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: Into<String>,
    {
        self.attributes.extend(
            attributes
                .into_iter()
                .map(|(key, value)| (key.into(), value.into())),
        );
        self
    }

    /// Permits attribute keys that start with `$`, which are reserved for
    /// framework and library code.
    pub fn allow_reserved_attributes(mut self) -> Self {
        self.allow_reserved_attributes = true;
        self
    }

    /// Sets whether the run's arguments are stored compressed when the run
    /// can decode them, as by default; `false` stores them uncompressed,
    /// for arguments that do not compress, such as media or encrypted
    /// bytes.
    pub fn compress_arguments(mut self, compress: bool) -> Self {
        self.compress_arguments = compress;
        self
    }

    /// Sets the region the run's data lives in and its deliveries are
    /// routed to, one of the World's regions. Only a World with regional
    /// run IDs, such as Vercel's, uses it; by default the World picks.
    pub fn region(mut self, region: impl Into<String>) -> Self {
        self.region = Some(region.into());
        self
    }

    /// Creates a hook with the run, claiming its token: a token, or a
    /// [`StartHookOptions`] with a retention and metadata. When another run
    /// holds the token, no run is created and the start fails with the
    /// World's `hook_conflict` error. The workflow opens the hook with the
    /// same token. It needs a World that creates start hooks.
    pub fn hook(mut self, hook: impl Into<StartHookOptions>) -> Self {
        self.hook = Some(hook.into());
        self
    }

    /// Sets the spec version of the run, from [`SPEC_VERSION_MIN_SUPPORTED`]
    /// to [`SPEC_VERSION_MAX_SUPPORTED`]; by default the World's.
    pub fn spec_version(mut self, version: u32) -> Self {
        self.spec_version = Some(version);
        self
    }

    /// Records the run as a replay of the run `run_id`, `wrun_` and a ULID,
    /// in the run's execution context, so tools such as the Workflow web UI
    /// link the replay to its source.
    pub fn replayed_from_run_id(mut self, run_id: impl Into<String>) -> Self {
        self.replayed_from_run_id = Some(run_id.into());
        self
    }

    /// Sets the queue namespace of the deployment the run starts on, such
    /// as `eve`, which puts its messages on the `__eve_wkf_workflow_*`
    /// queues instead of `__wkf_workflow_*`. By default the namespace
    /// `WORKFLOW_QUEUE_NAMESPACE` names in this process, so a caller that
    /// starts a run on another deployment, such as a dashboard, names the
    /// target's. The run records it, so its later messages travel on it.
    pub fn namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = Some(namespace.into());
        self
    }

    /// Sets the run's own setting for speculative decisions: its
    /// orchestrators keep deciding ahead of their writes while another
    /// writer could add an event that changes the workflow's path, on a
    /// World that stores `consumedThrough`. By default
    /// `WORKFLOW_ALLOW_SPECULATIVE_DECISIONS` (`1` or `true`, `0` or
    /// `false`) in this process decides, and a run with neither follows
    /// the variable where each delivery runs. A run that allows them
    /// records its engine, as the Workflow SDK records `node`, so it keeps
    /// one.
    pub fn allow_speculative_decisions(mut self, allow: bool) -> Self {
        self.allow_speculative_decisions = Some(allow);
        self
    }
}

impl Default for StartOptions {
    fn default() -> Self {
        StartOptions {
            deployment_id: DeploymentId::default(),
            retention: RunRetention::default(),
            attributes: BTreeMap::new(),
            allow_reserved_attributes: false,
            compress_arguments: true,
            region: None,
            hook: None,
            spec_version: None,
            replayed_from_run_id: None,
            namespace: None,
            allow_speculative_decisions: None,
        }
    }
}

/// How long a finished run's data is kept, as the run's `$retention`
/// attribute records it and the Workflow SDK's `RunRetention` names it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum RunRetention {
    /// The World's retention.
    #[default]
    Default,
    /// The run's data is deleted as soon as the run finishes. Its metadata,
    /// such as its ID, status and attributes, is kept.
    None,
}

/// A hook created with its run, as the Workflow SDK's `StartHookOptions`
/// describes it. See [`StartOptions::hook`]. A token alone converts into
/// one.
#[derive(Clone, Debug)]
pub struct StartHookOptions {
    token: String,
    min_retention: Option<Duration>,
    metadata: Option<Result<String, String>>,
}

impl StartHookOptions {
    /// Returns a hook that claims `token`, which must not be empty.
    pub fn new(token: impl Into<String>) -> Self {
        StartHookOptions {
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
            return Err(Error::new("invalid start options: the hook needs a token"));
        }
        let metadata = self
            .metadata
            .transpose()
            .map_err(|error| Error::named("SerializationError", error))?;
        Ok(SettledHook {
            token: self.token,
            min_retention: self.min_retention,
            metadata,
        })
    }
}

impl From<&str> for StartHookOptions {
    fn from(token: &str) -> Self {
        StartHookOptions::new(token)
    }
}

impl From<String> for StartHookOptions {
    fn from(token: String) -> Self {
        StartHookOptions::new(token)
    }
}

/// A checked [`StartHookOptions`], its metadata as devalue text.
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

/// The attribute that records a run's retention.
const RETENTION_ATTRIBUTE: &str = "$retention";

/// The deployment a run starts on, as the Workflow SDK's `deploymentId`
/// names it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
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
    Ok(world.get_deployment_id())
}

/// The engine a run that allows speculative decisions records when nothing
/// names one, as the Workflow SDK's `DEFAULT_WORKFLOW_VM`.
const DEFAULT_WORKFLOW_VM: &str = "node";

fn warn_latest_ignored(world: &dyn World) {
    if !LATEST_NO_OP_WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
        tracing::warn!(
            current_deployment_id = world.get_deployment_id(),
            "DeploymentId::Latest has no effect in this world and was ignored. It is only \
             supported by worlds with atomic deployments, such as Vercel. The run will target \
             the current deployment."
        );
    }
}

impl Client {
    /// Starts a run of the workflow `name` with an argument list as devalue
    /// text, as the Workflow SDK's `start` does: it creates the run and
    /// queues its first delivery, which creates the run itself when the
    /// creation does not land.
    ///
    /// Once the run is started, and admitted when it has a start hook, the
    /// sources of `streams` are piped into its streams in the background.
    async fn start_text(
        &self,
        name: &str,
        text: String,
        options: StartOptions,
        streams: ArgumentStreams,
    ) -> Result<RunId, Error> {
        self.start_text_with(name, text, options, None, streams)
            .await
    }

    /// Starts a child run of the workflow `name` for the step of `lineage`,
    /// copying `streams` into it once it is created.
    pub(crate) async fn start_child_text(
        &self,
        name: &str,
        text: String,
        options: StartOptions,
        lineage: Lineage,
        streams: ArgumentStreams,
    ) -> Result<RunId, Error> {
        self.start_text_with(name, text, options, Some(lineage), streams)
            .await
    }

    async fn start_text_with(
        &self,
        name: &str,
        text: String,
        options: StartOptions,
        lineage: Option<Lineage>,
        streams: ArgumentStreams,
    ) -> Result<RunId, Error> {
        crate::telemetry::workflow_start(
            name,
            self.start_traced(name, text, options, lineage, streams),
        )
        .await
    }

    /// Starts a run, in the start's `workflow.start` span.
    async fn start_traced(
        &self,
        name: &str,
        text: String,
        options: StartOptions,
        lineage: Option<Lineage>,
        streams: ArgumentStreams,
    ) -> Result<RunId, Error> {
        let hook = options.hook.map(StartHookOptions::settle).transpose()?;
        if hook.is_some() && self.world.capabilities().atomic_start_hook.is_none() {
            return Err(Error::new("the World does not create start hooks"));
        }
        if let Some(id) = &options.replayed_from_run_id
            && !is_run_id(id)
        {
            return Err(Error::new(format!(
                "invalid start options: replayed_from_run_id {:.64?} is not a run ID",
                id
            )));
        }
        if let Some(version) = options.spec_version
            && !(SPEC_VERSION_MIN_SUPPORTED..=SPEC_VERSION_MAX_SUPPORTED).contains(&version)
        {
            return Err(Error::new(format!(
                "invalid start options: spec_version {version} is outside {SPEC_VERSION_MIN_SUPPORTED} to {SPEC_VERSION_MAX_SUPPORTED}"
            )));
        }
        let spec_version = options
            .spec_version
            .unwrap_or_else(|| self.world.spec_version());
        let mut attributes = options.attributes;
        if options.retention == RunRetention::None {
            attributes.insert(RETENTION_ATTRIBUTE.to_owned(), "0".to_owned());
        }
        if let Some(lineage) = &lineage {
            attributes.insert(PARENT_RUN_ID_ATTRIBUTE.to_owned(), lineage.parent.clone());
            attributes.insert(ROOT_RUN_ID_ATTRIBUTE.to_owned(), lineage.root.clone());
        }
        // The retention and the lineage are reserved attributes the SDK
        // sets.
        let allow_reserved_attributes = options.allow_reserved_attributes
            || options.retention == RunRetention::None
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
            Some(lineage) => RunId(
                self.world
                    .tag_run_id(lineage.run_id.0.clone(), region)
                    .await
                    .map_err(world_failure)?,
            ),
            None => RunId(
                self.world
                    .create_run_id(region)
                    .await
                    .map_err(world_failure)?,
            ),
        };
        let deployment_id = start_deployment_id(&*self.world, options.deployment_id)
            .await
            .map_err(world_failure)?;
        let keys = self.run_keys(&run_id, &deployment_id).await?;
        let encryption = keys.as_ref().map_or(Encryption::None, Encryption::Run);
        let compression = if options.compress_arguments {
            Compression::Zstd
        } else {
            Compression::None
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
        let hook_token = start_hook.as_ref().map(|hook| hook.token.clone());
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
            JsonValue::String(workflow_sdk_rs_core::protocol::WORKFLOW_CORE_VERSION.to_owned()),
        );
        execution_context.insert(
            "features".to_owned(),
            JsonValue::Object(BTreeMap::from([(
                "encryption".to_owned(),
                JsonValue::Bool(keys.is_some()),
            )])),
        );
        let namespace = queue_namespace(options.namespace.as_deref());
        if !namespace.is_empty() {
            execution_context.insert(
                crate::runs::QUEUE_NAMESPACE.to_owned(),
                JsonValue::String(namespace),
            );
        }
        if let Some(id) = options.replayed_from_run_id {
            execution_context.insert("replayedFromRunId".to_owned(), JsonValue::String(id));
        }
        if let Some(lineage) = &lineage {
            execution_context.insert(
                "completionParentRunId".to_owned(),
                JsonValue::String(lineage.parent.clone()),
            );
        }
        // The run keeps its setting for speculative decisions, and its
        // engine with it when it allows them, as the SDK's start stamps them.
        if let Some(allow) = options
            .allow_speculative_decisions
            .or_else(crate::limits::speculative_decisions)
        {
            execution_context.insert(
                "allowSpeculativeDecisions".to_owned(),
                JsonValue::Bool(allow),
            );
            if allow {
                execution_context.insert(
                    "workflowVm".to_owned(),
                    JsonValue::String(DEFAULT_WORKFLOW_VM.to_owned()),
                );
            }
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
                let error = match (error.sentinel.as_str(), &hook_token) {
                    ("hook_conflict", Some(token)) => {
                        let run = error.conflicting_run_id.as_ref().map(|run| run.0.as_str());
                        Error::hook_conflict(token, run, true)
                    }
                    _ => world_failure(error),
                };
                if decided { error.into_fatal() } else { error }
            })?;
        // Stream frames written from outside the run are sealed to its
        // public key, as `Run::writer` seals them.
        let key = keys.map_or(WriteKey::None, |keys| WriteKey::Sealed(keys.public_key()));
        streams.spawn(&self.world, &run_id, &key);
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
        let prefix = match data.execution_context.get(crate::runs::QUEUE_NAMESPACE) {
            Some(JsonValue::String(namespace)) => queue_prefix_for(Some(namespace)),
            _ => queue_prefix(),
        };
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
                environment: self.world.get_environment(),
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
            event: CreateEventRequest {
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
                    "Workflow run \"{}\" was created, but the World did not confirm reserving its start Hook token, so the start was not idempotent. The run is queued and may execute.",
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
    crate::telemetry::current_carrier()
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
            "Could not confirm whether workflow run \"{}\" was {outcome}: {}. Retrying with the same hook token is safe while the token is held: it never admits a second run while the first one holds it.",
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

#[cfg(all(test, feature = "local"))]
mod tests {
    use std::sync::{Arc, Mutex};

    use workflow_sdk_rs_core::protocol::queue::{QueueHandlerResult, QueueMeta};

    use super::*;
    use crate::runtime::{Executor, Runtime};
    use crate::worlds::local::LocalWorld;
    use crate::worlds::{
        BoxFuture, Event, EventBatchResult, EventListResponse, EventResult, Events,
        EventsCreateBatchInput, EventsCreateInput, EventsGetInput, EventsListByCorrelationIdInput,
        EventsListInput, Features, Hooks, PaginatedResponse, Queue, QueueInput, QueueResult, Runs,
        Steps, Storage, Streamer, Streams, World, WorldCapabilities, WorldError, WorldErrorCode,
        world_error,
    };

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
        world: LocalWorld,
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
                world: LocalWorld::open_temp(Idle),
                failures: Arc::new(Mutex::new(Failures {
                    queues,
                    creates,
                    queued: 0,
                })),
            }
        }

        /// Fails a write while `left` counts any, and counts it down.
        fn fail(left: &mut u32) -> Result<(), WorldError> {
            if *left == 0 {
                return Ok(());
            }
            *left -= 1;
            Err(world_error(WorldErrorCode::Internal, "unavailable"))
        }
    }

    impl World for Flaky {
        fn capabilities(&self) -> WorldCapabilities {
            self.world.capabilities()
        }

        fn spec_version(&self) -> u32 {
            self.world.spec_version()
        }

        fn features(&self) -> Features {
            Features {
                events_feed: false,
                ..self.world.features()
            }
        }
    }

    impl Queue for Flaky {
        fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>> {
            Box::pin(async move {
                {
                    let mut failures = self.failures.lock().unwrap();
                    failures.queued += 1;
                    Flaky::fail(&mut failures.queues)?;
                }
                self.world.queue(input).await
            })
        }
    }

    impl Storage for Flaky {
        fn runs(&self) -> &dyn Runs {
            self.world.runs()
        }

        fn steps(&self) -> &dyn Steps {
            self.world.steps()
        }

        fn events(&self) -> &dyn Events {
            self
        }

        fn hooks(&self) -> &dyn Hooks {
            self.world.hooks()
        }
    }

    impl Streamer for Flaky {
        fn streams(&self) -> &dyn Streams {
            self.world.streams()
        }
    }

    impl Events for Flaky {
        fn create(
            &self,
            input: EventsCreateInput,
        ) -> BoxFuture<'_, Result<EventResult, WorldError>> {
            Box::pin(async move {
                Flaky::fail(&mut self.failures.lock().unwrap().creates)?;
                self.world.events().create(input).await
            })
        }

        fn create_batch(
            &self,
            input: EventsCreateBatchInput,
        ) -> BoxFuture<'_, Result<EventBatchResult, WorldError>> {
            self.world.events().create_batch(input)
        }

        fn get(&self, input: EventsGetInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
            self.world.events().get(input)
        }

        fn list(
            &self,
            input: EventsListInput,
        ) -> BoxFuture<'_, Result<EventListResponse, WorldError>> {
            self.world.events().list(input)
        }

        fn list_by_correlation_id(
            &self,
            input: EventsListByCorrelationIdInput,
        ) -> BoxFuture<'_, Result<PaginatedResponse<Event>, WorldError>> {
            self.world.events().list_by_correlation_id(input)
        }
    }

    fn options(token: &str) -> StartOptions {
        StartOptions::new().hook(token)
    }

    #[tokio::test]
    async fn an_admitted_run_whose_queueing_failed_is_queued_again() {
        let world = Flaky::new(2, 1);
        let client = Client::new(world.clone());
        let run_id = client
            .start_text(
                "workflow//t//f",
                "[]".into(),
                options("tok_a"),
                Default::default(),
            )
            .await
            .unwrap();
        let run = world
            .runs()
            .get(crate::worlds::RunsGetInput {
                run_id,
                ..Default::default()
            })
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
            .start_text(
                "workflow//t//f",
                "[]".into(),
                options("tok_b"),
                Default::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.name(), "WorkflowStartError");
        assert!(
            error.message().contains("was admitted"),
            "{}",
            error.message()
        );

        let error = Client::new(Flaky::new(1, 10))
            .start_text(
                "workflow//t//f",
                "[]".into(),
                options("tok_c"),
                Default::default(),
            )
            .await
            .unwrap_err();
        assert!(
            error.message().contains("was queued"),
            "{}",
            error.message()
        );
    }
}
