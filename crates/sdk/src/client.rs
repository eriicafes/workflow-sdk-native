//! Starting runs, reading their results and resuming hooks.

use std::marker::PhantomData;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use workflow_native_core::envelope::{self, Compression, Encryption, Entropy, RunKeys};
use workflow_native_core::protocol::event::{
    EventKind, HookReceivedData, NewEvent, RunCreatedData,
};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, RunInput, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_native_core::protocol::status::Status;
use workflow_native_core::protocol::world::{
    EventsCreateInput, EventsCreateOptions, RunsGetEncryptionKeyInput, RunsGetInput, WorldError,
    WorldErrorCode,
};
use workflow_native_core::protocol::{SPEC_VERSION, entities};

use crate::registry::Workflow;
use crate::world::{HooksGetByTokenInput, World, world_error};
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

    /// Starts a run of a workflow on the current deployment.
    pub async fn start<W: Workflow>(
        &self,
        workflow: W,
        args: W::Args,
    ) -> Result<Run<W::Output>, Error> {
        self.start_with(workflow, args, StartOptions::default())
            .await
    }

    /// Starts a run of a workflow with options, such as the deployment it
    /// runs on.
    pub async fn start_with<W: Workflow>(
        &self,
        workflow: W,
        args: W::Args,
        options: StartOptions,
    ) -> Result<Run<W::Output>, Error> {
        let _ = workflow;
        let text = W::encode_args(&args)?;
        let run_id = self.start_text(W::NAME, text, options).await?;
        Ok(self.run(run_id.0))
    }

    /// Returns a run to read.
    pub fn run<T>(&self, run_id: impl Into<String>) -> Run<T> {
        Run {
            id: RunId(run_id.into()),
            world: self.world.clone(),
            _output: PhantomData,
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
        if executor::in_workflow() {
            return Err(Error::new(
                "workflow::start is called in workflow code; start runs from a step",
            ));
        }
        let run_id = RunId(self.world.create_run_id());
        let deployment_id = start_deployment_id(&*self.world, options.deployment_id)
            .await
            .map_err(world_failure)?;
        let keys = self.run_keys(&run_id, &deployment_id).await?;
        let data = RunCreatedData {
            workflow_name: name.to_owned(),
            input: wrap(&text, keys.as_ref()),
            attributes: Default::default(),
            deployment_id,
            encryption_public_key: keys
                .as_ref()
                .map(|keys| base64_encode(&keys.public_key()))
                .unwrap_or_default(),
            execution_context: Default::default(),
            start_hook: None,
            allow_reserved_attributes: false,
        };
        self.create_run(run_id.clone(), data)
            .await
            .map_err(world_failure)?;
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
    ) -> Result<(), WorldError> {
        let prefix = queue_prefix();
        let spec_version = self.world.spec_version();
        let message = WorkflowInvokePayload {
            run_id: run_id.clone(),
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
    _output: PhantomData<fn() -> T>,
}

impl<T> Clone for Run<T> {
    fn clone(&self) -> Self {
        Run {
            id: self.id.clone(),
            world: self.world.clone(),
            _output: PhantomData,
        }
    }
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

    /// Reads the run's status.
    pub async fn status(&self) -> Result<RunStatus, Error> {
        Ok(status(&self.read().await?))
    }

    /// Waits for the run to end and returns its result: what the workflow
    /// returned, or the error it failed with.
    pub async fn result(&self) -> Result<T, Error> {
        let mut delay = Duration::from_millis(50);
        loop {
            match self.read().await {
                Ok(run) => match status(&run) {
                    RunStatus::Completed => return self.output(&run).await,
                    RunStatus::Failed => {
                        let text = self.open(run.error.as_ref(), &run).await?;
                        return Err(match text {
                            Some(text) => Error::from_devalue(&text),
                            None => Error::new(format!("run {} failed", self.id)),
                        });
                    }
                    RunStatus::Cancelled => {
                        return Err(Error::named(
                            "WorkflowRunCancelledError",
                            format!("run {} was cancelled", self.id),
                        ));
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

    async fn output(&self, run: &entities::Run) -> Result<T, Error> {
        let text = self.open(run.output.as_ref(), run).await?;
        Ok(crate::devalue::from_str(text.as_deref().unwrap_or("-1"))?)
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
/// its executor.
pub async fn start<W: Workflow>(workflow: W, args: W::Args) -> Result<Run<W::Output>, Error> {
    default_client()?.start(workflow, args).await
}

/// Starts a run of a workflow on the default World with options, as
/// [`start`] does.
pub async fn start_with<W: Workflow>(
    workflow: W,
    args: W::Args,
    options: StartOptions,
) -> Result<Run<W::Output>, Error> {
    default_client()?.start_with(workflow, args, options).await
}

/// Options of a run [`start_with`] starts, as the Workflow SDK's `start`
/// takes them.
#[derive(Clone, Debug, Default)]
pub struct StartOptions {
    /// The deployment the run is pinned to.
    pub deployment_id: DeploymentId,
}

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
    let mut seed = [0u8; 32];
    getrandom::fill(&mut seed).expect("the system has no randomness");
    Payload(envelope::wrap(
        text.as_bytes(),
        Compression::Zstd,
        encryption,
        &mut Entropy::new(seed),
    ))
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

fn world_failure(error: WorldError) -> Error {
    Error::new(format!("{:?}: {}", error.code, error.message))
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

    #[test]
    fn ulids_hold_their_time() {
        let id = ulid();
        assert_eq!(id.len(), 26);
        let created = workflow_native_core::seed::ulid_time(&id).unwrap();
        assert!((created - crate::runtime::now().0).abs() < 1000);
    }
}
