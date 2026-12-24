//! A World's client: runs to read and wait for, and hooks to resume.

use std::marker::PhantomData;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use workflow_native_core::envelope::{self, Compression, Encryption, Entropy, RunKeys};
use workflow_native_core::protocol::event::{EventKind, HookReceivedData, NewEvent};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::queue::{
    QueueInput, QueueOptions, QueuePayload, WorkflowInvokePayload, workflow_queue_name,
};
use workflow_native_core::protocol::status::Status;
use workflow_native_core::protocol::world::{
    EventsCreateInput, EventsCreateOptions, RunsGetEncryptionKeyInput, RunsGetInput, WorldError,
    WorldErrorCode,
};
use workflow_native_core::protocol::{SPEC_VERSION, entities};

use crate::builtin_steps::{self, BUILTIN_STEPS};
use crate::registry::{StepEntry, Workflow};
use crate::start::Start;
use crate::worlds::{HooksGetByTokenInput, World, world_error};
use crate::{Error, executor};

/// A client of a World: starts runs and resumes hooks.
#[derive(Clone)]
pub struct Client {
    pub(crate) world: Arc<dyn World>,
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
                let key = <[u8; 32]>::try_from(&key[..]).map_err(|_| {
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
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
        let client = Client::from_arc(self.world.clone());
        builtin_steps::client_call(&RUN_STATUS, &client, self.id.0.clone(), run_status).await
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

    /// Waits for the run to end and returns how it ended. A run whose data
    /// is gone, deleted or past its retention, ends in a `RunExpiredError`,
    /// whatever its status, as the Workflow SDK's `returnValue` does.
    pub(crate) async fn outcome(&self) -> Result<RunOutcome, Error> {
        let mut delay = Duration::from_millis(50);
        loop {
            match self.read().await {
                Ok(run) => match status(&run) {
                    RunStatus::Pending | RunStatus::Running => {}
                    _ if run.expired_at.is_some_and(|at| at <= crate::runtime::now()) => {
                        return Ok(RunOutcome::Failed(expired(&run)));
                    }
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

#[linkme::distributed_slice(BUILTIN_STEPS)]
static RUN_STATUS: StepEntry = StepEntry {
    name: "step//workflow//run_status",
    max_retries: None,
    run: |input| Box::pin(builtin_steps::run(input, run_status)),
};

/// Reads a run's status.
async fn run_status(client: Client, run_id: String) -> Result<RunStatus, Error> {
    client.run::<()>(run_id).read_status().await
}

/// Returns a handle to the run `run_id`, as the Workflow SDK's `getRun`
/// does: in workflow code a run of the World the workflow runs in, and
/// elsewhere one of the default World, as [`start`](crate::start()) picks it.
pub fn get_run<T>(run_id: impl Into<String>) -> Result<Run<T>, Error> {
    if let Some(world) = executor::with_replay(|replay| replay.world.clone()) {
        return Ok(Client::from_arc(world).run(run_id));
    }
    Ok(default_client()?.run(run_id))
}

/// Sends a payload to a hook on the default World.
pub async fn resume_hook<T: Serialize + ?Sized>(token: &str, payload: &T) -> Result<(), Error> {
    default_client()?.resume_hook(token, payload).await
}

/// Sets the World [`start`](crate::start()) and [`resume_hook`] use.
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

pub(crate) fn default_client() -> Result<Client, Error> {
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

/// The error of a finished run whose data is gone, as the Workflow SDK's
/// `RunExpiredError` describes it.
fn expired(run: &entities::Run) -> Error {
    let status = match run.status {
        Status::Completed => "completed",
        Status::Failed => "is failed",
        _ => "is cancelled",
    };
    Error::named(
        "RunExpiredError",
        format!(
            "Run \"{}\" {status}, but its data expired and is no longer readable.",
            run.run_id
        ),
    )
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
    Payload::from(envelope::wrap(
        text.as_bytes(),
        compression,
        encryption,
        &mut Entropy::new(seed),
    ))
}

pub(crate) fn world_failure(error: WorldError) -> Error {
    match (&error.name, error.sentinel.as_str()) {
        (Some(name), _) => Error::named(name.clone(), error.message),
        (None, "hook_conflict") => Error::named("HookConflictError", error.message),
        _ => Error::new(format!("{:?}: {}", error.code, error.message)),
    }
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
