//! The backend runs are recorded in.
//!
//! A [`World`] holds runs, their steps, event logs, hooks and streams, and a
//! queue, each a namespace as in `@workflow/world`: `world.runs().get(..)`,
//! `world.events().list(..)`. Its queue hands each delivery to an
//! [`Executor`], bound to a [`Runtime`] of the World.

use std::collections::BTreeMap;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

pub use workflow_native_core::protocol::client::{
    AnalyticsAttributeKey, AnalyticsAttributesListInput, AnalyticsEvent, AnalyticsEventRef,
    AnalyticsEventsGetManyInput, AnalyticsEventsListByCorrelationIdInput, AnalyticsEventsListInput,
    AnalyticsHook, AnalyticsHookRef, AnalyticsRun, AnalyticsRunScopedInput, AnalyticsRunsListInput,
    AnalyticsStep, AnalyticsStepRef, AnalyticsWait, AnalyticsWaitRef, AnalyticsWaitsListInput,
    ClientCall, ClientResult, DeleteDataResult, EventsListByCorrelationIdInput,
    HooksGetByTokenInput, HooksGetInput, HooksListInput, Page, Pagination, ResolveData, RunRef,
    RunsDeleteDataManyInput, RunsListInput, RunsSetAttributesInput, SortOrder, StepsGetInput,
    StepsListInput, StreamChunksPage, StreamInfo, StreamRef, StreamsGetChunksInput,
};
pub use workflow_native_core::protocol::entities::{Hook, Run, Step};
pub use workflow_native_core::protocol::event::Event;
pub use workflow_native_core::protocol::payload::Payload;
pub use workflow_native_core::protocol::queue::{
    HealthCheckPayload, LockTickPayload, QueueBatchInput, QueueBatchItem, QueueHandlerResult,
    QueueInput, QueueMeta, QueueOptions, QueuePayload, QueueResult, WorkflowInvokePayload,
};
pub use workflow_native_core::protocol::world::{
    Capabilities, EventBatchResult, EventResult, EventsCreateBatchInput, EventsCreateInput,
    EventsGetInput, EventsListInput, EventsPage, Features, LockTickParams, LockTickResult,
    RunsGetEncryptionKeyInput, RunsGetInput, StreamsWriteMultiInput, WorldCall, WorldError,
    WorldErrorCode, WorldResult,
};

pub use crate::runtime::{BoundExecutor, Executor, Runtime};

/// A boxed future a [`World`] returns.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The results of a queued batch, one per message in order.
pub type QueueBatchResult = Vec<Result<QueueResult, WorldError>>;

/// A World: runs, their event logs, hooks and streams, and a queue.
pub trait World: Send + Sync + 'static {
    /// What the World supports, which the core reads.
    fn capabilities(&self) -> Capabilities;

    /// What else the World serves beyond its capabilities, such as batch
    /// writes and analytics. None by default.
    fn features(&self) -> Features {
        Features::default()
    }

    /// The spec version of the runs the World creates. By default the
    /// version its capabilities allow, as the Workflow SDK's
    /// `mintedSpecVersion` picks it.
    fn spec_version(&self) -> u32 {
        self.capabilities().minted_spec_version()
    }

    /// The deployment this process runs, when the World has deployments.
    fn deployment_id(&self) -> String {
        String::new()
    }

    /// The environment the World writes in, such as Vercel's `production`,
    /// when it has environments.
    fn environment(&self) -> String {
        String::new()
    }

    /// Resolves the newest deployment in the same environment as the
    /// current one, which [`DeploymentId::Latest`](crate::DeploymentId::Latest)
    /// starts runs on. `None` on a World without atomic deployments, where
    /// such runs start on the current deployment.
    fn resolve_latest_deployment_id(&self) -> Option<BoxFuture<'_, Result<String, WorldError>>> {
        None
    }

    /// Returns the ID of a new run: `wrun_` and a ULID, unless the World
    /// mints its own, such as Vercel's, which tags it with `region`, one of
    /// its regions, or with its own region when `region` is empty or not
    /// one, and the Remote World, which asks its server when the server's
    /// World does. Other Worlds ignore `region`.
    fn create_run_id<'a>(&'a self, region: &'a str) -> BoxFuture<'a, Result<String, WorldError>> {
        let _ = region;
        Box::pin(std::future::ready(Ok(format!(
            "wrun_{}",
            crate::client::ulid()
        ))))
    }

    /// Returns `id`, a run ID a run's creator derived, tagged with
    /// `region` as the World tags the IDs it mints, or with its own region
    /// when `region` is empty or not one. Tagging is deterministic, so a
    /// child run's ID derived from its start step stays the same across
    /// attempts. Worlds whose IDs carry no region return `id`.
    fn tag_run_id(&self, id: String, region: &str) -> String {
        let _ = region;
        id
    }

    /// The World's runs.
    fn runs(&self) -> &dyn Runs;

    /// The World's steps.
    fn steps(&self) -> &dyn Steps;

    /// The World's event logs.
    fn events(&self) -> &dyn Events;

    /// The World's hooks.
    fn hooks(&self) -> &dyn Hooks;

    /// The World's streams.
    fn streams(&self) -> &dyn Streams;

    /// Queues one message.
    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>>;

    /// Queues messages on one queue; each succeeds or fails on its own. By
    /// default it queues them one at a time.
    fn queue_batch(
        &self,
        input: QueueBatchInput,
    ) -> BoxFuture<'_, Result<QueueBatchResult, WorldError>> {
        Box::pin(async move { Ok(queue_each(self, input).await) })
    }

    /// The lock tick method, on a World that declares `lockTicks`.
    fn locks(&self) -> Option<&dyn Locks> {
        None
    }

    /// Run and log metadata, on a World with the `analytics` feature.
    fn analytics(&self) -> Option<&dyn Analytics> {
        None
    }
}

impl<W: World + ?Sized> World for Arc<W> {
    fn capabilities(&self) -> Capabilities {
        (**self).capabilities()
    }

    fn features(&self) -> Features {
        (**self).features()
    }

    fn spec_version(&self) -> u32 {
        (**self).spec_version()
    }

    fn deployment_id(&self) -> String {
        (**self).deployment_id()
    }

    fn environment(&self) -> String {
        (**self).environment()
    }

    fn resolve_latest_deployment_id(&self) -> Option<BoxFuture<'_, Result<String, WorldError>>> {
        (**self).resolve_latest_deployment_id()
    }

    fn create_run_id<'a>(&'a self, region: &'a str) -> BoxFuture<'a, Result<String, WorldError>> {
        (**self).create_run_id(region)
    }

    fn tag_run_id(&self, id: String, region: &str) -> String {
        (**self).tag_run_id(id, region)
    }

    fn runs(&self) -> &dyn Runs {
        (**self).runs()
    }

    fn steps(&self) -> &dyn Steps {
        (**self).steps()
    }

    fn events(&self) -> &dyn Events {
        (**self).events()
    }

    fn hooks(&self) -> &dyn Hooks {
        (**self).hooks()
    }

    fn streams(&self) -> &dyn Streams {
        (**self).streams()
    }

    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>> {
        (**self).queue(input)
    }

    fn queue_batch(
        &self,
        input: QueueBatchInput,
    ) -> BoxFuture<'_, Result<QueueBatchResult, WorldError>> {
        (**self).queue_batch(input)
    }

    fn locks(&self) -> Option<&dyn Locks> {
        (**self).locks()
    }

    fn analytics(&self) -> Option<&dyn Analytics> {
        (**self).analytics()
    }
}

/// A World's runs.
pub trait Runs: Send + Sync {
    /// Reads a run.
    fn get(&self, input: RunsGetInput) -> BoxFuture<'_, Result<Run, WorldError>>;

    /// Lists runs, newest first unless the pagination says otherwise.
    fn list(&self, input: RunsListInput) -> BoxFuture<'_, Result<Page<Run>, WorldError>>;

    /// Resolves the 32-byte key the run's payloads are encrypted with, or `None` when they are not encrypted.
    fn get_encryption_key(
        &self,
        input: RunsGetEncryptionKeyInput,
    ) -> BoxFuture<'_, Result<Option<Payload>, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Ok(None)))
    }

    /// Changes a run's attributes outside its workflow and returns them. Feature `setAttributes`.
    fn set_attributes(
        &self,
        input: RunsSetAttributesInput,
    ) -> BoxFuture<'_, Result<BTreeMap<String, String>, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Err(unsupported("runs.setAttributes"))))
    }

    /// Deletes the payloads of finished runs. Feature `deleteData`.
    fn delete_data_many(
        &self,
        input: RunsDeleteDataManyInput,
    ) -> BoxFuture<'_, Result<DeleteDataResult, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Err(unsupported("runs.deleteDataMany"))))
    }
}

/// A World's steps.
pub trait Steps: Send + Sync {
    /// Reads a step.
    fn get(&self, input: StepsGetInput) -> BoxFuture<'_, Result<Step, WorldError>>;

    /// Lists a run's steps.
    fn list(&self, input: StepsListInput) -> BoxFuture<'_, Result<Page<Step>, WorldError>>;
}

/// A World's event log.
pub trait Events: Send + Sync {
    /// Appends one event. A `run_created`, or a `run_started` that carries
    /// the run's creation, creates its run.
    fn create(&self, input: EventsCreateInput) -> BoxFuture<'_, Result<EventResult, WorldError>>;

    /// Appends events in order, as one fenced write when in-band. Feature `createBatch`.
    fn create_batch(
        &self,
        input: EventsCreateBatchInput,
    ) -> BoxFuture<'_, Result<EventBatchResult, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Err(unsupported("events.createBatch"))))
    }

    /// Reads one event of a run, with its data.
    fn get(&self, input: EventsGetInput) -> BoxFuture<'_, Result<EventResult, WorldError>>;

    /// Lists a run's events, in log order unless the pagination says otherwise.
    fn list(&self, input: EventsListInput) -> BoxFuture<'_, Result<EventsPage, WorldError>>;

    /// Lists the events of one step, hook or wait of a run.
    fn list_by_correlation_id(
        &self,
        input: EventsListByCorrelationIdInput,
    ) -> BoxFuture<'_, Result<Page<Event>, WorldError>>;
}

/// A World's hooks.
pub trait Hooks: Send + Sync {
    /// Reads a hook.
    fn get(&self, input: HooksGetInput) -> BoxFuture<'_, Result<Hook, WorldError>>;

    /// Looks a live hook up by its token.
    fn get_by_token(&self, input: HooksGetByTokenInput) -> BoxFuture<'_, Result<Hook, WorldError>>;

    /// Lists hooks, of every run or of one.
    fn list(&self, input: HooksListInput) -> BoxFuture<'_, Result<Page<Hook>, WorldError>>;
}

/// A World's streams.
pub trait Streams: Send + Sync {
    /// Appends chunks to a run's stream.
    fn write_multi(&self, input: StreamsWriteMultiInput) -> BoxFuture<'_, Result<(), WorldError>>;

    /// Closes a run's stream: readers see it done once they have its chunks.
    fn close(&self, input: StreamRef) -> BoxFuture<'_, Result<(), WorldError>>;

    /// Reads a page of a stream's chunks.
    fn get_chunks(
        &self,
        input: StreamsGetChunksInput,
    ) -> BoxFuture<'_, Result<StreamChunksPage, WorldError>>;

    /// Reads a stream's last index and whether it is closed.
    fn get_info(&self, input: StreamRef) -> BoxFuture<'_, Result<StreamInfo, WorldError>>;

    /// Lists the names of a run's streams.
    fn list(&self, input: RunRef) -> BoxFuture<'_, Result<Vec<String>, WorldError>>;

    /// Returns a writer of one stream with a transport of the World's own,
    /// such as a socket held for the writer's lifetime, for a writer that
    /// writes the stream many times. It gives the writer no exclusive hold
    /// on the stream. `None`, the default, means the World has none, and
    /// [`create_write_session`] writes through
    /// [`write_multi`](Streams::write_multi) and [`close`](Streams::close).
    fn create_write_session(
        &self,
        input: StreamsCreateWriteSessionInput,
    ) -> BoxFuture<'_, Result<Option<Box<dyn StreamWriteSession>>, WorldError>> {
        let _ = input;
        Box::pin(std::future::ready(Ok(None)))
    }
}

/// The stream a write session writes, and its writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamsCreateWriteSessionInput {
    /// The run.
    pub run_id: workflow_native_core::protocol::ids::RunId,
    /// The stream's name.
    pub name: String,
    /// The writer, for observability only, such as `wrtr_` and a ULID.
    pub writer_id: String,
}

/// Appends to one stream on behalf of one writer, which other writers of
/// the stream do not wait for, as the Workflow SDK's `StreamWriteSession`
/// does. After [`release`](StreamWriteSession::release),
/// [`dispose`](StreamWriteSession::dispose) or
/// [`close`](StreamWriteSession::close) it accepts no more writes.
pub trait StreamWriteSession: Send {
    /// Appends chunks in order. A closed stream drops them, or refuses
    /// them with a conflict, as [`Streams::write_multi`] does.
    fn write(&mut self, chunks: Vec<Payload>) -> BoxFuture<'_, Result<(), WorldError>>;

    /// Gives up the writer and its transport once its writes are stored,
    /// leaving the stream open for other writers.
    fn release(&mut self) -> BoxFuture<'_, Result<(), WorldError>>;

    /// Gives up the writer and its transport after a failed write, without
    /// closing the stream.
    fn dispose(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        self.release()
    }

    /// Closes the stream for every writer and gives up the writer.
    fn close(&mut self) -> BoxFuture<'_, Result<(), WorldError>>;
}

/// Returns a writer of a stream of `world`: the World's own when its
/// [`Streams::create_write_session`] has one, and otherwise one that writes
/// through [`Streams::write_multi`] and [`Streams::close`].
pub async fn create_write_session(
    world: Arc<dyn World>,
    input: StreamsCreateWriteSessionInput,
) -> Result<Box<dyn StreamWriteSession>, WorldError> {
    if let Some(session) = world.streams().create_write_session(input.clone()).await? {
        return Ok(session);
    }
    Ok(direct_write_session(world, input))
}

/// Returns a writer that writes through `world`'s
/// [`Streams::write_multi`] and [`Streams::close`].
pub(crate) fn direct_write_session(
    world: Arc<dyn World>,
    input: StreamsCreateWriteSessionInput,
) -> Box<dyn StreamWriteSession> {
    Box::new(DirectWriteSession {
        world,
        stream: StreamRef {
            run_id: input.run_id,
            name: input.name,
        },
        done: false,
    })
}

/// A writer through a World's stateless stream calls.
struct DirectWriteSession {
    world: Arc<dyn World>,
    stream: StreamRef,
    done: bool,
}

impl StreamWriteSession for DirectWriteSession {
    fn write(&mut self, chunks: Vec<Payload>) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            if self.done {
                return Err(writer_done());
            }
            if chunks.is_empty() {
                return Ok(());
            }
            let input = StreamsWriteMultiInput {
                run_id: self.stream.run_id.clone(),
                name: self.stream.name.clone(),
                chunks,
            };
            self.world.streams().write_multi(input).await
        })
    }

    fn release(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        self.done = true;
        Box::pin(std::future::ready(Ok(())))
    }

    fn close(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            if self.done {
                return Err(writer_done());
            }
            self.world.streams().close(self.stream.clone()).await?;
            self.done = true;
            Ok(())
        })
    }
}

fn writer_done() -> WorldError {
    world_error(
        WorldErrorCode::Internal,
        "workflow: stream writer is released",
    )
}

/// The lock tick method of a World that declares `lockTicks`.
pub trait Locks: Send + Sync {
    /// Runs a lock tick: hands free slots of the tick's lock queue to its waiting calls, and names the next tick while calls still wait.
    fn tick(&self, input: LockTickParams) -> BoxFuture<'_, Result<LockTickResult, WorldError>>;
}

/// Run metadata.
pub trait AnalyticsRuns: Send + Sync {
    /// Reads a run's metadata.
    fn get(&self, input: RunRef) -> BoxFuture<'_, Result<AnalyticsRun, WorldError>>;

    /// Lists runs' metadata, newest first.
    fn list(
        &self,
        input: AnalyticsRunsListInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsRun>, WorldError>>;
}

/// The attribute keys runs carry.
pub trait AnalyticsAttributes: Send + Sync {
    /// Lists the attribute keys runs carry.
    fn list(
        &self,
        input: AnalyticsAttributesListInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsAttributeKey>, WorldError>>;
}

/// Step metadata.
pub trait AnalyticsSteps: Send + Sync {
    /// Reads a step's metadata.
    fn get(&self, input: AnalyticsStepRef) -> BoxFuture<'_, Result<AnalyticsStep, WorldError>>;

    /// Lists a run's steps' metadata.
    fn list(
        &self,
        input: AnalyticsRunScopedInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsStep>, WorldError>>;
}

/// Event metadata.
pub trait AnalyticsEvents: Send + Sync {
    /// Reads an event's metadata.
    fn get(&self, input: AnalyticsEventRef) -> BoxFuture<'_, Result<AnalyticsEvent, WorldError>>;

    /// Reads the metadata of several events of a run, in the order asked.
    fn get_many(
        &self,
        input: AnalyticsEventsGetManyInput,
    ) -> BoxFuture<'_, Result<Vec<AnalyticsEvent>, WorldError>>;

    /// Lists a run's events' metadata.
    fn list(
        &self,
        input: AnalyticsEventsListInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsEvent>, WorldError>>;

    /// Lists the metadata of the events of one step, hook or wait of a run.
    fn list_by_correlation_id(
        &self,
        input: AnalyticsEventsListByCorrelationIdInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsEvent>, WorldError>>;
}

/// Hook metadata.
pub trait AnalyticsHooks: Send + Sync {
    /// Reads a hook's metadata.
    fn get(&self, input: AnalyticsHookRef) -> BoxFuture<'_, Result<AnalyticsHook, WorldError>>;

    /// Lists a run's hooks' metadata.
    fn list(
        &self,
        input: AnalyticsRunScopedInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsHook>, WorldError>>;
}

/// Wait metadata.
pub trait AnalyticsWaits: Send + Sync {
    /// Reads a wait's metadata.
    fn get(&self, input: AnalyticsWaitRef) -> BoxFuture<'_, Result<AnalyticsWait, WorldError>>;

    /// Lists a run's waits' metadata.
    fn list(
        &self,
        input: AnalyticsWaitsListInput,
    ) -> BoxFuture<'_, Result<Page<AnalyticsWait>, WorldError>>;
}

/// Run and log metadata, as `@workflow/world`'s `analytics`.
pub trait Analytics: Send + Sync {
    /// Run metadata.
    fn runs(&self) -> &dyn AnalyticsRuns;

    /// The attribute keys runs carry.
    fn attributes(&self) -> &dyn AnalyticsAttributes;

    /// Step metadata.
    fn steps(&self) -> &dyn AnalyticsSteps;

    /// Event metadata.
    fn events(&self) -> &dyn AnalyticsEvents;

    /// Hook metadata.
    fn hooks(&self) -> &dyn AnalyticsHooks;

    /// Wait metadata.
    fn waits(&self) -> &dyn AnalyticsWaits;
}

/// Makes a call the core or the RPC server names by its protocol form.
pub(crate) async fn call(world: &dyn World, call: WorldCall) -> Result<WorldResult, WorldError> {
    match call {
        WorldCall::RunsGet(input) => world
            .runs()
            .get(input)
            .await
            .map(|x| WorldResult::Run(Box::new(x))),
        WorldCall::RunsGetEncryptionKey(input) => world
            .runs()
            .get_encryption_key(input)
            .await
            .map(WorldResult::EncryptionKey),
        WorldCall::EventsCreate(input) => world
            .events()
            .create(*input)
            .await
            .map(|x| WorldResult::Event(Box::new(x))),
        WorldCall::EventsCreateBatch(input) => world
            .events()
            .create_batch(input)
            .await
            .map(WorldResult::EventBatch),
        WorldCall::EventsGet(input) => world
            .events()
            .get(input)
            .await
            .map(|x| WorldResult::Event(Box::new(x))),
        WorldCall::EventsList(input) => world.events().list(input).await.map(WorldResult::Events),
        WorldCall::StreamsWriteMulti(input) => world
            .streams()
            .write_multi(input)
            .await
            .map(|()| WorldResult::Done),
        WorldCall::LocksTick(input) => world
            .locks()
            .ok_or_else(|| unsupported("locks.tick"))?
            .tick(input)
            .await
            .map(WorldResult::LockTick),
        WorldCall::Queue(input) => world.queue(*input).await.map(WorldResult::Queued),
        WorldCall::QueueBatch(input) => {
            world.queue_batch(input).await.map(WorldResult::QueuedBatch)
        }
    }
}

/// Makes a client call by its protocol form.
#[cfg(feature = "handlers")]
pub(crate) async fn client_call(
    world: &dyn World,
    call: ClientCall,
) -> Result<ClientResult, WorldError> {
    match call {
        ClientCall::RunsList(input) => world.runs().list(input).await.map(ClientResult::Runs),
        ClientCall::RunsSetAttributes(input) => world
            .runs()
            .set_attributes(input)
            .await
            .map(ClientResult::Attributes),
        ClientCall::RunsDeleteDataMany(input) => world
            .runs()
            .delete_data_many(input)
            .await
            .map(ClientResult::DeletedData),
        ClientCall::StepsGet(input) => world
            .steps()
            .get(input)
            .await
            .map(|x| ClientResult::Step(Box::new(x))),
        ClientCall::StepsList(input) => world.steps().list(input).await.map(ClientResult::Steps),
        ClientCall::EventsListByCorrelationId(input) => world
            .events()
            .list_by_correlation_id(input)
            .await
            .map(ClientResult::CorrelatedEvents),
        ClientCall::HooksGet(input) => world
            .hooks()
            .get(input)
            .await
            .map(|x| ClientResult::Hook(Box::new(x))),
        ClientCall::HooksList(input) => world.hooks().list(input).await.map(ClientResult::Hooks),
        ClientCall::StreamsClose(input) => world
            .streams()
            .close(input)
            .await
            .map(|()| ClientResult::Done),
        ClientCall::StreamsGetChunks(input) => world
            .streams()
            .get_chunks(input)
            .await
            .map(ClientResult::StreamChunks),
        ClientCall::StreamsGetInfo(input) => world
            .streams()
            .get_info(input)
            .await
            .map(ClientResult::StreamInfo),
        ClientCall::StreamsList(input) => world
            .streams()
            .list(input)
            .await
            .map(ClientResult::StreamNames),
        ClientCall::AnalyticsRunsGet(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .runs()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsRun(Box::new(x))),
        ClientCall::AnalyticsRunsList(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .runs()
            .list(input)
            .await
            .map(ClientResult::AnalyticsRuns),
        ClientCall::AnalyticsAttributesList(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .attributes()
            .list(input)
            .await
            .map(ClientResult::AnalyticsAttributes),
        ClientCall::AnalyticsStepsGet(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .steps()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsStep(Box::new(x))),
        ClientCall::AnalyticsStepsList(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .steps()
            .list(input)
            .await
            .map(ClientResult::AnalyticsSteps),
        ClientCall::AnalyticsEventsGet(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .events()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsEvent(Box::new(x))),
        ClientCall::AnalyticsEventsGetMany(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .events()
            .get_many(input)
            .await
            .map(ClientResult::AnalyticsEventsByIds),
        ClientCall::AnalyticsEventsList(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .events()
            .list(input)
            .await
            .map(ClientResult::AnalyticsEvents),
        ClientCall::AnalyticsEventsListByCorrelationId(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .events()
            .list_by_correlation_id(input)
            .await
            .map(ClientResult::AnalyticsEvents),
        ClientCall::AnalyticsHooksGet(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .hooks()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsHook(Box::new(x))),
        ClientCall::AnalyticsHooksList(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .hooks()
            .list(input)
            .await
            .map(ClientResult::AnalyticsHooks),
        ClientCall::AnalyticsWaitsGet(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .waits()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsWait(Box::new(x))),
        ClientCall::AnalyticsWaitsList(input) => world
            .analytics()
            .ok_or_else(|| unsupported("analytics"))?
            .waits()
            .list(input)
            .await
            .map(ClientResult::AnalyticsWaits),
    }
}

/// Serves a World's namespaces from a type's protocol calls: its inherent
/// `dispatch(WorldCall)`, `dispatch_client(ClientCall)` and
/// `hook_by_token(HooksGetByTokenInput)`.
#[cfg(any(
    feature = "testing",
    feature = "local",
    feature = "vercel",
    feature = "remote"
))]
macro_rules! serve_namespaces {
    ($world:ty $(, write_session = $write_session:ident)?) => {
        impl crate::world::Runs for $world {
            fn get(
                &self,
                input: crate::world::RunsGetInput,
            ) -> crate::world::BoxFuture<'_, Result<crate::world::Run, crate::world::WorldError>>
            {
                Box::pin(async move {
                    match self
                        .dispatch(crate::world::WorldCall::RunsGet(input))
                        .await?
                    {
                        crate::world::WorldResult::Run(out) => Ok(*out),
                        other => Err(crate::world::unexpected("runs.get", &other)),
                    }
                })
            }
            fn list(
                &self,
                input: crate::world::RunsListInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::Page<crate::world::Run>, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::RunsList(input))
                        .await?
                    {
                        crate::world::ClientResult::Runs(out) => Ok(out),
                        other => Err(crate::world::unexpected("runs.list", &other)),
                    }
                })
            }
            fn get_encryption_key(
                &self,
                input: crate::world::RunsGetEncryptionKeyInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<Option<crate::world::Payload>, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch(crate::world::WorldCall::RunsGetEncryptionKey(input))
                        .await?
                    {
                        crate::world::WorldResult::EncryptionKey(out) => Ok(out),
                        other => Err(crate::world::unexpected("runs.getEncryptionKey", &other)),
                    }
                })
            }
            fn set_attributes(
                &self,
                input: crate::world::RunsSetAttributesInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<std::collections::BTreeMap<String, String>, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::RunsSetAttributes(input))
                        .await?
                    {
                        crate::world::ClientResult::Attributes(out) => Ok(out),
                        other => Err(crate::world::unexpected("runs.setAttributes", &other)),
                    }
                })
            }
            fn delete_data_many(
                &self,
                input: crate::world::RunsDeleteDataManyInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::DeleteDataResult, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::RunsDeleteDataMany(input))
                        .await?
                    {
                        crate::world::ClientResult::DeletedData(out) => Ok(out),
                        other => Err(crate::world::unexpected("runs.deleteDataMany", &other)),
                    }
                })
            }
        }
        impl crate::world::Steps for $world {
            fn get(
                &self,
                input: crate::world::StepsGetInput,
            ) -> crate::world::BoxFuture<'_, Result<crate::world::Step, crate::world::WorldError>>
            {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::StepsGet(input))
                        .await?
                    {
                        crate::world::ClientResult::Step(out) => Ok(*out),
                        other => Err(crate::world::unexpected("steps.get", &other)),
                    }
                })
            }
            fn list(
                &self,
                input: crate::world::StepsListInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::Page<crate::world::Step>, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::StepsList(input))
                        .await?
                    {
                        crate::world::ClientResult::Steps(out) => Ok(out),
                        other => Err(crate::world::unexpected("steps.list", &other)),
                    }
                })
            }
        }
        impl crate::world::Events for $world {
            fn create(
                &self,
                input: crate::world::EventsCreateInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::EventResult, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch(crate::world::WorldCall::EventsCreate(Box::new(input)))
                        .await?
                    {
                        crate::world::WorldResult::Event(out) => Ok(*out),
                        other => Err(crate::world::unexpected("events.create", &other)),
                    }
                })
            }
            fn create_batch(
                &self,
                input: crate::world::EventsCreateBatchInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::EventBatchResult, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch(crate::world::WorldCall::EventsCreateBatch(input))
                        .await?
                    {
                        crate::world::WorldResult::EventBatch(out) => Ok(out),
                        other => Err(crate::world::unexpected("events.createBatch", &other)),
                    }
                })
            }
            fn get(
                &self,
                input: crate::world::EventsGetInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::EventResult, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch(crate::world::WorldCall::EventsGet(input))
                        .await?
                    {
                        crate::world::WorldResult::Event(out) => Ok(*out),
                        other => Err(crate::world::unexpected("events.get", &other)),
                    }
                })
            }
            fn list(
                &self,
                input: crate::world::EventsListInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::EventsPage, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch(crate::world::WorldCall::EventsList(input))
                        .await?
                    {
                        crate::world::WorldResult::Events(out) => Ok(out),
                        other => Err(crate::world::unexpected("events.list", &other)),
                    }
                })
            }
            fn list_by_correlation_id(
                &self,
                input: crate::world::EventsListByCorrelationIdInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::Page<crate::world::Event>, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::EventsListByCorrelationId(input))
                        .await?
                    {
                        crate::world::ClientResult::CorrelatedEvents(out) => Ok(out),
                        other => Err(crate::world::unexpected(
                            "events.listByCorrelationId",
                            &other,
                        )),
                    }
                })
            }
        }
        impl crate::world::Hooks for $world {
            fn get(
                &self,
                input: crate::world::HooksGetInput,
            ) -> crate::world::BoxFuture<'_, Result<crate::world::Hook, crate::world::WorldError>>
            {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::HooksGet(input))
                        .await?
                    {
                        crate::world::ClientResult::Hook(out) => Ok(*out),
                        other => Err(crate::world::unexpected("hooks.get", &other)),
                    }
                })
            }
            fn get_by_token(
                &self,
                input: crate::world::HooksGetByTokenInput,
            ) -> crate::world::BoxFuture<'_, Result<crate::world::Hook, crate::world::WorldError>>
            {
                let resolve = input.resolve_data;
                Box::pin(async move {
                    let mut hook = self.hook_by_token(input).await?;
                    if resolve == crate::world::ResolveData::None {
                        hook.strip_data();
                    }
                    Ok(hook)
                })
            }
            fn list(
                &self,
                input: crate::world::HooksListInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::Page<crate::world::Hook>, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::HooksList(input))
                        .await?
                    {
                        crate::world::ClientResult::Hooks(out) => Ok(out),
                        other => Err(crate::world::unexpected("hooks.list", &other)),
                    }
                })
            }
        }
        impl crate::world::Streams for $world {
            fn write_multi(
                &self,
                input: crate::world::StreamsWriteMultiInput,
            ) -> crate::world::BoxFuture<'_, Result<(), crate::world::WorldError>> {
                Box::pin(async move {
                    match self
                        .dispatch(crate::world::WorldCall::StreamsWriteMulti(input))
                        .await?
                    {
                        crate::world::WorldResult::Done => Ok(()),
                        other => Err(crate::world::unexpected("streams.writeMulti", &other)),
                    }
                })
            }
            fn close(
                &self,
                input: crate::world::StreamRef,
            ) -> crate::world::BoxFuture<'_, Result<(), crate::world::WorldError>> {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::StreamsClose(input))
                        .await?
                    {
                        crate::world::ClientResult::Done => Ok(()),
                        other => Err(crate::world::unexpected("streams.close", &other)),
                    }
                })
            }
            fn get_chunks(
                &self,
                input: crate::world::StreamsGetChunksInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::StreamChunksPage, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::StreamsGetChunks(input))
                        .await?
                    {
                        crate::world::ClientResult::StreamChunks(out) => Ok(out),
                        other => Err(crate::world::unexpected("streams.getChunks", &other)),
                    }
                })
            }
            fn get_info(
                &self,
                input: crate::world::StreamRef,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::StreamInfo, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::StreamsGetInfo(input))
                        .await?
                    {
                        crate::world::ClientResult::StreamInfo(out) => Ok(out),
                        other => Err(crate::world::unexpected("streams.getInfo", &other)),
                    }
                })
            }
            fn list(
                &self,
                input: crate::world::RunRef,
            ) -> crate::world::BoxFuture<'_, Result<Vec<String>, crate::world::WorldError>> {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::StreamsList(input))
                        .await?
                    {
                        crate::world::ClientResult::StreamNames(out) => Ok(out),
                        other => Err(crate::world::unexpected("streams.list", &other)),
                    }
                })
            }
            $(
                fn create_write_session(
                    &self,
                    input: crate::world::StreamsCreateWriteSessionInput,
                ) -> crate::world::BoxFuture<
                    '_,
                    Result<
                        Option<Box<dyn crate::world::StreamWriteSession>>,
                        crate::world::WorldError,
                    >,
                > {
                    Box::pin(std::future::ready(Ok(self.$write_session(input))))
                }
            )?
        }
        impl crate::world::Locks for $world {
            fn tick(
                &self,
                input: crate::world::LockTickParams,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::LockTickResult, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch(crate::world::WorldCall::LocksTick(input))
                        .await?
                    {
                        crate::world::WorldResult::LockTick(out) => Ok(out),
                        other => Err(crate::world::unexpected("locks.tick", &other)),
                    }
                })
            }
        }
        impl crate::world::AnalyticsRuns for $world {
            fn get(
                &self,
                input: crate::world::RunRef,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::AnalyticsRun, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::AnalyticsRunsGet(input))
                        .await?
                    {
                        crate::world::ClientResult::AnalyticsRun(out) => Ok(*out),
                        other => Err(crate::world::unexpected("analytics.runs.get", &other)),
                    }
                })
            }
            fn list(
                &self,
                input: crate::world::AnalyticsRunsListInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::Page<crate::world::AnalyticsRun>, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::AnalyticsRunsList(input))
                        .await?
                    {
                        crate::world::ClientResult::AnalyticsRuns(out) => Ok(out),
                        other => Err(crate::world::unexpected("analytics.runs.list", &other)),
                    }
                })
            }
        }
        impl crate::world::AnalyticsAttributes for $world {
            fn list(
                &self,
                input: crate::world::AnalyticsAttributesListInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<
                    crate::world::Page<crate::world::AnalyticsAttributeKey>,
                    crate::world::WorldError,
                >,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::AnalyticsAttributesList(input))
                        .await?
                    {
                        crate::world::ClientResult::AnalyticsAttributes(out) => Ok(out),
                        other => Err(crate::world::unexpected(
                            "analytics.attributes.list",
                            &other,
                        )),
                    }
                })
            }
        }
        impl crate::world::AnalyticsSteps for $world {
            fn get(
                &self,
                input: crate::world::AnalyticsStepRef,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::AnalyticsStep, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::AnalyticsStepsGet(input))
                        .await?
                    {
                        crate::world::ClientResult::AnalyticsStep(out) => Ok(*out),
                        other => Err(crate::world::unexpected("analytics.steps.get", &other)),
                    }
                })
            }
            fn list(
                &self,
                input: crate::world::AnalyticsRunScopedInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::Page<crate::world::AnalyticsStep>, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::AnalyticsStepsList(input))
                        .await?
                    {
                        crate::world::ClientResult::AnalyticsSteps(out) => Ok(out),
                        other => Err(crate::world::unexpected("analytics.steps.list", &other)),
                    }
                })
            }
        }
        impl crate::world::AnalyticsEvents for $world {
            fn get(
                &self,
                input: crate::world::AnalyticsEventRef,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::AnalyticsEvent, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::AnalyticsEventsGet(input))
                        .await?
                    {
                        crate::world::ClientResult::AnalyticsEvent(out) => Ok(*out),
                        other => Err(crate::world::unexpected("analytics.events.get", &other)),
                    }
                })
            }
            fn get_many(
                &self,
                input: crate::world::AnalyticsEventsGetManyInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<Vec<crate::world::AnalyticsEvent>, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::AnalyticsEventsGetMany(input))
                        .await?
                    {
                        crate::world::ClientResult::AnalyticsEventsByIds(out) => Ok(out),
                        other => Err(crate::world::unexpected("analytics.events.getMany", &other)),
                    }
                })
            }
            fn list(
                &self,
                input: crate::world::AnalyticsEventsListInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::Page<crate::world::AnalyticsEvent>, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::AnalyticsEventsList(input))
                        .await?
                    {
                        crate::world::ClientResult::AnalyticsEvents(out) => Ok(out),
                        other => Err(crate::world::unexpected("analytics.events.list", &other)),
                    }
                })
            }
            fn list_by_correlation_id(
                &self,
                input: crate::world::AnalyticsEventsListByCorrelationIdInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::Page<crate::world::AnalyticsEvent>, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(
                            crate::world::ClientCall::AnalyticsEventsListByCorrelationId(input),
                        )
                        .await?
                    {
                        crate::world::ClientResult::AnalyticsEvents(out) => Ok(out),
                        other => Err(crate::world::unexpected(
                            "analytics.events.listByCorrelationId",
                            &other,
                        )),
                    }
                })
            }
        }
        impl crate::world::AnalyticsHooks for $world {
            fn get(
                &self,
                input: crate::world::AnalyticsHookRef,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::AnalyticsHook, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::AnalyticsHooksGet(input))
                        .await?
                    {
                        crate::world::ClientResult::AnalyticsHook(out) => Ok(*out),
                        other => Err(crate::world::unexpected("analytics.hooks.get", &other)),
                    }
                })
            }
            fn list(
                &self,
                input: crate::world::AnalyticsRunScopedInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::Page<crate::world::AnalyticsHook>, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::AnalyticsHooksList(input))
                        .await?
                    {
                        crate::world::ClientResult::AnalyticsHooks(out) => Ok(out),
                        other => Err(crate::world::unexpected("analytics.hooks.list", &other)),
                    }
                })
            }
        }
        impl crate::world::AnalyticsWaits for $world {
            fn get(
                &self,
                input: crate::world::AnalyticsWaitRef,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::AnalyticsWait, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::AnalyticsWaitsGet(input))
                        .await?
                    {
                        crate::world::ClientResult::AnalyticsWait(out) => Ok(*out),
                        other => Err(crate::world::unexpected("analytics.waits.get", &other)),
                    }
                })
            }
            fn list(
                &self,
                input: crate::world::AnalyticsWaitsListInput,
            ) -> crate::world::BoxFuture<
                '_,
                Result<crate::world::Page<crate::world::AnalyticsWait>, crate::world::WorldError>,
            > {
                Box::pin(async move {
                    match self
                        .dispatch_client(crate::world::ClientCall::AnalyticsWaitsList(input))
                        .await?
                    {
                        crate::world::ClientResult::AnalyticsWaits(out) => Ok(out),
                        other => Err(crate::world::unexpected("analytics.waits.list", &other)),
                    }
                })
            }
        }
        impl crate::world::Analytics for $world {
            fn runs(&self) -> &dyn crate::world::AnalyticsRuns {
                self
            }
            fn attributes(&self) -> &dyn crate::world::AnalyticsAttributes {
                self
            }
            fn steps(&self) -> &dyn crate::world::AnalyticsSteps {
                self
            }
            fn events(&self) -> &dyn crate::world::AnalyticsEvents {
                self
            }
            fn hooks(&self) -> &dyn crate::world::AnalyticsHooks {
                self
            }
            fn waits(&self) -> &dyn crate::world::AnalyticsWaits {
                self
            }
        }
    };
}
#[cfg(any(
    feature = "testing",
    feature = "local",
    feature = "vercel",
    feature = "remote"
))]
pub(crate) use serve_namespaces;

/// The namespace accessors and queue calls of a World whose type serves
/// them with [`serve_namespaces`].
#[cfg(any(
    feature = "testing",
    feature = "local",
    feature = "vercel",
    feature = "remote"
))]
macro_rules! namespace_accessors {
    () => {
        fn runs(&self) -> &dyn crate::world::Runs {
            self
        }
        fn steps(&self) -> &dyn crate::world::Steps {
            self
        }
        fn events(&self) -> &dyn crate::world::Events {
            self
        }
        fn hooks(&self) -> &dyn crate::world::Hooks {
            self
        }
        fn streams(&self) -> &dyn crate::world::Streams {
            self
        }
        fn locks(&self) -> Option<&dyn crate::world::Locks> {
            crate::world::World::capabilities(self).lock_ticks.then_some(self as _)
        }
        fn analytics(&self) -> Option<&dyn crate::world::Analytics> {
            crate::world::World::features(self).analytics.then_some(self as _)
        }
        fn queue(
            &self,
            input: crate::world::QueueInput,
        ) -> crate::world::BoxFuture<'_, Result<crate::world::QueueResult, crate::world::WorldError>> {
            Box::pin(async move {
                match self.dispatch(crate::world::WorldCall::Queue(Box::new(input))).await? {
                    crate::world::WorldResult::Queued(result) => Ok(result),
                    other => Err(crate::world::unexpected("queue.queue", &other)),
                }
            })
        }
        fn queue_batch(
            &self,
            input: crate::world::QueueBatchInput,
        ) -> crate::world::BoxFuture<'_, Result<crate::world::QueueBatchResult, crate::world::WorldError>> {
            Box::pin(async move {
                match self.dispatch(crate::world::WorldCall::QueueBatch(input.clone())).await {
                    Ok(crate::world::WorldResult::QueuedBatch(results)) => Ok(results),
                    Ok(other) => Err(crate::world::unexpected("queue.queueBatch", &other)),
                    Err(error) if error.code == crate::world::WorldErrorCode::Unimplemented => {
                        Ok(crate::world::queue_each(self, input).await)
                    }
                    Err(error) => Err(error),
                }
            })
        }
    };
}
#[cfg(any(
    feature = "testing",
    feature = "local",
    feature = "vercel",
    feature = "remote"
))]
pub(crate) use namespace_accessors;

/// Queues a batch's messages one at a time.
pub(crate) async fn queue_each<W: World + ?Sized>(
    world: &W,
    input: QueueBatchInput,
) -> QueueBatchResult {
    let mut results = Vec::with_capacity(input.items.len());
    for item in input.items {
        let message = QueueInput {
            queue_name: input.queue_name.clone(),
            message: item.message,
            opts: item.opts,
        };
        results.push(world.queue(message).await);
    }
    results
}

/// Returns the error a call answered with a result of another call.
#[cfg(any(
    feature = "testing",
    feature = "local",
    feature = "vercel",
    feature = "remote"
))]
pub(crate) fn unexpected(method: &str, result: &impl std::fmt::Debug) -> WorldError {
    world_error(
        WorldErrorCode::Internal,
        format!("{method} answered {result:?}"),
    )
}

/// Returns the error a World answers a call it does not serve with.
pub fn unsupported(method: &str) -> WorldError {
    WorldError {
        sentinel: "unsupported".into(),
        ..world_error(
            WorldErrorCode::Unimplemented,
            format!("{method} is not supported by this World"),
        )
    }
}

/// Returns a World error of `code`.
pub fn world_error(code: WorldErrorCode, message: impl Into<String>) -> WorldError {
    WorldError {
        code,
        message: message.into(),
        sentinel: String::new(),
        conflicting_run_id: None,
        retry_after: None,
        step_id: None,
        name: None,
        retry_at: None,
        lock_tick: None,
        lock_handoffs: Vec::new(),
    }
}
