//! The protocol's calls made through a World's namespaces.

use super::*;

/// Makes a call the core or the RPC server names by its protocol form.
pub(crate) async fn call(world: &dyn World, call: WorldCall) -> Result<WorldResult, WorldError> {
    match call {
        WorldCall::RunsGetEncryptionKey(input) => world
            .get_encryption_key_for_run(input)
            .await
            .map(WorldResult::EncryptionKey),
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
        call => storage_call(world, call).await,
    }
}

/// [`call`] for the calls a World's storage and streams answer alone.
pub(crate) async fn storage_call<S: Storage + Streamer + ?Sized>(
    storage: &S,
    call: WorldCall,
) -> Result<WorldResult, WorldError> {
    match call {
        WorldCall::RunsGet(input) => storage
            .runs()
            .get(input)
            .await
            .map(|x| WorldResult::Run(Box::new(x))),
        WorldCall::EventsCreate(input) => storage
            .events()
            .create(*input)
            .await
            .map(|x| WorldResult::Event(Box::new(x))),
        WorldCall::EventsCreateBatch(input) => storage
            .events()
            .create_batch(input)
            .await
            .map(WorldResult::EventBatch),
        WorldCall::EventsGet(input) => storage
            .events()
            .get(input)
            .await
            .map(|x| WorldResult::Event(Box::new(x))),
        WorldCall::EventsList(input) => storage.events().list(input).await.map(WorldResult::Events),
        WorldCall::EventsListByCorrelationId(input) => storage
            .events()
            .list_by_correlation_id(input)
            .await
            .map(|page| {
                WorldResult::Events(EventListResponse {
                    data: page.data,
                    cursor: page.cursor,
                    has_more: page.has_more,
                    snapshot: None,
                    max_events: None,
                })
            }),
        WorldCall::StreamsWriteMulti(input) => storage
            .streams()
            .write_multi(input)
            .await
            .map(|()| WorldResult::Done),
        WorldCall::StreamsClose(input) => storage
            .streams()
            .close(input)
            .await
            .map(|()| WorldResult::Done),
        WorldCall::HooksGetByToken(input) => storage
            .hooks()
            .get_by_token(input)
            .await
            .map(|x| WorldResult::Hook(Box::new(x))),
        other => Err(workflow_sdk_rs_core::rules::errors::unimplemented(
            other.method(),
        )),
    }
}

/// Makes a client call by its protocol form.
#[cfg(feature = "handlers")]
pub(crate) async fn client_call(
    world: &dyn World,
    call: ClientCall,
) -> Result<ClientResult, WorldError> {
    storage_client_call(world, world.analytics(), call).await
}

/// [`client_call`] for a World's storage and streams, and the analytics it
/// serves.
#[cfg(feature = "handlers")]
pub(crate) async fn storage_client_call<S: Storage + Streamer + ?Sized>(
    storage: &S,
    analytics: Option<&dyn Analytics>,
    call: ClientCall,
) -> Result<ClientResult, WorldError> {
    match call {
        ClientCall::RunsList(input) => storage.runs().list(input).await.map(ClientResult::Runs),
        ClientCall::RunsSetAttributes(input) => storage
            .runs()
            .set_attributes(input)
            .await
            .map(ClientResult::Attributes),
        ClientCall::RunsDeleteDataMany(input) => storage
            .runs()
            .delete_data_many(input)
            .await
            .map(ClientResult::DeletedData),
        ClientCall::StepsGet(input) => storage
            .steps()
            .get(input)
            .await
            .map(|x| ClientResult::Step(Box::new(x))),
        ClientCall::StepsList(input) => storage.steps().list(input).await.map(ClientResult::Steps),
        ClientCall::EventsListByCorrelationId(input) => storage
            .events()
            .list_by_correlation_id(input)
            .await
            .map(ClientResult::CorrelatedEvents),
        ClientCall::HooksGet(input) => storage
            .hooks()
            .get(input)
            .await
            .map(|x| ClientResult::Hook(Box::new(x))),
        ClientCall::HooksList(input) => storage.hooks().list(input).await.map(ClientResult::Hooks),
        ClientCall::StreamsClose(input) => storage
            .streams()
            .close(input)
            .await
            .map(|()| ClientResult::Done),
        ClientCall::StreamsGetChunks(input) => storage
            .streams()
            .get_chunks(input)
            .await
            .map(ClientResult::StreamChunks),
        ClientCall::StreamsGetInfo(input) => storage
            .streams()
            .get_info(input)
            .await
            .map(ClientResult::StreamInfo),
        ClientCall::StreamsList(input) => storage
            .streams()
            .list(input)
            .await
            .map(ClientResult::StreamNames),
        ClientCall::AnalyticsRunsGet(input) => analytics
            .ok_or_else(|| unsupported("analytics"))?
            .runs()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsRun(Box::new(x))),
        ClientCall::AnalyticsRunsList(input) => analytics
            .ok_or_else(|| unsupported("analytics"))?
            .runs()
            .list(input)
            .await
            .map(ClientResult::AnalyticsRuns),
        ClientCall::AnalyticsAttributesList(input) => analytics
            .ok_or_else(|| unsupported("analytics"))?
            .attributes()
            .list(input)
            .await
            .map(ClientResult::AnalyticsAttributes),
        ClientCall::AnalyticsStepsGet(input) => analytics
            .ok_or_else(|| unsupported("analytics"))?
            .steps()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsStep(Box::new(x))),
        ClientCall::AnalyticsStepsList(input) => analytics
            .ok_or_else(|| unsupported("analytics"))?
            .steps()
            .list(input)
            .await
            .map(ClientResult::AnalyticsSteps),
        ClientCall::AnalyticsEventsGet(input) => analytics
            .ok_or_else(|| unsupported("analytics"))?
            .events()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsEvent(Box::new(x))),
        ClientCall::AnalyticsEventsGetMany(input) => analytics
            .ok_or_else(|| unsupported("analytics"))?
            .events()
            .get_many(input)
            .await
            .map(ClientResult::AnalyticsEventsByIds),
        ClientCall::AnalyticsEventsList(input) => analytics
            .ok_or_else(|| unsupported("analytics"))?
            .events()
            .list(input)
            .await
            .map(ClientResult::AnalyticsEvents),
        ClientCall::AnalyticsEventsListByCorrelationId(input) => analytics
            .ok_or_else(|| unsupported("analytics"))?
            .events()
            .list_by_correlation_id(input)
            .await
            .map(ClientResult::AnalyticsEvents),
        ClientCall::AnalyticsHooksGet(input) => analytics
            .ok_or_else(|| unsupported("analytics"))?
            .hooks()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsHook(Box::new(x))),
        ClientCall::AnalyticsHooksList(input) => analytics
            .ok_or_else(|| unsupported("analytics"))?
            .hooks()
            .list(input)
            .await
            .map(ClientResult::AnalyticsHooks),
        ClientCall::AnalyticsWaitsGet(input) => analytics
            .ok_or_else(|| unsupported("analytics"))?
            .waits()
            .get(input)
            .await
            .map(|x| ClientResult::AnalyticsWait(Box::new(x))),
        ClientCall::AnalyticsWaitsList(input) => analytics
            .ok_or_else(|| unsupported("analytics"))?
            .waits()
            .list(input)
            .await
            .map(ClientResult::AnalyticsWaits),
    }
}

/// Queues a batch's messages one at a time.
pub(crate) async fn queue_each<W: Queue + ?Sized>(
    world: &W,
    input: QueueBatchInput,
) -> Vec<QueueBatchResult> {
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
