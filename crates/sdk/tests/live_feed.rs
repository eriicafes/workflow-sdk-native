//! A delivery that waits on a long inline step reads its run's live event
//! feed, so a hook resume another writer makes reaches the workflow while
//! the step still runs: through the World's push on the
//! Local World, through the poll of the log's tail on the Postgres World
//! (whose push stops at a hook resume, as world-postgres's does) and on a
//! World whose push is lost or missing. The Postgres tests run on the
//! database `DATABASE_URL` names, and are skipped when it names none.

#![cfg(all(any(feature = "local", feature = "postgres"), not(feature = "client")))]

use std::future::IntoFuture;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use workflow::future::Either;
use workflow::{Run, step, workflow};

static STARTED: Mutex<Vec<String>> = Mutex::new(Vec::new());
static RELEASED: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn contains(list: &Mutex<Vec<String>>, token: &str) -> bool {
    list.lock().unwrap().iter().any(|item| item == token)
}

/// Runs until the test releases `token`, at most a minute.
#[step]
async fn held_step(token: String) -> String {
    STARTED.lock().unwrap().push(token.clone());
    let started = Instant::now();
    while !contains(&RELEASED, &token) && started.elapsed() < Duration::from_secs(60) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    token
}

/// Races a held inline step against the hook `token`.
#[workflow]
async fn step_or_hook(token: String) -> Result<String, workflow::Error> {
    let hook =
        workflow::create_hook_with::<String>(workflow::HookOptions::new().token(token.clone()));
    let step = std::pin::pin!(held_step(token));
    match workflow::future::select(step, hook.into_future()).await {
        Either::Left((step, _)) => Ok(format!("step {step}")),
        Either::Right((payload, _)) => Ok(format!("hook {}", payload?)),
    }
}

/// Awaits a held inline step, then the hook `token`.
#[workflow]
async fn step_then_hook(token: String) -> Result<String, workflow::Error> {
    let hook =
        workflow::create_hook_with::<String>(workflow::HookOptions::new().token(token.clone()));
    let step = held_step(token).await;
    Ok(format!("step {step}, hook {}", hook.await?))
}

/// Resumes the hook `token` while its run's step is held, which wakes the
/// delivery to replay with the step still running, then releases the step
/// and checks that it ran once.
async fn resume_before_the_step_returns(
    world: &(impl workflow::worlds::World + Clone),
    run: &Run<String>,
    token: &str,
) {
    step_started(token).await;
    workflow::with_world(
        world.clone(),
        workflow::resume_hook(token, &"go".to_owned()),
    )
    .await
    .unwrap();
    // Long enough for the poll without a push to bring the resume.
    tokio::time::sleep(Duration::from_secs(3)).await;
    RELEASED.lock().unwrap().push(token.to_owned());
    let result = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("the run completes")
        .unwrap();
    assert_eq!(result, format!("step {token}, hook go"));
    let runs = STARTED
        .lock()
        .unwrap()
        .iter()
        .filter(|t| *t == token)
        .count();
    assert_eq!(runs, 1, "the step ran again");
}

/// Waits until the run's inline step for `token` runs.
async fn step_started(token: &str) {
    let started = Instant::now();
    while !contains(&STARTED, token) {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the step did not start"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Resumes the hook `token` while its run's step is held, and returns how
/// long the run took to complete after, with the step still held.
async fn resume_during_the_step(
    world: &(impl workflow::worlds::World + Clone),
    run: &Run<String>,
    token: &str,
) -> Duration {
    step_started(token).await;
    let resumed = Instant::now();
    workflow::with_world(
        world.clone(),
        workflow::resume_hook(token, &"go".to_owned()),
    )
    .await
    .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(30), run.return_value())
        .await
        .expect("the run waited for the step")
        .unwrap();
    let took = resumed.elapsed();
    assert_eq!(result, "hook go");
    assert!(!contains(&RELEASED, token));
    RELEASED.lock().unwrap().push(token.to_owned());
    took
}

#[cfg(feature = "local")]
mod local {
    use std::sync::{Arc, OnceLock};

    use futures_util::StreamExt;
    use workflow::worlds::local::LocalWorld;
    use workflow::worlds::{
        Analytics, BoxFuture, Event, EventBatchResult, EventFeed, EventListResponse, EventResult,
        Events, EventsCreateBatchInput, EventsCreateInput, EventsGetInput,
        EventsListByCorrelationIdInput, EventsListInput, EventsSubscribeInput, Executor, Features,
        Hooks, PaginatedResponse, Queue, QueueBatchInput, QueueBatchResult, QueueHandlerResult,
        QueueInput, QueueMeta, QueuePayload, QueueResult, Runs, Runtime, Steps, Storage, Streamer,
        Streams, World, WorldCapabilities, WorldError, WorldErrorCode, WorldLocks, world_error,
    };
    use workflow::{Limits, Registry};
    use workflow_sdk_rs_core::protocol::time::Millis;

    use super::*;

    /// The World's push delivers the resume: the poll that backs a live
    /// push is an hour away.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_hook_resumed_during_an_inline_step_is_seen_through_the_push() {
        let world = LocalWorld::open_temp(Registry::registered().limits(Limits {
            orchestrator_feed_poll_interval: Some(Millis(3_600_000)),
            ..Limits::default()
        }));
        let token = "feed:local-push".to_owned();
        let run = workflow::start_on(&world, step_or_hook, token.clone())
            .await
            .unwrap();
        let took = resume_during_the_step(&world, &run, &token).await;
        assert!(took < Duration::from_secs(30), "{took:?}");
        World::close(&world).await.unwrap();
    }

    /// A resume that wakes the delivery while it awaits the step replays
    /// with the step still running, rather than running it again.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_replay_woken_during_an_inline_step_leaves_it_running() {
        let world = LocalWorld::open_temp(Registry::registered());
        let token = "feed:local-replay".to_owned();
        let run = workflow::start_on(&world, step_then_hook, token.clone())
            .await
            .unwrap();
        resume_before_the_step_returns(&world, &run, &token).await;
        World::close(&world).await.unwrap();
    }

    /// Without a push, the poll of the log's tail brings the resume, at
    /// the interval without a push (2 seconds) or its first backoff.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_world_whose_push_fails_falls_back_to_reads() {
        let took = through(Push::Fails, "feed:local-fails").await;
        assert!(took < Duration::from_secs(30), "{took:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_world_without_a_push_reads_the_log() {
        let took = through(Push::Missing, "feed:local-missing").await;
        assert!(took < Duration::from_secs(30), "{took:?}");
    }

    /// Runs [`step_or_hook`] on the Local World seen through [`Pushless`],
    /// and returns how long the resume took to reach it.
    async fn through(push: Push, token: &str) -> Duration {
        let executor = Arc::new(Through::default());
        let world = LocalWorld::open_temp(executor.clone());
        let seen = Pushless {
            inner: Arc::new(world.clone()),
            push,
        };
        let _ = executor.runtime.set(Runtime::new(seen));
        let run = workflow::start_on(&world, step_or_hook, token.to_owned())
            .await
            .unwrap();
        let took = resume_during_the_step(&world, &run, token).await;
        World::close(&world).await.unwrap();
        took
    }

    /// Executes each delivery on a runtime of its own World.
    #[derive(Default)]
    struct Through {
        runtime: OnceLock<Runtime>,
    }

    impl Executor for Through {
        fn execute<'a>(
            &'a self,
            _: &'a Runtime,
            message: QueuePayload,
            meta: QueueMeta,
        ) -> BoxFuture<'a, Result<QueueHandlerResult, workflow::Error>> {
            Box::pin(async move {
                let runtime = self.runtime.get().expect("the runtime is set");
                runtime
                    .execute(&Registry::registered(), message, meta)
                    .await
            })
        }
    }

    #[derive(Clone, Copy)]
    enum Push {
        /// The subscription fails at once.
        Fails,
        /// The World has none.
        Missing,
    }

    /// The Local World without its push.
    #[derive(Clone)]
    struct Pushless {
        inner: Arc<dyn World>,
        push: Push,
    }

    impl World for Pushless {
        fn capabilities(&self) -> WorldCapabilities {
            self.inner.capabilities()
        }

        fn features(&self) -> Features {
            self.inner.features()
        }

        fn spec_version(&self) -> u32 {
            self.inner.spec_version()
        }

        fn locks(&self) -> Option<&dyn WorldLocks> {
            self.inner.locks()
        }

        fn analytics(&self) -> Option<&dyn Analytics> {
            self.inner.analytics()
        }
    }

    impl Storage for Pushless {
        fn runs(&self) -> &dyn Runs {
            self.inner.runs()
        }

        fn steps(&self) -> &dyn Steps {
            self.inner.steps()
        }

        fn events(&self) -> &dyn Events {
            self
        }

        fn hooks(&self) -> &dyn Hooks {
            self.inner.hooks()
        }
    }

    impl Queue for Pushless {
        fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>> {
            self.inner.queue(input)
        }

        fn queue_batch(
            &self,
            input: QueueBatchInput,
        ) -> BoxFuture<'_, Result<Vec<QueueBatchResult>, WorldError>> {
            self.inner.queue_batch(input)
        }
    }

    impl Streamer for Pushless {
        fn streams(&self) -> &dyn Streams {
            self.inner.streams()
        }
    }

    impl Events for Pushless {
        fn create(
            &self,
            input: EventsCreateInput,
        ) -> BoxFuture<'_, Result<EventResult, WorldError>> {
            self.inner.events().create(input)
        }

        fn create_batch(
            &self,
            input: EventsCreateBatchInput,
        ) -> BoxFuture<'_, Result<EventBatchResult, WorldError>> {
            self.inner.events().create_batch(input)
        }

        fn get(&self, input: EventsGetInput) -> BoxFuture<'_, Result<EventResult, WorldError>> {
            self.inner.events().get(input)
        }

        fn list(
            &self,
            input: EventsListInput,
        ) -> BoxFuture<'_, Result<EventListResponse, WorldError>> {
            self.inner.events().list(input)
        }

        fn list_by_correlation_id(
            &self,
            input: EventsListByCorrelationIdInput,
        ) -> BoxFuture<'_, Result<PaginatedResponse<Event>, WorldError>> {
            self.inner.events().list_by_correlation_id(input)
        }

        fn subscribe(
            &self,
            _: EventsSubscribeInput,
        ) -> BoxFuture<'_, Result<Option<EventFeed>, WorldError>> {
            let feed = match self.push {
                Push::Missing => None,
                Push::Fails => Some(
                    futures_util::stream::iter([Err(world_error(
                        WorldErrorCode::Internal,
                        "the push was lost".to_owned(),
                    ))])
                    .boxed(),
                ),
            };
            Box::pin(std::future::ready(Ok(feed)))
        }
    }
}

#[cfg(feature = "postgres")]
mod postgres {
    use std::sync::atomic::{AtomicU64, Ordering};

    use std::sync::Arc;

    use workflow::Registry;
    use workflow::worlds::postgres::{Config, PostgresWorld};

    use super::*;

    /// The Postgres World's push stops at a hook resume, which its wake
    /// delivers; the poll of the log's tail then brings it to the delivery
    /// that runs the step, within the interval without a push.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_hook_resumed_during_an_inline_step_is_seen_before_it_ends() {
        let Some(config) = config("feed") else {
            return;
        };
        let world = PostgresWorld::open(Config {
            executor: Some(Arc::new(Registry::registered())),
            ..config
        })
        .await
        .unwrap();
        let token = "feed:postgres".to_owned();
        let run = workflow::start_on(&world, step_or_hook, token.clone())
            .await
            .unwrap();
        let took = resume_during_the_step(&world, &run, &token).await;
        assert!(took < Duration::from_secs(30), "{took:?}");
        world.close().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_replay_woken_during_an_inline_step_leaves_it_running() {
        let Some(config) = config("feed_replay") else {
            return;
        };
        let world = PostgresWorld::open(Config {
            executor: Some(Arc::new(Registry::registered())),
            ..config
        })
        .await
        .unwrap();
        let token = "feed:postgres-replay".to_owned();
        let run = workflow::start_on(&world, step_then_hook, token.clone())
            .await
            .unwrap();
        resume_before_the_step_returns(&world, &run, &token).await;
        world.close().await;
    }

    fn config(name: &str) -> Option<Config> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let url = std::env::var("DATABASE_URL")
            .ok()
            .filter(|url| !url.trim().is_empty());
        let Some(url) = url else {
            eprintln!("DATABASE_URL is not set: skipping the Postgres World's tests");
            return None;
        };
        let id = format!(
            "{}_{}_{name}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        Some(Config {
            connection_string: Some(url),
            max_pool_size: Some(10),
            schema: Some(format!("wt_{id}")),
            graphile_schema: Some(format!("gw_{id}")),
            queue_concurrency: Some(8),
            poll_interval: Some(Duration::from_millis(100)),
            shutdown_grace: Some(Duration::from_millis(500)),
            ..Config::default()
        })
    }
}
