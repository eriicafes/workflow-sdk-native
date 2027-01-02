//! Helpers for testing workflows end to end, in process, as the Workflow
//! SDK's `@workflow/vitest` does, and the
//! World conformance suite a World's own tests run.
//!
//! A [`TestWorld`] is a Local World in a temporary directory, which executes
//! every delivery in the test's process.
//! Start a run on it and await its result as in production:
//!
//! ```ignore
//! let world = workflow::worlds::testing::TestWorld::new();
//! let run = world.start(place_order, ("order_1".into(), 100)).await?;
//! assert_eq!(run.return_value().await?, "charged");
//! ```
//!
//! [`wait_for_sleep`] and [`wait_for_hook`] wait until a run is parked on a
//! sleep or a hook, so a test can wake the sleep with
//! [`Run::wake_up_with`], resume the hook with [`TestWorld::resume_hook`] or
//! send its webhook a request with [`TestWorld::resume_webhook`].
//! [`events`] reads a run's event log, to check what it recorded.
//!
//! # Replay check
//!
//! A [`TestWorld`] checks that each workflow is deterministic, as a
//! replayer checks a finished run's history: once a run's workflow
//! completes, its delivery runs the workflow once more from its start, fed
//! the steps' results, hook payloads and other jobs of the run's log in the
//! order it got them, and fails the run when the second run sends a
//! different command, such as another step or a step with other arguments,
//! or returns a different value. The run's error names the first
//! difference. A test of a workflow that is meant to differ, such as one
//! that tests the check, turns it off with [`TestWorld::replay_check`]. A
//! run that fails keeps its own error unchecked.
//!
//! The `testing` feature also makes the SDK's time follow Tokio's clock
//! (see [`Clock`](crate::worlds::Clock)). On a runtime whose time is paused,
//! `#[tokio::test(start_paused = true)]`, a sleep of any length, a retry
//! delay or a timeout ends as soon as everything else waits, without
//! waking it:
//!
//! ```ignore
//! #[tokio::test(start_paused = true)]
//! async fn bills_twice_a_month_apart() {
//!     let world = TestWorld::new();
//!     let run = world.start(monthly, "c_1".into()).await.unwrap();
//!     // The paused clock moves to the run's timer while the test sleeps.
//!     tokio::time::sleep(Duration::from_secs(30 * 86_400 + 60)).await;
//!     assert_eq!(run.return_value().await.unwrap(), 2);
//! }
//! ```
//!
//! A call that waits on the World, such as [`Run::return_value`], wakes on the
//! World's writes and checks every 100 ms for another process's, so while
//! it waits a paused clock advances in 100 ms steps: sleep the test past a
//! long sleep before waiting on the run.
//!
//! # World conformance
//!
//! [`world_vectors`] plays the World vectors of `spec/vectors/world` and
//! `spec/vectors/world-local` against a [`World`] through its namespaces. A World crate
//! runs it from its own tests:
//!
//! ```ignore
//! use workflow::worlds::testing::{Divergences, Vectors, world_vectors};
//!
//! #[tokio::test]
//! async fn my_world_conforms() {
//!     let Some(vectors) = Vectors::locate().unwrap() else {
//!         eprintln!("no World vectors: set WORLD_VECTORS to a checkout's spec/vectors");
//!         return;
//!     };
//!     world_vectors(&vectors, &Divergences::new(), |clock| async move {
//!         MyWorld::open_with_clock(clock).await
//!     })
//!     .await
//!     .unwrap();
//! }
//! ```
//!
//! Each vector is a script of World calls, each made at the time its entry
//! names, with the answer the reference World gave. Each vector gets a new
//! World from the caller's factory, with a [`Clock`](crate::worlds::Clock)
//! that reads each call's time, which the World decides its calls by. The
//! World is closed after its vector.
//!
//! A World passes a call when its answer holds what the vector's does,
//! where a field one leaves out equals the other's default (`null`,
//! `false`, empty), leaving out what each World writes its own way: error
//! messages, page cursors, `maxEvents`, `allocated`, a `hook_received`'s
//! `resumeId` and the `lockTick` a World that runs lock ticks names. Wait
//! IDs are compared as the reference writes them, `{runId}:{correlationId}`.
//! A call that pages with a cursor of the vector's pages with the World's
//! cursor from the same answer.
//!
//! A vector stops at its first call that differs, which fails it, or that
//! [`Divergences`] lists, which fails it only when the World answers that
//! call as the vector does.
//!
//! [`world_streams`] checks a World's streams, which the vectors leave out:
//!
//! ```ignore
//! world_streams(&MyWorld::open().await).await.unwrap();
//! ```
//!
//! [`world_transactions`] checks the [`Transactions`](crate::worlds::Transactions)
//! of a World whose writes the SDK decides, in the same way.

mod streams;
mod transactions;
mod vectors;

pub use streams::world_streams;
pub use transactions::world_transactions;
pub use vectors::{Divergences, Failures, VECTORS_ENV, Vectors, world_vectors};

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use serde::Serialize;
use workflow_sdk_rs_core::protocol::event::EventKind;

use crate::client::{Client, Run, world_failure};
use crate::handlers::{WEBHOOK_PATH, WebhookHandler};
use crate::registry::{Registry, Workflow};
use crate::runtime::{Executor, Runtime};
use crate::worlds::local::LocalWorld;
use crate::worlds::{
    BoxFuture, Event, EventsListInput, Hook, HooksListInput, PaginationOptions, QueueHandlerResult,
    QueueMeta, QueuePayload, ResolveData, SortOrder, World,
};
use crate::{Error, Start, StartOptions};

/// How long the wait helpers wait unless their options say otherwise, as
/// `@workflow/vitest`'s 30 seconds.
pub const DEFAULT_WAIT_TIMEOUT: Duration = Duration::from_secs(30);

/// How often the wait helpers read the run unless their options say
/// otherwise, as `@workflow/vitest`'s 100 ms.
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// A Local World in a temporary directory, removed once every clone of the
/// World is dropped. The World executes every delivery in the test's process, as
/// `@workflow/vitest`'s `setupWorkflowTests` sets world-local up.
pub struct TestWorld {
    world: LocalWorld,
    client: Client,
    /// Whether the World's deliveries check replays.
    check: Arc<AtomicBool>,
}

impl TestWorld {
    /// A World that executes every workflow and step linked into the test
    /// binary.
    pub fn new() -> Self {
        Self::with_executor(Registry::registered())
    }

    /// A World that executes its deliveries with `executor`, such as a
    /// [`Registry`] of some of the binary's workflows and steps.
    pub fn with_executor(executor: impl Executor) -> Self {
        let check = Arc::new(AtomicBool::new(true));
        let executor = CheckReplays {
            executor,
            check: check.clone(),
        };
        let mut world = Self::from_world(LocalWorld::open_temp(executor));
        world.check = check;
        world
    }

    /// The test helpers of a Local World opened otherwise, such as with a
    /// [`Config`](crate::worlds::local::Config) of its own. The World's
    /// executor runs as it is, without the [replay check](self#replay-check).
    pub fn from_world(world: LocalWorld) -> Self {
        let client = Client::new(world.clone());
        TestWorld {
            world,
            client,
            check: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Turns the [replay check](self#replay-check) on or off for the
    /// deliveries that start from now on; it is on by default.
    ///
    /// ```ignore
    /// let world = TestWorld::new().replay_check(false);
    /// ```
    pub fn replay_check(self, on: bool) -> Self {
        self.check.store(on, Ordering::SeqCst);
        self
    }

    /// The World.
    pub fn world(&self) -> &LocalWorld {
        &self.world
    }

    /// Starts a run of `workflow` in the World, as
    /// [`start_on`](crate::start_on) does.
    pub fn start<W: Workflow>(&self, workflow: W, args: W::Args) -> Start<W> {
        crate::start_on(&self.world, workflow, args)
    }

    /// Starts a run of `workflow` in the World with options, as
    /// [`start_with`](crate::start_with) does.
    pub fn start_with<W: Workflow>(
        &self,
        workflow: W,
        args: W::Args,
        options: StartOptions,
    ) -> Start<W> {
        let _ = workflow;
        Start::new(Ok(self.client.clone()), args, options)
    }

    /// Returns a handle to the run `run_id` of the World.
    pub fn get_run<T>(&self, run_id: impl Into<String>) -> Run<T> {
        self.client.get_run(run_id)
    }

    /// Sends a payload to the hook of the World that holds `token`, as
    /// [`resume_hook`](crate::resume_hook()) does.
    pub async fn resume_hook<T: Serialize + ?Sized>(
        &self,
        token: &str,
        payload: &T,
    ) -> Result<(), Error> {
        self.client.resume_hook(token, payload).await
    }

    /// Starts a run of `workflow` and waits for its result.
    pub async fn run<W: Workflow>(&self, workflow: W, args: W::Args) -> Result<W::Output, Error>
    where
        W::Args: 'static,
    {
        self.start(workflow, args).await?.return_value().await
    }

    /// Sends a request to the webhook that holds `token`, as an HTTP client
    /// would at its URL, and returns the webhook's response: 202 Accepted,
    /// its static response, or the response a step writes, and 404 when no
    /// active webhook holds the token. The request's path is replaced with
    /// the webhook's; its method, headers, query and body are kept.
    pub async fn resume_webhook(
        &self,
        token: &str,
        mut request: http::Request<Bytes>,
    ) -> http::Response<Bytes> {
        let query = request
            .uri()
            .query()
            .map(|query| format!("?{query}"))
            .unwrap_or_default();
        let uri = format!("{WEBHOOK_PATH}{}{query}", encode_path_segment(token));
        *request.uri_mut() = uri
            .parse()
            .expect("a webhook path with an encoded token is a valid URI");
        WebhookHandler::new(self.world.clone())
            .handle(request)
            .await
    }

    /// Stops the World's deliveries, waiting for those running, as
    /// `@workflow/vitest`'s `teardownWorkflowTests` closes its World.
    pub async fn close(&self) -> Result<(), Error> {
        self.world.close().await.map_err(world_failure)
    }
}

/// An executor whose deliveries run each completed workflow once more, as
/// the [replay check](self#replay-check) does, while `check` is set.
struct CheckReplays<E> {
    executor: E,
    check: Arc<AtomicBool>,
}

impl<E: Executor> Executor for CheckReplays<E> {
    fn execute<'a>(
        &'a self,
        runtime: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, Error>> {
        let delivery = self.executor.execute(runtime, message, meta);
        if self.check.load(Ordering::SeqCst) {
            Box::pin(crate::replay_check::checked(delivery))
        } else {
            delivery
        }
    }

    fn check(&self) -> Result<(), Error> {
        self.executor.check()
    }
}

impl Default for TestWorld {
    fn default() -> Self {
        Self::new()
    }
}

/// How long [`wait_for_sleep_with`] waits, and how often it reads the run:
/// [`WaitOptions::new`] waits as [`wait_for_sleep`] does, and each method
/// sets one option.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WaitOptions {
    timeout: Duration,
    poll_interval: Duration,
}

impl WaitOptions {
    /// Returns the options of a wait of [`DEFAULT_WAIT_TIMEOUT`] that reads
    /// the run every [`DEFAULT_POLL_INTERVAL`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the longest to wait.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets how often to read the run.
    pub fn poll_interval(mut self, poll_interval: Duration) -> Self {
        self.poll_interval = poll_interval;
        self
    }
}

impl Default for WaitOptions {
    fn default() -> Self {
        WaitOptions {
            timeout: DEFAULT_WAIT_TIMEOUT,
            poll_interval: DEFAULT_POLL_INTERVAL,
        }
    }
}

/// Which hook [`wait_for_hook_with`] waits for, how long, and how often it
/// reads the run: [`WaitForHookOptions::new`] waits as [`wait_for_hook`]
/// does, and each method sets one option.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WaitForHookOptions {
    token: Option<String>,
    not_hook_id: Option<String>,
    wait: WaitOptions,
}

impl WaitForHookOptions {
    /// Returns the options of a wait for any hook, as long and as often as
    /// [`WaitOptions::new`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Waits only for a hook with `token`.
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Skips the hook with this ID, one seen before, when a workflow
    /// creates several hooks with the same token.
    pub fn not_hook_id(mut self, hook_id: impl Into<String>) -> Self {
        self.not_hook_id = Some(hook_id.into());
        self
    }

    /// Sets how long to wait and how often to read.
    pub fn wait(mut self, wait: WaitOptions) -> Self {
        self.wait = wait;
        self
    }
}

/// Waits until the run has a pending sleep, and returns its correlation ID,
/// as `@workflow/vitest`'s `waitForSleep` does: the first `wait_created`
/// without a `wait_completed`, skipping a sleep a [`Run::wake_up`] in this
/// process is already completing. Pass the ID to [`Run::wake_up_with`] to
/// wake that sleep:
///
/// ```ignore
/// let sleep = workflow::worlds::testing::wait_for_sleep(&run).await?;
/// run.wake_up_with(StopSleepOptions::new().correlation_ids([sleep])).await?;
/// ```
///
/// It fails when no sleep is pending after [`DEFAULT_WAIT_TIMEOUT`].
pub async fn wait_for_sleep<T>(run: &Run<T>) -> Result<String, Error> {
    wait_for_sleep_with(run, WaitOptions::new()).await
}

/// Waits for a pending sleep as [`wait_for_sleep`] does, as long and as
/// often as `options` say.
pub async fn wait_for_sleep_with<T>(run: &Run<T>, options: WaitOptions) -> Result<String, Error> {
    let deadline = tokio::time::Instant::now() + options.timeout;
    loop {
        let events = list_events(&*run.world, run, ResolveData::None).await?;
        let completed: HashSet<&str> = events
            .iter()
            .filter(|event| matches!(event.kind, EventKind::WaitCompleted(_)))
            .map(|event| event.correlation_id.as_str())
            .collect();
        let woken = crate::runs::pending_wake_ups(&run.id);
        let pending = events.iter().find(|event| {
            matches!(event.kind, EventKind::WaitCreated(_))
                && !completed.contains(event.correlation_id.as_str())
                && !woken.contains(&event.correlation_id)
        });
        if let Some(event) = pending {
            return Ok(event.correlation_id.clone());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::new(format!(
                "wait_for_sleep timed out after {}ms: no pending sleep found for run {}",
                options.timeout.as_millis(),
                run.id.as_str()
            )));
        }
        tokio::time::sleep(options.poll_interval).await;
    }
}

/// Waits until the run has a hook that has not received a payload, and
/// returns it, as `@workflow/vitest`'s `waitForHook` does. Resume it with
/// [`TestWorld::resume_hook`], or a webhook with [`TestWorld::resume_webhook`]:
///
/// ```ignore
/// let hook = workflow::worlds::testing::wait_for_hook(&run).await?;
/// world.resume_hook(&hook.token, &Approval { approved: true }).await?;
/// ```
///
/// The framework's own hooks, such as the one a parent waits on its child
/// with, are skipped. It fails when no hook is pending after
/// [`DEFAULT_WAIT_TIMEOUT`].
pub async fn wait_for_hook<T>(run: &Run<T>) -> Result<Hook, Error> {
    wait_for_hook_with(run, WaitForHookOptions::new()).await
}

/// Waits for a pending hook as [`wait_for_hook`] does, the one `options`
/// names, as long and as often as they say.
pub async fn wait_for_hook_with<T>(
    run: &Run<T>,
    options: WaitForHookOptions,
) -> Result<Hook, Error> {
    let deadline = tokio::time::Instant::now() + options.wait.timeout;
    loop {
        let hooks = list_hooks(&*run.world, run).await?;
        let events = list_events(&*run.world, run, ResolveData::None).await?;
        let received: HashSet<&str> = events
            .iter()
            .filter(|event| matches!(event.kind, EventKind::HookReceived(_)))
            .map(|event| event.correlation_id.as_str())
            .collect();
        let pending = hooks.into_iter().find(|hook| {
            !hook.is_system
                && !received.contains(hook.hook_id.as_str())
                && options
                    .token
                    .as_ref()
                    .is_none_or(|token| hook.token == *token)
                && options
                    .not_hook_id
                    .as_ref()
                    .is_none_or(|id| hook.hook_id.as_str() != id)
        });
        if let Some(hook) = pending {
            return Ok(hook);
        }
        if tokio::time::Instant::now() >= deadline {
            let mut message = format!(
                "wait_for_hook timed out after {}ms: no pending hook found for run {}",
                options.wait.timeout.as_millis(),
                run.id.as_str()
            );
            if let Some(token) = &options.token {
                message.push_str(&format!(" with token {token:?}"));
            }
            if let Some(id) = &options.not_hook_id {
                message.push_str(&format!(" other than {id:?}"));
            }
            return Err(Error::new(message));
        }
        tokio::time::sleep(options.wait.poll_interval).await;
    }
}

/// The run's event log, oldest first, with the events' data.
pub async fn events<T>(run: &Run<T>) -> Result<Vec<Event>, Error> {
    list_events(&*run.world, run, ResolveData::All).await
}

/// Reads every page of a run's events.
async fn list_events<T>(
    world: &dyn World,
    run: &Run<T>,
    resolve_data: ResolveData,
) -> Result<Vec<Event>, Error> {
    let mut events = Vec::new();
    let mut cursor = None;
    loop {
        let page = world
            .events()
            .list(EventsListInput {
                run_id: run.id.clone(),
                pagination: PaginationOptions {
                    cursor: cursor.take(),
                    limit: Some(1000),
                    sort_order: Some(SortOrder::Asc),
                },
                resolve_data,
            })
            .await
            .map_err(world_failure)?;
        events.extend(page.data);
        match page.cursor {
            Some(next) if page.has_more => cursor = Some(next),
            _ => return Ok(events),
        }
    }
}

/// Reads every page of a run's hooks.
async fn list_hooks<T>(world: &dyn World, run: &Run<T>) -> Result<Vec<Hook>, Error> {
    let mut hooks = Vec::new();
    let mut cursor = None;
    loop {
        let page = world
            .hooks()
            .list(HooksListInput {
                run_id: Some(run.id.clone()),
                pagination: PaginationOptions {
                    cursor: cursor.take(),
                    ..PaginationOptions::default()
                },
                resolve_data: ResolveData::None,
            })
            .await
            .map_err(world_failure)?;
        hooks.extend(page.data);
        match page.cursor {
            Some(next) if page.has_more => cursor = Some(next),
            _ => return Ok(hooks),
        }
    }
}

/// Percent-encodes a token as one path segment.
fn encode_path_segment(token: &str) -> String {
    let mut out = String::with_capacity(token.len());
    for byte in token.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}
