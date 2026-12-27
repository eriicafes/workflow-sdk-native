//! The Workflow SDK for Rust: durable workflows and steps on the Workflow
//! SDK's native core.
//!
//! A workflow is an async function that orchestrates steps; a step is an
//! async function that does the work. Each step's result is recorded, so a
//! workflow survives restarts and deploys, retries steps that fail, and
//! sleeps for days at no cost. Runs are stored as the Workflow SDK stores
//! them, so its web UI and Vercel's dashboard show Rust runs too.
//!
//! ```ignore
//! use workflow::{step, workflow};
//!
//! #[step(max_retries = 5)]
//! async fn charge_card(order_id: String, amount: u64) -> anyhow::Result<String> {
//!     Ok(payments::charge(&order_id, amount).await?)
//! }
//!
//! #[workflow]
//! async fn place_order(order_id: String, amount: u64) -> anyhow::Result<String> {
//!     let charge = charge_card(order_id, amount).await?;
//!     workflow::sleep(std::time::Duration::from_secs(60 * 60 * 24)).await;
//!     Ok(charge)
//! }
//!
//! # async fn main() -> Result<(), workflow::Error> {
//! let world = workflow::worlds::local::LocalWorld::open_temp(workflow::Registry::registered());
//! // The World `start`, `resume_hook` and `get_run` use, set once in main.
//! workflow::set_world(world);
//! let run = place_order.start("order_1".into(), 100).await?;
//! let charge = run.return_value().await?;
//! # Ok(()) }
//! ```
//!
//! # Workflows
//!
//! `#[workflow]` turns an async function into a value that implements
//! [`Workflow`]. Start it with its `start` method, which takes the
//! function's arguments, or with [`start`] or [`Client::start`], which take
//! them as one value: the argument itself for one, `()` for none and a
//! tuple for more. Its name is `workflow//<module path>//<function>`, such
//! as `workflow//app/orders//place` for `app::orders::place`.
//!
//! Outside workflow and step code, [`start`], [`resume_hook`] and
//! [`get_run`] use the World [`set_world`] set, which an app sets once in
//! `main`, and fail when none is set. Code that holds a [`Client`], such as
//! a test with its own World from `worlds::testing`, starts runs with
//! [`Client::start`] or the workflow's `start_on(&client, ..)`, so each
//! call names its World. [`start_with`] and [`Client::start_with`] take a
//! [`StartOptions`].
//!
//! Workflow code replays from its start on every delivery, so it must
//! reach the same steps, sleeps and hooks in the same order every time:
//! see [What workflow code may do](#what-workflow-code-may-do).
//!
//! # What workflow code may do
//!
//! Workflow code orchestrates: it calls steps, starts and awaits runs,
//! sleeps with [`sleep`] and [`sleep_until`], waits on hooks and webhooks,
//! aborts with [`AbortController`], takes [`lock`]s and [`rate_limit`]s,
//! reads the time with [`now`] and draws randomness with [`random`],
//! [`random_bytes`] and [`uuid`], which replay the same values, and runs
//! futures concurrently with [`join!`], [`try_join!`] and [`select!`], for
//! futures of different types, and the combinators in [`future`], such as
//! [`future::join_all`] and [`future::race`] for a list: all poll in a
//! fixed order. Everything else, I/O above all, belongs in a step. What
//! breaks the rule is caught at compile time, at run time, or only by
//! convention.
//!
//! ## At compile time
//!
//! `#[workflow]` reads the function's body as written and refuses, each
//! with what to use instead:
//!
//! - spawning tasks, threads or processes: `tokio::spawn`,
//!   `spawn_blocking`, `spawn_local`, `std::thread::spawn` and `scope`, a
//!   bare `spawn(..)` and any `.spawn(..)`;
//! - the system clock: `SystemTime::now`, `Instant::now`, chrono's
//!   `Utc::now` and `Local::now`, time's `OffsetDateTime::now_utc`;
//! - randomness: `rand`, `fastrand` and `getrandom`, `thread_rng`,
//!   `Uuid::new_v4` and `now_v7`;
//! - timers and blocking waits: `tokio::time`'s `sleep`, `sleep_until`,
//!   `interval` and `timeout`, `std::thread::sleep`;
//! - I/O: `std::fs`, `tokio::fs`, `std::process`, `File::open`, sockets,
//!   and the HTTP clients `reqwest`, `ureq` and `hyper`;
//! - resuming hooks: [`resume_hook`], [`Client::resume_hook`],
//!   [`TypedHook::resume`] and `resume_on`, `resume_webhook`;
//! - Tokio's and futures' `select!`, which pick a ready future at random,
//!   unless Tokio's starts with `biased;`, and Tokio's `join!` and
//!   `try_join!`, which poll in a rotating order.
//!
//! A bare `join!`, `select!` or `try_join!` in a workflow body is the
//! SDK's, whatever the module imports.
//!
//! ```compile_fail
//! #[workflow::workflow]
//! async fn racy() -> u32 {
//!     tokio::spawn(async { 1 }).await.unwrap()
//! }
//! ```
//!
//! ```compile_fail
//! #[workflow::workflow]
//! async fn stamped() -> u64 {
//!     std::time::SystemTime::now().elapsed().unwrap().as_secs()
//! }
//! ```
//!
//! ```compile_fail
//! #[workflow::workflow]
//! async fn racy() -> u32 {
//!     tokio::select! {
//!         one = async { 1 } => one,
//!         two = async { 2 } => two,
//!     }
//! }
//! ```
//!
//! `workflow::select!` picks the first ready future in argument order:
//!
//! ```
//! #[workflow::workflow]
//! async fn ordered() -> u32 {
//!     workflow::select! {
//!         one = async { 1 } => one,
//!         two = async { 2 } => two,
//!     }
//! }
//! ```
//!
//! The macro has no name resolution: it checks paths as written, so it
//! catches a refused path the body imports under another name, but not a
//! name imported or re-exported outside the body, or a call in a helper the
//! body calls. Clippy resolves names: the crate ships `clippy/clippy.toml`,
//! whose `disallowed-methods`, `disallowed-types` and `disallowed-macros`
//! list the same calls and the Tokio and futures macros that poll in a
//! random or rotating order, and `#[workflow]` denies the three lints on
//! each workflow body. Copy the file into the crate or workspace that
//! defines the workflows, or point the `CLIPPY_CONF_DIR` environment
//! variable at a directory that holds it, and allow the lints everywhere
//! else, so steps may use them:
//!
//! ```toml
//! [lints.clippy]
//! disallowed_methods = "allow"
//! disallowed_types = "allow"
//! disallowed_macros = "allow"
//! ```
//!
//! `cargo clippy` then refuses `go(..)` in a workflow body after
//! `use tokio::spawn as go;` at the top of a module, but not in a step. It
//! still doesn't follow calls into helpers, and it misses a Tokio macro
//! imported under another name outside the body, such as
//! `use tokio::select as pick;`: it checks a macro whose expansion holds
//! attributes at the crate's lint level, where the lint is allowed.
//!
//! ## At run time
//!
//! - Workflow code runs on a thread of its own, outside Tokio's runtime: a
//!   Tokio timer, socket, file or task it reaches, in a helper too, panics
//!   at once and fails the run with an error that names Tokio.
//! - A future that something outside the replay wakes, such as a channel
//!   another thread sends on, fails the run with an error that says the
//!   workflow awaited a future that is not a workflow operation. So does
//!   workflow code that waits while no workflow operation is outstanding,
//!   since nothing would resume it once the delivery ends.
//! - The SDK's calls that belong in steps, such as [`resume_hook`] and the
//!   stream readers and writers, fail in workflow code with an error that
//!   says to call them in a step.
//! - Each replay sends its commands to the core, which compares them with
//!   the run's log: a step, sleep or hook that differs from the log's stops
//!   the replay as a divergence.
//! - In tests, `worlds::testing`'s `TestWorld` replays each run that
//!   completes once more from its log and fails the run when the replay
//!   differs, which catches what a single delivery never replays.
//!
//! ## By convention only
//!
//! Nothing checks the rest; workflow code keeps to it:
//!
//! - Iterate a `HashMap` or `HashSet` only where the order doesn't matter:
//!   their order differs between processes. Use a `BTreeMap`, or sort.
//! - Read no globals, statics, thread-locals or environment variables that
//!   may change between deliveries, and keep no state between runs.
//! - Keep I/O, clocks and randomness out of the helpers workflow code
//!   calls, which neither check sees into.
//! - Keep the order of a deployed workflow's steps, sleeps and hooks:
//!   start a new workflow, or a new run on the latest deployment, to
//!   change it.
//!
//! # Steps
//!
//! `#[step]` keeps a function as it is: called outside a workflow, it runs
//! its body. Called in workflow code, it schedules the step at once, which
//! fixes its place in the run, and returns a future of its recorded
//! result. The World's executor runs it, on tokio, with its retries: 3 by default, or
//! `#[step(max_retries = N)]`. [`get_step_metadata`] describes the attempt.
//!
//! A step that returns `Result<T, E>` hands its recorded failure back to the
//! workflow as an `E`, so `E` must implement `From<workflow::Error>`:
//! `anyhow::Error`, `Box<dyn Error + Send + Sync>`, `String`,
//! `std::io::Error` and [`Error`] do, and an enum does with a variant that
//! holds a [`Error`] and `#[derive(StepError)]` or thiserror's `#[from]`.
//! A step that returns a plain value fails the run when it fails for good.
//! Return a [`FatalError`] to fail without retrying, and a
//! [`RetryableError`] to retry after a delay; either is found anywhere in
//! the error's source chain. Each takes any error with `new` and a message
//! with `msg`, as [`Error::new`] takes one.
//! A panic fails the attempt.
//!
//! # Errors
//!
//! [`Error`] is the error workflows, steps and the SDK's calls return, as
//! the Workflow SDK records it. An error of one of the SDK's error types,
//! such as a [`LockLostError`] or [`HookConflictError`], carries its
//! fields: test for one with the type's `is`, as the Workflow SDK's
//! `LockLostError.is(error)`, read it with [`Error::downcast_ref`], or
//! match [`Error::kind`]. Any other error is known by its
//! [`name`](Error::name).
//!
//! Arguments and results are serialized with serde to [`devalue`], the
//! format the Workflow SDK stores values in, so they must be owned types
//! that implement `Serialize` and `DeserializeOwned`. Wrap the state a
//! workflow passes from step to step in [`Frozen`], as a JavaScript workflow
//! freezes it, to store each step's change rather than the whole value.
//!
//! # Streams
//!
//! The [`stream`] module holds the streams' functions and types. Steps
//! write their run's streams with [`stream::writer`] and read them with
//! [`stream::reader`], each a [`StreamWriter`] and [`StreamReader`]; code
//! outside the run reads them with
//! [`Run::get_readable`] and writes them, sealed to the run, with
//! [`Run::writer`]. Streams pass between workflow code and steps as
//! [`ReadableStream`] and [`WritableStream`] values: [`get_writable`] in
//! workflow code names the run's stream for a step to write, and
//! [`stream::readable_stream`] makes a new stream a step returns for others
//! to read. A client passes a stream in a run's arguments with
//! [`ReadableStream::from_stream`] or [`ReadableStream::from_byte_stream`],
//! which the start pipes into the run. A [`ReadableStream`] is bound to the
//! run whose stream it names, and [`Run::readable`] returns one of a run's
//! stream: passed within its run it keeps its name, and passed to another
//! run, in a start's arguments, a step's return value or a hook's payload,
//! it names a copy of the stream in that run.
//!
//! # Rate limits and locks
//!
//! [`rate_limit`] waits for a slot under a rate shared by every run, and
//! [`lock`] holds one of a key's slots until the slot is released or
//! dropped; [`with_lock`] holds one while a closure runs. The World decides both, so they need a World that keeps them, such
//! as the Local World; it creates runs of the spec version they need.
//!
//! # Names
//!
//! Names follow the Workflow SDK's, so its docs carry over: [`get_run`],
//! [`get_writable`], [`get_step_metadata`], [`get_workflow_metadata`] and
//! [`get_hook_by_token`] keep their `get` prefix, and options keep the
//! SDK's option names. Rust's own conventions shape the rest: options are
//! builders, futures are polled in argument order, and errors are typed.
//!
//! # Worlds and executors
//!
//! A World stores runs and queues their deliveries, and an [`Executor`]
//! runs each delivery: [`Registry`] runs the workflows and steps linked
//! into the binary, or those it lists. A World that delivers in-process
//! takes its executor when it is created, and one whose queue pushes to an
//! HTTP route returns the route's handler from its executor.
//! A crate of workflows that the binary never names is dropped by the
//! linker; `use my_workflows as _;` keeps it.
//!
//! The `local` feature adds [`worlds::local::LocalWorld`], which stores runs in the
//! database the Workflow SDK's Local World keeps; tests run on one in a
//! temporary directory ([`worlds::local::LocalWorld::open_temp`]). The `vercel` feature adds
//! [`worlds::vercel::VercelWorld`], which runs workflows on Vercel. The `server`
//! feature adds [`server`], which serves any World over World Remote, and
//! the `remote` feature [`worlds::remote::RemoteWorld`], a World such a server
//! serves. The `testing` feature adds `workflow::worlds::testing`, which
//! tests workflows end to end on a temporary Local World, makes the SDK's
//! time follow a paused Tokio clock and holds the World conformance suite.
//!
//! # Client builds
//!
//! A binary that only starts workflows can leave their bodies out: with the
//! `client` feature, `#[workflow]` keeps only each workflow's name and
//! signature. Features are shared by every crate of a build, so a binary
//! that also runs workflows leaves it off.

pub mod devalue;
pub mod future;
pub mod step;
pub mod stream;
pub mod worlds;

mod api;
mod argument_streams;
mod builtin_steps;
mod cancel;
mod children;
mod client;
mod clock;
mod define_hook;
mod error;
mod executor;
mod health;
mod lifecycle;
mod limits;
mod locks;
#[cfg(feature = "local")]
mod queue;
mod reader;
mod registry;
mod rejection;
mod replay_check;
mod resume;
mod run_log;
mod runs;
mod runs_api;
mod runtime;
mod start;
#[cfg(any(feature = "vercel", feature = "remote"))]
mod stream_socket;
mod telemetry;
pub mod webhook;
#[cfg(feature = "handlers")]
mod wire;
mod writer;

#[cfg(feature = "handlers")]
pub mod handlers;
#[cfg(feature = "server")]
pub mod server;

#[doc(hidden)]
#[path = "private.rs"]
pub mod __private;

pub use api::{
    Hook, HookOptions, SetAttributesOptions, Sleep, WorkflowFeatures, WorkflowMetadata,
    create_hook, create_hook_with, get_workflow_metadata, now, random, random_bytes,
    set_attributes, set_attributes_with, sleep, sleep_until, uuid,
};
pub use cancel::{AbortController, AbortOnDrop, AbortSignal, Aborted};
#[cfg(feature = "handlers")]
pub use client::resume_webhook;
pub use client::{Client, Run, WorkflowRunStatus, get_run, resume_hook, set_world};
pub use define_hook::{TypedHook, define_hook};
pub use devalue::Frozen;
pub use error::{
    AbortError, AttributeValidationError, Error, ErrorKind, FatalError, HookConflictError,
    HookForceClaimedError, HookNotFoundError, LockConcurrencyTooHighError, LockFailedError,
    LockLostError, LockWaitlistFullError, NotInStepContextError, NotInWorkflowContextError,
    NotInWorkflowOrStepContextError, RateLimitMaxWaitError, RetryableError, RunExpiredError,
    SdkError, StepNotRegisteredError, TimeoutError, UnavailableInWorkflowContextError,
    WorkflowNotRegisteredError, WorkflowRunCancelledError, WorkflowRunFailedError,
    WorkflowRunNotFoundError,
};
pub use health::{HealthCheckFormat, HealthCheckOptions, HealthCheckResult, health_check};
pub use lifecycle::{
    LifecycleRegistration, RunCompletedHookParams, RunFailedHookParams, WorkflowLifecycleHooks,
    register_lifecycle_hooks,
};
pub use locks::{
    LockOptions, LockRelease, LockSlot, RateLimitOptions, lock, rate_limit, with_lock,
};
pub use registry::{Registry, StepEntry, Workflow};
pub use runs_api::{
    CancelRunOptions, StopSleepOptions, StopSleepResult, cancel_runs, delete_runs,
    get_hook_by_token,
};
pub use runtime::{BoundExecutor, Executor, Runtime};
pub use start::{
    DeploymentId, RunRetention, Start, StartHookOptions, StartOptions, start, start_with,
};
pub use step::{StepMetadata, get_step_metadata};
pub use stream::{
    ReadChunk, ReadOptions, ReadableStream, StreamReader, StreamWriter, WritableStream,
    get_writable,
};
pub use webhook::{
    RespondWith, Webhook, WebhookOptions, WebhookRequest, create_webhook, create_webhook_with,
};
pub use workflow_sdk_rs_core::protocol::worker::Limits;
pub use workflow_sdk_rs_macros::{StepError, join, select, step, step_entry, try_join, workflow};
