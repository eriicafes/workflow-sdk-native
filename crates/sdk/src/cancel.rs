//! Cancellation: abort controllers and their signals, as the Workflow SDK's
//! `AbortController` and `AbortSignal` work in workflow and step code.
//!
//! In workflow code an [`AbortController`] is durable: the core creates it
//! (`CreateAbortController`), a system hook whose token is `abrt_` and a
//! ULID drawn from the run's seed, and records its abort (`Abort`) as a
//! payload `{ aborted: true, reason }` to that hook and a frame of the
//! stream `strm_<ULID>_system_abort`, which steps that were handed its
//! signal follow while they run. Every replay aborts the signal at the same
//! point: where workflow code aborts it, or where the replay reaches the
//! hook's payload (`Job::Aborted`) when a step or a caller aborted it.
//! Workflow code waits on a signal with [`AbortSignal::aborted`], or runs a
//! future until the signal aborts with [`AbortSignal::run`].
//!
//! The controller and its signal keep the Workflow SDK's shape, with the
//! helpers Rust's cancellation tokens have on top:
//! [`AbortController::abort_on_drop`] returns a guard that aborts the
//! controller when it is dropped, such as when a race settles or a panic
//! unwinds, and [`AbortController::child`] a controller that aborts with
//! its parent.
//!
//! A step's signal argument follows the abort as the step runs, and step
//! code aborts a controller argument, which records the abort, with the
//! payload and stream the core gives it, for the workflow before the
//! step's result. A step that returns an `AbortError` fails for good, with
//! `FatalError("Aborted: <message>")`.
//!
//! The run's own cancellation (`Run::cancel`) never reaches workflow code:
//! the World refuses the cancelled run's writes, and the delivery drops the
//! workflow, running the destructors of what it held.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use workflow_sdk_rs_core::envelope::{self, Encryption, RunKeys};
use workflow_sdk_rs_core::protocol::SPEC_VERSION;
use workflow_sdk_rs_core::protocol::event::{CreateEventRequest, EventKind, HookReceivedData};
use workflow_sdk_rs_core::protocol::ids::{HookId, RunId, WaitId};
use workflow_sdk_rs_core::protocol::payload::{EncodedValue, Payload};
use workflow_sdk_rs_core::protocol::time::Millis;
use workflow_sdk_rs_core::protocol::worker::{Command, CommandReply, RunInfo, StepCommand};
use workflow_sdk_rs_core::protocol::world::{
    EventsCreateInput, EventsCreateOptions, StreamsWriteMultiInput,
};

use crate::Error;
use crate::client::{Client, world_failure, wrap_with};
use crate::devalue::node::{self, Node};
use crate::devalue::{RAW_TOKEN, Raw};
use crate::executor::{Replay, encoded, text, with_replay};
use crate::worlds::{
    HooksGetByTokenInput, StreamsCloseInput, StreamsGetChunksInput, StreamsGetInfoInput, World,
};

/// Aborts work that takes its [`AbortSignal`], as the Workflow SDK's
/// `AbortController` does.
///
/// In workflow code it is durable: creating one creates a system hook, and
/// [`abort`](Self::abort) records the abort, so a step that holds its
/// signal stops while it runs and every replay sees the abort at the same
/// point. Elsewhere it aborts its signal in the process.
///
/// ```ignore
/// #[workflow]
/// async fn search(query: String) -> Result<String, workflow::Error> {
///     let controller = workflow::AbortController::new();
///     let signal = controller.signal();
///     // The first answer wins; the other search stops.
///     let answer = workflow::future::race([
///         search_engine_a(query.clone(), signal.clone()),
///         search_engine_b(query, signal.clone()),
///     ])
///     .await;
///     controller.abort();
///     answer
/// }
/// ```
///
/// [`abort_on_drop`](Self::abort_on_drop) aborts it however the code that
/// holds the guard ends, early returns and `?` included:
///
/// ```ignore
/// let answer = {
///     let controller = workflow::AbortController::new();
///     let _abort = controller.abort_on_drop();
///     workflow::future::race([
///         search_engine_a(query.clone(), controller.signal()),
///         search_engine_b(query, controller.signal()),
///     ])
///     .await?
/// };
/// ```
#[derive(Clone)]
pub struct AbortController {
    signal: AbortSignal,
}

impl AbortController {
    /// Returns a controller: in workflow code a durable one, as the
    /// Workflow SDK's `new AbortController()` makes it there.
    pub fn new() -> Self {
        let inner = with_replay(durable).flatten().unwrap_or_else(Inner::local);
        AbortController {
            signal: AbortSignal { inner },
        }
    }

    /// The controller's signal.
    pub fn signal(&self) -> AbortSignal {
        self.signal.clone()
    }

    /// Aborts the signal without a reason: it reads as an `AbortError`.
    /// Aborting it again does nothing.
    pub fn abort(&self) {
        abort(&self.signal.inner, None, true);
    }

    /// Aborts the signal with a reason. Aborting it again does nothing.
    pub fn abort_with(&self, reason: Error) {
        abort(&self.signal.inner, Some(reason), true);
    }

    /// Returns a guard that aborts the controller when it is dropped, as
    /// tokio-util's `AbortOnDropHandle` aborts its task: at the end of its
    /// scope, on an early return or `?`, and when a panic unwinds through
    /// it. [`AbortOnDrop::disarm`] drops it without aborting, such as once
    /// the work it guards succeeded.
    ///
    /// Bind the guard to a name, such as `_abort` or `guard`:
    /// `let _ = controller.abort_on_drop();` drops it, and aborts the
    /// controller, at once.
    ///
    /// In workflow code the guard does nothing while the replay is being
    /// torn down, at the end of a delivery or when the run is cancelled, so
    /// dropping the workflow records no abort.
    pub fn abort_on_drop(&self) -> AbortOnDrop {
        AbortOnDrop {
            controller: Some(self.clone()),
        }
    }

    /// Returns a controller whose signal aborts when this one aborts, with
    /// its reason, as tokio-util's `CancellationToken::child_token` does;
    /// aborting the child leaves this one as it is. A child of a controller
    /// that already aborted is aborted.
    ///
    /// In workflow code the child is durable as any controller is, and its
    /// abort is recorded when its parent's is, so a step that holds the
    /// child's signal stops too.
    pub fn child(&self) -> AbortController {
        let child = AbortController::new();
        let mut state = self.signal.inner.lock();
        if state.aborted {
            let reason = state.reason.clone();
            drop(state);
            abort(&child.signal.inner, reason, true);
        } else {
            state.linked.push(child.signal.inner.clone());
        }
        child
    }
}

/// Aborts its [`AbortController`] when it is dropped: see
/// [`AbortController::abort_on_drop`].
#[must_use = "the guard aborts its controller when it is dropped: bind it to a name such as `_abort`"]
pub struct AbortOnDrop {
    controller: Option<AbortController>,
}

impl AbortOnDrop {
    /// Drops the guard without aborting, and returns its controller.
    pub fn disarm(mut self) -> AbortController {
        self.controller
            .take()
            .expect("a guard holds its controller until it is dropped")
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        let Some(controller) = self.controller.take() else {
            return;
        };
        // A replay being torn down has stopped where it was.
        if with_replay(|replay| replay.closing.get()).unwrap_or(false) {
            return;
        }
        controller.abort();
    }
}

impl std::fmt::Debug for AbortOnDrop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AbortOnDrop")
            .field("controller", &self.controller)
            .finish()
    }
}

impl Default for AbortController {
    fn default() -> Self {
        AbortController::new()
    }
}

impl std::fmt::Debug for AbortController {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AbortController")
            .field("signal", &self.signal)
            .finish()
    }
}

/// Reports an abort to the work that holds it, as the Workflow SDK's
/// `AbortSignal` does. Clones share their state.
///
/// Passed to a step, it serializes as the SDK's `AbortSignal`, and the
/// step's copy follows the abort while the step runs.
#[derive(Clone)]
pub struct AbortSignal {
    inner: Arc<Inner>,
}

impl AbortSignal {
    /// Returns a signal already aborted with `reason`, as the Workflow
    /// SDK's `AbortSignal.abort(reason)` does.
    pub fn abort(reason: Error) -> AbortSignal {
        let inner = Inner::local();
        abort(&inner, Some(reason), false);
        AbortSignal { inner }
    }

    /// Returns a signal that aborts once any of `signals` aborts, with its
    /// reason, as the Workflow SDK's `AbortSignal.any(signals)` does. A
    /// step that takes it follows each of them whose abort is recorded: the
    /// signals of controllers made in workflow code, and the composites of
    /// them. A signal aborted only in this process, such as one made outside
    /// workflow code, is followed by workflow code but not by steps: an
    /// abort of it before the step is scheduled reaches the step, a later
    /// one does not.
    pub fn any(signals: impl IntoIterator<Item = AbortSignal>) -> AbortSignal {
        let signals: Vec<AbortSignal> = signals.into_iter().collect();
        let mut sources = Vec::new();
        for signal in &signals {
            if signal.inner.token.is_empty() {
                sources.extend(signal.inner.sources.iter().cloned());
            } else {
                sources.push(signal.inner.clone());
            }
        }
        let inner = Arc::new(Inner {
            token: String::new(),
            stream: String::new(),
            sources,
            state: Mutex::default(),
            timer: OnceLock::new(),
        });
        for signal in &signals {
            let mut state = signal.inner.lock();
            if state.aborted {
                let reason = state.reason.clone();
                drop(state);
                abort(&inner, reason, false);
                break;
            }
            state.children.push(Arc::downgrade(&inner));
        }
        AbortSignal { inner }
    }

    /// Returns a signal that aborts with a `TimeoutError` once `duration`
    /// has passed. In workflow code it is durable: a controller's signal
    /// aborted by a durable timer, which every replay fires at the same
    /// point, whereas the Workflow SDK refuses `AbortSignal.timeout()`
    /// there; each call records a wait, which wakes the run once when it
    /// fires, so a timeout made in a loop leaves one per iteration.
    ///
    /// Elsewhere it is a timer of the process: a Tokio timer on the current
    /// runtime, stopped once every clone of the signal is dropped, and
    /// outside a runtime one of the SDK's timer thread, which serves every
    /// such timeout.
    pub fn timeout(duration: Duration) -> AbortSignal {
        if let Some(signal) = with_replay(|replay| {
            let inner = durable(replay)?;
            let until = crate::error::timestamp(crate::api::now() + duration);
            if let Some(CommandReply::WaitScheduled {
                correlation_id: wait_id,
            }) = replay.command(Command::Sleep { until })
            {
                replay
                    .aborts
                    .borrow_mut()
                    .timers
                    .insert(wait_id, inner.clone());
            }
            Some(AbortSignal { inner })
        }) {
            return signal.unwrap_or_else(|| AbortSignal {
                inner: Inner::local(),
            });
        }
        let inner = Inner::local();
        let weak = Arc::downgrade(&inner);
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let task = runtime.spawn(async move {
                    tokio::time::sleep(duration).await;
                    if let Some(inner) = weak.upgrade() {
                        abort(&inner, Some(timeout_error()), false);
                    }
                });
                let _ = inner.timer.set(task.abort_handle());
            }
            Err(_) => timer_thread::add(std::time::Instant::now() + duration, weak),
        }
        AbortSignal { inner }
    }

    /// Reports whether the signal aborted.
    pub fn is_aborted(&self) -> bool {
        self.inner.lock().aborted
    }

    /// The reason the signal aborted with, or an `AbortError` when it
    /// aborted without one; `None` while it has not aborted.
    pub fn reason(&self) -> Option<Error> {
        let state = self.inner.lock();
        state.aborted.then(|| reason_of(&state))
    }

    /// Returns the signal's reason as an error once it aborted, as the
    /// Workflow SDK's `signal.throwIfAborted()` throws it.
    pub fn throw_if_aborted(&self) -> Result<(), Error> {
        match self.reason() {
            Some(reason) => Err(reason),
            None => Ok(()),
        }
    }

    /// Waits for the signal to abort and returns its reason. In workflow
    /// code it resolves at the same point on every replay.
    pub fn aborted(&self) -> Aborted {
        Aborted {
            inner: self.inner.clone(),
            id: WAITER_IDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        }
    }

    /// Runs `future` until the signal aborts: its output, or the signal's
    /// reason once it aborts first. A signal already aborted does not poll
    /// the future. The future is dropped when the signal aborts, and a step
    /// it awaits stops only when the step took the signal too.
    pub async fn run<F: std::future::IntoFuture>(&self, future: F) -> Result<F::Output, Error> {
        self.throw_if_aborted()?;
        let future = std::pin::pin!(future.into_future());
        let aborted = std::pin::pin!(self.aborted());
        match crate::future::select(future, aborted).await {
            crate::future::Either::Left((output, _)) => Ok(output),
            crate::future::Either::Right((reason, _)) => Err(reason),
        }
    }
}

impl std::fmt::Debug for AbortSignal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.inner.lock();
        f.debug_struct("AbortSignal")
            .field("token", &self.inner.token)
            .field("aborted", &state.aborted)
            .field("reason", &state.reason)
            .finish()
    }
}

/// The future of [`AbortSignal::aborted`]: the signal's reason once it
/// aborts. Dropping it removes its waker from the signal.
pub struct Aborted {
    inner: Arc<Inner>,
    /// The waiter's ID, which its waker is registered under.
    id: u64,
}

/// The IDs of [`Aborted`] waiters.
static WAITER_IDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl Future for Aborted {
    type Output = Error;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Error> {
        let mut state = self.inner.lock();
        if state.aborted {
            return Poll::Ready(reason_of(&state));
        }
        match state.wakers.iter_mut().find(|(id, _)| *id == self.id) {
            Some((_, waker)) if waker.will_wake(cx.waker()) => {}
            Some((_, waker)) => *waker = cx.waker().clone(),
            None => state.wakers.push((self.id, cx.waker().clone())),
        }
        Poll::Pending
    }
}

impl Drop for Aborted {
    fn drop(&mut self) {
        self.inner.lock().wakers.retain(|(id, _)| *id != self.id);
    }
}

/// A signal's state, which its clones share.
struct Inner {
    /// The hook token, `abrt_` and a ULID, of a signal whose abort is
    /// recorded; empty for one aborted only in the process.
    token: String,
    /// The stream, `strm_<ULID>_system_abort`, a step follows the abort on;
    /// empty when `token` is.
    stream: String,
    /// The recorded signals a composite follows.
    sources: Vec<Arc<Inner>>,
    state: Mutex<State>,
    /// The Tokio timer of a timeout made outside workflow code, stopped
    /// when the signal is dropped.
    timer: OnceLock<tokio::task::AbortHandle>,
}

#[derive(Default)]
struct State {
    aborted: bool,
    reason: Option<Error>,
    /// The wakers of the [`Aborted`] futures that wait, by their ID.
    wakers: Vec<(u64, Waker)>,
    /// The composites that follow the signal.
    children: Vec<Weak<Inner>>,
    /// The signals of the controller's children, whose aborts are recorded
    /// with its own.
    linked: Vec<Arc<Inner>>,
}

impl Inner {
    fn local() -> Arc<Inner> {
        Arc::new(Inner {
            token: String::new(),
            stream: String::new(),
            sources: Vec::new(),
            state: Mutex::default(),
            timer: OnceLock::new(),
        })
    }

    fn recorded(token: String, stream: String) -> Arc<Inner> {
        Arc::new(Inner {
            token,
            stream,
            sources: Vec::new(),
            state: Mutex::default(),
            timer: OnceLock::new(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The streams a step follows the signal on.
    fn streams(&self) -> Vec<(String, String)> {
        if !self.token.is_empty() {
            return vec![(self.token.clone(), self.stream.clone())];
        }
        self.sources
            .iter()
            .map(|source| (source.token.clone(), source.stream.clone()))
            .collect()
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(timer) = self.timer.get() {
            timer.abort();
        }
    }
}

/// Creates a durable signal in workflow code, as the Workflow SDK's
/// `AbortController` does. `None` when the replay stopped.
fn durable(replay: &Replay) -> Option<Arc<Inner>> {
    if replay.closing.get() {
        return None;
    }
    let Some(CommandReply::AbortControllerCreated {
        hook_id,
        token,
        stream_name,
    }) = replay.command(Command::CreateAbortController)
    else {
        return None;
    };
    let inner = Inner::recorded(token.clone(), stream_name);
    let mut aborts = replay.aborts.borrow_mut();
    aborts.hooks.insert(hook_id, Arc::downgrade(&inner));
    aborts.tokens.insert(token, Arc::downgrade(&inner));
    Some(inner)
}

/// Aborts a signal and what follows it. With `record`, an abort made in
/// workflow code is recorded by the core, and one made in step code is
/// recorded for the workflow before the step's result.
fn abort(inner: &Arc<Inner>, reason: Option<Error>, record: bool) {
    let (wakers, children, linked) = {
        let mut state = inner.lock();
        if state.aborted {
            return;
        }
        state.aborted = true;
        state.reason = reason.clone();
        (
            std::mem::take(&mut state.wakers),
            std::mem::take(&mut state.children),
            std::mem::take(&mut state.linked),
        )
    };
    for (_, waker) in wakers {
        waker.wake();
    }
    for child in children {
        if let Some(child) = child.upgrade() {
            abort(&child, reason.clone(), false);
        }
    }
    // A child controller's abort is recorded as its own.
    for child in linked {
        abort(&child, reason.clone(), true);
    }
    if !record || inner.token.is_empty() {
        return;
    }
    let reason = reason.map(|reason| encoded(reason.to_devalue()));
    if with_replay(|replay| {
        if !replay.closing.get() {
            replay.command(Command::Abort {
                token: inner.token.clone(),
                reason: reason.clone(),
            });
        }
    })
    .is_some()
    {
        return;
    }
    let Some(step) = crate::step::scope() else {
        return;
    };
    let reply = step
        .delivery
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .step_command(StepCommand {
            step_id: step.invocation.step_id.clone(),
            command: Command::Abort {
                token: inner.token.clone(),
                reason,
            },
        });
    let Ok(CommandReply::AbortRecord {
        token,
        payload,
        stream_name,
        wake,
    }) = reply
    else {
        tracing::warn!(token = %inner.token, "abort was not recorded");
        return;
    };
    let world = step.world.clone();
    let run = step.invocation.run.clone();
    let payload = text(&payload);
    let task = tokio::spawn(async move {
        if let Err(error) = record_abort(&world, &run, &token, &stream_name, &payload, wake).await {
            tracing::warn!(run_id = %run.run_id, %token, %error, "abort was not recorded");
        }
    });
    step.pending
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(task);
}

/// Records an abort step code made, as the Workflow SDK's `resumeHook`
/// records it: aborts the signals this process's steps follow, appends the
/// payload to the signal's hook, and writes it to the signal's stream and
/// closes the stream. With `wake`, for a step that runs in a step
/// delivery, the append also queues the run's orchestrator; an inline
/// step runs in the orchestrator, which reads the payload as it writes the
/// step's result. A retry appends the payload again, which replays read as
/// the abort it already is.
async fn record_abort(
    world: &Arc<dyn World>,
    run: &RunInfo,
    token: &str,
    stream: &str,
    payload: &str,
    wake: bool,
) -> Result<(), Error> {
    publish_local(&run.run_id, stream, decode_reason(payload));
    let client = Client::from_arc(world.clone());
    let keys = client.run_keys(&run.run_id, &run.deployment_id).await?;
    let encryption = keys.as_ref().map_or(Encryption::None, Encryption::Run);
    if wake {
        client
            .resume_hook_text(token, payload.to_owned())
            .await
            .map_err(world_failure)?;
    } else {
        append_receipt(world, run, token, wrap_with(payload, encryption)).await?;
    }
    let wrapped = wrap_with(payload, encryption);
    let mut frame = (wrapped.0.len() as u32).to_be_bytes().to_vec();
    frame.extend_from_slice(&wrapped.0);
    let streams = world.streams();
    let written = streams
        .write_multi(StreamsWriteMultiInput {
            run_id: run.run_id.clone(),
            name: stream.to_owned(),
            chunks: vec![Payload::from(frame)],
        })
        .await;
    if let Err(error) = written {
        // A retry finds the stream closed by the attempt before it.
        let closed = streams
            .get_info(StreamsGetInfoInput {
                run_id: run.run_id.clone(),
                name: stream.to_owned(),
            })
            .await
            .is_ok_and(|info| info.done);
        if !closed {
            return Err(world_failure(error));
        }
        return Ok(());
    }
    let close = StreamsCloseInput {
        run_id: run.run_id.clone(),
        name: stream.to_owned(),
    };
    streams.close(close).await.map_err(world_failure)
}

/// Appends an abort's payload to its signal's hook without waking the run.
async fn append_receipt(
    world: &Arc<dyn World>,
    run: &RunInfo,
    token: &str,
    payload: Payload,
) -> Result<(), Error> {
    let hook = world
        .hooks()
        .get_by_token(HooksGetByTokenInput {
            token: token.to_owned(),
            ..HooksGetByTokenInput::default()
        })
        .await
        .map_err(world_failure)?;
    let event = CreateEventRequest {
        kind: EventKind::HookReceived(HookReceivedData {
            payload: Some(payload),
            workflow_name: run.workflow_name.clone(),
            token: token.to_owned(),
        }),
        correlation_id: hook.hook_id.0,
        occurred_at: None,
        consumed_through: None,
        spec_version: SPEC_VERSION,
    };
    world
        .events()
        .create(EventsCreateInput {
            run_id: run.run_id.clone(),
            event,
            options: EventsCreateOptions::default(),
        })
        .await
        .map_err(world_failure)?;
    Ok(())
}

/// Reads the reason of an abort payload.
fn decode_reason(payload: &str) -> Option<Error> {
    let Ok(Node::Object(entries)) = node::parse(payload) else {
        return None;
    };
    let (_, reason) = entries.into_iter().find(|(key, _)| key == "reason")?;
    match reason {
        Node::Undefined | Node::Null => None,
        reason => Some(Error::from_devalue(&node::write(&reason))),
    }
}

fn reason_of(state: &State) -> Error {
    state.reason.clone().unwrap_or_else(abort_error)
}

/// The reason of an abort without one, as the Workflow SDK's
/// `throwIfAborted()` throws it.
fn abort_error() -> Error {
    Error::named("AbortError", "The operation was aborted.")
}

/// The reason a timeout aborts with.
fn timeout_error() -> Error {
    Error::named("TimeoutError", "The operation was aborted due to timeout")
}

/// The signals workflow code made durable in a replay.
#[derive(Default)]
pub(crate) struct Aborts {
    /// The signals by their hook.
    hooks: HashMap<HookId, Weak<Inner>>,
    /// The signals by their hook token.
    tokens: HashMap<String, Weak<Inner>>,
    /// The timeouts by their wait, kept until it fires: a step that took
    /// the signal follows it after workflow code dropped it.
    timers: HashMap<WaitId, Arc<Inner>>,
}

/// Aborts the signal of a recorded abort the replay reached.
pub(crate) fn aborted(replay: &Replay, hook: &HookId, reason: Option<&EncodedValue>) {
    let signal = replay.aborts.borrow().hooks.get(hook).cloned();
    if let Some(inner) = signal.and_then(|signal| signal.upgrade()) {
        let reason = reason.map(|reason| Error::from_devalue(&text(reason)));
        abort(&inner, reason, false);
    }
}

/// Reports whether a recorded abort or timeout the replay reached can still
/// abort a signal: one that has not aborted, or a timeout whose wait has
/// not fired.
pub(crate) fn pending(aborts: &Aborts) -> bool {
    !aborts.timers.is_empty()
        || aborts
            .hooks
            .values()
            .filter_map(Weak::upgrade)
            .any(|inner| !inner.lock().aborted)
}

/// Aborts the timeout a fired wait belongs to.
pub(crate) fn wait_fired(replay: &Replay, wait: &WaitId) {
    let signal = replay.aborts.borrow_mut().timers.remove(wait);
    if let Some(inner) = signal {
        abort(&inner, Some(timeout_error()), true);
    }
}

/// What a signal serializes as: the SDK's `AbortSignal` and
/// `AbortController` value, with the recorded signals a composite follows.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Wire {
    #[serde(default)]
    stream_name: String,
    #[serde(default)]
    hook_token: String,
    #[serde(default)]
    aborted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<Raw>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    sources: Vec<WireSource>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireSource {
    stream_name: String,
    hook_token: String,
}

impl AbortSignal {
    fn to_wire(&self) -> Wire {
        let state = self.inner.lock();
        Wire {
            stream_name: self.inner.stream.clone(),
            hook_token: self.inner.token.clone(),
            aborted: state.aborted,
            reason: state
                .aborted
                .then(|| state.reason.as_ref().map(|reason| Raw(reason.to_devalue())))
                .flatten(),
            sources: self
                .inner
                .sources
                .iter()
                .map(|source| WireSource {
                    stream_name: source.stream.clone(),
                    hook_token: source.token.clone(),
                })
                .collect(),
        }
    }

    /// Revives a serialized signal: in workflow code the run's own signal
    /// by its token, in step code one that follows the abort while the step
    /// runs, and elsewhere a copy of its state.
    fn from_wire(wire: Wire) -> AbortSignal {
        if !wire.hook_token.is_empty()
            && let Some(Some(inner)) = with_replay(|replay| {
                let tokens = &replay.aborts.borrow().tokens;
                tokens.get(&wire.hook_token).and_then(Weak::upgrade)
            })
        {
            return AbortSignal { inner };
        }
        let sources = wire
            .sources
            .into_iter()
            .map(|source| Inner::recorded(source.hook_token, source.stream_name))
            .collect();
        let inner = Arc::new(Inner {
            token: wire.hook_token,
            stream: wire.stream_name,
            sources,
            state: Mutex::default(),
            timer: OnceLock::new(),
        });
        if wire.aborted {
            let reason = wire.reason.map(|Raw(text)| Error::from_devalue(&text));
            abort(&inner, reason, false);
        } else if !crate::executor::in_workflow() {
            follow(&inner);
        }
        AbortSignal { inner }
    }

    fn serialize_as<S: serde::Serializer>(
        &self,
        kind: &str,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let wire = crate::devalue::to_node(&self.to_wire()).map_err(serde::ser::Error::custom)?;
        let text = node::write(&Node::Typed(kind.to_owned(), Box::new(wire)));
        serializer.serialize_newtype_struct(RAW_TOKEN, &text)
    }

    fn deserialize_any<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<AbortSignal, D::Error> {
        let Raw(text) = Raw::deserialize(deserializer)?;
        let node = node::parse(&text).map_err(serde::de::Error::custom)?;
        let node = match node {
            Node::Typed(_, value) => *value,
            node => node,
        };
        let wire: Wire = crate::devalue::from_node(node).map_err(serde::de::Error::custom)?;
        Ok(AbortSignal::from_wire(wire))
    }
}

impl Serialize for AbortSignal {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.serialize_as("AbortSignal", serializer)
    }
}

impl<'de> Deserialize<'de> for AbortSignal {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        AbortSignal::deserialize_any(deserializer)
    }
}

impl Serialize for AbortController {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.signal.serialize_as("AbortController", serializer)
    }
}

impl<'de> Deserialize<'de> for AbortController {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        AbortSignal::deserialize_any(deserializer).map(|signal| AbortController { signal })
    }
}

/// The signals this process's steps follow, by run and stream.
static LOCAL: Mutex<Vec<(RunId, String, Weak<Inner>)>> = Mutex::new(Vec::new());

/// Aborts the signals this process's steps follow on a stream, as the
/// Workflow SDK's `publishLocalAbort` does, so a step learns of an abort
/// recorded in the same process at once.
fn publish_local(run: &RunId, stream: &str, reason: Option<Error>) {
    let followers: Vec<Arc<Inner>> = {
        let mut local = LOCAL
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut followers = Vec::new();
        local.retain(|(follower_run, follower_stream, signal)| {
            if follower_run == run && follower_stream == stream {
                followers.extend(signal.upgrade());
                return false;
            }
            signal.strong_count() > 0
        });
        followers
    };
    for inner in followers {
        abort(&inner, reason.clone(), false);
    }
}

/// Has a step's signal follow its streams while the step runs: the aborts
/// this process records, and the World's stream.
fn follow(inner: &Arc<Inner>) {
    let Some(step) = crate::step::scope() else {
        return;
    };
    let run = step.invocation.run.clone();
    for (_, stream) in inner.streams() {
        if stream.is_empty() {
            continue;
        }
        LOCAL
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push((run.run_id.clone(), stream.clone(), Arc::downgrade(inner)));
        let reader = tokio::spawn(read_stream(
            step.world.clone(),
            run.clone(),
            stream,
            Arc::downgrade(inner),
        ));
        step.readers
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(reader.abort_handle());
    }
}

/// How long a read of a signal's stream waits for a chunk.
const READ_WAIT: Duration = Duration::from_secs(1);

/// The least time between reads of a signal's stream, for a World that
/// answers a read at once.
const READ_INTERVAL: Duration = Duration::from_millis(250);

/// Follows a signal's stream until it holds an abort or closes, which
/// aborts the signal.
async fn read_stream(world: Arc<dyn World>, run: RunInfo, stream: String, signal: Weak<Inner>) {
    let client = Client::from_arc(world.clone());
    let keys = loop {
        match client.run_keys(&run.run_id, &run.deployment_id).await {
            Ok(keys) => break keys,
            Err(_) => tokio::time::sleep(READ_WAIT).await,
        }
    };
    let mut cursor = None;
    let mut next = 0u64;
    loop {
        match signal.upgrade() {
            Some(inner) if !inner.lock().aborted => {}
            _ => return,
        }
        let started = tokio::time::Instant::now();
        let page = world
            .streams()
            .get_chunks(StreamsGetChunksInput {
                run_id: run.run_id.clone(),
                name: stream.clone(),
                cursor: cursor.clone(),
                start_index: cursor.is_none().then_some(next as i64),
                limit: None,
                wait: Some(Millis(READ_WAIT.as_millis() as u64)),
            })
            .await;
        let page = match page {
            Ok(page) => page,
            Err(_) => {
                tokio::time::sleep(READ_WAIT).await;
                continue;
            }
        };
        for chunk in &page.data {
            next = chunk.index + 1;
            if let Some(reason) = read_frames(&chunk.data.0, keys.as_ref()) {
                if let Some(inner) = signal.upgrade() {
                    abort(&inner, reason, false);
                }
                return;
            }
        }
        if page.done {
            if let Some(inner) = signal.upgrade() {
                abort(&inner, None, false);
            }
            return;
        }
        cursor = page.cursor.or(cursor);
        if page.data.is_empty() {
            let elapsed = started.elapsed();
            if elapsed < READ_INTERVAL {
                tokio::time::sleep(READ_INTERVAL - elapsed).await;
            }
        }
    }
}

/// Reads the abort a stream chunk holds: its reason, `Some(None)` for an
/// abort without one, and `None` when the chunk holds none.
fn read_frames(bytes: &[u8], keys: Option<&RunKeys>) -> Option<Option<Error>> {
    let mut rest = bytes;
    while rest.len() >= 4 {
        let length = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
        let Some(payload) = rest.get(4..4 + length) else {
            break;
        };
        rest = &rest[4 + length..];
        let Ok(opened) = envelope::open(payload, keys) else {
            continue;
        };
        let text = String::from_utf8_lossy(&opened);
        if let Ok(Node::Object(entries)) = node::parse(&text)
            && entries
                .iter()
                .any(|(key, value)| key == "aborted" && matches!(value, Node::Bool(true)))
        {
            return Some(decode_reason(&text));
        }
    }
    None
}

/// The thread that fires the timeouts made outside a Tokio runtime: one
/// for every such timeout, started with the first.
mod timer_thread {
    use std::collections::BinaryHeap;
    use std::sync::mpsc::{self, RecvTimeoutError, Sender};
    use std::sync::{Mutex, OnceLock, Weak};
    use std::time::Instant;

    use super::{Inner, abort, timeout_error};

    /// A timeout due at its instant.
    struct Due(Instant, Weak<Inner>);

    impl PartialEq for Due {
        fn eq(&self, other: &Self) -> bool {
            self.0 == other.0
        }
    }

    impl Eq for Due {}

    impl PartialOrd for Due {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
            Some(self.cmp(other))
        }
    }

    impl Ord for Due {
        /// The earliest first, in a max-heap.
        fn cmp(&self, other: &Self) -> std::cmp::Ordering {
            other.0.cmp(&self.0)
        }
    }

    static TIMERS: OnceLock<Mutex<Sender<Due>>> = OnceLock::new();

    /// Aborts `signal` with a `TimeoutError` at `at`, unless it is dropped
    /// first.
    pub(super) fn add(at: Instant, signal: Weak<Inner>) {
        let sender = TIMERS.get_or_init(|| {
            let (sender, receiver) = mpsc::channel::<Due>();
            std::thread::Builder::new()
                .name("workflow-timeouts".to_owned())
                .spawn(move || run(receiver))
                .expect("the system cannot start a thread");
            Mutex::new(sender)
        });
        let _ = sender
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .send(Due(at, signal));
    }

    fn run(receiver: mpsc::Receiver<Due>) {
        let mut due = BinaryHeap::new();
        loop {
            let next = due.peek().map(|Due(at, _)| *at);
            let received = match next {
                Some(at) => receiver.recv_timeout(at.saturating_duration_since(Instant::now())),
                None => receiver.recv().map_err(|_| RecvTimeoutError::Disconnected),
            };
            match received {
                Ok(timer) => {
                    // Timeouts whose signals are gone are dropped.
                    due.retain(|Due(_, signal)| signal.strong_count() > 0);
                    due.push(timer);
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return,
            }
            let now = Instant::now();
            while due.peek().is_some_and(|Due(at, _)| *at <= now) {
                let Some(Due(_, signal)) = due.pop() else {
                    break;
                };
                if let Some(inner) = signal.upgrade() {
                    abort(&inner, Some(timeout_error()), false);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The abort payload `{ aborted: true, reason }` as devalue text, as
    /// the core writes it.
    fn abort_payload(reason: Option<&Error>) -> String {
        let reason = reason.map(|reason| reason.to_devalue());
        workflow_sdk_rs_core::devalue::abort_payload(reason.as_deref().map(str::as_bytes)).unwrap()
    }

    #[test]
    fn payloads_carry_their_reason() {
        let payload = abort_payload(Some(&Error::named("TimeoutError", "late")));
        let reason = decode_reason(&payload).unwrap();
        assert_eq!((reason.name(), reason.message()), ("TimeoutError", "late"));
        assert!(decode_reason(&abort_payload(None)).is_none());
    }

    #[test]
    fn frames_hold_the_abort() {
        let payload = abort_payload(Some(&Error::new("stop")));
        let wrapped = wrap_with(&payload, Encryption::None);
        let mut frame = (wrapped.0.len() as u32).to_be_bytes().to_vec();
        frame.extend_from_slice(&wrapped.0);
        let reason = read_frames(&frame, None).unwrap().unwrap();
        assert_eq!(reason.message(), "stop");
        assert!(read_frames(&[0, 0], None).is_none());
    }

    #[test]
    fn composites_follow_their_sources() {
        let first = AbortController::new();
        let second = AbortController::new();
        let any = AbortSignal::any([first.signal(), second.signal()]);
        assert!(!any.is_aborted());
        second.abort_with(Error::new("second"));
        assert_eq!(any.reason().unwrap().message(), "second");
        first.abort();
        assert_eq!(any.reason().unwrap().message(), "second");
        assert_eq!(first.signal().reason().unwrap().name(), "AbortError");
        let already = AbortSignal::any([AbortSignal::abort(Error::new("before"))]);
        assert_eq!(already.throw_if_aborted().unwrap_err().message(), "before");
    }

    #[test]
    fn signals_serialize_as_the_sdk_writes_them() {
        let controller = AbortController::new();
        controller.abort_with(Error::new("why"));
        let text = crate::devalue::to_string(&controller.signal()).unwrap();
        assert!(text.contains("\"AbortSignal\""), "{text}");
        let revived: AbortSignal = crate::devalue::from_str(&text).unwrap();
        assert_eq!(revived.reason().unwrap().message(), "why");
        let fresh: AbortController =
            crate::devalue::from_str(&crate::devalue::to_string(&AbortController::new()).unwrap())
                .unwrap();
        assert!(!fresh.signal().is_aborted());
    }

    #[test]
    fn guards_abort_unless_disarmed() {
        let controller = AbortController::new();
        let guard = controller.abort_on_drop();
        assert!(!controller.signal().is_aborted());
        drop(guard);
        assert!(controller.signal().is_aborted());

        let controller = AbortController::new();
        let kept = controller.abort_on_drop().disarm();
        assert!(!kept.signal().is_aborted());

        let controller = AbortController::new();
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _abort = controller.abort_on_drop();
            panic!("the work failed");
        }));
        assert!(unwound.is_err());
        assert!(controller.signal().is_aborted());
    }

    #[test]
    fn children_abort_with_their_parent() {
        let parent = AbortController::new();
        let child = parent.child();
        let grandchild = child.child();
        child.abort_with(Error::new("child"));
        assert!(!parent.signal().is_aborted());
        assert_eq!(grandchild.signal().reason().unwrap().message(), "child");

        let other = parent.child();
        parent.abort_with(Error::new("parent"));
        assert_eq!(other.signal().reason().unwrap().message(), "parent");
        assert_eq!(child.signal().reason().unwrap().message(), "child");
        let late = parent.child();
        assert_eq!(late.signal().reason().unwrap().message(), "parent");
    }

    #[test]
    fn dropped_waiters_leave_no_waker() {
        let controller = AbortController::new();
        let signal = controller.signal();
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..10 {
            let mut waiting = std::pin::pin!(signal.aborted());
            assert!(waiting.as_mut().poll(&mut cx).is_pending());
            assert!(waiting.as_mut().poll(&mut cx).is_pending());
        }
        assert!(signal.inner.lock().wakers.is_empty());
    }

    #[test]
    fn timeouts_abort_outside_a_runtime() {
        let signal = AbortSignal::timeout(Duration::from_millis(10));
        let dropped = Arc::downgrade(&AbortSignal::timeout(Duration::from_millis(10)).inner);
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while (!signal.is_aborted() || dropped.strong_count() > 0)
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(signal.reason().unwrap().name(), "TimeoutError");
        assert!(dropped.upgrade().is_none());
    }

    #[tokio::test]
    async fn timeouts_stop_their_timer_when_dropped() {
        let signal = AbortSignal::timeout(Duration::from_secs(3600));
        let timer = signal.inner.timer.get().unwrap().clone();
        assert!(!timer.is_finished());
        drop(signal);
        tokio::task::yield_now().await;
        assert!(timer.is_finished());
    }

    #[tokio::test]
    async fn timeouts_abort_outside_workflows() {
        let signal = AbortSignal::timeout(Duration::from_millis(10));
        let reason = signal.aborted().await;
        assert_eq!(reason.name(), "TimeoutError");
        let ran = signal.run(async { 1 }).await;
        assert_eq!(ran.unwrap_err().name(), "TimeoutError");
    }
}
