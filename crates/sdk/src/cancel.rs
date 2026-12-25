//! Cancellation: abort controllers and their signals, as the Workflow SDK's
//! `AbortController` and `AbortSignal` work in workflow and step code.
//!
//! In workflow code an [`AbortController`] is durable. It draws a ULID from
//! the run's seed and creates a system hook with the token `abrt_` and the
//! ULID; its abort is recorded as a payload `{ aborted: true, reason }` to
//! that hook and written to the stream `strm_<ULID>_system_abort`, which
//! steps that were handed its signal follow while they run. Every replay
//! aborts the signal at the same point: where workflow code aborts it, or
//! where the replay reaches the hook's payload when a step or a caller
//! aborted it. Workflow code waits on a signal with
//! [`AbortSignal::aborted`], or runs a future until the signal aborts with
//! [`AbortSignal::run`].
//!
//! A step's signal argument follows the abort as the step runs, and step
//! code aborts a controller argument, which records the abort for the
//! workflow before the step's result. A step that returns an `AbortError`
//! fails for good, with `FatalError("Aborted: <message>")`.
//!
//! The run's own cancellation (`Run::cancel`) never reaches workflow code:
//! the World refuses the cancelled run's writes, and the delivery drops the
//! workflow, running the destructors of what it held.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use workflow_native_core::envelope::{self, Encryption, RunKeys};
use workflow_native_core::protocol::SPEC_VERSION;
use workflow_native_core::protocol::event::{EventKind, HookReceivedData, NewEvent};
use workflow_native_core::protocol::ids::{HookId, RunId, StepId, WaitId};
use workflow_native_core::protocol::payload::{EncodedValue, Payload};
use workflow_native_core::protocol::time::Millis;
use workflow_native_core::protocol::worker::{Command, CommandReply, InlinePolicy, RunInfo};
use workflow_native_core::protocol::world::{
    EventsCreateInput, EventsCreateOptions, StreamsWriteMultiInput,
};

use crate::Error;
use crate::builtin_steps::BUILTIN_STEPS;
use crate::client::{Client, world_failure, wrap_with};
use crate::devalue::node::{self, Node};
use crate::devalue::{RAW_TOKEN, Raw};
use crate::executor::{Replay, encoded, text, with_replay};
use crate::registry::StepEntry;
use crate::worlds::{HooksGetByTokenInput, StreamRef, StreamsGetChunksInput, World};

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
    /// step that takes it follows each of them.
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
    /// there. Elsewhere it is a timer of the process.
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
        let fire = move || {
            if let Some(inner) = weak.upgrade() {
                abort(&inner, Some(timeout_error()), false);
            }
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(async move {
                    tokio::time::sleep(duration).await;
                    fire();
                });
            }
            Err(_) => {
                std::thread::spawn(move || {
                    std::thread::sleep(duration);
                    fire();
                });
            }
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
        }
    }

    /// Runs `future` until the signal aborts: its output, or the signal's
    /// reason once it aborts first. A signal already aborted does not poll
    /// the future. The future is dropped when the signal aborts, and a step
    /// it awaits stops only when the step took the signal too.
    pub async fn run<F: std::future::IntoFuture>(&self, future: F) -> Result<F::Output, Error> {
        self.throw_if_aborted()?;
        match crate::future::select(future.into_future(), self.aborted()).await {
            crate::future::Either::Left(output) => Ok(output),
            crate::future::Either::Right(reason) => Err(reason),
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
/// aborts.
pub struct Aborted {
    inner: Arc<Inner>,
}

impl Future for Aborted {
    type Output = Error;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Error> {
        let mut state = self.inner.lock();
        if state.aborted {
            return Poll::Ready(reason_of(&state));
        }
        if !state.wakers.iter().any(|waker| waker.will_wake(cx.waker())) {
            state.wakers.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

/// Runs `body` with a fresh signal, and aborts the signal once `body`
/// returns, so the steps it handed the signal and still runs stop, as
/// go-workflow's `ErrGroupWithContext` cancels its members. Racing steps
/// with it cancels the race's losers:
///
/// ```ignore
/// let fastest = workflow::abort_scope(|signal| {
///     workflow::future::race([
///         fetch_from(Region::Us, signal.clone()),
///         fetch_from(Region::Eu, signal),
///     ])
/// })
/// .await;
/// ```
pub async fn abort_scope<F, Fut>(body: F) -> Fut::Output
where
    F: FnOnce(AbortSignal) -> Fut,
    Fut: Future,
{
    let controller = AbortController::new();
    let output = body(controller.signal()).await;
    controller.abort();
    output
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
}

#[derive(Default)]
struct State {
    aborted: bool,
    reason: Option<Error>,
    wakers: Vec<Waker>,
    /// The composites that follow the signal.
    children: Vec<Weak<Inner>>,
    /// Workflow code serialized the signal, so a step may follow it: its
    /// abort is recorded.
    shared: bool,
}

impl Inner {
    fn local() -> Arc<Inner> {
        Arc::new(Inner {
            token: String::new(),
            stream: String::new(),
            sources: Vec::new(),
            state: Mutex::default(),
        })
    }

    fn recorded(token: String, stream: String) -> Arc<Inner> {
        Arc::new(Inner {
            token,
            stream,
            sources: Vec::new(),
            state: Mutex::default(),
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

/// Creates a durable signal in workflow code: draws its ULID and creates
/// its system hook, as the Workflow SDK's `AbortController` does. `None`
/// when the replay stopped.
fn durable(replay: &Replay) -> Option<Arc<Inner>> {
    if replay.closing.get() {
        return None;
    }
    let Some(CommandReply::Ulid { ulid }) = replay.command(Command::Ulid) else {
        return None;
    };
    let token = format!("abrt_{ulid}");
    let command = Command::CreateHook {
        token: Some(token.clone()),
        metadata: None,
        webhook: false,
        force: false,
        system: true,
        token_retention_until: None,
    };
    let Some(CommandReply::HookCreated { hook_id, .. }) = replay.command(command) else {
        return None;
    };
    let inner = Inner::recorded(token.clone(), format!("strm_{ulid}_system_abort"));
    let mut aborts = replay.aborts.borrow_mut();
    aborts.hooks.insert(hook_id, Arc::downgrade(&inner));
    aborts.tokens.insert(token, Arc::downgrade(&inner));
    Some(inner)
}

/// Aborts a signal and what follows it. With `record`, an abort made in
/// workflow code is recorded when a step may follow the signal, and one
/// made in step code is recorded for the workflow before the step's
/// result.
fn abort(inner: &Arc<Inner>, reason: Option<Error>, record: bool) {
    let (wakers, children, shared) = {
        let mut state = inner.lock();
        if state.aborted {
            return;
        }
        state.aborted = true;
        state.reason = reason.clone();
        (
            std::mem::take(&mut state.wakers),
            std::mem::take(&mut state.children),
            state.shared,
        )
    };
    for waker in wakers {
        waker.wake();
    }
    for child in children {
        if let Some(child) = child.upgrade() {
            abort(&child, reason.clone(), false);
        }
    }
    if !record || inner.token.is_empty() {
        return;
    }
    let payload = abort_payload(reason.as_ref());
    if with_replay(|replay| {
        if shared && !replay.closing.get() {
            schedule_record(replay, &inner.token, &inner.stream, payload.clone());
        }
    })
    .is_some()
    {
        return;
    }
    if let Some(step) = crate::step::scope() {
        let world = step.world.clone();
        let run = step.invocation.run.clone();
        let (token, stream) = (inner.token.clone(), inner.stream.clone());
        // An inline step runs in the run's orchestrator, which reads the
        // payload as it writes the step's result.
        let wake = !step.invocation.inline;
        let task = tokio::spawn(async move {
            if let Err(error) = record_abort(&world, &run, &token, &stream, &payload, wake).await {
                tracing::warn!(run_id = %run.run_id, %token, "the abort was not recorded: {error}");
            }
        });
        step.pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(task);
    }
}

/// Schedules the built-in step that records an abort of workflow code,
/// inline. The run does not end before it settles.
fn schedule_record(replay: &Replay, token: &str, stream: &str, payload: String) {
    let input = RecordInput {
        token: token.to_owned(),
        stream: stream.to_owned(),
        payload,
    };
    let Ok(input) = crate::devalue::to_string(&input) else {
        return;
    };
    let command = Command::Step {
        step_name: RECORD_ABORT.name.to_owned(),
        input: encoded(input),
        inline: InlinePolicy::Always,
        input_error: None,
    };
    if let Some(CommandReply::StepScheduled {
        correlation_id: step_id,
    }) = replay.command(command)
    {
        replay.aborts.borrow_mut().background.insert(step_id);
    }
}

/// The input of the built-in step that records an abort.
#[derive(Serialize, Deserialize)]
struct RecordInput {
    /// The signal's hook token.
    token: String,
    /// The signal's stream.
    stream: String,
    /// The abort's payload, `{ aborted: true, reason }`, as devalue text.
    payload: String,
}

#[linkme::distributed_slice(BUILTIN_STEPS)]
static RECORD_ABORT: StepEntry = StepEntry {
    name: "step//workflow//abort",
    max_retries: None,
    run: |input| Box::pin(crate::builtin_steps::run(input, record_step)),
};

/// Records an abort workflow code made, from its built-in step.
async fn record_step(_client: Client, input: RecordInput) -> Result<(), Error> {
    let step = crate::step::scope().ok_or_else(|| Error::new("the abort runs outside a step"))?;
    record_abort(
        &step.world,
        &step.invocation.run,
        &input.token,
        &input.stream,
        &input.payload,
        false,
    )
    .await
}

/// Records an abort as the Workflow SDK records it: aborts the signals
/// this process's steps follow, appends the payload to the signal's hook,
/// and writes it to the signal's stream and closes the stream. With
/// `wake`, for an abort of a step that runs in a step delivery, the append
/// also queues the run's orchestrator, as the SDK's `resumeHook` does; one
/// made in an orchestrator, by workflow code or an inline step, is read by
/// that orchestrator as it writes the step's result. A retry appends the payload again, which
/// replays read as the abort it already is.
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
    let target = StreamRef {
        run_id: run.run_id.clone(),
        name: stream.to_owned(),
    };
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
            .get_info(target.clone())
            .await
            .is_ok_and(|info| info.done);
        if !closed {
            return Err(world_failure(error));
        }
        return Ok(());
    }
    streams.close(target).await.map_err(world_failure)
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
    let event = NewEvent {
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

/// The abort payload `{ aborted: true, reason }` as devalue text, the
/// reason undefined when there is none.
fn abort_payload(reason: Option<&Error>) -> String {
    let reason = reason
        .and_then(|reason| node::parse(&reason.to_devalue()).ok())
        .unwrap_or(Node::Undefined);
    node::write(&Node::Object(vec![
        ("aborted".to_owned(), Node::Bool(true)),
        ("reason".to_owned(), reason),
    ]))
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

/// The signals workflow code made durable in a replay, and the steps that
/// record their aborts.
#[derive(Default)]
pub(crate) struct Aborts {
    /// The signals by their hook.
    hooks: HashMap<HookId, Weak<Inner>>,
    /// The signals by their hook token.
    tokens: HashMap<String, Weak<Inner>>,
    /// The timeouts by their wait, kept until it fires: a step that took
    /// the signal follows it after workflow code dropped it.
    timers: HashMap<WaitId, Arc<Inner>>,
    /// The steps that record aborts and have not settled. The run does not
    /// end before they settle.
    background: HashSet<StepId>,
}

impl Aborts {
    /// Reports whether a step that records an abort has not settled.
    pub(crate) fn recording(&self) -> bool {
        !self.background.is_empty()
    }
}

/// Applies a hook payload to the signal it aborts; `false` when the hook
/// is no signal's.
pub(crate) fn hook_received(replay: &Replay, hook: &HookId, payload: &EncodedValue) -> bool {
    let signal = replay.aborts.borrow().hooks.get(hook).cloned();
    let Some(signal) = signal else {
        return false;
    };
    if let Some(inner) = signal.upgrade() {
        abort(&inner, decode_reason(&text(payload)), false);
    }
    true
}

/// Aborts the timeout a fired wait belongs to.
pub(crate) fn wait_fired(replay: &Replay, wait: &WaitId) {
    let signal = replay.aborts.borrow_mut().timers.remove(wait);
    if let Some(inner) = signal {
        abort(&inner, Some(timeout_error()), true);
    }
}

/// Settles a step that recorded an abort; `false` when the step is not
/// one.
pub(crate) fn step_resolved(replay: &Replay, step: &StepId) -> bool {
    replay.aborts.borrow_mut().background.remove(step)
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
        let in_workflow = crate::executor::in_workflow();
        let mut state = self.inner.lock();
        if in_workflow {
            state.shared = true;
            for source in &self.inner.sources {
                source.lock().shared = true;
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;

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

    #[tokio::test]
    async fn timeouts_abort_outside_workflows() {
        let signal = AbortSignal::timeout(Duration::from_millis(10));
        let reason = signal.aborted().await;
        assert_eq!(reason.name(), "TimeoutError");
        let ran = signal.run(async { 1 }).await;
        assert_eq!(ran.unwrap_err().name(), "TimeoutError");
    }
}
