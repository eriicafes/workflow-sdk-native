//! Stream writers: of step code, of a [`Run`] from outside it, and of the
//! [`WritableStream`] handles workflow code passes to its steps.

use std::collections::VecDeque;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime};

use serde::{Deserialize, Serialize};
use workflow_sdk_rs_core::envelope::Compression;
use workflow_sdk_rs_core::protocol::client::ResolveData;
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::world::{RunsGetInput, WorldError};

use crate::client::{Client, Run, wrap_compressed};
use crate::limits::StreamLimits;
use crate::resume::{WriteKey, decode_public_key};
use crate::telemetry::{SpanValue, stream_span};
use crate::worlds::{
    StreamWriteSession, StreamsCreateWriteSessionInput, World, create_stream_write_session,
};
use crate::{Error, executor};

/// How long one store of buffered chunks may take.
const STORE_TIMEOUT: Duration = Duration::from_secs(150);

/// Returns a writer of a stream of the running step's run: the run's
/// default stream when `name` is empty, as the Workflow SDK's
/// `getWritable()` names it, and otherwise the stream `name`, as
/// `getWritable({ namespace })` does, so a Workflow SDK reader reads it.
///
/// It must be called in step code: workflow code, which replays, writes
/// streams from its steps. When the step function returns, the writer is
/// closed if it is still open, before the step's result is recorded, so a
/// completed step's chunks are stored; a failed store fails the attempt.
pub async fn writer(name: &str) -> Result<StreamWriter, Error> {
    let step = step_scope("workflow::stream::writer")?;
    let run = &step.invocation.run;
    let key = own_key(&step).await?;
    let writer = open_writer(
        step.world.clone(),
        run.run_id.clone(),
        user_stream_name(&run.run_id, name),
        key,
    )
    .await?;
    register(&step, &writer);
    Ok(writer)
}

/// Returns a [`WritableStream`] handle of a stream of the current run: its
/// default stream when `namespace` is empty, and otherwise the stream
/// `namespace`, as the Workflow SDK's `getWritable({ namespace })` names
/// it in workflow code.
///
/// Workflow code can't write streams, since it replays; it passes the
/// handle to a step, which writes it with [`WritableStream::get_writer`], or
/// to a run it starts, whose steps write the stream of this run. It works
/// in step code too. Outside a run it fails.
pub fn get_writable(namespace: &str) -> Result<WritableStream, Error> {
    let run = executor::with_replay(|replay| replay.run.clone())
        .or_else(|| crate::step::scope().map(|step| step.invocation.run.clone()))
        .ok_or_else(|| {
            Error::wrong_context(
                "workflow::get_writable",
                crate::error::CallContext::WorkflowOrStep,
            )
        })?;
    Ok(WritableStream {
        name: user_stream_name(&run.run_id, namespace),
        run_id: Some(run.run_id.0),
        deployment_id: (!run.deployment_id.is_empty()).then_some(run.deployment_id),
        encryption_public_key: None,
    })
}

/// The stored name of a run's user stream `name`, as the Workflow SDK
/// names it: the run's ID with `strm_` for `wrun_`, then `_user`, then `_`
/// and the name in unpadded URL-safe base64 for a named stream.
pub(crate) fn user_stream_name(run_id: &RunId, name: &str) -> String {
    workflow_sdk_rs_core::pure::stream_name(&run_id.0, name)
}

/// The running step, or the error of `api`, which only step code can
/// call, called elsewhere.
pub(crate) fn step_scope(api: &str) -> Result<Arc<crate::step::StepScope>, Error> {
    crate::step::scope().ok_or_else(|| Error::step_only(api))
}

/// The key a step writes its own run's stream frames with: the run's key
/// when its data is encrypted.
pub(crate) async fn own_key(step: &crate::step::StepScope) -> Result<WriteKey, Error> {
    let run = &step.invocation.run;
    let keys = Client::from_arc(step.world.clone())
        .run_keys(&run.run_id, &run.deployment_id)
        .await?;
    Ok(keys.map_or(WriteKey::None, WriteKey::Run))
}

/// Returns the key a writer outside run `run_id` writes its stream frames
/// with, as the Workflow SDK's forwarded writables choose it: sealed to the run's public key, encrypted
/// with its key when it published none, or none when it has no key. A
/// public key given is used without reading the run. A lookup that fails
/// for good fails with a fatal `EncryptionKeyLookupError`.
pub(crate) async fn outside_key(
    world: &Arc<dyn World>,
    run_id: &RunId,
    deployment_id: Option<&str>,
    public_key: Option<&str>,
) -> Result<WriteKey, Error> {
    if let Some(key) = public_key.and_then(decode_public_key) {
        return Ok(WriteKey::Sealed(key));
    }
    let lookup_failed = |error: Error| {
        crate::FatalError::new(
            Error::named(
                "EncryptionKeyLookupError",
                format!("the encryption key of run {run_id} can't be resolved"),
            )
            .with_cause(error),
        )
        .into()
    };
    let input = RunsGetInput {
        run_id: run_id.clone(),
        resolve_data: ResolveData::None,
    };
    let run = match world.runs().get(input).await {
        Ok(run) => run,
        Err(error) if crate::runs::retryable(&error) => {
            return Err(crate::client::world_failure(error));
        }
        Err(error) => return Err(lookup_failed(crate::client::world_failure(error))),
    };
    let deployment_id = deployment_id
        .filter(|id| !id.is_empty())
        .unwrap_or(&run.deployment_id);
    let client = Client::from_arc(world.clone());
    WriteKey::for_run(&client, run_id, deployment_id, &run.encryption_public_key).await
}

/// Opens a writer of the stream `name` of run `run_id`.
pub(crate) async fn open_writer(
    world: Arc<dyn World>,
    run_id: RunId,
    name: String,
    key: WriteKey,
) -> Result<StreamWriter, Error> {
    let input = StreamsCreateWriteSessionInput {
        run_id: run_id.clone(),
        name: name.clone(),
        writer_id: format!("wrtr_{}", crate::client::ulid()),
    };
    let session = create_stream_write_session(world, input)
        .await
        .map_err(crate::client::world_failure)?;
    Ok(StreamWriter {
        inner: Arc::new(Inner {
            key,
            run_id,
            name,
            session: tokio::sync::Mutex::new(session),
            state: Mutex::new(State::default()),
            limits: StreamLimits::from_env(),
            changed: tokio::sync::Notify::new(),
            ends_stream: AtomicBool::new(false),
        }),
    })
}

/// Has the running step close `writer` when it returns.
pub(crate) fn register(step: &crate::step::StepScope, writer: &StreamWriter) {
    step.writers
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(writer.clone());
}

impl<T> Run<T> {
    /// Returns a writer of a stream of the run from outside it, as the
    /// Workflow SDK's `run.getWritable({ namespace })` does: the run's default stream when `namespace` is empty,
    /// and otherwise the stream `namespace`.
    ///
    /// The run must exist. Its frames are sealed to the run's public key,
    /// so the writer needs no access to the run's key; a run that publishes
    /// none has them encrypted with its key, or written plain when it has
    /// no key. A lookup that fails for good, such as for a run that does
    /// not exist, fails with a fatal `EncryptionKeyLookupError`.
    ///
    /// Writers of a stream do not wait for each other. Outside a step,
    /// nothing closes the writer: call
    /// [`release_lock`](StreamWriter::release_lock) to leave the stream
    /// open for other writers, or [`close`](StreamWriter::close) to end
    /// it. In a step,
    /// the writer is closed when the step returns. It fails in workflow
    /// code.
    pub async fn writer(&self, namespace: &str) -> Result<StreamWriter, Error> {
        if executor::in_workflow() {
            return Err(Error::wrong_context(
                "Run::writer",
                crate::error::CallContext::NotWorkflow,
            ));
        }
        let key = outside_key(&self.world, &self.id, None, None).await?;
        let name = user_stream_name(&self.id, namespace);
        let writer = open_writer(self.world.clone(), self.id.clone(), name, key).await?;
        if let Some(step) = crate::step::scope() {
            register(&step, &writer);
        }
        Ok(writer)
    }

    /// Returns a [`WritableStream`] handle of a stream of the run, which a
    /// step writes with [`WritableStream::get_writer`]: the run's default
    /// stream when `namespace` is empty, and otherwise the stream
    /// `namespace`. The handle carries the run's ID, deployment and public
    /// key, so it can be passed to the steps of another run, such as one
    /// this code starts, whose writes land on this run's stream sealed to
    /// its public key. It reads the run, and fails in workflow code.
    pub async fn get_writable(&self, namespace: &str) -> Result<WritableStream, Error> {
        if executor::in_workflow() {
            return Err(Error::wrong_context(
                "Run::get_writable",
                crate::error::CallContext::NotWorkflow,
            ));
        }
        let input = RunsGetInput {
            run_id: self.id.clone(),
            resolve_data: ResolveData::None,
        };
        let run = self
            .world
            .runs()
            .get(input)
            .await
            .map_err(crate::client::world_failure)?;
        Ok(WritableStream {
            name: user_stream_name(&self.id, namespace),
            run_id: Some(self.id.0.clone()),
            deployment_id: (!run.deployment_id.is_empty()).then_some(run.deployment_id),
            encryption_public_key: (!run.encryption_public_key.is_empty())
                .then_some(run.encryption_public_key),
        })
    }
}

/// A handle of a run's stream that steps write, as the Workflow SDK's
/// `WritableStream` passes between workflow code and steps: it holds the
/// stream's name and the run that owns it, and serializes as the SDK's
/// `WritableStream` value, so the SDK's steps write it too.
///
/// Get one with [`get_writable`] in workflow code or [`Run::get_writable`]
/// elsewhere, pass it to a step, and write it there with
/// [`get_writer`](Self::get_writer).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WritableStream {
    name: String,
    run_id: Option<String>,
    deployment_id: Option<String>,
    encryption_public_key: Option<String>,
}

impl WritableStream {
    /// The stream's stored name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The run that owns the stream, or `None` for the run of the step
    /// that writes it.
    pub fn run_id(&self) -> Option<&str> {
        self.run_id.as_deref()
    }

    /// Returns a writer of the stream, in a step. When the stream is the
    /// step's own run's, its frames are encrypted as the run's own are;
    /// when another run owns it, they are sealed to that run's public key,
    /// as [`Run::writer`] seals them. The writer is closed when the step
    /// returns, leaving the stream open; call
    /// [`close`](StreamWriter::close) to end it.
    pub async fn get_writer(&self) -> Result<StreamWriter, Error> {
        let step = step_scope("WritableStream::get_writer")?;
        let own = &step.invocation.run.run_id;
        let target = self
            .run_id
            .as_ref()
            .map_or_else(|| own.clone(), |id| RunId(id.clone()));
        let key = if &target == own {
            own_key(&step).await?
        } else {
            outside_key(
                &step.world,
                &target,
                self.deployment_id.as_deref(),
                self.encryption_public_key.as_deref(),
            )
            .await?
        };
        let writer = open_writer(step.world.clone(), target, self.name.clone(), key).await?;
        register(&step, &writer);
        Ok(writer)
    }
}

/// The Workflow SDK's `WritableStream` value.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WritableWire {
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deployment_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    encryption_public_key: Option<String>,
}

impl Serialize for WritableStream {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let wire = WritableWire {
            name: self.name.clone(),
            run_id: self.run_id.clone(),
            deployment_id: self.deployment_id.clone(),
            encryption_public_key: self.encryption_public_key.clone(),
        };
        serializer.serialize_newtype_struct("$workflow::devalue::WritableStream", &wire)
    }
}

impl<'de> Deserialize<'de> for WritableStream {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire: WritableWire = reduced(deserializer, "WritableStream")?;
        if wire.name.is_empty() {
            return Err(serde::de::Error::custom("a WritableStream without a name"));
        }
        Ok(WritableStream {
            name: wire.name,
            run_id: wire.run_id,
            deployment_id: wire.deployment_id,
            encryption_public_key: wire.encryption_public_key,
        })
    }
}

/// Reads the value a reduced `tag` value was reduced to, or the value
/// itself when it is not reduced.
pub(crate) fn reduced<'de, D, T>(deserializer: D, tag: &str) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::de::DeserializeOwned,
{
    use crate::devalue::Value;
    let value = Value::deserialize(deserializer)?;
    let value = match value.as_typed() {
        Some((name, inner)) if name == tag => inner.clone(),
        Some((name, _)) => {
            return Err(serde::de::Error::custom(format!(
                "a {name} where a {tag} is expected"
            )));
        }
        None => value,
    };
    crate::devalue::from_value(value).map_err(serde::de::Error::custom)
}

/// Writes a run's stream. Writers of a stream do not wait for each other:
/// each writer's chunks stay in order, and different writers' chunks
/// interleave.
///
/// Each write is one chunk. A write returns once the chunk is buffered, and
/// the writer stores buffered chunks together in the background, so a
/// failed store is reported by a later write, [`flush`](Self::flush),
/// [`release_lock`](Self::release_lock) or [`close`](Self::close). Clones
/// write through the same writer.
#[derive(Clone)]
pub struct StreamWriter {
    inner: Arc<Inner>,
}

struct Inner {
    key: WriteKey,
    run_id: RunId,
    name: String,
    session: tokio::sync::Mutex<Box<dyn StreamWriteSession>>,
    state: Mutex<State>,
    limits: StreamLimits,
    /// Notified when a store ends or fails.
    changed: tokio::sync::Notify,
    /// Set for a writer that closes its stream when its step returns.
    ends_stream: AtomicBool,
}

#[derive(Default)]
struct State {
    /// The buffered chunks, each with when it was buffered.
    pending: VecDeque<(Vec<u8>, SystemTime)>,
    /// The number and size of the chunks buffered and being stored.
    unstored: usize,
    unstored_bytes: usize,
    storing: bool,
    error: Option<Error>,
    closed: bool,
}

impl StreamWriter {
    /// Buffers `bytes` as one chunk, a `Uint8Array` to a Workflow SDK
    /// reader. It waits while the buffer is full.
    pub async fn write(&self, bytes: impl Into<Vec<u8>>) -> Result<(), Error> {
        self.write_value(&Bytes(bytes.into())).await
    }

    /// Buffers `value` as one chunk, encoded as a payload, so a Workflow
    /// SDK reader receives the value itself. It waits while the buffer is
    /// full.
    pub async fn write_value<T: Serialize + ?Sized>(&self, value: &T) -> Result<(), Error> {
        self.write_encoded(&crate::devalue::to_string(value)?).await
    }

    /// Buffers a value already encoded as devalue text as one chunk.
    pub(crate) async fn write_encoded(&self, text: &str) -> Result<(), Error> {
        // Stream frames are never compressed.
        let Payload(payload) =
            wrap_compressed(text, Compression::None, self.inner.key.encryption());
        self.write_raw(frame(&payload)).await
    }

    /// Buffers `chunk` as one stored chunk, as it is, as a byte stream's
    /// chunks are stored.
    pub(crate) async fn write_raw(&self, chunk: Vec<u8>) -> Result<(), Error> {
        {
            let mut state = self.inner.state();
            if state.closed {
                return Err(Error::new("stream writer is closed"));
            }
            if let Some(error) = &state.error {
                return Err(error.clone());
            }
            state.unstored += 1;
            state.unstored_bytes += chunk.len();
            state.pending.push_back((chunk, SystemTime::now()));
            if !state.storing {
                state.storing = true;
                tokio::spawn(store(self.inner.clone()));
            }
        }
        let limits = self.inner.limits;
        self.wait(|state| {
            state.unstored < limits.buffered_chunks && state.unstored_bytes < limits.buffered_bytes
        })
        .await
    }

    /// Waits until every buffered chunk is stored.
    pub async fn flush(&self) -> Result<(), Error> {
        self.wait(|state| !state.storing && state.pending.is_empty())
            .await
    }

    /// Stores what is buffered and gives up the writer, leaving the stream
    /// open for other writers, as a Workflow SDK writer's `releaseLock()`
    /// does. Later calls do nothing.
    pub async fn release_lock(&self) -> Result<(), Error> {
        self.finish(false).await
    }

    /// Stores what is buffered, then closes the stream for every writer and
    /// gives up this one, as a Workflow SDK writer's `close()` does.
    pub async fn close(&self) -> Result<(), Error> {
        self.finish(true).await
    }

    /// The stored name of the stream the writer writes.
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    /// Stores what is buffered and gives up the writer without closing the
    /// stream, as the Workflow SDK's server writable does when its source
    /// fails: a store that fails is dropped, since the writer is failing.
    pub(crate) async fn abort(&self) {
        let _ = self.flush().await;
        {
            let mut state = self.inner.state();
            if state.closed {
                return;
            }
            state.closed = true;
        }
        let _ = timed(self.inner.session.lock().await.dispose()).await;
    }

    /// Has the writer close its stream, not only itself, when the step that
    /// opened it returns.
    pub(crate) fn end_stream_on_return(&self) {
        self.inner.ends_stream.store(true, Ordering::Relaxed);
    }

    async fn finish(&self, close_stream: bool) -> Result<(), Error> {
        if self.inner.state().closed {
            return Ok(());
        }
        let flushed = self.flush().await;
        {
            let mut state = self.inner.state();
            if state.closed {
                return Ok(());
            }
            state.closed = true;
        }
        let mut session = self.inner.session.lock().await;
        let ended = match flushed {
            Err(error) => {
                let _ = timed(session.dispose()).await;
                return Err(error);
            }
            Ok(()) if close_stream => {
                let started = SystemTime::now();
                let clock = Instant::now();
                let closed = timed(session.close()).await;
                if closed.is_ok() {
                    stream_span(
                        "workflow.stream.close",
                        started,
                        &self.inner.run_id.0,
                        &self.inner.name,
                        &[
                            ("workflow.stream.operation", SpanValue::Text("close")),
                            (
                                "workflow.stream.close.rpc_ms",
                                SpanValue::Int(clock.elapsed().as_millis() as i64),
                            ),
                        ],
                    );
                }
                closed
            }
            Ok(()) => timed(session.release()).await,
        };
        ended.map_err(crate::client::world_failure)
    }

    /// Waits until `done` holds or a store fails.
    async fn wait(&self, done: impl Fn(&State) -> bool) -> Result<(), Error> {
        loop {
            let changed = self.inner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = self.inner.state();
                if let Some(error) = &state.error {
                    return Err(error.clone());
                }
                if done(&state) {
                    return Ok(());
                }
            }
            changed.await;
        }
    }
}

impl Inner {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// How many of the pending chunks to store next.
fn batch(pending: &VecDeque<(Vec<u8>, SystemTime)>, limits: StreamLimits) -> usize {
    let mut bytes = 0;
    pending
        .iter()
        .take(limits.batch_chunks)
        .enumerate()
        .take_while(|(index, (chunk, _))| {
            bytes += chunk.len();
            *index == 0 || bytes <= limits.batch_bytes
        })
        .count()
}

/// Stores buffered chunks until none remain or a store fails, recording a
/// `workflow.stream.flush` span for each store.
async fn store(inner: Arc<Inner>) {
    loop {
        let (chunks, buffered): (Vec<Vec<u8>>, SystemTime) = {
            let mut state = inner.state();
            if state.pending.is_empty() || state.error.is_some() {
                state.storing = false;
                break;
            }
            let count = batch(&state.pending, inner.limits);
            let buffered = state.pending[0].1;
            let chunks = state
                .pending
                .drain(..count)
                .map(|(chunk, _)| chunk)
                .collect();
            (chunks, buffered)
        };
        let count = chunks.len();
        let bytes: usize = chunks.iter().map(Vec::len).sum();
        let dispatched = SystemTime::now();
        let clock = Instant::now();
        let stored = {
            let mut session = inner.session.lock().await;
            timed(session.write(chunks.into_iter().map(Payload::from).collect())).await
        };
        if stored.is_ok() {
            let dwell = dispatched
                .duration_since(buffered)
                .unwrap_or_default()
                .as_millis() as i64;
            stream_span(
                "workflow.stream.flush",
                buffered,
                &inner.run_id.0,
                &inner.name,
                &[
                    ("workflow.stream.operation", SpanValue::Text("flush")),
                    (
                        "workflow.stream.flush.buffer_dwell_ms",
                        SpanValue::Int(dwell),
                    ),
                    ("workflow.stream.flush.chunks", SpanValue::Int(count as i64)),
                    ("workflow.stream.flush.bytes", SpanValue::Int(bytes as i64)),
                    (
                        "workflow.stream.write.chunk_rtt",
                        SpanValue::Int(clock.elapsed().as_millis() as i64),
                    ),
                ],
            );
        }
        {
            let mut state = inner.state();
            state.unstored -= count;
            state.unstored_bytes -= bytes;
            if let Err(error) = stored {
                state.error = Some(crate::client::world_failure(error));
                state.pending.clear();
                state.unstored = 0;
                state.unstored_bytes = 0;
            }
        }
        inner.changed.notify_waiters();
    }
    inner.changed.notify_waiters();
}

/// Bounds a store by [`STORE_TIMEOUT`].
async fn timed(
    call: impl std::future::Future<Output = Result<(), WorldError>>,
) -> Result<(), WorldError> {
    tokio::time::timeout(STORE_TIMEOUT, call)
        .await
        .unwrap_or_else(|_| {
            Err(crate::worlds::world_error(
                workflow_sdk_rs_core::protocol::world::WorldErrorCode::DeadlineExceeded,
                "storing stream chunks timed out",
            ))
        })
}

/// Returns `bytes` behind its big-endian u32 length, as a stream frame.
pub(crate) fn frame(bytes: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(4 + bytes.len());
    frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    frame.extend_from_slice(bytes);
    frame
}

/// Bytes that encode as a `Uint8Array`.
struct Bytes(Vec<u8>);

impl Serialize for Bytes {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

/// How long a step waits for its writers' chunks to be stored when it
/// returns, unless `WORKFLOW_STEP_STREAM_DRAIN_TIMEOUT_MS` sets it, as the
/// Workflow SDK's `STEP_STREAM_DRAIN_TIMEOUT_MS`.
const STEP_STREAM_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

/// Closes or releases the writers a step attempt opened, as [`close_all`],
/// within the drain timeout, as the Workflow SDK's
/// `settleReleasedStepStreams`: past it, it fails with the SDK's
/// `WorkflowRuntimeError`.
pub(crate) async fn drain(writers: Vec<StreamWriter>) -> Result<(), Error> {
    if writers.is_empty() {
        return Ok(());
    }
    let timeout = drain_timeout();
    match tokio::time::timeout(timeout, close_all(writers)).await {
        Ok(closed) => closed,
        Err(_) => Err(Error::named(
            "WorkflowRuntimeError",
            format!(
                "Timed out draining step stream writes after {}ms",
                timeout.as_millis()
            ),
        )),
    }
}

/// The drain timeout `WORKFLOW_STEP_STREAM_DRAIN_TIMEOUT_MS` sets, an
/// integer of at least 1 millisecond, read as the SDK's `envNumber` reads
/// it, else [`STEP_STREAM_DRAIN_TIMEOUT`].
fn drain_timeout() -> Duration {
    std::env::var("WORKFLOW_STEP_STREAM_DRAIN_TIMEOUT_MS")
        .ok()
        .and_then(|raw| raw.trim().parse::<f64>().ok())
        .filter(|ms| ms.is_finite() && ms.fract() == 0.0)
        .map_or(STEP_STREAM_DRAIN_TIMEOUT, |ms| {
            Duration::from_millis(ms.clamp(1.0, u64::MAX as f64) as u64)
        })
}

/// Closes the writers a step opened that are still open, once it returns:
/// the streams of those that end their stream on return, and otherwise
/// only the writers.
async fn close_all(writers: Vec<StreamWriter>) -> Result<(), Error> {
    let mut first = None;
    for writer in writers {
        let closed = if writer.inner.ends_stream.load(Ordering::Relaxed) {
            writer.close().await
        } else {
            writer.release_lock().await
        };
        if let Err(error) = closed {
            first.get_or_insert(error);
        }
    }
    first.map_or(Ok(()), Err)
}

/// A marker that keeps `T` in a handle without owning one.
pub(crate) type Marker<T> = PhantomData<fn() -> T>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worlds::BoxFuture;
    use tokio::sync::Semaphore;

    /// The first byte and size of each chunk of each batch stored.
    type Batches = Arc<Mutex<Vec<Vec<(u8, usize)>>>>;

    /// A write session whose writes each wait for a permit.
    struct Held(Arc<Semaphore>, Batches);

    impl StreamWriteSession for Held {
        fn write(&mut self, chunks: Vec<Payload>) -> BoxFuture<'_, Result<(), WorldError>> {
            let batch = chunks.iter().map(|chunk| (chunk.0[0], chunk.0.len()));
            self.1.lock().unwrap().push(batch.collect());
            Box::pin(async {
                self.0.acquire().await.unwrap().forget();
                Ok(())
            })
        }
        fn release(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
            Box::pin(std::future::ready(Ok(())))
        }
        fn dispose(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
            Box::pin(std::future::ready(Ok(())))
        }
        fn close(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
            Box::pin(std::future::ready(Ok(())))
        }
    }

    const LIMITS: StreamLimits = StreamLimits {
        buffered_bytes: 1 << 20,
        buffered_chunks: 1000,
        batch_bytes: 1 << 20,
        batch_chunks: 1000,
    };

    fn held(limits: StreamLimits) -> (StreamWriter, Arc<Semaphore>, Batches) {
        let (permits, batches) = (Arc::new(Semaphore::new(0)), Batches::default());
        let writer = StreamWriter {
            inner: Arc::new(Inner {
                key: WriteKey::None,
                run_id: RunId("wrun_1".into()),
                name: "stream".into(),
                session: tokio::sync::Mutex::new(Box::new(Held(permits.clone(), batches.clone()))),
                state: Mutex::new(State::default()),
                limits,
                changed: tokio::sync::Notify::new(),
                ends_stream: AtomicBool::new(false),
            }),
        };
        (writer, permits, batches)
    }

    /// Lets the spawned tasks run until they wait.
    async fn settle() {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn a_store_takes_the_chunks_that_fit_a_batch() {
        for (limits, sizes, want) in [
            (
                StreamLimits {
                    batch_chunks: 2,
                    ..LIMITS
                },
                vec![1, 1, 1, 1],
                vec![vec![1], vec![1, 1], vec![1]],
            ),
            (
                StreamLimits {
                    batch_bytes: 10,
                    ..LIMITS
                },
                vec![1, 4, 6, 1, 20, 3],
                vec![vec![1], vec![4, 6], vec![1], vec![20], vec![3]],
            ),
        ] {
            let (writer, permits, batches) = held(limits);
            for (index, size) in sizes.iter().enumerate() {
                writer.write_raw(vec![index as u8; *size]).await.unwrap();
                settle().await;
            }
            permits.add_permits(want.len());
            writer.flush().await.unwrap();
            let batches = batches.lock().unwrap();
            let stored: Vec<Vec<usize>> = batches
                .iter()
                .map(|batch| batch.iter().map(|(_, size)| *size).collect())
                .collect();
            assert_eq!(stored, want);
            let order: Vec<u8> = batches.iter().flatten().map(|(first, _)| *first).collect();
            assert_eq!(order, (0..sizes.len() as u8).collect::<Vec<_>>());
        }
    }

    #[tokio::test]
    async fn a_write_waits_while_the_buffer_is_full() {
        for limits in [
            StreamLimits {
                buffered_bytes: 30,
                ..LIMITS
            },
            StreamLimits {
                buffered_chunks: 3,
                ..LIMITS
            },
        ] {
            let (writer, permits, _) = held(limits);
            writer.write_raw(vec![0; 10]).await.unwrap();
            writer.write_raw(vec![1; 10]).await.unwrap();
            let third = writer.write_raw(vec![2; 10]);
            tokio::pin!(third);
            tokio::select! {
                biased;
                _ = &mut third => panic!("the write did not wait"),
                () = settle() => {}
            }
            // The chunk being stored counts until its store ends.
            permits.add_permits(1);
            third.await.unwrap();
            permits.add_permits(1);
            writer.flush().await.unwrap();
        }
    }
}
