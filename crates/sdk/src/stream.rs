//! Stream writers of step code.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Serialize;
use workflow_native_core::envelope::{Compression, Encryption, RunKeys};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::world::WorldError;

use crate::Error;
use crate::client::{Client, wrap_compressed};
use crate::worlds::{StreamWriteSession, StreamsCreateWriteSessionInput, create_write_session};

/// How many bytes a writer buffers before a write waits.
const BUFFER_BYTES: usize = 1 << 20;

/// The most chunks a writer stores at once.
const CHUNKS_PER_STORE: usize = 1000;

/// How long one store of buffered chunks may take.
const STORE_TIMEOUT: Duration = Duration::from_secs(60);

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
    let Some(step) = crate::step::scope() else {
        if crate::executor::in_workflow() {
            return Err(Error::new(
                "workflow::step::writer is called in workflow code; write streams from a step",
            ));
        }
        return Err(Error::new("workflow::step::writer is called outside a run"));
    };
    let run = &step.invocation.run;
    let keys = Client::from_arc(step.world.clone())
        .run_keys(&run.run_id, &run.deployment_id)
        .await?;
    let input = StreamsCreateWriteSessionInput {
        run_id: run.run_id.clone(),
        name: user_stream_name(&run.run_id, name),
        writer_id: format!("wrtr_{}", crate::client::ulid()),
    };
    let session = create_write_session(step.world.clone(), input)
        .await
        .map_err(crate::client::world_failure)?;
    let writer = StreamWriter {
        inner: Arc::new(Inner {
            keys,
            session: tokio::sync::Mutex::new(session),
            state: Mutex::new(State::default()),
            changed: tokio::sync::Notify::new(),
        }),
    };
    step.writers
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(writer.clone());
    Ok(writer)
}

/// The stored name of a run's user stream `name`, as the Workflow SDK
/// names it: the run's ID with `strm_` for `wrun_`, then `_user`, then `_`
/// and the name in unpadded URL-safe base64 for a named stream.
pub(crate) fn user_stream_name(run_id: &RunId, name: &str) -> String {
    let stored = format!("{}_user", run_id.0.replacen("wrun_", "strm_", 1));
    if name.is_empty() {
        stored
    } else {
        format!("{stored}_{}", URL_SAFE_NO_PAD.encode(name))
    }
}

/// Writes a run's stream. Writers of a stream do not wait for each other:
/// each writer's chunks stay in order, and different writers' chunks
/// interleave.
///
/// Each write is one chunk. A write returns once the chunk is buffered, and
/// the writer stores buffered chunks together in the background, so a
/// failed store is reported by a later write, [`flush`](Self::flush),
/// [`close`](Self::close) or [`close_stream`](Self::close_stream). Clones
/// write through the same writer.
#[derive(Clone)]
pub struct StreamWriter {
    inner: Arc<Inner>,
}

struct Inner {
    keys: Option<RunKeys>,
    session: tokio::sync::Mutex<Box<dyn StreamWriteSession>>,
    state: Mutex<State>,
    /// Notified when a store ends or fails.
    changed: tokio::sync::Notify,
}

#[derive(Default)]
struct State {
    pending: VecDeque<Vec<u8>>,
    pending_bytes: usize,
    storing: bool,
    error: Option<String>,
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
        let text = crate::devalue::to_string(value)?;
        let encryption = self
            .inner
            .keys
            .as_ref()
            .map_or(Encryption::None, Encryption::Run);
        // Stream frames are never compressed.
        let Payload(payload) = wrap_compressed(&text, Compression::None, encryption);
        let mut frame = Vec::with_capacity(4 + payload.len());
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(&payload);
        {
            let mut state = self.inner.state();
            if state.closed {
                return Err(Error::new("workflow: stream writer is closed"));
            }
            if let Some(error) = &state.error {
                return Err(Error::new(error.clone()));
            }
            state.pending_bytes += frame.len();
            state.pending.push_back(frame);
            if !state.storing {
                state.storing = true;
                tokio::spawn(store(self.inner.clone()));
            }
        }
        self.wait(|state| state.pending_bytes <= BUFFER_BYTES).await
    }

    /// Waits until every buffered chunk is stored.
    pub async fn flush(&self) -> Result<(), Error> {
        self.wait(|state| !state.storing && state.pending.is_empty())
            .await
    }

    /// Stores what is buffered and gives up the writer, leaving the stream
    /// open for other writers. Later calls do nothing.
    pub async fn close(&self) -> Result<(), Error> {
        self.finish(false).await
    }

    /// Stores what is buffered, then closes the stream for every writer and
    /// gives up this one.
    pub async fn close_stream(&self) -> Result<(), Error> {
        self.finish(true).await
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
            Ok(()) if close_stream => timed(session.close()).await,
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
                    return Err(Error::new(error.clone()));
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

/// Stores buffered chunks until none remain or a store fails.
async fn store(inner: Arc<Inner>) {
    loop {
        let chunks: Vec<Vec<u8>> = {
            let mut state = inner.state();
            if state.pending.is_empty() || state.error.is_some() {
                state.storing = false;
                break;
            }
            let count = state.pending.len().min(CHUNKS_PER_STORE);
            state.pending.drain(..count).collect()
        };
        let bytes: usize = chunks.iter().map(Vec::len).sum();
        let stored = {
            let mut session = inner.session.lock().await;
            timed(session.write(chunks.into_iter().map(Payload::from).collect())).await
        };
        {
            let mut state = inner.state();
            state.pending_bytes -= bytes;
            if let Err(error) = stored {
                state.error = Some(crate::client::world_failure(error).to_string());
                state.pending.clear();
                state.pending_bytes = 0;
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
                workflow_native_core::protocol::world::WorldErrorCode::DeadlineExceeded,
                "workflow: storing stream chunks timed out",
            ))
        })
}

/// Bytes that encode as a `Uint8Array`.
struct Bytes(Vec<u8>);

impl Serialize for Bytes {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

/// Closes the writers a step opened that are still open, once it returns.
pub(crate) async fn close_all(writers: Vec<StreamWriter>) -> Result<(), Error> {
    let mut first = None;
    for writer in writers {
        if let Err(error) = writer.close().await {
            first.get_or_insert(error);
        }
    }
    first.map_or(Ok(()), Err)
}
