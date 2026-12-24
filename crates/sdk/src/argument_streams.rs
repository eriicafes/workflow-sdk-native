//! Streams passed in a run's arguments, as the Workflow SDK's `start`
//! takes a `ReadableStream` among them: [`ReadableStream::from_stream`]
//! and [`ReadableStream::from_byte_stream`] make a handle of a source of
//! chunks, and the start that serializes it pipes the source into a new
//! stream of the run once the run is started.
//!
//! A handle made of a source serializes as the SDK's `ReadableStream`
//! value: the name of a new stream, `strm_` and a ULID. Serializing it
//! claims its source for the start whose arguments are being serialized,
//! which pipes it in the background once the start succeeds, and, for a
//! start with a hook, only once its run is admitted. A start that fails or
//! is refused never reads the source.

use std::cell::RefCell;
use std::sync::{Arc, Mutex};

use futures_util::stream::{BoxStream, Stream, StreamExt};
use serde::Serialize;
use workflow_native_core::protocol::ids::RunId;

use crate::devalue::Uint8Array;
use crate::reader::{FRAMED_V1, ReadableStream};
use crate::resume::WriteKey;
use crate::stream::{frame, open_writer};
use crate::worlds::{BoxFuture, World};
use crate::{Error, devalue};

/// A value of a source's, encoded when the pipe writes it, so a stream in
/// it is claimed by the same run.
type Encode = Box<dyn FnOnce() -> Result<String, devalue::Error> + Send>;

/// The chunks of a source.
enum Source {
    /// Values, each written as one payload frame.
    Values(BoxStream<'static, Result<Encode, Error>>),
    /// Bytes, each written as one `framed-v1` frame.
    Bytes(BoxStream<'static, Result<Vec<u8>, Error>>),
}

/// The source of a handle made with [`ReadableStream::from_stream`] or
/// [`ReadableStream::from_byte_stream`], until a start claims it, and how
/// its pipe ended.
pub(crate) struct Pipe {
    source: Mutex<Option<Source>>,
    outcome: tokio::sync::watch::Sender<Option<Outcome>>,
}

/// How a pipe ended.
#[derive(Clone)]
enum Outcome {
    /// The source was written and the stream closed.
    Piped,
    /// The source or a write failed, and the stream was aborted.
    Failed(Error),
    /// The start the handle was passed to failed or was refused, so the
    /// source was never read.
    NotPiped,
}

impl Pipe {
    fn new(source: Source) -> Arc<Pipe> {
        Arc::new(Pipe {
            source: Mutex::new(Some(source)),
            outcome: tokio::sync::watch::channel(None).0,
        })
    }

    fn end(&self, outcome: Outcome) {
        self.outcome.send_replace(Some(outcome));
    }

    /// Waits for the pipe to end.
    pub(crate) async fn wait(&self) -> Result<(), Error> {
        let mut outcome = self.outcome.subscribe();
        let ended = outcome
            .wait_for(Option::is_some)
            .await
            .expect("the pipe holds its sender")
            .clone();
        match ended.expect("the outcome is set") {
            Outcome::Piped => Ok(()),
            Outcome::Failed(error) => Err(error),
            Outcome::NotPiped => Err(Error::new(
                "workflow: the stream was not piped: the start it was passed to failed or was refused",
            )),
        }
    }
}

impl<T> ReadableStream<T> {
    /// Returns a handle of a new object stream that a start pipes `source`
    /// into, for passing a stream in a run's arguments, as the Workflow
    /// SDK's `start` takes a `ReadableStream`:
    ///
    /// ```ignore
    /// let lines = futures::stream::iter(["a", "b"].map(|line| Ok::<_, workflow::Error>(line.to_owned())));
    /// let run = workflow::start(summarize, ReadableStream::from_stream(lines)).await?;
    /// ```
    ///
    /// The workflow receives the handle as a `ReadableStream<T>` and reads
    /// it in a step with [`reader`](Self::reader). Once the start succeeds,
    /// and, with a hook, once its run is admitted, the source's values are
    /// written to the run's stream in the background, encrypted for the run
    /// as [`Run::writer`](crate::Run::writer) encrypts them, and the stream
    /// is closed when the source ends. A source error leaves the stream
    /// open with what was written, as the SDK aborts it, and is logged;
    /// [`piped`](Self::piped) reports how the pipe ended.
    ///
    /// The handle can be passed to one start only, outside workflow code,
    /// whose replays can't read a source. Serializing it anywhere else
    /// fails.
    pub fn from_stream<S, E>(source: S) -> Self
    where
        S: Stream<Item = Result<T, E>> + Send + 'static,
        T: Serialize + Send + 'static,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let values = source.map(|item| match item {
            Ok(value) => Ok(Box::new(move || devalue::to_string(&value)) as Encode),
            Err(error) => Err(source_error(error)),
        });
        ReadableStream::piped_from(None, Pipe::new(Source::Values(values.boxed())))
    }

    /// Waits until the stream of a handle made with
    /// [`from_stream`](Self::from_stream) or
    /// [`from_byte_stream`](ReadableStream::from_byte_stream) is piped: `Ok`
    /// once the source was written and the stream closed, and the source's
    /// or the write's error when the pipe failed. A handle whose start
    /// failed or was refused fails at once, its source unread. Call it on a
    /// clone of the handle passed to the start; it waits until that start
    /// ends. Any other handle is ready at once.
    pub async fn piped(&self) -> Result<(), Error> {
        match self.pipe() {
            Some(pipe) => pipe.wait().await,
            None => Ok(()),
        }
    }
}

impl ReadableStream<Uint8Array> {
    /// Returns a handle of a new byte stream (`type: 'bytes'`) that a start
    /// pipes `source` into, as [`from_stream`](ReadableStream::from_stream)
    /// does for values: each chunk is written as it is, in the `framed-v1`
    /// framing, and read as a [`Uint8Array`]. A byte stream's chunks are
    /// not encrypted, as the Workflow SDK writes them.
    pub fn from_byte_stream<S, B, E>(source: S) -> Self
    where
        S: Stream<Item = Result<B, E>> + Send + 'static,
        B: Into<Vec<u8>>,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let bytes = source.map(|item| item.map(Into::into).map_err(source_error));
        ReadableStream::piped_from(Some(FRAMED_V1), Pipe::new(Source::Bytes(bytes.boxed())))
    }
}

fn source_error(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    let error: Box<dyn std::error::Error + Send + Sync> = error.into();
    Error::from_dyn(error.as_ref())
}

thread_local! {
    /// The sources claimed by the arguments being serialized for a start.
    static CLAIMED: RefCell<Option<Vec<Claimed>>> = const { RefCell::new(None) };
}

/// A source a start's arguments claimed, under the name of its stream.
pub(crate) struct Claimed {
    name: String,
    pipe: Arc<Pipe>,
    source: Option<Source>,
}

impl Drop for Claimed {
    fn drop(&mut self) {
        if self.source.is_some() {
            self.pipe.end(Outcome::NotPiped);
        }
    }
}

/// The sources a start's arguments claimed, piped into the run once it is
/// started. Dropped unpiped, each reports it was not piped.
#[derive(Default)]
pub(crate) struct ArgumentStreams(Vec<Claimed>);

/// Runs `serialize`, collecting the sources of the handles it serializes.
pub(crate) fn collect<R>(serialize: impl FnOnce() -> R) -> (R, ArgumentStreams) {
    let outer = CLAIMED.with(|claimed| claimed.replace(Some(Vec::new())));
    let serialized = serialize();
    let claimed = CLAIMED.with(|claimed| claimed.replace(outer));
    (serialized, ArgumentStreams(claimed.unwrap_or_default()))
}

/// Claims `pipe`'s source for the start whose arguments are being
/// serialized, as the stream `name`.
pub(crate) fn claim(name: &str, pipe: &Arc<Pipe>) -> Result<(), String> {
    CLAIMED.with(|claimed| {
        let mut claimed = claimed.borrow_mut();
        let Some(claimed) = claimed.as_mut() else {
            return Err("a ReadableStream made from a source is passed only in the arguments of a start outside workflow code".to_owned());
        };
        if claimed.iter().any(|other| Arc::ptr_eq(&other.pipe, pipe)) {
            return Ok(());
        }
        let source = pipe
            .source
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .ok_or("a ReadableStream made from a source is passed to one start only")?;
        claimed.push(Claimed {
            name: name.to_owned(),
            pipe: pipe.clone(),
            source: Some(source),
        });
        Ok(())
    })
}

impl ArgumentStreams {
    /// Pipes each source into its stream of run `run_id` in the
    /// background, writing values with `key`. A pipe that fails aborts its
    /// stream and logs a warning.
    pub(crate) fn spawn(self, world: &Arc<dyn World>, run_id: &RunId, key: &WriteKey) {
        for mut claimed in self.0 {
            let Some(source) = claimed.source.take() else {
                continue;
            };
            let pipe = claimed.pipe.clone();
            let name = std::mem::take(&mut claimed.name);
            let run_id = run_id.clone();
            let piping = pipe_into(
                world.clone(),
                run_id.clone(),
                name.clone(),
                source,
                key.clone(),
            );
            tokio::spawn(async move {
                match piping.await {
                    Ok(()) => pipe.end(Outcome::Piped),
                    Err(error) => {
                        tracing::warn!(
                            workflow_run_id = %run_id.0,
                            stream = %name,
                            error = %error,
                            "Background flush of workflow argument streams failed"
                        );
                        pipe.end(Outcome::Failed(error));
                    }
                }
            });
        }
    }
}

/// Writes `source` to run `run_id`'s stream `name` and closes it, or, when
/// the source or a write fails, stores what was written and aborts.
fn pipe_into(
    world: Arc<dyn World>,
    run_id: RunId,
    name: String,
    source: Source,
    key: WriteKey,
) -> BoxFuture<'static, Result<(), Error>> {
    Box::pin(async move {
        let writer = open_writer(world.clone(), run_id.clone(), name, key.clone()).await?;
        let written = async {
            match source {
                Source::Values(mut values) => {
                    while let Some(encode) = values.next().await {
                        let (text, nested) = collect(encode?);
                        nested.spawn(&world, &run_id, &key);
                        writer.write_encoded(&text?).await?;
                    }
                }
                Source::Bytes(mut chunks) => {
                    while let Some(chunk) = chunks.next().await {
                        writer.write_raw(frame(&chunk?)).await?;
                    }
                }
            }
            Ok::<_, Error>(())
        }
        .await;
        match written {
            Ok(()) => writer.close_stream().await,
            Err(error) => {
                writer.abort().await;
                Err(error)
            }
        }
    })
}
