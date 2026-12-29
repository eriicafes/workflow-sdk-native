//! The stream conformance cases, those of the Workflow SDK's
//! `streams-conformance.ts`.

use std::future::Future;
use std::time::Duration;

use tokio::sync::watch;
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::time::Millis;
use workflow_sdk_rs_core::protocol::world::{StreamsWriteMultiInput, WorldErrorCode};

use super::Failures;
use crate::client::ulid;
use crate::worlds::{
    StreamInfoResponse, StreamWriteSession, StreamsCloseInput, StreamsCreateWriteSessionInput,
    StreamsGetChunksInput, StreamsGetInfoInput, StreamsListInput, World,
};

/// How long a case may take.
const CASE_TIMEOUT: Duration = Duration::from_secs(20);

/// How long a case lets a reader wait before it writes for it.
const PAUSE: Duration = Duration::from_millis(50);

type Checked<T = ()> = Result<T, String>;

/// Checks that a World's streams number, page, follow and close as those of
/// the Workflow SDK's Worlds do. The streams it writes belong to runs that
/// the World does not store, as a health check's answer does. It needs a
/// Tokio runtime whose time is not paused.
pub async fn world_streams(world: &dyn World) -> Result<(), Failures> {
    let mut messages = Vec::new();
    let mut check = |name: &str, result: Result<Checked, tokio::time::error::Elapsed>| {
        let result = result.unwrap_or_else(|_| Err(format!("did not end in {CASE_TIMEOUT:?}")));
        if let Err(message) = result {
            messages.push(format!("{name}: {message}"));
        }
    };
    macro_rules! cases {
        ($($name:literal => $case:ident,)*) => {
            $(check($name, bounded($case(Stream::new(world))).await);)*
        };
    }
    cases! {
        "a stream that was never written has no tail" => unwritten,
        "chunks are numbered and read back in order" => numbered,
        "a stream closed without chunks is empty" => closed_empty,
        "a closed stream is read from any index" => closed_from_any_index,
        "a negative index on an open stream is resolved when the read starts" => negative_live,
        "a live read gets later chunks and ends when the stream closes" => live,
        "a live read from an index past the tail waits for it" => live_past_tail,
        "a stream is read a page at a time" => pages,
        "concurrent writers share one numbering" => concurrent_writers,
        "a second close and a late write change nothing" => after_close,
        "a run's streams are listed" => lists,
        "dropping a live read leaves the stream alone" => dropped_read,
        "a write sent again stores nothing twice" => deduplicated,
    }
    if messages.is_empty() {
        Ok(())
    } else {
        Err(Failures { messages })
    }
}

async fn bounded<T>(case: impl Future<Output = T>) -> Result<T, tokio::time::error::Elapsed> {
    tokio::time::timeout(CASE_TIMEOUT, case).await
}

fn expect<T: PartialEq + std::fmt::Debug>(what: &str, got: T, want: T) -> Checked {
    if got == want {
        return Ok(());
    }
    Err(format!("{what}: got {got:?}, want {want:?}"))
}

/// The texts of chunks `range`.
fn texts(range: std::ops::Range<usize>) -> Vec<String> {
    range.map(|index| format!("chunk {index}")).collect()
}

/// A stream of a run of its own.
struct Stream<'a> {
    world: &'a dyn World,
    stream: StreamsCloseInput,
}

impl<'a> Stream<'a> {
    fn new(world: &'a dyn World) -> Self {
        let id = ulid();
        Stream {
            world,
            stream: StreamsCloseInput {
                run_id: RunId(format!("wrun_{id}")),
                name: format!("strm_{id}_user"),
            },
        }
    }

    /// Another stream of the same run.
    fn sibling(&self, suffix: &str) -> Self {
        Stream {
            world: self.world,
            stream: StreamsCloseInput {
                run_id: self.stream.run_id.clone(),
                name: format!("{}_{suffix}", self.stream.name),
            },
        }
    }

    async fn write(&self, chunks: &[String]) -> Checked {
        let input = StreamsWriteMultiInput {
            run_id: self.stream.run_id.clone(),
            name: self.stream.name.clone(),
            chunks: chunks
                .iter()
                .map(|chunk| Payload::from(chunk.clone().into_bytes()))
                .collect(),
        };
        self.world
            .streams()
            .write_multi(input)
            .await
            .map_err(|error| format!("write: {}", error.message))
    }

    async fn close(&self) -> Checked {
        self.world
            .streams()
            .close(self.stream.clone())
            .await
            .map_err(|error| format!("close: {}", error.message))
    }

    async fn expect_info(&self, tail_index: i64, done: bool) -> Checked {
        let info = self
            .world
            .streams()
            .get_info(StreamsGetInfoInput {
                run_id: self.stream.run_id.clone(),
                name: self.stream.name.clone(),
            })
            .await
            .map_err(|error| format!("get_info: {}", error.message))?;
        expect(
            "the stream's info",
            info,
            StreamInfoResponse { tail_index, done },
        )
    }

    /// Reads from `start_index` until the stream is done, `limit` chunks at
    /// a time, and checks that the chunks are numbered without a gap. It
    /// tells `count` how many it has.
    async fn follow(
        &self,
        start_index: i64,
        limit: Option<u32>,
        count: Option<&watch::Sender<usize>>,
    ) -> Checked<Vec<String>> {
        let mut read = Vec::new();
        let mut next = u64::try_from(start_index).ok();
        let mut cursor = None;
        loop {
            let input = StreamsGetChunksInput {
                run_id: self.stream.run_id.clone(),
                name: self.stream.name.clone(),
                // Without a cursor, the read goes on from the next index.
                start_index: cursor
                    .is_none()
                    .then(|| next.map_or(start_index, |next| next as i64)),
                cursor: cursor.clone(),
                limit,
                wait: Some(Millis(1000)),
            };
            let page = self
                .world
                .streams()
                .get_chunks(input)
                .await
                .map_err(|error| format!("get_chunks: {}", error.message))?;
            if limit.is_some_and(|limit| page.data.len() > limit as usize) {
                return Err(format!("a page has {} chunks", page.data.len()));
            }
            let idle = page.data.is_empty();
            for chunk in page.data {
                if next.is_some_and(|next| next != chunk.index) {
                    return Err(format!("got chunk {}, want {next:?}", chunk.index));
                }
                next = Some(chunk.index + 1);
                read.push(String::from_utf8_lossy(chunk.data.as_bytes()).into_owned());
            }
            if let Some(count) = count {
                count.send_replace(read.len());
            }
            if page.done && !page.has_more {
                return Ok(read);
            }
            cursor = page.cursor.filter(|cursor| !cursor.is_empty());
            if idle {
                // A World that cannot wait answers at once.
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }

    async fn read(&self, start_index: i64) -> Checked<Vec<String>> {
        self.follow(start_index, None, None).await
    }

    /// Follows the stream from `start_index` while `act` runs, which can
    /// wait for how many chunks the reader has.
    async fn while_reading<F: Future<Output = Checked>>(
        &self,
        start_index: i64,
        act: impl FnOnce(watch::Receiver<usize>) -> F,
    ) -> Checked<Vec<String>> {
        let (count, counted) = watch::channel(0);
        let (read, acted) =
            tokio::join!(self.follow(start_index, None, Some(&count)), act(counted));
        acted?;
        read
    }
}

/// Waits until a reader has `count` chunks.
async fn reached(counted: &mut watch::Receiver<usize>, count: usize) -> Checked {
    counted
        .wait_for(|have| *have >= count)
        .await
        .map(drop)
        .map_err(|_| "the reader ended".to_owned())
}

async fn unwritten(stream: Stream<'_>) -> Checked {
    stream.expect_info(-1, false).await
}

async fn numbered(stream: Stream<'_>) -> Checked {
    stream.write(&texts(0..1)).await?;
    stream.expect_info(0, false).await?;
    stream.write(&texts(1..4)).await?;
    stream.expect_info(3, false).await?;
    stream.close().await?;
    stream.expect_info(3, true).await?;
    expect("the chunks", stream.read(0).await?, texts(0..4))
}

async fn closed_empty(stream: Stream<'_>) -> Checked {
    stream.close().await?;
    stream.expect_info(-1, true).await?;
    expect("the chunks", stream.read(0).await?, vec![])
}

async fn closed_from_any_index(stream: Stream<'_>) -> Checked {
    stream.write(&texts(0..5)).await?;
    stream.close().await?;
    for (start, first) in [
        (0, 0),
        (1, 1),
        (3, 3),
        (4, 4),
        (5, 5),
        (7, 5),
        (-2, 3),
        (-5, 0),
        (-50, 0),
    ] {
        let read = stream.read(start).await?;
        expect(&format!("the chunks from {start}"), read, texts(first..5))?;
    }
    Ok(())
}

async fn negative_live(stream: Stream<'_>) -> Checked {
    stream.write(&texts(0..3)).await?;
    let read = stream
        .while_reading(-1, async |mut counted| {
            reached(&mut counted, 1).await?;
            stream.write(&texts(3..5)).await?;
            stream.close().await
        })
        .await?;
    expect("the chunks from -1", read, texts(2..5))
}

async fn live(stream: Stream<'_>) -> Checked {
    let read = stream
        .while_reading(0, async |mut counted| {
            tokio::time::sleep(PAUSE).await;
            for index in 0..4 {
                stream.write(&texts(index..index + 1)).await?;
                // Delivered while the stream is still open.
                reached(&mut counted, index + 1).await?;
            }
            stream.close().await
        })
        .await?;
    expect("the chunks", read, texts(0..4))
}

async fn live_past_tail(stream: Stream<'_>) -> Checked {
    stream.write(&texts(0..1)).await?;
    let read = stream
        .while_reading(3, async |mut counted| {
            tokio::time::sleep(PAUSE).await;
            for index in 1..5 {
                stream.write(&texts(index..index + 1)).await?;
            }
            reached(&mut counted, 2).await?;
            stream.close().await
        })
        .await?;
    expect("the chunks from 3", read, texts(3..5))
}

async fn pages(stream: Stream<'_>) -> Checked {
    stream.write(&texts(0..25)).await?;
    stream.close().await?;
    let read = stream.follow(0, Some(10), None).await?;
    expect("the chunks", read, texts(0..25))
}

async fn concurrent_writers(stream: Stream<'_>) -> Checked {
    const PER_WRITER: usize = 20;
    let named = |writer: &str| -> Vec<String> {
        (0..PER_WRITER)
            .map(|index| format!("{writer} {index}"))
            .collect()
    };
    let write = async |writer: &str| -> Checked {
        for chunk in named(writer) {
            stream.write(&[chunk]).await?;
        }
        Ok(())
    };
    let live = stream
        .while_reading(0, async |_| {
            let (a, b) = tokio::join!(write("a"), write("b"));
            a.and(b)?;
            stream.close().await
        })
        .await?;
    let tail = 2 * PER_WRITER as i64 - 1;
    stream.expect_info(tail, true).await?;
    for writer in ["a", "b"] {
        let own = live.iter().filter(|chunk| chunk.starts_with(writer));
        let own: Vec<String> = own.cloned().collect();
        expect("a writer's chunks", own, named(writer))?;
    }
    expect("a later read", stream.read(0).await?, live.clone())?;
    let resumed = stream.read(15).await?;
    expect("a resumed read", resumed, live[15..].to_vec())
}

async fn after_close(stream: Stream<'_>) -> Checked {
    stream.write(&texts(0..2)).await?;
    stream.close().await?;
    stream.close().await?;
    let late = StreamsWriteMultiInput {
        run_id: stream.stream.run_id.clone(),
        name: stream.stream.name.clone(),
        chunks: vec![Payload::from(b"late".to_vec())],
    };
    // A World drops the write or refuses it.
    if let Err(error) = stream.world.streams().write_multi(late).await
        && error.code != WorldErrorCode::Conflict
    {
        return Err(format!("a late write: {}", error.message));
    }
    stream.expect_info(1, true).await?;
    expect("the chunks", stream.read(0).await?, texts(0..2))
}

async fn lists(stream: Stream<'_>) -> Checked {
    let closed = stream.sibling("closed");
    let other = Stream::new(stream.world);
    stream.write(&texts(0..2)).await?;
    closed.close().await?;
    other.write(&texts(0..1)).await?;
    let run = StreamsListInput {
        run_id: stream.stream.run_id.clone(),
    };
    let mut names = stream
        .world
        .streams()
        .list(run)
        .await
        .map_err(|error| format!("list: {}", error.message))?;
    names.sort();
    let want = vec![stream.stream.name.clone(), closed.stream.name.clone()];
    expect("the run's streams", names, want)
}

async fn dropped_read(stream: Stream<'_>) -> Checked {
    stream.write(&texts(0..1)).await?;
    let read = stream
        .while_reading(0, async |mut counted| {
            let dropped = tokio::time::timeout(PAUSE, stream.read(1)).await;
            if dropped.is_ok() {
                return Err("a read of an open stream ended".to_owned());
            }
            stream.write(&texts(1..2)).await?;
            reached(&mut counted, 2).await?;
            stream.close().await
        })
        .await?;
    expect("another reader's chunks", read, texts(0..2))?;
    expect("the chunks", stream.read(0).await?, texts(0..2))
}

/// Skipped on a World whose write sessions are no
/// [`StreamWriteDeduper`](crate::worlds::StreamWriteDeduper).
async fn deduplicated(stream: Stream<'_>) -> Checked {
    let other = stream.sibling("other");
    let (first, second) = (format!("wrtr_{}", ulid()), format!("wrtr_{}", ulid()));
    if !dedupes(&stream, &first).await? {
        return Ok(());
    }
    let write = async |stream: &Stream<'_>, writer: &str, chunk_seq, chunks: &[&str], duplicate| {
        let got = write_dedupe(stream, writer, chunk_seq, chunks).await?;
        expect(&format!("a duplicate of {chunks:?}"), got, duplicate)
    };
    write(&stream, &first, 0, &["a", "b"], false).await?;
    write(&stream, &first, 0, &["a", "b"], true).await?;
    // Each writer has its own positions, in each stream.
    write(&stream, &second, 0, &["c"], false).await?;
    write(&other, &first, 0, &["x"], false).await?;
    // Only the chunks past those stored are appended.
    write(&stream, &first, 1, &["b", "d"], false).await?;
    write(&stream, &first, 0, &["a", "b"], true).await?;
    write(&stream, &first, 3, &["e"], false).await?;
    write(&stream, &first, 4, &[], false).await?;
    // The same write sent many times at once is stored once.
    let sends = (0..8).map(|_| write_dedupe(&stream, &second, 1, &["f"]));
    let sent: Vec<bool> = futures_util::future::try_join_all(sends).await?;
    let stored = sent.iter().filter(|duplicate| !**duplicate).count();
    expect("the writes that were stored", stored, 1)?;
    stream.close().await?;
    other.close().await?;
    write(&stream, &first, 4, &["late"], false).await?;
    let want = ["a", "b", "c", "d", "e", "f"].map(str::to_owned).to_vec();
    expect("the chunks", stream.read(0).await?, want)?;
    expect(
        "the other stream's chunks",
        other.read(0).await?,
        vec!["x".to_owned()],
    )
}

async fn dedupes(stream: &Stream<'_>, writer_id: &str) -> Checked<bool> {
    let session = open_session(stream, writer_id).await?;
    Ok(session.is_some_and(|mut session| session.deduper().is_some()))
}

/// Writes in a session of its own, as a server does for a write sent again.
async fn write_dedupe(
    stream: &Stream<'_>,
    writer_id: &str,
    chunk_seq: usize,
    chunks: &[&str],
) -> Checked<bool> {
    let mut session = open_session(stream, writer_id).await?.ok_or("no session")?;
    let chunks = chunks
        .iter()
        .map(|chunk| Payload::from(chunk.as_bytes().to_vec()));
    session
        .deduper()
        .ok_or("the session is no deduper")?
        .write_dedupe(chunk_seq, chunks.collect())
        .await
        .map_err(|error| format!("write_dedupe: {}", error.message))
}

async fn open_session(
    stream: &Stream<'_>,
    writer_id: &str,
) -> Checked<Option<Box<dyn StreamWriteSession>>> {
    let input = StreamsCreateWriteSessionInput {
        run_id: stream.stream.run_id.clone(),
        name: stream.stream.name.clone(),
        writer_id: writer_id.to_owned(),
    };
    stream
        .world
        .streams()
        .create_write_session(input)
        .await
        .map_err(|error| format!("create_stream_write_session: {}", error.message))
}
