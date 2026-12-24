//! Stream readers and writers: a run's streams read from outside it and
//! from its steps, written from outside it, and streams passed between
//! workflow code and steps as values.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::time::Duration;

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use workflow::devalue::Uint8Array;
use workflow::worlds::local::LocalWorld;
use workflow::worlds::{StreamRef, StreamsWriteMultiInput, World};
use workflow::{Client, ReadableStream, ReaderOptions, Registry, WritableStream, step, workflow};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Tick {
    n: u32,
}

/// Writes `count` ticks to the stream `ticks`, `delay_ms` apart, then
/// closes it.
#[step]
async fn tick(count: u32, delay_ms: u64) -> Result<(), workflow::Error> {
    let ticks = workflow::step::writer("ticks").await?;
    for n in 0..count {
        ticks.write_value(&Tick { n }).await?;
        ticks.flush().await?;
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
    ticks.close_stream().await
}

#[workflow]
async fn ticking(count: u32, delay_ms: u64) -> Result<(), workflow::Error> {
    tick(count, delay_ms).await
}

/// Sums the numbers written to the run's stream `input` until it closes.
#[step]
async fn sum_input() -> Result<u32, workflow::Error> {
    let mut input = workflow::step::reader::<u32>(ReaderOptions::namespace("input"))?;
    let mut total = 0;
    while let Some(value) = input.next().await? {
        total += value;
    }
    Ok(total)
}

#[workflow]
async fn sums_input() -> Result<u32, workflow::Error> {
    sum_input().await
}

/// Writes 1 to `count` to a new stream and returns its handle.
#[step]
async fn produce(count: u32) -> Result<ReadableStream<u32>, workflow::Error> {
    let (writer, readable) = workflow::step::readable_stream::<u32>().await?;
    for value in 1..=count {
        writer.write_value(&value).await?;
    }
    // The step's return closes the stream.
    Ok(readable)
}

/// Writes the running totals of `numbers` to `totals` and returns the sum.
#[step]
async fn running_totals(
    numbers: ReadableStream<u32>,
    totals: WritableStream,
) -> Result<u32, workflow::Error> {
    let mut numbers = numbers.reader()?;
    let totals = totals.writer().await?;
    let mut total = 0;
    while let Some(value) = numbers.next().await? {
        total += value;
        totals.write_value(&total).await?;
    }
    totals.close_stream().await?;
    Ok(total)
}

#[workflow]
async fn pipes(count: u32) -> Result<(u32, ReadableStream<u32>), workflow::Error> {
    let numbers = produce(count).await?;
    let totals = workflow::writable("totals")?;
    let total = running_totals(numbers.clone(), totals).await?;
    Ok((total, numbers))
}

#[workflow]
async fn reads_in_workflow() -> Result<(), workflow::Error> {
    workflow::step::reader::<u32>(ReaderOptions::default()).map(|_| ())
}

#[workflow]
async fn reads_run_in_workflow(run_id: String) -> Result<(), workflow::Error> {
    workflow::get_run::<()>(run_id)?
        .reader::<u32>(ReaderOptions::default())
        .map(|_| ())
}

fn worker() -> (LocalWorld, Client) {
    let world = LocalWorld::open_temp(Registry::registered());
    let client = Client::new(world.clone());
    (world, client)
}

/// A run's whole wait, bounded.
async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), future)
        .await
        .expect("done in time")
}

#[tokio::test(flavor = "multi_thread")]
async fn run_readers_wait_for_chunks_and_end_with_the_stream() {
    let (_world, client) = worker();
    let run = client.start(ticking, (4, 40)).await.unwrap();
    // The reader starts before the step writes, and waits for each tick.
    let reader = run
        .reader::<Tick>(ReaderOptions::namespace("ticks"))
        .unwrap();
    let ticks = bounded(reader.read_all()).await.unwrap();
    assert_eq!(ticks, (0..4).map(|n| Tick { n }).collect::<Vec<_>>());
    bounded(run.result()).await.unwrap();

    let reader = run
        .reader::<Tick>(ReaderOptions::namespace("ticks"))
        .unwrap();
    assert_eq!(reader.tail_index().await.unwrap(), 3);
    // An empty stream's tail index is -1.
    let empty = run.reader::<Tick>(ReaderOptions::default()).unwrap();
    assert_eq!(empty.tail_index().await.unwrap(), -1);

    // A negative start index counts back from the end.
    let mut last = run
        .reader::<Tick>(ReaderOptions::namespace("ticks").start_index(-2))
        .unwrap();
    let first = last.next_chunk().await.unwrap().unwrap();
    assert_eq!((first.index, first.value), (2, Tick { n: 2 }));
    assert_eq!(last.next().await.unwrap(), Some(Tick { n: 3 }));
    assert_eq!(last.next().await.unwrap(), None);
    assert_eq!(last.next().await.unwrap(), None);

    let from = run
        .reader::<workflow::devalue::Value>(ReaderOptions::namespace("ticks").start_index(3))
        .unwrap();
    let values = from.read_all().await.unwrap();
    assert_eq!(values.len(), 1);
    assert_eq!(values[0].get("n").and_then(|n| n.as_f64()), Some(3.0));
}

#[tokio::test(flavor = "multi_thread")]
async fn readers_are_streams_of_values() {
    use futures_util::StreamExt;
    let (_world, client) = worker();
    let run = client.start(ticking, (3, 0)).await.unwrap();
    bounded(run.result()).await.unwrap();
    let values: Vec<Tick> = run
        .reader::<Tick>(ReaderOptions::namespace("ticks"))
        .unwrap()
        .into_stream()
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(values.len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn writers_outside_a_run_feed_its_steps_readers() {
    let (_world, client) = worker();
    let run = client.start(sums_input, ()).await.unwrap();
    let input = run.writer("input").await.unwrap();
    for value in [1u32, 2, 3] {
        input.write_value(&value).await.unwrap();
    }
    input.flush().await.unwrap();
    // A second writer of the stream adds to it.
    let more = run.writer("input").await.unwrap();
    more.write_value(&4u32).await.unwrap();
    more.close().await.unwrap();
    input.close_stream().await.unwrap();
    assert_eq!(bounded(run.result()).await.unwrap(), 10);

    // A run that doesn't exist has no key to write with.
    let error = client
        .run::<()>("wrun_missing")
        .writer("")
        .await
        .err()
        .expect("no run");
    assert_eq!(error.name(), "EncryptionKeyLookupError");
    assert!(error.is_fatal());
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_pass_between_workflow_code_and_steps() {
    let (_world, client) = worker();
    let run = client.start(pipes, 3).await.unwrap();
    let (total, numbers) = bounded(run.result()).await.unwrap();
    assert_eq!(total, 6);
    assert!(numbers.name().unwrap().starts_with("strm_"));
    assert!(!numbers.is_bytes());
    // The run's result holds the stream, which its steps closed.
    let read = run.reader_of(&numbers).unwrap().read_all().await.unwrap();
    assert_eq!(read, [1, 2, 3]);
    // The workflow's writable named the run's stream `totals`.
    let totals = run
        .reader::<u32>(ReaderOptions::namespace("totals"))
        .unwrap()
        .read_all()
        .await
        .unwrap();
    assert_eq!(totals, [1, 3, 6]);
}

#[tokio::test(flavor = "multi_thread")]
async fn readers_refuse_workflow_code() {
    let (_world, client) = worker();
    let error = client
        .start(reads_in_workflow, ())
        .await
        .unwrap()
        .result()
        .await
        .unwrap_err();
    assert!(
        error.message().contains("read streams from a step"),
        "{error:?}"
    );
    let other = client.start(ticking, (0, 0)).await.unwrap();
    let error = client
        .start(reads_run_in_workflow, other.id().to_owned())
        .await
        .unwrap()
        .result()
        .await
        .unwrap_err();
    assert!(
        error.message().contains("read streams from a step"),
        "{error:?}"
    );
    assert!(
        workflow::step::reader::<u32>(ReaderOptions::default())
            .err()
            .unwrap()
            .message()
            .contains("outside a run")
    );
    assert!(workflow::writable("").is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn byte_streams_and_bodies_read_as_bytes() {
    let (world, client) = worker();
    let run = client.start(ticking, (0, 0)).await.unwrap();
    bounded(run.result()).await.unwrap();
    let run_id = RunId(run.id().to_owned());
    let write = |name: &str, chunks: Vec<Vec<u8>>| {
        let world = world.clone();
        let input = StreamsWriteMultiInput {
            run_id: run_id.clone(),
            name: name.to_owned(),
            chunks: chunks.into_iter().map(Payload::from).collect(),
        };
        let close = StreamRef {
            run_id: run_id.clone(),
            name: name.to_owned(),
        };
        async move {
            world.streams().write_multi(input).await.unwrap();
            world.streams().close(close).await.unwrap();
        }
    };
    // A framed byte stream: each write behind its length.
    let mut framed = Vec::new();
    for part in [&b"hello "[..], b"world"] {
        framed.extend_from_slice(&(part.len() as u32).to_be_bytes());
        framed.extend_from_slice(part);
    }
    write("strm_framed", vec![framed]).await;
    write("strm_raw", vec![b"raw ".to_vec(), b"bytes".to_vec()]).await;

    let handle: ReadableStream<Uint8Array> = workflow::devalue::from_str(
        r#"[["ReadableStream",1],{"name":2,"type":3,"framing":4},"strm_framed","bytes","framed-v1"]"#,
    )
    .unwrap();
    assert!(handle.is_bytes());
    let parts = run.reader_of(&handle).unwrap().read_all().await.unwrap();
    assert_eq!(
        parts,
        [
            Uint8Array(b"hello ".to_vec()),
            Uint8Array(b"world".to_vec())
        ]
    );

    let handle: ReadableStream<serde_bytes::ByteBuf> = workflow::devalue::from_str(
        r#"[["ReadableStream",1],{"name":2,"type":3},"strm_raw","bytes"]"#,
    )
    .unwrap();
    let parts = run.reader_of(&handle).unwrap().read_all().await.unwrap();
    let joined: Vec<u8> = parts.into_iter().flat_map(|part| part.into_vec()).collect();
    assert_eq!(joined, b"raw bytes");

    let body: ReadableStream<Uint8Array> =
        workflow::devalue::from_str(r#"[["ReadableStream",1],{"bodyInit":2},"in memory"]"#)
            .unwrap();
    assert_eq!(body.name(), None);
    let parts = run.reader_of(&body).unwrap().read_all().await.unwrap();
    assert_eq!(parts, [Uint8Array(b"in memory".to_vec())]);
}

#[test]
fn stream_handles_serialize_as_the_workflow_sdk_does() {
    let readable =
        r#"[["ReadableStream",1],{"name":2,"type":3,"framing":4},"strm_x","bytes","framed-v1"]"#;
    let handle: ReadableStream = workflow::devalue::from_str(readable).unwrap();
    assert_eq!(handle.name(), Some("strm_x"));
    assert_eq!(workflow::devalue::to_string(&handle).unwrap(), readable);

    let writable = r#"[["WritableStream",1],{"name":2,"runId":3,"encryptionPublicKey":4},"strm_wrun_1_user","wrun_1","AAAA"]"#;
    let handle: WritableStream = workflow::devalue::from_str(writable).unwrap();
    assert_eq!(handle.name(), "strm_wrun_1_user");
    assert_eq!(handle.run_id(), Some("wrun_1"));
    assert_eq!(workflow::devalue::to_string(&handle).unwrap(), writable);

    // A handle needs a stream to name.
    assert!(workflow::devalue::from_str::<ReadableStream>(r#"[["ReadableStream",1],{}]"#).is_err());
    assert!(
        workflow::devalue::from_str::<WritableStream>(r#"[["WritableStream",1],{"name":2},""]"#)
            .is_err()
    );
}

/// Sums the numbers of a stream passed in the run's arguments.
#[step]
async fn sum_numbers(numbers: ReadableStream<u32>) -> Result<u32, workflow::Error> {
    Ok(numbers.reader()?.read_all().await?.into_iter().sum())
}

#[workflow]
async fn sums_streamed(numbers: ReadableStream<u32>) -> Result<u32, workflow::Error> {
    sum_numbers(numbers).await
}

/// Joins the chunks of a byte stream passed in the run's arguments.
#[step]
async fn join_bytes(body: ReadableStream<Uint8Array>) -> Result<String, workflow::Error> {
    let parts = body.reader()?.read_all().await?;
    let bytes: Vec<u8> = parts.into_iter().flat_map(|part| part.0).collect();
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

#[workflow]
async fn joins_streamed(body: ReadableStream<Uint8Array>) -> Result<String, workflow::Error> {
    join_bytes(body).await
}

/// Holds a stream passed in its arguments without reading it, until its
/// release hook is resumed.
#[workflow]
async fn holds_streamed(numbers: ReadableStream<u32>) -> Result<String, workflow::Error> {
    workflow::create_hook_with::<bool>(workflow::HookOptions {
        token: Some(format!("release:{}", numbers.name().unwrap_or_default())),
        ..Default::default()
    })
    .await?;
    Ok(numbers.name().unwrap_or_default().to_owned())
}

/// A source that records whether it was read.
fn watched(
    values: Vec<u32>,
) -> (
    impl futures_util::Stream<Item = Result<u32, workflow::Error>>,
    std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let read = std::sync::Arc::new(AtomicBool::new(false));
    let flag = read.clone();
    let mut values = values.into_iter();
    let source = futures_util::stream::poll_fn(move |_| {
        flag.store(true, Ordering::SeqCst);
        std::task::Poll::Ready(values.next().map(Ok))
    });
    (source, read)
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_pass_in_start_arguments() {
    let (_world, client) = worker();
    // The source is slow, so the run reads chunks as they are piped.
    let source = futures_util::stream::iter(1..=5u32).then(|n| async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        Ok::<_, workflow::Error>(n)
    });
    let numbers = ReadableStream::from_stream(source);
    let name = numbers.name().unwrap().to_owned();
    assert!(name.starts_with("strm_"), "{name}");
    let piped = numbers.clone();
    let run = client.start(sums_streamed, numbers).await.unwrap();
    assert_eq!(bounded(run.result()).await.unwrap(), 15);
    bounded(piped.piped()).await.unwrap();
    // The client reads the run's stream through the same handle.
    let values = run.reader_of(&piped).unwrap().read_all().await.unwrap();
    assert_eq!(values, [1, 2, 3, 4, 5]);
    // Its source was piped, so it can't be passed to another start.
    let again = client.start(sums_streamed, piped).await.err().unwrap();
    assert!(again.to_string().contains("one start only"), "{again}");
}

/// Sums the numbers of each stream a stream passed in the run's arguments
/// holds.
#[step]
async fn sum_nested(
    groups: ReadableStream<ReadableStream<u32>>,
) -> Result<Vec<u32>, workflow::Error> {
    let mut sums = Vec::new();
    for group in groups.reader()?.read_all().await? {
        sums.push(group.reader()?.read_all().await?.into_iter().sum());
    }
    Ok(sums)
}

#[workflow]
async fn sums_nested(
    groups: ReadableStream<ReadableStream<u32>>,
) -> Result<Vec<u32>, workflow::Error> {
    sum_nested(groups).await
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_in_streamed_values_are_piped_too() {
    let (_world, client) = worker();
    let group = |values: Vec<u32>| {
        ReadableStream::from_stream(futures_util::stream::iter(
            values.into_iter().map(Ok::<_, workflow::Error>),
        ))
    };
    let groups = futures_util::stream::iter([group(vec![1, 2]), group(vec![10, 20, 30])])
        .map(Ok::<_, workflow::Error>);
    let run = client
        .start(sums_nested, ReadableStream::from_stream(groups))
        .await
        .unwrap();
    assert_eq!(bounded(run.result()).await.unwrap(), [3, 60]);
}

#[tokio::test(flavor = "multi_thread")]
async fn byte_streams_pass_in_start_arguments() {
    let (_world, client) = worker();
    let chunks = [b"hello ".to_vec(), Vec::new(), b"world".to_vec()];
    let body = ReadableStream::from_byte_stream(futures_util::stream::iter(
        chunks.map(Ok::<_, std::io::Error>),
    ));
    assert!(body.is_bytes());
    let run = client.start(joins_streamed, body).await.unwrap();
    assert_eq!(bounded(run.result()).await.unwrap(), "hello world");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_hooked_start_leaves_its_source_unread() {
    let (_world, client) = worker();
    let (first, _) = watched(vec![1]);
    let first = ReadableStream::from_stream(first);
    let holder = client
        .start(holds_streamed, first.clone())
        .hook("streams:one")
        .await
        .unwrap();
    bounded(first.piped()).await.unwrap();

    let (source, read) = watched(vec![2]);
    let refused = ReadableStream::from_stream(source);
    let error = client
        .start(sums_streamed, refused.clone())
        .hook("streams:one")
        .await
        .err()
        .expect("the token is held");
    assert!(error.to_string().contains("already in use"), "{error}");
    let not_piped = bounded(refused.piped()).await.unwrap_err();
    assert!(not_piped.message().contains("not piped"), "{not_piped}");
    assert!(!read.load(std::sync::atomic::Ordering::SeqCst));

    let release = format!("release:{}", first.name().unwrap());
    bounded(async {
        while client.resume_hook(&release, &true).await.is_err() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(
        bounded(holder.result()).await.unwrap(),
        first.name().unwrap()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_source_aborts_its_stream() {
    let (world, client) = worker();
    let source = futures_util::stream::iter([
        Ok(1u32),
        Ok(2),
        Err(std::io::Error::other("the source broke")),
        Ok(3),
    ]);
    let numbers = ReadableStream::from_stream(source);
    let run = client.start(holds_streamed, numbers.clone()).await.unwrap();
    let error = bounded(numbers.piped()).await.unwrap_err();
    assert_eq!(error.message(), "the source broke");
    // What was written before the error is stored, and the stream stays
    // open, as the Workflow SDK aborts it.
    let info = world
        .streams()
        .get_info(StreamRef {
            run_id: RunId(run.id().to_owned()),
            name: numbers.name().unwrap().to_owned(),
        })
        .await
        .unwrap();
    assert_eq!(info.tail_index, 1);
    assert!(!info.done);
    let mut reader = run.reader_of(&numbers).unwrap();
    assert_eq!(reader.next().await.unwrap(), Some(1));
    assert_eq!(reader.next().await.unwrap(), Some(2));
}

#[test]
fn streamed_handles_serialize_only_in_start_arguments() {
    let numbers =
        ReadableStream::from_stream(futures_util::stream::iter([Ok::<u32, workflow::Error>(1)]));
    let error = workflow::devalue::to_string(&numbers).unwrap_err();
    assert!(error.to_string().contains("start"), "{error}");
}
