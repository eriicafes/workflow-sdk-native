//! Stream readers and writers: a run's streams read from outside it and
//! from its steps, written from outside it, and streams passed between
//! workflow code and steps as values.

// A client build compiles workflows without their code.
#![cfg(not(feature = "client"))]

use std::time::Duration;

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use workflow::devalue::Uint8Array;
mod support;

use support::AppendOnlyWorld;
use workflow::worlds::{Streamer, StreamsCloseInput, StreamsGetInfoInput, StreamsWriteMultiInput};
use workflow::{
    ReadOptions, ReadableStream, Registry, StartOptions, WritableStream, step, workflow,
};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::payload::Payload;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Tick {
    n: u32,
}

/// Writes `count` ticks to the stream `ticks`, `delay_ms` apart, then
/// closes it.
#[step]
async fn tick(count: u32, delay_ms: u64) -> Result<(), workflow::Error> {
    let ticks = workflow::stream::writer("ticks").await?;
    for n in 0..count {
        ticks.write_value(&Tick { n }).await?;
        ticks.flush().await?;
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
    ticks.close().await
}

#[workflow]
async fn ticking(count: u32, delay_ms: u64) -> Result<(), workflow::Error> {
    tick(count, delay_ms).await
}

/// Sums the numbers written to the run's stream `input` until it closes.
#[step]
async fn sum_input() -> Result<u32, workflow::Error> {
    let mut input = workflow::stream::reader::<u32>(ReadOptions::new().namespace("input"))?;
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
    let (writer, readable) = workflow::stream::readable_stream::<u32>().await?;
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
    let mut numbers = numbers.get_reader()?;
    let totals = totals.get_writer().await?;
    let mut total = 0;
    while let Some(value) = numbers.next().await? {
        total += value;
        totals.write_value(&total).await?;
    }
    totals.close().await?;
    Ok(total)
}

#[workflow]
async fn pipes(count: u32) -> Result<(u32, ReadableStream<u32>), workflow::Error> {
    let numbers = produce(count).await?;
    let totals = workflow::get_writable("totals")?;
    let total = running_totals(numbers.clone(), totals).await?;
    Ok((total, numbers))
}

#[workflow]
async fn reads_in_workflow() -> Result<(), workflow::Error> {
    workflow::stream::reader::<u32>(ReadOptions::new()).map(|_| ())
}

#[workflow]
async fn reads_run_in_workflow(run_id: String) -> Result<(), workflow::Error> {
    workflow::get_run::<()>(run_id)?
        .get_readable::<u32>(ReadOptions::new())
        .map(|_| ())
}

fn worker() -> AppendOnlyWorld {
    AppendOnlyWorld::new(Registry::registered())
}

/// A run's whole wait, bounded.
async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(30), future)
        .await
        .expect("done in time")
}

#[tokio::test(flavor = "multi_thread")]
async fn run_readers_wait_for_chunks_and_end_with_the_stream() {
    let world = worker();
    let run = workflow::start_on(&world, ticking, (4, 40)).await.unwrap();
    // The reader starts before the step writes, and waits for each tick.
    let reader = run
        .get_readable::<Tick>(ReadOptions::new().namespace("ticks"))
        .unwrap();
    let ticks = bounded(reader.read_all()).await.unwrap();
    assert_eq!(ticks, (0..4).map(|n| Tick { n }).collect::<Vec<_>>());
    bounded(run.return_value()).await.unwrap();

    let reader = run
        .get_readable::<Tick>(ReadOptions::new().namespace("ticks"))
        .unwrap();
    assert_eq!(reader.get_tail_index().await.unwrap(), 3);
    // An empty stream's tail index is -1.
    let empty = run.get_readable::<Tick>(ReadOptions::new()).unwrap();
    assert_eq!(empty.get_tail_index().await.unwrap(), -1);

    // A negative start index counts back from the end.
    let mut last = run
        .get_readable::<Tick>(ReadOptions::new().namespace("ticks").start_index(-2))
        .unwrap();
    let first = last.next_chunk().await.unwrap().unwrap();
    assert_eq!((first.index, first.value), (2, Tick { n: 2 }));
    assert_eq!(last.next().await.unwrap(), Some(Tick { n: 3 }));
    assert_eq!(last.next().await.unwrap(), None);
    assert_eq!(last.next().await.unwrap(), None);

    let from = run
        .get_readable::<workflow::devalue::Value>(
            ReadOptions::new().namespace("ticks").start_index(3),
        )
        .unwrap();
    let values = from.read_all().await.unwrap();
    assert_eq!(values.len(), 1);
    assert_eq!(values[0].get("n").and_then(|n| n.as_f64()), Some(3.0));
}

#[tokio::test(flavor = "multi_thread")]
async fn readers_are_streams_of_values() {
    use futures_util::StreamExt;
    let world = worker();
    let run = workflow::start_on(&world, ticking, (3, 0)).await.unwrap();
    bounded(run.return_value()).await.unwrap();
    let values: Vec<Tick> = run
        .get_readable::<Tick>(ReadOptions::new().namespace("ticks"))
        .unwrap()
        .map(Result::unwrap)
        .collect()
        .await;
    assert_eq!(values.len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn writers_outside_a_run_feed_its_steps_readers() {
    let world = worker();
    let run = workflow::start_on(&world, sums_input, ()).await.unwrap();
    let input = run.writer("input").await.unwrap();
    for value in [1u32, 2, 3] {
        input.write_value(&value).await.unwrap();
    }
    input.flush().await.unwrap();
    // A second writer of the stream adds to it.
    let more = run.writer("input").await.unwrap();
    more.write_value(&4u32).await.unwrap();
    more.release_lock().await.unwrap();
    input.close().await.unwrap();
    assert_eq!(bounded(run.return_value()).await.unwrap(), 10);

    // A run that doesn't exist has no key to write with.
    let missing = workflow::with_world(world.clone(), async {
        workflow::get_run::<()>("wrun_missing")
    });
    let error = missing
        .await
        .unwrap()
        .writer("")
        .await
        .err()
        .expect("no run");
    assert_eq!(error.name(), "EncryptionKeyLookupError");
    assert!(error.is_fatal());
}

#[tokio::test(flavor = "multi_thread")]
async fn streams_pass_between_workflow_code_and_steps() {
    let world = worker();
    let run = workflow::start_on(&world, pipes, 3).await.unwrap();
    let (total, numbers) = bounded(run.return_value()).await.unwrap();
    assert_eq!(total, 6);
    assert!(numbers.name().unwrap().starts_with("strm_"));
    assert!(!numbers.is_bytes());
    // The run's result holds the stream, which its steps closed.
    let read = run.reader_of(&numbers).unwrap().read_all().await.unwrap();
    assert_eq!(read, [1, 2, 3]);
    // The workflow's writable named the run's stream `totals`.
    let totals = run
        .get_readable::<u32>(ReadOptions::new().namespace("totals"))
        .unwrap()
        .read_all()
        .await
        .unwrap();
    assert_eq!(totals, [1, 3, 6]);
}

#[tokio::test(flavor = "multi_thread")]
async fn readers_refuse_workflow_code() {
    let world = worker();
    let error = workflow::start_on(&world, reads_in_workflow, ())
        .await
        .unwrap()
        .return_value()
        .await
        .unwrap_err();
    assert!(
        workflow::UnavailableInWorkflowContextError::is(error.cause().unwrap()),
        "{error:?}"
    );
    let other = workflow::start_on(&world, ticking, (0, 0)).await.unwrap();
    let error = workflow::start_on(&world, reads_run_in_workflow, other.run_id().to_owned())
        .await
        .unwrap()
        .return_value()
        .await
        .unwrap_err();
    assert!(
        workflow::UnavailableInWorkflowContextError::is(error.cause().unwrap()),
        "{error:?}"
    );
    assert!(
        workflow::stream::reader::<u32>(ReadOptions::new())
            .err()
            .unwrap()
            .downcast_ref::<workflow::NotInStepContextError>()
            .is_some()
    );
    assert!(workflow::get_writable("").is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn byte_streams_and_bodies_read_as_bytes() {
    let world = worker();
    let run = workflow::start_on(&world, ticking, (0, 0)).await.unwrap();
    bounded(run.return_value()).await.unwrap();
    let run_id = RunId(run.run_id().to_owned());
    let write = |name: &str, chunks: Vec<Vec<u8>>| {
        let world = world.clone();
        let input = StreamsWriteMultiInput {
            run_id: run_id.clone(),
            name: name.to_owned(),
            chunks: chunks.into_iter().map(Payload::from).collect(),
        };
        let close = StreamsCloseInput {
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
    Ok(numbers.get_reader()?.read_all().await?.into_iter().sum())
}

#[workflow]
async fn sums_streamed(numbers: ReadableStream<u32>) -> Result<u32, workflow::Error> {
    sum_numbers(numbers).await
}

/// Joins the chunks of a byte stream passed in the run's arguments.
#[step]
async fn join_bytes(body: ReadableStream<Uint8Array>) -> Result<String, workflow::Error> {
    let parts = body.get_reader()?.read_all().await?;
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
    workflow::create_hook_with::<bool>(
        workflow::HookOptions::new()
            .token(format!("release:{}", numbers.name().unwrap_or_default())),
    )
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
    let world = worker();
    // The source is slow, so the run reads chunks as they are piped.
    let source = futures_util::stream::iter(1..=5u32).then(|n| async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        Ok::<_, workflow::Error>(n)
    });
    let numbers = ReadableStream::from_stream(source);
    let name = numbers.name().unwrap().to_owned();
    assert!(name.starts_with("strm_"), "{name}");
    let piped = numbers.clone();
    let run = workflow::start_on(&world, sums_streamed, numbers)
        .await
        .unwrap();
    assert_eq!(bounded(run.return_value()).await.unwrap(), 15);
    bounded(piped.piped()).await.unwrap();
    // The client reads the run's stream through the same handle.
    let values = run.reader_of(&piped).unwrap().read_all().await.unwrap();
    assert_eq!(values, [1, 2, 3, 4, 5]);
    // Its source was piped, so it can't be passed to another start.
    let again = workflow::start_on(&world, sums_streamed, piped)
        .await
        .err()
        .unwrap();
    assert!(again.to_string().contains("passed once only"), "{again}");
}

/// Sums the numbers of each stream a stream passed in the run's arguments
/// holds.
#[step]
async fn sum_nested(
    groups: ReadableStream<ReadableStream<u32>>,
) -> Result<Vec<u32>, workflow::Error> {
    let mut sums = Vec::new();
    for group in groups.get_reader()?.read_all().await? {
        sums.push(group.get_reader()?.read_all().await?.into_iter().sum());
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
    let world = worker();
    let group = |values: Vec<u32>| {
        ReadableStream::from_stream(futures_util::stream::iter(
            values.into_iter().map(Ok::<_, workflow::Error>),
        ))
    };
    let groups = futures_util::stream::iter([group(vec![1, 2]), group(vec![10, 20, 30])])
        .map(Ok::<_, workflow::Error>);
    let run = workflow::start_on(&world, sums_nested, ReadableStream::from_stream(groups))
        .await
        .unwrap();
    assert_eq!(bounded(run.return_value()).await.unwrap(), [3, 60]);
}

#[tokio::test(flavor = "multi_thread")]
async fn byte_streams_pass_in_start_arguments() {
    let world = worker();
    let chunks = [b"hello ".to_vec(), Vec::new(), b"world".to_vec()];
    let body = ReadableStream::from_byte_stream(futures_util::stream::iter(
        chunks.map(Ok::<_, std::io::Error>),
    ));
    assert!(body.is_bytes());
    let run = workflow::start_on(&world, joins_streamed, body)
        .await
        .unwrap();
    assert_eq!(bounded(run.return_value()).await.unwrap(), "hello world");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_hooked_start_leaves_its_source_unread() {
    let world = worker();
    let (first, _) = watched(vec![1]);
    let first = ReadableStream::from_stream(first);
    let holder = workflow::with_world(world.clone(), async {
        workflow::start_with(
            holds_streamed,
            first.clone(),
            StartOptions::new().hook("streams:one"),
        )
        .await
    })
    .await
    .unwrap();
    bounded(first.piped()).await.unwrap();

    let (source, read) = watched(vec![2]);
    let refused = ReadableStream::from_stream(source);
    let error = workflow::with_world(world.clone(), async {
        workflow::start_with(
            sums_streamed,
            refused.clone(),
            StartOptions::new().hook("streams:one"),
        )
        .await
    })
    .await
    .err()
    .expect("the token is held");
    assert!(workflow::HookConflictError::is(&error), "{error}");
    let not_piped = bounded(refused.piped()).await.unwrap_err();
    assert!(not_piped.message().contains("not piped"), "{not_piped}");
    assert!(!read.load(std::sync::atomic::Ordering::SeqCst));

    let release = format!("release:{}", first.name().unwrap());
    bounded(async {
        while workflow::with_world(world.clone(), workflow::resume_hook(&release, &true))
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(
        bounded(holder.return_value()).await.unwrap(),
        first.name().unwrap()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_source_aborts_its_stream() {
    let world = worker();
    let source = futures_util::stream::iter([
        Ok(1u32),
        Ok(2),
        Err(std::io::Error::other("the source broke")),
        Ok(3),
    ]);
    let numbers = ReadableStream::from_stream(source);
    let run = workflow::start_on(&world, holds_streamed, numbers.clone())
        .await
        .unwrap();
    let error = bounded(numbers.piped()).await.unwrap_err();
    assert_eq!(error.message(), "the source broke");
    // What was written before the error is stored, and the stream stays
    // open, as the Workflow SDK aborts it.
    let info = world
        .streams()
        .get_info(StreamsGetInfoInput {
            run_id: RunId(run.run_id().to_owned()),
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

/// Starts a run that sums `numbers`, from a step, and returns its ID.
#[step]
async fn start_summer(numbers: ReadableStream<u32>) -> Result<String, workflow::Error> {
    Ok(workflow::start(sums_streamed, numbers)
        .await?
        .run_id()
        .to_owned())
}

/// Passes a stream of its own to a child it starts from a step.
#[workflow]
async fn lends_from_a_step(count: u32) -> Result<(u32, ReadableStream<u32>), workflow::Error> {
    let numbers = produce(count).await?;
    let child = start_summer(numbers.clone()).await?;
    let sum = workflow::get_run::<u32>(child)?.return_value().await?;
    Ok((sum, numbers))
}

/// Passes a stream of its own to a child it starts from workflow code.
#[workflow]
async fn lends_from_workflow_code(
    count: u32,
) -> Result<(u32, ReadableStream<u32>), workflow::Error> {
    let numbers = produce(count).await?;
    let child = workflow::start(sums_streamed, numbers.clone()).await?;
    Ok((child.return_value().await?, numbers))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_reads_a_copy_of_its_parents_stream() {
    let world = worker();
    let from_step = workflow::start_on(&world, lends_from_a_step, 3)
        .await
        .unwrap();
    let from_workflow = workflow::start_on(&world, lends_from_workflow_code, 4)
        .await
        .unwrap();
    for (run, sum, values) in [
        (&from_step, 6, vec![1, 2, 3]),
        (&from_workflow, 10, vec![1, 2, 3, 4]),
    ] {
        let (total, numbers) = bounded(run.return_value()).await.unwrap();
        assert_eq!(total, sum);
        // The parent's stream is unchanged.
        let read = bounded(numbers.get_reader().unwrap().read_all())
            .await
            .unwrap();
        assert_eq!(read, values);
        let streams = world
            .streams()
            .list(workflow::worlds::StreamsListInput {
                run_id: RunId(run.run_id().to_owned()),
            })
            .await
            .unwrap();
        assert_eq!(streams, [numbers.name().unwrap().to_owned()]);
    }
}

/// Collects the numbers of the ticks of a stream passed in its arguments.
#[step]
async fn tick_numbers(ticks: ReadableStream<Tick>) -> Result<Vec<u32>, workflow::Error> {
    let ticks = ticks.get_reader()?.read_all().await?;
    Ok(ticks.into_iter().map(|tick| tick.n).collect())
}

#[workflow]
async fn counts_ticks(ticks: ReadableStream<Tick>) -> Result<Vec<u32>, workflow::Error> {
    tick_numbers(ticks).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_runs_stream_is_copied_into_the_run_a_client_starts() {
    let world = worker();
    let ticking_run = workflow::start_on(&world, ticking, (5, 100)).await.unwrap();
    let ticks = ticking_run
        .readable::<Tick>(ReadOptions::new().namespace("ticks"))
        .unwrap();
    let late = ticking_run
        .readable::<Tick>(ReadOptions::new().namespace("ticks").start_index(2))
        .unwrap();
    // Both start while the stream is written; their copies wait for its
    // chunks and close once it closes.
    let all = workflow::start_on(&world, counts_ticks, ticks.clone())
        .await
        .unwrap();
    let from_two = workflow::start_on(&world, counts_ticks, late.clone())
        .await
        .unwrap();
    assert_eq!(bounded(all.return_value()).await.unwrap(), [0, 1, 2, 3, 4]);
    assert_eq!(bounded(from_two.return_value()).await.unwrap(), [2, 3, 4]);
    bounded(ticks.piped()).await.unwrap();
    bounded(late.piped()).await.unwrap();
    bounded(ticking_run.return_value()).await.unwrap();
    // The source run's stream is read, not changed.
    let source = StreamsGetInfoInput {
        run_id: RunId(ticking_run.run_id().to_owned()),
        name: ticks.name().unwrap().to_owned(),
    };
    let info = world.streams().get_info(source).await.unwrap();
    assert_eq!(info.tail_index, 4);
    // The copy is a new stream of the run started, closed with the source.
    let copies = world
        .streams()
        .list(workflow::worlds::StreamsListInput {
            run_id: RunId(all.run_id().to_owned()),
        })
        .await
        .unwrap();
    assert_eq!(copies.len(), 1);
    assert!(copies[0].starts_with("strm_"), "{copies:?}");
    assert_ne!(copies[0], ticks.name().unwrap());
    let copy = StreamsGetInfoInput {
        run_id: RunId(all.run_id().to_owned()),
        name: copies[0].clone(),
    };
    let info = world.streams().get_info(copy).await.unwrap();
    assert!(info.done);
    assert_eq!(info.tail_index, 4);
}

/// Writes 1 to `count` to a stream for each group, and a stream of their
/// handles, and returns the handle of the groups.
#[step]
async fn produce_groups(
    groups: Vec<Vec<u32>>,
) -> Result<ReadableStream<ReadableStream<u32>>, workflow::Error> {
    let (writer, handle) = workflow::stream::readable_stream::<ReadableStream<u32>>().await?;
    for values in groups {
        let (group, readable) = workflow::stream::readable_stream::<u32>().await?;
        for value in values {
            group.write_value(&value).await?;
        }
        writer.write_value(&readable).await?;
    }
    Ok(handle)
}

/// Passes a stream of streams of its own to a child.
#[workflow]
async fn lends_nested(groups: Vec<Vec<u32>>) -> Result<Vec<u32>, workflow::Error> {
    let groups = produce_groups(groups).await?;
    workflow::start(sums_nested, groups)
        .await?
        .return_value()
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn the_streams_a_copied_stream_holds_are_copied_too() {
    let world = worker();
    let run = workflow::start_on(&world, lends_nested, vec![vec![1, 2], vec![10, 20, 30]])
        .await
        .unwrap();
    assert_eq!(bounded(run.return_value()).await.unwrap(), [3, 60]);
}

/// Passes a byte stream of its arguments to a child.
#[workflow]
async fn lends_bytes(body: ReadableStream<Uint8Array>) -> Result<String, workflow::Error> {
    workflow::start(joins_streamed, body)
        .await?
        .return_value()
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn byte_streams_are_copied_as_they_are() {
    let world = worker();
    let chunks = [b"hello ".to_vec(), b"copied ".to_vec(), b"world".to_vec()];
    let body = ReadableStream::from_byte_stream(futures_util::stream::iter(
        chunks.map(Ok::<_, std::io::Error>),
    ));
    let run = workflow::start_on(&world, lends_bytes, body).await.unwrap();
    assert_eq!(
        bounded(run.return_value()).await.unwrap(),
        "hello copied world"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_hooked_start_copies_nothing() {
    let world = worker();
    let ticking_run = workflow::start_on(&world, ticking, (2, 0)).await.unwrap();
    bounded(ticking_run.return_value()).await.unwrap();
    let ticks = ticking_run
        .readable::<Tick>(ReadOptions::new().namespace("ticks"))
        .unwrap();
    let held = ticks.clone().cast::<u32>();
    let holder = workflow::with_world(world.clone(), async {
        workflow::start_with(
            holds_streamed,
            held.clone(),
            StartOptions::new().hook("copies:one"),
        )
        .await
    })
    .await
    .unwrap();
    bounded(held.piped()).await.unwrap();

    let refused = ticks.cast::<u32>();
    let error = workflow::with_world(world.clone(), async {
        workflow::start_with(
            sums_streamed,
            refused.clone(),
            StartOptions::new().hook("copies:one"),
        )
        .await
    })
    .await
    .err()
    .expect("the token is held");
    assert!(workflow::HookConflictError::is(&error), "{error}");
    let not_piped = bounded(refused.piped()).await.unwrap_err();
    assert!(not_piped.message().contains("not piped"), "{not_piped}");

    // The holder's copy is the only stream written.
    let copies = world
        .streams()
        .list(workflow::worlds::StreamsListInput {
            run_id: RunId(holder.run_id().to_owned()),
        })
        .await
        .unwrap();
    assert_eq!(copies.len(), 1);
    let release = format!("release:{}", copies[0]);
    bounded(async {
        while workflow::with_world(world.clone(), workflow::resume_hook(&release, &true))
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(bounded(holder.return_value()).await.unwrap(), copies[0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_handle_bound_to_no_run_is_refused() {
    let world = worker();
    let unbound: ReadableStream<u32> =
        workflow::devalue::from_str(r#"[["ReadableStream",1],{"name":2},"strm_x"]"#).unwrap();
    let error = workflow::start_on(&world, sums_streamed, unbound)
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("not bound to a run"), "{error}");
    // Outside a value passed to another run, it serializes as it is.
    let unbound: ReadableStream<u32> =
        workflow::devalue::from_str(r#"[["ReadableStream",1],{"name":2},"strm_x"]"#).unwrap();
    assert!(workflow::devalue::to_string(&unbound).is_ok());
}

/// Returns a handle of the stream `ticks` of the run `run_id`.
#[step]
async fn ticks_of(run_id: String) -> Result<ReadableStream<Tick>, workflow::Error> {
    workflow::get_run::<()>(run_id)?.readable(ReadOptions::new().namespace("ticks"))
}

/// Returns a handle a step returned of another run's stream.
#[workflow]
async fn borrows_ticks(
    run_id: String,
) -> Result<(Vec<u32>, ReadableStream<Tick>), workflow::Error> {
    let ticks = ticks_of(run_id).await?;
    Ok((tick_numbers(ticks.clone()).await?, ticks))
}

/// Reads the numbers of a stream a run it waits for returned.
#[workflow]
async fn reads_a_childs_result(count: u32) -> Result<u32, workflow::Error> {
    let child = workflow::start(pipes, count).await?;
    let (_, numbers) = child.return_value().await?;
    sum_numbers(numbers).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_step_returns_a_copy_of_another_runs_stream() {
    let world = worker();
    let ticking_run = workflow::start_on(&world, ticking, (3, 20)).await.unwrap();
    let run = workflow::start_on(&world, borrows_ticks, ticking_run.run_id().to_owned())
        .await
        .unwrap();
    let (numbers, ticks) = bounded(run.return_value()).await.unwrap();
    assert_eq!(numbers, [0, 1, 2]);
    // The handle names the copy in the run of the step that returned it,
    // and reads it from the run whose result held it.
    let copies = world
        .streams()
        .list(workflow::worlds::StreamsListInput {
            run_id: RunId(run.run_id().to_owned()),
        })
        .await
        .unwrap();
    assert_eq!(copies, [ticks.name().unwrap().to_owned()]);
    let read: Vec<u32> = bounded(ticks.get_reader().unwrap().read_all())
        .await
        .unwrap()
        .into_iter()
        .map(|tick| tick.n)
        .collect();
    assert_eq!(read, [0, 1, 2]);

    // A run's result the workflow waits for is copied the same way.
    let run = workflow::start_on(&world, reads_a_childs_result, 3)
        .await
        .unwrap();
    assert_eq!(bounded(run.return_value()).await.unwrap(), 6);
}

/// Writes `n` to a stream passed in its arguments and closes it.
#[step]
async fn write_number(out: WritableStream, n: u32) -> Result<(), workflow::Error> {
    let writer = out.get_writer().await?;
    writer.write_value(&n).await?;
    writer.close().await
}

#[workflow]
async fn writes_number(out: WritableStream, n: u32) -> Result<(), workflow::Error> {
    write_number(out, n).await
}

/// Lends a writer of its stream `lent` to a child.
#[workflow]
async fn lends_a_writer(n: u32) -> Result<(), workflow::Error> {
    let out = workflow::get_writable("lent")?;
    workflow::start(writes_number, (out, n))
        .await?
        .return_value()
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_writer_passed_to_a_child_writes_the_parents_stream() {
    let world = worker();
    let run = workflow::start_on(&world, lends_a_writer, 7).await.unwrap();
    bounded(run.return_value()).await.unwrap();
    let lent = run
        .get_readable::<u32>(ReadOptions::new().namespace("lent"))
        .unwrap()
        .read_all()
        .await
        .unwrap();
    assert_eq!(lent, [7]);
}

/// Returns the handle it is passed.
#[step]
async fn echo(numbers: ReadableStream<u32>) -> ReadableStream<u32> {
    numbers
}

/// Passes a stream of its own to a step and back.
#[workflow]
async fn passes_back(count: u32) -> Result<bool, workflow::Error> {
    let numbers = produce(count).await?;
    let echoed = echo(numbers.clone()).await;
    Ok(echoed.name() == numbers.name() && sum_numbers(echoed).await? == 3)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_handle_passed_within_its_run_keeps_its_name() {
    let world = worker();
    let run = workflow::start_on(&world, passes_back, 2).await.unwrap();
    assert!(bounded(run.return_value()).await.unwrap());
    let streams = world
        .streams()
        .list(workflow::worlds::StreamsListInput {
            run_id: RunId(run.run_id().to_owned()),
        })
        .await
        .unwrap();
    assert_eq!(streams.len(), 1, "{streams:?}");
}

/// Collects the ticks of a stream a hook's payload holds.
#[workflow]
async fn awaits_ticks(token: String) -> Result<Vec<u32>, workflow::Error> {
    let ticks = workflow::create_hook_with::<ReadableStream<Tick>>(
        workflow::HookOptions::new().token(token),
    )
    .await?;
    tick_numbers(ticks).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hooks_payload_holds_a_copy_of_another_runs_stream() {
    let world = worker();
    let ticking_run = workflow::start_on(&world, ticking, (3, 20)).await.unwrap();
    let ticks = ticking_run
        .readable::<Tick>(ReadOptions::new().namespace("ticks"))
        .unwrap();
    let run = workflow::start_on(&world, awaits_ticks, "ticks:one".to_owned())
        .await
        .unwrap();
    bounded(async {
        while workflow::with_world(world.clone(), workflow::resume_hook("ticks:one", &ticks))
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(bounded(run.return_value()).await.unwrap(), [0, 1, 2]);
    bounded(ticks.piped()).await.unwrap();
}

/// Returns a handle of the stream `ticks` of the run `run_id`, failing its
/// first attempt.
#[step(max_retries = 2)]
async fn ticks_of_retried(run_id: String) -> Result<ReadableStream<Tick>, workflow::Error> {
    if workflow::get_step_metadata().expect("in a step").attempt == 1 {
        return Err(workflow::Error::new("the first attempt fails"));
    }
    workflow::get_run::<()>(run_id)?.readable(ReadOptions::new().namespace("ticks"))
}

/// Reads the ticks of a handle a retried step returned.
#[workflow]
async fn borrows_ticks_retried(run_id: String) -> Result<Vec<u32>, workflow::Error> {
    tick_numbers(ticks_of_retried(run_id).await?).await
}

fn limited_worker(max_inline_steps: u32) -> AppendOnlyWorld {
    let registry = Registry::registered().limits(workflow::Limits {
        max_inline_steps: Some(max_inline_steps),
        ..workflow::Limits::default()
    });
    AppendOnlyWorld::new(registry)
}

#[tokio::test(flavor = "multi_thread")]
async fn inline_queued_and_retried_steps_return_copies() {
    // Inline steps by default, queued ones with none inline.
    for max_inline_steps in [4, 0] {
        let world = limited_worker(max_inline_steps);
        let ticking_run = workflow::start_on(&world, ticking, (3, 50)).await.unwrap();
        let run = workflow::start_on(&world, borrows_ticks, ticking_run.run_id().to_owned())
            .await
            .unwrap();
        let retried = workflow::start_on(
            &world,
            borrows_ticks_retried,
            ticking_run.run_id().to_owned(),
        )
        .await
        .unwrap();
        let (numbers, ticks) = bounded(run.return_value()).await.unwrap();
        assert_eq!(numbers, [0, 1, 2], "{max_inline_steps} inline");
        assert!(ticks.name().unwrap().starts_with("strm_"));
        assert_eq!(bounded(retried.return_value()).await.unwrap(), [0, 1, 2]);
        for id in [run.run_id(), retried.run_id()] {
            let copies = world
                .streams()
                .list(workflow::worlds::StreamsListInput {
                    run_id: RunId(id.to_owned()),
                })
                .await
                .unwrap();
            assert_eq!(copies.len(), 1, "{copies:?}");
        }
        // The source run's stream is unchanged.
        let source = ticking_run
            .get_readable::<Tick>(ReadOptions::new().namespace("ticks"))
            .unwrap()
            .read_all()
            .await
            .unwrap();
        assert_eq!(source.len(), 3);
    }
}

/// Sums a stream of its own run a hook's payload names.
#[workflow]
async fn awaits_numbers(token: String) -> Result<u32, workflow::Error> {
    let numbers = workflow::create_hook_with::<ReadableStream<u32>>(
        workflow::HookOptions::new().token(token),
    )
    .await?;
    sum_numbers(numbers).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hooks_payload_keeps_the_name_of_its_runs_stream() {
    let world = worker();
    let run = workflow::start_on(&world, awaits_numbers, "numbers:own".to_owned())
        .await
        .unwrap();
    let writer = run.writer("own").await.unwrap();
    for n in [4, 5] {
        writer.write_value(&n).await.unwrap();
    }
    writer.close().await.unwrap();
    let own = run
        .readable::<u32>(ReadOptions::new().namespace("own"))
        .unwrap();
    bounded(async {
        while workflow::with_world(world.clone(), workflow::resume_hook("numbers:own", &own))
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(bounded(run.return_value()).await.unwrap(), 9);
    let streams = world
        .streams()
        .list(workflow::worlds::StreamsListInput {
            run_id: RunId(run.run_id().to_owned()),
        })
        .await
        .unwrap();
    assert_eq!(streams, [own.name().unwrap().to_owned()]);
}

/// Returns a handle of a source, which the step's run's stream is piped
/// from.
#[step]
async fn streams_numbers(count: u32) -> Result<ReadableStream<u32>, workflow::Error> {
    Ok(ReadableStream::from_stream(futures_util::stream::iter(
        (1..=count).map(Ok::<_, workflow::Error>),
    )))
}

#[workflow]
async fn sums_a_returned_source(count: u32) -> Result<u32, workflow::Error> {
    sum_numbers(streams_numbers(count).await?).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_source_a_step_returns_is_piped_into_its_run() {
    let world = worker();
    let run = workflow::start_on(&world, sums_a_returned_source, 4)
        .await
        .unwrap();
    assert_eq!(bounded(run.return_value()).await.unwrap(), 10);
}
