//! World Remote's stream writers: a write whose outcome is unknown is sent
//! again, and stored once, when the server's World records its writers.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::extract::Request;
use axum::middleware::Next;
use axum::response::Response;
use tokio::net::TcpListener;
use workflow::rpc;
use workflow::worlds::local::LocalWorld;
use workflow::worlds::remote::{self, Config, Middleware, RemoteWorld, ServeOptions};
use workflow::worlds::{
    BoxFuture, Events, Executor, Hooks, Payload, Queue, QueueHandlerResult, QueueInput, QueueMeta,
    QueuePayload, QueueResult, Runs, Runtime, Steps, Storage, StreamChunksResponse,
    StreamInfoResponse, StreamWriteDeduper, StreamWriteSession, Streamer, Streams,
    StreamsCloseInput, StreamsCreateWriteSessionInput, StreamsGetChunksInput, StreamsGetInfoInput,
    StreamsListInput, StreamsWriteMultiInput, World, WorldCapabilities, WorldError, WorldErrorCode,
    create_stream_write_session, unsupported,
};
use workflow_sdk_rs_core::protocol::ids::RunId;

#[tokio::test]
async fn a_lost_write_is_stored_once() {
    for sockets in [true, false] {
        let server = Server::start(true, sockets).await;
        let mut writer = server.writer().await;
        writer.write(chunks(&["a", "b"])).await.unwrap();
        server.world.lose.store(1, Ordering::SeqCst);
        server.drop.store(2, Ordering::SeqCst);
        writer.write(chunks(&["c"])).await.unwrap();
        writer.write(chunks(&["d"])).await.unwrap();
        writer.release().await.unwrap();
        assert_eq!(server.stored().await, "abcd", "sockets: {sockets}");
        writer.write(chunks(&["e"])).await.unwrap();
        writer.dispose().await.unwrap();
        assert_eq!(server.stored().await, "abcde", "sockets: {sockets}");
        assert!(writer.write(chunks(&["f"])).await.is_err());
        // The answers were lost, and not only spared.
        assert!(server.drop.load(Ordering::SeqCst) <= 0);
        assert!(server.world.writes.load(Ordering::SeqCst) > 3);
    }
}

#[tokio::test]
async fn a_write_that_does_not_settle_fails_the_writer() {
    let server = Server::start(true, false).await;
    let mut writer = server.writer().await;
    writer.write(chunks(&["a"])).await.unwrap();
    server.world.lose.store(100, Ordering::SeqCst);
    let error = writer.write(chunks(&["b"])).await.unwrap_err();
    assert_eq!(
        error.name.as_deref(),
        Some("StreamWriteOutcomeUnknownError")
    );
    // The first write, the lost one, and its four resends.
    assert_eq!(server.world.writes.load(Ordering::SeqCst), 6);
    // The writer can't tell its position any more.
    let later = writer.write(chunks(&["c"])).await.unwrap_err();
    assert_eq!(later.message, error.message);
    assert_eq!(server.stored().await, "ab");
}

/// A server that has not answered a `dedupe` may store a write sent again
/// twice.
#[tokio::test]
async fn a_lost_write_fails_without_a_dedupe() {
    for (records, before) in [(true, ""), (false, "a")] {
        let server = Server::start(records, false).await;
        let mut writer = server.writer().await;
        if !before.is_empty() {
            writer.write(chunks(&[before])).await.unwrap();
        }
        server.drop.store(1, Ordering::SeqCst);
        let error = writer.write(chunks(&["b"])).await.unwrap_err();
        assert_eq!(
            error.name.as_deref(),
            Some("StreamWriteOutcomeUnknownError")
        );
        assert_eq!(server.stored().await, format!("{before}b"));
    }
}

fn run_id() -> RunId {
    RunId("wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV".into())
}

fn chunks(texts: &[&str]) -> Vec<Payload> {
    texts
        .iter()
        .map(|text| Payload::from(text.as_bytes().to_vec()))
        .collect()
}

/// A server of a [`Lossy`] World.
struct Server {
    base: String,
    world: Lossy,
    /// How many of the next answers to `streams.writeMulti` are cut off.
    drop: Arc<AtomicI32>,
}

impl Server {
    /// Serves a World that records its writers when `records` is set, with
    /// the stream socket when `sockets` is.
    async fn start(records: bool, sockets: bool) -> Server {
        let world = Lossy {
            inner: LocalWorld::open_temp(Idle),
            records,
            lose: Arc::default(),
            writes: Arc::default(),
            stored: Arc::default(),
        };
        let drop = Arc::new(AtomicI32::new(0));
        let dropping = drop.clone();
        let middleware: Middleware = Arc::new(move |request: Request, next: Next| {
            let dropping = dropping.clone();
            Box::pin(async move {
                let path = request.uri().path().to_owned();
                if path.ends_with("/streams.writeSession") && !sockets {
                    let mut refusal = Response::new(Body::empty());
                    *refusal.status_mut() = http::StatusCode::NOT_FOUND;
                    return refusal;
                }
                let response = next.run(request).await;
                if path.ends_with("/streams.writeMulti")
                    && dropping.fetch_sub(1, Ordering::SeqCst) > 0
                {
                    let cut = futures_util::stream::iter([Err::<Vec<u8>, _>("cut off")]);
                    return Response::new(Body::from_stream(cut));
                }
                response
            })
        });
        let options = ServeOptions {
            token: None,
            middleware: vec![middleware],
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = remote::serve(world.clone(), options);
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Server { base, world, drop }
    }

    /// A Remote World's writer, once its socket is open or refused.
    async fn writer(&self) -> Box<dyn StreamWriteSession> {
        let client = rpc::Client::new(self.base.clone());
        let world = RemoteWorld::connect(client, Config::default())
            .await
            .unwrap();
        let input = StreamsCreateWriteSessionInput {
            run_id: run_id(),
            name: "out".into(),
            writer_id: "wrtr_1".into(),
        };
        let writer = create_stream_write_session(Arc::new(world), input)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        writer
    }

    async fn stored(&self) -> String {
        let input = StreamsGetChunksInput {
            run_id: run_id(),
            name: "out".into(),
            ..StreamsGetChunksInput::default()
        };
        let page = self.world.inner.streams().get_chunks(input).await.unwrap();
        page.data
            .iter()
            .map(|chunk| String::from_utf8(chunk.data.0.to_vec()).unwrap())
            .collect()
    }
}

/// A Local World that records what each writer has stored. It stores a write
/// and then fails it, for the next `lose` writes.
#[derive(Clone)]
struct Lossy {
    inner: LocalWorld,
    records: bool,
    lose: Arc<AtomicI32>,
    /// The writes that reached its sessions.
    writes: Arc<AtomicUsize>,
    /// How many chunks each writer has stored.
    stored: Arc<Mutex<HashMap<String, usize>>>,
}

struct Session {
    world: Lossy,
    input: StreamsCreateWriteSessionInput,
}

impl StreamWriteDeduper for Session {
    fn write_dedupe(
        &mut self,
        chunk_seq: usize,
        chunks: Vec<Payload>,
    ) -> BoxFuture<'_, Result<bool, WorldError>> {
        Box::pin(async move {
            self.world.writes.fetch_add(1, Ordering::SeqCst);
            let end = chunk_seq + chunks.len();
            let writer = self.input.writer_id.clone();
            let stored = self.world.stored.lock().unwrap().get(&writer).copied();
            let duplicate = stored.unwrap_or(0) >= end;
            if !duplicate {
                self.write(chunks).await?;
                self.world.stored.lock().unwrap().insert(writer, end);
            }
            if self.world.lose.fetch_sub(1, Ordering::SeqCst) > 0 {
                return Err(connection_lost());
            }
            Ok(duplicate)
        })
    }
}

impl StreamWriteSession for Session {
    fn write(&mut self, chunks: Vec<Payload>) -> BoxFuture<'_, Result<(), WorldError>> {
        self.world
            .inner
            .streams()
            .write_multi(StreamsWriteMultiInput {
                run_id: self.input.run_id.clone(),
                name: self.input.name.clone(),
                chunks,
            })
    }

    fn release(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn dispose(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn close(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        self.world.inner.streams().close(StreamsCloseInput {
            run_id: self.input.run_id.clone(),
            name: self.input.name.clone(),
        })
    }

    fn deduper(&mut self) -> Option<&mut dyn StreamWriteDeduper> {
        Some(self)
    }
}

impl Streams for Lossy {
    fn write_multi(&self, input: StreamsWriteMultiInput) -> BoxFuture<'_, Result<(), WorldError>> {
        self.inner.streams().write_multi(input)
    }

    fn close(&self, input: StreamsCloseInput) -> BoxFuture<'_, Result<(), WorldError>> {
        self.inner.streams().close(input)
    }

    fn get_chunks(
        &self,
        input: StreamsGetChunksInput,
    ) -> BoxFuture<'_, Result<StreamChunksResponse, WorldError>> {
        self.inner.streams().get_chunks(input)
    }

    fn get_info(
        &self,
        input: StreamsGetInfoInput,
    ) -> BoxFuture<'_, Result<StreamInfoResponse, WorldError>> {
        self.inner.streams().get_info(input)
    }

    fn list(&self, input: StreamsListInput) -> BoxFuture<'_, Result<Vec<String>, WorldError>> {
        self.inner.streams().list(input)
    }

    fn create_write_session(
        &self,
        input: StreamsCreateWriteSessionInput,
    ) -> BoxFuture<'_, Result<Option<Box<dyn StreamWriteSession>>, WorldError>> {
        let session = self.records.then(|| {
            Box::new(Session {
                world: self.clone(),
                input,
            }) as Box<dyn StreamWriteSession>
        });
        Box::pin(std::future::ready(Ok(session)))
    }
}

impl World for Lossy {
    fn capabilities(&self) -> WorldCapabilities {
        self.inner.capabilities()
    }

    fn spec_version(&self) -> u32 {
        self.inner.spec_version()
    }
}

impl Storage for Lossy {
    fn runs(&self) -> &dyn Runs {
        self.inner.runs()
    }

    fn steps(&self) -> &dyn Steps {
        self.inner.steps()
    }

    fn events(&self) -> &dyn Events {
        self.inner.events()
    }

    fn hooks(&self) -> &dyn Hooks {
        self.inner.hooks()
    }
}

impl Queue for Lossy {
    fn queue(&self, input: QueueInput) -> BoxFuture<'_, Result<QueueResult, WorldError>> {
        self.inner.queue(input)
    }
}

impl Streamer for Lossy {
    fn streams(&self) -> &dyn Streams {
        self
    }
}

fn connection_lost() -> WorldError {
    WorldError {
        code: WorldErrorCode::Internal,
        message: "connection lost after the write".into(),
        ..unsupported("streams.write")
    }
}

/// Executes no delivery.
struct Idle;

impl Executor for Idle {
    fn execute<'a>(
        &'a self,
        _: &'a Runtime,
        _: QueuePayload,
        _: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, workflow::Error>> {
        Box::pin(std::future::pending())
    }
}
