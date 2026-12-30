use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use ciborium::value::Value;
use workflow_sdk_rs_core::protocol::ids::RunId;

use super::super::{Config, Environment};
use super::*;
use crate::stream_socket::socket_is;
use crate::wire::{self, Frame, FrameReader, int, map};
use crate::worlds::SocketStatus;

/// Stores one stream and deduplicates its writes per writer. It answers each
/// write as its script says, in turn, and stores and acknowledges it
/// otherwise.
#[derive(Default)]
struct Backend {
    /// Whether it stores writes without deduplicating them.
    silent: bool,
    declines: bool,
    script: VecDeque<&'static str>,
    stored: Vec<String>,
    applied: HashMap<String, usize>,
    /// The writes received: transport, position and whether it is a resend.
    writes: Vec<String>,
    sockets: usize,
    /// Whether it ends or drains the socket behind the reply it sends.
    ends: bool,
}

type Shared = Arc<Mutex<Backend>>;

impl Backend {
    /// Notes a write and returns how to answer it.
    fn next(&mut self, write: String) -> &'static str {
        self.writes.push(write);
        self.script.pop_front().unwrap_or("ack")
    }

    /// Stores a write once per writer and position.
    fn apply(&mut self, writer: &str, seq: usize, mut body: &[u8]) -> Option<&'static str> {
        if !self.silent && seq < self.applied.get(writer).copied().unwrap_or_default() {
            return Some("duplicate");
        }
        let mut count = 0;
        while !body.is_empty() {
            let size = u32::from_be_bytes(body[..4].try_into().unwrap()) as usize;
            let chunk = String::from_utf8(body[4..4 + size].to_vec()).unwrap();
            self.stored.push(chunk);
            body = &body[4 + size..];
            count += 1;
        }
        self.applied.insert(writer.to_owned(), seq + count);
        (!self.silent).then_some("applied")
    }
}

async fn append(State(backend): State<Shared>, headers: HeaderMap, body: Bytes) -> Response {
    let header = |name| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned()
    };
    let mut backend = backend.lock().unwrap();
    let seq = header("x-stream-chunk-seq");
    let resend = match header("x-stream-write-resend").as_str() {
        "true" => " resend",
        _ => "",
    };
    let step = backend.next(format!("http {seq}{resend}"));
    if let Ok(status) = step.parse() {
        return StatusCode::from_u16(status).unwrap().into_response();
    }
    if step == "lost" {
        return lost();
    }
    let writer = header("x-stream-writer-id");
    let dedupe = backend.apply(&writer, seq.parse().unwrap(), &body);
    if step == "applied-lost" {
        return lost();
    }
    match dedupe {
        Some(dedupe) => [("x-stream-write-dedupe", dedupe)].into_response(),
        None => ().into_response(),
    }
}

/// A response whose body fails, so its connection drops before it is whole.
fn lost() -> Response {
    let failed = futures_util::stream::iter([Err::<Bytes, _>(std::io::Error::other("dropped"))]);
    axum::body::Body::from_stream(failed).into_response()
}

async fn upgrade(
    State(backend): State<Shared>,
    Path(_): Path<(String, String)>,
    upgrade: WebSocketUpgrade,
) -> Response {
    {
        let mut backend = backend.lock().unwrap();
        backend.sockets += 1;
        if backend.declines {
            return StatusCode::NOT_FOUND.into_response();
        }
    }
    upgrade.on_upgrade(move |socket| serve(backend, socket))
}

async fn serve(backend: Shared, mut socket: WebSocket) {
    while let Some(Ok(Message::Binary(data))) = socket.recv().await {
        let frame = FrameReader::default().push(&data).unwrap().remove(0);
        let integer = |name| wire::integer(&frame.meta, name).unwrap_or_default();
        let answer = |kind: &str, mut meta: Vec<(&str, Value)>| {
            meta.push(("type", Value::Text(kind.into())));
            meta.push(("reqId", int(integer("reqId") as i64)));
            Message::Binary(Frame::meta(map(meta)).encode().into())
        };
        if frame.kind() == "close" {
            let _ = socket.send(answer("close_ack", vec![])).await;
            continue;
        }
        let seq = integer("chunkSeq") as usize;
        let (step, dedupe) = {
            let mut backend = backend.lock().unwrap();
            let step = backend.next(format!("ws {seq}"));
            backend.ends = step.starts_with("ack-then");
            let writer = wire::text(&frame.meta, "writerId").unwrap();
            let applies = step != "lost" && step.parse::<u16>().is_err();
            let dedupe = applies
                .then(|| backend.apply(writer, seq, &frame.body))
                .flatten();
            (step, dedupe)
        };
        if let Ok(status) = step.parse::<i64>() {
            let meta = vec![
                ("status", int(status)),
                ("message", Value::Text("refused".into())),
            ];
            let _ = socket.send(answer("error", meta)).await;
            continue;
        }
        if step.ends_with("lost") {
            return;
        }
        let dedupe = dedupe.map(|dedupe| ("dedupe", Value::Text(dedupe.into())));
        let _ = socket
            .send(answer("write_ack", dedupe.into_iter().collect()))
            .await;
        let drain = match step {
            "ack-then-close" => {
                let _ = socket.send(Message::Close(None)).await;
                return;
            }
            "ack-then-drain" => "max_duration",
            "ack-then-drain-auth" => "auth_expiry",
            _ => continue,
        };
        let drain = map(vec![
            ("type", Value::Text("drain".into())),
            ("reason", Value::Text(drain.into())),
        ]);
        let _ = socket
            .send(Message::Binary(Frame::meta(drain).encode().into()))
            .await;
    }
}

/// Returns a writer of `backend`'s stream whose socket has opened or been
/// declined.
async fn open(backend: Backend) -> (Box<dyn StreamWriteSession>, Shared) {
    let backend = Arc::new(Mutex::new(backend));
    let router = axum::Router::new()
        .route("/api/v2/runs/{run}/stream/{name}", put(append))
        .route("/api/websockets/v1/runs/{run}/streams/{name}", get(upgrade))
        .with_state(backend.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await });
    let world = VercelWorld::new_in(
        Config::default(),
        Environment {
            server_url: format!("http://{address}"),
            ..Environment::read()
        },
    )
    .unwrap();
    world.set_oidc_token("t");
    let input = StreamsCreateWriteSessionInput {
        run_id: RunId("wrun_1".into()),
        name: "out".into(),
        writer_id: "wrtr_1".into(),
    };
    let writer = world.write_session(input).unwrap();
    socket_is(&*writer, SocketStatus::Dialed).await;
    (writer, backend)
}

fn backend(script: &[&'static str]) -> Backend {
    Backend {
        script: script.iter().copied().collect(),
        ..Backend::default()
    }
}

/// Writes each text as one chunk of its own write, and lets what the server
/// sends behind a reply arrive.
async fn write(
    writer: &mut dyn StreamWriteSession,
    backend: &Shared,
    texts: &[&str],
) -> Result<(), WorldError> {
    for text in texts {
        let chunk = Payload::from(text.as_bytes().to_vec());
        writer.write(vec![chunk]).await?;
        let ends = std::mem::take(&mut backend.lock().unwrap().ends);
        if ends {
            socket_is(writer, SocketStatus::Ended).await;
        }
    }
    Ok(())
}

async fn settles(backend: Backend, writes: &[&str], sockets: usize) {
    let (mut writer, backend) = open(backend).await;
    write(&mut *writer, &backend, &["a", "b", "c"])
        .await
        .unwrap();
    let backend = backend.lock().unwrap();
    assert_eq!(backend.stored, ["a", "b", "c"], "{:?}", backend.writes);
    assert_eq!(backend.writes, writes);
    assert_eq!(backend.sockets, sockets);
}

#[tokio::test]
async fn a_lost_write_is_stored_once() {
    let once = ["ws 0", "ws 1", "http 1 resend", "ws 2"];
    tokio::join!(
        settles(backend(&["ack", "applied-lost"]), &once, 2),
        settles(backend(&["ack", "lost"]), &once, 2),
        settles(backend(&["ack", "503"]), &once, 2),
        settles(
            backend(&["ack", "applied-lost", "503", "lost"]),
            &[
                "ws 0",
                "ws 1",
                "http 1 resend",
                "http 1 resend",
                "http 1 resend",
                "ws 2"
            ],
            2
        ),
        settles(
            Backend {
                declines: true,
                ..backend(&["ack", "applied-lost"])
            },
            &["http 0", "http 1", "http 1 resend", "http 2"],
            1
        ),
    );
}

async fn fails(backend: Backend, resends: usize) {
    let (mut writer, backend) = open(backend).await;
    let error = write(&mut *writer, &backend, &["a", "b"])
        .await
        .unwrap_err();
    assert_eq!(
        error.name.as_deref(),
        Some("StreamWriteOutcomeUnknownError")
    );
    let expected = match resends {
        0 => "the backend has not confirmed it can deduplicate a resend".to_owned(),
        _ => format!("; {resends} resend(s) did not settle it: "),
    };
    assert!(error.message.contains(&expected), "{}", error.message);
    assert!(!crate::client::world_failure(error.clone()).is_fatal());
    // The writer takes no write that could land ahead of the lost one.
    let before = backend.lock().unwrap().writes.len();
    assert_eq!(before, 2 + resends);
    assert_eq!(
        write(&mut *writer, &backend, &["c"]).await.unwrap_err(),
        error
    );
    assert_eq!(writer.close().await.unwrap_err(), error);
    assert_eq!(backend.lock().unwrap().writes.len(), before);
}

#[tokio::test]
async fn a_lost_write_that_cannot_be_settled_fails_the_writer() {
    let silent = Backend {
        silent: true,
        ..backend(&["ack", "applied-lost"])
    };
    tokio::join!(
        fails(silent, 0),
        fails(backend(&["ack", "lost", "lost", "503", "lost", "lost"]), 4),
        fails(backend(&["ack", "lost", "412"]), 1),
        fails(backend(&["ack", "lost", "400"]), 1),
    );
}

#[tokio::test]
async fn a_stream_that_takes_no_more_chunks_fails_the_step_for_good() {
    for script in [&["ack", "409"][..], &["ack", "lost", "409"]] {
        let (mut writer, backend) = open(backend(script)).await;
        let error = write(&mut *writer, &backend, &["a", "b"])
            .await
            .unwrap_err();
        assert!(crate::client::world_failure(error).is_fatal(), "{script:?}");
    }
}

#[tokio::test]
async fn a_socket_that_ends_while_idle_is_opened_again() {
    for (step, writes, sockets) in [
        ("ack-then-close", ["ws 0", "ws 1", "ws 2"], 2),
        ("ack-then-drain", ["ws 0", "ws 1", "ws 2"], 2),
        // The World's token is the one the server drained the socket for.
        ("ack-then-drain-auth", ["ws 0", "http 1", "http 2"], 1),
    ] {
        // Without deduplication, a lost write would fail the writer.
        let silent = Backend {
            silent: true,
            ..backend(&[step])
        };
        settles(silent, &writes, sockets).await;
    }
}

#[tokio::test]
async fn each_http_request_names_its_own_range() {
    let declines = Backend {
        declines: true,
        ..Backend::default()
    };
    let (mut writer, backend) = open(declines).await;
    write(&mut *writer, &backend, &["a"]).await.unwrap();
    let many = vec![Payload::from(Vec::new()); MAX_CHUNKS_PER_STREAM_WRITE + 1];
    writer.write(many).await.unwrap();
    assert_eq!(
        backend.lock().unwrap().writes,
        ["http 0", "http 1", "http 1001"]
    );
}
