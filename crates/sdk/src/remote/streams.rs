//! Stream reads and the stream socket.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::response::Response;
use bytes::Bytes;
use ciborium::value::Value;
use http::{HeaderMap, StatusCode, Uri, header};
use tokio::sync::mpsc;
use workflow_native_core::protocol::client::{
    ClientCall, ClientResult, StreamChunk, StreamChunksPage, StreamRef, StreamsGetChunksInput,
};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::time::Millis;
use workflow_native_core::protocol::world::{WorldCall, WorldError, WorldErrorCode};

use super::server::{MAX_WAIT, POLL, Server};
use super::wire::{self, Failure, Frame, FrameReader, get, int, join_chunks, map, split_chunks};
use crate::world::{World, world_error};

/// How long a stream read waits for a chunk before it sends a ping.
const PING_INTERVAL: Duration = Duration::from_secs(10);

/// Reads a page of a stream's chunks, holding the call up to its `wait`,
/// at most 30 seconds, while there is no chunk and the stream is open. A
/// World that answers at once is read again until the wait passes.
pub(crate) async fn get_chunks(
    world: &dyn World,
    mut input: StreamsGetChunksInput,
) -> Result<StreamChunksPage, WorldError> {
    let wait = input
        .wait
        .map_or(Duration::ZERO, |wait| Duration::from_millis(wait.0))
        .min(MAX_WAIT);
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        input.wait = (!left.is_zero()).then_some(Millis(left.as_millis() as u64));
        let page = match world
            .client_call(ClientCall::StreamsGetChunks(input.clone()))
            .await?
        {
            ClientResult::StreamChunks(page) => page,
            _ => {
                return Err(world_error(
                    WorldErrorCode::Internal,
                    "streams.getChunks answered another result",
                ));
            }
        };
        let now = tokio::time::Instant::now();
        if !page.data.is_empty() || page.done || now >= deadline {
            return Ok(page);
        }
        tokio::time::sleep_until((now + POLL).min(deadline)).await;
    }
}

/// `GET /runs/{runId}/streams/{name}?startIndex=N`: the stream's chunks
/// from `startIndex` as they arrive, in frames.
pub(crate) async fn read(
    State(server): State<Arc<Server>>,
    Path((run_id, name)): Path<(String, String)>,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    if let Some(refusal) = server.refuse(&headers) {
        return refusal;
    }
    let start_index = query(&uri, "startIndex")
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0);
    let (sender, mut receiver) = mpsc::channel::<Bytes>(16);
    tokio::spawn(send_stream(
        server.world.clone(),
        RunId(run_id),
        name,
        start_index,
        sender,
    ));
    let body = futures_util::stream::poll_fn(move |context| {
        receiver
            .poll_recv(context)
            .map(|frame| frame.map(Ok::<_, Infallible>))
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CACHE_CONTROL, "no-store")
        .header("x-accel-buffering", "no")
        .body(Body::from_stream(body))
        .expect("a valid response")
}

/// Sends a stream's frames until it ends, the read fails or the reader
/// goes.
async fn send_stream(
    world: Arc<dyn World>,
    run_id: RunId,
    name: String,
    start_index: i64,
    sender: mpsc::Sender<Bytes>,
) {
    let mut cursor: Option<String> = None;
    let mut next = start_index;
    loop {
        let input = StreamsGetChunksInput {
            run_id: run_id.clone(),
            name: name.clone(),
            cursor: cursor.clone(),
            start_index: cursor.is_none().then_some(next),
            limit: None,
            wait: Some(Millis(PING_INTERVAL.as_millis() as u64)),
        };
        let page = match get_chunks(world.as_ref(), input).await {
            Ok(page) => page,
            Err(error) => {
                let meta = map(vec![
                    ("type", Value::Text("error".into())),
                    ("error", wire::rpc_error(&Failure::from(error))),
                ]);
                let _ = sender.send(Frame::meta(meta).encode().into()).await;
                return;
            }
        };
        let mut frames = chunk_frames(&page.data);
        if let Some(last) = page.data.last() {
            next = last.index as i64 + 1;
        }
        let ended = page.done && !page.has_more;
        if ended {
            frames.push(Frame::meta(map(vec![("type", Value::Text("end".into()))])));
        } else if page.data.is_empty() {
            frames.push(Frame::meta(map(vec![("type", Value::Text("ping".into()))])));
        }
        // A page's frames go in one write, so a reader sees the end with
        // the last chunks.
        let bytes: Vec<u8> = frames.iter().flat_map(Frame::encode).collect();
        if sender.send(bytes.into()).await.is_err() {
            return;
        }
        if ended {
            return;
        }
        // A World's cursor continues the read; without one, the next index
        // does.
        cursor = page.cursor.filter(|cursor| !cursor.is_empty());
    }
}

/// The chunks frames of a page: one for each run of consecutive indexes.
fn chunk_frames(chunks: &[StreamChunk]) -> Vec<Frame> {
    let mut frames = Vec::new();
    let mut start = 0;
    while start < chunks.len() {
        let mut end = start + 1;
        while end < chunks.len() && chunks[end].index == chunks[end - 1].index + 1 {
            end += 1;
        }
        let run = &chunks[start..end];
        frames.push(Frame {
            meta: map(vec![
                ("type", Value::Text("chunks".into())),
                ("index", int(run[0].index as i64)),
                ("numChunks", int(run.len() as i64)),
            ]),
            body: join_chunks(run.iter().map(|chunk| chunk.data.0.as_slice())),
        });
        start = end;
    }
    frames
}

/// `GET /websockets/v1/runs/{runId}/streams/{name}?writerId=`: a writer's
/// socket.
pub(crate) async fn socket(
    State(server): State<Arc<Server>>,
    Path((run_id, name)): Path<(String, String)>,
    uri: Uri,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    if let Some(refusal) = server.refuse(&headers) {
        return refusal;
    }
    if query(&uri, "writerId").is_none_or(|writer| writer.is_empty()) {
        return Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .body(Body::from("workflow: writerId is required"))
            .expect("a valid response");
    }
    let world = server.world.clone();
    upgrade.on_upgrade(move |socket| serve_socket(world, RunId(run_id), name, socket))
}

/// Answers a writer's requests until it closes the stream or the socket.
async fn serve_socket(world: Arc<dyn World>, run_id: RunId, name: String, mut socket: WebSocket) {
    while let Some(Ok(message)) = socket.recv().await {
        let data = match message {
            Message::Binary(data) => data,
            Message::Close(_) => return,
            _ => continue,
        };
        let frames = match FrameReader::default().push(&data) {
            Ok(frames) if !frames.is_empty() => frames,
            Ok(_) => vec![],
            Err(error) => {
                let reply = socket_error(None, 400, &error, None);
                let _ = socket.send(Message::Binary(reply.encode().into())).await;
                continue;
            }
        };
        if frames.is_empty() {
            let reply = socket_error(None, 400, "a frame is cut off", None);
            let _ = socket.send(Message::Binary(reply.encode().into())).await;
            continue;
        }
        for frame in frames {
            let request = get(&frame.meta, "reqId").cloned();
            let (reply, close) = match frame.kind() {
                "write" => {
                    let chunks = match split_chunks(&frame.body) {
                        Ok(chunks) => chunks,
                        Err(error) => {
                            let reply = socket_error(request, 400, &error, None);
                            let _ = socket.send(Message::Binary(reply.encode().into())).await;
                            continue;
                        }
                    };
                    let call = WorldCall::StreamsWrite {
                        run_id: run_id.clone(),
                        name: name.clone(),
                        chunks: chunks.into_iter().map(Payload).collect(),
                    };
                    match world.call(call).await {
                        Ok(_) => (ack("write_ack", request), false),
                        Err(error) => (refusal(request, &error), false),
                    }
                }
                "close" => {
                    let call = ClientCall::StreamsClose(StreamRef {
                        run_id: run_id.clone(),
                        name: name.clone(),
                    });
                    match world.client_call(call).await {
                        Ok(_) => (ack("close_ack", request), true),
                        Err(error) => (refusal(request, &error), false),
                    }
                }
                other => (
                    socket_error(request, 400, &format!("unknown frame type {other:?}"), None),
                    false,
                ),
            };
            if socket
                .send(Message::Binary(reply.encode().into()))
                .await
                .is_err()
            {
                return;
            }
            if close {
                let _ = socket.send(Message::Close(None)).await;
                return;
            }
        }
    }
}

fn ack(kind: &str, request: Option<Value>) -> Frame {
    let mut meta = map(vec![("type", Value::Text(kind.to_owned()))]);
    if let Some(request) = request {
        wire::set(&mut meta, "reqId", request);
    }
    Frame::meta(meta)
}

/// The error reply of a refused request: 409 for a closed stream, 404 for
/// a run that is not found, 429 with the seconds to wait for a throttled
/// write.
fn refusal(request: Option<Value>, error: &WorldError) -> Frame {
    let status = wire::status(error);
    let retry_after = (status == 429).then(|| {
        error
            .retry_after
            .map_or(1, |after| after.0.div_ceil(1000).max(1))
            .to_string()
    });
    socket_error(request, status, &error.message, retry_after)
}

fn socket_error(
    request: Option<Value>,
    status: u16,
    message: &str,
    retry_after: Option<String>,
) -> Frame {
    let mut meta = map(vec![
        ("type", Value::Text("error".into())),
        ("status", int(i64::from(status))),
        ("message", Value::Text(message.to_owned())),
    ]);
    if let Some(request) = request {
        wire::set(&mut meta, "reqId", request);
    }
    if let Some(after) = retry_after {
        wire::set(&mut meta, "retryAfter", Value::Text(after));
    }
    Frame::meta(meta)
}

/// Returns a query parameter, percent-decoded.
pub(crate) fn query(uri: &Uri, key: &str) -> Option<String> {
    uri.query()?.split('&').find_map(|pair| {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        (decode_component(name) == key).then(|| decode_component(value))
    })
}

/// Percent-decodes a URL component, reading `+` as a space.
fn decode_component(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' if index + 2 < bytes.len() => {
                match u8::from_str_radix(&text[index + 1..index + 3], 16) {
                    Ok(byte) => {
                        out.push(byte);
                        index += 3;
                        continue;
                    }
                    Err(_) => out.push(b'%'),
                }
            }
            b'+' => out.push(b' '),
            byte => out.push(byte),
        }
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}
