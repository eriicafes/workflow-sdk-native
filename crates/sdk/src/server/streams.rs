//! Stream reads, the event feed and the stream socket.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::response::Response;
use ciborium::value::Value;
use http::{StatusCode, Uri};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::world::WorldError;

use crate::handlers::rpc::Server;
use crate::handlers::stream_read::query;
use crate::wire::{self, Frame, FrameReader, get, int, map, split_chunks};
use crate::worlds::{
    StreamWriteSession, StreamsCreateWriteSessionInput, World, create_write_session,
};

/// `GET /runs/{runId}/streams/{name}?startIndex=N`: the stream's chunks
/// from `startIndex` as they arrive, in frames.
pub(crate) async fn read(
    State(server): State<Arc<Server>>,
    Path((run_id, name)): Path<(String, String)>,
    uri: Uri,
) -> Response {
    crate::handlers::stream_read::read(server.world.clone(), &run_id, &name, &uri)
        .map(Body::from_stream)
}

/// `GET /runs/{runId}/events?afterSlot=N`: the run's events after the
/// slot as they commit, in frames.
pub(crate) async fn events(
    State(server): State<Arc<Server>>,
    Path(run_id): Path<String>,
    uri: Uri,
) -> Response {
    crate::handlers::events_feed::feed(server.world.clone(), &run_id, &uri).map(Body::from_stream)
}

/// `GET /websockets/v1/runs/{runId}/streams/{name}?writerId=`: a writer's
/// socket.
pub(crate) async fn socket(
    State(server): State<Arc<Server>>,
    Path((run_id, name)): Path<(String, String)>,
    uri: Uri,
    upgrade: WebSocketUpgrade,
) -> Response {
    let Some(writer_id) = query(&uri, "writerId").filter(|writer| !writer.is_empty()) else {
        return Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .body(Body::from("workflow: writerId is required"))
            .expect("a valid response");
    };
    let world = server.world.clone();
    let input = StreamsCreateWriteSessionInput {
        run_id: RunId(run_id),
        name,
        writer_id,
    };
    upgrade.on_upgrade(move |socket| serve_socket(world, input, socket))
}

/// Answers a writer's requests, through one write session, until it
/// closes the stream or the socket. A socket that goes without closing the
/// stream releases the session.
async fn serve_socket(
    world: Arc<dyn World>,
    input: StreamsCreateWriteSessionInput,
    mut socket: WebSocket,
) {
    let mut session = match create_write_session(world, input).await {
        Ok(session) => session,
        Err(_) => {
            let _ = socket.send(Message::Close(None)).await;
            return;
        }
    };
    if serve_session(session.as_mut(), &mut socket).await {
        return;
    }
    let _ = session.release().await;
}

/// Answers a writer's requests until it closes the stream, which returns
/// true, or the socket goes.
async fn serve_session(session: &mut dyn StreamWriteSession, socket: &mut WebSocket) -> bool {
    while let Some(Ok(message)) = socket.recv().await {
        let data = match message {
            Message::Binary(data) => data,
            Message::Close(_) => return false,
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
                    match session
                        .write(chunks.into_iter().map(Payload::from).collect())
                        .await
                    {
                        Ok(_) => (ack("write_ack", request), false),
                        Err(error) => (refusal(request, &error), false),
                    }
                }
                "close" => match session.close().await {
                    Ok(_) => (ack("close_ack", request), true),
                    Err(error) => (refusal(request, &error), false),
                },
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
                return false;
            }
            if close {
                let _ = socket.send(Message::Close(None)).await;
                return true;
            }
        }
    }
    false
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
