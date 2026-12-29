//! The stream socket, a writer's WebSocket.

use std::sync::Arc;

use bytes::Bytes;
use ciborium::value::Value;
use futures_util::{SinkExt, StreamExt};
use http::{HeaderMap, StatusCode, Uri, header};
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper_util::rt::TokioIo;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Message, Role, WebSocketConfig};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::world::WorldError;

use super::server::refuse;
use super::{Body, query};
use crate::wire::{self, Frame, FrameReader, get, int, map, split_chunks};
use crate::worlds::{
    StreamWriteDeduper, StreamWriteSession, StreamsCreateWriteSessionInput, World,
    create_stream_write_session,
};

type WebSocket = WebSocketStream<TokioIo<Upgraded>>;

/// The largest message a writer sends.
const MAX_MESSAGE: usize = 16 << 20;

/// Answers `GET <base>/rpc/streams.writeSession?runId=&name=&writerId=`: a
/// writer's socket. It takes the connection over with the upgrade hyper adds
/// to a request's extensions, and answers 501 to a request without one, whose
/// writer then uses the RPC.
pub(super) fn upgrade(
    world: Arc<dyn World>,
    mut request: http::Request<Bytes>,
) -> http::Response<Body> {
    let required = |key| query(request.uri(), key).filter(|value| !value.is_empty());
    let (Some(run_id), Some(writer_id)) = (required("runId"), required("writerId")) else {
        return refuse(StatusCode::BAD_REQUEST, "runId and writerId are required");
    };
    let input = StreamsCreateWriteSessionInput {
        run_id: RunId(run_id),
        name: query(request.uri(), "name").unwrap_or_default(),
        writer_id,
    };
    let Some(accept) = accept_key(request.headers()) else {
        let mut response = refuse(StatusCode::UPGRADE_REQUIRED, "a WebSocket is required");
        response
            .headers_mut()
            .insert(header::UPGRADE, http::HeaderValue::from_static("websocket"));
        return response;
    };
    if !same_origin(request.headers(), request.uri()) {
        return refuse(StatusCode::FORBIDDEN, "the Origin is another host");
    }
    let Some(upgrade) = request.extensions_mut().remove::<OnUpgrade>() else {
        return refuse(
            StatusCode::NOT_IMPLEMENTED,
            "the server does not take WebSockets",
        );
    };
    tokio::spawn(async move {
        let Ok(connection) = upgrade.await else {
            return;
        };
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE))
            .max_frame_size(Some(MAX_MESSAGE));
        let connection = TokioIo::new(connection);
        let socket = WebSocketStream::from_raw_socket(connection, Role::Server, Some(config)).await;
        serve_socket(world, input, socket).await;
    });
    http::Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::CONNECTION, "upgrade")
        .header(header::UPGRADE, "websocket")
        .header(header::SEC_WEBSOCKET_ACCEPT, accept)
        .body(Body::full(Bytes::new()))
        .expect("a valid response")
}

/// The answer to a WebSocket handshake's key, or `None` when the headers ask
/// for no WebSocket.
fn accept_key(headers: &HeaderMap) -> Option<String> {
    let lists = |name, token: &str| {
        headers
            .get_all(name)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(','))
            .any(|value| value.trim().eq_ignore_ascii_case(token))
    };
    let asked = lists(header::CONNECTION, "upgrade")
        && lists(header::UPGRADE, "websocket")
        && lists(header::SEC_WEBSOCKET_VERSION, "13");
    let key = headers.get(header::SEC_WEBSOCKET_KEY)?;
    asked.then(|| derive_accept_key(key.as_bytes()))
}

/// Reports whether a request comes from no web page or from one of the
/// server's own host, since browsers open sockets across origins with the
/// server's cookies.
fn same_origin(headers: &HeaderMap, uri: &Uri) -> bool {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    let host = headers
        .get(header::HOST)
        .and_then(|host| host.to_str().ok())
        .or_else(|| uri.authority().map(|authority| authority.as_str()));
    let origin = origin.to_str().ok().and_then(|it| it.parse::<Uri>().ok());
    match (origin.as_ref().and_then(Uri::authority), host) {
        (Some(origin), Some(host)) => origin.as_str().eq_ignore_ascii_case(host),
        _ => false,
    }
}

/// Answers a writer's requests, through one write session, until it
/// closes the stream or the socket. A socket that goes without closing the
/// stream releases the session.
async fn serve_socket(
    world: Arc<dyn World>,
    input: StreamsCreateWriteSessionInput,
    mut socket: WebSocket,
) {
    let mut session = match create_stream_write_session(world, input).await {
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
    while let Some(Ok(message)) = socket.next().await {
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
                    let chunks = chunks.into_iter().map(Payload::from).collect();
                    let named =
                        wire::text(&frame.meta, "writerId").is_some_and(|id| !id.is_empty());
                    let written = match session.deduper().filter(|_| named) {
                        Some(deduper) => write_dedupe(deduper, chunk_seq(&frame.meta), chunks)
                            .await
                            .map(Some),
                        None => session.write(chunks).await.map(|()| None),
                    };
                    match written {
                        Ok(dedupe) => {
                            let mut reply = ack("write_ack", request);
                            if let Some(dedupe) = dedupe {
                                wire::set(&mut reply.meta, "dedupe", Value::Text(dedupe.into()));
                            }
                            (reply, false)
                        }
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

/// Writes `chunks` and returns the answer's `dedupe`.
pub(super) async fn write_dedupe(
    deduper: &mut dyn StreamWriteDeduper,
    chunk_seq: usize,
    chunks: Vec<Payload>,
) -> Result<&'static str, WorldError> {
    let duplicate = deduper.write_dedupe(chunk_seq, chunks).await?;
    Ok(if duplicate { "duplicate" } else { "applied" })
}

/// A write's `chunkSeq`, 0 when it has none.
pub(super) fn chunk_seq(write: &Value) -> usize {
    wire::integer(write, "chunkSeq")
        .and_then(|seq| seq.try_into().ok())
        .unwrap_or(0)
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
