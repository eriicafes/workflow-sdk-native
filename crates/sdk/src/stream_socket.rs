//! Stream writes over the stream socket.
//!
//! A writer that writes a stream many times can hold a WebSocket for its
//! lifetime, in the v1 stream socket protocol (`spec/world-remote.md`).
//! Every message is a frame:
//!
//! ```text
//! frame := u32_be(meta_len) || cbor(meta) || u32_be(body_len) || body
//! ```
//!
//! A write's meta is `{type: "write", reqId, chunkSeq, numChunks}`, and its
//! body the chunks, each a u32_be length and its bytes. A close's meta is
//! `{type: "close", reqId}` with an empty body. The server answers each
//! request with `{type: "write_ack" or "close_ack", reqId}`, or
//! `{type: "error", reqId, status, message, retryAfter}`, and may send
//! `{type: "drain", reason, graceMs}` before it closes the socket.
//! `chunkSeq` is the writer's own count of the chunks it sent before the
//! write, which servers observe but do not enforce.

use std::time::Duration;

use ciborium::value::Value;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::world::{WorldError, WorldErrorCode};

use crate::wire::{self, Frame, FrameReader, int, join_chunks, map};
use crate::worlds::{BoxFuture, StreamWriteSession, world_error};

/// How long opening a socket may take. Writes go through the fallback
/// meanwhile.
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);

/// The most chunk bytes one write message carries. A larger chunk goes
/// alone.
const MESSAGE_BYTES: usize = 1 << 20;

/// The most chunks one write message carries.
const CHUNKS_PER_WRITE: usize = 1000;

/// A request refused with 429 did not apply, so it is sent again under a
/// new request ID after the wait the refusal names, at least this long.
const THROTTLE_MIN_WAIT: Duration = Duration::from_secs(1);

/// The longest one request waits for the server's rate limit in all.
/// Past it, the socket is given up and the request goes through the
/// fallback.
const THROTTLE_BUDGET: Duration = Duration::from_secs(30);

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// How a socket writer is opened.
pub(crate) struct SocketOptions {
    /// The socket's `ws://` or `wss://` URL.
    pub(crate) url: String,
    /// Headers sent with the upgrade request.
    pub(crate) headers: Vec<(String, String)>,
    /// Writes while the socket opens, when the server declines it or it
    /// fails, and after the server drains it.
    pub(crate) fallback: Box<dyn StreamWriteSession>,
    /// Called when the server answers the upgrade with an ordinary HTTP
    /// response, so a caller can stop trying for a while.
    pub(crate) on_decline: Option<Box<dyn FnOnce() + Send>>,
}

/// Returns a writer that opens a stream socket in the background and
/// writes through the fallback until it is open. A write whose socket fails
/// before the server acknowledges it is sent again through the fallback, so
/// a chunk may be stored twice but is never lost.
pub(crate) fn open(options: SocketOptions) -> Box<dyn StreamWriteSession> {
    let SocketOptions {
        url,
        headers,
        fallback,
        on_decline,
    } = options;
    let dial = tokio::spawn(async move {
        let mut request = url.into_client_request().ok()?;
        for (name, value) in headers {
            let name = HeaderName::try_from(name).ok()?;
            let value = HeaderValue::try_from(value).ok()?;
            request.headers_mut().insert(name, value);
        }
        match tokio::time::timeout(DIAL_TIMEOUT, tokio_tungstenite::connect_async(request)).await {
            Ok(Ok((socket, _))) => Some(socket),
            Ok(Err(tungstenite::Error::Http(_))) => {
                if let Some(on_decline) = on_decline {
                    on_decline();
                }
                None
            }
            _ => None,
        }
    });
    Box::new(SocketSession {
        fallback,
        dial: Some(dial),
        socket: None,
        req_id: 0,
        chunk_seq: 0,
        draining: false,
        done: false,
    })
}

/// Returns the URL of the stream socket of a writer of the stream `name`
/// of `run_id`, under `base`, an `http` or `https` URL.
pub(crate) fn socket_url(
    base: &str,
    run_id: &RunId,
    name: &str,
    writer_id: &str,
) -> Option<String> {
    let (scheme, rest) = match base.strip_prefix("https://") {
        Some(rest) => ("wss", rest),
        None => ("ws", base.strip_prefix("http://")?),
    };
    if rest.is_empty() || rest.starts_with('/') {
        return None;
    }
    Some(format!(
        "{scheme}://{}/websockets/v1/runs/{}/streams/{}?writerId={}",
        rest.trim_end_matches('/'),
        escape(&run_id.0),
        escape(name),
        escape(writer_id)
    ))
}

/// Percent-encodes everything but URL-unreserved characters.
fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

struct SocketSession {
    fallback: Box<dyn StreamWriteSession>,
    /// The dial in flight, until it ends.
    dial: Option<JoinHandle<Option<Socket>>>,
    /// The open socket, until it fails, drains or is given up.
    socket: Option<Socket>,
    req_id: i64,
    chunk_seq: i64,
    draining: bool,
    done: bool,
}

/// Why a socket request did not complete.
enum Failure {
    /// The socket failed, so the request may or may not have applied.
    Failed,
    /// The server refused the request without applying it, for its rate
    /// limit or because it drains the socket.
    NotSent,
    /// The server refused the request with a status of its own.
    Refused(u16, String),
}

impl SocketSession {
    /// Takes the socket once the dial has ended, without waiting for it.
    async fn ready(&mut self) {
        if self.dial.as_ref().is_some_and(JoinHandle::is_finished) {
            let dial = self.dial.take().expect("a dial");
            self.socket = dial.await.ok().flatten();
        }
    }

    /// Stops a dial in flight and waits for it to end.
    async fn stop_dial(&mut self) {
        if let Some(dial) = self.dial.take() {
            dial.abort();
            if let Ok(Some(socket)) = dial.await {
                self.socket = Some(socket);
            }
        }
    }

    /// Closes the socket, and writes through the fallback from then on.
    async fn give_up(&mut self, code: CloseCode, reason: &'static str) {
        if let Some(mut socket) = self.socket.take() {
            let frame = CloseFrame {
                code,
                reason: reason.into(),
            };
            let _ = socket.close(Some(frame)).await;
        }
    }

    async fn write_batch(&mut self, chunks: Vec<Vec<u8>>) -> Result<(), WorldError> {
        let count = chunks.len() as i64;
        let result = self.write_socket(chunks).await;
        self.chunk_seq += count;
        result
    }

    async fn write_socket(&mut self, chunks: Vec<Vec<u8>>) -> Result<(), WorldError> {
        self.ready().await;
        if self.socket.is_none() {
            return self.fallback.write(payloads(chunks)).await;
        }
        let body = join_chunks(chunks.iter().map(Vec::as_slice));
        let (seq, count) = (self.chunk_seq, chunks.len() as i64);
        let sent = self
            .request_retrying("write_ack", |req_id| Frame {
                meta: map(vec![
                    ("type", Value::Text("write".into())),
                    ("reqId", int(req_id)),
                    ("chunkSeq", int(seq)),
                    ("numChunks", int(count)),
                ]),
                body: body.clone(),
            })
            .await;
        match sent {
            Ok(()) => {
                if self.draining {
                    self.give_up(CloseCode::Normal, "drained").await;
                }
                Ok(())
            }
            Err(Failure::NotSent) => {
                // The server refused the write without applying it, so it
                // and the writes after it go through the fallback.
                self.give_up(CloseCode::Normal, "throttled").await;
                self.fallback.write(payloads(chunks)).await
            }
            Err(Failure::Failed) => {
                // The write may or may not have landed. Storing it again
                // keeps the chunks, at the cost of a possible duplicate.
                self.give_up(CloseCode::Away, "socket failed").await;
                self.fallback.write(payloads(chunks)).await
            }
            Err(Failure::Refused(status, message)) => Err(refusal(status, message)),
        }
    }

    /// Sends the request `frame` makes for a request ID and waits for
    /// `ack`. A request refused with 429 is sent again under a new ID after
    /// the wait the refusal asks for, until its waits would pass
    /// [`THROTTLE_BUDGET`] or the server drains the socket.
    async fn request_retrying(
        &mut self,
        ack: &str,
        frame: impl Fn(i64) -> Frame,
    ) -> Result<(), Failure> {
        let mut waited = Duration::ZERO;
        loop {
            self.req_id += 1;
            let encoded = frame(self.req_id).encode();
            match self.request(encoded, ack).await {
                Err(Throttled(after)) => {
                    let wait = after.max(THROTTLE_MIN_WAIT);
                    if self.draining || waited + wait > THROTTLE_BUDGET {
                        return Err(Failure::NotSent);
                    }
                    waited += wait;
                    tokio::time::sleep(wait).await;
                }
                Ok(result) => return result,
            }
        }
    }

    /// Sends `frame` and reads messages until the reply to it, noting a
    /// drain notice on the way. A 429 is returned as [`Throttled`].
    async fn request(
        &mut self,
        frame: Vec<u8>,
        ack: &str,
    ) -> Result<Result<(), Failure>, Throttled> {
        let req_id = self.req_id;
        let Some(socket) = self.socket.as_mut() else {
            return Ok(Err(Failure::Failed));
        };
        if socket.send(Message::Binary(frame.into())).await.is_err() {
            return Ok(Err(Failure::Failed));
        }
        loop {
            let data = match socket.next().await {
                Some(Ok(Message::Binary(data))) => data,
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                    return Ok(Err(Failure::Failed));
                }
                Some(Ok(_)) => continue,
            };
            let reply = match FrameReader::default().push(&data) {
                Ok(frames) if frames.len() == 1 => frames.into_iter().next().expect("a frame"),
                _ => return Ok(Err(Failure::Failed)),
            };
            let kind = reply.kind().to_owned();
            let reply_id = wire::integer(&reply.meta, "reqId");
            let status = wire::integer(&reply.meta, "status").unwrap_or_default() as u16;
            let message = wire::text(&reply.meta, "message")
                .unwrap_or_default()
                .to_owned();
            match (kind.as_str(), reply_id) {
                ("drain", _) => self.draining = true,
                ("error", None) => return Ok(Err(Failure::Failed)),
                (_, None) => {}
                (_, Some(id)) if id != i128::from(req_id) => {}
                (kind, _) if kind == ack => return Ok(Ok(())),
                ("error", _) if status == 429 => {
                    let after =
                        wire::text(&reply.meta, "retryAfter").map_or(Duration::ZERO, retry_after);
                    return Err(Throttled(after));
                }
                ("error", _) => return Ok(Err(Failure::Refused(status, message))),
                _ => return Ok(Err(Failure::Failed)),
            }
        }
    }
}

/// A request refused with 429, with the wait it asks for.
struct Throttled(Duration);

impl StreamWriteSession for SocketSession {
    fn write(&mut self, chunks: Vec<Payload>) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            if self.done {
                return Err(writer_done());
            }
            let mut chunks: Vec<Vec<u8>> =
                chunks.into_iter().map(|chunk| chunk.0.to_vec()).collect();
            while !chunks.is_empty() {
                let mut end = 1;
                let mut size = chunks[0].len();
                while end < chunks.len()
                    && end < CHUNKS_PER_WRITE
                    && size + chunks[end].len() <= MESSAGE_BYTES
                {
                    size += chunks[end].len();
                    end += 1;
                }
                let rest = chunks.split_off(end);
                self.write_batch(std::mem::replace(&mut chunks, rest))
                    .await?;
            }
            Ok(())
        })
    }

    fn release(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            if self.done {
                return Ok(());
            }
            self.done = true;
            self.stop_dial().await;
            self.give_up(CloseCode::Normal, "released").await;
            self.fallback.release().await
        })
    }

    fn dispose(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            if self.done {
                return Ok(());
            }
            self.done = true;
            self.stop_dial().await;
            self.give_up(CloseCode::Away, "disposed").await;
            self.fallback.dispose().await
        })
    }

    fn close(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            if self.done {
                return Err(writer_done());
            }
            self.ready().await;
            if self.socket.is_some() {
                let closed = self
                    .request_retrying("close_ack", |req_id| {
                        Frame::meta(map(vec![
                            ("type", Value::Text("close".into())),
                            ("reqId", int(req_id)),
                        ]))
                    })
                    .await;
                match closed {
                    Ok(()) => {
                        self.done = true;
                        self.give_up(CloseCode::Normal, "closed").await;
                        return self.fallback.release().await;
                    }
                    // A close is idempotent, so closing again through the
                    // fallback is harmless if the close landed. It is also
                    // how a close the server failed, or kept refusing for
                    // its rate limit, is sent again.
                    Err(Failure::Failed | Failure::NotSent) => {}
                    Err(Failure::Refused(status, _)) if status >= 500 => {}
                    Err(Failure::Refused(status, message)) => {
                        return Err(refusal(status, message));
                    }
                }
                self.give_up(CloseCode::Away, "socket failed").await;
            }
            self.stop_dial().await;
            self.give_up(CloseCode::Normal, "closed").await;
            self.fallback.close().await?;
            self.done = true;
            Ok(())
        })
    }
}

fn payloads(chunks: Vec<Vec<u8>>) -> Vec<Payload> {
    chunks.into_iter().map(Payload::from).collect()
}

/// The World error of a request the server refused: a closed stream for
/// 409 and 410, a run that is not found for 404.
fn refusal(status: u16, message: String) -> WorldError {
    let (code, sentinel) = match status {
        409 | 410 => (WorldErrorCode::Conflict, "stream_closed"),
        404 => (WorldErrorCode::NotFound, "run_not_found"),
        400 => (WorldErrorCode::InvalidArgument, ""),
        _ => (WorldErrorCode::Internal, ""),
    };
    let mut error = world_error(
        code,
        format!("workflow: stream socket request refused with {status}: {message}"),
    );
    error.sentinel = sentinel.to_owned();
    error
}

fn writer_done() -> WorldError {
    world_error(
        WorldErrorCode::Internal,
        "workflow: stream writer is released",
    )
}

/// Reads a 429's `retryAfter`, a `Retry-After` header's value: seconds, or
/// an HTTP date. It is zero when the refusal names no wait it can read.
fn retry_after(value: &str) -> Duration {
    let value = value.trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Duration::from_secs(seconds);
    }
    let Some(at) = http_date(value) else {
        return Duration::ZERO;
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs() as i64);
    Duration::from_secs(u64::try_from(at - now).unwrap_or(0))
}

/// Reads an HTTP date, `Sun, 06 Nov 1994 08:49:37 GMT`, as Unix seconds.
fn http_date(value: &str) -> Option<i64> {
    let (_, rest) = value.split_once(", ")?;
    let mut parts = rest.split(' ');
    let day: i64 = parts.next()?.parse().ok()?;
    let month = parts.next()?;
    let month = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ]
    .iter()
    .position(|name| *name == month)? as i64
        + 1;
    let year: i64 = parts.next()?.parse().ok()?;
    let mut time = parts
        .next()?
        .split(':')
        .map(|part| part.parse::<i64>().ok());
    let (hour, minute, second) = (time.next()??, time.next()??, time.next()??);
    if parts.next()? != "GMT" {
        return None;
    }
    let days = wire::days_from_civil(year, month, day);
    Some(days * 86_400 + hour * 3600 + minute * 60 + second)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn writes_go_over_the_socket_once_it_is_open() {
        let (url, seen) = serve(vec![Reply::Ack, Reply::Ack]).await;
        let (mut session, log) = session(&url);
        open_socket().await;
        session.write(chunks(&["a", "b"])).await.unwrap();
        session.close().await.unwrap();
        assert_eq!(*seen.lock().unwrap(), ["write 2", "close"]);
        assert_eq!(*log.lock().unwrap(), ["release"]);
    }

    #[tokio::test]
    async fn a_declined_socket_writes_through_the_fallback() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 1024];
            let _ = tokio::io::AsyncReadExt::read(&mut tcp, &mut request).await;
            let _ = tcp
                .write_all(b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n")
                .await;
        });
        let log = Arc::new(Mutex::new(Vec::new()));
        let declined = Arc::new(Mutex::new(false));
        let noted = declined.clone();
        let mut session = open(SocketOptions {
            url,
            headers: vec![],
            fallback: Box::new(Recorder(log.clone())),
            on_decline: Some(Box::new(move || *noted.lock().unwrap() = true)),
        });
        open_socket().await;
        session.write(chunks(&["a"])).await.unwrap();
        assert!(*declined.lock().unwrap());
        assert_eq!(*log.lock().unwrap(), ["write 1"]);
    }

    #[tokio::test]
    async fn a_throttled_write_is_sent_again() {
        let (url, seen) = serve(vec![Reply::Throttle, Reply::Ack]).await;
        let (mut session, log) = session(&url);
        open_socket().await;
        session.write(chunks(&["a"])).await.unwrap();
        assert_eq!(*seen.lock().unwrap(), ["write 1", "write 1"]);
        assert!(log.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_write_the_socket_loses_is_stored_through_the_fallback() {
        let (url, _) = serve(vec![Reply::Drop]).await;
        let (mut session, log) = session(&url);
        open_socket().await;
        session.write(chunks(&["a", "b"])).await.unwrap();
        session.write(chunks(&["c"])).await.unwrap();
        assert_eq!(*log.lock().unwrap(), ["write 2", "write 1"]);
    }

    #[tokio::test]
    async fn a_drained_socket_hands_later_writes_to_the_fallback() {
        let (url, seen) = serve(vec![Reply::DrainThenAck]).await;
        let (mut session, log) = session(&url);
        open_socket().await;
        session.write(chunks(&["a"])).await.unwrap();
        session.write(chunks(&["b"])).await.unwrap();
        assert_eq!(*seen.lock().unwrap(), ["write 1"]);
        assert_eq!(*log.lock().unwrap(), ["write 1"]);
    }

    #[tokio::test]
    async fn a_closed_stream_refuses_writes() {
        let (url, _) = serve(vec![Reply::Refuse(409)]).await;
        let (mut session, log) = session(&url);
        open_socket().await;
        let error = session.write(chunks(&["a"])).await.unwrap_err();
        assert_eq!(error.sentinel, "stream_closed");
        assert!(log.lock().unwrap().is_empty());
    }

    #[test]
    fn retry_after_reads_seconds_and_http_dates() {
        assert_eq!(retry_after(" 3 "), Duration::from_secs(3));
        assert_eq!(
            http_date("Sun, 06 Nov 1994 08:49:37 GMT"),
            Some(784_111_777)
        );
        assert_eq!(retry_after("Sun, 06 Nov 1994 08:49:37 GMT"), Duration::ZERO);
        assert_eq!(retry_after("soon"), Duration::ZERO);
    }

    #[test]
    fn socket_urls_escape_their_parts() {
        let url = socket_url(
            "https://h.example/v1/workflow/",
            &RunId("wrun_1".into()),
            "a b",
            "w",
        );
        assert_eq!(
            url.as_deref(),
            Some("wss://h.example/v1/workflow/websockets/v1/runs/wrun_1/streams/a%20b?writerId=w")
        );
        assert_eq!(socket_url("ftp://h", &RunId("r".into()), "n", "w"), None);
    }

    /// How the fake server answers a request.
    enum Reply {
        Ack,
        Throttle,
        Drop,
        DrainThenAck,
        Refuse(i64),
    }

    /// Serves one socket that answers its requests with `replies` in turn,
    /// and returns its URL and the requests it saw.
    async fn serve(replies: Vec<Reply>) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(tcp).await.unwrap();
            for reply in replies {
                let Some(Ok(Message::Binary(data))) = socket.next().await else {
                    return;
                };
                let frame = FrameReader::default().push(&data).unwrap().remove(0);
                let kind = frame.kind().to_owned();
                let count = wire::integer(&frame.meta, "numChunks");
                log.lock().unwrap().push(match count {
                    Some(count) => format!("{kind} {count}"),
                    None => kind.clone(),
                });
                let req_id = wire::get(&frame.meta, "reqId").cloned().unwrap();
                let answer = |meta: Vec<(&str, Value)>| {
                    let mut meta = map(meta);
                    wire::set(&mut meta, "reqId", req_id.clone());
                    Message::Binary(Frame::meta(meta).encode().into())
                };
                let ack = answer(vec![("type", Value::Text(format!("{kind}_ack")))]);
                let message = match reply {
                    Reply::Ack => ack,
                    Reply::Drop => return,
                    Reply::Throttle => answer(vec![
                        ("type", Value::Text("error".into())),
                        ("status", int(429)),
                        ("retryAfter", Value::Text("0".into())),
                    ]),
                    Reply::Refuse(status) => answer(vec![
                        ("type", Value::Text("error".into())),
                        ("status", int(status)),
                        ("message", Value::Text("refused".into())),
                    ]),
                    Reply::DrainThenAck => {
                        let drain = map(vec![("type", Value::Text("drain".into()))]);
                        let drain = Message::Binary(Frame::meta(drain).encode().into());
                        socket.send(drain).await.unwrap();
                        ack
                    }
                };
                if socket.send(message).await.is_err() {
                    return;
                }
            }
            // Hold the socket until the writer closes it.
            while let Some(Ok(_)) = socket.next().await {}
        });
        (url, seen)
    }

    fn session(url: &str) -> (Box<dyn StreamWriteSession>, Arc<Mutex<Vec<String>>>) {
        let log = Arc::new(Mutex::new(Vec::new()));
        let session = open(SocketOptions {
            url: url.to_owned(),
            headers: vec![("authorization".into(), "Bearer t".into())],
            fallback: Box::new(Recorder(log.clone())),
            on_decline: None,
        });
        (session, log)
    }

    /// Lets the background dial finish.
    async fn open_socket() {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    fn chunks(texts: &[&str]) -> Vec<Payload> {
        texts
            .iter()
            .map(|text| Payload::from(text.as_bytes().to_vec()))
            .collect()
    }

    /// A fallback that records what it is asked to do.
    struct Recorder(Arc<Mutex<Vec<String>>>);

    impl Recorder {
        fn note(&self, what: String) -> BoxFuture<'static, Result<(), WorldError>> {
            self.0.lock().unwrap().push(what);
            Box::pin(std::future::ready(Ok(())))
        }
    }

    impl StreamWriteSession for Recorder {
        fn write(&mut self, chunks: Vec<Payload>) -> BoxFuture<'_, Result<(), WorldError>> {
            self.note(format!("write {}", chunks.len()))
        }
        fn release(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
            self.note("release".into())
        }
        fn dispose(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
            self.note("dispose".into())
        }
        fn close(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
            self.note("close".into())
        }
    }
}
