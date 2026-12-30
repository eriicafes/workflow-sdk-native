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
//! A write's meta is `{type: "write", reqId, chunkSeq, numChunks, writerId}`,
//! and its body the chunks, each a u32_be length and its bytes. A close's
//! meta is
//! `{type: "close", reqId}` with an empty body. The server answers each
//! request with `{type: "write_ack" or "close_ack", reqId}`, or
//! `{type: "error", reqId, status, message, retryAfter}`, and may send
//! `{type: "drain", reason, graceMs}` before it closes the socket.
//! `chunkSeq` is the writer's own count of the chunks it sent before the
//! write, and `writerId` names the writer, so that a server can store a write
//! sent again once. Such a server adds `dedupe` to the `write_ack`:
//! `applied`, or `duplicate` for a write it already stored.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use ciborium::value::Value;
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use workflow_sdk_rs_core::protocol::payload::Payload;
use workflow_sdk_rs_core::protocol::world::{WorldError, WorldErrorCode};

use crate::wire::{self, Frame, FrameReader, int, join_chunks, map};
#[cfg(test)]
use crate::worlds::SocketStatus;
use crate::worlds::{BoxFuture, STREAM_UNWRITABLE, StreamWriteSession, world_error};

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

/// How long opening a socket again after the server drained or closed it may
/// take, which a write waits for.
#[cfg(not(test))]
const RECONNECT_TIMEOUT: Duration = Duration::from_millis(250);
/// The tests expect the socket, however slow the machine is.
#[cfg(test)]
const RECONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// How many times in a row a writer opens its socket again without a write
/// acknowledged in between.
const MAX_RECONNECTS: u32 = 3;

/// How long sending a socket's close frame may take.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// How a socket writer is opened.
pub(crate) struct SocketOptions {
    /// The socket's `ws://` or `wss://` URL. Without one, every write goes
    /// through the fallback.
    pub(crate) url: Option<String>,
    /// Makes the headers of an upgrade request.
    pub(crate) headers: Box<dyn Fn() -> Vec<(String, String)> + Send + Sync>,
    /// Writes while the socket opens, when the server declines it or it
    /// fails, and after the server drains it.
    pub(crate) fallback: Box<dyn ResendingSession>,
    /// The longest wait for the reply to one request.
    pub(crate) reply_timeout: Option<Duration>,
    /// Called when the server answers the upgrade with an ordinary HTTP
    /// response, so a caller can stop trying for a while.
    pub(crate) on_decline: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// What a socket writer writes through without its socket. A write names its
/// writer and its position among the writer's chunks, so a server can store
/// one sent again once.
pub(crate) trait ResendingSession: StreamWriteSession {
    /// Identifies the writer in its socket writes.
    fn writer_id(&self) -> &str;

    /// Appends chunks, the first of them the writer's `chunk_seq`-th from 0.
    fn write_at(
        &mut self,
        chunk_seq: usize,
        chunks: Vec<Payload>,
    ) -> BoxFuture<'_, Result<(), WorldError>>;

    /// Is told how the server says it deduplicated an acknowledged write.
    fn acknowledged(&mut self, dedupe: Option<&str>);

    /// Settles the write of `chunks` at `chunk_seq`, which may or may not be
    /// stored because of `reason`, or fails when the writer can't go on.
    fn resend(
        &mut self,
        reason: String,
        chunk_seq: usize,
        chunks: Vec<Payload>,
    ) -> BoxFuture<'_, Result<(), WorldError>>;
}

/// Returns a writer that opens a stream socket in the background and
/// writes through the fallback until it is open. The fallback settles a write
/// whose socket fails before the server acknowledges it. A write that fails
/// fails the writer for good. The writer opens its socket again after the
/// server drains it or closes it while idle.
pub(crate) fn open(options: SocketOptions) -> Box<dyn StreamWriteSession> {
    let mut session = SocketSession {
        options,
        dial: None,
        socket: None,
        req_id: 0,
        chunk_seq: 0,
        reconnects: 0,
        failed: None,
        done: false,
    };
    session.dial(DIAL_TIMEOUT, None, false);
    Box::new(session)
}

/// Waits until `session`'s socket stands at `status`.
#[cfg(test)]
pub(crate) async fn socket_is(session: &dyn StreamWriteSession, status: SocketStatus) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while session.socket() != status {
        let now = session.socket();
        assert!(
            std::time::Instant::now() < deadline,
            "the socket is {now:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Returns the URL of the socket at `path` under `base`, an `http` or
/// `https` URL.
pub(crate) fn socket_url(base: &str, path: &str) -> Option<String> {
    let (scheme, rest) = match base.strip_prefix("https://") {
        Some(rest) => ("wss", rest),
        None => ("ws", base.strip_prefix("http://")?),
    };
    if rest.is_empty() || rest.starts_with('/') {
        return None;
    }
    Some(format!("{scheme}://{}{path}", rest.trim_end_matches('/')))
}

/// Percent-encodes everything but URL-unreserved characters.
pub(crate) fn escape(text: &str) -> String {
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
    options: SocketOptions,
    /// The dial in flight, until it ends.
    dial: Option<Dial>,
    /// The open socket, until it fails, drains or is given up.
    socket: Option<Connection>,
    req_id: i64,
    chunk_seq: usize,
    /// The sockets opened again since the last write a socket acknowledged.
    reconnects: u32,
    /// Why the writer can't go on.
    failed: Option<WorldError>,
    done: bool,
}

/// An attempt to open a socket.
struct Dial {
    task: JoinHandle<Option<Connection>>,
    /// Whether it opens a socket again, which a write waits for.
    reconnect: bool,
}

/// An open socket. Its messages are read as they arrive, so the writer knows
/// when the server ends it, and answers its pings, while no request waits.
struct Connection {
    outgoing: SplitSink<Socket, Message>,
    /// The replies to requests, until the socket ends.
    replies: mpsc::UnboundedReceiver<Reply>,
    /// The reason of the server's drain notice, once it sent one.
    drain: Arc<OnceLock<String>>,
    /// Why the socket ended, once it did.
    end: Arc<OnceLock<String>>,
    reader: JoinHandle<()>,
    /// The upgrade request's `authorization`.
    authorization: Option<String>,
}

impl Connection {
    fn new(socket: Socket, authorization: Option<String>) -> Connection {
        let (outgoing, incoming) = socket.split();
        let (sender, replies) = mpsc::unbounded_channel();
        let (drain, end) = (Arc::new(OnceLock::new()), Arc::new(OnceLock::new()));
        let (noted, ended) = (drain.clone(), end.clone());
        let reader = tokio::spawn(async move {
            let _ = ended.set(read(incoming, &sender, &noted).await);
        });
        Connection {
            outgoing,
            replies,
            drain,
            end,
            reader,
            authorization,
        }
    }

    fn usable(&self) -> bool {
        self.drain.get().is_none() && !self.replies.is_closed()
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

/// Reads a socket until it ends, and returns why it did.
async fn read(
    mut incoming: SplitStream<Socket>,
    replies: &mpsc::UnboundedSender<Reply>,
    drain: &OnceLock<String>,
) -> String {
    loop {
        let data = match incoming.next().await {
            Some(Ok(Message::Binary(data))) => data,
            Some(Ok(Message::Close(_))) | None => return "closed".into(),
            Some(Err(error)) => return error.to_string(),
            Some(Ok(_)) => continue,
        };
        let frame = match FrameReader::default().push(&data) {
            Ok(frames) if frames.len() == 1 => frames.into_iter().next().expect("a frame"),
            _ => return "a message is not one frame".into(),
        };
        let text = |name| wire::text(&frame.meta, name).map(str::to_owned);
        let reply = Reply {
            kind: frame.kind().to_owned(),
            status: wire::integer(&frame.meta, "status").unwrap_or_default() as u16,
            message: text("message").unwrap_or_default(),
            retry_after: text("retryAfter").map_or(Duration::ZERO, |after| retry_after(&after)),
            dedupe: text("dedupe"),
            req_id: wire::integer(&frame.meta, "reqId"),
        };
        match (reply.kind.as_str(), reply.req_id) {
            ("drain", _) => {
                let _ = drain.set(text("reason").unwrap_or_default());
            }
            ("error", None) => return format!("failed with {}: {}", reply.status, reply.message),
            (_, None) => {}
            _ => {
                let _ = replies.send(reply);
            }
        }
    }
}

/// The server's reply to a request.
struct Reply {
    kind: String,
    req_id: Option<i128>,
    status: u16,
    message: String,
    retry_after: Duration,
    dedupe: Option<String>,
}

/// Why a socket request did not complete.
enum Failure {
    /// The socket failed, so the request may or may not have applied.
    Failed(String),
    /// The server refused the request without applying it, for its rate
    /// limit or because it drains the socket.
    NotSent,
    /// The server refused the request with a status of its own.
    Refused(u16, String),
}

impl SocketSession {
    /// Opens a socket in the background, within `timeout`. It does not when
    /// its upgrade request would carry the authorization `expired`.
    fn dial(&mut self, timeout: Duration, expired: Option<String>, reconnect: bool) {
        let Some(url) = self.options.url.clone() else {
            return;
        };
        let headers = (self.options.headers)();
        let on_decline = self.options.on_decline.clone();
        let authorization = headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
            .map(|(_, value)| value.clone());
        if expired.is_some() && expired == authorization {
            return;
        }
        let task = tokio::spawn(async move {
            let mut request = url.into_client_request().ok()?;
            for (name, value) in headers {
                let name = HeaderName::try_from(name).ok()?;
                let value = HeaderValue::try_from(value).ok()?;
                request.headers_mut().insert(name, value);
            }
            match tokio::time::timeout(timeout, tokio_tungstenite::connect_async(request)).await {
                Ok(Ok((socket, _))) => Some(Connection::new(socket, authorization)),
                Ok(Err(tungstenite::Error::Http(_))) => {
                    if let Some(on_decline) = on_decline {
                        on_decline();
                    }
                    None
                }
                _ => None,
            }
        });
        self.dial = Some(Dial { task, reconnect });
    }

    /// Takes the socket once its dial has ended, without waiting for the
    /// first. A socket the server drained or closed is given up, and the
    /// writer waits for a new one.
    async fn ready(&mut self) {
        loop {
            if let Some(dial) = &mut self.dial {
                if !dial.reconnect && !dial.task.is_finished() {
                    return;
                }
                self.socket = (&mut dial.task).await.ok().flatten();
                self.dial = None;
            }
            if self.socket.as_ref().is_none_or(Connection::usable) {
                return;
            }
            self.reconnect().await;
        }
    }

    /// Gives up a socket no request waits on, and opens another, at most [`MAX_RECONNECTS`] times in a row. A server
    /// that drained the socket for its authorization gets a new one or none.
    async fn reconnect(&mut self) {
        let expired = self
            .socket
            .as_ref()
            .filter(|socket| {
                socket
                    .drain
                    .get()
                    .is_some_and(|reason| reason == "auth_expiry")
            })
            .and_then(|socket| socket.authorization.clone());
        self.give_up(CloseCode::Normal, "drained").await;
        if self.reconnects < MAX_RECONNECTS {
            self.reconnects += 1;
            self.dial(RECONNECT_TIMEOUT, expired, true);
        }
    }

    /// Stops a dial in flight and waits for it to end.
    async fn stop_dial(&mut self) {
        if let Some(dial) = self.dial.take() {
            dial.task.abort();
            if let Ok(Some(socket)) = dial.task.await {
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
            let _ = tokio::time::timeout(
                CLOSE_TIMEOUT,
                socket.outgoing.send(Message::Close(Some(frame))),
            )
            .await;
        }
    }

    async fn write_batch(&mut self, chunks: Vec<Vec<u8>>) -> Result<(), WorldError> {
        let count = chunks.len();
        let result = self.write_socket(chunks).await;
        self.chunk_seq += count;
        if let Err(error) = &result {
            self.failed = Some(error.clone());
            self.stop_dial().await;
            self.give_up(CloseCode::Error, "stream write failed").await;
        }
        result
    }

    async fn write_socket(&mut self, chunks: Vec<Vec<u8>>) -> Result<(), WorldError> {
        self.ready().await;
        let seq = self.chunk_seq;
        if self.socket.is_none() {
            return self.options.fallback.write_at(seq, payloads(chunks)).await;
        }
        let body = join_chunks(chunks.iter().map(Vec::as_slice));
        let meta = map(vec![
            ("type", Value::Text("write".into())),
            ("chunkSeq", int(seq as i64)),
            ("numChunks", int(chunks.len() as i64)),
            (
                "writerId",
                Value::Text(self.options.fallback.writer_id().to_owned()),
            ),
        ]);
        let sent = self
            .request_retrying("write_ack", |req_id| {
                let mut meta = meta.clone();
                wire::set(&mut meta, "reqId", int(req_id));
                Frame {
                    meta,
                    body: body.clone(),
                }
            })
            .await;
        let reason = match sent {
            Ok(reply) => {
                self.reconnects = 0;
                self.options.fallback.acknowledged(reply.dedupe.as_deref());
                return Ok(());
            }
            Err(Failure::NotSent) => {
                // The server refused the write without applying it, so it
                // and the writes after it go through the fallback.
                self.give_up(CloseCode::Normal, "throttled").await;
                return self.options.fallback.write_at(seq, payloads(chunks)).await;
            }
            Err(Failure::Refused(status, message)) => {
                let mut error = refusal(status, message);
                if status < 500 {
                    if error.sentinel == "stream_closed" {
                        error.sentinel = STREAM_UNWRITABLE.to_owned();
                    }
                    return Err(error);
                }
                error.message
            }
            Err(Failure::Failed(reason)) => reason,
        };
        // The write may or may not have landed.
        self.give_up(CloseCode::Error, "unknown stream write outcome")
            .await;
        self.options
            .fallback
            .resend(reason, seq, payloads(chunks))
            .await?;
        self.reconnect().await;
        Ok(())
    }

    /// Sends the request `frame` makes for a request ID and waits for
    /// `ack`. A request refused with 429 is sent again under a new ID after
    /// the wait the refusal asks for, until its waits would pass
    /// [`THROTTLE_BUDGET`] or the server drains or ends the socket.
    async fn request_retrying(
        &mut self,
        ack: &str,
        frame: impl Fn(i64) -> Frame,
    ) -> Result<Reply, Failure> {
        let mut waited = Duration::ZERO;
        loop {
            self.req_id += 1;
            let encoded = frame(self.req_id).encode();
            let reply = self.request(encoded).await?;
            match reply.kind.as_str() {
                kind if kind == ack => return Ok(reply),
                "error" if reply.status == 429 => {
                    let wait = reply.retry_after.max(THROTTLE_MIN_WAIT);
                    if waited + wait > THROTTLE_BUDGET || !self.usable() {
                        return Err(Failure::NotSent);
                    }
                    waited += wait;
                    tokio::time::sleep(wait).await;
                    if !self.usable() {
                        return Err(Failure::NotSent);
                    }
                }
                "error" => return Err(Failure::Refused(reply.status, reply.message)),
                kind => return Err(Failure::Failed(format!("unexpected {kind} reply"))),
            }
        }
    }

    fn usable(&self) -> bool {
        self.socket.as_ref().is_some_and(Connection::usable)
    }

    /// Sends `frame` and waits for the reply to it.
    async fn request(&mut self, frame: Vec<u8>) -> Result<Reply, Failure> {
        let req_id = i128::from(self.req_id);
        let Some(socket) = self.socket.as_mut() else {
            return Err(Failure::Failed("stream socket closed".into()));
        };
        let exchange = async {
            if let Err(error) = socket.outgoing.send(Message::Binary(frame.into())).await {
                return Err(Failure::Failed(format!("stream socket failed: {error}")));
            }
            loop {
                match socket.replies.recv().await {
                    Some(reply) if reply.req_id == Some(req_id) => return Ok(reply),
                    // The late reply to a request whose caller gave up.
                    Some(_) => {}
                    None => {
                        let end = socket.end.get().map_or("closed", String::as_str);
                        return Err(Failure::Failed(format!(
                            "stream socket ended before its reply: {end}"
                        )));
                    }
                }
            }
        };
        match self.options.reply_timeout {
            Some(limit) => tokio::time::timeout(limit, exchange)
                .await
                .unwrap_or_else(|_| {
                    let limit = limit.as_secs();
                    Err(Failure::Failed(format!(
                        "stream socket sent no reply within {limit}s"
                    )))
                }),
            None => exchange.await,
        }
    }
}

impl StreamWriteSession for SocketSession {
    #[cfg(test)]
    fn socket(&self) -> SocketStatus {
        match (&self.dial, &self.socket) {
            (Some(dial), _) if dial.task.is_finished() => SocketStatus::Dialed,
            (Some(_), _) => SocketStatus::Dialing,
            (None, Some(socket)) if socket.usable() => SocketStatus::Dialed,
            (None, Some(_)) => SocketStatus::Ended,
            (None, None) => SocketStatus::None,
        }
    }

    fn write(&mut self, chunks: Vec<Payload>) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            if self.done {
                return Err(writer_done());
            }
            if let Some(error) = &self.failed {
                return Err(error.clone());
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
            self.stop_dial().await;
            self.give_up(CloseCode::Normal, "released").await;
            self.options.fallback.release().await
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
            self.options.fallback.dispose().await
        })
    }

    fn close(&mut self) -> BoxFuture<'_, Result<(), WorldError>> {
        Box::pin(async move {
            if self.done {
                return Err(writer_done());
            }
            if let Some(error) = &self.failed {
                return Err(error.clone());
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
                    Ok(_) => {
                        self.done = true;
                        self.give_up(CloseCode::Normal, "closed").await;
                        return self.options.fallback.release().await;
                    }
                    // A close is idempotent, so closing again through the
                    // fallback is harmless if the close landed. It is also
                    // how a close the server failed, or kept refusing for
                    // its rate limit, is sent again.
                    Err(Failure::Failed(_) | Failure::NotSent) => {}
                    Err(Failure::Refused(status, _)) if status >= 500 => {}
                    Err(Failure::Refused(status, message)) => {
                        return Err(refusal(status, message));
                    }
                }
                self.give_up(CloseCode::Away, "socket failed").await;
            }
            self.stop_dial().await;
            self.give_up(CloseCode::Normal, "closed").await;
            self.options.fallback.close().await?;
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
        format!("stream socket request refused with {status}: {message}"),
    );
    error.sentinel = sentinel.to_owned();
    error
}

fn writer_done() -> WorldError {
    world_error(WorldErrorCode::Internal, "stream writer is done")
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

/// Bounds how often a write whose outcome is unknown is sent again. The
/// first resend goes out at once, and each later one waits twice as long as
/// the one before it.
pub(crate) struct Resends {
    /// How many times the write was sent again.
    pub(crate) count: u32,
    started: tokio::time::Instant,
}

impl Resends {
    const MAX: u32 = 4;
    const BASE: Duration = Duration::from_millis(500);
    /// How long after the first a resend may still start, so a step blocked
    /// on the write fails while it still has time to be retried.
    const DEADLINE: Duration = Duration::from_secs(15);

    /// Counts the first resend.
    pub(crate) fn start() -> Resends {
        Resends {
            count: 1,
            started: tokio::time::Instant::now(),
        }
    }

    /// Returns the wait before another resend, which it counts, after one
    /// that failed with `status`, or `None` when that was the last. No
    /// answer, a 5xx and a 429 leave the outcome unknown. Any other answer
    /// is final.
    pub(crate) fn next(&mut self, status: Option<u16>) -> Option<Duration> {
        let unknown = status.is_none_or(|status| status >= 500 || status == 429);
        let wait = Self::BASE * (1 << (self.count - 1));
        if !unknown || self.count == Self::MAX || self.started.elapsed() + wait > Self::DEADLINE {
            return None;
        }
        self.count += 1;
        Some(wait)
    }
}

/// How long a World writes streams without a socket after a server declines
/// one.
pub(crate) const STREAM_SOCKET_PAUSE: Duration = Duration::from_secs(5 * 60);

/// When a World may ask again for what a server declined.
#[derive(Default)]
pub(crate) struct Declined(std::sync::Mutex<Option<std::time::Instant>>);

impl Declined {
    /// Reports whether the World is not to ask yet.
    pub(crate) fn active(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_some_and(|until| std::time::Instant::now() < until)
    }

    /// Notes that a server declined, for `pause`.
    pub(crate) fn note(&self, pause: Duration) {
        *self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) =
            Some(std::time::Instant::now() + pause);
    }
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
        socket_is(&*session, SocketStatus::Dialed).await;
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
            url: Some(url),
            headers: Box::new(Vec::new),
            fallback: Box::new(Recorder(log.clone())),
            reply_timeout: None,
            on_decline: Some(Arc::new(move || *noted.lock().unwrap() = true)),
        });
        socket_is(&*session, SocketStatus::Dialed).await;
        session.write(chunks(&["a"])).await.unwrap();
        assert!(*declined.lock().unwrap());
        assert_eq!(*log.lock().unwrap(), ["write 1"]);
    }

    #[tokio::test]
    async fn a_throttled_write_is_sent_again() {
        let (url, seen) = serve(vec![Reply::Throttle, Reply::Ack]).await;
        let (mut session, log) = session(&url);
        socket_is(&*session, SocketStatus::Dialed).await;
        session.write(chunks(&["a"])).await.unwrap();
        assert_eq!(*seen.lock().unwrap(), ["write 1", "write 1"]);
        assert!(log.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_fallback_settles_a_write_the_socket_loses() {
        let (url, _) = serve(vec![Reply::Drop]).await;
        let (mut session, log) = session(&url);
        socket_is(&*session, SocketStatus::Dialed).await;
        session.write(chunks(&["a", "b"])).await.unwrap();
        session.write(chunks(&["c"])).await.unwrap();
        assert_eq!(*log.lock().unwrap(), ["resend 2", "write 1"]);
    }

    #[tokio::test]
    async fn a_socket_closed_while_idle_loses_no_write() {
        let (url, seen) = serve(vec![Reply::AckThenClose]).await;
        let (mut session, log) = session(&url);
        socket_is(&*session, SocketStatus::Dialed).await;
        session.write(chunks(&["a"])).await.unwrap();
        socket_is(&*session, SocketStatus::Ended).await;
        session.write(chunks(&["b"])).await.unwrap();
        assert_eq!(*seen.lock().unwrap(), ["write 1"]);
        assert_eq!(*log.lock().unwrap(), ["write 1"]);
    }

    #[tokio::test]
    async fn a_drained_socket_hands_later_writes_to_the_fallback() {
        let (url, seen) = serve(vec![Reply::DrainThenAck]).await;
        let (mut session, log) = session(&url);
        socket_is(&*session, SocketStatus::Dialed).await;
        session.write(chunks(&["a"])).await.unwrap();
        session.write(chunks(&["b"])).await.unwrap();
        assert_eq!(*seen.lock().unwrap(), ["write 1"]);
        assert_eq!(*log.lock().unwrap(), ["write 1"]);
    }

    #[tokio::test]
    async fn a_closed_stream_refuses_writes() {
        let (url, _) = serve(vec![Reply::Refuse(409)]).await;
        let (mut session, log) = session(&url);
        socket_is(&*session, SocketStatus::Dialed).await;
        let error = session.write(chunks(&["a"])).await.unwrap_err();
        assert_eq!(error.sentinel, STREAM_UNWRITABLE);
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
    fn socket_urls_keep_the_base_path() {
        assert_eq!(
            socket_url("https://h.example/base/", "/ws?q=1").as_deref(),
            Some("wss://h.example/base/ws?q=1")
        );
        assert_eq!(socket_url("ftp://h", "/ws"), None);
    }

    /// How the fake server answers a request.
    enum Reply {
        Ack,
        Throttle,
        Drop,
        DrainThenAck,
        AckThenClose,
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
                    Reply::AckThenClose => {
                        socket.send(ack).await.unwrap();
                        let _ = socket.close(None).await;
                        return;
                    }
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
            url: Some(url.to_owned()),
            headers: Box::new(|| vec![("authorization".into(), "Bearer t".into())]),
            fallback: Box::new(Recorder(log.clone())),
            reply_timeout: None,
            on_decline: None,
        });
        (session, log)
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

    impl ResendingSession for Recorder {
        fn writer_id(&self) -> &str {
            "wrtr_1"
        }
        fn write_at(
            &mut self,
            _: usize,
            chunks: Vec<Payload>,
        ) -> BoxFuture<'_, Result<(), WorldError>> {
            self.write(chunks)
        }
        fn acknowledged(&mut self, _: Option<&str>) {}
        fn resend(
            &mut self,
            _: String,
            _: usize,
            chunks: Vec<Payload>,
        ) -> BoxFuture<'_, Result<(), WorldError>> {
            self.note(format!("resend {}", chunks.len()))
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
