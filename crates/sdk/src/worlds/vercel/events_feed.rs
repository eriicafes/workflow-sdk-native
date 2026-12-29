//! The live feed of a run's events over the backend's events socket, as
//! `@workflow/world-vercel`'s `events.subscribe` reads it.
//!
//! The feed opens `/websockets/v1/runs/{runId}` under the World's base URL
//! with the World's headers and `x-workflow-ws-flags: run-heartbeat`, and
//! sends one frame `{reqId, type: "subscribe", afterSlot}` with an empty
//! body. Every message is a frame:
//!
//! ```text
//! frame := u32_be(meta_len) || cbor(meta) || u32_be(body_len) || body
//! ```
//!
//! The backend acknowledges the subscription with a 2xx `status`, naming
//! `heartbeatMs` when it sends heartbeats, or refuses it. It then pushes
//! `{reqId, type: "run_event", slot}` whose body is one event frame, as
//! `events.list` reads them, for each event above `afterSlot`, and ends the
//! feed with a `run_event` that has `end: true`, `status`, `error` and
//! `message`. A heartbeat `{reqId, type: "run_heartbeat", slot}` names the
//! highest slot pushed: one above the last delivered makes the feed read
//! the log after it and deliver what continues the sequence; one under
//! another `reqId` means a later subscription replaced this one. Once
//! acknowledged with heartbeats, no frame for three heartbeats ends the
//! feed.
//!
//! The feed delivers increasing slots, each once, and ends after an error
//! item or when the socket closes. It is not resumed: the runtime also reads
//! the log, so nothing depends on it for correctness. Dropping the feed
//! closes its socket.

use std::time::Duration;

use ciborium::value::Value;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use workflow_sdk_rs_protocol::client::{PaginationOptions, ResolveData};
use workflow_sdk_rs_protocol::event::Event;
use workflow_sdk_rs_protocol::ids::{EventId, RunId};
use workflow_sdk_rs_protocol::world::{EventsListInput, WorldError};

use super::VercelWorld;
use super::errors;
use super::frames::{self, Frames};
use super::storage::read_frames;
use crate::wire::cbor_x::{Map, field, uint};
use crate::worlds::{BoxFuture, EventFeed, EventsSubscribeInput, Storage};

/// How long opening the socket may take.
const DIAL_TIMEOUT: Duration = Duration::from_secs(10);

/// How many heartbeat intervals of silence end a feed.
const HEARTBEAT_SILENCE_FACTOR: u32 = 3;

/// The most events one read that fills a gap asks for.
const GAP_FILL_PAGE_SIZE: u32 = 100;

/// The request ID of the feed's subscription.
const SUBSCRIBE_REQ_ID: u64 = 1;

/// The upgrade header that lists the client's protocol features.
const WS_FLAGS_HEADER: &str = "x-workflow-ws-flags";

/// Events buffered between the socket and the feed's reader.
const FEED_BUFFER: usize = 64;

/// Whether the events socket may be used, as world-vercel decides it:
/// `WORKFLOW_EVENTS_TRANSPORT=http` turns it off unless
/// `WORKFLOW_EVENTS_TRANSPORT_WS_OVERRIDE_WORKFLOWS` names workflows.
fn events_socket_possible() -> bool {
    let http = std::env::var("WORKFLOW_EVENTS_TRANSPORT")
        .is_ok_and(|value| value.trim().eq_ignore_ascii_case("http"));
    let overrides = std::env::var("WORKFLOW_EVENTS_TRANSPORT_WS_OVERRIDE_WORKFLOWS")
        .is_ok_and(|value| value.split(',').any(|name| !name.trim().is_empty()));
    !http || overrides
}

/// The events socket URL of a run under `base`, an `http` or `https` URL.
pub(super) fn events_socket_url(base: &str, run_id: &RunId) -> Option<String> {
    let (scheme, rest) = match base.strip_prefix("https://") {
        Some(rest) => ("wss", rest),
        None => ("ws", base.strip_prefix("http://")?),
    };
    if rest.is_empty() || rest.starts_with('/') {
        return None;
    }
    Some(format!(
        "{scheme}://{}/websockets/v1/runs/{}",
        rest.trim_end_matches('/'),
        super::backend::component(run_id.as_str())
    ))
}

impl VercelWorld {
    /// `events.subscribe`: the run's live feed over the events socket.
    /// There is none through Vercel's API proxy, which does not carry
    /// sockets, or when the events socket is turned off.
    pub(super) fn subscribe_events(
        &self,
        input: EventsSubscribeInput,
    ) -> BoxFuture<'_, Result<Option<EventFeed>, WorldError>> {
        if self.proxy().is_some() || !events_socket_possible() {
            return Box::pin(std::future::ready(Ok(None)));
        }
        let config = self.request_config();
        let Some(url) = events_socket_url(&config.base_url, &input.run_id) else {
            return Box::pin(std::future::ready(Ok(None)));
        };
        let (sender, receiver) = mpsc::channel(FEED_BUFFER);
        let feed = Feed {
            world: self.clone(),
            run_id: input.run_id,
            last: input.after_slot,
            unfilled: input.after_slot,
            sender,
        };
        tokio::spawn(feed.run(url, config.headers, input.after_slot));
        let stream = futures_util::stream::unfold(receiver, |mut receiver| async move {
            let item = receiver.recv().await?;
            Some((item, receiver))
        });
        Box::pin(std::future::ready(Ok(Some(Box::pin(stream) as EventFeed))))
    }
}

/// A feed's socket side.
struct Feed {
    world: VercelWorld,
    run_id: RunId,
    /// The last slot delivered.
    last: u64,
    /// The highest slot a gap fill gave up on: a heartbeat naming it again
    /// does not read again.
    unfilled: u64,
    sender: mpsc::Sender<Result<Event, WorldError>>,
}

/// What a frame came to.
enum Step {
    Continue,
    /// The feed ends with this error.
    Fail(Box<WorldError>),
    /// The reader is gone.
    Stop,
}

impl Feed {
    /// Opens the socket, subscribes and forwards what it pushes until the
    /// feed ends or its reader drops it.
    async fn run(mut self, url: String, headers: Vec<(String, String)>, after_slot: u64) {
        if let Err(error) = self.serve(url, headers, after_slot).await {
            let _ = self.sender.send(Err(error)).await;
        }
    }

    async fn serve(
        &mut self,
        url: String,
        headers: Vec<(String, String)>,
        after_slot: u64,
    ) -> Result<(), WorldError> {
        let run_id = self.run_id.0.clone();
        let fail = |code: &str, message: String| {
            errors::world_error(
                code,
                format!("world-vercel: live feed for {run_id} {message}"),
            )
        };
        let mut request = url
            .into_client_request()
            .map_err(|error| fail("", format!("has no socket URL: {error}")))?;
        for (name, value) in headers
            .into_iter()
            .chain([(WS_FLAGS_HEADER.to_owned(), "run-heartbeat".to_owned())])
        {
            if let (Ok(name), Ok(value)) =
                (HeaderName::try_from(name), HeaderValue::try_from(value))
            {
                request.headers_mut().insert(name, value);
            }
        }
        let socket = tokio::select! {
            _ = self.sender.closed() => return Ok(()),
            dialed = tokio::time::timeout(DIAL_TIMEOUT, tokio_tungstenite::connect_async(request)) => dialed,
        };
        let mut socket = match socket {
            Ok(Ok((socket, _))) => socket,
            Ok(Err(error)) => return Err(fail("", format!("could not open its socket: {error}"))),
            Err(_) => return Err(fail("TIMEOUT", "timed out opening its socket".into())),
        };
        let meta: Map = vec![
            ("reqId".into(), Value::Integer(SUBSCRIBE_REQ_ID.into())),
            ("type".into(), Value::Text("subscribe".into())),
            ("afterSlot".into(), Value::Integer(after_slot.into())),
        ];
        let mut frame = Vec::new();
        frames::frame(&meta, &[], &mut frame);
        socket
            .send(Message::Binary(frame.into()))
            .await
            .map_err(|error| fail("TRANSPORT", format!("could not subscribe: {error}")))?;

        let mut acked = false;
        let mut silence: Option<Duration> = None;
        let mut deadline = tokio::time::Instant::now();
        loop {
            let message = tokio::select! {
                _ = self.sender.closed() => {
                    let _ = socket.close(None).await;
                    return Ok(());
                }
                _ = tokio::time::sleep_until(deadline), if silence.is_some() => {
                    let silence = silence.unwrap_or_default();
                    return Err(fail(
                        "run-feed-silent",
                        format!("went silent: no push or heartbeat for {}ms", silence.as_millis()),
                    ));
                }
                message = socket.next() => message,
            };
            let bytes = match message {
                Some(Ok(Message::Binary(bytes))) => bytes,
                Some(Ok(Message::Close(_))) | None => {
                    return Err(fail("TRANSPORT", "stopped: the socket closed".into()));
                }
                Some(Ok(_)) => continue,
                Some(Err(error)) => {
                    return Err(fail("TRANSPORT", format!("stopped: {error}")));
                }
            };
            let frame = match frames::frames(&bytes) {
                Ok(Frames::Whole(mut frames)) if frames.len() == 1 => frames.remove(0),
                _ => return Err(fail("", "received a malformed frame".into())),
            };
            let kind = field(&frame.meta, "type").and_then(Value::as_text);
            let req_id = uint(field(&frame.meta, "reqId"));
            let step = match kind {
                Some("drain") => Step::Continue,
                Some("run_event") => {
                    if let Some(silence) = silence {
                        deadline = tokio::time::Instant::now() + silence;
                    }
                    self.push(&frame.meta, &frame.body, &fail).await
                }
                Some("run_heartbeat") if acked => {
                    if req_id != Some(SUBSCRIBE_REQ_ID) {
                        Step::Fail(Box::new(fail(
                            "run-feed-replaced",
                            "was replaced by a later subscription on the connection".into(),
                        )))
                    } else {
                        if let Some(silence) = silence {
                            deadline = tokio::time::Instant::now() + silence;
                        }
                        match uint(field(&frame.meta, "slot")) {
                            Some(slot) if slot > self.last && slot > self.unfilled => {
                                self.fill(slot, &fail).await
                            }
                            _ => Step::Continue,
                        }
                    }
                }
                Some("run_heartbeat") => Step::Continue,
                _ if req_id == Some(SUBSCRIBE_REQ_ID) && !acked => {
                    let status = uint(field(&frame.meta, "status"));
                    if status.is_some_and(|status| (200..300).contains(&status)) {
                        acked = true;
                        let heartbeat =
                            uint(field(&frame.meta, "heartbeatMs")).filter(|ms| *ms > 0);
                        if let Some(ms) = heartbeat {
                            let every = Duration::from_millis(ms) * HEARTBEAT_SILENCE_FACTOR;
                            silence = Some(every);
                            deadline = tokio::time::Instant::now() + every;
                        }
                        Step::Continue
                    } else {
                        let status = status.map_or("absent".to_owned(), |s| s.to_string());
                        let kind = kind.unwrap_or("absent");
                        Step::Fail(Box::new(fail(
                            "",
                            format!("subscription refused (status {status}, type {kind})"),
                        )))
                    }
                }
                _ => Step::Continue,
            };
            match step {
                Step::Continue => {}
                Step::Stop => {
                    let _ = socket.close(None).await;
                    return Ok(());
                }
                Step::Fail(error) => {
                    let _ = socket.close(None).await;
                    return Err(*error);
                }
            }
        }
    }

    /// Delivers a pushed event, or ends the feed on the backend's notice.
    async fn push(
        &mut self,
        meta: &Value,
        body: &[u8],
        fail: &impl Fn(&str, String) -> WorldError,
    ) -> Step {
        if field(meta, "end") == Some(&Value::Bool(true)) {
            let status = uint(field(meta, "status"));
            let code = field(meta, "error").and_then(Value::as_text);
            let message = field(meta, "message")
                .and_then(Value::as_text)
                .filter(|message| !message.is_empty())
                .map(|message| format!(": {message}"))
                .unwrap_or_default();
            return Step::Fail(Box::new(fail(
                code.unwrap_or_default(),
                format!(
                    "ended by the backend (status {}, {}){message}",
                    status.map_or("absent".to_owned(), |s| s.to_string()),
                    code.unwrap_or("no code"),
                ),
            )));
        }
        let event = match read_frames(body) {
            Ok((mut events, None)) if events.len() == 1 => events.remove(0),
            _ => {
                return Step::Fail(Box::new(fail(
                    "",
                    "received a malformed run_event frame".into(),
                )));
            }
        };
        if event.run_id != self.run_id {
            return Step::Continue;
        }
        if let Some(slot) = uint(field(meta, "slot")).or_else(|| event.event_id.slot()) {
            if slot <= self.last {
                return Step::Continue;
            }
            self.last = slot;
        }
        self.deliver(event).await
    }

    /// Reads the log after the last delivered slot and delivers what
    /// continues the sequence, up to `through`.
    async fn fill(&mut self, through: u64, fail: &impl Fn(&str, String) -> WorldError) -> Step {
        while self.last < through {
            let input = EventsListInput {
                run_id: self.run_id.clone(),
                pagination: PaginationOptions {
                    cursor: Some(format!("eid:{}", EventId::for_slot(self.last))),
                    limit: Some(GAP_FILL_PAGE_SIZE),
                    sort_order: None,
                },
                resolve_data: ResolveData::All,
            };
            let page = match self.world.events().list(input).await {
                Ok(page) => page,
                Err(error) => {
                    return Step::Fail(Box::new(fail(
                        "run-feed-gap",
                        format!("could not read the events it missed: {}", error.message),
                    )));
                }
            };
            let mut advanced = false;
            for event in page.data {
                if event.run_id != self.run_id {
                    continue;
                }
                let Some(slot) = event.event_id.slot() else {
                    continue;
                };
                if slot <= self.last {
                    continue;
                }
                if slot != self.last + 1 {
                    break;
                }
                self.last = slot;
                advanced = true;
                if let Step::Stop = self.deliver(event).await {
                    return Step::Stop;
                }
            }
            if !advanced {
                self.unfilled = through;
                break;
            }
        }
        Step::Continue
    }

    async fn deliver(&self, event: Event) -> Step {
        match self.sender.send(Ok(event)).await {
            Ok(()) => Step::Continue,
            Err(_) => Step::Stop,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use ciborium::value::Value;
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
    use workflow_sdk_rs_protocol::ids::RunId;

    use super::events_socket_url;
    use crate::worlds::vercel::testing::{Api, RUN, map, step_created_meta, text};
    use crate::worlds::vercel::{Config, VercelWorld};
    use crate::worlds::{EventsSubscribeInput, Storage};

    fn frame(meta: &Value, body: &[u8]) -> Vec<u8> {
        let mut encoded = Vec::new();
        ciborium::ser::into_writer(meta, &mut encoded).unwrap();
        let mut out = Vec::new();
        out.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
        out.extend_from_slice(&encoded);
        out.extend_from_slice(&(body.len() as u32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    fn int(value: u64) -> Value {
        Value::Integer(value.into())
    }

    /// A push of the event at `slot`.
    fn push(req_id: u64, slot: u64) -> Message {
        let event = frame(&step_created_meta(&format!("evnt_{slot:026}")), &[]);
        let meta = map(vec![
            ("reqId", int(req_id)),
            ("type", text("run_event")),
            ("slot", int(slot)),
        ]);
        Message::Binary(frame(&meta, &event).into())
    }

    /// Serves one socket: records its path and headers and the frame it
    /// receives, then sends `script`.
    async fn serve(
        script: Vec<Message>,
    ) -> (
        String,
        Arc<Mutex<Vec<(String, String)>>>,
        Arc<Mutex<Option<Value>>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let subscribe = Arc::new(Mutex::new(None));
        let (headers, received) = (seen.clone(), subscribe.clone());
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let callback = |request: &Request, response: Response| {
                let mut seen = headers.lock().unwrap();
                seen.push((":path".into(), request.uri().to_string()));
                for (name, value) in request.headers() {
                    seen.push((name.to_string(), value.to_str().unwrap_or_default().into()));
                }
                Ok(response)
            };
            let mut socket = tokio_tungstenite::accept_hdr_async(tcp, callback)
                .await
                .unwrap();
            if let Some(Ok(Message::Binary(bytes))) = socket.next().await {
                let length = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
                let meta: Value = ciborium::de::from_reader(&bytes[4..4 + length]).unwrap();
                *received.lock().unwrap() = Some(meta);
            }
            for message in script {
                socket.send(message).await.unwrap();
            }
            // Holds the socket open until the client goes.
            while socket.next().await.is_some() {}
        });
        (format!("http://{address}"), seen, subscribe)
    }

    fn direct(server: &str) -> VercelWorld {
        let world = VercelWorld::new(Config {
            server_url: server.to_owned(),
            ..Config::default()
        })
        .unwrap();
        world.set_oidc_token("oidc");
        world
    }

    #[test]
    fn socket_urls_follow_the_base_url() {
        let run = RunId(RUN.into());
        assert_eq!(
            events_socket_url("https://example.com/api/", &run).unwrap(),
            format!("wss://example.com/api/websockets/v1/runs/{RUN}")
        );
        assert!(events_socket_url("example.com", &run).is_none());
    }

    #[tokio::test]
    async fn the_feed_delivers_pushes_in_slot_order_until_it_is_replaced() {
        let ack = map(vec![
            ("reqId", int(1)),
            ("type", text("subscribe_ack")),
            ("status", int(200)),
            ("heartbeatMs", int(10_000)),
        ]);
        let replaced = map(vec![
            ("reqId", int(2)),
            ("type", text("run_heartbeat")),
            ("slot", int(2)),
        ]);
        let (server, headers, subscribe) = serve(vec![
            Message::Binary(frame(&ack, &[]).into()),
            push(1, 1),
            push(1, 1),
            push(1, 2),
            Message::Binary(frame(&replaced, &[]).into()),
        ])
        .await;
        let world = direct(&server);
        let mut feed = world
            .events()
            .subscribe(EventsSubscribeInput {
                run_id: RunId(RUN.into()),
                after_slot: 0,
            })
            .await
            .unwrap()
            .expect("a direct World has a live feed");
        let first = feed.next().await.unwrap().unwrap();
        assert_eq!(first.event_id.slot(), Some(1));
        let second = feed.next().await.unwrap().unwrap();
        assert_eq!(second.event_id.slot(), Some(2));
        let error = feed.next().await.unwrap().unwrap_err();
        assert_eq!(error.sentinel, "run-feed-replaced", "{error:?}");
        assert!(feed.next().await.is_none());

        let headers = headers.lock().unwrap().clone();
        let header = |name: &str| {
            headers
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.clone())
        };
        assert_eq!(
            header(":path").unwrap(),
            format!("/api/websockets/v1/runs/{RUN}")
        );
        assert_eq!(header("x-workflow-ws-flags").unwrap(), "run-heartbeat");
        assert_eq!(header("authorization").unwrap(), "Bearer oidc");
        let subscribe = subscribe.lock().unwrap().clone().unwrap();
        assert_eq!(
            subscribe,
            map(vec![
                ("reqId", int(1)),
                ("type", text("subscribe")),
                ("afterSlot", int(0)),
            ])
        );
    }

    #[tokio::test]
    async fn the_backend_ends_the_feed_with_its_notice() {
        let ack = map(vec![("reqId", int(1)), ("status", int(200))]);
        let end = map(vec![
            ("reqId", int(1)),
            ("type", text("run_event")),
            ("end", Value::Bool(true)),
            ("status", int(429)),
            ("error", text("throttled")),
            ("message", text("too many reads")),
        ]);
        let (server, _, _) = serve(vec![
            Message::Binary(frame(&ack, &[]).into()),
            Message::Binary(frame(&end, &[]).into()),
        ])
        .await;
        let world = direct(&server);
        let mut feed = world
            .events()
            .subscribe(EventsSubscribeInput {
                run_id: RunId(RUN.into()),
                after_slot: 4,
            })
            .await
            .unwrap()
            .unwrap();
        let error = feed.next().await.unwrap().unwrap_err();
        assert_eq!(error.sentinel, "throttled");
        assert!(error.message.contains("too many reads"), "{error:?}");
    }

    #[tokio::test]
    async fn a_world_behind_the_api_proxy_has_no_feed() {
        let api = Api::start().await;
        let feed = api
            .world
            .events()
            .subscribe(EventsSubscribeInput {
                run_id: RunId(RUN.into()),
                after_slot: 0,
            })
            .await
            .unwrap();
        assert!(feed.is_none());
    }
}
