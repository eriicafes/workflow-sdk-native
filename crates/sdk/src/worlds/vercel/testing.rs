//! A scripted Vercel workflow API for the World's tests: it answers each
//! request with the next reply it was given and records what it received.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use ciborium::value::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use workflow_sdk_rs_protocol::client::{ClientCall, ClientResult};
use workflow_sdk_rs_protocol::world::{WorldCall, WorldError, WorldResult};

use super::backend::{Method, Request, Response};
use super::storage::ProjectConfig;
use super::{Config, VercelWorld};
use crate::worlds::dispatch;

/// What the API answers a request with.
pub(super) enum Reply {
    Response(Response),
    /// Closes the connection without answering.
    Close,
}

impl From<Response> for Reply {
    fn from(response: Response) -> Self {
        Reply::Response(response)
    }
}

/// The API, and a World that reaches it as Vercel's API proxies it: for the
/// project `prj_1` of `team_1`, with the token `token`.
pub(super) struct Api {
    pub(super) world: VercelWorld,
    replies: Arc<Mutex<VecDeque<Reply>>>,
    requests: Arc<Mutex<Vec<Request>>>,
}

impl Api {
    pub(super) async fn start() -> Api {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let replies = Arc::new(Mutex::new(VecDeque::new()));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let (queued, received) = (replies.clone(), requests.clone());
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, queued.clone(), received.clone()));
            }
        });
        let world = VercelWorld::new(Config {
            vercel_api_url: Some(format!("http://{address}")),
            token: Some("token".into()),
            project_config: Some(ProjectConfig {
                project_id: "prj_1".into(),
                team_id: "team_1".into(),
                ..ProjectConfig::default()
            }),
            ..Config::default()
        })
        .unwrap();
        Api {
            world,
            replies,
            requests,
        }
    }

    /// Answers the next request unanswered with `reply`.
    pub(super) fn reply(&self, reply: impl Into<Reply>) {
        self.replies.lock().unwrap().push_back(reply.into());
    }

    /// Makes a World call.
    pub(super) async fn call(&self, call: serde_json::Value) -> Result<WorldResult, WorldError> {
        let call: WorldCall = serde_json::from_value(call).expect("a World call");
        dispatch::call(&self.world, call).await
    }

    /// Makes a client call.
    pub(super) async fn client(&self, call: serde_json::Value) -> Result<ClientResult, WorldError> {
        let call: ClientCall = serde_json::from_value(call).expect("a client call");
        dispatch::client_call(&self.world, call).await
    }

    /// The requests received, their URLs without the server's origin.
    pub(super) fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }

    /// The only request received.
    pub(super) fn request(&self) -> Request {
        let requests = self.requests();
        assert_eq!(requests.len(), 1, "{requests:?}");
        requests.into_iter().next().unwrap()
    }
}

/// A response with a CBOR body.
pub(super) fn cbor_response(status: u16, body: &Value) -> Response {
    let mut bytes = Vec::new();
    ciborium::ser::into_writer(body, &mut bytes).unwrap();
    Response {
        status,
        headers: vec![("content-type".into(), "application/cbor".into())],
        body: bytes,
    }
}

/// A response with a JSON body.
pub(super) fn json_response(status: u16, body: serde_json::Value) -> Response {
    Response {
        status,
        headers: vec![("content-type".into(), "application/json".into())],
        body: serde_json::to_vec(&body).unwrap(),
    }
}

pub(super) fn map(entries: Vec<(&str, Value)>) -> Value {
    Value::Map(
        entries
            .into_iter()
            .map(|(key, value)| (text(key), value))
            .collect(),
    )
}

pub(super) fn text(value: &str) -> Value {
    Value::Text(value.into())
}

/// A date as `cbor-x` writes it.
pub(super) fn date(seconds: f64) -> Value {
    Value::Tag(1, Box::new(Value::Float(seconds)))
}

/// Reads a field of a map.
pub(super) fn field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    value
        .as_map()?
        .iter()
        .find(|(key, _)| key.as_text() == Some(name))
        .map(|(_, v)| v)
}

/// Answers the requests of one connection.
async fn serve(
    stream: TcpStream,
    replies: Arc<Mutex<VecDeque<Reply>>>,
    requests: Arc<Mutex<Vec<Request>>>,
) {
    let mut stream = BufReader::new(stream);
    loop {
        let mut line = String::new();
        if stream.read_line(&mut line).await.unwrap_or(0) == 0 {
            return;
        }
        let mut parts = line.split_whitespace();
        let method = match parts.next() {
            Some("GET") => Method::Get,
            Some("POST") => Method::Post,
            Some("PUT") => Method::Put,
            Some("PATCH") => Method::Patch,
            Some("DELETE") => Method::Delete,
            _ => return,
        };
        let url = parts.next().unwrap_or_default().to_owned();
        let mut headers = Vec::new();
        loop {
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                headers.push((name.trim().to_ascii_lowercase(), value.trim().to_owned()));
            }
        }
        let length = headers
            .iter()
            .find(|(name, _)| name == "content-length")
            .and_then(|(_, value)| value.parse().ok())
            .unwrap_or(0);
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        requests.lock().unwrap().push(Request {
            method,
            url,
            headers,
            body,
        });
        let reply = replies.lock().unwrap().pop_front();
        let response = match reply {
            Some(Reply::Response(response)) => response,
            Some(Reply::Close) => return,
            None => json_response(500, serde_json::json!({"message": "unscripted"})),
        };
        let mut head = format!("HTTP/1.1 {} Status\r\n", response.status);
        for (name, value) in &response.headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str(&format!("content-length: {}\r\n\r\n", response.body.len()));
        let stream = stream.get_mut();
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.write_all(&response.body).await.unwrap();
    }
}

/// The run the tests read and write.
pub(super) const RUN: &str = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX";

/// A `step_created` event's frame meta, as the World sends it.
pub(super) fn step_created_meta(id: &str) -> Value {
    map(vec![
        ("runId", text(RUN)),
        ("eventId", text(id)),
        ("eventType", text("step_created")),
        ("correlationId", text("step_1")),
        ("createdAt", date(1_742_984_105.076)),
        ("specVersion", Value::Integer(9.into())),
        ("eventData", map(vec![("stepName", text("a"))])),
    ])
}

/// A `step_created` event entity, its input inline.
pub(super) fn event_entity(id: &str) -> Value {
    let mut meta = step_created_meta(id);
    if let Value::Map(entries) = &mut meta {
        for (key, value) in entries.iter_mut() {
            if key.as_text() == Some("eventData")
                && let Value::Map(data) = value
            {
                data.push((text("input"), Value::Bytes(b"devl".to_vec())));
            }
        }
    }
    meta
}

/// The end frame of an events page.
pub(super) fn end(has_more: bool, next: Option<&str>, snapshot: Option<(u64, u64)>) -> Value {
    let mut entries = vec![
        ("_end", Value::Integer(1.into())),
        ("hasMore", Value::Bool(has_more)),
    ];
    if let Some(next) = next {
        entries.push(("next", text(next)));
    }
    if let Some((seq, in_band)) = snapshot {
        entries.push((
            "snapshot",
            map(vec![
                ("seq", Value::Integer(seq.into())),
                ("seqInBand", Value::Integer(in_band.into())),
            ]),
        ));
    }
    map(entries)
}

/// A page of event frames, ending with `end`.
pub(super) fn frames_response(events: &[(Value, Vec<u8>)], end: &Value) -> Response {
    let mut body = Vec::new();
    for (meta, payload) in events {
        frame(meta, payload, &mut body);
    }
    frame(end, &[], &mut body);
    Response {
        status: 200,
        headers: vec![(
            "Content-Type".into(),
            "application/vnd.workflow.v4-frames".into(),
        )],
        body,
    }
}

fn frame(meta: &Value, body: &[u8], out: &mut Vec<u8>) {
    let mut encoded = Vec::new();
    ciborium::ser::into_writer(meta, &mut encoded).unwrap();
    out.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
    out.extend_from_slice(&encoded);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(body);
}
