//! Webhooks: `/.well-known/workflow/v1/webhook/{token}` resumes the webhook
//! that holds the token with a Workflow SDK `Request`, and answers as its
//! metadata says.

use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use workflow_native_core::envelope::{self, Encryption, RunKeys};
use workflow_native_core::protocol::client::{StreamRef, StreamsGetChunksInput};
use workflow_native_core::protocol::entities::Hook;
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::time::Millis;
use workflow_native_core::protocol::world::{StreamsWriteMultiInput, WorldError};

use super::rpc::{Server, get_chunks};
use crate::devalue::Node;
use crate::devalue::node;

/// The largest webhook request body.
pub(crate) const MAX_BODY: usize = 128 << 10;

/// How long one read of a response stream waits.
const POLL_WAIT: Duration = Duration::from_secs(1);

/// The framing of a byte stream whose chunks are each prefixed with their
/// big-endian u32 length.
const FRAMING: &str = "framed-v1";

/// How a webhook responds.
enum Respond {
    /// 202 Accepted.
    Accepted,
    /// The `Response` a step writes to the request's response stream.
    Manual,
    /// A static `Response`.
    Static(Node),
}

/// The answer of a webhook handler.
type Response = http::Response<Bytes>;

/// Answers `/.well-known/workflow/v1/webhook/{token}`, any method, with
/// the token read from the end of the request's path.
pub(crate) async fn handle(server: &Server, request: http::Request<Bytes>) -> Response {
    let path = request.uri().path();
    let token = match path.rfind(super::WEBHOOK_PATH) {
        Some(at) => decode_component(&path[at + super::WEBHOOK_PATH.len()..]),
        None => String::new(),
    };
    match respond(server, &token, request).await {
        Ok(response) | Err(response) => response,
    }
}

async fn respond(
    server: &Server,
    token: &str,
    request: http::Request<Bytes>,
) -> Result<Response, Response> {
    if token.is_empty() || token == "." || token == ".." || token.contains('/') {
        return Err(text(StatusCode::NOT_FOUND, "Hook not found"));
    }
    let hook = match server.hook(token).await {
        Ok(hook) if hook.is_webhook => hook,
        Ok(_) => return Err(text(StatusCode::NOT_FOUND, "Hook not found")),
        Err(failure) if failure.error.sentinel == "hook_not_found" => {
            return Err(text(StatusCode::NOT_FOUND, "Hook not found"));
        }
        Err(failure) => return Err(internal(&failure.error.message)),
    };
    let client = server.client();
    let keys = client
        .run_keys(&hook.run_id, &hook.resume_context.deployment_id)
        .await
        .map_err(|error| internal(&error.to_string()))?;
    let respond = match &hook.metadata {
        Some(metadata) => metadata_of(metadata, keys.as_ref()).map_err(|error| internal(&error))?,
        None => Respond::Accepted,
    };
    let (parts, body) = request.into_parts();
    let too_large = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|length| length.to_str().ok()?.parse::<usize>().ok())
        .is_some_and(|length| length > MAX_BODY);
    if too_large {
        return Err(too_large_response());
    }
    if body.len() > MAX_BODY {
        return Err(too_large_response());
    }
    let world = server.world.as_ref();
    let body_stream = if body.is_empty() {
        None
    } else {
        let name = stream_name();
        let mut chunk = (body.len() as u32).to_be_bytes().to_vec();
        chunk.extend_from_slice(&body);
        let write = StreamsWriteMultiInput {
            run_id: hook.run_id.clone(),
            name: name.clone(),
            chunks: vec![Payload::from(chunk)],
        };
        let streams = world.streams();
        streams
            .write_multi(write)
            .await
            .map_err(|e| internal(&e.message))?;
        let close = StreamRef {
            run_id: hook.run_id.clone(),
            name: name.clone(),
        };
        streams
            .close(close)
            .await
            .map_err(|e| internal(&e.message))?;
        Some(name)
    };
    let response_stream = matches!(respond, Respond::Manual).then(stream_name);
    let value = request_node(
        parts.method.as_str(),
        &request_url(&parts.uri, &parts.headers),
        &parts.headers,
        body_stream.as_deref(),
        response_stream.as_deref(),
    );
    let text_value = node::write(&value);
    let public_key = decode_public_key(&hook.resume_context.encryption_public_key);
    let encryption = match (&public_key, &keys) {
        (Some(key), _) => Encryption::Sealed(key),
        (None, Some(keys)) => Encryption::Run(keys),
        (None, None) => Encryption::None,
    };
    let payload = crate::client::wrap_with(&text_value, encryption);
    if let Err(error) = client.resume(&hook, payload, None).await {
        return Err(refused(server, &hook, token, error).await);
    }
    match respond {
        Respond::Accepted => Ok(http::Response::builder()
            .status(StatusCode::ACCEPTED)
            .body(Bytes::new())
            .expect("a valid response")),
        Respond::Static(response) => Ok(write_response(world, &hook.run_id, &response).await),
        Respond::Manual => {
            let name = response_stream.expect("a manual webhook has a response stream");
            let response = read_response(world, &hook.run_id, &name, keys.as_ref())
                .await
                .map_err(|error| internal(&error))?;
            Ok(write_response(world, &hook.run_id, &response).await)
        }
    }
}

/// The answer to a resume the World refused: 503 when another run took the
/// token over, 404 when the webhook is gone, and 500 otherwise.
async fn refused(server: &Server, hook: &Hook, token: &str, error: WorldError) -> Response {
    match error.sentinel.as_str() {
        "hook_force_claimed" => text(StatusCode::SERVICE_UNAVAILABLE, &error.message),
        "run_expired" | "hook_not_found" | "hook_not_active" => match server.hook(token).await {
            Ok(owner) if owner.hook_id != hook.hook_id => text(
                StatusCode::SERVICE_UNAVAILABLE,
                "the hook's token was claimed by another run",
            ),
            _ => text(StatusCode::NOT_FOUND, "Hook not found"),
        },
        _ => internal(&error.message),
    }
}

/// Reads a webhook's metadata: `{respondWith}`, `"manual"` or a
/// `Response`.
fn metadata_of(metadata: &Payload, keys: Option<&RunKeys>) -> Result<Respond, String> {
    let text = envelope::open(&metadata.0, keys)
        .map_err(|error| format!("workflow: decode webhook metadata: {error}"))?;
    let node = node::parse(&String::from_utf8_lossy(&text))
        .map_err(|error| format!("workflow: decode webhook metadata: {error}"))?;
    match field(&node, "respondWith") {
        None | Some(Node::Null | Node::Undefined) => Ok(Respond::Accepted),
        Some(Node::String(manual)) if manual == "manual" => Ok(Respond::Manual),
        Some(response @ Node::Typed(name, _)) if name == "Response" => {
            Ok(Respond::Static(response.clone()))
        }
        Some(other) => Err(format!(
            "workflow: decode webhook metadata: respondWith is {}",
            other.kind()
        )),
    }
}

/// The `Request` a webhook's hook is resumed with.
fn request_node(
    method: &str,
    url: &str,
    headers: &HeaderMap,
    body: Option<&str>,
    response: Option<&str>,
) -> Node {
    let mut entries: Vec<(String, String)> = headers
        .iter()
        .filter_map(|(name, value)| {
            Some((name.as_str().to_owned(), value.to_str().ok()?.to_owned()))
        })
        .collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));
    let headers = Node::Typed(
        "Headers".into(),
        Box::new(Node::Array(
            entries
                .into_iter()
                .map(|(name, value)| Node::Array(vec![Node::String(name), Node::String(value)]))
                .collect(),
        )),
    );
    let body = body.map_or(Node::Null, |name| {
        Node::Typed(
            "ReadableStream".into(),
            Box::new(Node::Object(vec![
                ("name".into(), Node::String(name.to_owned())),
                ("type".into(), Node::String("bytes".into())),
                ("framing".into(), Node::String(FRAMING.into())),
            ])),
        )
    });
    let mut fields = vec![
        ("method".into(), Node::String(method.to_owned())),
        ("url".into(), Node::String(url.to_owned())),
        ("headers".into(), headers),
        ("body".into(), body),
        ("duplex".into(), Node::String("half".into())),
    ];
    if let Some(name) = response {
        fields.push((
            "responseWritable".into(),
            Node::Typed(
                "WritableStream".into(),
                Box::new(Node::Object(vec![(
                    "name".into(),
                    Node::String(name.to_owned()),
                )])),
            ),
        ));
    }
    Node::Typed("Request".into(), Box::new(Node::Object(fields)))
}

/// Waits for the first `Response` written to a manual webhook request's
/// response stream.
async fn read_response(
    world: &dyn crate::worlds::World,
    run_id: &RunId,
    name: &str,
    keys: Option<&RunKeys>,
) -> Result<Node, String> {
    let mut cursor = None;
    loop {
        let input = StreamsGetChunksInput {
            run_id: run_id.clone(),
            name: name.to_owned(),
            cursor: cursor.take(),
            wait: Some(Millis(POLL_WAIT.as_millis() as u64)),
            ..StreamsGetChunksInput::default()
        };
        let page = get_chunks(world, input)
            .await
            .map_err(|error| error.message)?;
        for chunk in &page.data {
            if let Some(payload) = frames(&chunk.data.0)?.into_iter().next() {
                let text = envelope::open(payload, keys)
                    .map_err(|error| format!("workflow: decode webhook response: {error}"))?;
                return node::parse(&String::from_utf8_lossy(&text))
                    .map_err(|error| format!("workflow: decode webhook response: {error}"));
            }
        }
        if page.done && !page.has_more {
            return Err("workflow: the run did not send a webhook response".into());
        }
        cursor = page.cursor;
    }
}

/// Answers with a `Response` value: its status, headers and body.
async fn write_response(
    world: &dyn crate::worlds::World,
    run_id: &RunId,
    response: &Node,
) -> Response {
    let status = field(response, "status")
        .and_then(Node::float)
        .and_then(|status| StatusCode::from_u16(status as u16).ok())
        .unwrap_or(StatusCode::OK);
    let body = match field(response, "body") {
        Some(Node::Typed(name, value)) if name == "ReadableStream" => {
            match read_body(world, run_id, value).await {
                Ok(body) => body,
                Err(error) => return internal(&error),
            }
        }
        _ => Vec::new(),
    };
    let mut answer = http::Response::builder().status(status);
    for (name, value) in header_pairs(field(response, "headers")) {
        if let (Ok(name), Ok(value)) = (
            HeaderName::try_from(name.as_str()),
            HeaderValue::try_from(value.as_str()),
        ) {
            answer = answer.header(name, value);
        }
    }
    answer
        .body(Bytes::from(body))
        .unwrap_or_else(|error| internal(&error.to_string()))
}

/// Reads a `ReadableStream`'s bytes: its `bodyInit`, or the whole of the run's
/// byte stream it names, once closed.
async fn read_body(
    world: &dyn crate::worlds::World,
    run_id: &RunId,
    stream: &Node,
) -> Result<Vec<u8>, String> {
    let name = match field(stream, "name") {
        Some(Node::String(name)) if !name.is_empty() => name.clone(),
        _ => {
            return Ok(match field(stream, "bodyInit") {
                Some(Node::String(text)) => text.clone().into_bytes(),
                Some(Node::Typed(kind, value)) if kind == "Uint8Array" => match value.as_ref() {
                    Node::String(data) => STANDARD.decode(data).unwrap_or_default(),
                    _ => Vec::new(),
                },
                _ => Vec::new(),
            });
        }
    };
    let framed = matches!(field(stream, "framing"), Some(Node::String(f)) if f == FRAMING);
    let mut out = Vec::new();
    let mut cursor = None;
    loop {
        let input = StreamsGetChunksInput {
            run_id: run_id.clone(),
            name: name.clone(),
            cursor: cursor.take(),
            wait: Some(Millis(POLL_WAIT.as_millis() as u64)),
            ..StreamsGetChunksInput::default()
        };
        let page = get_chunks(world, input).await.map_err(|e| e.message)?;
        for chunk in &page.data {
            if framed {
                for frame in frames(&chunk.data.0)? {
                    out.extend_from_slice(frame);
                }
            } else {
                out.extend_from_slice(&chunk.data.0);
            }
        }
        if page.done && !page.has_more {
            return Ok(out);
        }
        cursor = page.cursor;
    }
}

/// Splits a chunk into the frames it holds.
fn frames(mut chunk: &[u8]) -> Result<Vec<&[u8]>, String> {
    let mut frames = Vec::new();
    while !chunk.is_empty() {
        let length = chunk
            .get(..4)
            .map(|bytes| u32::from_be_bytes(bytes.try_into().expect("four bytes")) as usize)
            .ok_or("a stream frame is cut off")?;
        let frame = chunk
            .get(4..4 + length)
            .ok_or("a stream frame is cut off")?;
        frames.push(frame);
        chunk = &chunk[4 + length..];
    }
    Ok(frames)
}

/// The name and value pairs of a `Headers` value, or of an object of them.
fn header_pairs(headers: Option<&Node>) -> Vec<(String, String)> {
    match headers {
        Some(Node::Typed(name, entries)) if name == "Headers" => match entries.as_ref() {
            Node::Array(entries) => entries
                .iter()
                .filter_map(|entry| match entry {
                    Node::Array(pair) => match pair.as_slice() {
                        [Node::String(name), Node::String(value)] => {
                            Some((name.clone(), value.clone()))
                        }
                        _ => None,
                    },
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        },
        Some(Node::Object(entries)) => entries
            .iter()
            .filter_map(|(name, value)| match value {
                Node::String(value) => Some((name.clone(), value.clone())),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// Returns a field of an object, or of the object a typed value reduces to.
fn field<'a>(node: &'a Node, key: &str) -> Option<&'a Node> {
    match node {
        Node::Object(entries) => entries
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value),
        Node::Typed(_, value) => field(value, key),
        _ => None,
    }
}

/// The absolute URL of a request: the scheme of `X-Forwarded-Proto`, or
/// `http`, and its host.
fn request_url(uri: &http::Uri, headers: &HeaderMap) -> String {
    if uri.scheme().is_some() {
        return uri.to_string();
    }
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(',').next())
        .map(str::trim)
        .filter(|scheme| *scheme == "http" || *scheme == "https")
        .unwrap_or("http");
    let host = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("localhost");
    let path = uri.path_and_query().map_or("/", |path| path.as_str());
    format!("{scheme}://{host}{path}")
}

/// A run's public key from its base64 text, or `None` without one.
fn decode_public_key(text: &str) -> Option<[u8; 32]> {
    STANDARD.decode(text).ok()?.try_into().ok()
}

/// A new stream's name: `strm_` and a ULID.
fn stream_name() -> String {
    format!("strm_{}", crate::client::ulid())
}

fn too_large_response() -> Response {
    text(
        StatusCode::PAYLOAD_TOO_LARGE,
        "workflow: webhook request body is too large",
    )
}

fn internal(message: &str) -> Response {
    text(StatusCode::INTERNAL_SERVER_ERROR, message)
}

fn text(status: StatusCode, message: &str) -> Response {
    http::Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Bytes::from(message.to_owned()))
        .expect("a valid response")
}

/// Decodes a path segment's percent escapes.
fn decode_component(text: &str) -> String {
    let bytes = text.as_bytes();
    let hex = |at: usize| (*bytes.get(at)? as char).to_digit(16);
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && let (Some(high), Some(low)) = (hex(index + 1), hex(index + 2))
        {
            out.push((high * 16 + low) as u8);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}
