//! Webhooks: `/.well-known/workflow/v1/webhook/{token}` resumes the webhook
//! that holds the token with a Workflow SDK `Request`, and answers as its
//! metadata says.

use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use workflow_native_core::envelope::{self, Encryption, RunKeys};
use workflow_native_core::protocol::client::StreamRef;
use workflow_native_core::protocol::entities::Hook;
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::world::{StreamsWriteMultiInput, WorldError, WorldErrorCode};

use super::rpc::Server;
use crate::Error;
use crate::client::{Client, world_failure};
use crate::devalue::Node;
use crate::devalue::node;
use crate::reader::{FRAMED_V1, read_byte_stream, read_first_frame};
use crate::worlds::HooksGetByTokenInput;

/// The largest webhook request body.
pub(crate) const MAX_BODY: usize = 128 << 10;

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

/// Why a webhook request was not answered by its webhook: the status the
/// handler answers with and the error [`Client::resume_webhook`] returns.
pub(crate) struct Refusal {
    pub(crate) status: StatusCode,
    pub(crate) error: Error,
}

impl Refusal {
    fn new(status: StatusCode, error: Error) -> Self {
        Refusal { status, error }
    }

    /// No active webhook holds the token, as the Workflow SDK's
    /// `HookNotFoundError`, whose message names no token.
    fn not_found() -> Self {
        Refusal::new(
            StatusCode::NOT_FOUND,
            Error::named("HookNotFoundError", "Hook not found"),
        )
    }

    fn internal(message: impl Into<String>) -> Self {
        Refusal::new(StatusCode::INTERNAL_SERVER_ERROR, Error::new(message))
    }

    /// The handler's answer: the status and the error's message.
    fn response(&self) -> Response {
        text(self.status, self.error.message())
    }
}

/// Answers `/.well-known/workflow/v1/webhook/{token}`, any method, with
/// the token read from the end of the request's path.
pub(crate) async fn handle(server: &Server, request: http::Request<Bytes>) -> Response {
    let path = request.uri().path();
    let token = match path.rfind(super::WEBHOOK_PATH) {
        Some(at) => decode_component(&path[at + super::WEBHOOK_PATH.len()..]),
        None => String::new(),
    };
    match resume(&server.client(), &token, request).await {
        Ok(response) => response,
        Err(refusal) => refusal.response(),
    }
}

/// Resumes the webhook that holds `token` with a request, as the Workflow
/// SDK's `resumeWebhook` does, and returns the response its metadata says:
/// 202 Accepted, its static `Response`, or the `Response` a step writes.
///
/// It refuses with 404 when no active webhook holds the token, a hook that
/// is not a webhook included, 413 for a body over [`MAX_BODY`], 503 when
/// another run took the token over, and 500 otherwise.
pub(crate) async fn resume(
    client: &Client,
    token: &str,
    request: http::Request<Bytes>,
) -> Result<Response, Refusal> {
    if token.is_empty() || token == "." || token == ".." || token.contains('/') {
        return Err(Refusal::not_found());
    }
    let hook = match lookup(client, token).await {
        Ok(hook) if hook.is_webhook => hook,
        Ok(_) => return Err(Refusal::not_found()),
        Err(error) if gone(&error) => return Err(Refusal::not_found()),
        Err(error) => {
            return Err(Refusal::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                world_failure(error),
            ));
        }
    };
    let keys = client
        .run_keys(&hook.run_id, &hook.resume_context.deployment_id)
        .await
        .map_err(|error| Refusal::new(StatusCode::INTERNAL_SERVER_ERROR, error))?;
    let respond = match &hook.metadata {
        Some(metadata) => metadata_of(metadata, keys.as_ref())?,
        None => Respond::Accepted,
    };
    let (parts, body) = request.into_parts();
    let too_large = parts
        .headers
        .get(header::CONTENT_LENGTH)
        .and_then(|length| length.to_str().ok()?.parse::<usize>().ok())
        .is_some_and(|length| length > MAX_BODY);
    if too_large || body.len() > MAX_BODY {
        return Err(Refusal::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            Error::new("workflow: webhook request body is too large"),
        ));
    }
    let world = &client.world;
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
            .map_err(|e| Refusal::new(StatusCode::INTERNAL_SERVER_ERROR, world_failure(e)))?;
        let close = StreamRef {
            run_id: hook.run_id.clone(),
            name: name.clone(),
        };
        streams
            .close(close)
            .await
            .map_err(|e| Refusal::new(StatusCode::INTERNAL_SERVER_ERROR, world_failure(e)))?;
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
        return Err(refused(client, &hook, token, error).await);
    }
    match respond {
        Respond::Accepted => Ok(http::Response::builder()
            .status(StatusCode::ACCEPTED)
            .body(Bytes::new())
            .expect("a valid response")),
        Respond::Static(response) => write_response(world, &hook.run_id, &response).await,
        Respond::Manual => {
            let name = response_stream.expect("a manual webhook has a response stream");
            let response = read_response(world, &hook.run_id, &name, keys.as_ref()).await?;
            write_response(world, &hook.run_id, &response).await
        }
    }
}

/// Looks a hook up by its token.
async fn lookup(client: &Client, token: &str) -> Result<Hook, WorldError> {
    let input = HooksGetByTokenInput {
        token: token.to_owned(),
        ..HooksGetByTokenInput::default()
    };
    client.world.hooks().get_by_token(input).await
}

/// Reports whether a World refused a lookup or a resume because the hook
/// is gone.
fn gone(error: &WorldError) -> bool {
    error.code == WorldErrorCode::NotFound || error.sentinel == "hook_not_found"
}

/// The refusal of a resume the World refused: 503 when another run took
/// the token over, 404 when the webhook is gone, and 500 otherwise.
async fn refused(client: &Client, hook: &Hook, token: &str, error: WorldError) -> Refusal {
    match error.sentinel.as_str() {
        "hook_force_claimed" => {
            Refusal::new(StatusCode::SERVICE_UNAVAILABLE, claimed(error.message))
        }
        "run_expired" | "hook_not_found" | "hook_not_active" => match lookup(client, token).await {
            Ok(owner) if owner.hook_id != hook.hook_id => Refusal::new(
                StatusCode::SERVICE_UNAVAILABLE,
                claimed(format!(
                    "Hook token \"{token}\" was claimed by run {}",
                    owner.run_id
                )),
            ),
            Ok(_) => Refusal::not_found(),
            Err(error) if gone(&error) => Refusal::not_found(),
            Err(error) => Refusal::new(StatusCode::INTERNAL_SERVER_ERROR, world_failure(error)),
        },
        _ if error.code == WorldErrorCode::NotFound => Refusal::not_found(),
        _ => Refusal::new(StatusCode::INTERNAL_SERVER_ERROR, world_failure(error)),
    }
}

/// The error of a resume whose token another run took over, as the
/// Workflow SDK's `HookForceClaimedError`.
fn claimed(message: String) -> Error {
    Error::named("HookForceClaimedError", message)
}

/// Reads a webhook's metadata: `{respondWith}`, `"manual"` or a
/// `Response`. Any other `respondWith` is refused as the Workflow SDK's
/// `webhook-invalid-respond-with-value`.
fn metadata_of(metadata: &Payload, keys: Option<&RunKeys>) -> Result<Respond, Refusal> {
    let decode =
        |error: String| Refusal::internal(format!("workflow: decode webhook metadata: {error}"));
    let text = envelope::open(&metadata.0, keys).map_err(|error| decode(error.to_string()))?;
    let node =
        node::parse(&String::from_utf8_lossy(&text)).map_err(|error| decode(error.to_string()))?;
    match field(&node, "respondWith") {
        None | Some(Node::Null | Node::Undefined) => Ok(Respond::Accepted),
        Some(Node::String(manual)) if manual == "manual" => Ok(Respond::Manual),
        Some(response @ Node::Typed(name, _)) if name == "Response" => {
            Ok(Respond::Static(response.clone()))
        }
        Some(other) => Err(Refusal::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            Error::named(
                "WorkflowRuntimeError",
                format!("Invalid `respondWith` value: {}", other.kind()),
            ),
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
                ("framing".into(), Node::String(FRAMED_V1.into())),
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
    world: &Arc<dyn crate::worlds::World>,
    run_id: &RunId,
    name: &str,
    keys: Option<&RunKeys>,
) -> Result<Node, Refusal> {
    let decode =
        |error: String| Refusal::internal(format!("workflow: decode webhook response: {error}"));
    let Some(payload) = read_first_frame(world.clone(), run_id.clone(), name.to_owned())
        .await
        .map_err(|error| Refusal::new(StatusCode::INTERNAL_SERVER_ERROR, error))?
    else {
        return Err(Refusal::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            Error::named(
                "WorkflowRuntimeError",
                "Workflow run did not send a response",
            ),
        ));
    };
    let text = envelope::open(&payload, keys).map_err(|error| decode(error.to_string()))?;
    node::parse(&String::from_utf8_lossy(&text)).map_err(|error| decode(error.to_string()))
}

/// Answers with a `Response` value: its status, headers and body.
async fn write_response(
    world: &Arc<dyn crate::worlds::World>,
    run_id: &RunId,
    response: &Node,
) -> Result<Response, Refusal> {
    let status = field(response, "status")
        .and_then(Node::float)
        .and_then(|status| StatusCode::from_u16(status as u16).ok())
        .unwrap_or(StatusCode::OK);
    let body = match field(response, "body") {
        Some(Node::Typed(name, value)) if name == "ReadableStream" => {
            read_body(world, run_id, value)
                .await
                .map_err(|error| Refusal::new(StatusCode::INTERNAL_SERVER_ERROR, error))?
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
        .map_err(|error| Refusal::internal(error.to_string()))
}

/// Reads a `ReadableStream`'s bytes: its `bodyInit`, or the whole of the run's
/// byte stream it names, once closed.
async fn read_body(
    world: &Arc<dyn crate::worlds::World>,
    run_id: &RunId,
    stream: &Node,
) -> Result<Vec<u8>, Error> {
    match field(stream, "name") {
        Some(Node::String(name)) if !name.is_empty() => {
            let framed =
                matches!(field(stream, "framing"), Some(Node::String(f)) if f == FRAMED_V1);
            read_byte_stream(world.clone(), run_id.clone(), name.clone(), framed).await
        }
        _ => Ok(match field(stream, "bodyInit") {
            Some(Node::String(text)) => text.clone().into_bytes(),
            Some(Node::Typed(kind, value)) if kind == "Uint8Array" => match value.as_ref() {
                Node::String(data) => STANDARD.decode(data).unwrap_or_default(),
                _ => Vec::new(),
            },
            _ => Vec::new(),
        }),
    }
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
