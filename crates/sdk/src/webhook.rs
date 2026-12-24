//! Webhooks: hooks resumed by HTTP requests to their URL, as the Workflow
//! SDK's `createWebhook` makes them.
//!
//! [`create_webhook`] creates one in workflow code. Each request to its
//! [`url`](Webhook::url) resumes it with a [`WebhookRequest`], and is
//! answered as its [`RespondWith`] says: 202 Accepted, a static
//! [`Response`], or the response a step sends with
//! [`WebhookRequest::respond_with`]. The World's webhook handler serves the
//! URL, at [`WEBHOOK_PATH`] under the World's
//! [`base_url`](crate::worlds::World::base_url).

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use workflow_native_core::envelope::{Compression, Encryption};
use workflow_native_core::protocol::client::{StreamRef, StreamsGetChunksInput};
use workflow_native_core::protocol::ids::RunId;
use workflow_native_core::protocol::payload::Payload;
use workflow_native_core::protocol::time::Millis;
use workflow_native_core::protocol::world::{StreamsWriteMultiInput, WorldErrorCode};

use crate::api::{Hook, HookOptions, create_hook_with};
use crate::client::{Client, wrap_compressed};
use crate::devalue::{Headers, Request, Response, Value};
use crate::worlds::World;
use crate::{Error, executor};

/// The path, under an app's base URL, that the Workflow SDK makes webhook
/// URLs with, followed by the hook token.
pub const WEBHOOK_PATH: &str = "/.well-known/workflow/v1/webhook/";

/// The framing of a byte stream whose chunks are each prefixed with their
/// big-endian u32 length.
pub(crate) const FRAMING: &str = "framed-v1";

/// How long one read of a stream waits for a chunk.
const POLL_WAIT: Duration = Duration::from_secs(1);

/// How long a read waits before it reads again a World that answered at
/// once with no chunk.
const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// How a webhook answers its requests, as the Workflow SDK's `respondWith`
/// option says.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum RespondWith {
    /// 202 Accepted, with no body.
    #[default]
    Accepted,
    /// The same response to every request. Make its body with
    /// [`body_from_bytes`] or [`body_from_text`].
    Response(Response),
    /// The response a step sends to each request with
    /// [`WebhookRequest::respond_with`], as the SDK's `"manual"`. The
    /// request waits for it.
    Manual,
}

/// Options of a webhook, as the Workflow SDK's `WebhookOptions`. A
/// webhook's token is always drawn from the run's seed, since its URL is
/// public, and it neither keeps its token after its run nor takes one over.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WebhookOptions {
    /// How the webhook answers its requests.
    pub respond_with: RespondWith,
}

/// Creates a webhook that answers 202 Accepted, as the Workflow SDK's
/// `createWebhook()` does.
///
/// # Panics
///
/// Outside workflow code.
pub fn create_webhook() -> Webhook {
    create_webhook_with(WebhookOptions::default())
}

/// Creates a webhook with options, as the Workflow SDK's
/// `createWebhook(options)` does: a hook resumable through HTTP requests to
/// its URL, whose `respondWith` is stored in its metadata.
///
/// # Panics
///
/// Outside workflow code.
pub fn create_webhook_with(options: WebhookOptions) -> Webhook {
    let metadata = match options.respond_with {
        RespondWith::Accepted => None,
        RespondWith::Manual => Some(metadata_text(&Value::String("manual".into()))),
        RespondWith::Response(response) => Some(metadata_text(&response)),
    };
    let hook = create_hook_with(HookOptions {
        webhook: true,
        metadata,
        ..HookOptions::default()
    });
    let base_url = crate::api::metadata()
        .map(|metadata| metadata.url)
        .unwrap_or_default();
    let url = webhook_url(&base_url, hook.token());
    Webhook { hook, url }
}

/// The devalue text of a webhook's metadata, `{respondWith}`.
fn metadata_text<T: Serialize>(respond_with: &T) -> String {
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Metadata<'a, T> {
        respond_with: &'a T,
    }
    crate::devalue::to_string(&Metadata { respond_with })
        .expect("a webhook's respondWith serializes")
}

/// Returns the URL of the webhook with `token` under `base_url`, the app's
/// base URL, as the Workflow SDK's `createWorkflowUrl` makes it: the token
/// percent-encoded as `encodeURIComponent` encodes it.
pub fn webhook_url(base_url: &str, token: &str) -> String {
    format!(
        "{}{WEBHOOK_PATH}{}",
        base_url.trim_end_matches('/'),
        encode_component(token)
    )
}

/// Percent-encodes text as JavaScript's `encodeURIComponent` does.
fn encode_component(text: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) {
            out.push(byte as char);
        } else {
            out.push('%');
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 15) as usize] as char);
        }
    }
    out
}

/// A webhook: a hook that HTTP requests to its URL resume, as the Workflow
/// SDK's `Webhook`.
pub struct Webhook {
    hook: Hook<WebhookRequest>,
    url: String,
}

impl Webhook {
    /// The webhook's token, the last segment of its URL.
    pub fn token(&self) -> &str {
        self.hook.token()
    }

    /// The URL external systems send requests to: [`WEBHOOK_PATH`] and the
    /// token under the World's base URL.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Waits for the webhook's next request.
    pub async fn next(&mut self) -> Result<WebhookRequest, Error> {
        self.hook.next().await
    }

    /// Waits for the webhook's creation and reports the run that holds its
    /// token when another does, as the SDK's `getConflict()`.
    pub async fn conflict(&self) -> Option<String> {
        self.hook.conflict().await
    }

    /// Releases the webhook's token: its URL answers 404 from then on.
    pub fn dispose(self) {
        self.hook.dispose();
    }
}

impl IntoFuture for Webhook {
    type Output = Result<WebhookRequest, Error>;
    type IntoFuture = Pin<Box<dyn Future<Output = Result<WebhookRequest, Error>>>>;

    /// Waits for the webhook's first request.
    fn into_future(self) -> Self::IntoFuture {
        self.hook.into_future()
    }
}

/// A request to a webhook, as the Workflow SDK's webhook `Request`.
///
/// Its method, URL and headers are read anywhere. Its body is a stream of
/// the run, so [`body`](Self::body), [`text`](Self::text),
/// [`json`](Self::json) and [`respond_with`](Self::respond_with) are
/// step-only: pass the request to a step, which it serializes to as the
/// `Request` it is.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WebhookRequest {
    request: Request,
}

impl WebhookRequest {
    /// The method, such as `POST`.
    pub fn method(&self) -> &str {
        &self.request.method
    }

    /// The request's absolute URL, with the scheme of `X-Forwarded-Proto`
    /// behind a proxy, and its `Host`.
    pub fn url(&self) -> &str {
        &self.request.url
    }

    /// The headers, names in lowercase.
    pub fn headers(&self) -> &Headers {
        &self.request.headers
    }

    /// Reports whether the request has a body.
    pub fn has_body(&self) -> bool {
        matches!(&self.request.body, Some(body) if !matches!(body, Value::Null | Value::Undefined))
    }

    /// Reports whether the webhook responds manually, so a step must answer
    /// the request with [`respond_with`](Self::respond_with).
    pub fn responds_manually(&self) -> bool {
        self.response_stream().is_some()
    }

    /// The request as the Workflow SDK reduces it.
    pub fn as_request(&self) -> &Request {
        &self.request
    }

    /// Returns the request as the Workflow SDK reduces it.
    pub fn into_request(self) -> Request {
        self.request
    }

    /// Reads the body's bytes, empty for a request without one. It must be
    /// called in step code.
    pub async fn body(&self) -> Result<Vec<u8>, Error> {
        let step = step_scope("body")?;
        match &self.request.body {
            None | Some(Value::Null | Value::Undefined) => Ok(Vec::new()),
            Some(stream) => read_readable(step.world.as_ref(), &step.invocation.run.run_id, stream)
                .await
                .map_err(Error::new),
        }
    }

    /// Reads the body as UTF-8 text, as `request.text()`, replacing invalid
    /// sequences. It must be called in step code.
    pub async fn text(&self) -> Result<String, Error> {
        Ok(String::from_utf8_lossy(&self.body().await?).into_owned())
    }

    /// Decodes the body as JSON, as `request.json()`. It must be called in
    /// step code.
    pub async fn json<T: DeserializeOwned>(&self) -> Result<T, Error> {
        let body = self.body().await?;
        serde_json::from_slice(&body)
            .map_err(|error| Error::named("SyntaxError", format!("invalid JSON body: {error}")))
    }

    /// Answers a manual webhook's request with `response`, as the Workflow
    /// SDK's `request.respondWith(response)`. It must be called in step
    /// code. The request answers with the first response sent, so a retried
    /// attempt's response is ignored. A webhook that does not respond
    /// manually fails it fatally.
    pub async fn respond_with(&self, response: Response) -> Result<(), Error> {
        let step = step_scope("respond_with")?;
        let Some(name) = self.response_stream() else {
            return Err(Error::new(
                "workflow: the webhook does not respond manually: create it with RespondWith::Manual",
            )
            .into_fatal());
        };
        let run = &step.invocation.run;
        let keys = Client::from_arc(step.world.clone())
            .run_keys(&run.run_id, &run.deployment_id)
            .await?;
        let text = crate::devalue::to_string(&response)?;
        let encryption = keys.as_ref().map_or(Encryption::None, Encryption::Run);
        // Stream frames are never compressed.
        let Payload(payload) = wrap_compressed(&text, Compression::None, encryption);
        let mut frame = Vec::with_capacity(4 + payload.len());
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(&payload);
        let streams = step.world.streams();
        let write = StreamsWriteMultiInput {
            run_id: run.run_id.clone(),
            name: name.to_owned(),
            chunks: vec![Payload::from(frame)],
        };
        match streams.write_multi(write).await {
            Ok(()) => {}
            // An earlier attempt responded.
            Err(error) if closed(&error) => return Ok(()),
            Err(error) => return Err(crate::client::world_failure(error)),
        }
        let close = StreamRef {
            run_id: run.run_id.clone(),
            name: name.to_owned(),
        };
        match streams.close(close).await {
            Ok(()) => Ok(()),
            Err(error) if closed(&error) => Ok(()),
            Err(error) => Err(crate::client::world_failure(error)),
        }
    }

    /// The name of the stream a manual webhook's response is written to.
    fn response_stream(&self) -> Option<&str> {
        match self.request.response_writable.as_ref()? {
            Value::Typed(kind, value) if kind == "WritableStream" => {
                value.get("name")?.as_str().filter(|name| !name.is_empty())
            }
            _ => None,
        }
    }
}

/// Reports whether a World refused a stream write because the stream is
/// closed.
fn closed(error: &workflow_native_core::protocol::world::WorldError) -> bool {
    error.sentinel == "stream_closed" || error.code == WorldErrorCode::Conflict
}

/// The running step, or the error of a step-only call made elsewhere.
fn step_scope(call: &str) -> Result<std::sync::Arc<crate::step::StepScope>, Error> {
    if let Some(step) = crate::step::scope() {
        return Ok(step);
    }
    if executor::in_workflow() {
        return Err(Error::new(format!(
            "WebhookRequest::{call} must be called from within a step function: pass the request to a step"
        ))
        .into_fatal());
    }
    Err(Error::new(format!(
        "WebhookRequest::{call} is called outside a run"
    )))
}

/// Returns a `Response` body of bytes: a `ReadableStream` made from a
/// `Uint8Array`, as `new Response(bytes)` reduces its body.
pub fn body_from_bytes(bytes: impl AsRef<[u8]>) -> Value {
    body_init(Value::typed(
        "Uint8Array",
        Value::String(STANDARD.encode(bytes.as_ref())),
    ))
}

/// Returns a `Response` body of text: a `ReadableStream` made from a
/// string, as `new Response(text)` reduces its body.
pub fn body_from_text(text: impl Into<String>) -> Value {
    body_init(Value::String(text.into()))
}

fn body_init(init: Value) -> Value {
    Value::typed(
        "ReadableStream",
        Value::Object(vec![("bodyInit".to_owned(), init)]),
    )
}

/// Reads a `ReadableStream`'s bytes: its `bodyInit`, or the whole of the
/// run's byte stream it names, once closed.
async fn read_readable(
    world: &dyn World,
    run_id: &RunId,
    stream: &Value,
) -> Result<Vec<u8>, String> {
    let Value::Typed(kind, value) = stream else {
        return Err(format!(
            "workflow: the body is not a ReadableStream: {stream:?}"
        ));
    };
    if kind != "ReadableStream" {
        return Err(format!(
            "workflow: the body is a {kind}, not a ReadableStream"
        ));
    }
    match value.get("name").and_then(Value::as_str) {
        Some(name) if !name.is_empty() => {
            let framed = value.get("framing").and_then(Value::as_str) == Some(FRAMING);
            read_byte_stream(world, run_id, name, framed).await
        }
        _ => Ok(match value.get("bodyInit") {
            Some(Value::String(text)) => text.clone().into_bytes(),
            Some(Value::Typed(kind, data)) if kind == "Uint8Array" => data
                .as_str()
                .and_then(|data| STANDARD.decode(data).ok())
                .unwrap_or_default(),
            _ => Vec::new(),
        }),
    }
}

/// Reads the whole of a run's byte stream once it is closed, unframing a
/// framed one.
pub(crate) async fn read_byte_stream(
    world: &dyn World,
    run_id: &RunId,
    name: &str,
    framed: bool,
) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    read_stream(world, run_id, name, |chunk| {
        if framed {
            for frame in frames(chunk)? {
                out.extend_from_slice(frame);
            }
        } else {
            out.extend_from_slice(chunk);
        }
        Ok(false)
    })
    .await?;
    Ok(out)
}

/// Reads the first frame of a run's stream: `None` when it closes with
/// none.
#[cfg(feature = "handlers")]
pub(crate) async fn read_first_frame(
    world: &dyn World,
    run_id: &RunId,
    name: &str,
) -> Result<Option<Vec<u8>>, String> {
    let mut first = None;
    read_stream(world, run_id, name, |chunk| {
        first = frames(chunk)?.into_iter().next().map(<[u8]>::to_vec);
        Ok(first.is_some())
    })
    .await?;
    Ok(first)
}

/// Reads a run's stream chunk by chunk until `chunk` reports it has read
/// enough or the stream is closed and read.
async fn read_stream(
    world: &dyn World,
    run_id: &RunId,
    name: &str,
    mut chunk: impl FnMut(&[u8]) -> Result<bool, String>,
) -> Result<(), String> {
    let mut cursor = None;
    loop {
        let input = StreamsGetChunksInput {
            run_id: run_id.clone(),
            name: name.to_owned(),
            cursor: cursor.clone(),
            wait: Some(Millis(POLL_WAIT.as_millis() as u64)),
            ..StreamsGetChunksInput::default()
        };
        let page = world
            .streams()
            .get_chunks(input)
            .await
            .map_err(|error| error.message)?;
        for data in &page.data {
            if chunk(&data.data.0)? {
                return Ok(());
            }
        }
        if page.done && !page.has_more {
            return Ok(());
        }
        if page.data.is_empty() {
            // A World that cannot wait answers at once.
            tokio::time::sleep(POLL_INTERVAL).await;
        }
        if page.cursor.is_some() {
            cursor = page.cursor;
        }
    }
}

/// Splits a chunk into the frames it holds.
pub(crate) fn frames(mut chunk: &[u8]) -> Result<Vec<&[u8]>, String> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_encode_the_token_as_encode_uri_component() {
        assert_eq!(
            webhook_url("https://app.example.com/base/", "a b/c~(x)"),
            "https://app.example.com/base/.well-known/workflow/v1/webhook/a%20b%2Fc~(x)"
        );
        assert_eq!(
            webhook_url("http://localhost:3000", "tok_é"),
            "http://localhost:3000/.well-known/workflow/v1/webhook/tok_%C3%A9"
        );
    }

    #[test]
    fn metadata_is_respond_with() {
        assert_eq!(
            metadata_text(&Value::String("manual".into())),
            r#"[{"respondWith":1},"manual"]"#
        );
        let text = metadata_text(&Response::new(204));
        let metadata: Value = crate::devalue::from_str(&text).unwrap();
        let response: Response =
            crate::devalue::from_value(metadata.get("respondWith").unwrap().clone()).unwrap();
        assert_eq!(response.status, 204);
    }

    #[test]
    fn frames_split_and_refuse_cut_chunks() {
        let chunk = [0, 0, 0, 2, b'h', b'i', 0, 0, 0, 0];
        assert_eq!(frames(&chunk).unwrap(), vec![&b"hi"[..], &b""[..]]);
        assert!(frames(&[0, 0, 0, 3, b'x']).is_err());
    }

    #[test]
    fn bodies_reduce_as_response_bodies() {
        let body = body_from_bytes(b"\x01\x02");
        assert_eq!(
            crate::devalue::to_string(&body).unwrap(),
            r#"[["ReadableStream",1],{"bodyInit":2},["Uint8Array",3],"AQI="]"#
        );
        let body = body_from_text("hi");
        assert_eq!(
            crate::devalue::to_string(&body).unwrap(),
            r#"[["ReadableStream",1],{"bodyInit":2},"hi"]"#
        );
    }
}
