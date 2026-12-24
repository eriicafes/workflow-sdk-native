//! [`Request`] and [`Response`], as the Workflow SDK reduces them.

use serde::de::{Deserialize, Deserializer};
use serde::ser::{Serialize, SerializeStruct, Serializer};

use super::types::{deserialize_typed, token};
use super::{Headers, Value};

/// A JavaScript `Request`, as the Workflow SDK reduces one: a webhook's
/// payload, or a request a workflow passes to a step.
///
/// Its body is a `ReadableStream` reference, `null` when it has none; the
/// SDK reads the stream it names. A request handed to a webhook carries
/// the stream its response is written to, and an aborted or
/// workflow-managed request its `AbortSignal`.
#[derive(Clone, Debug, PartialEq)]
pub struct Request {
    /// The method, such as `POST`.
    pub method: String,
    /// The absolute URL.
    pub url: String,
    /// The headers.
    pub headers: Headers,
    /// The body's `ReadableStream`, or `None` for no body.
    pub body: Option<Value>,
    /// The body's duplex mode; JavaScript's requests are `half`.
    pub duplex: String,
    /// The `WritableStream` a webhook's response is written to, when the
    /// request is a webhook's.
    pub response_writable: Option<Value>,
    /// The request's `AbortSignal`, when it was aborted or a workflow
    /// manages it.
    pub signal: Option<Value>,
}

impl Request {
    /// Returns a request of a method and URL, with no headers or body.
    pub fn new(method: impl Into<String>, url: impl Into<String>) -> Request {
        Request {
            method: method.into(),
            url: url.into(),
            headers: Headers::new(),
            body: None,
            duplex: "half".to_owned(),
            response_writable: None,
            signal: None,
        }
    }
}

impl Serialize for Request {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct(token!("Request"), &RequestFields(self))
    }
}

struct RequestFields<'a>(&'a Request);

impl Serialize for RequestFields<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let request = self.0;
        let mut fields = serializer.serialize_struct("Request", 7)?;
        fields.serialize_field("method", &request.method)?;
        fields.serialize_field("url", &request.url)?;
        fields.serialize_field("headers", &request.headers)?;
        fields.serialize_field("body", &request.body)?;
        fields.serialize_field("duplex", &request.duplex)?;
        if let Some(writable) = &request.response_writable {
            fields.serialize_field("responseWritable", writable)?;
        }
        if let Some(signal) = &request.signal {
            fields.serialize_field("signal", signal)?;
        }
        fields.end()
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct RequestWire {
    method: String,
    url: String,
    #[serde(default)]
    headers: Headers,
    #[serde(default)]
    body: Option<Value>,
    #[serde(default)]
    duplex: Option<String>,
    #[serde(default)]
    response_writable: Option<Value>,
    #[serde(default)]
    signal: Option<Value>,
}

impl<'de> Deserialize<'de> for Request {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire: RequestWire = deserialize_typed(deserializer, token!("Request"))?;
        Ok(Request {
            method: wire.method,
            url: wire.url,
            headers: wire.headers,
            body: wire.body,
            duplex: wire.duplex.unwrap_or_else(|| "half".to_owned()),
            response_writable: wire.response_writable,
            signal: wire.signal,
        })
    }
}

/// A JavaScript `Response`, as the Workflow SDK reduces one.
///
/// Its body is a `ReadableStream` reference, `null` when it has none.
#[derive(Clone, Debug, PartialEq)]
pub struct Response {
    /// The response's type, such as `default` or `basic`.
    pub kind: String,
    /// The URL it was fetched from, empty for a constructed response.
    pub url: String,
    /// The status code.
    pub status: u16,
    /// The status text.
    pub status_text: String,
    /// The headers.
    pub headers: Headers,
    /// The body's `ReadableStream`, or `None` for no body.
    pub body: Option<Value>,
    /// Whether the response followed a redirect.
    pub redirected: bool,
}

impl Response {
    /// Returns a constructed response of a status, with no headers or body.
    pub fn new(status: u16) -> Response {
        Response {
            kind: "default".to_owned(),
            url: String::new(),
            status,
            status_text: String::new(),
            headers: Headers::new(),
            body: None,
            redirected: false,
        }
    }
}

impl Default for Response {
    fn default() -> Self {
        Response::new(200)
    }
}

impl Serialize for Response {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct(token!("Response"), &ResponseFields(self))
    }
}

struct ResponseFields<'a>(&'a Response);

impl Serialize for ResponseFields<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let response = self.0;
        let mut fields = serializer.serialize_struct("Response", 7)?;
        fields.serialize_field("type", &response.kind)?;
        fields.serialize_field("url", &response.url)?;
        fields.serialize_field("status", &response.status)?;
        fields.serialize_field("statusText", &response.status_text)?;
        fields.serialize_field("headers", &response.headers)?;
        fields.serialize_field("body", &response.body)?;
        fields.serialize_field("redirected", &response.redirected)?;
        fields.end()
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResponseWire {
    #[serde(rename = "type", default)]
    kind: Option<String>,
    #[serde(default)]
    url: String,
    status: u16,
    #[serde(default)]
    status_text: String,
    #[serde(default)]
    headers: Headers,
    #[serde(default)]
    body: Option<Value>,
    #[serde(default)]
    redirected: bool,
}

impl<'de> Deserialize<'de> for Response {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire: ResponseWire = deserialize_typed(deserializer, token!("Response"))?;
        Ok(Response {
            kind: wire.kind.unwrap_or_else(|| "default".to_owned()),
            url: wire.url,
            status: wire.status,
            status_text: wire.status_text,
            headers: wire.headers,
            body: wire.body,
            redirected: wire.redirected,
        })
    }
}
