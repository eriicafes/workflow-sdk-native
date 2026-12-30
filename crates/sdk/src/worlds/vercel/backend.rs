//! The HTTP requests the World sends and the responses it reads, and the
//! encodings of their URLs.

use std::time::Duration;

/// An HTTP method.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Method {
    Get,
    Post,
    Put,
    Patch,
    Delete,
}

impl Method {
    fn reqwest(self) -> reqwest::Method {
        match self {
            Method::Get => reqwest::Method::GET,
            Method::Post => reqwest::Method::POST,
            Method::Put => reqwest::Method::PUT,
            Method::Patch => reqwest::Method::PATCH,
            Method::Delete => reqwest::Method::DELETE,
        }
    }
}

/// A request. It is sent without following redirects.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Request {
    pub(crate) method: Method,
    /// The full URL.
    pub(crate) url: String,
    /// The headers, in order.
    pub(crate) headers: Vec<(String, String)>,
    /// The body, empty for a GET.
    pub(crate) body: Vec<u8>,
}

impl Request {
    /// Reads a header, case-insensitively.
    #[cfg(test)]
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        find(&self.headers, name)
    }
}

/// A response, read whole.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Response {
    pub(crate) status: u16,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Vec<u8>,
}

impl Response {
    /// Reads a header, case-insensitively.
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        find(&self.headers, name)
    }
}

/// A request that got no response.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Failure {
    pub(crate) kind: FailureKind,
    /// A description for people.
    pub(crate) message: String,
}

/// Why a request got no response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FailureKind {
    /// No connection was made, so the request was never sent.
    Connect,
    /// The connection broke.
    Transport,
    /// No response came in time.
    Timeout,
}

/// Sends a request and reads its whole response, within `timeout`.
pub(crate) async fn send(
    client: &reqwest::Client,
    request: &Request,
    timeout: Duration,
) -> Result<Response, Failure> {
    let mut builder = client
        .request(request.method.reqwest(), &request.url)
        .timeout(timeout);
    for (name, value) in &request.headers {
        builder = builder.header(name, value);
    }
    if !request.body.is_empty() {
        builder = builder.body(request.body.clone());
    }
    let response = builder.send().await.map_err(failure)?;
    let status = response.status().as_u16();
    let headers = response
        .headers()
        .iter()
        .map(|(name, value)| {
            (
                name.as_str().to_owned(),
                String::from_utf8_lossy(value.as_bytes()).into_owned(),
            )
        })
        .collect();
    let body = response.bytes().await.map_err(failure)?;
    Ok(Response {
        status,
        headers,
        body: body.to_vec(),
    })
}

/// A header's value, its name matched case-insensitively.
pub(crate) fn find<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

/// `encodeURIComponent`.
pub(crate) fn component(text: &str) -> String {
    escape(
        text,
        |b| b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b),
        false,
    )
}

/// `URLSearchParams`' encoding of a value.
pub(crate) fn form(text: &str) -> String {
    escape(
        text,
        |b| b.is_ascii_alphanumeric() || b"-_.*".contains(&b),
        true,
    )
}

fn failure(error: reqwest::Error) -> Failure {
    Failure {
        kind: if error.is_timeout() {
            FailureKind::Timeout
        } else if error.is_connect() {
            FailureKind::Connect
        } else {
            FailureKind::Transport
        },
        message: error.to_string(),
    }
}

fn escape(text: &str, keep: impl Fn(u8) -> bool, plus: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if keep(byte) {
            out.push(byte as char);
        } else if plus && byte == b' ' {
            out.push('+');
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}
