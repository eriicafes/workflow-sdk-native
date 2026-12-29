//! [`Client`]: calls the RPC of a World another process serves.

use ciborium::value::Value;
use workflow_sdk_rs_core::protocol::world::{WorldError, WorldErrorCode};

use super::{PATH, VERSION_HEADER, token_from_env};
use crate::stream_socket::{escape, socket_url};
use crate::wire::{self, incoming, take};
use crate::worlds::world_error;

/// A client of the World Remote server at a URL, which
/// [`RemoteWorld::connect`](crate::worlds::remote::RemoteWorld::connect)
/// makes a World:
///
/// ```ignore
/// let client = workflow::rpc::Client::new("https://app.example.com/v1/workflow");
/// let world = RemoteWorld::connect(client, Config::default()).await?;
/// ```
#[derive(Clone, Debug)]
pub struct Client {
    url: String,
    token: Option<String>,
    headers: http::HeaderMap,
    http: reqwest::Client,
}

impl Client {
    /// Returns a client of the server whose routes are under `url`, or under
    /// `WORKFLOW_REMOTE_URL` when it is empty. It sends the token
    /// `WORKFLOW_REMOTE_TOKEN` holds, if any.
    pub fn new(url: impl Into<String>) -> Self {
        let mut url = url.into();
        if url.is_empty() {
            url = std::env::var("WORKFLOW_REMOTE_URL").unwrap_or_default();
        }
        Client {
            url: url.trim_end_matches('/').to_owned(),
            token: token_from_env(),
            headers: http::HeaderMap::new(),
            http: reqwest::Client::new(),
        }
    }

    /// Sends `token` as a bearer token with every request, in place of
    /// `WORKFLOW_REMOTE_TOKEN`'s, and requires it of the deliveries
    /// [`remote::flow`](crate::worlds::remote::flow()) serves. An empty
    /// token sends none.
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into()).filter(|token| !token.is_empty());
        self
    }

    /// Sends `headers` with every request, such as a session cookie or a
    /// signature.
    pub fn headers(mut self, headers: http::HeaderMap) -> Self {
        self.headers = headers;
        self
    }

    /// Makes requests with `http`, such as a client with a proxy or a client
    /// certificate.
    pub fn http_client(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    /// The token requests carry.
    pub(crate) fn bearer(&self) -> Option<&str> {
        self.token.as_deref()
    }

    /// Calls a method and returns its output, or the error it failed with.
    pub(crate) async fn call(&self, method: &str, input: Value) -> Result<Value, WorldError> {
        self.send(method, input)
            .await
            .map_err(|failure| *failure.error)
    }

    /// [`call`](Client::call), whose failure has the server's status.
    pub(crate) async fn send(&self, method: &str, input: Value) -> Result<Value, CallFailure> {
        let unanswered = |error: &dyn std::fmt::Display| CallFailure {
            status: None,
            error: Box::new(transport(format!("{method}: {error}"))),
        };
        let mut request = self
            .request(reqwest::Method::POST, format!("{}{PATH}{method}", self.url))
            .header(http::header::CONTENT_TYPE, wire::CONTENT_TYPE)
            .header(VERSION_HEADER, wire::RPC_VERSION);
        if !input.is_null() {
            request = request.body(wire::encode(&input));
        }
        let response = request.send().await.map_err(|error| unanswered(&error))?;
        let status = response.status();
        if status != http::StatusCode::OK {
            return Err(CallFailure {
                status: Some(status.as_u16()),
                error: Box::new(transport(format!("{method}: the server answered {status}"))),
            });
        }
        let body = response.bytes().await.map_err(|error| unanswered(&error))?;
        let mut answer = wire::decode(&body).map_err(|error| unanswered(&error))?;
        if let Some(error) = take(&mut answer, "error").filter(|error| !error.is_null()) {
            let error = Box::new(wire::world_error_from(&error));
            return Err(CallFailure {
                status: Some(error.status.unwrap_or_else(|| wire::status(&error))),
                error,
            });
        }
        Ok(incoming(
            take(&mut answer, "output").unwrap_or(Value::Null),
            None,
        ))
    }

    /// Returns the request of a stream read.
    pub(crate) fn read_stream(
        &self,
        run_id: &str,
        name: &str,
        start_index: i64,
    ) -> reqwest::RequestBuilder {
        let query = format!(
            "?runId={}&name={}&startIndex={start_index}",
            escape(run_id),
            escape(name)
        );
        self.request(
            reqwest::Method::GET,
            format!("{}{PATH}streams.read{query}", self.url),
        )
    }

    /// Returns the request of a run's event feed.
    pub(crate) fn subscribe(&self, run_id: &str, after_slot: u64) -> reqwest::RequestBuilder {
        let query = format!("?runId={}&afterSlot={after_slot}", escape(run_id));
        self.request(
            reqwest::Method::GET,
            format!("{}{PATH}events.subscribe{query}", self.url),
        )
    }

    /// The URL of a writer's stream socket.
    pub(crate) fn write_session_url(
        &self,
        run_id: &str,
        name: &str,
        writer_id: &str,
    ) -> Option<String> {
        let path = format!(
            "{PATH}streams.writeSession?runId={}&name={}&writerId={}",
            escape(run_id),
            escape(name),
            escape(writer_id)
        );
        socket_url(&self.url, &path)
    }

    /// The headers of a stream socket's request.
    pub(crate) fn socket_headers(&self) -> Vec<(String, String)> {
        let mut headers: Vec<(String, String)> = self
            .headers
            .iter()
            .filter_map(|(name, value)| Some((name.to_string(), value.to_str().ok()?.to_owned())))
            .collect();
        if let Some(token) = &self.token {
            headers.push(("authorization".to_owned(), format!("Bearer {token}")));
        }
        headers
    }

    /// Returns a request with the token and headers.
    fn request(&self, method: reqwest::Method, url: String) -> reqwest::RequestBuilder {
        let request = self.http.request(method, url).headers(self.headers.clone());
        match &self.token {
            Some(token) => request.bearer_auth(token),
            None => request,
        }
    }
}

/// A failed call.
pub(crate) struct CallFailure {
    /// The HTTP status of the failure, or `None` when the server gave no
    /// answer.
    pub(crate) status: Option<u16>,
    pub(crate) error: Box<WorldError>,
}

/// The error of a request the server did not answer as the RPC does.
pub(crate) fn transport(message: impl Into<String>) -> WorldError {
    world_error(
        WorldErrorCode::Internal,
        format!("world-remote: {}", message.into()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_escape_their_parts() {
        let client = Client::new("https://h.example/base/");
        assert_eq!(
            client.write_session_url("wrun_1", "a b", "w").as_deref(),
            Some(
                "wss://h.example/base/rpc/streams.writeSession?runId=wrun_1&name=a%20b&writerId=w"
            )
        );
        let read = client.read_stream("wrun_1", "a/b", -1).build().unwrap();
        assert_eq!(
            read.url().as_str(),
            "https://h.example/base/rpc/streams.read?runId=wrun_1&name=a%2Fb&startIndex=-1"
        );
        let feed = client.subscribe("wrun_1", 2).build().unwrap();
        assert_eq!(
            feed.url().as_str(),
            "https://h.example/base/rpc/events.subscribe?runId=wrun_1&afterSlot=2"
        );
    }
}
