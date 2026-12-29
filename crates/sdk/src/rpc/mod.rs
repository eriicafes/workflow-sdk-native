//! The World Remote RPC (`spec/world-remote.md`), the contract between a
//! process that holds a World and one that uses it over HTTP.
//!
//! [`Server`] answers it for any [`World`](crate::worlds::World) on `http`
//! types, so any framework serves it. `Client`, behind the `remote`
//! feature, calls it, and
//! [`RemoteWorld::connect`](crate::worlds::remote::RemoteWorld::connect)
//! makes it a World.
//!
//! ```ignore
//! let rpc = workflow::rpc::Server::new(world);
//! // In any route under `<base>/rpc/`, with the request as `http::Request<bytes::Bytes>`:
//! let response = rpc.handle(request).await;
//! ```

#[cfg(feature = "remote")]
mod client;
mod events_feed;
mod server;
mod stream_read;
mod stream_write_session;
mod usage;

#[cfg(feature = "remote")]
pub use client::Client;
#[cfg(feature = "remote")]
pub(crate) use client::{CallFailure, transport};
pub use server::{MAX_BODY, Server};
pub use stream_read::Body;
use stream_read::query;

/// What separates the server's base path from a method in a request's path.
const PATH: &str = "/rpc/";

/// The header a client sends the RPC version it speaks in.
const VERSION_HEADER: &str = "x-workflow-rpc-version";

/// The token `WORKFLOW_REMOTE_TOKEN` holds, which clients and servers use
/// unless they are given one. `None` when it is unset or empty.
#[cfg(any(feature = "remote", feature = "server"))]
pub(crate) fn token_from_env() -> Option<String> {
    std::env::var("WORKFLOW_REMOTE_TOKEN")
        .ok()
        .filter(|token| !token.is_empty())
}
