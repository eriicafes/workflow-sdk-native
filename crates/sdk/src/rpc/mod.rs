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
mod server;
mod server_events;
mod server_events_subscribe;
mod server_streams_read;
mod server_streams_write_session;

#[cfg(feature = "remote")]
pub use client::Client;
#[cfg(feature = "remote")]
pub(crate) use client::{CallFailure, transport};
pub use server::{MAX_BODY, Server};
pub use server_streams_read::Body;
use server_streams_read::query;

/// What separates the server's base path from a method in a request's path.
const PATH: &str = "/rpc/";

/// The version of the RPC protocol that [`Server`] serves and `Client` speaks.
pub const VERSION: u32 = 1;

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
