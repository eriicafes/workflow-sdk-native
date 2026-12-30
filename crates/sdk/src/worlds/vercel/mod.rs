//! Vercel's World: runs stored by Vercel's workflow API and messages carried
//! by Vercel Queues, as `@workflow/world-vercel` runs them.
//!
//! Vercel Queues pushes each message to the function its queue trigger
//! names, the deployment's flow route. [`flow()`] returns the route's
//! handler, which executes each message with an executor, from any HTTP
//! framework, while the rest of the app uses the same World as its client:
//!
//! ```ignore
//! let world = vercel::VercelWorld::new(vercel::Config::default())?;
//! let flow = vercel::flow(world.clone(), workflow::Registry::registered());
//! // In the flow route's function, with the request as `http::Request<Bytes>`:
//! let response = flow.handle(request).await;
//! ```
//!
//! Inside a Vercel deployment, the default [`Config`] reads everything from
//! the variables Vercel sets. Outside one, a client names a Vercel token
//! and its project in it.
//!
//! Its client calls go to the same API, analytics included. A read of a
//! stream's chunks answers at once, without waiting for a chunk.

mod backend;
mod client;
mod deployments;
mod errors;
mod events_feed;
mod frames;
mod handler;
mod keys;
mod meta;
mod queue;
mod run_id;
mod runs;
mod step_ids;
mod storage;
mod stream_writer;
#[cfg(test)]
mod testing;
mod world;

pub use self::handler::{FlowHandler, flow, webhook};
pub use self::storage::ProjectConfig;
#[doc(hidden)]
pub use self::world::Environment;
pub use self::world::{Config, VercelWorld};
