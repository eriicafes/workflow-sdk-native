//! The route an app serves for the World: its webhooks.

use super::PostgresWorld;
use crate::handlers::WebhookHandler;

/// Returns the handler of `world`'s webhooks, which answers on `http`
/// types. Mount it at [`WEBHOOK_PATH`](crate::handlers::WEBHOOK_PATH)`{token}`;
/// the hook token in the URL authorizes a request.
pub fn webhook(world: PostgresWorld) -> WebhookHandler {
    WebhookHandler::new(world)
}
