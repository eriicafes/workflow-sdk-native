//! Analytics.
use workflow_native_protocol::client::{ClientCall, ClientResult};
use workflow_native_protocol::world::WorldError;

use super::rules::Db;

pub(super) async fn call(_db: &Db, _call: &ClientCall) -> Option<Result<ClientResult, WorldError>> {
    None
}
