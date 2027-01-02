//! The Local World's storage for tests without a runtime.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use futures_util::FutureExt;
use workflow_sdk_rs_protocol::client::{ClientCall, ClientResult};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{WorldCall, WorldError, WorldResult};

use super::db::{Config, Error, Storage};
use crate::clock::Clock;
use crate::worlds::dispatch::{storage_call, storage_client_call};

/// A [`Storage`] whose calls never wait, as the only one that uses its data
/// directory, each at the time it names.
pub(super) struct Blocking {
    pub(super) storage: Storage,
    millis: Arc<AtomicU64>,
}

impl Blocking {
    pub(super) fn open(config: &Config) -> Result<Self, Error> {
        let millis = Arc::new(AtomicU64::new(0));
        let time = millis.clone();
        let clock = Clock::from_fn(move || {
            SystemTime::UNIX_EPOCH + Duration::from_millis(time.load(Ordering::SeqCst))
        });
        let config = Config {
            clock,
            ..config.clone()
        };
        let storage = Storage::open(&config)?;
        Ok(Blocking { storage, millis })
    }

    pub(super) fn call(&self, now: Timestamp, call: WorldCall) -> Result<WorldResult, WorldError> {
        self.millis.store(now.0 as u64, Ordering::SeqCst);
        storage_call(&self.storage, call)
            .now_or_never()
            .expect("the call waited")
    }

    pub(super) fn client_call(
        &self,
        now: Timestamp,
        call: ClientCall,
    ) -> Result<ClientResult, WorldError> {
        self.millis.store(now.0 as u64, Ordering::SeqCst);
        storage_client_call(&self.storage, Some(&self.storage), call)
            .now_or_never()
            .expect("the call waited")
    }
}
