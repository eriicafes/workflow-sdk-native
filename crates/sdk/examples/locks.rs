//! Rate limits and locks on the Local World: runs that sync accounts share
//! an API's rate limit, and each account is synced by one run at a time.
//!
//! ```sh
//! cargo run -p workflow-sdk-rs --example locks --features local
//! ```

use std::sync::Arc;
use std::time::Duration;

use workflow::worlds::local::{Config, LocalWorld};
use workflow::{Registry, step, workflow};

/// Calls the API; the fencing token lets it refuse an older holder.
#[step]
async fn sync(account: String, fencing_token: u64) -> Result<String, workflow::Error> {
    tokio::time::sleep(Duration::from_millis(50)).await;
    Ok(format!("{account}: synced with token {fencing_token}"))
}

#[workflow]
async fn sync_account(account: String) -> Result<String, workflow::Error> {
    // Every run shares the API's 5 calls per second, 2 at once.
    let rate = workflow::RateLimitOptions::new("api", 5, Duration::from_secs(1)).burst(2);
    workflow::rate_limit(rate).await?;
    // One run syncs an account at a time; the slot is released when the
    // closure returns, and the step's error or the lock's is returned.
    let key = format!("account:{account}");
    workflow::with_lock(key, workflow::LockOptions::new(), async |slot| {
        sync(account, slot.fencing_token()).await
    })
    .await
}

#[tokio::main]
async fn main() -> Result<(), workflow::Error> {
    let world = LocalWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..Config::default()
    })?;

    let mut runs = Vec::new();
    for account in ["alice", "bob", "alice", "carol"] {
        runs.push(sync_account.start_on(&world, account.into()).await?);
    }
    for run in runs {
        println!("{}: {}", run.run_id(), run.return_value().await?);
    }
    workflow::worlds::World::close(&world)
        .await
        .map_err(|error| workflow::Error::new(error.message))?;
    Ok(())
}
