//! An order workflow on the Postgres World: runs stored in the tables of
//! the Workflow SDK's `@workflow/world-postgres` and delivered by Graphile
//! Worker, so the Workflow SDK's tools, and other processes on the same
//! database, see them.
//!
//! ```sh
//! WORKFLOW_POSTGRES_URL=postgres://user:password@localhost:5432/app \
//!     cargo run -p workflow-sdk-rs --example postgres --features postgres
//! ```

use std::sync::Arc;
use std::time::Duration;

use workflow::worlds::postgres::{Config, PostgresWorld};
use workflow::{Registry, step, workflow};

/// Reserves stock; a failed attempt is retried up to 5 times.
#[step(max_retries = 5)]
async fn reserve(order_id: String, items: u32) -> Result<String, workflow::Error> {
    let attempt = workflow::get_step_metadata().map_or(1, |metadata| metadata.attempt);
    if attempt < 2 {
        return Err(workflow::RetryableError::new(
            workflow::Error::new("the warehouse is busy"),
            Duration::from_millis(100),
        )
        .into());
    }
    Ok(format!(
        "{order_id}: {items} items reserved on attempt {attempt}"
    ))
}

/// Charges the card.
#[step]
async fn charge(order_id: String, cents: u64) -> Result<String, workflow::Error> {
    Ok(format!("{order_id}: charged {cents} cents"))
}

#[workflow]
async fn place_order(
    order_id: String,
    items: u32,
    cents: u64,
) -> Result<Vec<String>, workflow::Error> {
    let reserved = reserve(order_id.clone(), items).await?;
    // Durable: a worker that restarts resumes the run after the sleep.
    workflow::sleep(Duration::from_secs(1)).await;
    let charged = charge(order_id, cents).await?;
    Ok(vec![reserved, charged])
}

#[tokio::main]
async fn main() -> Result<(), workflow::Error> {
    // WORKFLOW_POSTGRES_URL (or DATABASE_URL) names the database; opening
    // the World migrates its tables and starts its Graphile Worker.
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..Config::default()
    })
    .await?;

    let run = place_order
        .start_on(&world, "order_1".into(), 2, 4_200)
        .await?;
    println!("{}:", run.run_id());
    for line in run.return_value().await? {
        println!("  {line}");
    }
    world.close().await;
    Ok(())
}
