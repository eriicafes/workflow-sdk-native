//! An order workflow on the Local World: steps with retries, a fatal
//! error the workflow handles, and a durable sleep. Runs are stored in
//! `.workflow-data/world.db`, which the Workflow SDK's tools read.
//!
//! ```sh
//! cargo run -p workflow-sdk-rs --example order --features local
//! ```

use std::sync::Arc;
use std::time::Duration;

use workflow::worlds::local::{Config, LocalWorld};
use workflow::{Registry, StepError, step, workflow};

#[derive(Debug, StepError)]
enum PaymentError {
    #[allow(dead_code)]
    Declined(String),
    Failed(workflow::Error),
}

impl std::fmt::Display for PaymentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PaymentError::Declined(reason) => write!(f, "declined: {reason}"),
            PaymentError::Failed(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for PaymentError {}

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

/// Charges the card; a declined card fails without retrying.
#[step]
async fn charge(order_id: String, cents: u64) -> Result<String, PaymentError> {
    if cents > 100_000 {
        return Err(PaymentError::Failed(
            workflow::FatalError::new(workflow::Error::new("card declined")).into(),
        ));
    }
    Ok(format!("{order_id}: charged {cents} cents"))
}

#[workflow]
async fn place_order(
    order_id: String,
    items: u32,
    cents: u64,
) -> Result<Vec<String>, workflow::Error> {
    let mut log = vec![reserve(order_id.clone(), items).await?];
    match charge(order_id.clone(), cents).await {
        Ok(charged) => log.push(charged),
        Err(error) => {
            log.push(format!("{order_id}: not charged ({error})"));
            return Ok(log);
        }
    }
    // Durable: a restart resumes the run after the sleep.
    workflow::sleep(Duration::from_secs(1)).await;
    let shipped = workflow::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    log.push(format!("{order_id}: shipped at {}s", shipped.as_secs()));
    Ok(log)
}

#[tokio::main]
async fn main() -> Result<(), workflow::Error> {
    let world = LocalWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..Config::default()
    })?;
    // The World `start` and `resume_hook` use, set once in main.
    workflow::set_world(world.clone());

    let small = place_order.start("order_1".into(), 2, 4_200).await?;
    let large = place_order.start("order_2".into(), 1, 250_000).await?;
    for run in [small, large] {
        println!("{}:", run.run_id());
        for line in run.return_value().await? {
            println!("  {line}");
        }
    }
    workflow::worlds::World::close(&world)
        .await
        .map_err(|error| workflow::Error::new(error.message))?;
    Ok(())
}
