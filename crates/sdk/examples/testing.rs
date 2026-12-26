//! Testing a workflow with `worlds::testing`: each test has its own World
//! in a temporary directory and goes through its `Client`, and a paused
//! Tokio clock runs a month-long sleep at once.
//!
//! ```sh
//! cargo test -p workflow-sdk-rs --example testing --features testing
//! ```

use workflow::{step, workflow};

#[step]
async fn charge(customer: String) -> String {
    format!("charged {customer}")
}

/// Charges a customer, waits a month, and charges again.
#[workflow]
async fn subscription(customer: String) -> Result<Vec<String>, workflow::Error> {
    let first = charge(customer.clone()).await;
    workflow::sleep(std::time::Duration::from_secs(30 * 24 * 60 * 60)).await;
    let second = charge(customer).await;
    Ok(vec![first, second])
}

fn main() {
    println!("run it with `cargo test --example testing --features testing`");
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use workflow::WorkflowRunStatus;
    use workflow::worlds::testing::{TestWorld, wait_for_sleep};

    /// The paused clock moves to the run's timer while the test sleeps,
    /// so the month passes at once.
    #[tokio::test(start_paused = true)]
    async fn a_subscription_charges_again_after_a_month() {
        let world = TestWorld::new();
        let run = world
            .client()
            .start(subscription, "c_1".to_owned())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(30 * 24 * 60 * 60 + 60)).await;
        assert_eq!(run.status().await.unwrap(), WorkflowRunStatus::Completed);
        assert_eq!(run.return_value().await.unwrap().len(), 2);
        world.close().await.unwrap();
    }

    /// A test can also end a sleep early instead of waiting for it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_sleep_can_be_ended_early() {
        let world = TestWorld::new();
        let run = subscription
            .start_on(world.client(), "c_2".to_owned())
            .await
            .unwrap();
        wait_for_sleep(&run).await.unwrap();
        run.wake_up().await.unwrap();
        assert_eq!(
            run.return_value().await.unwrap(),
            ["charged c_2", "charged c_2"]
        );
        world.close().await.unwrap();
    }
}
