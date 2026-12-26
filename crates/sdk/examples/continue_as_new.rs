//! A long-running loop that continues in a new run: each run of a daily
//! digest sends one digest, sleeps, then starts the next day's run and
//! ends, so no run's event log grows without end, as the Workflow SDK's
//! continue-as-new pattern does. The next run starts on the newest
//! deployment, so the loop moves to new code at each boundary. Runs on
//! the test World in a temporary directory, with a short day.
//!
//! ```sh
//! cargo run -p workflow-sdk-rs --example continue_as_new --features testing
//! ```

use workflow::worlds::testing::TestWorld;
use workflow::{step, workflow};

#[step]
async fn send_digest(day: u32) -> String {
    format!("digest of day {day} sent")
}

/// Sends day `day`'s digest, then starts day `day + 1`'s run unless it was
/// the last, and returns the next run's ID.
#[workflow]
async fn daily_digest(day: u32, last: u32) -> Result<Option<String>, workflow::Error> {
    send_digest(day).await;
    if day == last {
        return Ok(None);
    }
    workflow::sleep(std::time::Duration::from_millis(100)).await;
    // Nothing waits on the next run's output, so it may start on newer code.
    let options = workflow::StartOptions::new().deployment_id(workflow::DeploymentId::Latest);
    let next = workflow::start_with(daily_digest, (day + 1, last), options).await?;
    Ok(Some(next.run_id().to_owned()))
}

#[tokio::main]
async fn main() -> Result<(), workflow::Error> {
    let world = TestWorld::new();
    let client = world.client();
    let mut run = daily_digest.start_on(client, 1, 3).await?;
    // Follow the chain from run to run.
    while let Some(next) = run.return_value().await? {
        println!("{} continued in {next}", run.run_id());
        run = client.get_run(next);
    }
    println!("{} was the last", run.run_id());
    world.close().await
}
