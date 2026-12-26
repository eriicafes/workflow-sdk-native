//! Races two steps and stops the loser: a guard aborts the signal both
//! steps took once the race settles, and a step gives up on a durable
//! timeout.
//!
//! ```sh
//! cargo run -p workflow-sdk-rs --example cancellation --features testing
//! ```

use std::time::Duration;

use workflow::worlds::testing::TestWorld;
use workflow::{AbortSignal, step, workflow};

/// Answers after `delay`, or gives up for good once its signal aborts.
#[step]
async fn lookup(
    source: String,
    delay_ms: u64,
    signal: AbortSignal,
) -> Result<String, workflow::Error> {
    let answer = signal
        .run(tokio::time::sleep(Duration::from_millis(delay_ms)))
        .await;
    match answer {
        Ok(()) => Ok(format!("answer from {source}")),
        Err(reason) => {
            println!("{source} stopped: {reason}");
            Err(workflow::FatalError::new(reason).into())
        }
    }
}

#[workflow]
async fn fastest() -> Result<String, workflow::Error> {
    let winner = {
        let controller = workflow::AbortController::new();
        // Aborts the controller at the end of the block, stopping the loser.
        let _abort = controller.abort_on_drop();
        workflow::future::race([
            lookup("cache".into(), 50, controller.signal()),
            lookup("database".into(), 60_000, controller.signal()),
        ])
        .await?
    };
    // A durable timeout: every replay times out at the same point.
    let late = lookup(
        "archive".into(),
        60_000,
        AbortSignal::timeout(Duration::from_millis(200)),
    )
    .await;
    Ok(format!("{winner}; archive: {}", late.unwrap_err().name()))
}

#[tokio::main]
async fn main() -> Result<(), workflow::Error> {
    // A World in a temporary directory, removed when it is dropped.
    let world = TestWorld::new();
    let run = fastest.start_on(world.client()).await?;
    println!("{}", run.return_value().await?);
    world.close().await
}
