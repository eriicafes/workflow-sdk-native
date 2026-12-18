//! A workflow that waits for a person: it creates a hook with a known
//! token and sleeps until someone resumes it, on the in-memory test World.
//!
//! ```sh
//! cargo run -p workflow-sdk-rs --example approval --features testing
//! ```

use std::time::Duration;

use serde::{Deserialize, Serialize};
use workflow::{HookOptions, Worker, step, workflow};

#[derive(Debug, Serialize, Deserialize)]
struct Decision {
    approved: bool,
    by: String,
}

#[step]
async fn notify(request: String) {
    println!("waiting for approval of {request}");
}

#[workflow]
async fn expense(request: String) -> Result<String, workflow::Error> {
    let mut hook = workflow::create_hook_with::<Decision>(HookOptions {
        token: Some(format!("expense:{request}")),
        ..Default::default()
    });
    notify(request.clone()).await;
    let reminder = workflow::sleep(Duration::from_secs(60 * 60 * 24));
    match workflow::future::select(hook.next(), reminder).await {
        workflow::future::Either::Left(decision) => {
            let decision = decision?;
            Ok(format!(
                "{request}: approved={} by {}",
                decision.approved, decision.by
            ))
        }
        workflow::future::Either::Right(_) => Ok(format!("{request}: nobody answered in a day")),
    }
}

#[tokio::main]
async fn main() -> Result<(), workflow::Error> {
    let world = workflow::testing::TestWorld::new();
    let worker = Worker::new(world.clone());
    tokio::spawn({
        let worker = worker.clone();
        async move { worker.run().await }
    });

    let run = expense.start("travel-42".into()).await?;
    let decision = Decision {
        approved: true,
        by: "ada".into(),
    };
    // The hook exists once the workflow reached it.
    while workflow::resume_hook("expense:travel-42", &decision)
        .await
        .is_err()
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    println!("{}", run.result().await?);
    world.close();
    Ok(())
}
