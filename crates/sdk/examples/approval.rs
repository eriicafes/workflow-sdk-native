//! A workflow that waits for a person: the run is started with a hook that
//! claims a known token, so a person can answer as soon as the start
//! returns, and the workflow waits for the answer or a day, on the test
//! World in a temporary directory.
//!
//! ```sh
//! cargo run -p workflow-sdk-rs --example approval --features testing
//! ```

use serde::{Deserialize, Serialize};
use workflow::worlds::testing::TestWorld;
use workflow::{StartHookOptions, StartOptions, step, workflow};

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
    // The hook the start claimed the token for.
    let mut hook = workflow::create_hook_with::<Decision>(
        workflow::HookOptions::new().token(format!("expense:{request}")),
    );
    notify(request.clone()).await;
    let reminder = workflow::sleep(std::time::Duration::from_secs(60 * 60 * 24));
    let decision = std::pin::pin!(hook.next());
    match workflow::future::select(decision, reminder).await {
        workflow::future::Either::Left((decision, _reminder)) => {
            let decision = decision?;
            Ok(format!(
                "{request}: approved={} by {}",
                decision.approved, decision.by
            ))
        }
        workflow::future::Either::Right((_, _next)) => {
            Ok(format!("{request}: nobody answered in a day"))
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), workflow::Error> {
    let world = TestWorld::new();
    let client = world.client();

    // The start claims the hook's token with the run, so the answer can be
    // sent at once, before the workflow reaches its hook.
    let options = StartOptions::new().hook(StartHookOptions::new("expense:travel-42"));
    let run = client
        .start_with(expense, "travel-42".into(), options)
        .await?;
    let decision = Decision {
        approved: true,
        by: "ada".into(),
    };
    client.resume_hook("expense:travel-42", &decision).await?;
    println!("{}", run.return_value().await?);
    world.close().await
}
