//! A hook defined once and shared by the workflow that waits on it and the
//! code that answers it, as the Workflow SDK's `defineHook()` is, with a
//! check of each payload, on the test World in a temporary directory.
//!
//! ```sh
//! cargo run -p workflow-sdk-rs --example typed_hook --features testing
//! ```

use serde::{Deserialize, Serialize};
use workflow::worlds::testing::{TestWorld, wait_for_hook};
use workflow::{TypedHook, step, workflow};

#[derive(Debug, Serialize, Deserialize)]
struct Refund {
    approved: bool,
    by: String,
}

/// The one definition both sides use: the workflow creates the hook from
/// it and the sender resumes it through it, both typed as `Refund`.
static REFUND: TypedHook<Refund> = workflow::define_hook::<Refund>().validate(|decision| {
    if decision.by.is_empty() {
        return Err(workflow::Error::new("a refund needs an approver"));
    }
    Ok(())
});

fn token(order: &str) -> String {
    format!("refund:{order}")
}

#[step]
async fn pay_back(order: String) -> String {
    format!("{order} refunded")
}

#[workflow]
async fn refund(order: String) -> Result<String, workflow::Error> {
    let decision = REFUND
        .create_with(workflow::HookOptions::new().token(token(&order)))
        .await?;
    if !decision.approved {
        return Ok(format!("{order}: refund declined by {}", decision.by));
    }
    Ok(format!("{} (by {})", pay_back(order).await, decision.by))
}

#[tokio::main]
async fn main() -> Result<(), workflow::Error> {
    let world = TestWorld::new();
    let run = refund.start_on(world.world(), "order-7".into()).await?;
    wait_for_hook(&run).await?;

    // The sender: a payload the definition refuses is never sent.
    let unsigned = Refund {
        approved: true,
        by: String::new(),
    };
    let refused = REFUND
        .resume_on(world.world(), &token("order-7"), &unsigned)
        .await;
    println!("refused: {}", refused.unwrap_err());
    let signed = Refund {
        approved: true,
        by: "ada".into(),
    };
    REFUND
        .resume_on(world.world(), &token("order-7"), &signed)
        .await?;
    println!("{}", run.return_value().await?);
    world.close().await
}
