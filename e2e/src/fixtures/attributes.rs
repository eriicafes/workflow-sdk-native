//! Run attributes set in workflow and step code.

use futures_util::FutureExt;
use workflow::{FatalError, set_attributes, sleep, step, workflow};

use super::{Result, fixtures, ms};

fixtures! {
    workflows: [
        setAttributesFireAndForgetWorkflow,
        setAttributesInsideStepWorkflow,
        setAttributesParallelWorkflow,
        setAttributesThrowsAfterWorkflow,
        setAttributesWorkflow,
    ],
    steps: [setAttributesFromStep],
}

#[workflow]
async fn setAttributesWorkflow(input: i64) -> Result<i64> {
    set_attributes([("phase", Some("init")), ("source", Some("workflow-body"))]).await?;
    set_attributes([("phase", Some("done"))]).await?;
    set_attributes([("source", None::<&str>)]).await?;
    Ok(input * 3)
}

#[step]
async fn setAttributesFromStep(input: i64) -> Result<i64> {
    set_attributes([
        ("phase", Some("step-started".to_owned())),
        ("source", Some("step-body".to_owned())),
        ("input", Some(input.to_string())),
    ])
    .await?;
    set_attributes([("phase", Some("step-done"))]).await?;
    Ok(input * 4)
}

#[workflow]
async fn setAttributesInsideStepWorkflow(input: i64) -> Result<i64> {
    setAttributesFromStep(input).await
}

/// Polls each write once, which records it, and leaves it.
#[workflow]
async fn setAttributesFireAndForgetWorkflow() -> String {
    let forget = |attributes: Vec<(&'static str, Option<&'static str>)>| {
        let _ = set_attributes(attributes).now_or_never();
    };
    forget(vec![
        ("phase", Some("init")),
        ("mode", Some("fire-and-forget")),
    ]);
    sleep(ms(100)).await;
    forget(vec![("phase", Some("mid"))]);
    sleep(ms(100)).await;
    forget(vec![("phase", Some("done"))]);
    "completed".into()
}

#[workflow]
async fn setAttributesParallelWorkflow() -> Result<String> {
    workflow::try_join!(
        set_attributes([("a", Some("1"))]),
        set_attributes([("b", Some("2"))]),
        set_attributes([("c", Some("3"))]),
    )?;
    Ok("done".into())
}

#[workflow]
async fn setAttributesThrowsAfterWorkflow() -> Result<()> {
    set_attributes([
        ("phase", Some("about-to-fail")),
        ("reason", Some("intentional")),
    ])
    .await?;
    Err(FatalError::msg("intentional failure to test attribute persistence").into())
}
