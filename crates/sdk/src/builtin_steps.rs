//! The SDK's built-in steps: the steps the SDK's own calls schedule, which
//! every [`Registry`](crate::Registry) runs.
//!
//! A built-in step is a [`StepEntry`] named `step//workflow//<name>` in
//! [`BUILTIN_STEPS`], whose body [`run`] runs with a [`Client`] of the World
//! the step runs in. A client call made in workflow code, such as a run's
//! status, goes through [`client_call`], which schedules its step inline, so
//! the call is recorded and a replay returns what the first delivery read.
//! Outside workflow code the call runs at once.

use std::future::Future;
use std::task::Poll;

use serde::Serialize;
use serde::de::DeserializeOwned;
use workflow_sdk_rs_core::protocol::worker::{Command, CommandReply, InlinePolicy};

use crate::Error;
use crate::client::Client;
use crate::executor::{encoded, text, with_replay};
use crate::registry::{StepEntry, StepReturn};

/// Every built-in step.
#[linkme::distributed_slice]
pub(crate) static BUILTIN_STEPS: [StepEntry];

/// Makes a client call: in workflow code as the built-in step `step`,
/// scheduled inline, which returns its recorded output on a replay; and
/// elsewhere by running `body` with `client`. `body` is the function `step`
/// runs with [`run`].
pub(crate) async fn client_call<I, O, F, Fut>(
    step: &'static StepEntry,
    client: &Client,
    input: I,
    body: F,
) -> Result<O, Error>
where
    I: Serialize,
    O: DeserializeOwned,
    F: FnOnce(Client, I) -> Fut,
    Fut: Future<Output = Result<O, Error>>,
{
    if crate::executor::in_workflow() {
        let output = schedule(step.name, &input).await?;
        return Ok(crate::devalue::from_str(&output)?);
    }
    body(client.clone(), input).await
}

/// Runs a built-in step's attempt: decodes its input, runs `body` with a
/// client of the World the step runs in, and returns its output. An error
/// fails the attempt, which is retried unless it is
/// [`FatalError`](crate::FatalError).
pub(crate) async fn run<I, O, F, Fut>(input: String, body: F) -> StepReturn
where
    I: DeserializeOwned,
    O: Serialize,
    F: FnOnce(Client, I) -> Fut,
    Fut: Future<Output = Result<O, Error>>,
{
    let returned = async {
        let input: I = crate::devalue::from_str(&input)?;
        let world = crate::step::world()
            .ok_or_else(|| Error::new("internal error: a built-in step ran outside a step"))?;
        body(Client::from_arc(world), input).await
    }
    .await;
    match returned {
        Ok(output) => crate::__private::step_ok(&output),
        Err(error) => StepReturn::Err(error),
    }
}

/// Schedules the built-in step `name` inline with `input` at once, as a
/// step function's call does, and returns the future of its output, as
/// devalue text. The step's failure is its error.
pub(crate) fn schedule<T: Serialize + ?Sized>(
    name: &str,
    input: &T,
) -> impl Future<Output = Result<String, Error>> + Send + use<T> {
    let scheduled = crate::devalue::to_string(input)
        .map_err(Error::from)
        .map(|input| {
            let command = Command::Step {
                step_name: name.to_owned(),
                input: encoded(input),
                inline: InlinePolicy::Always,
                input_error: None,
                replay_only: false,
            };
            with_replay(|replay| {
                if let Some(lost) = replay.lease_lost() {
                    return Some(Err(lost));
                }
                match replay.command(command) {
                    Some(CommandReply::StepScheduled {
                        correlation_id: step_id,
                    }) => Some(Ok(step_id)),
                    _ => None,
                }
            })
            .flatten()
        });
    async move {
        let step = match scheduled? {
            Some(Ok(step)) => step,
            Some(Err(lost)) => return Err(lost),
            None => {
                crate::api::halt().await;
                unreachable!("a halted replay never resumes")
            }
        };
        let result = std::future::poll_fn(|cx| {
            match with_replay(|replay| replay.step_result(&step, cx)).flatten() {
                Some(result) => Poll::Ready(result),
                None => Poll::Pending,
            }
        })
        .await;
        result
            .map(|output| text(&output))
            .map_err(|error| Error::from_devalue(&text(&error)))
    }
}
