//! What the macros expand to. Not public API.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use serde::Serialize;
use serde::de::DeserializeOwned;
use workflow_sdk_rs_core::protocol::worker::{Command, CommandReply, InlinePolicy};

use crate::Error;
use crate::executor::{self, encoded, text, with_replay};

pub use crate::devalue::{Arguments, Error as DevalueError, from_str};
pub use crate::registry::{STEPS, StepEntry, StepReturn, WORKFLOWS, WorkflowEntry, WorkflowFuture};
pub use crate::worlds::BoxFuture;
pub use linkme;

/// Returns the length of [`name_bytes`]' name.
pub const fn name_len(path: &str) -> usize {
    let path = path.as_bytes();
    let (mut len, mut at) = (0, 0);
    while at < path.len() {
        at += separator_len(path, at);
        len += 1;
    }
    len
}

/// Returns a function's registered name from its path, with a `/` for each
/// `::` of its module.
pub const fn name_bytes<const LEN: usize>(path: &str) -> [u8; LEN] {
    let path = path.as_bytes();
    let mut name = [b'/'; LEN];
    let (mut len, mut at) = (0, 0);
    while at < path.len() {
        let read = separator_len(path, at);
        if read == 1 {
            name[len] = path[at];
        }
        at += read;
        len += 1;
    }
    name
}

/// Returns 2 where a `::` starts and 1 elsewhere.
const fn separator_len(path: &[u8], at: usize) -> usize {
    if path[at] == b':' && at + 1 < path.len() && path[at + 1] == b':' {
        2
    } else {
        1
    }
}

/// Returns [`name_bytes`]' name as text.
pub const fn name_str(name: &[u8]) -> &str {
    match std::str::from_utf8(name) {
        Ok(name) => name,
        Err(_) => panic!("a path is UTF-8"),
    }
}

/// Reports whether the current thread runs workflow code.
pub fn in_workflow() -> bool {
    executor::in_workflow()
}

/// The success and error types of a `Result`, under any alias.
pub trait Outcome {
    /// The success type.
    type Ok;
    /// The error type.
    type Err;
}

impl<T, E> Outcome for Result<T, E> {
    type Ok = T;
    type Err = E;
}

/// A step's output as a step attempt returns it. The handles it holds of
/// other runs' streams, and of sources, name new streams of the step's run,
/// piped in the background without the step waiting for them.
pub fn step_ok<T: Serialize + ?Sized>(value: &T) -> StepReturn {
    match step_returned(|| crate::devalue::to_step_string(value)) {
        Ok(text) => StepReturn::Ok(text),
        Err(error) => StepReturn::Err(serialization_error(
            "Failed to serialize step return value",
            error,
        )),
    }
}

/// Returns a step's output read from a value of `source`'s run, as
/// [`step_ok`] serializes one: the handles it holds of that run's streams
/// name copies in the step's run.
pub(crate) fn step_returned_text(
    text: &str,
    source: &crate::reader::Binding,
) -> Result<String, DevalueError> {
    step_returned(|| crate::argument_streams::rebind(text, source))
}

/// Serializes a step's output and pipes the streams it claims into the
/// step's run.
fn step_returned(
    serialize: impl FnOnce() -> Result<String, DevalueError>,
) -> Result<String, DevalueError> {
    let step = crate::step::scope();
    let own = step.as_ref().map(|step| step.invocation.run.run_id.clone());
    let (text, streams) =
        crate::argument_streams::collect(crate::argument_streams::Target::Run(own), serialize);
    if let Some(step) = step
        && text.is_ok()
    {
        crate::argument_streams::spawn_returned(step, streams);
    }
    text
}

/// A workflow's output as a replay returns it.
pub fn workflow_ok<T: Serialize + ?Sized>(value: &T) -> Result<String, String> {
    crate::devalue::to_string(value).map_err(|error| {
        serialization_error("Failed to serialize workflow return value", error).to_devalue()
    })
}

/// A workflow's arguments that did not decode, as its failure.
pub fn workflow_arguments_error(error: DevalueError) -> String {
    serialization_error("Failed to deserialize workflow arguments", error).to_devalue()
}

/// A step's arguments that did not decode, as its failure.
pub fn step_arguments_error(error: DevalueError) -> StepReturn {
    StepReturn::Err(serialization_error(
        "Failed to deserialize step arguments",
        error,
    ))
}

/// A workflow's error as a replay returns it.
pub fn workflow_err(error: Error) -> String {
    error.to_devalue()
}

/// The call of a step function: in workflow code, the scheduled step's
/// result; anywhere else, the function's body.
pub enum StepCall<B, R> {
    /// The step scheduled in workflow code.
    Scheduled(Pin<Box<dyn Future<Output = R> + Send>>),
    /// The body, run in place.
    Body(Pin<Box<B>>),
}

impl<B: Future<Output = R>, R> Future for StepCall<B, R> {
    type Output = R;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<R> {
        match self.get_mut() {
            StepCall::Scheduled(future) => future.as_mut().poll(cx),
            StepCall::Body(future) => future.as_mut().poll(cx),
        }
    }
}

/// Schedules a step whose function returns a `Result`: a recorded failure
/// converts into the function's error type.
pub fn schedule_result<R>(
    name: &'static str,
    arguments: Result<String, DevalueError>,
) -> Pin<Box<dyn Future<Output = R> + Send>>
where
    R: Outcome + From<Result<<R as Outcome>::Ok, <R as Outcome>::Err>> + Send + 'static,
    R::Ok: DeserializeOwned,
    R::Err: From<Error>,
{
    let scheduled = schedule(name, arguments);
    Box::pin(async move {
        let result = match scheduled.await {
            Ok(output) => crate::devalue::from_str::<R::Ok>(&output).map_err(|error| {
                R::Err::from(serialization_error(
                    "Failed to deserialize step return value",
                    error,
                ))
            }),
            Err(error) => Err(R::Err::from(error)),
        };
        R::from(result)
    })
}

/// Schedules a step whose function returns a value: a recorded failure
/// fails the run, as an error the workflow does not catch.
pub fn schedule_value<T>(
    name: &'static str,
    arguments: Result<String, DevalueError>,
) -> Pin<Box<dyn Future<Output = T> + Send>>
where
    T: DeserializeOwned + Send + 'static,
{
    let scheduled = schedule(name, arguments);
    Box::pin(async move {
        let error = match scheduled.await {
            Ok(output) => match crate::devalue::from_str::<T>(&output) {
                Ok(value) => return value,
                Err(error) => serialization_error("Failed to deserialize step return value", error),
            },
            Err(error) => error,
        };
        with_replay(|replay| replay.fail(error.to_devalue()));
        crate::api::halt().await;
        unreachable!("a halted replay never resumes")
    })
}

/// Sends a step's `ScheduleStep` and returns the future of its result.
fn schedule(
    name: &'static str,
    arguments: Result<String, DevalueError>,
) -> impl Future<Output = Result<String, Error>> + Send + 'static {
    let command = match arguments {
        Ok(input) => Command::Step {
            step_name: name.to_owned(),
            input: encoded(input),
            inline: InlinePolicy::Auto,
            input_error: None,
            replay_only: false,
        },
        // The core records the step as failed with the error, as the SDK
        // does.
        Err(error) => Command::Step {
            step_name: name.to_owned(),
            input: encoded(String::new()),
            inline: InlinePolicy::Auto,
            input_error: Some(encoded(
                serialization_error("Failed to serialize step arguments", error).to_devalue(),
            )),
            replay_only: false,
        },
    };
    let step = with_replay(|replay| {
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
    .flatten();
    async move {
        let step = match step {
            Some(Ok(step)) => Some(step),
            Some(Err(lost)) => return Err(lost),
            None => None,
        };
        let Some(step) = step else {
            crate::api::halt().await;
            unreachable!("a halted replay never resumes")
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

fn serialization_error(message: &str, cause: DevalueError) -> Error {
    Error::named("SerializationError", message)
        .into_fatal()
        .with_cause(Error::new(cause.to_string()))
}

/// Converts a returned error to a recorded one, whatever its type: the
/// macros call `(&&&&Encode(&error)).encode_error()`, which picks the most
/// specific conversion the error's type has.
pub mod encode {
    use std::fmt::Display;

    use crate::Error;

    /// An error to convert.
    pub struct Encode<'a, E: ?Sized>(pub &'a E);

    /// An error type that derives `StepError`: the variant holding a
    /// `workflow::Error` converts to it whatever the type's `source()`.
    pub trait HoldsError {
        /// Returns the held `workflow::Error`, when this value holds one.
        fn held_error(&self) -> Option<&Error>;
    }

    /// A `StepError` type.
    pub trait EncodeHeld {
        /// Converts the error.
        fn encode_error(&self) -> Error;
    }

    impl<E: HoldsError + std::error::Error + 'static> EncodeHeld for &&&Encode<'_, E> {
        fn encode_error(&self) -> Error {
            match self.0.held_error() {
                Some(error) => error.clone(),
                None => Error::from_dyn(self.0),
            }
        }
    }

    /// `Box<dyn Error>`, whose source chain is read.
    pub trait EncodeBoxed {
        /// Converts the error.
        fn encode_error(&self) -> Error;
    }

    impl EncodeBoxed for &&&Encode<'_, Box<dyn std::error::Error + Send + Sync>> {
        fn encode_error(&self) -> Error {
            Error::from_dyn(self.0.as_ref())
        }
    }

    impl EncodeBoxed for &&&Encode<'_, Box<dyn std::error::Error>> {
        fn encode_error(&self) -> Error {
            Error::from_dyn(self.0.as_ref())
        }
    }

    /// `anyhow::Error`, whose chain is read.
    #[cfg(feature = "anyhow")]
    pub trait EncodeAnyhow {
        /// Converts the error.
        fn encode_error(&self) -> Error;
    }

    #[cfg(feature = "anyhow")]
    impl EncodeAnyhow for &&&Encode<'_, anyhow::Error> {
        fn encode_error(&self) -> Error {
            let error: &(dyn std::error::Error + Send + Sync + 'static) = self.0.as_ref();
            Error::from_dyn(error)
        }
    }

    /// A `std::error::Error`, whose source chain is read.
    pub trait EncodeStd {
        /// Converts the error.
        fn encode_error(&self) -> Error;
    }

    impl<E: std::error::Error + 'static> EncodeStd for &&Encode<'_, E> {
        fn encode_error(&self) -> Error {
            Error::from_dyn(self.0)
        }
    }

    /// Any error that displays, such as a `String`.
    pub trait EncodeDisplay {
        /// Converts the error.
        fn encode_error(&self) -> Error;
    }

    impl<E: Display + ?Sized> EncodeDisplay for &Encode<'_, E> {
        fn encode_error(&self) -> Error {
            Error::new(self.0.to_string())
        }
    }
}

#[cfg(test)]
// The extra borrows pick the conversion, as the macros' calls do.
#[allow(clippy::needless_borrow)]
mod tests {
    use super::encode::*;

    #[test]
    fn errors_convert_by_their_type() {
        let boxed: Box<dyn std::error::Error + Send + Sync> =
            crate::FatalError::new(crate::Error::new("x")).into();
        assert!((&&&&Encode(&boxed)).encode_error().is_fatal());
        let io = std::io::Error::other("disk");
        assert_eq!((&&&&Encode(&io)).encode_error().message(), "disk");
        let text = String::from("plain");
        assert_eq!((&&&&Encode(&text)).encode_error().message(), "plain");
    }

    #[derive(Debug)]
    enum Held {
        Failed(crate::Error),
        Other,
    }

    impl std::fmt::Display for Held {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("held")
        }
    }

    impl std::error::Error for Held {}

    impl HoldsError for Held {
        fn held_error(&self) -> Option<&crate::Error> {
            match self {
                Held::Failed(error) => Some(error),
                Held::Other => None,
            }
        }
    }

    #[test]
    fn held_errors_keep_their_marks_without_a_source() {
        let held = Held::Failed(crate::FatalError::new(crate::Error::new("x")).into());
        assert!((&&&&Encode(&held)).encode_error().is_fatal());
        assert_eq!((&&&&Encode(&Held::Other)).encode_error().message(), "held");
    }
}
