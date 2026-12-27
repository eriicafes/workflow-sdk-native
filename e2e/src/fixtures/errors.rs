//! Errors steps and workflows fail with.

use serde::{Deserialize, Serialize, Serializer};
use serde_json::{Value, json};
use workflow::{Error, FatalError, RetryableError, get_step_metadata, step, workflow};

use super::{Result, date_now, fixtures, millis, secs};

fixtures! {
    workflows: [
        errorFatalCatchable,
        errorRetryCustomDelay,
        errorRetryDisabled,
        errorRetryFatal,
        errorRetrySuccess,
        errorStepThrowFatalRoundTrip,
        errorWorkflowThrowFatalRoundTrip,
        serializationErrorStepArgsCaught,
        serializationErrorStepArgsUncaught,
        serializationErrorStepReturnCaught,
        serializationErrorStepReturnUncaught,
        stepNotRegisteredCatchable,
        stepNotRegisteredUncaught,
    ],
    steps: [
        acceptAnyValue,
        retryUntilAttempt3,
        returnUnserializableValue,
        throwFatalError,
        throwFatalErrorWithCause,
        throwRetryableError,
        throwWithNoRetries,
    ],
}

fn attempt() -> u32 {
    get_step_metadata().map_or(1, |metadata| metadata.attempt)
}

#[step]
async fn retryUntilAttempt3() -> Result<u32> {
    match attempt() {
        attempt @ ..3 => Err(Error::new(format!("Failed on attempt {attempt}"))),
        attempt => Ok(attempt),
    }
}

#[workflow]
async fn errorRetrySuccess() -> Result<Value> {
    Ok(json!({ "finalAttempt": retryUntilAttempt3().await? }))
}

#[step]
async fn throwFatalError() -> Result<()> {
    Err(FatalError::msg("Fatal step error").into())
}

#[workflow]
async fn errorRetryFatal() -> Result<String> {
    throwFatalError().await?;
    Ok("never reached".into())
}

#[step]
async fn throwRetryableError() -> Result<Value> {
    let attempt = attempt();
    if attempt == 1 {
        return Err(RetryableError::msg("Retryable error", secs(10)).into());
    }
    let started_at = get_step_metadata().map_or(0, |metadata| millis(metadata.step_started_at));
    Ok(json!({ "attempt": attempt, "duration": date_now() - started_at }))
}

#[workflow]
async fn errorRetryCustomDelay() -> Result<Value> {
    throwRetryableError().await
}

#[step(max_retries = 0)]
async fn throwWithNoRetries() -> Result<()> {
    Err(Error::new(format!("Failed on attempt {}", attempt())))
}

#[workflow]
async fn errorRetryDisabled() -> Value {
    match throwWithNoRetries().await {
        Ok(()) => json!({ "failed": false, "attempt": null }),
        Err(error) => {
            let attempt = error.message().rsplit("attempt ").next();
            let attempt = attempt.and_then(|attempt| attempt.parse::<u32>().ok());
            json!({ "failed": true, "attempt": attempt })
        }
    }
}

#[workflow]
async fn errorFatalCatchable() -> Value {
    match throwFatalError().await {
        Ok(()) => json!({ "caught": false, "isFatal": false }),
        Err(error) => json!({ "caught": true, "isFatal": error.is_fatal() }),
    }
}

#[step]
async fn throwFatalErrorWithCause() -> Result<()> {
    let root = Error::named("TypeError", "underlying type error");
    Err(Error::from(FatalError::msg("fatal with cause")).with_cause(root))
}

#[workflow]
async fn errorStepThrowFatalRoundTrip() -> Value {
    let Err(error) = throwFatalErrorWithCause().await else {
        return json!({ "caught": false });
    };
    let cause = error.cause();
    json!({
        "caught": true,
        "isFatal": error.is_fatal(),
        "isInstanceOf": error.name() == "FatalError",
        "message": error.message(),
        "name": error.name(),
        "hasFatalProp": error.is_fatal(),
        "causeIsTypeError": cause.is_some_and(|cause| cause.name() == "TypeError"),
        "causeName": cause.map(Error::name),
        "causeMessage": cause.map(Error::message),
    })
}

#[workflow]
async fn errorWorkflowThrowFatalRoundTrip() -> Result<()> {
    let root = Error::named("RangeError", "out of bounds");
    Err(Error::from(FatalError::msg("workflow exploded")).with_cause(root))
}

/// A value serde can't serialize, as a class without a serializer is in
/// JavaScript.
#[derive(Deserialize)]
struct UnserializableValue;

impl Serialize for UnserializableValue {
    fn serialize<S: Serializer>(&self, _: S) -> std::result::Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom(
            "UnserializableValue has no serialized form",
        ))
    }
}

#[step]
async fn acceptAnyValue(value: UnserializableValue) -> Result<Value> {
    let UnserializableValue = value;
    Ok(json!({ "received": true }))
}

#[step]
async fn returnUnserializableValue() -> Result<UnserializableValue> {
    Ok(UnserializableValue)
}

#[workflow]
async fn serializationErrorStepArgsCaught() -> Value {
    match acceptAnyValue(UnserializableValue).await {
        Ok(_) => json!({ "caught": false }),
        Err(error) => json!({
            "caught": true,
            "name": error.name(),
            "messageIncludesStepArguments":
                error.message().contains("Failed to serialize step arguments"),
        }),
    }
}

#[workflow]
async fn serializationErrorStepArgsUncaught() -> Result<Value> {
    acceptAnyValue(UnserializableValue).await?;
    Ok(json!({ "caught": false }))
}

#[workflow]
async fn serializationErrorStepReturnCaught() -> Value {
    match returnUnserializableValue().await {
        Ok(_) => json!({ "caught": false }),
        Err(error) => json!({
            "caught": true,
            "name": error.name(),
            "messageIncludesReturnValue":
                error.message().contains("Failed to serialize step return value"),
        }),
    }
}

#[workflow]
async fn serializationErrorStepReturnUncaught() -> Result<Value> {
    returnUnserializableValue().await?;
    Ok(json!({ "caught": false }))
}

/// Left out of the registry, as [`anotherNonExistentStep`] is, so the
/// executor that runs its delivery doesn't have it.
#[step]
async fn nonExistentStep() -> Result<()> {
    Ok(())
}

#[step]
async fn anotherNonExistentStep() -> Result<()> {
    Ok(())
}

#[workflow]
async fn stepNotRegisteredCatchable() -> Value {
    match nonExistentStep().await {
        Ok(()) => json!({ "caught": false, "error": null }),
        Err(error) => json!({ "caught": true, "error": error.message() }),
    }
}

#[workflow]
async fn stepNotRegisteredUncaught() -> Result<()> {
    anotherNonExistentStep().await
}
