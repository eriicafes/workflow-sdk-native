//! Errors as the Workflow SDK records them.

use std::fmt;
use std::time::{Duration, SystemTime};

use workflow_sdk_rs_core::error::{Cause, ErrorRecord, FieldValue};
use workflow_sdk_rs_core::protocol::time::Timestamp;

pub use kinds::{
    AbortError, ErrorKind, HookConflictError, HookForceClaimedError, HookNotFoundError,
    LockConcurrencyTooHighError, LockFailedError, LockLostError, LockWaitlistFullError,
    RateLimitMaxWaitError, SdkError, TimeoutError, WorkflowRunCancelledError,
    WorkflowRunFailedError, WorkflowRunNotFoundError,
};

mod kinds;

use crate::devalue::{self, Node};

/// An error a workflow or step recorded, or one that ends one.
///
/// [`FatalError`] marks an error that must not be retried, and
/// [`RetryableError`] one to retry after a delay; either is found anywhere in
/// an error's `source()` chain, so it survives wrapping in `anyhow` or an enum.
///
/// An error of one of the Workflow SDK's error types, such as a
/// [`LockLostError`], carries the type's fields, whether the SDK made it or
/// read it from a run. [`downcast_ref`](Self::downcast_ref) and the type's
/// `is`, as the Workflow SDK's `LockLostError.is(error)`, test for one
/// type, and [`kind`](Self::kind) matches on all of them:
///
/// ```ignore
/// match workflow::lock("account:1", options).await {
///     Ok(slot) => sync(slot).await,
///     Err(error) if workflow::LockLostError::is(&error) => retry_later().await,
///     Err(error) => Err(error),
/// }
/// if let Some(lost) = error.downcast_ref::<workflow::LockLostError>() {
///     println!("lost {} at {:?}", lost.key, lost.lease_expires_at);
/// }
/// ```
///
/// Other errors, such as a step's own or one another language recorded,
/// are known by their [`name`](Self::name).
#[derive(Clone)]
pub struct Error {
    name: String,
    message: String,
    stack: Option<String>,
    cause: Option<Box<Error>>,
    fatal: bool,
    retry_after: Option<Duration>,
    /// The error's type and fields, for an error of one of the SDK's types.
    kind: Option<Box<ErrorKind>>,
    /// The error as it was recorded, written back unchanged.
    recorded: Option<String>,
}

/// An error that fails a step without retrying it, as the Workflow SDK's
/// `FatalError` does. It converts into an [`Error`], and is found anywhere
/// in an error's `source()` chain, so it survives wrapping in `anyhow` or
/// an enum.
#[derive(Clone)]
pub struct FatalError(Error);

impl FatalError {
    /// Returns a fatal error of `error`, any error type: an [`Error`], a
    /// step's own error, or a message as a `String` or `&str`.
    pub fn new(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        let source: Box<dyn std::error::Error + Send + Sync> = error.into();
        FatalError(Error {
            fatal: true,
            ..Error::from_dyn(source.as_ref())
        })
    }

    /// Returns a fatal error with a message, as [`Error::new`] returns an
    /// error with one.
    pub fn msg(message: impl Into<String>) -> Self {
        FatalError(Error::new(message).into_fatal())
    }
}

/// An error that retries a step after a delay, as the Workflow SDK's
/// `RetryableError` with `retryAfter` does. It converts into an [`Error`],
/// and is found anywhere in an error's `source()` chain.
#[derive(Clone)]
pub struct RetryableError(Error);

impl RetryableError {
    /// Returns an error of `error` that retries its step after
    /// `retry_after`.
    pub fn new(
        error: impl Into<Box<dyn std::error::Error + Send + Sync>>,
        retry_after: Duration,
    ) -> Self {
        let source: Box<dyn std::error::Error + Send + Sync> = error.into();
        RetryableError(Error {
            retry_after: Some(retry_after),
            ..Error::from_dyn(source.as_ref())
        })
    }

    /// Returns an error with a message that retries its step after
    /// `retry_after`, as [`Error::new`] returns an error with one.
    pub fn msg(message: impl Into<String>, retry_after: Duration) -> Self {
        RetryableError(Error {
            retry_after: Some(retry_after),
            ..Error::new(message)
        })
    }
}

impl Error {
    /// Returns an error with a message, recorded as a JavaScript `Error`.
    pub fn new(message: impl Into<String>) -> Self {
        Error::named("Error", message)
    }

    /// Returns an error with a name, recorded as an `Error` with that name.
    /// The name of one of the SDK's error types makes an error of that
    /// type, whose fields are empty.
    pub fn named(name: impl Into<String>, message: impl Into<String>) -> Self {
        let name = name.into();
        let kind = ErrorKind::read(&name, &[]).map(Box::new);
        Error {
            name,
            message: message.into(),
            stack: None,
            cause: None,
            fatal: false,
            retry_after: None,
            kind,
            recorded: None,
        }
    }

    /// Returns an error of one of the SDK's error types, with its fields.
    pub(crate) fn of_kind(kind: ErrorKind, message: impl Into<String>) -> Self {
        Error {
            kind: Some(Box::new(kind)),
            ..Error::named(String::new(), message)
        }
        .renamed()
    }

    /// Names the error after its kind.
    fn renamed(mut self) -> Self {
        if let Some(kind) = &self.kind {
            self.name = kind.name().to_owned();
        }
        self
    }

    /// What the error is: one of the Workflow SDK's error types, with its
    /// fields, or [`ErrorKind::Other`].
    pub fn kind(&self) -> &ErrorKind {
        self.kind.as_deref().unwrap_or(&ErrorKind::Other)
    }

    /// The error as the SDK's error type `T`, such as a [`LockLostError`],
    /// when it is one, as the Workflow SDK's `T.is(error)` tests it.
    pub fn downcast_ref<T: SdkError>(&self) -> Option<&T> {
        T::from_kind(self.kind())
    }

    /// The error's kind, to fill in fields its maker did not know.
    pub(crate) fn kind_mut(&mut self) -> Option<&mut ErrorKind> {
        self.kind.as_deref_mut()
    }

    /// Marks the error as one that fails its step without a retry.
    pub(crate) fn into_fatal(mut self) -> Self {
        self.fatal = true;
        self
    }

    /// Sets the error's cause.
    pub fn with_cause(mut self, cause: Error) -> Self {
        self.cause = Some(Box::new(cause));
        self.recorded = None;
        self
    }

    /// The error's name, such as `Error` or `FatalError`.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The error's message.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// The error's stack as it was recorded, when it was.
    pub fn stack(&self) -> Option<&str> {
        self.stack.as_deref()
    }

    /// The error's cause.
    pub fn cause(&self) -> Option<&Error> {
        self.cause.as_deref()
    }

    /// Reports whether the error is fatal: a step that returns it is not
    /// retried.
    pub fn is_fatal(&self) -> bool {
        self.fatal || self.name == "FatalError"
    }

    /// The delay before a step that returned the error is retried, when it
    /// asked for one, as a [`RetryableError`]'s `retryAfter`.
    pub fn retry_after(&self) -> Option<Duration> {
        self.retry_after
    }

    /// Returns the error of a source chain, keeping the fatal and retry
    /// marks of any [`Error`] in it.
    pub(crate) fn from_dyn(error: &(dyn std::error::Error + 'static)) -> Error {
        if let Some(own) = error.downcast_ref::<Error>() {
            return own.clone();
        }
        if let Some(FatalError(own)) = error.downcast_ref::<FatalError>() {
            return own.clone();
        }
        if let Some(RetryableError(own)) = error.downcast_ref::<RetryableError>() {
            return own.clone();
        }
        let mut converted = Error::new(error.to_string());
        if let Some(source) = error.source() {
            let cause = Error::from_dyn(source);
            converted.fatal = cause.fatal;
            converted.retry_after = cause.retry_after;
            converted.cause = Some(Box::new(cause));
        }
        converted
    }

    /// Reads an error the SDK or the core recorded as devalue text. A value
    /// that is not an error reads as an error of its text.
    pub(crate) fn from_devalue(text: &str) -> Error {
        let mut error = match devalue::node::parse(text) {
            Ok(node) => Error::from_node(node),
            Err(_) => Error::new(text),
        };
        error.recorded = Some(text.to_owned());
        error
    }

    fn from_node(node: Node) -> Error {
        let (kind, entries) = match node {
            Node::Typed(kind, value) => match *value {
                Node::Object(entries) => (kind, entries),
                other => return Error::new(describe(&other)),
            },
            Node::Object(entries) => ("Error".to_owned(), entries),
            other => return Error::new(describe(&other)),
        };
        let mut error = Error::named(kind.clone(), "");
        let mut fields = Vec::new();
        for (key, value) in entries {
            match (key.as_str(), value) {
                ("name", Node::String(name)) if kind == "Error" || kind == "DOMException" => {
                    error.name = name
                }
                ("message", Node::String(message)) => error.message = message,
                ("stack", Node::String(stack)) => error.stack = Some(stack),
                ("cause", cause @ Node::Typed(..)) => {
                    error.cause = Some(Box::new(Error::from_node(cause)));
                }
                (_, value) => fields.push((key, value)),
            }
        }
        error.kind = ErrorKind::read(&error.name, &fields).map(Box::new);
        error.fatal = kind == "FatalError";
        error
    }

    /// Returns the error as devalue text, as the Workflow SDK records it: an
    /// error read from a run as it was read, a fatal one as a `FatalError`,
    /// one with a retry delay as a `RetryableError`, and others as a plain
    /// `Error` with their name.
    pub(crate) fn to_devalue(&self) -> String {
        if let Some(recorded) = &self.recorded {
            return recorded.clone();
        }
        self.record().to_devalue()
    }

    fn record(&self) -> ErrorRecord {
        let mut record = if self.fatal && self.name == "Error" {
            ErrorRecord::typed("FatalError", &self.message)
        } else if let (Some(delay), "Error") = (self.retry_after, self.name.as_str()) {
            let due = crate::clock::system_now() + delay;
            ErrorRecord::typed("RetryableError", &self.message)
                .with_field("retryAfter", FieldValue::Date(timestamp(due)))
        } else if is_sdk_type(&self.name) {
            ErrorRecord::typed(&self.name, &self.message)
        } else {
            ErrorRecord::named(&self.name, &self.message)
        };
        if let Some(kind) = &self.kind {
            for (key, value) in kind.fields() {
                record = record.with_field(key, value);
            }
        }
        if let Some(stack) = &self.stack {
            record = record.with_stack(stack);
        }
        if let Some(cause) = &self.cause {
            record.cause = Some(Box::new(Cause::Record(cause.record())));
        }
        record
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.message.is_empty() {
            f.write_str(&self.name)
        } else {
            f.write_str(&self.message)
        }
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("Error");
        debug
            .field("name", &self.name)
            .field("message", &self.message);
        if self.fatal {
            debug.field("fatal", &true);
        }
        if let Some(delay) = self.retry_after {
            debug.field("retry_after", &delay);
        }
        if let Some(cause) = &self.cause {
            debug.field("cause", cause);
        }
        debug.finish()
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_deref()
            .map(|cause| cause as &(dyn std::error::Error + 'static))
    }
}

/// The marked errors delegate to the [`Error`] they hold.
macro_rules! marked_error {
    ($($marked:ident),*) => {$(
        impl From<$marked> for Error {
            fn from(error: $marked) -> Self {
                error.0
            }
        }

        impl fmt::Display for $marked {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, f)
            }
        }

        impl fmt::Debug for $marked {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Debug::fmt(&self.0, f)
            }
        }

        impl std::error::Error for $marked {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                std::error::Error::source(&self.0)
            }
        }
    )*};
}

marked_error!(FatalError, RetryableError);

impl From<crate::devalue::Error> for Error {
    fn from(error: crate::devalue::Error) -> Self {
        Error::named("SerializationError", error.to_string())
    }
}

impl From<Error> for String {
    fn from(error: Error) -> Self {
        error.to_string()
    }
}

impl From<Error> for std::io::Error {
    fn from(error: Error) -> Self {
        std::io::Error::other(error)
    }
}

/// Reports whether a name is one of the error types the Workflow SDK
/// serializes on its own, rather than as an `Error` with a name.
fn is_sdk_type(name: &str) -> bool {
    matches!(
        name,
        "FatalError"
            | "RetryableError"
            | "HookConflictError"
            | "RateLimitMaxWaitError"
            | "WorkflowRunFailedError"
            | "WorkflowRunCancelledError"
            | "WorkflowRunNotFoundError"
    )
}

fn describe(node: &Node) -> String {
    match node {
        Node::String(text) => text.clone(),
        other => format!("a workflow threw {}", other.kind()),
    }
}

pub(crate) fn timestamp(time: SystemTime) -> Timestamp {
    Timestamp(
        time.duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as i64),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Outer(Error);

    impl fmt::Display for Outer {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("outer")
        }
    }

    impl std::error::Error for Outer {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.0)
        }
    }

    #[test]
    fn a_plain_error_is_recorded_as_the_sdk_records_one() {
        assert_eq!(
            Error::new("boom").to_devalue(),
            r#"[["Error",1],{"name":2,"message":3,"stack":4},"Error","boom","Error: boom"]"#
        );
    }

    #[test]
    fn fatal_errors_are_fatal_errors() {
        let error = Error::from(FatalError::new(Error::new("bad card")));
        assert!(error.is_fatal());
        let text = error.to_devalue();
        assert!(text.starts_with(r#"[["FatalError",1]"#), "{text}");
        assert!(Error::from_devalue(&text).is_fatal());
    }

    #[test]
    fn marks_are_found_in_the_source_chain() {
        let wrapped = Outer(RetryableError::new(Error::new("busy"), Duration::from_secs(5)).into());
        let error = Error::from_dyn(&wrapped as &(dyn std::error::Error + 'static));
        assert_eq!(error.message(), "outer");
        assert_eq!(error.retry_after(), Some(Duration::from_secs(5)));
        assert_eq!(error.cause().unwrap().message(), "busy");
    }

    #[test]
    fn errors_the_core_records_read_as_their_types() {
        let lost = ErrorRecord::lock_lost("account:1", 7, Timestamp(1_700_000_000_000));
        let error = Error::from_devalue(&lost.to_devalue());
        assert!(LockLostError::is(&error));
        let lost = error.downcast_ref::<LockLostError>().unwrap();
        assert_eq!((lost.key.as_str(), lost.fencing_token), ("account:1", 7));
        assert_eq!(
            lost.lease_expires_at,
            SystemTime::UNIX_EPOCH + Duration::from_millis(1_700_000_000_000)
        );
        assert!(error.downcast_ref::<RateLimitMaxWaitError>().is_none());

        let waited = ErrorRecord::rate_limit_max_wait("api", None);
        let error = Error::from_devalue(&waited.to_devalue());
        match error.kind() {
            ErrorKind::RateLimitMaxWait(waited) => {
                assert_eq!(waited.key, "api");
                assert_eq!(waited.would_acquire_at, None);
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(Error::new("boom").kind(), &ErrorKind::Other);
    }

    #[test]
    fn typed_errors_record_their_fields() {
        let error = Error::of_kind(
            ErrorKind::HookConflict(HookConflictError {
                token: "orders:1".into(),
                conflicting_run_id: Some("wrun_1".into()),
            }),
            "taken",
        );
        assert_eq!(error.name(), "HookConflictError");
        let read = Error::from_devalue(&error.to_devalue());
        assert_eq!(read.kind(), error.kind());
        assert_eq!(read.message(), "taken");
        // A name alone makes an error of the type, with empty fields.
        let named = Error::named("TimeoutError", "late");
        assert!(TimeoutError::is(&named));
    }

    #[test]
    fn fatal_and_retryable_errors_take_a_message() {
        let fatal = Error::from(FatalError::msg("bad card"));
        assert!(fatal.is_fatal());
        assert_eq!(fatal.message(), "bad card");
        let retry = Error::from(RetryableError::msg("busy", Duration::from_secs(1)));
        assert_eq!(retry.retry_after(), Some(Duration::from_secs(1)));
    }

    #[test]
    fn recorded_errors_read_back() {
        let text = r#"[["Error",1],{"name":2,"message":3,"stack":4,"cause":5},"TypeError","x","TypeError: x",["FatalError",6],{"message":7,"stack":-1},"inner"]"#;
        let error = Error::from_devalue(text);
        assert_eq!((error.name(), error.message()), ("TypeError", "x"));
        assert_eq!(error.cause().unwrap().name(), "FatalError");
        assert_eq!(error.to_devalue(), text);
    }
}
