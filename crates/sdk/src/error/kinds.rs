//! The Workflow SDK's error types, with their fields, as an [`Error`]
//! carries them.

use std::time::{Duration, SystemTime};

use workflow_sdk_rs_core::error::FieldValue;
use workflow_sdk_rs_core::protocol::time::Timestamp;

use super::{Error, timestamp};
use crate::devalue::Node;

/// One of the Workflow SDK's error types, which an [`Error`] of that type
/// holds: [`Error::downcast_ref`] returns it, and its `is` tests an error
/// for it.
pub trait SdkError: Sized + 'static {
    /// The type's name, as the Workflow SDK names it.
    const NAME: &'static str;

    /// The error of this type `kind` holds, when it holds one.
    fn from_kind(kind: &ErrorKind) -> Option<&Self>;
}

/// A field of an error type, read from a recorded error and written into
/// one. A field a recorded error lacks reads as empty.
trait Field: Sized {
    fn read(node: Option<&Node>) -> Self;
    fn write(&self) -> Option<FieldValue>;
}

impl Field for String {
    fn read(node: Option<&Node>) -> Self {
        match node {
            Some(Node::String(text)) => text.clone(),
            _ => String::new(),
        }
    }

    fn write(&self) -> Option<FieldValue> {
        Some(FieldValue::String(self.clone()))
    }
}

impl Field for u64 {
    fn read(node: Option<&Node>) -> Self {
        node.and_then(Node::float)
            .filter(|number| *number >= 0.0)
            .map_or(0, |number| number as u64)
    }

    fn write(&self) -> Option<FieldValue> {
        Some(FieldValue::Int(*self as i64))
    }
}

impl Field for SystemTime {
    fn read(node: Option<&Node>) -> Self {
        let millis = match node {
            Some(Node::Typed(kind, value)) if kind == "Date" => match value.as_ref() {
                Node::String(text) => Timestamp::parse_rfc3339(text).map(|time| time.0),
                other => other.float().map(|millis| millis as i64),
            },
            _ => None,
        };
        let millis = millis.unwrap_or(0).max(0) as u64;
        SystemTime::UNIX_EPOCH + Duration::from_millis(millis)
    }

    fn write(&self) -> Option<FieldValue> {
        Some(FieldValue::Date(timestamp(*self)))
    }
}

impl<T: Field> Field for Option<T> {
    fn read(node: Option<&Node>) -> Self {
        match node {
            None | Some(Node::Undefined | Node::Null) => None,
            node => Some(T::read(node)),
        }
    }

    fn write(&self) -> Option<FieldValue> {
        self.as_ref().and_then(Field::write)
    }
}

/// The value of the field `key` of a recorded error.
fn field<'a>(fields: &'a [(String, Node)], key: &str) -> Option<&'a Node> {
    fields
        .iter()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value)
}

macro_rules! sdk_errors {
    ($(
        $(#[$doc:meta])*
        $variant:ident($ty:ident) {
            $($(#[$field_doc:meta])* $field:ident: $field_ty:ty = $key:literal),* $(,)?
        }
    )*) => {
        /// What an [`Error`] is: one of the Workflow SDK's error types, with
        /// its fields, or [`Other`](ErrorKind::Other) for any other error,
        /// which is known by its name. The Workflow SDK adds error types, so
        /// a `match` on it needs a wildcard arm.
        #[derive(Clone, Debug, PartialEq)]
        #[non_exhaustive]
        pub enum ErrorKind {
            $(
                #[doc = concat!("A [`", stringify!($ty), "`].")]
                $variant($ty),
            )*
            /// Any other error.
            Other,
        }

        impl ErrorKind {
            /// The kind of an error of the name `name` with the recorded
            /// fields `fields`, when it is one of the SDK's types.
            pub(crate) fn read(name: &str, fields: &[(String, Node)]) -> Option<ErrorKind> {
                let _ = fields;
                match name {
                    $(
                        stringify!($ty) => Some(ErrorKind::$variant($ty {
                            $($field: Field::read(field(fields, $key)),)*
                        })),
                    )*
                    _ => None,
                }
            }

            /// The name of the kind's type.
            pub(crate) fn name(&self) -> &'static str {
                match self {
                    $(ErrorKind::$variant(_) => stringify!($ty),)*
                    ErrorKind::Other => "Error",
                }
            }

            /// The fields to record, as the Workflow SDK names them.
            pub(crate) fn fields(&self) -> Vec<(&'static str, FieldValue)> {
                match self {
                    $(
                        ErrorKind::$variant(error) => {
                            let _ = error;
                            let fields: [(&'static str, Option<FieldValue>); 0 $(+ { let _ = $key; 1 })*] =
                                [$(($key, Field::write(&error.$field))),*];
                            fields
                                .into_iter()
                                .filter_map(|(key, value)| Some((key, value?)))
                                .collect()
                        }
                    )*
                    ErrorKind::Other => Vec::new(),
                }
            }
        }

        $(
            $(#[$doc])*
            #[derive(Clone, Debug, PartialEq, Eq)]
            #[non_exhaustive]
            pub struct $ty {
                $($(#[$field_doc])* pub $field: $field_ty,)*
            }

            impl $ty {
                #[doc = concat!(
                    "Reports whether `error` is a `", stringify!($ty),
                    "`, as the Workflow SDK's `", stringify!($ty), ".is(error)` does."
                )]
                pub fn is(error: &Error) -> bool {
                    error.downcast_ref::<Self>().is_some()
                }
            }

            impl SdkError for $ty {
                const NAME: &'static str = stringify!($ty);

                fn from_kind(kind: &ErrorKind) -> Option<&Self> {
                    match kind {
                        ErrorKind::$variant(error) => Some(error),
                        _ => None,
                    }
                }
            }
        )*
    };
}

sdk_errors! {
    /// A hook token another run holds: a hook's `next`, or a start that
    /// claims a hook, fails with it.
    HookConflict(HookConflictError) {
        /// The token.
        token: String = "token",
        /// The run that holds the token, when it is known.
        conflicting_run_id: Option<String> = "conflictingRunId",
        /// `start` when a start that claims a hook was refused, and no run
        /// was created.
        kind: Option<String> = "kind",
    }
    /// A hook token another hook took over with a forced claim: resuming
    /// the old hook fails with it.
    HookForceClaimed(HookForceClaimedError) {
        /// The token.
        token: String = "token",
        /// The run that took the token.
        claimed_by_run_id: String = "claimedByRunId",
        /// The hook that took the token, when it is known.
        claimed_by_hook_id: Option<String> = "claimedByHookId",
    }
    /// No active hook holds the token: resuming it fails with it.
    HookNotFound(HookNotFoundError) {
        /// The token.
        token: String = "token",
    }
    /// A rate limit call whose slot comes after its longest wait.
    RateLimitMaxWait(RateLimitMaxWaitError) {
        /// The rate limit's key.
        key: String = "key",
        /// When the call's slot would come, when it is known.
        would_acquire_at: Option<SystemTime> = "wouldAcquireAt",
    }
    /// A held lock slot whose lease ran out: what runs under it next fails
    /// with it.
    LockLost(LockLostError) {
        /// The lock's key.
        key: String = "key",
        /// The slot's fencing token.
        fencing_token: u64 = "fencingToken",
        /// When the slot's lease ran out.
        lease_expires_at: SystemTime = "leaseExpiresAt",
    }
    /// A lock call refused because too many calls wait for the lock.
    LockWaitlistFull(LockWaitlistFullError) {
        /// The lock's key.
        key: String = "key",
    }
    /// A lock call that asked for more concurrency than the World accepts.
    LockConcurrencyTooHigh(LockConcurrencyTooHighError) {
        /// The lock's key.
        key: String = "key",
        /// The concurrency the call asked for.
        concurrency: u64 = "concurrency",
        /// The most the World accepts, when it says.
        max_concurrency: Option<u64> = "maxConcurrency",
    }
    /// A lock call that ended without holding a slot, for another reason.
    LockFailed(LockFailedError) {
        /// The lock's key.
        key: String = "key",
        /// Why, as the World recorded it.
        reason: String = "reason",
    }
    /// A run that failed, as the Workflow SDK reports one to code that
    /// waits for it; the run's error is its cause.
    WorkflowRunFailed(WorkflowRunFailedError) {
        /// The run.
        run_id: String = "runId",
        /// The run's error code, such as `USER_ERROR`, when it has one.
        error_code: Option<String> = "errorCode",
    }
    /// A run that was cancelled, as waiting for its result reports it.
    WorkflowRunCancelled(WorkflowRunCancelledError) {
        /// The run.
        run_id: String = "runId",
    }
    /// A run that does not exist.
    WorkflowRunNotFound(WorkflowRunNotFoundError) {
        /// The run.
        run_id: String = "runId",
    }
    /// A run whose data is gone, deleted or past its retention.
    RunExpired(RunExpiredError) {
        /// The run, when it is known.
        run_id: Option<String> = "runId",
        /// The run's status, when it is known.
        run_status: Option<String> = "runStatus",
        /// When the run's data expired, when it is known.
        expired_at: Option<SystemTime> = "expiredAt",
    }
    /// A run of a workflow the deployment does not have.
    WorkflowNotRegistered(WorkflowNotRegisteredError) {
        /// The workflow.
        workflow_name: String = "workflowName",
    }
    /// A step the deployment does not have.
    StepNotRegistered(StepNotRegisteredError) {
        /// The step.
        step_name: String = "stepName",
    }
    /// Run attributes the World refused.
    AttributeValidation(AttributeValidationError) {}
    /// A call workflow code can't make, such as resuming a hook.
    UnavailableInWorkflowContext(UnavailableInWorkflowContextError) {}
    /// A call only workflow code can make, such as creating a hook.
    NotInWorkflowContext(NotInWorkflowContextError) {}
    /// A call only step code can make, such as writing a stream.
    NotInStepContext(NotInStepContextError) {}
    /// A call only workflow or step code can make.
    NotInWorkflowOrStepContext(NotInWorkflowOrStepContextError) {}
    /// An operation that timed out, such as a
    /// [`future::timeout`](crate::future::timeout) or what an
    /// [`AbortSignal::timeout`](crate::AbortSignal::timeout) stopped, as
    /// JavaScript's `TimeoutError` `DOMException`.
    Timeout(TimeoutError) {}
    /// An operation an [`AbortSignal`](crate::AbortSignal) stopped, as
    /// JavaScript's `AbortError` `DOMException`.
    Abort(AbortError) {}
}
