//! The errors the core writes, as devalue text.
//!
//! The core fails runs and steps with errors of its own, such as a step that
//! used up its attempts. It writes them as the Workflow SDK's serializer
//! does, so the SDK reads them back as the same error types:
//!
//! - a plain `Error` is `["Error", i]` and an object of `name`, `message`,
//!   `stack` and, when it has one, `cause`;
//! - an error type the SDK knows, such as `FatalError`, is `[type, i]` and
//!   an object of `message`, `stack`, its own fields and, when it has one,
//!   `cause`.
//!
//! The core runs no JavaScript, so its stacks have no frames: `stack` is
//! the header V8 writes, `name: message` or the name alone when the message
//! is empty, unless the error carries a stack of its own, such as the
//! stack of the step error a `FatalError` wraps. The SDK's own runtime
//! errors, such as `CorruptedEventLogError`, are plain errors whose
//! message ends with a link to their docs and that always write `cause`.
//!
//! A cause is another error the core writes, or a value an SDK encoded, such
//! as the error a step threw, spliced in as it was written.

use std::collections::HashMap;
use std::fmt::Write;

use crate::delivery::iso_8601;
use crate::devalue::Spliceable;
use crate::protocol::time::Timestamp;

/// The type of a plain error.
pub const PLAIN_ERROR: &str = "Error";
/// Where the docs of the SDK's runtime errors live, by slug.
pub const ERROR_DOCS: &str = "https://workflow-sdk.dev/err";

/// An error the core writes.
#[derive(Debug, Clone, PartialEq)]
pub struct ErrorRecord {
    /// The SDK's type of the error: `Error` for a plain error, or the name
    /// of an error type the SDK serializes on its own.
    pub r#type: String,
    /// The name of a plain error, `Error` when absent. Typed errors have
    /// none: their type is their name.
    pub name: Option<String>,
    /// The message.
    pub message: String,
    /// The fields of a typed error, in the order the SDK writes them.
    pub fields: Vec<(String, FieldValue)>,
    /// The error that caused this one.
    pub cause: Option<Box<Cause>>,
    /// The stack, the header `name: message` when absent.
    pub stack: Option<String>,
    /// Whether the error is one of the SDK's `WorkflowError`s, whose
    /// constructor follows its stack with `Caused by:` and its cause's
    /// stack when the cause is an error. It reads the stack before the
    /// subclass sets its name, so that header names `Error`.
    pub workflow_error: bool,
}

/// The cause of an error the core writes.
#[derive(Debug, Clone, PartialEq)]
pub enum Cause {
    /// Another error the core writes.
    Record(ErrorRecord),
    /// A value an SDK encoded.
    Encoded(Spliceable),
    /// No cause, written as undefined, as the SDK's runtime errors write it.
    Undefined,
}

/// The value of an error field.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldValue {
    /// A string.
    String(String),
    /// An integer, within JavaScript's safe integers.
    Int(i64),
    /// A boolean.
    Bool(bool),
    /// A time, written as the SDK's `Date` reducer writes one.
    Date(Timestamp),
}

impl ErrorRecord {
    /// Returns a plain `Error` with a name.
    pub fn named(name: impl Into<String>, message: impl Into<String>) -> Self {
        ErrorRecord {
            r#type: PLAIN_ERROR.to_owned(),
            name: Some(name.into()),
            message: message.into(),
            fields: Vec::new(),
            cause: None,
            stack: None,
            workflow_error: false,
        }
    }

    /// Returns one of the SDK's runtime errors: a plain error whose message
    /// ends with the link to its docs, as the SDK frames it.
    pub fn runtime(name: impl Into<String>, message: impl AsRef<str>, slug: &str) -> Self {
        ErrorRecord {
            cause: Some(Box::new(Cause::Undefined)),
            workflow_error: true,
            ..ErrorRecord::named(
                name,
                format!("{}\n╰▶ docs: {ERROR_DOCS}/{slug}", message.as_ref()),
            )
        }
    }

    /// Returns the SDK's `RuntimeDecryptionError`: a payload that failed
    /// to decrypt.
    pub fn decryption(message: &str) -> Self {
        sdk_error(
            "RuntimeDecryptionError",
            message,
            "runtime-decryption-failed",
        )
    }

    /// Returns an error of a type the SDK serializes on its own, such as
    /// `FatalError`.
    pub fn typed(r#type: impl Into<String>, message: impl Into<String>) -> Self {
        ErrorRecord {
            r#type: r#type.into(),
            name: None,
            message: message.into(),
            fields: Vec::new(),
            cause: None,
            stack: None,
            workflow_error: false,
        }
    }

    /// Sets the error's cause to another error the core writes.
    pub fn with_cause(mut self, cause: ErrorRecord) -> Self {
        self.cause = Some(Box::new(Cause::Record(cause)));
        self
    }

    /// Sets the error's cause to a value an SDK encoded.
    pub fn with_encoded_cause(mut self, cause: Spliceable) -> Self {
        self.cause = Some(Box::new(Cause::Encoded(cause)));
        self
    }

    /// Sets the error's stack.
    pub fn with_stack(mut self, stack: impl Into<String>) -> Self {
        self.stack = Some(stack.into());
        self
    }

    /// Returns the error's name: the name of a plain error, or the type of
    /// a typed one.
    pub fn error_name(&self) -> &str {
        if self.r#type == PLAIN_ERROR {
            self.name.as_deref().unwrap_or(PLAIN_ERROR)
        } else {
            &self.r#type
        }
    }

    /// Returns the error's stack: its own, or the header V8 starts a stack
    /// with.
    pub fn stack(&self) -> String {
        if let Some(stack) = &self.stack {
            return stack.clone();
        }
        if let (true, Some(Cause::Record(cause))) = (self.workflow_error, self.cause.as_deref()) {
            return format!(
                "{}\nCaused by: {}",
                header(PLAIN_ERROR, &self.message),
                cause.stack()
            );
        }
        header(self.error_name(), &self.message)
    }

    /// The SDK's `RateLimitMaxWaitError`: a rate limit call's slot comes
    /// after its longest wait.
    pub fn rate_limit_max_wait(key: &str, would_acquire_at: Option<Timestamp>) -> Self {
        let next = would_acquire_at
            .map(|at| format!(" (next slot at {})", iso_8601(at)))
            .unwrap_or_default();
        let message = format!("Rate limit \"{key}\" has no slot within the call's maxWait{next}");
        let error = sdk_error("RateLimitMaxWaitError", &message, "rate-limit-max-wait")
            .with_field("key", FieldValue::String(key.to_owned()));
        match would_acquire_at {
            Some(at) => error.with_field("wouldAcquireAt", FieldValue::Date(at)),
            None => error,
        }
    }

    /// The SDK's error for a lock call that ended without holding a slot,
    /// by the reason the World recorded: `LockWaitlistFullError`,
    /// `LockConcurrencyTooHighError`, or `LockFailedError` for any other
    /// reason.
    pub fn lock_failed(
        key: &str,
        concurrency: u64,
        reason: &str,
        max_concurrency: Option<u64>,
    ) -> Self {
        let field = || FieldValue::String(key.to_owned());
        match reason {
            "waitlist_full" => sdk_error(
                "LockWaitlistFullError",
                &format!(
                    "Lock {} has too many calls waiting for it already",
                    json_string(key)
                ),
                "lock-waitlist-full",
            )
            .with_field("key", field()),
            "concurrency_too_high" => {
                let message = match max_concurrency {
                    Some(max) => format!(
                        "Lock {} asked for concurrency {concurrency}, but this World accepts at most {max}",
                        json_string(key)
                    ),
                    None => format!(
                        "Lock {} asked for concurrency {concurrency}, which is more than this World accepts",
                        json_string(key)
                    ),
                };
                let error = sdk_error(
                    "LockConcurrencyTooHighError",
                    &message,
                    "lock-concurrency-too-high",
                )
                .with_field("key", field())
                .with_field("concurrency", FieldValue::Int(concurrency as i64));
                match max_concurrency {
                    Some(max) => error.with_field("maxConcurrency", FieldValue::Int(max as i64)),
                    None => error,
                }
            }
            _ => sdk_error(
                "LockFailedError",
                &format!(
                    "Lock {} failed before it was held ({reason})",
                    json_string(key)
                ),
                "lock-failed",
            )
            .with_field("key", field())
            .with_field("reason", FieldValue::String(reason.to_owned())),
        }
    }

    /// The SDK's `LockLostError`: a held slot's lease ran out.
    pub fn lock_lost(key: &str, fencing_token: u64, lease_expires_at: Timestamp) -> Self {
        sdk_error(
            "LockLostError",
            &format!(
                "Lock {}: its lease expired at {} while held. A step that was already running could finish, but nothing more can run under it",
                json_string(key),
                iso_8601(lease_expires_at)
            ),
            "lock-lost",
        )
        .with_field("key", FieldValue::String(key.to_owned()))
        .with_field("fencingToken", FieldValue::Int(fencing_token as i64))
        .with_field("leaseExpiresAt", FieldValue::Date(lease_expires_at))
    }

    /// Appends a field.
    pub fn with_field(mut self, key: impl Into<String>, value: FieldValue) -> Self {
        self.fields.push((key.into(), value));
        self
    }

    /// Returns the error as devalue text.
    pub fn to_devalue(&self) -> String {
        let mut writer = Writer::default();
        writer.error(self);
        let mut out = String::from("[");
        for (index, item) in writer.items.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            out.push_str(item);
        }
        out.push(']');
        out
    }
}

/// devalue's flattening: each value gets the next index, children follow
/// their parent depth first, and equal primitives share one index.
#[derive(Default)]
struct Writer {
    items: Vec<String>,
    primitives: HashMap<String, usize>,
}

/// devalue's index of `undefined`.
const UNDEFINED: i64 = -1;

impl Writer {
    fn reserve(&mut self) -> usize {
        self.items.push(String::new());
        self.items.len() - 1
    }

    fn error(&mut self, error: &ErrorRecord) -> usize {
        let index = self.reserve();
        let object = self.reserve();
        let mut entries: Vec<(String, i64)> = Vec::new();
        if error.r#type == PLAIN_ERROR {
            let name = error.name.as_deref().unwrap_or(PLAIN_ERROR);
            entries.push(("name".into(), self.primitive(&string_literal(name))));
        }
        entries.push((
            "message".into(),
            self.primitive(&string_literal(&error.message)),
        ));
        entries.push((
            "stack".into(),
            self.primitive(&string_literal(&error.stack())),
        ));
        // The SDK writes an error's own fields after its base: message,
        // stack and cause.
        if let Some(cause) = &error.cause {
            let index = match cause.as_ref() {
                Cause::Record(cause) => self.error(cause) as i64,
                Cause::Encoded(cause) => {
                    cause.append_sharing(&mut self.items, &mut self.primitives)
                }
                Cause::Undefined => UNDEFINED,
            };
            entries.push(("cause".into(), index));
        }
        if error.r#type != PLAIN_ERROR {
            for (key, value) in &error.fields {
                let index = match value {
                    FieldValue::String(value) => self.primitive(&string_literal(value)),
                    FieldValue::Int(value) => self.primitive(&value.to_string()),
                    FieldValue::Bool(value) => self.primitive(&value.to_string()),
                    // The SDK's `Date` reducer writes the ISO time as its
                    // own value.
                    FieldValue::Date(time) => {
                        let index = self.reserve();
                        let iso =
                            self.primitive(&string_literal(&crate::delivery::iso_8601(*time)));
                        self.items[index] = format!("[\"Date\",{iso}]");
                        index as i64
                    }
                };
                entries.push((key.clone(), index));
            }
        }
        let mut body = String::from("{");
        for (position, (key, value)) in entries.iter().enumerate() {
            if position > 0 {
                body.push(',');
            }
            let _ = write!(body, "{}:{value}", string_literal(key));
        }
        body.push('}');
        self.items[object] = body;
        self.items[index] = format!("[{},{object}]", string_literal(&error.r#type));
        index
    }

    fn primitive(&mut self, literal: &str) -> i64 {
        if let Some(&index) = self.primitives.get(literal) {
            return index as i64;
        }
        let index = self.reserve();
        self.items[index] = literal.to_owned();
        self.primitives.insert(literal.to_owned(), index);
        index as i64
    }
}

/// The header V8 starts a stack with.
fn header(name: &str, message: &str) -> String {
    if message.is_empty() {
        name.to_owned()
    } else {
        format!("{name}: {message}")
    }
}

/// Writes a string as devalue does: `JSON.stringify`, with `<`, U+2028 and
/// U+2029 escaped.
fn string_literal(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '<' => out.push_str("\\u003C"),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// One of the SDK's typed errors, whose message ends with the link to its
/// docs.
fn sdk_error(r#type: &str, message: &str, slug: &str) -> ErrorRecord {
    let mut error = ErrorRecord::typed(r#type, format!("{message}\n╰▶ docs: {ERROR_DOCS}/{slug}"));
    error.cause = Some(Box::new(Cause::Undefined));
    error
}

/// `value` as `JSON.stringify` writes a string.
pub(crate) fn json_string(value: &str) -> String {
    serde_json::to_string(value).expect("a string serializes")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_strings_share_an_index() {
        let error = ErrorRecord::named("Error", "Error");
        assert_eq!(
            error.to_devalue(),
            r#"[["Error",1],{"name":2,"message":2,"stack":3},"Error","Error: Error"]"#
        );
    }

    #[test]
    fn an_empty_message_leaves_the_name() {
        let error = ErrorRecord::typed("FatalError", "");
        assert_eq!(error.stack(), "FatalError");
        assert_eq!(error.with_stack("s").stack(), "s");
    }

    #[test]
    fn an_encoded_cause_is_spliced_in() {
        let thrown =
            Spliceable::parse(br#"[["Error",1],{"name":2,"message":3,"stack":-1},"Error","boom"]"#)
                .unwrap();
        let error = ErrorRecord::typed("FatalError", "failed: boom").with_encoded_cause(thrown);
        assert_eq!(
            error.to_devalue(),
            r#"[["FatalError",1],{"message":2,"stack":3,"cause":4},"failed: boom","FatalError: failed: boom",["Error",5],{"name":6,"message":7,"stack":-1},"Error","boom"]"#
        );
    }

    #[test]
    fn fields_follow_the_cause() {
        let error = ErrorRecord::typed("HookConflictError", "m")
            .with_field("token", FieldValue::String("t".into()))
            .with_cause(ErrorRecord::typed("FatalError", "c"));
        assert_eq!(
            error.to_devalue(),
            r#"[["HookConflictError",1],{"message":2,"stack":3,"cause":4,"token":8},"m","HookConflictError: m",["FatalError",5],{"message":6,"stack":7},"c","FatalError: c","t"]"#
        );
    }
}
