//! [`JsError`], a JavaScript `Error` as the Workflow SDK reduces it.

use std::fmt;

use serde::de::{self, Deserialize, Deserializer};
use serde::ser::{Serialize, SerializeMap, Serializer};

use super::{Undefined, Value};

/// The error types the Workflow SDK reduces under their own name, with no
/// `name` property: JavaScript's built-in `Error` subclasses and the SDK's
/// own errors. Any other error is reduced as an `Error` with its name.
pub const ERROR_TYPES: &[&str] = &[
    "AggregateError",
    "EvalError",
    "RangeError",
    "ReferenceError",
    "SyntaxError",
    "TypeError",
    "URIError",
    "FatalError",
    "RetryableError",
    "HookConflictError",
    "HookForceClaimedError",
    "RateLimitMaxWaitError",
    "LockWaitlistFullError",
    "LockLostError",
    "LockConcurrencyTooHighError",
    "LockFailedError",
    "WorkflowStartError",
    "RuntimeDecryptionError",
    "StreamError",
];

/// A JavaScript `Error`, of any of the types the Workflow SDK serializes:
/// `Error`, its built-in subclasses such as `TypeError`, `DOMException`,
/// and the SDK's own errors such as `FatalError` and `RetryableError`.
///
/// Its `kind` is the type it is reduced as: the name of one of
/// [`ERROR_TYPES`], `"DOMException"`, or `"Error"` for any other error,
/// which keeps its `name`. Properties beyond the name, message, stack and
/// cause, such as an `AggregateError`'s `errors` or a `RetryableError`'s
/// `retryAfter`, are kept in order in `properties`.
#[derive(Clone, Debug, PartialEq)]
pub struct JsError {
    /// The type the error is reduced as.
    pub kind: String,
    /// The error's `name`.
    pub name: String,
    /// The error's `message`.
    pub message: String,
    /// The error's `stack`, when it has one.
    pub stack: Option<String>,
    /// The error's `cause`, when it has the property, even an undefined one.
    pub cause: Option<Box<Value>>,
    /// The error's other properties, in order.
    pub properties: Vec<(String, Value)>,
}

impl JsError {
    /// Returns an error of a name and message. A name in [`ERROR_TYPES`]
    /// is reduced as that type, and any other as an `Error`.
    pub fn new(name: impl Into<String>, message: impl Into<String>) -> JsError {
        let name = name.into();
        let kind = if ERROR_TYPES.contains(&name.as_str()) {
            name.clone()
        } else {
            "Error".to_owned()
        };
        JsError {
            kind,
            name,
            message: message.into(),
            stack: None,
            cause: None,
            properties: Vec::new(),
        }
    }

    /// Returns a `DOMException` of a name, such as `AbortError`, and a
    /// message.
    pub fn dom_exception(name: impl Into<String>, message: impl Into<String>) -> JsError {
        JsError {
            kind: "DOMException".to_owned(),
            ..JsError::new(name, message)
        }
    }

    /// Sets the stack.
    pub fn with_stack(mut self, stack: impl Into<String>) -> JsError {
        self.stack = Some(stack.into());
        self
    }

    /// Sets the cause.
    pub fn with_cause(mut self, cause: impl Into<Value>) -> JsError {
        self.cause = Some(Box::new(cause.into()));
        self
    }

    /// Sets a property, replacing one of the same key.
    pub fn with_property(mut self, key: impl Into<String>, value: impl Into<Value>) -> JsError {
        let key = key.into();
        let value = value.into();
        match self.properties.iter_mut().find(|(name, _)| *name == key) {
            Some(entry) => entry.1 = value,
            None => self.properties.push((key, value)),
        }
        self
    }

    /// Returns a property's value.
    pub fn property(&self, key: &str) -> Option<&Value> {
        self.properties
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value)
    }

    /// Returns the error as a [`Value`].
    pub fn to_value(&self) -> Value {
        let mut entries = Vec::new();
        let stack = self.stack.clone().map_or(Value::Undefined, Value::String);
        match self.kind.as_str() {
            "Error" => {
                entries.push(("name".to_owned(), Value::String(self.name.clone())));
                entries.push(("message".to_owned(), Value::String(self.message.clone())));
                entries.push(("stack".to_owned(), stack));
            }
            "DOMException" => {
                entries.push(("message".to_owned(), Value::String(self.message.clone())));
                entries.push(("name".to_owned(), Value::String(self.name.clone())));
                entries.push(("stack".to_owned(), stack));
            }
            _ => {
                entries.push(("message".to_owned(), Value::String(self.message.clone())));
                entries.push(("stack".to_owned(), stack));
            }
        }
        if let Some(cause) = &self.cause {
            entries.push(("cause".to_owned(), (**cause).clone()));
        }
        entries.extend(self.properties.iter().cloned());
        Value::typed(self.kind.clone(), Value::Object(entries))
    }

    /// Reads an error from a [`Value`]: a reduced error of any type, or a
    /// plain object of its properties, as an `Error`.
    pub fn from_value(value: Value) -> Result<JsError, super::Error> {
        let (kind, entries) = match value {
            Value::Typed(kind, inner) => match *inner {
                Value::Object(entries) => (kind, entries),
                other => {
                    return Err(super::Error::message(format!(
                        "expected an error, found a {kind} of {}",
                        kind_of(&other)
                    )));
                }
            },
            Value::Object(entries) => ("Error".to_owned(), entries),
            other => {
                return Err(super::Error::message(format!(
                    "expected an error, found {}",
                    kind_of(&other)
                )));
            }
        };
        let mut error = JsError {
            name: kind.clone(),
            kind,
            message: String::new(),
            stack: None,
            cause: None,
            properties: Vec::new(),
        };
        for (key, value) in entries {
            match (key.as_str(), value) {
                ("name", Value::String(name)) => error.name = name,
                ("message", Value::String(message)) => error.message = message,
                ("stack", Value::String(stack)) => error.stack = Some(stack),
                ("stack", Value::Undefined | Value::Null) => {}
                ("cause", cause) => error.cause = Some(Box::new(cause)),
                (_, value) => error.properties.push((key, value)),
            }
        }
        Ok(error)
    }
}

fn kind_of(value: &Value) -> String {
    value.clone().into_node().kind()
}

impl fmt::Display for JsError {
    /// Writes the error as JavaScript's `Error.prototype.toString` does.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.name.is_empty(), self.message.is_empty()) {
            (_, true) => f.write_str(&self.name),
            (true, false) => f.write_str(&self.message),
            (false, false) => write!(f, "{}: {}", self.name, self.message),
        }
    }
}

impl std::error::Error for JsError {}

impl Serialize for JsError {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct(super::TYPED_TOKEN, &(&self.kind, Fields(self)))
    }
}

/// An error's properties, in the order the Workflow SDK writes them.
struct Fields<'a>(&'a JsError);

impl Serialize for Fields<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let error = self.0;
        let mut map = serializer.serialize_map(None)?;
        let stack = |map: &mut S::SerializeMap| match &error.stack {
            Some(stack) => map.serialize_entry("stack", stack),
            None => map.serialize_entry("stack", &Undefined),
        };
        match error.kind.as_str() {
            "Error" => {
                map.serialize_entry("name", &error.name)?;
                map.serialize_entry("message", &error.message)?;
                stack(&mut map)?;
            }
            "DOMException" => {
                map.serialize_entry("message", &error.message)?;
                map.serialize_entry("name", &error.name)?;
                stack(&mut map)?;
            }
            _ => {
                map.serialize_entry("message", &error.message)?;
                stack(&mut map)?;
            }
        }
        if let Some(cause) = &error.cause {
            map.serialize_entry("cause", cause)?;
        }
        for (key, value) in &error.properties {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for JsError {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        JsError::from_value(Value::deserialize(deserializer)?).map_err(de::Error::custom)
    }
}

impl From<JsError> for Value {
    fn from(error: JsError) -> Self {
        error.to_value()
    }
}
