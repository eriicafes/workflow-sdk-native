//! A JSON-compatible value, so the protocol carries arbitrary plain-text
//! metadata without depending on a JSON or CBOR library.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// A JSON-compatible value.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum Value {
    /// `null`.
    Null,
    /// A boolean.
    Bool(bool),
    /// An integer.
    Integer(i64),
    /// A non-integer number.
    Float(f64),
    /// A string.
    String(String),
    /// An array.
    Array(Vec<Value>),
    /// An object.
    Object(BTreeMap<String, Value>),
}
