//! How `Result`s cross the wire: as `{"ok": value}` or `{"err": error}`.
//! Fields of type `Result` use `#[serde(with = "crate::result")]`, and lists
//! of them `#[serde(with = "crate::result::list")]`.

use crate::cbor::Decode;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Serialize, Deserialize, Decode)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
#[cfg_attr(feature = "schema", schemars(rename = "Result_{T}_or_{E}"))]
pub(crate) enum Wire<T, E> {
    Ok(T),
    Err(E),
}

impl<T, E> From<Wire<T, E>> for Result<T, E> {
    fn from(wire: Wire<T, E>) -> Self {
        match wire {
            Wire::Ok(value) => Ok(value),
            Wire::Err(error) => Err(error),
        }
    }
}

fn wire<T, E>(result: &Result<T, E>) -> Wire<&T, &E> {
    match result {
        Ok(value) => Wire::Ok(value),
        Err(error) => Wire::Err(error),
    }
}

/// Serializes a `Result` as `{"ok": ...}` or `{"err": ...}`.
pub fn serialize<T: Serialize, E: Serialize, S: Serializer>(
    result: &Result<T, E>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    wire(result).serialize(serializer)
}

/// Deserializes a `Result` from `{"ok": ...}` or `{"err": ...}`.
pub fn deserialize<'de, T, E, D>(deserializer: D) -> Result<Result<T, E>, D::Error>
where
    T: Deserialize<'de>,
    E: Deserialize<'de>,
    D: Deserializer<'de>,
{
    Wire::deserialize(deserializer).map(Into::into)
}

/// Lists of `Result`s.
pub mod list {
    use serde::ser::SerializeSeq;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use super::{Wire, wire};

    /// Serializes each `Result` of a list as `{"ok": ...}` or `{"err": ...}`.
    pub fn serialize<T: Serialize, E: Serialize, S: Serializer>(
        results: &[Result<T, E>],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(results.len()))?;
        for result in results {
            seq.serialize_element(&wire(result))?;
        }
        seq.end()
    }

    /// Deserializes a list of `{"ok": ...}` and `{"err": ...}`.
    pub fn deserialize<'de, T, E, D>(deserializer: D) -> Result<Vec<Result<T, E>>, D::Error>
    where
        T: Deserialize<'de>,
        E: Deserialize<'de>,
        D: Deserializer<'de>,
    {
        Vec::<Wire<T, E>>::deserialize(deserializer)
            .map(|list| list.into_iter().map(Into::into).collect())
    }
}
