//! Byte payloads.
//!
//! A value crosses two encodings on its way to the event log:
//!
//! 1. The language SDK serializes it to devalue text, the Workflow SDK's
//!    value format, giving an [`EncodedValue`]. Only the SDK knows its
//!    language's values, so this step stays in each SDK.
//! 2. The core wraps the devalue text in the payload envelope, which adds a
//!    format prefix and may compress it and encrypt it with the run's keys,
//!    giving a [`Payload`], which is what events store.
//!
//! The SDK never sees envelopes and the World never sees bare devalue text.

use std::fmt;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

macro_rules! bytes_type {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        ///
        /// The bytes are shared: cloning one is cheap, whatever its size.
        #[derive(Clone, Default, PartialEq, Eq, Hash)]
        pub struct $name(pub std::sync::Arc<[u8]>);

        impl $name {
            /// Returns the bytes.
            pub fn as_bytes(&self) -> &[u8] {
                &self.0
            }

            /// Reports whether there are no bytes.
            pub fn is_empty(&self) -> bool {
                self.0.is_empty()
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, concat!(stringify!($name), "({} bytes)"), self.0.len())
            }
        }

        impl From<Vec<u8>> for $name {
            fn from(value: Vec<u8>) -> Self {
                Self(value.into())
            }
        }

        impl From<&[u8]> for $name {
            fn from(value: &[u8]) -> Self {
                Self(value.into())
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serialize_bytes(&self.0, serializer)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                deserialize_bytes(deserializer).map(Self::from)
            }
        }

        #[cfg(feature = "schema")]
        impl schemars::JsonSchema for $name {
            fn schema_name() -> std::borrow::Cow<'static, str> {
                stringify!($name).into()
            }

            fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
                schemars::json_schema!({
                    "description": "Bytes: a byte string in CBOR, standard base64 in JSON.",
                    "type": "string",
                    "contentEncoding": "base64",
                })
            }
        }
    };
}

bytes_type!(
    /// A value as stored in an event: devalue text in the payload envelope,
    /// possibly compressed and encrypted. Only the core opens and makes
    /// payloads.
    Payload
);
bytes_type!(
    /// A value as devalue text, the form the language SDK produces and
    /// consumes. The core wraps it in the envelope to make a [`Payload`].
    EncodedValue
);

/// The prefix of a payload reference ([`Payload::reference`]). No payload
/// envelope starts with it.
pub const PAYLOAD_REFERENCE_PREFIX: &[u8; 4] = b"wref";

impl Payload {
    /// A reference to the `index`th payload a World holds: the prefix
    /// [`PAYLOAD_REFERENCE_PREFIX`] and the index as four big-endian bytes.
    ///
    /// The World rules never read a payload's bytes, only move them, so a
    /// World sends them references in place of its payloads and resolves
    /// the references in their decision (`spec/world-rules.md`).
    pub fn reference(index: u32) -> Payload {
        let mut bytes = Vec::with_capacity(8);
        bytes.extend_from_slice(PAYLOAD_REFERENCE_PREFIX);
        bytes.extend_from_slice(&index.to_be_bytes());
        Payload::from(bytes)
    }

    /// The index a reference names, or `None` for a payload that is not a
    /// reference.
    pub fn reference_index(&self) -> Option<u32> {
        let index = self.0.strip_prefix(PAYLOAD_REFERENCE_PREFIX.as_slice())?;
        Some(u32::from_be_bytes(index.try_into().ok()?))
    }
}

/// Serializes bytes as a byte string in binary formats such as CBOR, and as
/// standard base64 in human-readable formats such as JSON.
fn serialize_bytes<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    if serializer.is_human_readable() {
        serializer.serialize_str(&STANDARD.encode(bytes))
    } else {
        serializer.serialize_bytes(bytes)
    }
}

fn deserialize_bytes<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    struct BytesVisitor;

    impl<'de> Visitor<'de> for BytesVisitor {
        type Value = Vec<u8>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a byte string or a base64 string")
        }

        fn visit_bytes<E: de::Error>(self, v: &[u8]) -> Result<Self::Value, E> {
            Ok(v.to_vec())
        }

        fn visit_byte_buf<E: de::Error>(self, v: Vec<u8>) -> Result<Self::Value, E> {
            Ok(v)
        }

        fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
            STANDARD.decode(v).map_err(E::custom)
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut bytes = Vec::with_capacity(seq.size_hint().unwrap_or(0));
            while let Some(byte) = seq.next_element()? {
                bytes.push(byte);
            }
            Ok(bytes)
        }
    }

    deserializer.deserialize_any(BytesVisitor)
}
