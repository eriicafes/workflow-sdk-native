//! devalue, the text format the Workflow SDK stores values in.
//!
//! Workflow arguments and results, step arguments and results, and hook
//! payloads are serialized with serde to devalue, the format the Workflow
//! SDK's runtime and its web UI read. Rust values map onto JavaScript's:
//!
//! | Rust | JavaScript |
//! | --- | --- |
//! | `bool`, strings, `char` | boolean, string |
//! | integers a number holds exactly, floats | number, including `NaN`, infinities and `-0` |
//! | `i128`, `u128`, larger integers, [`BigInt`] | BigInt |
//! | `serde_bytes` bytes, [`Uint8Array`] | Uint8Array |
//! | `()`, [`Undefined`] | undefined |
//! | `None`, unit structs | null |
//! | sequences, tuples | arrays |
//! | structs, maps with string keys | objects |
//! | maps with other keys, [`Map`] | Map |
//! | enums | as serde_json writes them: a string, or an object of one key |
//! | [`Date`], [`Set`], [`Url`], [`UrlSearchParams`], [`Headers`], [`RegExp`] | the type of the same name |
//! | [`ArrayBuffer`], [`DataView`], [`Int8Array`] and the other typed arrays | the type of the same name |
//! | [`JsError`] | `Error`, its subclasses, `DOMException` and the SDK's errors |
//! | [`Request`], [`Response`] | `Request`, `Response` |
//! | [`Instance`], [`AnyInstance`], [`Class`] | an instance, or a class, with custom serialization |
//! | [`Value`] | any value, reduced types included |
//!
//! The JavaScript types are written as the Workflow SDK's serializer
//! writes them, so a JavaScript workflow or step revives them as the
//! types themselves. With other serde formats they are written as the
//! value they reduce to: a [`Date`] as its ISO text, for example.
//!
//! Reading is more lenient: null and undefined both read as `None` and
//! `()`, a Set reads as a sequence, a Date or URL as its text, a BigInt as
//! an integer, an Error as the object of its properties, and a tuple reads
//! the items an array lacks as undefined, as JavaScript reads arguments a
//! caller left out.

mod class;
mod de;
mod frozen;
mod http;
mod js_error;
pub(crate) mod node;
mod ser;
mod types;
mod value;

use std::fmt;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

pub use class::{AnyInstance, Class, Instance, SerializationClass, instance};
pub use frozen::Frozen;
pub use http::{Request, Response};
pub use js_error::{ERROR_TYPES, JsError};
pub(crate) use node::Node;
pub(crate) use types::is_bytes_tag;
pub use types::{
    ArrayBuffer, BigInt, BigInt64Array, BigUint64Array, DataView, Date, Float32Array, Float64Array,
    Headers, Int8Array, Int16Array, Int32Array, Map, RegExp, Set, Uint8Array, Uint8ClampedArray,
    Uint16Array, Uint32Array, Url, UrlSearchParams,
};
pub use value::{Value, from_value, to_value};

/// Serializes a value to devalue text. [`Frozen`] values are written as
/// the values themselves.
pub fn to_string<T: ?Sized + Serialize>(value: &T) -> Result<String, Error> {
    Ok(node::write_plain(&to_node(value)?))
}

/// Serializes a step's result to devalue text, its [`Frozen`] values
/// marked for the native core.
pub(crate) fn to_step_string<T: ?Sized + Serialize>(value: &T) -> Result<String, Error> {
    Ok(node::write(&to_node(value)?))
}

/// Deserializes a value from devalue text.
pub fn from_str<T: DeserializeOwned>(text: &str) -> Result<T, Error> {
    from_node(node::parse(text)?)
}

/// JavaScript's `undefined`, for a field or argument that must be undefined
/// rather than null.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Undefined;

impl Serialize for Undefined {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct(UNDEFINED_TOKEN, &())
    }
}

impl<'de> serde::Deserialize<'de> for Undefined {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        <()>::deserialize(deserializer).map(|()| Undefined)
    }
}

/// The name [`Undefined`] serializes under, which the serializer writes as
/// undefined.
pub(crate) const UNDEFINED_TOKEN: &str = "$workflow::Undefined";

/// The name prefix of a newtype struct the serializer writes as a reduced
/// value, `[tag, value]`, with the tag that follows the prefix.
pub(crate) const TYPED_PREFIX: &str = "$workflow::devalue::";

/// The name of a newtype struct of a `(tag, value)` pair the serializer
/// writes as a reduced value of that tag.
pub(crate) const TYPED_TOKEN: &str = "$workflow::Typed";

/// The serde name a [`Frozen`] value is written and read under.
pub(crate) const FROZEN_TOKEN: &str = "$workflow::devalue::Frozen";

/// The name a [`Value`] deserializes under, which the deserializer answers
/// with the node whole.
pub(crate) const VALUE_TOKEN: &str = "$workflow::Value";
/// The name a value serializes devalue text under for the serializer to
/// write as the value it holds, and deserializes under to read the node it
/// is given back as devalue text: how the SDK's own types write and read
/// typed nodes such as an `AbortSignal`.
pub(crate) const RAW_TOKEN: &str = "$workflow::Raw";

/// Devalue text that serializes as the value it holds, and deserializes
/// from any value as its devalue text, under [`RAW_TOKEN`].
pub(crate) struct Raw(pub(crate) String);

impl Serialize for Raw {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct(RAW_TOKEN, &self.0)
    }
}

impl<'de> serde::Deserialize<'de> for Raw {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;

        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Raw;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a devalue value")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Raw, E> {
                Ok(Raw(value.to_owned()))
            }

            fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Raw, E> {
                Ok(Raw(value))
            }

            fn visit_newtype_struct<D: serde::Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> Result<Raw, D::Error> {
                String::deserialize(deserializer).map(Raw)
            }
        }

        deserializer.deserialize_newtype_struct(RAW_TOKEN, Visitor)
    }
}

/// A value that could not be serialized or deserialized.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error {
    message: String,
}

impl Error {
    pub(crate) fn message(message: impl Into<String>) -> Self {
        Error {
            message: message.into(),
        }
    }

    pub(crate) fn invalid(message: impl fmt::Display) -> Self {
        Error::message(format!("invalid devalue text: {message}"))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Error {}

impl serde::ser::Error for Error {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Error::message(message.to_string())
    }
}

impl serde::de::Error for Error {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Error::message(message.to_string())
    }
}

/// Builds an argument list: a devalue array of each argument.
#[doc(hidden)]
#[derive(Default)]
pub struct Arguments {
    items: Vec<Node>,
}

impl Arguments {
    /// Starts an empty argument list.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends an argument.
    pub fn arg<T: ?Sized + Serialize>(mut self, value: &T) -> Result<Self, Error> {
        self.items.push(to_node(value)?);
        Ok(self)
    }

    /// Returns the list as devalue text, its [`Frozen`] values written as
    /// the values themselves.
    pub fn finish(self) -> String {
        node::write_plain(&Node::Array(self.items))
    }

    /// Returns a step's argument list as devalue text, its [`Frozen`]
    /// values marked for the native core.
    pub fn finish_step(self) -> String {
        node::write(&Node::Array(self.items))
    }
}

pub(crate) fn to_node<T: ?Sized + Serialize>(value: &T) -> Result<Node, Error> {
    value.serialize(ser::Serializer)
}

pub(crate) fn from_node<T: DeserializeOwned>(node: Node) -> Result<T, Error> {
    T::deserialize(node)
}

#[cfg(test)]
mod vectors;

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};

    use serde::{Deserialize, Serialize};

    use super::*;

    #[test]
    fn frozen_values_are_marked_only_for_steps() {
        let cart = Frozen::new(vec!["a".to_owned()]);
        assert_eq!(to_string(&cart).unwrap(), r#"[[1],"a"]"#);
        assert_eq!(to_step_string(&cart).unwrap(), r#"[["Frozen",1],[2],"a"]"#);
        let decoded: Frozen<Vec<String>> = from_str(r#"[[1],"a"]"#).unwrap();
        assert_eq!(*decoded, vec!["a".to_owned()]);
        assert_eq!(
            Arguments::new().arg(&cart).unwrap().finish(),
            r#"[[1],[2],"a"]"#
        );
    }

    #[test]
    fn frozen_values_are_written_once_by_identity() {
        let item = Frozen::new(vec![1]);
        let pair = (item.clone(), item.clone(), Frozen::new(vec![1]));
        assert_eq!(
            to_step_string(&pair).unwrap(),
            r#"[[1,1,4],["Frozen",2],[3],1,["Frozen",5],[3]]"#
        );
        assert_eq!(to_string(&pair).unwrap(), r#"[[1,1,3],[2],1,[2]]"#);
    }

    #[test]
    fn frozen_values_keep_the_token_they_are_read_with() {
        let text = r#"[[1,1,4],["Frozen",2,"1.4"],[3],1,["Frozen",2]]"#;
        let [a, b, c]: [Frozen<Vec<u8>>; 3] = from_str(text).unwrap();
        assert!(a.same(&b));
        assert!(!a.same(&c));
        assert_eq!(
            to_step_string(&(a, c, b)).unwrap(),
            r#"[[1,4,1],["Frozen",2,"1.4"],[3],1,["Frozen",5],[3]]"#
        );
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Order {
        id: String,
        amount: u64,
        note: Option<String>,
        tags: Vec<String>,
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    enum Shape {
        Point,
        Circle(f64),
        Rect { w: u32, h: u32 },
    }

    #[test]
    fn structs_are_objects() {
        let order = Order {
            id: "o1".into(),
            amount: 100,
            note: None,
            tags: vec!["a".into(), "o1".into()],
        };
        let text = to_string(&order).unwrap();
        assert_eq!(
            text,
            r#"[{"id":1,"amount":2,"note":3,"tags":4},"o1",100,null,[5,1],"a"]"#
        );
        assert_eq!(from_str::<Order>(&text).unwrap(), order);
    }

    #[test]
    fn primitives_at_the_root() {
        assert_eq!(to_string(&42u32).unwrap(), "[42]");
        assert_eq!(to_string(&()).unwrap(), "-1");
        assert_eq!(to_string(&f64::NAN).unwrap(), "-3");
        assert_eq!(to_string(&"x").unwrap(), r#"["x"]"#);
        assert_eq!(from_str::<u32>("[42]").unwrap(), 42);
        from_str::<()>("-1").unwrap();
        assert!(from_str::<f64>("-3").unwrap().is_nan());
        assert_eq!(from_str::<Option<u8>>("-1").unwrap(), None);
    }

    #[test]
    fn enums_follow_serde_json() {
        for shape in [Shape::Point, Shape::Circle(1.5), Shape::Rect { w: 2, h: 3 }] {
            let text = to_string(&shape).unwrap();
            assert_eq!(from_str::<Shape>(&text).unwrap(), shape);
        }
        assert_eq!(to_string(&Shape::Point).unwrap(), r#"["Point"]"#);
        assert_eq!(
            to_string(&Shape::Circle(1.5)).unwrap(),
            r#"[{"Circle":1},1.5]"#
        );
    }

    #[test]
    fn maps_with_other_keys_are_maps() {
        let map: BTreeMap<u32, &str> = [(1, "a")].into();
        let text = to_string(&map).unwrap();
        assert_eq!(text, r#"[["Map",1],[2],[3,4],1,"a"]"#);
        assert_eq!(from_str::<BTreeMap<u32, String>>(&text).unwrap()[&1], "a");
        let map: HashMap<String, u8> = [("k".into(), 1)].into();
        assert_eq!(to_string(&map).unwrap(), r#"[{"k":1},1]"#);
        assert_eq!(
            from_str::<BTreeMap<u32, u8>>(r#"[{"7":1},1]"#).unwrap()[&7],
            1
        );
    }

    #[test]
    fn big_integers_and_bytes() {
        let text = to_string(&(u128::MAX, serde_bytes::ByteBuf::from(vec![1, 2]))).unwrap();
        assert_eq!(
            text,
            r#"[[1,3],["BigInt",2],"340282366920938463463374607431768211455",["Uint8Array",4],"AQI="]"#
        );
        let (big, bytes): (u128, serde_bytes::ByteBuf) = from_str(&text).unwrap();
        assert_eq!((big, bytes.into_vec()), (u128::MAX, vec![1, 2]));
    }

    #[test]
    fn missing_arguments_read_as_undefined() {
        let args = Arguments::new().arg(&"a").unwrap().finish();
        assert_eq!(args, r#"[[1],"a"]"#);
        let (a, b): (String, Option<u8>) = from_str(&args).unwrap();
        assert_eq!((a.as_str(), b), ("a", None));
        assert_eq!(Arguments::new().finish(), "[[]]");
    }

    #[test]
    fn javascript_values_read() {
        // A Date, a Set and an Error as the Workflow SDK writes them.
        let (date, set): (String, Vec<u8>) =
            from_str(r#"[[1,3],["Date",2],"2025-01-01T00:00:00.000Z",["Set",4],[5],7]"#).unwrap();
        assert_eq!((date.as_str(), set), ("2025-01-01T00:00:00.000Z", vec![7]));
        #[derive(Deserialize)]
        struct Thrown {
            message: String,
        }
        let thrown: Thrown =
            from_str(r#"[["Error",1],{"name":2,"message":3,"stack":-1},"Error","boom"]"#).unwrap();
        assert_eq!(thrown.message, "boom");
    }

    #[test]
    fn undefined_is_written_in_place() {
        #[derive(Serialize)]
        struct S {
            a: Undefined,
        }
        assert_eq!(to_string(&S { a: Undefined }).unwrap(), r#"[{"a":-1}]"#);
    }
}
