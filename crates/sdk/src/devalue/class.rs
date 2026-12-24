//! Class instances, as the Workflow SDK's custom class serialization
//! reduces them.

use std::fmt;

use serde::de::{self, Deserialize, DeserializeOwned, Deserializer};
use serde::ser::{Serialize, SerializeStruct, Serializer};

use super::Value;
use super::types::{deserialize_typed, token};

/// A Rust type that stands for a JavaScript class with custom
/// serialization: a class with static `WORKFLOW_SERIALIZE` and
/// `WORKFLOW_DESERIALIZE` methods and a `classId`, registered with the
/// Workflow SDK's `registerSerializationClass`.
///
/// The type serializes with serde to the data the class's
/// `WORKFLOW_SERIALIZE` returns, and [`Instance`] writes it as an instance
/// of the class, which JavaScript revives with `WORKFLOW_DESERIALIZE`.
///
/// ```
/// use serde::{Deserialize, Serialize};
/// use workflow::devalue::{self, Instance, SerializationClass};
///
/// #[derive(Debug, PartialEq, Serialize, Deserialize)]
/// struct Point {
///     x: i32,
///     y: i32,
/// }
///
/// impl SerializationClass for Point {
///     const CLASS_ID: &'static str = "class//./point//Point";
/// }
///
/// let text = devalue::to_string(&Instance(Point { x: 1, y: 2 })).unwrap();
/// assert_eq!(
///     text,
///     r#"[["Instance",1],{"classId":2,"data":3},"class//./point//Point",{"x":4,"y":5},1,2]"#
/// );
/// let Instance(point) = devalue::from_str::<Instance<Point>>(&text).unwrap();
/// assert_eq!(point, Point { x: 1, y: 2 });
/// ```
pub trait SerializationClass: Serialize + DeserializeOwned {
    /// The class's `classId`, as the SDK's compiler assigns it, such as
    /// `class//./src/point//Point`.
    const CLASS_ID: &'static str;
}

/// An instance of a class with custom serialization, written as the
/// Workflow SDK's `Instance`: its class ID and its data.
///
/// Reading checks the class ID. Use [`instance`] to write a field as an
/// instance without the wrapper, and [`AnyInstance`] for an instance of any
/// class.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Instance<T>(pub T);

impl<T: SerializationClass> Serialize for Instance<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        instance::serialize(&self.0, serializer)
    }
}

impl<'de, T: SerializationClass> Deserialize<'de> for Instance<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        instance::deserialize(deserializer).map(Instance)
    }
}

/// serde functions that write a field of a [`SerializationClass`] type as
/// an instance of its class: `#[serde(with = "workflow::devalue::instance")]`.
pub mod instance {
    use super::*;

    /// Writes a value as an instance of its class.
    pub fn serialize<T: SerializationClass, S: Serializer>(
        value: &T,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct(
            token!("Instance"),
            &InstanceFields {
                class_id: T::CLASS_ID,
                data: value,
            },
        )
    }

    /// Reads an instance of a value's class.
    pub fn deserialize<'de, T: SerializationClass, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<T, D::Error> {
        let wire: InstanceWire<Value> = deserialize_typed(deserializer, token!("Instance"))?;
        if wire.class_id != T::CLASS_ID {
            return Err(de::Error::custom(format!(
                "expected an instance of {}, found one of {}",
                T::CLASS_ID,
                wire.class_id
            )));
        }
        crate::devalue::from_value(wire.data).map_err(de::Error::custom)
    }
}

struct InstanceFields<'a, T: ?Sized> {
    class_id: &'a str,
    data: &'a T,
}

impl<T: ?Sized + Serialize> Serialize for InstanceFields<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut fields = serializer.serialize_struct("Instance", 2)?;
        fields.serialize_field("classId", self.class_id)?;
        fields.serialize_field("data", self.data)?;
        fields.end()
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct InstanceWire<T> {
    class_id: String,
    data: T,
}

/// An instance of any class with custom serialization: its class ID and
/// the data its `WORKFLOW_SERIALIZE` returned.
#[derive(Clone, Debug, PartialEq)]
pub struct AnyInstance {
    /// The class's `classId`.
    pub class_id: String,
    /// The instance's data.
    pub data: Value,
}

impl AnyInstance {
    /// Returns an instance of a class ID with data.
    pub fn new(class_id: impl Into<String>, data: Value) -> AnyInstance {
        AnyInstance {
            class_id: class_id.into(),
            data,
        }
    }
}

impl Serialize for AnyInstance {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct(
            token!("Instance"),
            &InstanceFields {
                class_id: &self.class_id,
                data: &self.data,
            },
        )
    }
}

impl<'de> Deserialize<'de> for AnyInstance {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire: InstanceWire<Value> = deserialize_typed(deserializer, token!("Instance"))?;
        Ok(AnyInstance {
            class_id: wire.class_id,
            data: wire.data,
        })
    }
}

/// A reference to a class with custom serialization, the class itself
/// rather than an instance, written as the Workflow SDK's `Class`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Class {
    /// The class's `classId`.
    pub class_id: String,
}

impl Class {
    /// Returns a reference to a class ID.
    pub fn new(class_id: impl Into<String>) -> Class {
        Class {
            class_id: class_id.into(),
        }
    }

    /// Returns a reference to a [`SerializationClass`]'s class.
    pub fn of<T: SerializationClass>() -> Class {
        Class::new(T::CLASS_ID)
    }
}

impl fmt::Display for Class {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.class_id)
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ClassFields<S> {
    class_id: S,
}

impl Serialize for Class {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct(
            token!("Class"),
            &ClassFields {
                class_id: self.class_id.as_str(),
            },
        )
    }
}

impl<'de> Deserialize<'de> for Class {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let fields: ClassFields<String> = deserialize_typed(deserializer, token!("Class"))?;
        Ok(Class {
            class_id: fields.class_id,
        })
    }
}
