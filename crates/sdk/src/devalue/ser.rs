//! A serde serializer to devalue nodes.

use base64::Engine;
use serde::ser::{self, Serialize};

use super::Error;
use super::node::Node;

/// Serializes values to [`Node`]s.
pub(crate) struct Serializer;

impl ser::Serializer for Serializer {
    type Ok = Node;
    type Error = Error;
    type SerializeSeq = Seq;
    type SerializeTuple = Seq;
    type SerializeTupleStruct = Seq;
    type SerializeTupleVariant = Variant<Seq>;
    type SerializeMap = Map;
    type SerializeStruct = Object;
    type SerializeStructVariant = Variant<Object>;

    fn serialize_bool(self, value: bool) -> Result<Node, Error> {
        Ok(Node::Bool(value))
    }

    fn serialize_i8(self, value: i8) -> Result<Node, Error> {
        Ok(Node::Number(value.to_string()))
    }

    fn serialize_i16(self, value: i16) -> Result<Node, Error> {
        Ok(Node::Number(value.to_string()))
    }

    fn serialize_i32(self, value: i32) -> Result<Node, Error> {
        Ok(Node::Number(value.to_string()))
    }

    fn serialize_i64(self, value: i64) -> Result<Node, Error> {
        Ok(Node::Number(value.to_string()))
    }

    fn serialize_i128(self, value: i128) -> Result<Node, Error> {
        Ok(big_int(value.to_string()))
    }

    fn serialize_u8(self, value: u8) -> Result<Node, Error> {
        Ok(Node::Number(value.to_string()))
    }

    fn serialize_u16(self, value: u16) -> Result<Node, Error> {
        Ok(Node::Number(value.to_string()))
    }

    fn serialize_u32(self, value: u32) -> Result<Node, Error> {
        Ok(Node::Number(value.to_string()))
    }

    fn serialize_u64(self, value: u64) -> Result<Node, Error> {
        Ok(Node::Number(value.to_string()))
    }

    fn serialize_u128(self, value: u128) -> Result<Node, Error> {
        Ok(big_int(value.to_string()))
    }

    fn serialize_f32(self, value: f32) -> Result<Node, Error> {
        Ok(Node::from_float(value as f64))
    }

    fn serialize_f64(self, value: f64) -> Result<Node, Error> {
        Ok(Node::from_float(value))
    }

    fn serialize_char(self, value: char) -> Result<Node, Error> {
        Ok(Node::String(value.to_string()))
    }

    fn serialize_str(self, value: &str) -> Result<Node, Error> {
        Ok(Node::String(value.to_owned()))
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<Node, Error> {
        let encoded = base64::engine::general_purpose::STANDARD.encode(value);
        Ok(Node::Typed(
            "Uint8Array".into(),
            Box::new(Node::String(encoded)),
        ))
    }

    fn serialize_none(self) -> Result<Node, Error> {
        Ok(Node::Null)
    }

    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Node, Error> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<Node, Error> {
        Ok(Node::Undefined)
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<Node, Error> {
        Ok(Node::Null)
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<Node, Error> {
        Ok(Node::String(variant.to_owned()))
    }

    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Node, Error> {
        if name == super::UNDEFINED_TOKEN {
            return Ok(Node::Undefined);
        }
        if name == super::RAW_TOKEN {
            return match value.serialize(self)? {
                Node::String(text) => super::node::parse(&text),
                other => Err(Error::invalid(format!("raw devalue of {}", other.kind()))),
            };
        }
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Node, Error> {
        Ok(Node::Object(vec![(
            variant.to_owned(),
            value.serialize(Serializer)?,
        )]))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Seq, Error> {
        Ok(Seq(Vec::with_capacity(len.unwrap_or(0))))
    }

    fn serialize_tuple(self, len: usize) -> Result<Seq, Error> {
        Ok(Seq(Vec::with_capacity(len)))
    }

    fn serialize_tuple_struct(self, _name: &'static str, len: usize) -> Result<Seq, Error> {
        Ok(Seq(Vec::with_capacity(len)))
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Variant<Seq>, Error> {
        Ok(Variant(variant, Seq(Vec::with_capacity(len))))
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<Map, Error> {
        Ok(Map {
            entries: Vec::new(),
            key: None,
        })
    }

    fn serialize_struct(self, _name: &'static str, _len: usize) -> Result<Object, Error> {
        Ok(Object(Vec::new()))
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<Variant<Object>, Error> {
        Ok(Variant(variant, Object(Vec::new())))
    }
}

/// A sequence being serialized: a devalue array.
pub(crate) struct Seq(Vec<Node>);

impl ser::SerializeSeq for Seq {
    type Ok = Node;
    type Error = Error;

    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Error> {
        self.0.push(value.serialize(Serializer)?);
        Ok(())
    }

    fn end(self) -> Result<Node, Error> {
        Ok(Node::Array(self.0))
    }
}

impl ser::SerializeTuple for Seq {
    type Ok = Node;
    type Error = Error;

    fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Error> {
        ser::SerializeSeq::serialize_element(self, value)
    }

    fn end(self) -> Result<Node, Error> {
        ser::SerializeSeq::end(self)
    }
}

impl ser::SerializeTupleStruct for Seq {
    type Ok = Node;
    type Error = Error;

    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Error> {
        ser::SerializeSeq::serialize_element(self, value)
    }

    fn end(self) -> Result<Node, Error> {
        ser::SerializeSeq::end(self)
    }
}

/// A map being serialized: an object when every key is a string, else a
/// `Map`.
pub(crate) struct Map {
    entries: Vec<(Node, Node)>,
    key: Option<Node>,
}

impl ser::SerializeMap for Map {
    type Ok = Node;
    type Error = Error;

    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), Error> {
        self.key = Some(key.serialize(Serializer)?);
        Ok(())
    }

    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Error> {
        let key = self
            .key
            .take()
            .ok_or_else(|| Error::message("a map value without a key"))?;
        self.entries.push((key, value.serialize(Serializer)?));
        Ok(())
    }

    fn end(self) -> Result<Node, Error> {
        if self
            .entries
            .iter()
            .all(|(key, _)| matches!(key, Node::String(_)))
        {
            let entries = self
                .entries
                .into_iter()
                .map(|(key, value)| match key {
                    Node::String(key) => (key, value),
                    _ => unreachable!("every key is a string"),
                })
                .collect();
            return Ok(Node::Object(entries));
        }
        let pairs = self
            .entries
            .into_iter()
            .map(|(key, value)| Node::Array(vec![key, value]))
            .collect();
        Ok(Node::Typed("Map".into(), Box::new(Node::Array(pairs))))
    }
}

/// A struct being serialized: a devalue object.
pub(crate) struct Object(Vec<(String, Node)>);

impl ser::SerializeStruct for Object {
    type Ok = Node;
    type Error = Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        self.0.push((key.to_owned(), value.serialize(Serializer)?));
        Ok(())
    }

    fn end(self) -> Result<Node, Error> {
        Ok(Node::Object(self.0))
    }
}

/// An enum variant with data, written as serde_json writes one: an object
/// of the variant's name and its data.
pub(crate) struct Variant<T>(&'static str, T);

impl ser::SerializeTupleVariant for Variant<Seq> {
    type Ok = Node;
    type Error = Error;

    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Error> {
        ser::SerializeSeq::serialize_element(&mut self.1, value)
    }

    fn end(self) -> Result<Node, Error> {
        let data = ser::SerializeSeq::end(self.1)?;
        Ok(Node::Object(vec![(self.0.to_owned(), data)]))
    }
}

impl ser::SerializeStructVariant for Variant<Object> {
    type Ok = Node;
    type Error = Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        ser::SerializeStruct::serialize_field(&mut self.1, key, value)
    }

    fn end(self) -> Result<Node, Error> {
        let data = ser::SerializeStruct::end(self.1)?;
        Ok(Node::Object(vec![(self.0.to_owned(), data)]))
    }
}

fn big_int(digits: String) -> Node {
    Node::Typed("BigInt".into(), Box::new(Node::String(digits)))
}
