//! Writes the protocol's CBOR: serde's serializer over a byte buffer, whose
//! methods are calls rather than code each type repeats.

use std::fmt;

use serde::Serialize;
use serde::ser::{
    self, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant, SerializeTuple,
    SerializeTupleStruct, SerializeTupleVariant,
};

use crate::time;

const UNSIGNED: u8 = 0;
const NEGATIVE: u8 = 1 << 5;
const BYTES: u8 = 2 << 5;
const TEXT: u8 = 3 << 5;
const LIST: u8 = 4 << 5;
const MAP: u8 = 5 << 5;
const TAG: u8 = 6 << 5;
const FALSE: u8 = 0xf4;
const NULL: u8 = 0xf6;
const SINGLE: u8 = 0xfa;
const DOUBLE: u8 = 0xfb;
const UNBOUNDED: u8 = 31;
const BREAK: u8 = 0xff;

/// Why a value could not be written: its own `Serialize` refused.
#[derive(Debug)]
pub struct WriteError(Box<str>);

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for WriteError {}

impl ser::Error for WriteError {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Self(message.to_string().into())
    }
}

type Written = Result<(), WriteError>;

/// Writes `value` to the end of `output`, with its times as tag 1 times.
pub fn write<T: Serialize>(output: &mut Vec<u8>, value: &T) -> Result<(), WriteError> {
    value.serialize(&mut Writer {
        output,
        time: false,
    })
}

struct Writer<'a> {
    output: &'a mut Vec<u8>,
    /// The next number is a time.
    time: bool,
}

impl Writer<'_> {
    /// Writes the head of an item: its major type and number, in as few
    /// bytes as hold it.
    #[inline(never)]
    fn head(&mut self, major: u8, n: u64) {
        let bytes = n.to_be_bytes();
        let (short, from) = match n {
            0..24 => return self.output.push(major | n as u8),
            24..0x100 => (24, 7),
            0x100..0x1_0000 => (25, 6),
            0x1_0000..0x1_0000_0000 => (26, 4),
            _ => (27, 0),
        };
        self.output.push(major | short);
        self.output.extend_from_slice(&bytes[from..]);
    }

    #[inline(never)]
    fn bytes(&mut self, major: u8, bytes: &[u8]) {
        self.head(major, bytes.len() as u64);
        self.output.extend_from_slice(bytes);
    }

    /// Writes a time, in epoch seconds: an integer when they are whole.
    fn time(&mut self, millis: i64) {
        self.time = false;
        self.head(TAG, 1);
        if millis % 1000 == 0 {
            self.integer(millis / 1000);
        } else {
            self.double(millis as f64 / 1000.0);
        }
    }

    fn integer(&mut self, v: i64) {
        match u64::try_from(v) {
            Ok(v) => self.head(UNSIGNED, v),
            // -1 - v
            Err(_) => self.head(NEGATIVE, !v as u64),
        }
    }

    fn double(&mut self, v: f64) {
        self.output.push(DOUBLE);
        self.output.extend_from_slice(&v.to_be_bytes());
    }

    fn collection(&mut self, major: u8, len: Option<usize>) {
        match len {
            Some(len) => self.head(major, len as u64),
            None => self.output.push(major | UNBOUNDED),
        }
    }
}

/// A list or map being written.
struct Items<'a, 'b> {
    writer: &'a mut Writer<'b>,
    /// Its length was not known, so a break ends it.
    unbounded: bool,
}

impl<'a, 'b> ser::Serializer for &'a mut Writer<'b> {
    type Ok = ();
    type Error = WriteError;
    type SerializeSeq = Items<'a, 'b>;
    type SerializeTuple = Items<'a, 'b>;
    type SerializeTupleStruct = Items<'a, 'b>;
    type SerializeTupleVariant = Items<'a, 'b>;
    type SerializeMap = Items<'a, 'b>;
    type SerializeStruct = Items<'a, 'b>;
    type SerializeStructVariant = Items<'a, 'b>;

    fn is_human_readable(&self) -> bool {
        false
    }

    fn serialize_bool(self, v: bool) -> Written {
        self.output.push(FALSE + u8::from(v));
        Ok(())
    }

    fn serialize_i8(self, v: i8) -> Written {
        self.serialize_i64(v.into())
    }

    fn serialize_i16(self, v: i16) -> Written {
        self.serialize_i64(v.into())
    }

    fn serialize_i32(self, v: i32) -> Written {
        self.serialize_i64(v.into())
    }

    fn serialize_i64(self, v: i64) -> Written {
        if self.time {
            self.time(v);
        } else {
            self.integer(v);
        }
        Ok(())
    }

    fn serialize_u8(self, v: u8) -> Written {
        self.serialize_u64(v.into())
    }

    fn serialize_u16(self, v: u16) -> Written {
        self.serialize_u64(v.into())
    }

    fn serialize_u32(self, v: u32) -> Written {
        self.serialize_u64(v.into())
    }

    fn serialize_u64(self, v: u64) -> Written {
        self.head(UNSIGNED, v);
        Ok(())
    }

    fn serialize_f32(self, v: f32) -> Written {
        self.output.push(SINGLE);
        self.output.extend_from_slice(&v.to_be_bytes());
        Ok(())
    }

    fn serialize_f64(self, v: f64) -> Written {
        self.double(v);
        Ok(())
    }

    fn serialize_char(self, v: char) -> Written {
        self.serialize_str(v.encode_utf8(&mut [0; 4]))
    }

    fn serialize_str(self, v: &str) -> Written {
        self.bytes(TEXT, v.as_bytes());
        Ok(())
    }

    fn serialize_bytes(self, v: &[u8]) -> Written {
        self.bytes(BYTES, v);
        Ok(())
    }

    fn serialize_none(self) -> Written {
        self.output.push(NULL);
        Ok(())
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Written {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Written {
        self.head(LIST, 0);
        Ok(())
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Written {
        self.serialize_unit()
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Written {
        self.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        name: &'static str,
        value: &T,
    ) -> Written {
        self.time = name == time::TIME;
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        value: &T,
    ) -> Written {
        self.head(MAP, 1);
        self.bytes(TEXT, variant.as_bytes());
        value.serialize(self)
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Items<'a, 'b>, WriteError> {
        self.collection(LIST, len);
        Ok(Items {
            writer: self,
            unbounded: len.is_none(),
        })
    }

    fn serialize_tuple(self, len: usize) -> Result<Items<'a, 'b>, WriteError> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<Items<'a, 'b>, WriteError> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Items<'a, 'b>, WriteError> {
        self.head(MAP, 1);
        self.bytes(TEXT, variant.as_bytes());
        self.serialize_seq(Some(len))
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Items<'a, 'b>, WriteError> {
        self.collection(MAP, len);
        Ok(Items {
            writer: self,
            unbounded: len.is_none(),
        })
    }

    fn serialize_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<Items<'a, 'b>, WriteError> {
        self.serialize_map(Some(len))
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Items<'a, 'b>, WriteError> {
        self.head(MAP, 1);
        self.bytes(TEXT, variant.as_bytes());
        self.serialize_map(Some(len))
    }
}

impl Items<'_, '_> {
    fn finish(self) -> Written {
        if self.unbounded {
            self.writer.output.push(BREAK);
        }
        Ok(())
    }
}

impl SerializeSeq for Items<'_, '_> {
    type Ok = ();
    type Error = WriteError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Written {
        value.serialize(&mut *self.writer)
    }

    fn end(self) -> Written {
        self.finish()
    }
}

impl SerializeTuple for Items<'_, '_> {
    type Ok = ();
    type Error = WriteError;

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Written {
        value.serialize(&mut *self.writer)
    }

    fn end(self) -> Written {
        self.finish()
    }
}

impl SerializeMap for Items<'_, '_> {
    type Ok = ();
    type Error = WriteError;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Written {
        key.serialize(&mut *self.writer)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Written {
        value.serialize(&mut *self.writer)
    }

    fn end(self) -> Written {
        self.finish()
    }
}

/// Writes a tuple's fields, which have no names, or a map's.
macro_rules! fields {
    ($($trait:ident $(($key:ident))?;)*) => {$(
        impl $trait for Items<'_, '_> {
            type Ok = ();
            type Error = WriteError;

            fn serialize_field<T: Serialize + ?Sized>(
                &mut self,
                $($key: &'static str,)?
                value: &T,
            ) -> Written {
                $(self.writer.bytes(TEXT, $key.as_bytes());)?
                value.serialize(&mut *self.writer)
            }

            fn end(self) -> Written {
                self.finish()
            }
        }
    )*};
}

fields! {
    SerializeTupleStruct;
    SerializeTupleVariant;
    SerializeStruct (key);
    SerializeStructVariant (key);
}
