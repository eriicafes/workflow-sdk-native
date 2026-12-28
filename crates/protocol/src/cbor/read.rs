//! Reads CBOR into serde's types in one pass over the input, borrowing its
//! text and bytes.
//!
//! Tag 1 times read as integers of Unix milliseconds and tag 0 times as
//! their text, which is how a [`Timestamp`](crate::time::Timestamp) reads
//! them; any other tag is skipped. A map's entries whose value is
//! `undefined` are left out and other `undefined` values read as null, so a
//! JavaScript host encodes its objects as they are.

use std::fmt;

use serde::de::{self, DeserializeSeed, Visitor};
use serde::forward_to_deserialize_any;

use crate::tagged::{Entries, FIRST};

/// The deepest a message nests.
const MAX_DEPTH: usize = 256;

pub(super) const NULL: u8 = 0xf6;
pub(super) const UNDEFINED: u8 = 0xf7;
const BREAK: u8 = 0xff;

/// Why a message could not be read: it is not valid CBOR, or not the type
/// asked for.
#[derive(Debug)]
pub struct Error(Box<str>);

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl de::Error for Error {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Error(message.to_string().into())
    }
}

pub(super) fn malformed(why: impl fmt::Display) -> Error {
    Error(format!("not valid CBOR: {why}").into())
}

/// An item's head: its major type, the low five bits of its first byte, and
/// its argument.
pub(super) struct Head {
    major: u8,
    info: u8,
    pub(super) arg: u64,
}

impl Head {
    /// Reports whether the item's length is indefinite.
    pub(super) fn indefinite(&self) -> bool {
        self.info == 31
    }
}

/// An item: a value without others in it, or the head of a list or map.
enum Item<'de> {
    Unsigned(u64),
    Signed(i64),
    /// A number below `i64::MIN`.
    Large(i128),
    Bytes(&'de [u8]),
    Chunks(Vec<u8>),
    Text(&'de str),
    TextChunks(String),
    List(Head),
    Map(Head),
    Bool(bool),
    None,
    Float(f64),
}

/// An entry of a map: the index of its key among those looked for, and where
/// it starts and ends.
type Found = (usize, (usize, usize));

/// Reads CBOR items from its input.
pub struct Reader<'de> {
    input: &'de [u8],
    pub(super) pos: usize,
    pub(super) depth: usize,
}

impl<'de> Reader<'de> {
    pub(super) fn new(input: &'de [u8]) -> Self {
        Reader {
            input,
            pos: 0,
            depth: 0,
        }
    }

    /// Fails unless the whole input was read.
    pub(super) fn end(&self) -> Result<(), Error> {
        if self.pos == self.input.len() {
            Ok(())
        } else {
            Err(malformed("more follows the message"))
        }
    }

    pub(super) fn peek(&self) -> Result<u8, Error> {
        self.input.get(self.pos).copied().ok_or_else(ends_early)
    }

    pub(super) fn head(&mut self) -> Result<Head, Error> {
        let initial = self.peek()?;
        self.pos += 1;
        let (major, info) = (initial >> 5, initial & 0x1f);
        let arg = match info {
            0..=23 => info.into(),
            24 => u8::from_be_bytes(self.array()?).into(),
            25 => u16::from_be_bytes(self.array()?).into(),
            26 => u32::from_be_bytes(self.array()?).into(),
            27 => u64::from_be_bytes(self.array()?),
            31 if matches!(major, 2..=5) => 0,
            _ => return Err(unexpected(initial, "item")),
        };
        Ok(Head { major, info, arg })
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        let bytes = self.input.get(self.pos..).and_then(<[u8]>::first_chunk);
        self.pos += N;
        bytes.copied().ok_or_else(ends_early)
    }

    pub(super) fn take(&mut self, len: u64) -> Result<&'de [u8], Error> {
        let bytes = usize::try_from(len)
            .ok()
            .and_then(|len| self.input[self.pos..].get(..len))
            .ok_or_else(|| malformed("a length is longer than the input"))?;
        self.pos += bytes.len();
        Ok(bytes)
    }

    /// Joins the chunks of an indefinite-length string.
    pub(super) fn chunks(&mut self, major: u8) -> Result<Vec<u8>, Error> {
        let mut bytes = Vec::new();
        loop {
            let initial = self.peek()?;
            if initial == BREAK {
                self.pos += 1;
                return Ok(bytes);
            }
            let head = self.head()?;
            if head.major != major || head.indefinite() {
                return Err(unexpected(initial, "string chunk"));
            }
            bytes.extend_from_slice(self.take(head.arg)?);
        }
    }

    /// Skips the tags before an item.
    pub(super) fn skip_tags(&mut self) -> Result<(), Error> {
        while self.peek()? >> 5 == 6 {
            self.head()?;
        }
        Ok(())
    }

    /// Reads the time under tag 1 as Unix milliseconds. `None` leaves an
    /// item that is no number unread.
    fn date(&mut self) -> Result<Option<i64>, Error> {
        let start = self.pos;
        let head = self.head()?;
        let millis = match (head.major, head.info) {
            (0, _) => i128::from(head.arg) * 1000,
            (1, _) => (-1 - i128::from(head.arg)) * 1000,
            (7, 25..=27) => {
                let seconds = float(&head);
                if !seconds.is_finite() {
                    return Err(malformed("a time is not finite"));
                }
                (seconds * 1000.0).round() as i128
            }
            _ => {
                self.pos = start;
                return Ok(None);
            }
        };
        i64::try_from(millis)
            .map(Some)
            .map_err(|_| malformed("a time is out of range"))
    }

    fn nested<T>(&mut self, read: impl FnOnce(&mut Self) -> Result<T, Error>) -> Result<T, Error> {
        self.deepen()?;
        let value = read(self)?;
        self.depth -= 1;
        Ok(value)
    }

    /// Counts a level the input nests deeper.
    pub(super) fn deepen(&mut self) -> Result<(), Error> {
        if self.depth == MAX_DEPTH {
            return Err(malformed("the input nests too deep"));
        }
        self.depth += 1;
        Ok(())
    }

    /// Skips an item.
    pub(crate) fn skip(&mut self) -> Result<(), Error> {
        // Most items are short: numbers and strings whose head is a byte.
        match self.peek()? {
            0x00..=0x17 | 0x20..=0x37 | 0xf4..=0xf7 => {
                self.pos += 1;
                return Ok(());
            }
            initial @ (0x40..=0x57 | 0x60..=0x77) => {
                self.pos += 1;
                return self.take(u64::from(initial & 0x1f)).map(drop);
            }
            _ => {}
        }
        let head = self.head()?;
        let items = match head.major {
            2 | 3 if head.indefinite() => return self.chunks(head.major).map(drop),
            2 | 3 => return self.take(head.arg).map(drop),
            4 => head.arg,
            5 => head.arg.saturating_mul(2),
            6 => return self.nested(Self::skip),
            _ => return Ok(()),
        };
        self.nested(|reader| {
            if head.indefinite() {
                while reader.peek()? != BREAK {
                    reader.skip()?;
                }
                reader.pos += 1;
            } else {
                for _ in 0..items {
                    reader.skip()?;
                }
            }
            Ok(())
        })
    }

    /// Finds the entry of a map, the reader past its head, whose key comes
    /// first in `keys` and whose value isn't `undefined`. Returns which it is
    /// and where its key and the entry after it are, and leaves the reader where it was.
    pub(super) fn find(&mut self, head: &Head, keys: &[&str]) -> Result<Option<Found>, Error> {
        let start = self.pos;
        let mut found = None;
        let mut items = Items::new(self, head);
        while items.advance()? {
            let reader = &mut *items.reader;
            let at = reader.pos;
            reader.skip()?;
            let key = &reader.input[at..reader.pos];
            let undefined = reader.peek()? == UNDEFINED;
            reader.skip()?;
            let named = keys.iter().position(|name| {
                name.len() < 24 && key[0] == 0x60 | name.len() as u8 && &key[1..] == name.as_bytes()
            });
            if let Some(index) = named.filter(|_| !undefined)
                && found.is_none_or(|(best, _)| index < best)
            {
                found = Some((index, (at, reader.pos)));
                if index == 0 {
                    break;
                }
            }
        }
        self.pos = start;
        Ok(found)
    }

    /// Reads the next item, of a list or map only its head.
    #[inline(never)]
    fn item(&mut self) -> Result<Item<'de>, Error> {
        loop {
            let initial = self.peek()?;
            let head = self.head()?;
            return Ok(match head.major {
                0 => Item::Unsigned(head.arg),
                1 => match i64::try_from(head.arg) {
                    Ok(n) => Item::Signed(-1 - n),
                    Err(_) => Item::Large(-1 - i128::from(head.arg)),
                },
                2 if head.indefinite() => Item::Chunks(self.chunks(2)?),
                2 => Item::Bytes(self.take(head.arg)?),
                3 if head.indefinite() => Item::TextChunks(text(&self.chunks(3)?)?.to_owned()),
                3 => Item::Text(text(self.take(head.arg)?)?),
                4 => Item::List(head),
                5 => Item::Map(head),
                6 => match head.arg {
                    1 => match self.date()? {
                        Some(millis) => Item::Signed(millis),
                        None => continue,
                    },
                    _ => continue,
                },
                _ => match initial {
                    0xf4 => Item::Bool(false),
                    0xf5 => Item::Bool(true),
                    NULL | UNDEFINED => Item::None,
                    0xf9..=0xfb => Item::Float(float(&head)),
                    _ => return Err(unexpected(initial, "item")),
                },
            });
        }
    }

    fn list<V: Visitor<'de>>(&mut self, head: Head, visitor: V) -> Result<V::Value, Error> {
        self.nested(|reader| {
            let mut items = Items::new(reader, &head);
            let value = visitor.visit_seq(&mut items)?;
            items.finish()?;
            Ok(value)
        })
    }

    fn map<V: Visitor<'de>>(&mut self, head: Head, visitor: V) -> Result<V::Value, Error> {
        self.nested(|reader| {
            let mut items = Items::new(reader, &head);
            let value = visitor.visit_map(&mut items)?;
            items.finish()?;
            Ok(value)
        })
    }

    /// Skips the next entry of a map when its value is `undefined`.
    pub(super) fn skip_undefined(&mut self) -> bool {
        // Any key but short text is of no JavaScript object.
        let len = match self.input.get(self.pos) {
            Some(initial @ 0x60..=0x77) => usize::from(initial & 0x1f) + 1,
            Some(0x78) => match self.input.get(self.pos + 1) {
                Some(len) => usize::from(*len) + 2,
                None => return false,
            },
            _ => return false,
        };
        let skip = self.input.get(self.pos + len) == Some(&UNDEFINED);
        if skip {
            self.pos += len + 1;
        }
        skip
    }
}

fn ends_early() -> Error {
    malformed("the input ends early")
}

pub(super) fn unexpected(initial: u8, reading: &str) -> Error {
    malformed(format_args!(
        "unexpected initial byte {initial:#04x} (reading {reading})"
    ))
}

fn text(bytes: &[u8]) -> Result<&str, Error> {
    std::str::from_utf8(bytes).map_err(|_| malformed("a text string is not UTF-8"))
}

/// The value of a float's head.
fn float(head: &Head) -> f64 {
    match head.info {
        25 => half(head.arg as u16),
        26 => f32::from_bits(head.arg as u32).into(),
        _ => f64::from_bits(head.arg),
    }
}

/// The value of an IEEE 754 half-precision float.
fn half(bits: u16) -> f64 {
    let sign = if bits & 0x8000 != 0 { -1.0 } else { 1.0 };
    let exponent = i32::from(bits >> 10 & 0x1f);
    let fraction = f64::from(bits & 0x3ff);
    sign * match exponent {
        0 => fraction * 2f64.powi(-24),
        31 if fraction == 0.0 => f64::INFINITY,
        31 => f64::NAN,
        _ => (1.0 + fraction / 1024.0) * 2f64.powi(exponent - 15),
    }
}

impl<'de> de::Deserializer<'de> for &mut Reader<'de> {
    type Error = Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.item()? {
            Item::Unsigned(n) => visitor.visit_u64(n),
            Item::Signed(n) => visitor.visit_i64(n),
            Item::Large(n) => visitor.visit_i128(n),
            Item::Bytes(bytes) => visitor.visit_borrowed_bytes(bytes),
            Item::Chunks(bytes) => visitor.visit_byte_buf(bytes),
            Item::Text(text) => visitor.visit_borrowed_str(text),
            Item::TextChunks(text) => visitor.visit_string(text),
            Item::List(head) => self.list(head, visitor),
            Item::Map(head) => self.map(head, visitor),
            Item::Bool(value) => visitor.visit_bool(value),
            Item::None => visitor.visit_none(),
            Item::Float(n) => visitor.visit_f64(n),
        }
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        if matches!(self.peek()?, NULL | UNDEFINED) {
            self.pos += 1;
            visitor.visit_none()
        } else {
            visitor.visit_some(self)
        }
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        // A name is compared as bytes, so it needn't be checked as text.
        if let 0x60..=0x7b = self.peek()? {
            let head = self.head()?;
            return visitor.visit_borrowed_bytes(self.take(head.arg)?);
        }
        self.deserialize_any(visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.skip_tags()?;
        let initial = self.peek()?;
        if initial >> 5 != 5 {
            return Err(unexpected(initial, "map"));
        }
        let head = self.head()?;
        self.map(head, visitor)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        if name != FIRST {
            return self.deserialize_map(visitor);
        }
        self.skip_tags()?;
        let initial = self.peek()?;
        if initial >> 5 != 5 {
            return Err(unexpected(initial, "map"));
        }
        let head = self.head()?;
        self.nested(|reader| {
            let (next, moved) = match reader.find(&head, fields)? {
                Some((_, (at, _))) if at == reader.pos => (Next::InOrder, None),
                Some((_, (at, end))) => (Next::Moved, Some((at, end))),
                None => (Next::InOrder, None),
            };
            let mut items = FirstItems {
                items: Items::new(reader, &head),
                next,
                moved,
            };
            let value = visitor.visit_newtype_struct(Entries(&mut items))?;
            items.pass_moved()?;
            items.items.finish()?;
            Ok(value)
        })
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.skip()?;
        visitor.visit_unit()
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.skip_tags()?;
        let initial = self.peek()?;
        match initial >> 5 {
            3 => visitor.visit_enum(Variant {
                reader: self,
                unit: true,
            }),
            5 => {
                let head = self.head()?;
                if !head.indefinite() && head.arg != 1 {
                    return Err(malformed("an enum is not a map of one entry"));
                }
                self.nested(|reader| {
                    let value = visitor.visit_enum(Variant {
                        reader,
                        unit: false,
                    })?;
                    if head.indefinite() {
                        let next = reader.peek()?;
                        if next != BREAK {
                            return Err(unexpected(next, "enum"));
                        }
                        reader.pos += 1;
                    }
                    Ok(value)
                })
            }
            _ => Err(unexpected(initial, "enum")),
        }
    }

    fn is_human_readable(&self) -> bool {
        false
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct
    }
}

/// The items of a list, or a map's entries.
pub(super) struct Items<'a, 'de> {
    pub(super) reader: &'a mut Reader<'de>,
    /// How many are left; `None` when a break ends them.
    pub(super) left: Option<u64>,
}

impl<'a, 'de> Items<'a, 'de> {
    pub(super) fn new(reader: &'a mut Reader<'de>, head: &Head) -> Self {
        Items {
            reader,
            left: (!head.indefinite()).then_some(head.arg),
        }
    }

    /// Reports whether an item follows, and counts it.
    pub(super) fn advance(&mut self) -> Result<bool, Error> {
        match &mut self.left {
            Some(0) => Ok(false),
            Some(left) => {
                *left -= 1;
                Ok(true)
            }
            None if self.reader.peek()? == BREAK => {
                self.reader.pos += 1;
                self.left = Some(0);
                Ok(false)
            }
            None => Ok(true),
        }
    }

    /// Fails when the visitor left items unread.
    fn finish(mut self) -> Result<(), Error> {
        if self.advance()? {
            return Err(malformed("a list or map has more items than expected"));
        }
        Ok(())
    }

    /// The items left, bounded by the bytes that could hold them.
    pub(super) fn hint(&self) -> Option<usize> {
        let bytes = self.reader.input.len() - self.reader.pos;
        self.left
            .map(|left| usize::try_from(left).unwrap_or(bytes).min(bytes))
    }
}

impl<'de> de::SeqAccess<'de> for Items<'_, 'de> {
    type Error = Error;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Error> {
        if !self.advance()? {
            return Ok(None);
        }
        seed.deserialize(&mut *self.reader).map(Some)
    }

    fn size_hint(&self) -> Option<usize> {
        self.hint()
    }
}

impl<'de> de::MapAccess<'de> for Items<'_, 'de> {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Error> {
        loop {
            if !self.advance()? {
                return Ok(None);
            }
            if !self.reader.skip_undefined() {
                return seed.deserialize(&mut *self.reader).map(Some);
            }
        }
    }

    fn next_value_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<T::Value, Error> {
        seed.deserialize(&mut *self.reader)
    }

    fn size_hint(&self) -> Option<usize> {
        self.hint()
    }
}

/// A map's entries, with one of them moved to the front.
struct FirstItems<'a, 'de> {
    items: Items<'a, 'de>,
    next: Next,
    /// Where the moved entry starts and ends, until it is passed.
    moved: Option<(usize, usize)>,
}

/// The entry a map gives next.
enum Next {
    /// The moved one.
    Moved,
    /// The moved one's value was read last, and the map goes on here.
    Back(usize),
    /// The one the reader is at.
    InOrder,
}

impl FirstItems<'_, '_> {
    /// Passes the moved entry when the reader is at it.
    fn pass_moved(&mut self) -> Result<(), Error> {
        if let Next::Back(start) = self.next {
            self.items.reader.pos = start;
            self.next = Next::InOrder;
        }
        if let Some((at, end)) = self.moved
            && self.items.reader.pos == at
        {
            self.items.advance()?;
            self.items.reader.pos = end;
            self.moved = None;
        }
        Ok(())
    }
}

impl<'de> de::MapAccess<'de> for FirstItems<'_, 'de> {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Error> {
        if let (Next::Moved, Some((at, _))) = (&self.next, self.moved) {
            let start = std::mem::replace(&mut self.items.reader.pos, at);
            self.next = Next::Back(start);
            return seed.deserialize(&mut *self.items.reader).map(Some);
        }
        loop {
            self.pass_moved()?;
            if !self.items.advance()? {
                return Ok(None);
            }
            if !self.items.reader.skip_undefined() {
                return seed.deserialize(&mut *self.items.reader).map(Some);
            }
        }
    }

    fn next_value_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<T::Value, Error> {
        seed.deserialize(&mut *self.items.reader)
    }
}

/// An enum's value: its variant's name, or a map from the name to the
/// variant's content.
struct Variant<'a, 'de> {
    reader: &'a mut Reader<'de>,
    unit: bool,
}

impl<'de> de::EnumAccess<'de> for Variant<'_, 'de> {
    type Error = Error;
    type Variant = Self;

    fn variant_seed<V: DeserializeSeed<'de>>(self, seed: V) -> Result<(V::Value, Self), Error> {
        let variant = seed.deserialize(&mut *self.reader)?;
        Ok((variant, self))
    }
}

impl<'de> de::VariantAccess<'de> for Variant<'_, 'de> {
    type Error = Error;

    fn unit_variant(self) -> Result<(), Error> {
        if self.unit {
            return Ok(());
        }
        de::Deserialize::deserialize(self.reader)
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value, Error> {
        if self.unit {
            return Err(de::Error::invalid_type(
                de::Unexpected::UnitVariant,
                &"newtype variant",
            ));
        }
        seed.deserialize(self.reader)
    }

    fn tuple_variant<V: Visitor<'de>>(self, _len: usize, visitor: V) -> Result<V::Value, Error> {
        if self.unit {
            return Err(de::Error::invalid_type(
                de::Unexpected::UnitVariant,
                &"tuple variant",
            ));
        }
        de::Deserializer::deserialize_seq(self.reader, visitor)
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        if self.unit {
            return Err(de::Error::invalid_type(
                de::Unexpected::UnitVariant,
                &"struct variant",
            ));
        }
        de::Deserializer::deserialize_map(self.reader, visitor)
    }
}
