//! Reads CBOR into the protocol's types with little code for each: the loop
//! over a map's entries is shared, and a type gives it a table of its
//! fields' names and a function that reads the field at an index.
//!
//! The types derive [`Decode`]. They read the same input as serde's
//! `Deserialize`, which other formats read them with.

use std::collections::BTreeMap;

use serde::de::{Error as _, Unexpected};

use super::read::{Error, Head, Items, NULL, Reader, UNDEFINED, malformed};

/// A type the core's CBOR codec reads.
pub trait Decode: Sized {
    /// Reads a value.
    fn decode(reader: &mut Reader<'_>) -> Result<Self, Error>;

    /// The value a tagged variant has without content; `None` when it is
    /// read from an empty map.
    fn absent() -> Option<Self> {
        None
    }
}

/// The fields of a map, by their index in a [`Shape`].
pub(crate) trait ReadFields {
    fn read(&mut self, index: usize, reader: &mut Reader<'_>) -> Result<(), Error>;
}

/// The names of a map's fields, and the bits of those it must have.
pub(crate) struct Shape {
    pub(crate) names: &'static [&'static str],
    pub(crate) required: u64,
}

/// What is left of a map after its variant was read.
pub(crate) enum Rest {
    /// The entries after the reader, as [`Items`] counts them.
    Entries(Option<u64>),
    /// None: the map ends here.
    End(usize),
}

/// Reads a map's fields. An entry of no field is skipped, and so is one
/// whose value is `undefined`.
#[inline(never)]
pub(crate) fn read_map(
    reader: &mut Reader<'_>,
    shape: &Shape,
    fields: &mut dyn ReadFields,
) -> Result<(), Error> {
    let head = reader.map_head()?;
    reader.enter()?;
    let mut items = Items::new(reader, &head);
    let mut read = 0u64;
    let mut next = 0;
    while items.advance()? {
        let reader = &mut *items.reader;
        let Some(index) = reader.key(shape.names, next)? else {
            reader.skip()?;
            continue;
        };
        if reader.peek()? == UNDEFINED {
            reader.pos += 1;
            continue;
        }
        if read & 1 << index != 0 {
            return Err(Error::duplicate_field(shape.names[index]));
        }
        read |= 1 << index;
        next = index + 1;
        fields.read(index, reader)?;
    }
    items.reader.leave();
    let missing = shape.required & !read;
    if missing != 0 {
        return Err(Error::missing_field(
            shape.names[missing.trailing_zeros() as usize],
        ));
    }
    Ok(())
}

/// Reads a field in its place.
#[inline(never)]
pub(crate) fn decode_into<T: Decode>(field: &mut T, reader: &mut Reader<'_>) -> Result<(), Error> {
    *field = T::decode(reader)?;
    Ok(())
}

/// Reads a required field without a default.
#[inline(never)]
pub(crate) fn decode_some<T: Decode>(
    field: &mut Option<T>,
    reader: &mut Reader<'_>,
) -> Result<(), Error> {
    *field = Some(T::decode(reader)?);
    Ok(())
}

/// Reads the content of a variant, which is `present` or not.
pub(crate) fn decode_content<T: Decode>(
    reader: &mut Reader<'_>,
    present: bool,
) -> Result<T, Error> {
    if present {
        return T::decode(reader);
    }
    match T::absent() {
        Some(value) => Ok(value),
        None => T::decode(&mut Reader::empty()),
    }
}

/// Fails unless a variant that has content was written with it.
pub(crate) fn needs_content(present: bool) -> Result<(), Error> {
    if present {
        return Ok(());
    }
    Err(Error::invalid_type(
        Unexpected::UnitVariant,
        &"newtype variant",
    ))
}

impl Reader<'_> {
    /// A reader of a map without entries.
    pub(crate) fn empty() -> Self {
        Reader::new(&[0xa0])
    }

    fn map_head(&mut self) -> Result<Head, Error> {
        self.skip_tags()?;
        self.expect(5, "map")
    }

    /// Reads the head of an item of the major type `major`.
    fn expect(&mut self, major: u8, reading: &str) -> Result<Head, Error> {
        let initial = self.peek()?;
        if initial >> 5 != major {
            return Err(super::read::unexpected(initial, reading));
        }
        self.head()
    }

    fn enter(&mut self) -> Result<(), Error> {
        self.deepen()
    }

    fn leave(&mut self) {
        self.depth -= 1;
    }

    /// Reads a key and returns its index in `names`, where it is most likely
    /// at `next`: a map's writers keep its fields in order.
    fn key(&mut self, names: &[&str], next: usize) -> Result<Option<usize>, Error> {
        let initial = self.peek()?;
        let key = if matches!(initial, 0x60..=0x77) {
            self.pos += 1;
            self.take(u64::from(initial - 0x60))?
        } else {
            let head = self.expect(3, "key")?;
            if head.indefinite() {
                let key = self.chunks(3)?;
                return Ok(names.iter().position(|name| name.as_bytes() == key));
            }
            self.take(head.arg)?
        };
        if names.get(next).is_some_and(|name| name.as_bytes() == key) {
            return Ok(Some(next));
        }
        Ok(names.iter().position(|name| name.as_bytes() == key))
    }

    /// Reads one of `names`, an enum's, and returns its index.
    #[inline(never)]
    pub(crate) fn name(&mut self, names: &'static [&'static str]) -> Result<usize, Error> {
        self.skip_tags()?;
        let start = self.pos;
        match self.key(names, 0)? {
            Some(index) => Ok(index),
            None => {
                self.pos = start;
                Err(Error::unknown_variant(&String::decode(self)?, names))
            }
        }
    }

    /// Returns the index of the first of `keys` the map ahead has, leaving
    /// the reader at the map.
    #[inline(never)]
    pub(crate) fn first(&mut self, keys: &[&str]) -> Result<Option<usize>, Error> {
        self.skip_tags()?;
        let start = self.pos;
        let head = self.expect(5, "map")?;
        let found = self.find(&head, keys)?;
        self.pos = start;
        Ok(found.map(|(index, _)| index))
    }

    /// Finds the name under the key `tag` of the map ahead and returns its
    /// index in `names`, leaving the reader at the map.
    #[inline(never)]
    pub(crate) fn tag(
        &mut self,
        tag: &'static str,
        names: &'static [&'static str],
    ) -> Result<usize, Error> {
        self.skip_tags()?;
        let start = self.pos;
        let head = self.expect(5, "map")?;
        self.enter()?;
        let Some((_, (at, _))) = self.find(&head, &[tag])? else {
            return Err(Error::missing_field(tag));
        };
        self.pos = at;
        self.skip()?;
        let index = self.name(names)?;
        self.leave();
        self.pos = start;
        Ok(index)
    }

    /// Reads the name under the first of `keys` in the map ahead and goes to
    /// the value under one of the others. Returns the name's index in `names`, whether
    /// there is content, and the entries after it.
    #[inline(never)]
    pub(crate) fn content(
        &mut self,
        keys: &'static [&'static str],
        names: &'static [&'static str],
    ) -> Result<(usize, bool, Rest), Error> {
        let head = self.map_head()?;
        self.enter()?;
        let mut items = Items::new(self, &head);
        let mut index = None;
        let mut value = None;
        while items.advance()? {
            let reader = &mut *items.reader;
            let key = reader.key(keys, usize::from(index.is_some()))?;
            if key == Some(0) && index.is_none() {
                index = Some(reader.name(names)?);
                continue;
            }
            if key.is_some_and(|key| key > 0) && value.is_none() && reader.peek()? != UNDEFINED {
                if let Some(index) = index {
                    return Ok((index, true, Rest::Entries(items.left)));
                }
                value = Some(reader.pos);
            }
            reader.skip()?;
        }
        let Some(index) = index else {
            return Err(Error::missing_field(keys[0]));
        };
        let end = self.pos;
        if let Some(at) = value {
            self.pos = at;
        }
        Ok((index, value.is_some(), Rest::End(end)))
    }

    /// Reads the name of a variant written as a map of it to its content, or
    /// alone when it has none. Returns the name's index in `names`, whether
    /// there is content, and the entries after it.
    #[inline(never)]
    pub(crate) fn variant(
        &mut self,
        names: &'static [&'static str],
    ) -> Result<(usize, bool, Rest), Error> {
        self.skip_tags()?;
        if self.peek()? >> 5 == 3 {
            let index = self.name(names)?;
            self.enter()?;
            return Ok((index, false, Rest::Entries(Some(0))));
        }
        let head = self.expect(5, "enum")?;
        if !head.indefinite() && head.arg != 1 {
            return Err(malformed("an enum is not a map of one entry"));
        }
        self.enter()?;
        let mut items = Items::new(self, &head);
        items.advance()?;
        let left = items.left;
        Ok((self.name(names)?, true, Rest::Entries(left)))
    }

    /// Reads a field whose own fields are beside the others of the map ahead,
    /// leaving the reader at the map.
    pub(crate) fn flattened<T: Decode>(&mut self) -> Result<T, Error> {
        let start = self.pos;
        let value = T::decode(self)?;
        self.pos = start;
        Ok(value)
    }

    /// Passes the entries left of a map.
    #[inline(never)]
    pub(crate) fn finish(&mut self, rest: Rest) -> Result<(), Error> {
        match rest {
            Rest::End(end) => self.pos = end,
            Rest::Entries(left) => {
                let mut items = Items { reader: self, left };
                while items.advance()? {
                    items.reader.skip()?;
                    items.reader.skip()?;
                }
            }
        }
        self.leave();
        Ok(())
    }

    /// Reads a list, `item` reading each of its items.
    fn items(
        &mut self,
        item: &mut dyn FnMut(&mut Reader<'_>, usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.skip_tags()?;
        let head = self.expect(4, "list")?;
        self.enter()?;
        let mut items = Items::new(self, &head);
        while items.advance()? {
            let left = items.hint().unwrap_or_default();
            item(items.reader, left)?;
        }
        self.leave();
        Ok(())
    }
}

impl<T: Decode> Decode for Option<T> {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, Error> {
        if matches!(reader.peek()?, NULL | UNDEFINED) {
            reader.pos += 1;
            return Ok(None);
        }
        T::decode(reader).map(Some)
    }

    fn absent() -> Option<Self> {
        Some(None)
    }
}

impl<T: Decode> Decode for Box<T> {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, Error> {
        T::decode(reader).map(Box::new)
    }
}

impl<T: Decode> Decode for Vec<T> {
    #[inline(never)]
    fn decode(reader: &mut Reader<'_>) -> Result<Self, Error> {
        let mut list = Vec::new();
        reader.items(&mut |reader, left| {
            if list.is_empty() {
                // As serde does, so a length can't ask for much memory.
                list.reserve_exact((left + 1).min((1 << 20) / size_of::<T>().max(1)));
            }
            list.push(T::decode(reader)?);
            Ok(())
        })?;
        Ok(list)
    }
}

impl<T: Decode> Decode for BTreeMap<String, T> {
    #[inline(never)]
    fn decode(reader: &mut Reader<'_>) -> Result<Self, Error> {
        let head = reader.map_head()?;
        reader.enter()?;
        let mut items = Items::new(reader, &head);
        let mut map = BTreeMap::new();
        while items.advance()? {
            if items.reader.skip_undefined() {
                continue;
            }
            let key = String::decode(items.reader)?;
            map.insert(key, T::decode(items.reader)?);
        }
        items.reader.leave();
        Ok(map)
    }
}

impl<T: Decode, E: Decode> Decode for Result<T, E> {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, Error> {
        crate::result::Wire::decode(reader).map(Into::into)
    }
}

/// Reads types by their serde implementations, which read a value without
/// fields.
macro_rules! by_serde {
    ($($type:ty),*) => {$(
        impl Decode for $type {
            #[inline(never)]
            fn decode(reader: &mut Reader<'_>) -> Result<Self, Error> {
                serde::Deserialize::deserialize(reader)
            }
        }
    )*};
}

by_serde!(
    bool,
    u8,
    u16,
    u32,
    u64,
    i64,
    f64,
    String,
    Box<str>,
    crate::time::Timestamp,
    crate::time::Millis,
    crate::payload::Payload,
    crate::payload::EncodedValue,
    crate::value::Value,
    crate::queue::Marker,
    crate::world::Capabilities,
    crate::world::DeclaredCapabilities
);
