//! Reads the protocol's tagged enums, `{"type": "...", ...}`, as they come.
//!
//! serde's derive buffers a value to find its tag. An enum [`tagged!`]
//! defines asks its format for the tag first instead ([`FIRST`]), and reads
//! the variant from the input, as the protocol's CBOR reader does. Of other
//! formats, it buffers what comes before the tag.
//!
//! The core reads these enums. Those it only writes derive serde's.

use std::fmt;
use std::marker::PhantomData;

use serde::de::value::{MapDeserializer, SeqDeserializer, StringDeserializer};
use serde::de::{
    self, Deserialize, DeserializeSeed, Deserializer, EnumAccess, IgnoredAny, IntoDeserializer,
    MapAccess, SeqAccess, VariantAccess, Visitor,
};
use serde::forward_to_deserialize_any;

/// The name of a struct whose fields a format may give in another order: the
/// first of the listed fields it has, then the rest. A format that does
/// gives the map through `visit_newtype_struct`; others don't know the name
/// and give their map as it is.
pub(crate) const FIRST: &str = "$first";

/// Defines an enum written with its variant's name under a tag, beside the
/// variant's fields or, with a second key, beside its content under that
/// key. The tag is `type`, and the names in camel case, unless given. The
/// enum's own name is repeated as a literal for serde.
macro_rules! tagged {
    ($name:literal: $($item:tt)*) => {
        $crate::tagged::tagged! {
            $name (tag = "type") [rename_all = "camelCase", rename_all_fields = "camelCase"]:
            $($item)*
        }
    };
    (
        $name:literal (tag = $tag:literal $(, content = $content:literal)?) [$($names:tt)*]:
        $(#[$meta:meta])* pub enum $enum:ident { $($body:tt)* }
    ) => {
        #[derive(serde::Serialize, crate::cbor::Decode)]
        $(#[$meta])*
        #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
        #[serde(tag = $tag $(, content = $content)?, $($names)*)]
        pub enum $enum { $($body)* }

        const _: () = {
            // The variants as serde reads an enum tagged from outside, which
            // `Tagged` presents one as.
            #[allow(dead_code)]
            #[derive(serde::Deserialize)]
            #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
            #[serde(remote = $name, $($names)*)]
            enum Untagged { $($body)* }

            impl<'de> serde::Deserialize<'de> for $enum {
                fn deserialize<D: serde::Deserializer<'de>>(
                    deserializer: D,
                ) -> Result<Self, D::Error> {
                    #[allow(unused_mut, unused_assignments)]
                    let mut content = None;
                    $(content = Some($content);)?
                    Untagged::deserialize($crate::tagged::Tagged {
                        deserializer,
                        tag: &[$tag],
                        content,
                    })
                }
            }
        };
    };
}
pub(crate) use tagged;

/// Presents a map with a tag as an enum tagged from outside.
pub(crate) struct Tagged<D> {
    pub(crate) deserializer: D,
    /// The tag's key.
    pub(crate) tag: &'static [&'static str; 1],
    /// The key of the variant's content; `None` when its fields are beside
    /// the tag.
    pub(crate) content: Option<&'static str>,
}

impl<'de, D: Deserializer<'de>> Deserializer<'de> for Tagged<D> {
    type Error = D::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, D::Error> {
        self.deserialize_enum("", &[], visitor)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, D::Error> {
        let visitor = TagVisitor::<V, true> {
            visitor,
            tag: self.tag[0],
            content: self.content,
        };
        self.deserializer
            .deserialize_struct(FIRST, self.tag, visitor)
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple
        tuple_struct map struct identifier ignored_any
    }
}

/// Reads a map with a tag, buffering what comes before it if `BUFFER`.
struct TagVisitor<V, const BUFFER: bool> {
    visitor: V,
    tag: &'static str,
    content: Option<&'static str>,
}

impl<'de, V: Visitor<'de>, const BUFFER: bool> Visitor<'de> for TagVisitor<V, BUFFER> {
    type Value = V::Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.visitor.expecting(f)
    }

    fn visit_newtype_struct<D: Deserializer<'de>>(self, map: D) -> Result<V::Value, D::Error> {
        map.deserialize_map(TagVisitor::<V, false> {
            visitor: self.visitor,
            tag: self.tag,
            content: self.content,
        })
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<V::Value, A::Error> {
        let TagVisitor {
            visitor,
            tag,
            content,
        } = self;
        if !BUFFER {
            return match map.next_key_seed(KeyIs(tag))? {
                Some(Key::Is) => visitor.visit_enum(TaggedMap { map, content }),
                _ => Err(de::Error::missing_field(tag)),
            };
        }
        let mut before = Vec::new();
        loop {
            match map.next_key_seed(KeyIs(tag))? {
                Some(Key::Is) => break,
                Some(Key::Other(key)) => before.push((key, map.next_value()?)),
                None => return Err(de::Error::missing_field(tag)),
            }
        }
        visitor.visit_enum(TaggedMap {
            map: Resumed {
                before: before.into_iter(),
                value: None,
                map,
            },
            content,
        })
    }
}

/// A tagged map after its tag's key.
struct TaggedMap<M> {
    map: M,
    content: Option<&'static str>,
}

impl<'de, M: MapAccess<'de>> EnumAccess<'de> for TaggedMap<M> {
    type Error = M::Error;
    type Variant = Self;

    fn variant_seed<V: DeserializeSeed<'de>>(
        mut self,
        seed: V,
    ) -> Result<(V::Value, Self), M::Error> {
        let variant = self.map.next_value_seed(seed)?;
        Ok((variant, self))
    }
}

impl<'de, M: MapAccess<'de>> VariantAccess<'de> for TaggedMap<M> {
    type Error = M::Error;

    fn unit_variant(mut self) -> Result<(), M::Error> {
        while self.map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(())
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(
        mut self,
        seed: T,
    ) -> Result<T::Value, M::Error> {
        let Some(content) = self.content else {
            return seed.deserialize(Entries(self.map));
        };
        loop {
            match self.map.next_key_seed(KeyIs(content))? {
                Some(Key::Is) => break,
                Some(Key::Other(_)) => drop(self.map.next_value::<IgnoredAny>()?),
                None => return seed.deserialize(NoContent(PhantomData)),
            }
        }
        let value = self.map.next_value_seed(seed)?;
        self.unit_variant()?;
        Ok(value)
    }

    fn tuple_variant<V: Visitor<'de>>(self, _len: usize, visitor: V) -> Result<V::Value, M::Error> {
        Err(de::Error::invalid_type(de::Unexpected::Map, &visitor))
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, M::Error> {
        visitor.visit_map(self.map)
    }
}

/// The deserializer of the entries a map has left.
pub(crate) struct Entries<M>(pub(crate) M);

impl<'de, M: MapAccess<'de>> Deserializer<'de> for Entries<M> {
    type Error = M::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, M::Error> {
        visitor.visit_map(self.0)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, M::Error> {
        visitor.visit_newtype_struct(self)
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct seq tuple tuple_struct map
        struct enum identifier ignored_any
    }
}

/// The content of a variant written without any: a map without entries where
/// it has fields, and none otherwise.
struct NoContent<E>(PhantomData<E>);

impl<'de, E: de::Error> Deserializer<'de> for NoContent<E> {
    type Error = E;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        visitor.visit_unit()
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        visitor.visit_map(MapDeserializer::new(std::iter::empty::<((), ())>()))
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, E> {
        self.deserialize_map(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        visitor.visit_none()
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct newtype_struct seq tuple
        tuple_struct enum identifier ignored_any
    }
}

/// A map whose first entries were read already.
struct Resumed<A> {
    before: std::vec::IntoIter<(String, Buffered)>,
    value: Option<Buffered>,
    map: A,
}

impl<'de, A: MapAccess<'de>> MapAccess<'de> for Resumed<A> {
    type Error = A::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, A::Error> {
        match self.before.next() {
            Some((key, value)) => {
                self.value = Some(value);
                seed.deserialize(key.into_deserializer()).map(Some)
            }
            None => self.map.next_key_seed(seed),
        }
    }

    fn next_value_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<T::Value, A::Error> {
        match self.value.take() {
            Some(value) => seed.deserialize(value.into_deserializer()),
            None => self.map.next_value_seed(seed),
        }
    }

    fn size_hint(&self) -> Option<usize> {
        self.map.size_hint().map(|left| left + self.before.len())
    }
}

/// Reads a map's key, and whether it is the one named.
struct KeyIs(&'static str);

enum Key {
    Is,
    Other(String),
}

impl<'de> DeserializeSeed<'de> for KeyIs {
    type Value = Key;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Key, D::Error> {
        deserializer.deserialize_identifier(self)
    }
}

impl Visitor<'_> for KeyIs {
    type Value = Key;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a key")
    }

    fn visit_str<E: de::Error>(self, key: &str) -> Result<Key, E> {
        Ok(if key == self.0 {
            Key::Is
        } else {
            Key::Other(key.to_owned())
        })
    }

    fn visit_bytes<E: de::Error>(self, key: &[u8]) -> Result<Key, E> {
        match std::str::from_utf8(key) {
            Ok(key) => self.visit_str(key),
            Err(_) => Err(E::invalid_value(de::Unexpected::Bytes(key), &self)),
        }
    }
}

/// Any value, kept until its type is known.
#[derive(Clone, Debug)]
pub(crate) enum Buffered {
    None,
    Bool(bool),
    Unsigned(u64),
    Signed(i64),
    Float(f64),
    String(String),
    Bytes(Vec<u8>),
    Seq(Vec<Buffered>),
    Map(Vec<(String, Buffered)>),
}

impl Buffered {
    /// Reports whether the value is a map with a value for `key`.
    pub(crate) fn has(&self, key: &str) -> bool {
        matches!(self, Buffered::Map(entries)
            if entries.iter().any(|(name, value)| name == key && !matches!(value, Buffered::None)))
    }

    /// Reads the value as a `T`.
    pub(crate) fn read<T: de::DeserializeOwned, E: de::Error>(self) -> Result<T, E> {
        T::deserialize(self.into_deserializer())
    }
}

/// Presents a map whose first entry is the one asked for by [`FIRST`].
pub(crate) struct Ordered<M>(pub(crate) M);

impl<'de, M: MapAccess<'de>> Deserializer<'de> for Ordered<M> {
    type Error = M::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, M::Error> {
        visitor.visit_newtype_struct(Entries(self.0))
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple
        tuple_struct map struct enum identifier ignored_any
    }
}

impl<'de> Deserialize<'de> for Buffered {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(BufferVisitor)
    }
}

struct BufferVisitor;

impl<'de> Visitor<'de> for BufferVisitor {
    type Value = Buffered;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any value")
    }

    fn visit_none<E>(self) -> Result<Buffered, E> {
        Ok(Buffered::None)
    }

    fn visit_unit<E>(self) -> Result<Buffered, E> {
        Ok(Buffered::None)
    }

    fn visit_bool<E>(self, value: bool) -> Result<Buffered, E> {
        Ok(Buffered::Bool(value))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Buffered, E> {
        Ok(Buffered::Unsigned(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Buffered, E> {
        Ok(Buffered::Signed(value))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Buffered, E> {
        Ok(Buffered::Float(value))
    }

    fn visit_str<E>(self, value: &str) -> Result<Buffered, E> {
        Ok(Buffered::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Buffered, E> {
        Ok(Buffered::String(value))
    }

    fn visit_bytes<E>(self, value: &[u8]) -> Result<Buffered, E> {
        Ok(Buffered::Bytes(value.to_vec()))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Buffered, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element()? {
            items.push(item);
        }
        Ok(Buffered::Seq(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Buffered, A::Error> {
        let mut entries = Vec::new();
        while let Some(entry) = map.next_entry()? {
            entries.push(entry);
        }
        Ok(Buffered::Map(entries))
    }
}

impl<'de, E: de::Error> IntoDeserializer<'de, E> for Buffered {
    type Deserializer = BufferedDeserializer<E>;

    fn into_deserializer(self) -> BufferedDeserializer<E> {
        BufferedDeserializer(self, PhantomData)
    }
}

pub(crate) struct BufferedDeserializer<E>(Buffered, PhantomData<E>);

impl<'de, E: de::Error> Deserializer<'de> for BufferedDeserializer<E> {
    type Error = E;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        match self.0 {
            Buffered::None => visitor.visit_none(),
            Buffered::Bool(value) => visitor.visit_bool(value),
            Buffered::Unsigned(value) => visitor.visit_u64(value),
            Buffered::Signed(value) => visitor.visit_i64(value),
            Buffered::Float(value) => visitor.visit_f64(value),
            Buffered::String(value) => visitor.visit_string(value),
            Buffered::Bytes(value) => visitor.visit_byte_buf(value),
            Buffered::Seq(items) => visitor.visit_seq(SeqDeserializer::new(items.into_iter())),
            Buffered::Map(entries) => visitor.visit_map(MapDeserializer::new(entries.into_iter())),
        }
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        match self.0 {
            Buffered::None => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, E> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, E> {
        match self.0 {
            Buffered::String(variant) => {
                let variant: StringDeserializer<E> = variant.into_deserializer();
                variant.deserialize_enum(name, variants, visitor)
            }
            Buffered::Map(entries) => {
                let map = MapDeserializer::new(entries.into_iter());
                visitor.visit_enum(de::value::MapAccessDeserializer::new(map))
            }
            _ => self.deserialize_any(visitor),
        }
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct map struct
        identifier ignored_any
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{from_value, json};

    use crate::event::{CreateEventRequest, Event, EventKind};
    use crate::queue::QueuePayload;
    use crate::worker::{Answer, Command, StepOutcome};

    #[test]
    fn the_tag_is_read_wherever_it_is() {
        // serde_json reads text in the order it is in.
        for text in [
            r#"{"type":"stepDone","stepId":"s","outcome":{"type":"completed","output":"ZGV2bA=="},"codeStartedAt":5}"#,
            r#"{"stepId":"s","outcome":{"output":"ZGV2bA==","type":"completed"},"type":"stepDone","codeStartedAt":5}"#,
            r#"{"codeStartedAt":5,"outcome":{"output":"ZGV2bA==","type":"completed"},"stepId":"s","type":"stepDone"}"#,
        ] {
            let Answer::StepDone {
                step_id,
                outcome: StepOutcome::Completed { output },
                code_started_at,
                ..
            } = serde_json::from_str(text).unwrap()
            else {
                panic!("{text}")
            };
            assert_eq!(step_id.0, "s");
            assert_eq!(output.devalue(), Some(&b""[..]));
            assert_eq!(code_started_at.unwrap().0, 5);
        }
        // CBOR's tag is found too, with the keys in the order of their names.
        let mut bytes = Vec::new();
        let outcome = json!({"output": "ZGV2bA==", "type": "completed"});
        let answer =
            json!({"codeStartedAt": 5, "outcome": outcome, "stepId": "s", "type": "stepDone"});
        ciborium::into_writer(&answer, &mut bytes).unwrap();
        assert!(matches!(
            crate::cbor::from_slice(&bytes).unwrap(),
            Answer::StepDone {
                outcome: StepOutcome::Completed { .. },
                ..
            }
        ));
        assert!(ciborium::from_reader::<Answer, _>(bytes.as_slice()).is_ok());
        let error = |value| from_value::<Command>(value).unwrap_err().to_string();
        assert_eq!(error(json!({"stepName": "a"})), "missing field `type`");
        assert!(error(json!({"type": "nope"})).starts_with("unknown variant `nope`"));
        assert_eq!(error(json!({"type": "step"})), "missing field `stepName`");
    }

    #[test]
    fn an_events_data_is_read_wherever_it_is() {
        let whole = r#"{"eventType":"step_completed","runId":"r","eventId":"e","correlationId":"s","data":{"stepName":"a","result":"ZGV2bA==","ttfs":3},"createdAt":1,"specVersion":9}"#;
        let want: Event = serde_json::from_str(whole).unwrap();
        let EventKind::StepCompleted(data) = &want.kind else {
            panic!("{want:?}")
        };
        assert_eq!(
            (data.step_name.as_str(), data.telemetry.ttfs),
            ("a", Some(3))
        );
        for text in [
            r#"{"data":{"stepName":"a","result":"ZGV2bA==","ttfs":3},"runId":"r","eventType":"step_completed","eventId":"e","correlationId":"s","createdAt":1,"specVersion":9}"#,
            r#"{"runId":"r","eventId":"e","correlationId":"s","createdAt":1,"specVersion":9,"eventData":{"ttfs":3,"stepName":"a","result":"ZGV2bA=="},"eventType":"step_completed"}"#,
        ] {
            assert_eq!(serde_json::from_str::<Event>(text).unwrap(), want, "{text}");
        }
        let bytes = |value: serde_json::Value| {
            let mut bytes = Vec::new();
            ciborium::into_writer(&value, &mut bytes).unwrap();
            bytes
        };
        for data in ["data", "eventData"] {
            // serde_json's maps are in the order of their keys.
            let event = json!({
                "aa": [1], "runId": "r", "eventId": "e", "createdAt": 1, "correlationId": "s",
                "specVersion": 9, "eventType": "step_completed", "zz": {"a": 1},
                data: {"stepName": "a", "result": "ZGV2bA==", "ttfs": 3},
            });
            let event = bytes(event);
            assert_eq!(crate::cbor::from_slice::<Event>(&event).unwrap(), want);
            assert_eq!(
                ciborium::from_reader::<Event, _>(event.as_slice()).unwrap(),
                want
            );
        }
        // An event read without its payloads.
        let bare: CreateEventRequest =
            from_value(json!({"specVersion": 9, "eventType": "step_completed"})).unwrap();
        assert_eq!(bare.kind, EventKind::StepCompleted(Default::default()));
        let error = |value| {
            from_value::<CreateEventRequest>(value)
                .unwrap_err()
                .to_string()
        };
        assert_eq!(
            error(json!({"specVersion": 9})),
            "missing field `eventType`"
        );
        assert!(
            error(json!({"eventType": "nope", "specVersion": 9}))
                .starts_with("unknown variant `nope`")
        );
        assert_eq!(
            error(json!({"eventType": "run_cancelled"})),
            "missing field `specVersion`"
        );
    }

    #[test]
    fn a_queued_message_is_told_by_its_fields() {
        let read = |value: serde_json::Value| {
            let mut bytes = Vec::new();
            ciborium::into_writer(&value, &mut bytes).unwrap();
            let read: QueuePayload = crate::cbor::from_slice(&bytes).unwrap();
            // ciborium gives a message as it is.
            assert_eq!(
                ciborium::from_reader::<QueuePayload, _>(bytes.as_slice()).unwrap(),
                read
            );
            assert_eq!(from_value::<QueuePayload>(value).unwrap(), read);
            read
        };
        for value in [json!({"runId": "r"}), json!({"attempt": 1, "runId": "r"})] {
            assert_eq!(read(value).invoke().unwrap().run_id.0, "r");
        }
        let tick = json!({"__lockTick": true, "id": "q:db", "deploymentId": "d"});
        assert!(matches!(read(tick), QueuePayload::LockTick(_)));
        // A health check may name a run.
        let check = json!({"runId": "r", "__healthCheck": true, "correlationId": "c"});
        assert!(matches!(read(check), QueuePayload::HealthCheck(_)));
    }
}
