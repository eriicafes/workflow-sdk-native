//! The protocol's CBOR, with times as CBOR times: written by serde over
//! `cbor4ii`, and read in one pass by a reader of its own.
//!
//! [`to_writer`] writes each [`Timestamp`] as a tag 1 time, epoch seconds,
//! as `cbor-x` writes a JavaScript `Date`. [`from_slice`] reads tag 1 times
//! and tag 0 RFC 3339 times, as `cbor-x` and World Remote write them,
//! wherever a [`Timestamp`] is read. Everything else is plain serde CBOR.

#[cfg(feature = "cbor")]
use std::io;

#[cfg(feature = "cbor")]
use serde::Serialize;

#[cfg(feature = "cbor")]
use crate::time;

mod decode;
mod read;

pub use decode::Decode;
pub(crate) use decode::{
    ReadFields, Shape, decode_content, decode_into, decode_some, needs_content, read_map,
};
pub use read::{Error, Reader};
pub(crate) use workflow_sdk_rs_protocol_macros::Decode;

#[cfg(doc)]
use crate::time::Timestamp;

/// Writes `value` to `writer`, with its times as tag 1 times.
#[cfg(feature = "cbor")]
pub fn to_writer<W: io::Write, T: Serialize>(
    writer: W,
    value: &T,
) -> Result<(), cbor4ii::serde::EncodeError<io::Error>> {
    time::date_tags(|| cbor4ii::serde::to_writer(DateTags(writer), value))
}

/// Reads a `T` from `input`, taking tag 1 and tag 0 times as the
/// [`Timestamp`]s they are.
pub fn from_slice<T: Decode>(input: &[u8]) -> Result<T, Error> {
    let mut reader = read::Reader::new(input);
    let value = T::decode(&mut reader)?;
    reader.end()?;
    Ok(value)
}

/// A writer that writes tag 1 before each time: `cbor4ii` writes each scalar
/// in one write, and a [`Timestamp`] reports when it is the next one.
#[cfg(feature = "cbor")]
struct DateTags<W>(W);

#[cfg(feature = "cbor")]
impl<W: io::Write> io::Write for DateTags<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.write_all(buf)?;
        Ok(buf.len())
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        if time::take_date_tag() {
            self.0.write_all(&[0xc1])?;
        }
        self.0.write_all(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

#[cfg(all(test, feature = "cbor"))]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::json;

    use super::{from_slice, to_writer};
    use crate::event::Event;
    use crate::time::Timestamp;
    use crate::value::Value;

    fn written(value: &Timestamp) -> Vec<u8> {
        let mut out = Vec::new();
        to_writer(&mut out, value).unwrap();
        out
    }

    #[test]
    fn times_are_tag_1_seconds() {
        // Whole seconds are an integer, others a float.
        assert_eq!(written(&Timestamp(1_000)), [0xc1, 0x01]);
        assert_eq!(written(&Timestamp(1_500))[..2], [0xc1, 0xfb]);
        for ms in [0, 1_000, 1_500, -2_250, 1_767_225_600_123] {
            assert_eq!(
                from_slice::<Timestamp>(&written(&Timestamp(ms))).unwrap(),
                Timestamp(ms)
            );
        }
    }

    #[test]
    fn times_are_read_in_every_form() {
        // Milliseconds, a tag 1 integer, and tag 0 and plain RFC 3339 text.
        assert_eq!(
            from_slice::<Timestamp>(&[0x19, 0x03, 0xe8]).unwrap(),
            Timestamp(1_000)
        );
        assert_eq!(
            from_slice::<Timestamp>(&[0xc1, 0x02]).unwrap(),
            Timestamp(2_000)
        );
        let text = b"1970-01-01T00:00:03.004Z";
        let mut tagged = vec![0xc0, 0x78, text.len() as u8];
        tagged.extend_from_slice(text);
        assert_eq!(from_slice::<Timestamp>(&tagged).unwrap(), Timestamp(3_004));
        assert_eq!(
            from_slice::<Timestamp>(&tagged[1..]).unwrap(),
            Timestamp(3_004)
        );
    }

    #[test]
    fn undefined_is_left_out() {
        // {"a": undefined, "b": [undefined, 1], "c": undefined}
        let input = b"\xa3aa\xf7ab\x82\xf7\x01ac\xf7";
        let read: BTreeMap<String, Vec<Option<u8>>> = from_slice(input).unwrap();
        assert_eq!(read, [("b".to_owned(), vec![None, Some(1)])].into());
        // The same in a map and list of indefinite length.
        let input = b"\xbfaa\xf7ab\x9f\xf7\x01\xffac\xf7\xff";
        assert_eq!(
            from_slice::<BTreeMap<String, Vec<Option<u8>>>>(input).unwrap(),
            read
        );
    }

    #[test]
    fn every_item_is_read() {
        let read = |input: &[u8]| from_slice::<Value>(input).unwrap();
        for (input, want) in [
            (&b"\x18\xff"[..], Value::Integer(255)),
            (
                b"\x3b\x7f\xff\xff\xff\xff\xff\xff\xff",
                Value::Integer(i64::MIN),
            ),
            (b"\xf9\x3e\x00", Value::Float(1.5)),
            (b"\xfa\x3f\xc0\x00\x00", Value::Float(1.5)),
            (b"\xf5", Value::Bool(true)),
            (b"\xf6", Value::Null),
            (b"\x7faaab\xff", Value::String("ab".into())),
            // A tag of no time is skipped.
            (b"\xd8\x40\x01", Value::Integer(1)),
        ] {
            assert_eq!(read(input), want, "{input:x?}");
        }
    }

    #[test]
    fn malformed_input_is_refused() {
        let error = |input: &[u8]| from_slice::<Value>(input).unwrap_err().to_string();
        let deep = [vec![0x81; 257], vec![1]].concat();
        for (input, want) in [
            (&b""[..], "not valid CBOR: the input ends early"),
            (b"\x19\x01", "not valid CBOR: the input ends early"),
            (b"\x82\x01", "not valid CBOR: the input ends early"),
            (b"\x9f\x01", "not valid CBOR: the input ends early"),
            (
                b"\x63ab",
                "not valid CBOR: a length is longer than the input",
            ),
            (
                b"\x7b\xff\xff\xff\xff\xff\xff\xff\xff",
                "not valid CBOR: a length is longer than the input",
            ),
            (b"\x61\xff", "not valid CBOR: a text string is not UTF-8"),
            (b"\x01\x01", "not valid CBOR: more follows the message"),
            (
                b"\xff",
                "not valid CBOR: unexpected initial byte 0xff (reading item)",
            ),
            (
                b"\x1c",
                "not valid CBOR: unexpected initial byte 0x1c (reading item)",
            ),
            (b"\xc1\xf9\x7c\x00", "not valid CBOR: a time is not finite"),
            (&deep, "not valid CBOR: the input nests too deep"),
        ] {
            assert_eq!(error(input), want, "{input:x?}");
        }
        assert!(from_slice::<Value>(&deep[1..]).is_ok());
    }

    /// Reads the input, checking that serde reads the same.
    fn read_as_serde<T>(input: &[(&str, serde_json::Value)]) -> Result<T, String>
    where
        T: super::Decode + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug,
    {
        let mut bytes = vec![0xa0 | input.len() as u8];
        for (key, value) in input {
            to_writer(&mut bytes, key).unwrap();
            to_writer(&mut bytes, value).unwrap();
        }
        let read = from_slice::<T>(&bytes).map_err(|error| error.to_string());
        let serde = T::deserialize(&mut super::Reader::new(&bytes));
        assert_eq!(read, serde.map_err(|error| error.to_string()), "{input:?}");
        read
    }

    #[test]
    fn types_are_read_as_serde_reads_them() {
        let entries = [
            ("runId", json!("wrun_1")),
            ("eventId", json!("evnt_1")),
            ("eventType", json!("step_started")),
            ("data", json!({"attempt": 2})),
            ("correlationId", json!("step_1")),
            ("createdAt", json!(1_000)),
            ("specVersion", json!(3)),
        ];
        let event = read_as_serde::<Event>(&entries).unwrap();
        // In any order, with the data under its other name and before the type.
        let mut other = entries.clone();
        other[3].0 = "eventData";
        other.reverse();
        assert_eq!(read_as_serde::<Event>(&other).unwrap(), event);
        let extra = [&entries[..], &[("unknown", json!([{"a": 1}]))]].concat();
        assert_eq!(read_as_serde::<Event>(&extra).unwrap(), event);

        for at in 0..entries.len() {
            let mut fewer = entries.to_vec();
            fewer.remove(at);
            let _ = read_as_serde::<Event>(&fewer);
        }
        let error =
            |input: &[(&str, serde_json::Value)]| read_as_serde::<Event>(input).unwrap_err();
        assert_eq!(error(&entries[1..]), "missing field `runId`");
        let twice = [&entries[..], &entries[..1]].concat();
        assert_eq!(error(&twice), "duplicate field `runId`");
        let mut unknown = entries.clone();
        unknown[2].1 = json!("no_type");
        assert!(error(&unknown).starts_with("unknown variant `no_type`"));
    }

    #[test]
    fn no_input_panics() {
        // Every prefix of a message, and the message with each byte changed.
        let mut message = Vec::new();
        let value = [
            (
                "a".to_owned(),
                Value::Array(vec![Value::Integer(-70_000), Value::Float(0.5)]),
            ),
            ("text".to_owned(), Value::String("x".repeat(30))),
        ]
        .into_iter()
        .collect::<BTreeMap<_, _>>();
        let value = Value::Object(value);
        to_writer(&mut message, &value).unwrap();
        assert_eq!(from_slice::<Value>(&message).unwrap(), value);
        for end in 0..message.len() {
            assert!(from_slice::<Value>(&message[..end]).is_err());
        }
        for at in 0..message.len() {
            for byte in 0..=255 {
                let mut changed = message.clone();
                changed[at] = byte;
                let _ = from_slice::<Value>(&changed);
            }
        }
    }
}
