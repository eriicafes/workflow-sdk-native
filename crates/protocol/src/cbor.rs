//! The protocol's CBOR: serde over `cbor4ii`, with times as CBOR times.
//!
//! [`to_writer`] writes each [`Timestamp`] as a tag 1 time, epoch seconds,
//! as `cbor-x` writes a JavaScript `Date`. [`from_slice`] reads tag 1 times
//! and tag 0 RFC 3339 times, as `cbor-x` and World Remote write them,
//! wherever a [`Timestamp`] is read. Everything else is plain serde CBOR.

use std::borrow::Cow;
use std::io;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::time;

#[cfg(doc)]
use crate::time::Timestamp;

/// The deepest a message nests, as `cbor4ii`'s deserializer allows.
const MAX_DEPTH: usize = 256;

/// Writes `value` to `writer`, with its times as tag 1 times.
pub fn to_writer<W: io::Write, T: Serialize>(
    writer: W,
    value: &T,
) -> Result<(), cbor4ii::serde::EncodeError<io::Error>> {
    time::date_tags(|| cbor4ii::serde::to_writer(DateTags(writer), value))
}

/// Reads a `T` from `input`, taking tag 1 and tag 0 times as the
/// [`Timestamp`]s they are.
pub fn from_slice<T: DeserializeOwned>(
    input: &[u8],
) -> Result<T, cbor4ii::serde::DecodeError<std::convert::Infallible>> {
    match untag(input) {
        Ok(input) => cbor4ii::serde::from_slice(&input),
        // Malformed input fails as `cbor4ii` describes it.
        Err(()) => cbor4ii::serde::from_slice(input),
    }
}

/// A writer that writes tag 1 before each time: `cbor4ii` writes each scalar
/// in one write, and a [`Timestamp`] reports when it is the next one.
struct DateTags<W>(W);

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

/// Rewrites `input`'s times as serde reads them: a tag 1 time as an integer
/// of Unix milliseconds, and a tag 0 time as its text. It copies the input
/// only when it holds a time. It fails on malformed input.
fn untag(input: &[u8]) -> Result<Cow<'_, [u8]>, ()> {
    let mut walk = Walk {
        input,
        pos: 0,
        copied: 0,
        out: None,
    };
    walk.item(0)?;
    if walk.pos != input.len() {
        return Err(());
    }
    Ok(match walk.out {
        None => Cow::Borrowed(input),
        Some(mut out) => {
            out.extend_from_slice(&input[walk.copied..]);
            Cow::Owned(out)
        }
    })
}

struct Walk<'a> {
    input: &'a [u8],
    pos: usize,
    /// How much of the input is in `out`.
    copied: usize,
    /// The rewritten input, from the first time on.
    out: Option<Vec<u8>>,
}

impl Walk<'_> {
    /// Reads an item's head: its major type, its argument, and whether its
    /// length is indefinite.
    fn head(&mut self) -> Result<(u8, u64, bool), ()> {
        let initial = *self.input.get(self.pos).ok_or(())?;
        self.pos += 1;
        let (major, info) = (initial >> 5, initial & 0x1f);
        let size = match info {
            0..=23 => return Ok((major, info.into(), false)),
            24 => 1,
            25 => 2,
            26 => 4,
            27 => 8,
            31 => return Ok((major, 0, true)),
            _ => return Err(()),
        };
        let bytes = self.input.get(self.pos..self.pos + size).ok_or(())?;
        self.pos += size;
        Ok((
            major,
            bytes.iter().fold(0, |n, b| n << 8 | u64::from(*b)),
            false,
        ))
    }

    fn item(&mut self, depth: usize) -> Result<(), ()> {
        if depth > MAX_DEPTH {
            return Err(());
        }
        let start = self.pos;
        let (major, arg, indefinite) = self.head()?;
        match major {
            0 | 1 => Ok(()),
            2 | 3 if indefinite => self.until_break(depth),
            2 | 3 => {
                let end = usize::try_from(arg)
                    .ok()
                    .and_then(|n| self.pos.checked_add(n));
                match end {
                    Some(end) if end <= self.input.len() => {
                        self.pos = end;
                        Ok(())
                    }
                    _ => Err(()),
                }
            }
            4 | 5 if indefinite => self.until_break(depth),
            4 | 5 => {
                let items = if major == 5 {
                    arg.saturating_mul(2)
                } else {
                    arg
                };
                for _ in 0..items {
                    self.item(depth + 1)?;
                }
                Ok(())
            }
            6 if arg == 0 => {
                // A tag 0 time is read as its text.
                self.skip_to(start, self.pos);
                self.item(depth + 1)
            }
            6 if arg == 1 => self.date(start, depth),
            6 => self.item(depth + 1),
            7 if indefinite => Err(()),
            _ => Ok(()),
        }
    }

    /// Reads the items of an indefinite-length item up to its break.
    fn until_break(&mut self, depth: usize) -> Result<(), ()> {
        loop {
            match self.input.get(self.pos) {
                Some(0xff) => {
                    self.pos += 1;
                    return Ok(());
                }
                Some(_) => self.item(depth + 1)?,
                None => return Err(()),
            }
        }
    }

    /// Rewrites the tag 1 time whose tag starts at `start` as Unix
    /// milliseconds.
    fn date(&mut self, start: usize, depth: usize) -> Result<(), ()> {
        let value = self.pos;
        let (major, arg, _) = self.head()?;
        let millis = match major {
            0 => i128::from(arg) * 1000,
            1 => (-1 - i128::from(arg)) * 1000,
            7 => {
                let bytes = &self.input[value + 1..self.pos];
                let seconds = match bytes.len() {
                    2 => half(arg as u16),
                    4 => f64::from(f32::from_bits(arg as u32)),
                    8 => f64::from_bits(arg),
                    _ => return Err(()),
                };
                if !seconds.is_finite() {
                    return Err(());
                }
                (seconds * 1000.0).round() as i128
            }
            _ => {
                // Any other item under tag 1 is left for serde to refuse.
                self.pos = value;
                return self.item(depth + 1);
            }
        };
        let millis = i64::try_from(millis).map_err(|_| ())?;
        self.skip_to(start, self.pos);
        let out = self.out.as_mut().expect("skip_to starts the output");
        let (major, n) = if millis < 0 {
            (1, (-1 - millis) as u64)
        } else {
            (0, millis as u64)
        };
        integer(out, major, n);
        Ok(())
    }

    /// Copies the input up to `from` into the output and skips it to `to`.
    fn skip_to(&mut self, from: usize, to: usize) {
        let out = self
            .out
            .get_or_insert_with(|| Vec::with_capacity(self.input.len()));
        out.extend_from_slice(&self.input[self.copied..from]);
        self.copied = to;
    }
}

/// Writes an integer's head with the shortest argument, as `cbor4ii` writes
/// one.
fn integer(out: &mut Vec<u8>, major: u8, n: u64) {
    let major = major << 5;
    match n {
        0..=23 => out.push(major | n as u8),
        24..=0xff => out.extend_from_slice(&[major | 24, n as u8]),
        0x100..=0xffff => {
            out.push(major | 25);
            out.extend_from_slice(&(n as u16).to_be_bytes());
        }
        0x1_0000..=0xffff_ffff => {
            out.push(major | 26);
            out.extend_from_slice(&(n as u32).to_be_bytes());
        }
        _ => {
            out.push(major | 27);
            out.extend_from_slice(&n.to_be_bytes());
        }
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

#[cfg(test)]
mod tests {
    use super::{from_slice, to_writer};
    use crate::time::Timestamp;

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
}
