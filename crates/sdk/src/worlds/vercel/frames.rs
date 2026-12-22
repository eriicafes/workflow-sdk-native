//! The event frames of the `/v4` and `/v5` events routes: each a meta map
//! and a body, each prefixed with its length.

use ciborium::value::Value;

use crate::wire::cbor_x::{Map, decode, encode_map};

/// The content type of a stream of event frames.
pub(crate) const FRAMES_CONTENT_TYPE: &str = "application/vnd.workflow.v4-frames";

/// Encodes one frame: its meta's length, the meta, the body's length and
/// the body.
pub(crate) fn frame(meta: &Map, body: &[u8], out: &mut Vec<u8>) {
    let mut encoded = Vec::new();
    encode_map(meta, &mut encoded);
    out.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
    out.extend_from_slice(&encoded);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(body);
}

/// A decoded frame.
pub(crate) struct Frame {
    /// The meta map.
    pub(crate) meta: Value,
    /// The raw body.
    pub(crate) body: Vec<u8>,
}

/// How a frame stream ended.
pub(crate) enum Frames {
    /// Every frame, ending at a frame boundary.
    Whole(Vec<Frame>),
    /// The frames before a frame the stream cut off.
    Cut(Vec<Frame>),
}

/// Splits a body into frames. A meta that is not CBOR fails.
pub(crate) fn frames(mut body: &[u8]) -> Result<Frames, String> {
    let mut out = Vec::new();
    while !body.is_empty() {
        let Some((meta, rest)) = chunk(body) else {
            return Ok(Frames::Cut(out));
        };
        let Some((payload, rest)) = chunk(rest) else {
            return Ok(Frames::Cut(out));
        };
        let meta = decode(meta)?;
        if !matches!(meta, Value::Map(_)) {
            return Err("frame meta is not a map".into());
        }
        out.push(Frame {
            meta,
            body: payload.to_vec(),
        });
        body = rest;
    }
    Ok(Frames::Whole(out))
}

/// The bytes a length prefix covers, and the rest.
fn chunk(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let length = u32::from_be_bytes(bytes.get(..4)?.try_into().ok()?) as usize;
    let rest = &bytes[4..];
    (rest.len() >= length).then(|| rest.split_at(length))
}
