//! Values as the state rules see them: shared by value.
//!
//! The Workflow SDK finds what a frozen value shares with the versions it
//! knows by object identity. The core has no objects, only the values hosts
//! encode, so it keeps every value it reads in an arena where equal values
//! are one entry: two values are the same value exactly when their ids are
//! equal. A value made from a known version by changing some of it holds
//! the version's unchanged parts as the same entries, as an immer draft
//! holds the same objects.

use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine;

use super::text::{Primitive, Str, js_number, json_string_len, utf16_eq};

/// A value's id in its [`Arena`].
pub(crate) type Id = u32;

/// The deepest a value may nest and still be tracked, as the Workflow SDK's
/// `MAX_DEPTH`.
pub(crate) const MAX_DEPTH: u32 = 256;

/// A value.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Value {
    Undefined,
    Primitive(Primitive),
    /// An array; `None` is a hole.
    Array(Arc<[Option<Id>]>),
    /// A plain object, in JavaScript's key order.
    Object {
        null_proto: bool,
        entries: Arc<[(Str, Id)]>,
    },
    /// A value devalue writes as a typed item: a `Date`, `Map`, `Set`, typed
    /// array or `ArrayBuffer`, or one tracked state may not hold.
    Typed {
        tag: Str,
        parts: Arc<[Leaf]>,
    },
}

/// One part of a typed value.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Leaf {
    Value(Id),
    String(Str),
    Number(u64),
}

/// What `JSON.stringify` makes of a value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Json {
    /// Nothing: `undefined`, which an object leaves out.
    Undefined,
    /// Text this many UTF-16 code units long.
    Len(u64),
    /// It throws, as on a `BigInt`.
    Throws,
}

/// What the arena knows of a value.
#[derive(Clone, Copy, Debug)]
struct Facts {
    /// A plain object or array holding only what tracked state may hold:
    /// the Workflow SDK's `isFrozenState` for a value that is frozen.
    state: bool,
    /// Tracked state may hold it: a primitive, a `Date`, `Map`, `Set`, byte
    /// view or `ArrayBuffer` holding only such values, or state.
    allowed: bool,
    /// How deep the value nests.
    height: u32,
}

/// Values, each held once.
#[derive(Default)]
pub(crate) struct Arena {
    values: Vec<Value>,
    facts: Vec<Facts>,
    json: Vec<Option<Json>>,
    ids: HashMap<Value, Id>,
}

impl Arena {
    /// Holds a value, returning its id.
    pub(crate) fn intern(&mut self, value: Value) -> Id {
        if let Some(&id) = self.ids.get(&value) {
            return id;
        }
        let facts = self.facts_of(&value);
        let id = self.values.len() as Id;
        self.values.push(value.clone());
        self.facts.push(facts);
        self.json.push(None);
        self.ids.insert(value, id);
        id
    }

    pub(crate) fn get(&self, id: Id) -> &Value {
        &self.values[id as usize]
    }

    pub(crate) fn undefined(&mut self) -> Id {
        self.intern(Value::Undefined)
    }

    pub(crate) fn string(&mut self, s: Str) -> Id {
        self.intern(Value::Primitive(Primitive::String(s)))
    }

    /// Whether the value is tracked state: a plain object or array holding
    /// only what state may hold.
    pub(crate) fn is_state(&self, id: Id) -> bool {
        self.facts[id as usize].state
    }

    /// Whether the value is an object: anything but a primitive.
    pub(crate) fn is_object(&self, id: Id) -> bool {
        !matches!(self.get(id), Value::Undefined | Value::Primitive(_))
    }

    /// Whether the value is a `Date`, `Map`, `Set`, byte view or
    /// `ArrayBuffer`: values the Workflow SDK trusts not to change and
    /// compares and replaces whole.
    pub(crate) fn is_trusted_leaf(&self, id: Id) -> bool {
        match self.get(id) {
            Value::Typed { tag, .. } => trusted_tag(tag),
            _ => false,
        }
    }

    /// The values a value holds, in the order the Workflow SDK walks them:
    /// array items (holes skipped) and object values; a trusted leaf's
    /// contents when `leaves` is set.
    pub(crate) fn children(&self, id: Id, leaves: bool) -> Vec<Id> {
        match self.get(id) {
            Value::Array(items) => items.iter().flatten().copied().collect(),
            Value::Object { entries, .. } => entries.iter().map(|(_, v)| *v).collect(),
            Value::Typed { parts, .. } if leaves => parts
                .iter()
                .filter_map(|part| match part {
                    Leaf::Value(id) => Some(*id),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        }
    }

    /// What `JSON.stringify` writes for the value.
    pub(crate) fn json(&mut self, id: Id) -> Json {
        if let Some(json) = self.json[id as usize] {
            return json;
        }
        let json = self.compute_json(id);
        self.json[id as usize] = Some(json);
        json
    }

    fn compute_json(&mut self, id: Id) -> Json {
        match self.get(id).clone() {
            Value::Undefined => Json::Undefined,
            Value::Primitive(primitive) => match primitive {
                Primitive::Null => Json::Len(4),
                Primitive::Bool(b) => Json::Len(if b { 4 } else { 5 }),
                Primitive::Number(bits) => Json::Len(number_json_len(f64::from_bits(bits))),
                Primitive::String(s) => Json::Len(json_string_len(&s)),
                Primitive::BigInt(_) => Json::Throws,
            },
            Value::Array(items) => {
                let mut len = 2 + items.len().saturating_sub(1) as u64;
                for item in items.iter() {
                    len += match item.map(|id| self.json(id)) {
                        Some(Json::Throws) => return Json::Throws,
                        Some(Json::Len(n)) => n,
                        _ => 4,
                    };
                }
                Json::Len(len)
            }
            Value::Object { entries, .. } => {
                let mut len = 2;
                let mut written = 0;
                for (key, value) in entries.iter() {
                    match self.json(*value) {
                        Json::Throws => return Json::Throws,
                        Json::Undefined => {}
                        Json::Len(n) => {
                            len += json_string_len(key) + 1 + n;
                            written += 1;
                        }
                    }
                }
                Json::Len(len + written.max(1) - 1)
            }
            Value::Typed { tag, parts } => self.typed_json(&tag, &parts),
        }
    }

    /// `JSON.stringify` of a typed value: a `Date`'s ISO string, a typed
    /// array's elements by index, `{}` for the rest of what state may hold.
    fn typed_json(&mut self, tag: &[u16], parts: &[Leaf]) -> Json {
        let tag = String::from_utf16_lossy(tag);
        match tag.as_str() {
            "Date" => match parts.first() {
                Some(Leaf::String(iso)) => Json::Len(json_string_len(iso)),
                _ => Json::Len(4),
            },
            "Int8Array" | "Uint8Array" | "Uint8ClampedArray" | "Int16Array" | "Uint16Array"
            | "Float16Array" | "Int32Array" | "Uint32Array" | "Float32Array" | "Float64Array"
            | "BigInt64Array" | "BigUint64Array" => {
                let Some(elements) = self.typed_elements(&tag, parts) else {
                    return Json::Len(2);
                };
                let elements = match elements {
                    Ok(elements) => elements,
                    Err(()) => return Json::Throws,
                };
                let mut len = 2;
                for (index, element) in elements.iter().enumerate() {
                    if index > 0 {
                        len += 1;
                    }
                    len += index.to_string().len() as u64 + 3 + number_json_len(*element);
                }
                Json::Len(len)
            }
            _ => Json::Len(2),
        }
    }

    /// A typed array's elements as numbers, or `Err` for 64-bit integers,
    /// which `JSON.stringify` refuses; `None` when its buffer can't be read.
    fn typed_elements(&self, tag: &str, parts: &[Leaf]) -> Option<Result<Vec<f64>, ()>> {
        let Some(Leaf::Value(buffer)) = parts.first() else {
            return None;
        };
        let Value::Typed {
            tag: buffer_tag,
            parts: buffer_parts,
        } = self.get(*buffer)
        else {
            return None;
        };
        if !utf16_eq(buffer_tag, "ArrayBuffer") {
            return None;
        }
        let Some(Leaf::String(base64)) = buffer_parts.first() else {
            return None;
        };
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(String::from_utf16_lossy(base64))
            .ok()?;
        let size = match tag {
            "Int8Array" | "Uint8Array" | "Uint8ClampedArray" => 1,
            "Int16Array" | "Uint16Array" | "Float16Array" => 2,
            "Int32Array" | "Uint32Array" | "Float32Array" => 4,
            _ => 8,
        };
        let number = |part: Option<&Leaf>| match part {
            Some(Leaf::Number(bits)) => Some(f64::from_bits(*bits) as usize),
            _ => None,
        };
        let offset = number(parts.get(1)).unwrap_or(0);
        let length = number(parts.get(2)).unwrap_or((bytes.len().saturating_sub(offset)) / size);
        let bytes = bytes.get(offset..offset + length * size)?;
        if matches!(tag, "BigInt64Array" | "BigUint64Array") {
            return Some(if length == 0 { Ok(Vec::new()) } else { Err(()) });
        }
        Some(Ok(bytes
            .chunks_exact(size)
            .map(|b| match tag {
                "Int8Array" => f64::from(b[0] as i8),
                "Uint8Array" | "Uint8ClampedArray" => f64::from(b[0]),
                "Int16Array" => f64::from(i16::from_le_bytes([b[0], b[1]])),
                "Uint16Array" => f64::from(u16::from_le_bytes([b[0], b[1]])),
                "Float16Array" => f16_to_f64(u16::from_le_bytes([b[0], b[1]])),
                "Int32Array" => f64::from(i32::from_le_bytes([b[0], b[1], b[2], b[3]])),
                "Uint32Array" => f64::from(u32::from_le_bytes([b[0], b[1], b[2], b[3]])),
                "Float32Array" => f64::from(f32::from_le_bytes([b[0], b[1], b[2], b[3]])),
                _ => f64::from_le_bytes(b.try_into().expect("eight bytes")),
            })
            .collect()))
    }

    fn facts_of(&self, value: &Value) -> Facts {
        let child = |id: &Id| self.facts[*id as usize];
        match value {
            Value::Undefined | Value::Primitive(_) => Facts {
                state: false,
                allowed: true,
                height: 0,
            },
            Value::Array(items) => {
                let children: Vec<Facts> = items.iter().flatten().map(child).collect();
                container(&children)
            }
            Value::Object { entries, .. } => {
                let children: Vec<Facts> = entries.iter().map(|(_, id)| child(id)).collect();
                container(&children)
            }
            Value::Typed { tag, parts } => {
                let children: Vec<Facts> = parts
                    .iter()
                    .filter_map(|part| match part {
                        Leaf::Value(id) => Some(child(id)),
                        _ => None,
                    })
                    .collect();
                let height = children.iter().map(|f| f.height + 1).max().unwrap_or(0);
                Facts {
                    state: false,
                    allowed: trusted_tag(tag)
                        && height <= MAX_DEPTH
                        && children.iter().all(|f| f.allowed),
                    height,
                }
            }
        }
    }
}

fn container(children: &[Facts]) -> Facts {
    let height = children.iter().map(|f| f.height + 1).max().unwrap_or(0);
    let state = height <= MAX_DEPTH && children.iter().all(|f| f.allowed);
    Facts {
        state,
        allowed: state,
        height,
    }
}

/// Whether a typed value's tag is one the Workflow SDK trusts inside state.
pub(crate) fn trusted_tag(tag: &[u16]) -> bool {
    matches!(
        String::from_utf16_lossy(tag).as_str(),
        "Date"
            | "Map"
            | "Set"
            | "ArrayBuffer"
            | "DataView"
            | "Int8Array"
            | "Uint8Array"
            | "Uint8ClampedArray"
            | "Int16Array"
            | "Uint16Array"
            | "Float16Array"
            | "Int32Array"
            | "Uint32Array"
            | "Float32Array"
            | "Float64Array"
            | "BigInt64Array"
            | "BigUint64Array"
    )
}

/// How long `JSON.stringify` writes a number.
pub(crate) fn number_json_len(n: f64) -> u64 {
    if n.is_finite() {
        js_number(n).len() as u64
    } else {
        4
    }
}

fn f16_to_f64(bits: u16) -> f64 {
    let sign = if bits & 0x8000 != 0 { -1.0 } else { 1.0 };
    let exponent = i32::from((bits >> 10) & 0x1f);
    let fraction = f64::from(bits & 0x3ff);
    sign * match exponent {
        0 => fraction * 2f64.powi(-24),
        0x1f if fraction == 0.0 => f64::INFINITY,
        0x1f => f64::NAN,
        _ => (1.0 + fraction / 1024.0) * 2f64.powi(exponent - 15),
    }
}
