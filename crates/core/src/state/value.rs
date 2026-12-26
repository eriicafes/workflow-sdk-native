//! Values as the state rules see them: objects with an identity.
//!
//! The Workflow SDK finds what a frozen value shares with the versions it
//! knows by object identity, and compares the data of values that are not
//! the same object with `sameState`. The arena keeps a node for each object
//! it is given: an object devalue writes at one index is one node wherever
//! it recurs, and two objects devalue writes apart are two nodes, however
//! equal. Primitives have no identity and are held once. Each node also has
//! a content id: two nodes hold the same data, as `sameState` compares it,
//! exactly when their content ids are equal.

use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine;

use super::text::{Primitive, Str, js_number, json_string_len, utf16_eq};

/// A node's id in its [`Arena`].
pub(crate) type Id = u32;

/// A content id: what `sameState` compares of a node.
type Cid = u32;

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

/// What `sameState` compares of a value: a primitive by value; arrays,
/// plain objects, `Date`s and `Uint8Array`s by their data; anything else,
/// such as a `Map`, by identity.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Content {
    Primitive(Id),
    Array(Box<[Option<Cid>]>),
    Object(bool, Box<[(Str, Cid)]>),
    Date(Str),
    Bytes(Box<[u8]>),
    Unique(Id),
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

/// Nodes: each object given, and each primitive once.
#[derive(Default)]
pub(crate) struct Arena {
    values: Vec<Value>,
    facts: Vec<Facts>,
    json: Vec<Option<Json>>,
    contents: Vec<Cid>,
    /// Frozen, as `Object.freeze` leaves an object; freezing can't be
    /// undone.
    frozen: Vec<bool>,
    /// Found to hold only frozen state, as the Workflow SDK's
    /// `isFrozenState` caches what it found.
    frozen_state: Vec<bool>,
    primitives: HashMap<Value, Id>,
    content_ids: HashMap<Content, Cid>,
}

impl Arena {
    /// Holds a value: a primitive once, an object as a new node.
    pub(crate) fn add(&mut self, value: Value) -> Id {
        let primitive = matches!(value, Value::Undefined | Value::Primitive(_));
        if primitive && let Some(&id) = self.primitives.get(&value) {
            return id;
        }
        let id = self.values.len() as Id;
        let facts = self.facts_of(&value);
        let content = self.content_of(id, &value);
        let content = match self.content_ids.get(&content) {
            Some(&cid) => cid,
            None => {
                let cid = self.content_ids.len() as Cid;
                self.content_ids.insert(content, cid);
                cid
            }
        };
        if primitive {
            self.primitives.insert(value.clone(), id);
        }
        self.values.push(value);
        self.facts.push(facts);
        self.json.push(None);
        self.contents.push(content);
        self.frozen.push(false);
        self.frozen_state.push(false);
        id
    }

    /// How many nodes the arena holds.
    pub(crate) fn len(&self) -> usize {
        self.values.len()
    }

    pub(crate) fn get(&self, id: Id) -> &Value {
        &self.values[id as usize]
    }

    pub(crate) fn undefined(&mut self) -> Id {
        self.add(Value::Undefined)
    }

    pub(crate) fn string(&mut self, s: Str) -> Id {
        self.add(Value::Primitive(Primitive::String(s)))
    }

    /// Whether two values hold the same data, as the Workflow SDK's
    /// `sameState`: the same node, or equal plain objects, arrays, dates or
    /// byte arrays.
    pub(crate) fn same(&self, a: Id, b: Id) -> bool {
        a == b || self.contents[a as usize] == self.contents[b as usize]
    }

    /// Replaces a node's children with nodes holding the same data, as the
    /// Workflow SDK's `shareState` updates an unfrozen object in place. Its
    /// data, and so its content id, stay as they were.
    pub(crate) fn replace_children(&mut self, id: Id, children: Value) {
        debug_assert!(!self.frozen[id as usize]);
        self.values[id as usize] = children;
    }

    pub(crate) fn is_frozen(&self, id: Id) -> bool {
        self.frozen[id as usize]
    }

    /// The Workflow SDK's `deepFreeze` on a value it rebuilt: an object and
    /// the plain objects and arrays it holds, down to what is already
    /// frozen. A `Map`'s or `Set`'s contents are left as they are, and byte
    /// views can't be frozen.
    pub(crate) fn deep_freeze(&mut self, id: Id) {
        let mut stack = vec![id];
        while let Some(node) = stack.pop() {
            if !self.is_object(node) || self.frozen[node as usize] || self.is_view(node) {
                continue;
            }
            self.frozen[node as usize] = true;
            if matches!(self.get(node), Value::Array(_) | Value::Object { .. }) {
                stack.extend(self.children(node, false));
            }
        }
    }

    /// Freezes a value as a workflow freezes one before it passes it on: an
    /// object, the objects it holds and the contents of its `Map`s and
    /// `Set`s, down to what is already frozen.
    pub(crate) fn freeze(&mut self, id: Id) {
        let mut stack = vec![id];
        while let Some(node) = stack.pop() {
            if !self.is_object(node) || self.frozen[node as usize] {
                continue;
            }
            match self.get(node) {
                Value::Array(_) | Value::Object { .. } => {
                    self.frozen[node as usize] = true;
                    stack.extend(self.children(node, false));
                }
                Value::Typed { .. } => stack.extend(self.contents_of_leaf(node)),
                _ => {}
            }
        }
    }

    /// Whether the value is tracked state: a frozen plain object or array
    /// holding only primitives, trusted leaves and more such values, as the
    /// Workflow SDK's `isFrozenState`.
    pub(crate) fn is_state(&mut self, id: Id) -> bool {
        self.facts[id as usize].state && self.holds_frozen_state(id)
    }

    /// Whether every plain object and array a value holds, itself
    /// included, and those its `Map`s and `Set`s hold, is frozen. Only
    /// asked of values whose facts allow state, which nest at most
    /// [`MAX_DEPTH`] deep.
    fn holds_frozen_state(&mut self, id: Id) -> bool {
        if self.frozen_state[id as usize] {
            return true;
        }
        let held = match self.get(id) {
            Value::Undefined | Value::Primitive(_) => return true,
            Value::Array(_) | Value::Object { .. } => {
                self.frozen[id as usize]
                    && self
                        .children(id, false)
                        .into_iter()
                        .all(|child| self.holds_frozen_state(child))
            }
            Value::Typed { .. } => self
                .contents_of_leaf(id)
                .into_iter()
                .all(|child| self.holds_frozen_state(child)),
        };
        if held {
            self.frozen_state[id as usize] = true;
        }
        held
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

    /// Whether the value is a byte view, which can't be frozen.
    fn is_view(&self, id: Id) -> bool {
        match self.get(id) {
            Value::Typed { tag, .. } => {
                trusted_tag(tag)
                    && !["Date", "Map", "Set", "ArrayBuffer"]
                        .iter()
                        .any(|name| utf16_eq(tag, name))
            }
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

    /// The keys and values of a `Map`, or the members of a `Set`; nothing
    /// for any other value.
    pub(crate) fn contents_of_leaf(&self, id: Id) -> Vec<Id> {
        let Value::Typed { tag, parts } = self.get(id) else {
            return Vec::new();
        };
        let map = utf16_eq(tag, "Map");
        if !map && !utf16_eq(tag, "Set") {
            return Vec::new();
        }
        let mut out = Vec::new();
        for part in parts.iter() {
            let Leaf::Value(list) = part else { continue };
            let Value::Array(entries) = self.get(*list) else {
                continue;
            };
            for entry in entries.iter().flatten() {
                match self.get(*entry) {
                    Value::Array(pair) if map => out.extend(pair.iter().flatten()),
                    _ if !map => out.push(*entry),
                    _ => {}
                }
            }
        }
        out
    }

    /// What `sameState` compares of a new node.
    fn content_of(&self, id: Id, value: &Value) -> Content {
        let cid = |id: &Id| self.contents[*id as usize];
        match value {
            Value::Undefined | Value::Primitive(_) => Content::Primitive(id),
            Value::Array(items) => {
                Content::Array(items.iter().map(|i| i.as_ref().map(cid)).collect())
            }
            Value::Object {
                null_proto,
                entries,
            } => Content::Object(
                *null_proto,
                entries.iter().map(|(k, v)| (k.clone(), cid(v))).collect(),
            ),
            Value::Typed { tag, parts } if utf16_eq(tag, "Date") => {
                match self.leaf_string(parts.first()) {
                    // An invalid date's time is NaN, which equals nothing.
                    Some(iso) if !utf16_eq(iso, ".") => Content::Date(iso.clone()),
                    _ => Content::Unique(id),
                }
            }
            Value::Typed { tag, parts } if utf16_eq(tag, "Uint8Array") => {
                match self.typed_bytes(parts) {
                    Some(bytes) => Content::Bytes(bytes.into()),
                    None => Content::Unique(id),
                }
            }
            Value::Typed { .. } => Content::Unique(id),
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
            "Date" => match self.leaf_string(parts.first()) {
                Some(iso) if !utf16_eq(iso, ".") => Json::Len(json_string_len(iso)),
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
        let bytes = self.buffer_bytes(parts)?;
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

    /// The string a typed value's part holds, in place or as an item.
    fn leaf_string<'a>(&'a self, part: Option<&'a Leaf>) -> Option<&'a Str> {
        match part? {
            Leaf::String(s) => Some(s),
            Leaf::Value(id) => match self.get(*id) {
                Value::Primitive(Primitive::String(s)) => Some(s),
                _ => None,
            },
            Leaf::Number(_) => None,
        }
    }

    /// The bytes a typed array's first part holds: the base64 the Workflow
    /// SDK's reducers write, or the `ArrayBuffer` devalue's own format
    /// refers to.
    fn buffer_bytes(&self, parts: &[Leaf]) -> Option<Vec<u8>> {
        let Some(Leaf::Value(buffer)) = parts.first() else {
            return None;
        };
        let base64 = match self.get(*buffer) {
            Value::Primitive(Primitive::String(base64)) => base64,
            Value::Typed { tag, parts } if utf16_eq(tag, "ArrayBuffer") => match parts.first() {
                Some(Leaf::String(base64)) => base64,
                Some(Leaf::Value(string)) => match self.get(*string) {
                    Value::Primitive(Primitive::String(base64)) => base64,
                    _ => return None,
                },
                _ => return None,
            },
            _ => return None,
        };
        if utf16_eq(base64, ".") {
            return Some(Vec::new());
        }
        base64::engine::general_purpose::STANDARD
            .decode(String::from_utf16_lossy(base64))
            .ok()
    }

    /// The bytes a `Uint8Array` views.
    fn typed_bytes(&self, parts: &[Leaf]) -> Option<Vec<u8>> {
        let bytes = self.buffer_bytes(parts)?;
        let number = |part: Option<&Leaf>| match part {
            Some(Leaf::Number(bits)) => Some(f64::from_bits(*bits) as usize),
            _ => None,
        };
        let offset = number(parts.get(1)).unwrap_or(0);
        let length = number(parts.get(2)).unwrap_or(bytes.len().saturating_sub(offset));
        bytes
            .get(offset..offset.checked_add(length)?)
            .map(<[u8]>::to_vec)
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
