//! Changes between two versions of a value, in the Workflow SDK's own change
//! format (`StateOp` in its `state.ts`), which the log stores.
//!
//! As the SDK's `diffState`, a part both versions hold as the same node is
//! skipped, and other parts are compared by their data (`sameState`).
//! Applying changes copies only the containers on each changed path:
//! everything else stays the same nodes, as `applyStateOps` keeps the
//! same objects.

use std::collections::HashMap;

use super::StateError;
use super::text::{
    Primitive, Str, array_index, js_number, js_order, json_string_len, set_key, utf16,
};
use super::value::{Arena, Id, Json, Value};

/// One step of a path into a value: an array index or an object key.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Key {
    Index(f64),
    Name(Str),
}

/// One change.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum StateOp {
    Set {
        path: Vec<Key>,
        value: Id,
    },
    Del {
        path: Vec<Key>,
    },
    Append {
        path: Vec<Key>,
        items: Vec<Id>,
    },
    /// The object's keys in their new order, when it is not old keys then
    /// new ones.
    Order {
        path: Vec<Key>,
        keys: Vec<Str>,
    },
}

impl StateOp {
    pub(crate) fn path(&self) -> &[Key] {
        match self {
            StateOp::Set { path, .. }
            | StateOp::Del { path }
            | StateOp::Append { path, .. }
            | StateOp::Order { path, .. } => path,
        }
    }

    /// Whether the change replaces the whole value.
    pub(crate) fn replaces_whole(&self) -> bool {
        matches!(self, StateOp::Set { path, .. } if path.is_empty())
    }
}

/// The changes from `base` to `next`: an array that only grew at its end is
/// one `append`, any other change of an array's length replaces it, and an
/// object's changed key order is an `order`.
pub(crate) fn diff(arena: &Arena, base: Id, next: Id) -> Vec<StateOp> {
    let mut out = Vec::new();
    diff_into(arena, base, next, &mut Vec::new(), &mut out);
    out
}

fn diff_into(arena: &Arena, base: Id, next: Id, path: &mut Vec<Key>, out: &mut Vec<StateOp>) {
    if base == next {
        return;
    }
    match (arena.get(base), arena.get(next)) {
        (Value::Array(base_items), Value::Array(next_items)) => {
            if has_holes(base_items) || has_holes(next_items) {
                out.push(StateOp::Set {
                    path: path.clone(),
                    value: next,
                });
                return;
            }
            let prefix = next_items.len() >= base_items.len()
                && base_items
                    .iter()
                    .zip(next_items.iter())
                    .all(|(a, b)| match (a, b) {
                        (Some(a), Some(b)) => arena.same(*a, *b),
                        _ => false,
                    });
            if prefix {
                if next_items.len() > base_items.len() {
                    out.push(StateOp::Append {
                        path: path.clone(),
                        items: next_items[base_items.len()..]
                            .iter()
                            .map(|item| item.expect("no holes"))
                            .collect(),
                    });
                }
            } else if next_items.len() == base_items.len() {
                for (index, (a, b)) in base_items.iter().zip(next_items.iter()).enumerate() {
                    path.push(Key::Index(index as f64));
                    diff_into(arena, a.expect("no holes"), b.expect("no holes"), path, out);
                    path.pop();
                }
            } else {
                out.push(StateOp::Set {
                    path: path.clone(),
                    value: next,
                });
            }
        }
        (
            Value::Object {
                null_proto: a_null,
                entries: base_entries,
            },
            Value::Object {
                null_proto: b_null,
                entries: next_entries,
            },
        ) if a_null == b_null => {
            let base_map: HashMap<&Str, Id> = base_entries.iter().map(|(k, v)| (k, *v)).collect();
            let next_map: HashMap<&Str, Id> = next_entries.iter().map(|(k, v)| (k, *v)).collect();
            for (key, _) in base_entries.iter() {
                if !next_map.contains_key(key) {
                    let mut at = path.clone();
                    at.push(Key::Name(key.clone()));
                    out.push(StateOp::Del { path: at });
                }
            }
            for (key, value) in next_entries.iter() {
                match base_map.get(key) {
                    None => {
                        let mut at = path.clone();
                        at.push(Key::Name(key.clone()));
                        out.push(StateOp::Set {
                            path: at,
                            value: *value,
                        });
                    }
                    Some(old) => {
                        path.push(Key::Name(key.clone()));
                        diff_into(arena, *old, *value, path, out);
                        path.pop();
                    }
                }
            }
            let expected = base_entries
                .iter()
                .filter(|(k, _)| next_map.contains_key(k))
                .chain(
                    next_entries
                        .iter()
                        .filter(|(k, _)| !base_map.contains_key(k)),
                )
                .map(|(k, _)| k);
            if expected.zip(next_entries.iter()).any(|(a, (b, _))| a != b) {
                out.push(StateOp::Order {
                    path: path.clone(),
                    keys: next_entries.iter().map(|(k, _)| k.clone()).collect(),
                });
            }
        }
        _ => {
            if !arena.same(base, next) {
                out.push(StateOp::Set {
                    path: path.clone(),
                    value: next,
                });
            }
        }
    }
}

fn has_holes(items: &[Option<Id>]) -> bool {
    items.iter().any(Option::is_none)
}

/// Applies changes to a value, as the Workflow SDK's `applyStateOps`.
pub(crate) fn apply(arena: &mut Arena, base: Id, ops: &[StateOp]) -> Result<Id, StateError> {
    let mut value = base;
    for op in ops {
        value = match op {
            StateOp::Set { path, value: set } => {
                update_in(arena, value, path, &mut |_, _| Ok(*set))?
            }
            StateOp::Append { path, items } => {
                update_in(arena, value, path, &mut |arena, array| {
                    let Value::Array(existing) = arena.get(array).clone() else {
                        return Err(StateError::invalid("State append does not match its base"));
                    };
                    let grown: Vec<Option<Id>> = existing
                        .iter()
                        .copied()
                        .chain(items.iter().map(|id| Some(*id)))
                        .collect();
                    Ok(arena.add(Value::Array(grown.into())))
                })?
            }
            StateOp::Order { path, keys } => {
                update_in(arena, value, path, &mut |arena, object| {
                    let Value::Object {
                        null_proto,
                        entries,
                    } = arena.get(object).clone()
                    else {
                        return Err(StateError::invalid(
                            "State key order does not match its base",
                        ));
                    };
                    let values: HashMap<&Str, Id> = entries.iter().map(|(k, v)| (k, *v)).collect();
                    if keys.len() != entries.len()
                        || !keys.iter().all(|key| values.contains_key(key))
                    {
                        return Err(StateError::invalid(
                            "State key order does not match its base",
                        ));
                    }
                    let ordered: Vec<(Str, Id)> =
                        keys.iter().map(|key| (key.clone(), values[key])).collect();
                    Ok(arena.add(Value::Object {
                        null_proto,
                        entries: js_order(ordered).into(),
                    }))
                })?
            }
            StateOp::Del { path } => {
                let (parent, key) = match path.split_last() {
                    Some((key, parent)) => (parent, Some(key)),
                    None => (&path[..], None),
                };
                update_in(arena, value, parent, &mut |arena, object| {
                    let Value::Object {
                        null_proto,
                        entries,
                    } = arena.get(object).clone()
                    else {
                        return Err(StateError::invalid("State delete does not match its base"));
                    };
                    let name = key.map(key_name).unwrap_or_else(|| utf16("undefined"));
                    let kept: Vec<(Str, Id)> = entries
                        .iter()
                        .filter(|(k, _)| *k != name)
                        .cloned()
                        .collect();
                    Ok(arena.add(Value::Object {
                        null_proto,
                        entries: kept.into(),
                    }))
                })?
            }
        };
    }
    Ok(value)
}

type Update<'a> = dyn FnMut(&mut Arena, Id) -> Result<Id, StateError> + 'a;

fn update_in(
    arena: &mut Arena,
    value: Id,
    path: &[Key],
    update: &mut Update<'_>,
) -> Result<Id, StateError> {
    let Some((key, rest)) = path.split_first() else {
        return update(arena, value);
    };
    match arena.get(value).clone() {
        Value::Array(items) => {
            let index = match key {
                Key::Index(n) => *n,
                Key::Name(name) => array_index(name).map_or(f64::NAN, f64::from),
            };
            if !(index >= 0.0 && index.fract() == 0.0 && index < 4_294_967_295.0) {
                return Err(StateError::invalid("State change does not match its base"));
            }
            let index = index as usize;
            let mut copy: Vec<Option<Id>> = items.to_vec();
            let current = match copy.get(index).copied().flatten() {
                Some(id) => id,
                None => arena.undefined(),
            };
            let updated = update_in(arena, current, rest, update)?;
            if index >= copy.len() {
                copy.resize(index + 1, None);
            }
            copy[index] = Some(updated);
            Ok(arena.add(Value::Array(copy.into())))
        }
        Value::Object {
            null_proto,
            entries,
        } => {
            let name = key_name(key);
            let current = match entries.iter().find(|(k, _)| *k == name) {
                Some((_, id)) => *id,
                None => arena.undefined(),
            };
            let updated = update_in(arena, current, rest, update)?;
            let mut copy: Vec<(Str, Id)> = entries.to_vec();
            set_key(&mut copy, name, updated);
            Ok(arena.add(Value::Object {
                null_proto,
                entries: copy.into(),
            }))
        }
        _ => Err(StateError::invalid("State change does not match its base")),
    }
}

/// A key as an object reads it: `String(key)`.
fn key_name(key: &Key) -> Str {
    match key {
        Key::Name(name) => name.clone(),
        Key::Index(n) => utf16(&js_number(*n)),
    }
}

/// `JSON.stringify(ops).length`, or `Number.MAX_SAFE_INTEGER` when it throws,
/// as the Workflow SDK's `opsBytes`.
pub(crate) fn ops_bytes(arena: &mut Arena, ops: &[StateOp]) -> u64 {
    const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
    let mut len = 2 + ops.len().saturating_sub(1) as u64;
    for op in ops {
        // {"op":"set","path":[...]...}: braces, `"op":`, the name, `,"path":`.
        let name = match op {
            StateOp::Set { .. } => "set",
            StateOp::Del { .. } => "del",
            StateOp::Append { .. } => "append",
            StateOp::Order { .. } => "order",
        };
        len += 2 + 5 + name.len() as u64 + 2 + 8 + path_bytes(op.path());
        match op {
            StateOp::Set { value, .. } => match arena.json(*value) {
                Json::Throws => return MAX_SAFE_INTEGER,
                Json::Undefined => {}
                Json::Len(n) => len += 9 + n,
            },
            StateOp::Del { .. } => {}
            StateOp::Append { items, .. } => {
                len += 9 + 2 + items.len().saturating_sub(1) as u64;
                for item in items {
                    len += match arena.json(*item) {
                        Json::Throws => return MAX_SAFE_INTEGER,
                        Json::Undefined => 4,
                        Json::Len(n) => n,
                    };
                }
            }
            StateOp::Order { keys, .. } => {
                len += 8 + 2 + keys.len().saturating_sub(1) as u64;
                len += keys.iter().map(|k| json_string_len(k)).sum::<u64>();
            }
        }
    }
    len
}

fn path_bytes(path: &[Key]) -> u64 {
    2 + path.len().saturating_sub(1) as u64
        + path
            .iter()
            .map(|key| match key {
                Key::Index(n) => js_number(*n).len() as u64,
                Key::Name(name) => json_string_len(name),
            })
            .sum::<u64>()
}

/// Reads a path key from the log: a number or a string.
pub(crate) fn key_of(arena: &Arena, id: Id) -> Result<Key, StateError> {
    match arena.get(id) {
        Value::Primitive(Primitive::Number(bits)) => Ok(Key::Index(f64::from_bits(*bits))),
        Value::Primitive(Primitive::String(s)) => Ok(Key::Name(s.clone())),
        _ => Err(StateError::invalid("Invalid workflow state change")),
    }
}
