//! Which objects of a whole state record a payload holds more than once, as
//! the Workflow SDK's `PayloadAliases` (`serialization/payload-aliases.ts`)
//! finds them.
//!
//! devalue writes each object once and refers to it by index, so a step
//! output like `{ state, first: state.log[0] }` is read with `first` being
//! `state.log[0]`. A reader that rebuilds a whole record on the previous
//! version of its log swaps the record's objects for equal earlier ones; an
//! object held more than once must stay as read, and so must every object
//! that contains it, or one holder would keep an object the others let go.

use std::collections::{HashMap, HashSet};

use super::STATE_REF_REDUCER;
use super::text::{Item, Items, Part, Primitive, utf16_eq};
use super::value::{Arena, Id, Value};

/// A payload's items, read for the objects its records share.
pub(crate) struct PayloadAliases<'a> {
    items: &'a Items,
    /// How many items refer to each item.
    refs: Option<Vec<u32>>,
    /// The item of each whole record's value, by log and version.
    records: Option<HashMap<(String, String), i64>>,
}

impl<'a> PayloadAliases<'a> {
    pub(crate) fn new(items: &'a Items) -> Self {
        PayloadAliases {
            items,
            refs: None,
            records: None,
        }
    }

    /// The objects of the whole record `log_id`/`version`, read as `value`,
    /// that the payload holds more than once, and every object of the
    /// record that contains one; `None` when the payload holds no such
    /// record.
    pub(crate) fn pinned(
        &mut self,
        arena: &Arena,
        log_id: &str,
        version: &str,
        value: Id,
    ) -> Option<HashSet<Id>> {
        let root = *self
            .records()
            .get(&(log_id.to_owned(), version.to_owned()))?;
        self.references();
        let mut walk = Walk {
            items: self.items,
            refs: self.refs.as_deref().expect("counted"),
            arena,
            holds: HashMap::new(),
            pins: HashSet::new(),
        };
        walk.visit(root, Some(value));
        Some(walk.pins)
    }

    fn references(&mut self) {
        if self.refs.is_some() {
            return;
        }
        let len = self.items.items.len();
        let mut refs = vec![0u32; len];
        for item in &self.items.items {
            for child in child_indices(item) {
                if (child as usize) < len {
                    refs[child as usize] += 1;
                }
            }
        }
        self.refs = Some(refs);
    }

    fn records(&mut self) -> &HashMap<(String, String), i64> {
        if self.records.is_none() {
            let items = &self.items.items;
            let at = |index: i64| usize::try_from(index).ok().and_then(|i| items.get(i));
            let string = |index: i64| match at(index) {
                Some(Item::Primitive(Primitive::String(s))) => Some(String::from_utf16_lossy(s)),
                _ => None,
            };
            let mut records = HashMap::new();
            for item in items {
                let Item::Tagged { tag, parts } = item else {
                    continue;
                };
                if !utf16_eq(tag, STATE_REF_REDUCER) {
                    continue;
                }
                let Some(Part::Ref(record)) = parts.first() else {
                    continue;
                };
                let Some(Item::Object {
                    null_proto: false,
                    entries,
                }) = at(*record)
                else {
                    continue;
                };
                let field = |name: &str| {
                    entries
                        .iter()
                        .find(|(key, _)| utf16_eq(key, name))
                        .map(|(_, value)| *value)
                };
                let (Some(kind), Some(log_id), Some(version), Some(value)) = (
                    field("kind").and_then(string),
                    field("logId").and_then(string),
                    field("version").and_then(string),
                    field("value"),
                ) else {
                    continue;
                };
                if kind == "full" {
                    records.insert((log_id, version), value);
                }
            }
            self.records = Some(records);
        }
        self.records.as_ref().expect("read")
    }
}

/// One search for the objects of a record held more than once.
struct Walk<'a> {
    items: &'a Items,
    refs: &'a [u32],
    arena: &'a Arena,
    /// Whether an item or anything below it is held twice. An item reached
    /// again while it is being walked (a cycle) counts as held.
    holds: HashMap<i64, bool>,
    pins: HashSet<Id>,
}

impl Walk<'_> {
    fn held_twice(&self, index: i64) -> bool {
        self.refs[index as usize] > 1
    }

    fn held_below(&mut self, index: i64) -> bool {
        // devalue writes a repeated string or number once too, but a
        // primitive has no identity to keep.
        if !is_object_item(&self.items.items[index as usize]) {
            return false;
        }
        if let Some(&known) = self.holds.get(&index) {
            return known;
        }
        self.holds.insert(index, true);
        let mut below = false;
        for child in child_indices(&self.items.items[index as usize]) {
            // Every child is walked, as the SDK's `map` walks them all.
            below |= self.held_below(child);
        }
        let result = below || self.held_twice(index);
        self.holds.insert(index, result);
        result
    }

    fn visit(&mut self, index: i64, object: Option<Id>) -> bool {
        let Some(object) = object.filter(|&object| self.arena.is_object(object)) else {
            return false;
        };
        if index < 0 {
            return false;
        }
        if !self.holds.contains_key(&index) {
            self.holds.insert(index, true);
            let below = self.children_held(index, object);
            let result = below || self.held_twice(index);
            self.holds.insert(index, result);
        }
        let result = self.holds[&index];
        if result {
            self.pins.insert(object);
        }
        result
    }

    fn children_held(&mut self, index: i64, object: Id) -> bool {
        let items = self.items;
        let arena = self.arena;
        let item = &items.items[index as usize];
        let pairs: Vec<(i64, Option<Id>)> = match (item, arena.get(object)) {
            (Item::Object { entries, .. }, value) => {
                let at: HashMap<&[u16], Id> = match value {
                    Value::Object { entries, .. } => {
                        entries.iter().map(|(k, v)| (&k[..], *v)).collect()
                    }
                    _ => HashMap::new(),
                };
                entries
                    .iter()
                    .filter(|(_, child)| *child >= 0)
                    .map(|(key, child)| (*child, at.get(&key[..]).copied()))
                    .collect()
            }
            (Item::Array { slots, .. }, value) => slots
                .iter()
                .filter(|(_, child)| *child >= 0)
                .map(|(position, child)| {
                    let at = match value {
                        Value::Array(values) => values.get(*position as usize).copied().flatten(),
                        _ => None,
                    };
                    (*child, at)
                })
                .collect(),
            // A Map, Set or reviver-built value: kept whole when anything
            // in it is held.
            _ => {
                let mut below = false;
                for child in child_indices(item) {
                    below |= self.held_below(child);
                }
                return below;
            }
        };
        let mut held = false;
        for (child, at) in pairs {
            held |= self.visit(child, at);
        }
        held
    }
}

/// Whether devalue writes an item as an array or object: anything but a
/// string, number, boolean or null.
fn is_object_item(item: &Item) -> bool {
    !matches!(item, Item::Primitive(primitive) if !matches!(primitive, Primitive::BigInt(_)))
}

/// The items an item refers to.
fn child_indices(item: &Item) -> Vec<i64> {
    let refs: Vec<i64> = match item {
        Item::Primitive(_) => Vec::new(),
        Item::Array { slots, .. } => slots.iter().map(|(_, value)| *value).collect(),
        Item::Object { entries, .. } => entries.iter().map(|(_, value)| *value).collect(),
        Item::Tagged { tag, parts } if utf16_eq(tag, "Map") || utf16_eq(tag, "Set") => parts
            .iter()
            .filter_map(|part| match part {
                Part::Ref(value) => Some(*value),
                _ => None,
            })
            .collect(),
        // Typed arrays, boxed primitives and custom reducers refer to one
        // item; dates, regexps and bigints hold their value inline.
        Item::Tagged { parts, .. } => match parts.first() {
            Some(Part::Ref(value)) => vec![*value],
            _ => Vec::new(),
        },
    };
    refs.into_iter().filter(|&value| value >= 0).collect()
}
