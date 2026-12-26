//! Frozen values: the state a workflow passes from step to step.

use std::ops::Deref;

use serde::de::{Deserialize, Deserializer};
use serde::ser::{Serialize, Serializer};

use super::Node;
use super::types::token;

/// A value the workflow freezes, as a JavaScript workflow freezes one with
/// `Object.freeze` or immer: the state it passes from step to step.
///
/// A frozen step argument or step result is stored as the Workflow SDK
/// stores frozen values: as a reference to a version the run's log already
/// holds, or as its changes from the version it was made from, so a value
/// that grows a little with each step is not stored whole each time. A
/// step that takes the state and returns it changed stores only the
/// change:
///
/// ```ignore
/// #[step]
/// async fn add_item(cart: Frozen<Cart>, item: Item) -> Frozen<Cart> {
///     let mut cart = cart.into_inner();
///     cart.items.push(item);
///     Frozen::new(cart)
/// }
/// ```
///
/// A value that is not frozen is stored whole, as the Workflow SDK stores
/// values a workflow didn't freeze. Freeze values that steps pass on and
/// change a little; leave small or one-off values as they are, since each
/// frozen value is stored with the ids of its version.
///
/// Only step arguments and step results are stored as state; anywhere else,
/// such as a workflow's arguments or a hook's payload, a frozen value is
/// written as the value itself. Reading a frozen value reads the value
/// itself, so a step can take as `Frozen<T>` a value written as `T`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Frozen<T>(T);

impl<T> Frozen<T> {
    /// Freezes a value.
    pub fn new(value: T) -> Self {
        Frozen(value)
    }

    /// Returns the value, to change it into the next version.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> Deref for Frozen<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> From<T> for Frozen<T> {
    fn from(value: T) -> Self {
        Frozen(value)
    }
}

impl<T: Serialize> Serialize for Frozen<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct(token!("Frozen"), &self.0)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Frozen<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        T::deserialize(deserializer).map(Frozen)
    }
}

/// The devalue type a frozen value is wrapped in for the native core.
const FROZEN_TAG: &str = workflow_native_core::protocol::worker::FROZEN_TAG;

/// Writes the frozen values a node holds as the values themselves, for
/// payloads other than step arguments and results.
pub(crate) fn thaw(node: Node) -> Node {
    match node {
        Node::Typed(tag, value) if tag == FROZEN_TAG => thaw(*value),
        Node::Typed(tag, value) => Node::Typed(tag, Box::new(thaw(*value))),
        Node::Array(items) => Node::Array(items.into_iter().map(thaw).collect()),
        Node::Object(entries) => Node::Object(
            entries
                .into_iter()
                .map(|(key, value)| (key, thaw(value)))
                .collect(),
        ),
        other => other,
    }
}
