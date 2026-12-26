//! Frozen values: the state a workflow passes from step to step.

use std::cell::RefCell;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::de::{Deserialize, Deserializer, Visitor};
use serde::ser::{Serialize, Serializer};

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
///
/// A frozen value has an identity, as a JavaScript object has: a clone is
/// the same frozen value, and a value frozen with [`Frozen::new`] is a new
/// one, however equal. The native core knows a frozen value a step returned
/// or took for the version it was read as when it is passed on, as the
/// Workflow SDK knows the object a workflow got back from a step. Within
/// one payload, a frozen value written in several places is written once,
/// and read back as one value in each place. Rust values have no identity
/// of their own: the parts of a frozen value that are shared with the
/// versions it was made from are known only when they are frozen values
/// themselves, so state whose parts are kept from version to version holds
/// them as `Frozen` fields:
///
/// ```ignore
/// #[derive(Clone, Serialize, Deserialize)]
/// struct Cart {
///     items: Vec<Frozen<Item>>,
///     owner: Frozen<Owner>,
/// }
/// ```
#[derive(Clone, Debug)]
pub struct Frozen<T> {
    value: T,
    identity: Arc<Identity>,
}

/// Who a frozen value is: a number no other frozen value of the process
/// has, and the token the native core handed it with, when it was read.
#[derive(Debug)]
struct Identity {
    id: u64,
    token: Option<String>,
}

impl Identity {
    fn new(token: Option<String>) -> Arc<Identity> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Arc::new(Identity {
            id: NEXT.fetch_add(1, Ordering::Relaxed),
            token,
        })
    }
}

impl<T: Default> Default for Frozen<T> {
    fn default() -> Self {
        Frozen::new(T::default())
    }
}

impl<T> Frozen<T> {
    /// Freezes a value: a new frozen value.
    pub fn new(value: T) -> Self {
        Frozen {
            value,
            identity: Identity::new(None),
        }
    }

    /// Returns the value, to change it into the next version.
    pub fn into_inner(self) -> T {
        self.value
    }

    /// Whether two frozen values are the same frozen value: one is a clone
    /// of the other, or both were read as the same object.
    pub fn same(&self, other: &Frozen<T>) -> bool {
        self.identity.id == other.identity.id
            || matches!((&self.identity.token, &other.identity.token), (Some(a), Some(b)) if a == b)
    }
}

impl<T> Deref for Frozen<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T> From<T> for Frozen<T> {
    fn from(value: T) -> Self {
        Frozen::new(value)
    }
}

/// Frozen values compare by their values.
impl<T: PartialEq> PartialEq for Frozen<T> {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}

impl<T: Eq> Eq for Frozen<T> {}

impl<T: PartialOrd> PartialOrd for Frozen<T> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.value.partial_cmp(&other.value)
    }
}

impl<T: Ord> Ord for Frozen<T> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.value.cmp(&other.value)
    }
}

impl<T: Hash> Hash for Frozen<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.value.hash(state);
    }
}

thread_local! {
    /// The identity of the frozen value being written, which the devalue
    /// serializer takes; other formats write the value alone.
    static WRITING: RefCell<Option<(u64, Option<String>)>> = const { RefCell::new(None) };
    /// The token of the frozen value being read, which the devalue
    /// deserializer sets.
    static READING: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// The identity and token of the frozen value being written.
pub(crate) fn take_writing() -> (Option<u64>, Option<String>) {
    match WRITING.with(|writing| writing.borrow_mut().take()) {
        Some((identity, token)) => (Some(identity), token),
        None => (None, None),
    }
}

/// Hands the token of the frozen value being read to [`Frozen`]'s
/// deserializer.
pub(crate) fn set_reading(token: Option<String>) {
    READING.with(|reading| *reading.borrow_mut() = token);
}

impl<T: Serialize> Serialize for Frozen<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let identity = (self.identity.id, self.identity.token.clone());
        WRITING.with(|writing| *writing.borrow_mut() = Some(identity));
        let written = serializer.serialize_newtype_struct(token!("Frozen"), &self.value);
        WRITING.with(|writing| writing.borrow_mut().take());
        written
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Frozen<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct FrozenVisitor<T>(PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for FrozenVisitor<T> {
            type Value = Frozen<T>;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a frozen value")
            }

            fn visit_newtype_struct<D: Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> Result<Self::Value, D::Error> {
                let token = READING.with(|reading| reading.borrow_mut().take());
                Ok(Frozen {
                    value: T::deserialize(deserializer)?,
                    identity: Identity::new(token),
                })
            }
        }

        deserializer.deserialize_newtype_struct(token!("Frozen"), FrozenVisitor(PhantomData))
    }
}
