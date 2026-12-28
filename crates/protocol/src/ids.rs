//! Identifiers of runs, steps, hooks, waits and events.
//!
//! Each is a string with a fixed prefix. Run IDs are `wrun_` and a ULID,
//! whose time is the run's creation time. Step, hook and wait IDs are drawn
//! from the run's seed, so every replay of a run derives the same ones. Event IDs are `evnt_` and the event's 26-digit
//! slot in the run's log.

use std::fmt;

use crate::cbor::Decode;
use serde::{Deserialize, Serialize};

macro_rules! id {
    ($(#[$doc:meta])* $name:ident, $prefix:literal) => {
        $(#[$doc])*
        #[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Decode)]
        #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
        #[serde(transparent)]
        pub struct $name(pub String);

        impl $name {
            /// The prefix every ID of this kind starts with.
            pub const PREFIX: &'static str = $prefix;

            /// Returns the ID as a string slice.
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// Reports whether the ID has this kind's prefix and something
            /// after it.
            pub fn is_valid(&self) -> bool {
                self.0.len() > Self::PREFIX.len() && self.0.starts_with(Self::PREFIX)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(value.to_owned())
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(value)
            }
        }
    };
}

id!(
    /// Identifies a run: `wrun_` and a ULID.
    RunId,
    "wrun_"
);
id!(
    /// Identifies a step of a run: `step_` and a correlation ULID.
    StepId,
    "step_"
);
id!(
    /// Identifies a hook: `hook_` and a correlation ULID.
    HookId,
    "hook_"
);
id!(
    /// Identifies a wait of a run: `wait_` and a correlation ULID.
    WaitId,
    "wait_"
);
id!(
    /// Identifies an event by its slot in the run's log: `evnt_` and the
    /// slot as 26 decimal digits, so IDs sort in log order.
    EventId,
    "evnt_"
);

impl EventId {
    /// Returns the ID of the event in `slot`, which starts at 1.
    pub fn for_slot(slot: u64) -> Self {
        Self(format!("evnt_{slot:026}"))
    }

    /// Returns the slot of the event, or `None` when the ID is not
    /// `evnt_` and 26 digits naming a slot above zero.
    pub fn slot(&self) -> Option<u64> {
        let body = self.0.strip_prefix(Self::PREFIX)?;
        if body.len() != 26 || !body.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        // Nineteen digits fit without a check of each.
        let bytes = body.as_bytes();
        if bytes[..7].iter().all(|b| *b == b'0') {
            let slot = bytes[7..].iter().fold(0u64, |n, b| {
                n.wrapping_mul(10).wrapping_add(u64::from(b - b'0'))
            });
            return Some(slot).filter(|slot| *slot > 0);
        }
        body.parse().ok().filter(|slot| *slot > 0)
    }
}

/// The ID of the step, hook or wait an event belongs to. It is empty for
/// events about the run itself.
pub type CorrelationId = String;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_ids_round_trip_their_slot() {
        let id = EventId::for_slot(42);
        assert_eq!(id.as_str(), "evnt_00000000000000000000000042");
        assert_eq!(id.slot(), Some(42));
        assert_eq!(EventId::for_slot(u64::MAX).slot(), Some(u64::MAX));
        assert_eq!(
            EventId::from("evnt_00000018446744073709551616").slot(),
            None
        );
        assert_eq!(EventId::from("evnt_0").slot(), None);
        assert_eq!(
            EventId::from("evnt_00000000000000000000000000").slot(),
            None
        );
    }

    #[test]
    fn ids_check_their_prefix() {
        assert!(RunId::from("wrun_01J").is_valid());
        assert!(!RunId::from("wrun_").is_valid());
        assert!(!StepId::from("hook_01J").is_valid());
    }
}
