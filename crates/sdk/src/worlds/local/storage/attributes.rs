//! Run attributes: a port of `@workflow/world`'s attribute checks and of
//! the `$retention` attribute, which deletes a run's data when it ends.

use std::collections::BTreeMap;

use workflow_native_protocol::entities::AttributeChange;

use super::locks::json_string;

/// Keys with this prefix are reserved for the SDK's own code.
const RESERVED_PREFIX: &str = "$";
/// The longest key, in UTF-16 code units.
const KEY_MAX_LENGTH: usize = 256;
/// The longest value, in UTF-8 bytes.
const VALUE_MAX_BYTES: usize = 256;
/// The most attributes a run holds.
const MAX_PER_RUN: usize = 64;
/// The attribute that sets a run's retention.
const RETENTION_ATTRIBUTE: &str = "$retention";

/// `validateAttributeChanges`: checks each key and value, then the batch
/// against the run's keys when `existing` names them.
pub(crate) fn validate(
    changes: &[AttributeChange],
    existing: Option<&BTreeMap<String, String>>,
    allow_reserved: bool,
) -> Result<(), String> {
    for change in changes {
        let length = change.key.encode_utf16().count();
        if length == 0 {
            return Err("Attribute key must not be empty".into());
        }
        if length > KEY_MAX_LENGTH {
            let head: String = super::locks::utf16_prefix(&change.key, 32);
            return Err(format!(
                "Attribute key length {length} exceeds limit {KEY_MAX_LENGTH}: {}…",
                json_string(&head)
            ));
        }
        if !allow_reserved && change.key.starts_with(RESERVED_PREFIX) {
            return Err(format!(
                "Attribute key {} starts with reserved prefix \"{RESERVED_PREFIX}\" — that namespace is reserved for framework/library code. Set {{ allowReservedAttributes: true }} only if your caller is framework-level.",
                json_string(&change.key)
            ));
        }
        if let Some(value) = &change.value
            && value.len() > VALUE_MAX_BYTES
        {
            return Err(format!(
                "Attribute value byte length {} exceeds limit {VALUE_MAX_BYTES}",
                value.len()
            ));
        }
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut count = existing.map_or(0, BTreeMap::len) as i64;
    for change in changes {
        if !seen.insert(change.key.as_str()) {
            return Err(format!(
                "Attribute key {} appears more than once in the same batch",
                json_string(&change.key)
            ));
        }
        let had = existing.is_some_and(|existing| existing.contains_key(&change.key));
        count += match (&change.value, had) {
            (None, true) => -1,
            (None, false) | (Some(_), true) => 0,
            (Some(_), false) => 1,
        };
    }
    if count > MAX_PER_RUN as i64 {
        return Err(format!(
            "Run attribute count would exceed limit {MAX_PER_RUN} (post-merge {count})"
        ));
    }
    Ok(())
}

/// `applyAttributeChanges`: a null value removes its key.
pub(crate) fn apply(attributes: &mut BTreeMap<String, String>, changes: &[AttributeChange]) {
    for change in changes {
        match &change.value {
            Some(value) => {
                attributes.insert(change.key.clone(), value.clone());
            }
            None => {
                attributes.remove(&change.key);
            }
        }
    }
}

/// `purgesUserDataOnFinish`: whether a run's data is deleted when it ends,
/// which `$retention: "0"` asks for.
pub(crate) fn purges_on_finish(attributes: &BTreeMap<String, String>) -> bool {
    attributes.get(RETENTION_ATTRIBUTE).map(String::as_str) == Some("0")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(key: &str, value: Option<&str>) -> AttributeChange {
        AttributeChange {
            key: key.into(),
            value: value.map(Into::into),
        }
    }

    #[test]
    fn refuses_reserved_and_repeated_keys() {
        assert!(validate(&[change("$x", Some("1"))], None, false).is_err());
        assert!(validate(&[change("$x", Some("1"))], None, true).is_ok());
        assert!(validate(&[change("a", Some("1")), change("a", None)], None, false).is_err());
    }

    #[test]
    fn counts_after_the_merge() {
        let existing: BTreeMap<String, String> = (0..64)
            .map(|index| (format!("k{index}"), "v".into()))
            .collect();
        assert!(validate(&[change("k0", Some("w"))], Some(&existing), false).is_ok());
        assert!(validate(&[change("new", Some("w"))], Some(&existing), false).is_err());
        assert!(
            validate(
                &[change("k0", None), change("new", Some("w"))],
                Some(&existing),
                false
            )
            .is_ok()
        );
    }
}
