//! The SDK's errors for the commands the core rejects.
//!
//! The core words a rejection as the Workflow SDK does, with its JavaScript
//! API names, and names the check that refused the command with a code and
//! the values the message names. This module words each code with the
//! Rust SDK's own API names, and falls back to the core's message for a
//! code it does not know. The run's log records what workflow code throws.

use std::collections::BTreeMap;
use std::fmt::Display;

use workflow_sdk_rs_core::protocol::event::JsonValue;
use workflow_sdk_rs_core::protocol::worker::ErrorClass;

use crate::Error;

/// The error a rejected command throws: of the class the core names, with
/// the Rust SDK's wording of its code.
pub(crate) fn error(
    message: String,
    name: ErrorClass,
    code: &str,
    fields: &BTreeMap<String, JsonValue>,
) -> Error {
    let message = wording(code, fields).unwrap_or(message);
    match name {
        ErrorClass::Error => Error::new(message),
        ErrorClass::FatalError => Error::named("FatalError", message).into_fatal(),
        ErrorClass::RangeError => Error::named("RangeError", message),
    }
}

/// The Rust SDK's wording of the check `code` refused a command with, or
/// `None` for a code it does not word or whose fields are missing.
fn wording(code: &str, fields: &BTreeMap<String, JsonValue>) -> Option<String> {
    let field = |name: &str| fields.get(name).map(Shown);
    let text = |name: &str| match fields.get(name)? {
        JsonValue::String(text) => Some(text.clone()),
        _ => None,
    };
    Some(match code {
        "hook_token_empty" => "hook token is empty".to_owned(),
        "start_hook_options" => {
            let JsonValue::Array(options) = fields.get("options")? else {
                return None;
            };
            let options: Vec<String> = options
                .iter()
                .filter_map(|option| match option {
                    JsonValue::String(option) => Some(hook_option(option)),
                    _ => None,
                })
                .collect();
            format!("the run's start hook takes no {}", list(&options))
        }
        "webhook_retention" => format!(
            "webhooks don't support {}",
            hook_option(&text("option").unwrap_or_default())
        ),
        "hook_retention_unsupported" => format!(
            "the World doesn't support {}",
            hook_option(&text("option").unwrap_or_default())
        ),
        "hook_force_without_token" => "HookOptions::force needs HookOptions::token".to_owned(),
        "webhook_force" => "webhooks don't support HookOptions::force".to_owned(),
        "hook_force_unsupported" => "the World doesn't support HookOptions::force".to_owned(),
        "rate_burst_invalid" => format!(
            "RateLimitOptions::burst must be at least 1, got {}",
            field("burst")?
        ),
        "rate_key_empty" => "rate limit key is empty".to_owned(),
        "rate_key_too_long" => format!(
            "rate limit key is {} bytes, over the limit of {}",
            field("bytes")?,
            field("max")?
        ),
        "rate_limit_invalid" => format!("rate limit must be at least 1, got {}", field("limit")?),
        "rate_period_invalid" => format!(
            "rate limit period must be at least 1ms, got {}ms",
            field("periodMs")?
        ),
        "rate_period_too_long" => format!(
            "rate limit period of {}ms is longer than a day",
            field("periodMs")?
        ),
        "rate_burst_too_long" => format!(
            "RateLimitOptions::burst of {} saves up more than a day of {} calls per {}ms",
            field("burst")?,
            field("limit")?,
            field("periodMs")?
        ),
        "rate_key_reserved" => format!(
            "rate limit key {:?} has the reserved prefix {:?} without RateLimitOptions::allow_reserved_key",
            text("key")?,
            text("prefix")?
        ),
        "lock_key_empty" => "lock key is empty".to_owned(),
        "lock_key_too_long" => format!(
            "lock key is {} bytes, over the limit of {}",
            field("bytes")?,
            field("max")?
        ),
        "lock_key_reserved" => format!(
            "lock key {:?} has the reserved prefix {:?} without LockOptions::allow_reserved_key",
            text("key")?,
            text("prefix")?
        ),
        "lock_concurrency_invalid" => format!(
            "LockOptions::concurrency must be at least 1, got {}",
            field("concurrency")?
        ),
        "lock_lease_invalid" => format!(
            "LockOptions::lease must be from a minute to a day, got {}ms",
            field("leaseTtlMs")?
        ),
        "attribute_key_reserved" => format!(
            "attribute key {:?} has the reserved prefix {:?} without SetAttributesOptions::allow_reserved_attributes",
            text("key")?,
            text("prefix")?
        ),
        "attributes_too_large" => format!(
            "attributes take {} bytes, over the limit of {}",
            field("bytes")?,
            field("max")?
        ),
        _ => return None,
    })
}

/// The `HookOptions` builder method of a `createHook()` option the core
/// names; an option it does not know keeps its name.
fn hook_option(option: &str) -> String {
    let method = match option {
        "metadata" => "metadata",
        "minRetention" => "min_retention",
        "isWebhook" => "is_webhook",
        "experimental_force" => "force",
        "token" => "token",
        other => return other.to_owned(),
    };
    format!("HookOptions::{method}")
}

/// `items` joined as a list: "a", "a or b", "a, b or c".
fn list(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [one] => one.clone(),
        [rest @ .., last] => format!("{} or {last}", rest.join(", ")),
    }
}

/// A field's value as text: a number or a string as it is, anything else
/// as JSON.
struct Shown<'a>(&'a JsonValue);

impl Display for Shown<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            JsonValue::Integer(n) => write!(f, "{n}"),
            JsonValue::Float(n) => write!(f, "{n}"),
            JsonValue::String(text) => f.write_str(text),
            other => f.write_str(&serde_json::to_string(other).map_err(|_| std::fmt::Error)?),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields(pairs: &[(&str, JsonValue)]) -> BTreeMap<String, JsonValue> {
        pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect()
    }

    #[test]
    fn known_codes_are_worded_with_the_sdks_api_names() {
        let worded = error(
            "experimental_lock(): lock key \"$x\" starts with the reserved prefix \"$\"".into(),
            ErrorClass::RangeError,
            "lock_key_reserved",
            &fields(&[("key", "$x".into()), ("prefix", "$".into())]),
        );
        assert_eq!(worded.name(), "RangeError");
        assert_eq!(
            worded.message(),
            "lock key \"$x\" has the reserved prefix \"$\" without LockOptions::allow_reserved_key"
        );
        let worded = error(
            String::new(),
            ErrorClass::Error,
            "start_hook_options",
            &fields(&[(
                "options",
                JsonValue::Array(vec![
                    "metadata".into(),
                    "minRetention".into(),
                    "experimental_force".into(),
                ]),
            )]),
        );
        assert_eq!(
            worded.message(),
            "the run's start hook takes no HookOptions::metadata, HookOptions::min_retention or HookOptions::force"
        );
        let worded = error(
            String::new(),
            ErrorClass::FatalError,
            "attributes_too_large",
            &fields(&[("bytes", 9000u64.into()), ("max", 8192u64.into())]),
        );
        assert!(worded.is_fatal());
        assert_eq!(
            worded.message(),
            "attributes take 9000 bytes, over the limit of 8192"
        );
    }

    #[test]
    fn unknown_codes_and_missing_fields_keep_the_cores_message() {
        let core = "Attribute key must not be empty".to_owned();
        let kept = error(
            core.clone(),
            ErrorClass::FatalError,
            "attributes_invalid",
            &BTreeMap::new(),
        );
        assert_eq!(kept.message(), core);
        let kept = error(
            core.clone(),
            ErrorClass::RangeError,
            "lock_key_too_long",
            &BTreeMap::new(),
        );
        assert_eq!(kept.message(), core);
    }
}
