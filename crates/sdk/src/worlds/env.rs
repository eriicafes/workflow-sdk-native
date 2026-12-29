//! The environment variables a World's configuration falls back to.

use std::str::FromStr;
use std::time::Duration;

use workflow_sdk_rs_core::protocol::SPEC_VERSION_LOCKS;

/// The lowest spec version `WORKFLOW_SPEC_VERSION` may ask for.
const SPEC_VERSION_SUPPORTS_SLOT_IDENTITY: u32 = 6;

/// The spec version an unusable `WORKFLOW_SPEC_VERSION` falls back to.
const SPEC_VERSION_DEFAULT_MINTED: u32 = 8;

/// A variable's value without the space around it, unless it is empty.
pub(crate) fn var(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

/// A variable's number, unless it is zero or not one.
pub(crate) fn positive<T: FromStr + Default + PartialOrd>(name: &str) -> Option<T> {
    var(name)?
        .parse()
        .ok()
        .filter(|value| *value > T::default())
}

/// A variable's number of days, unless it is not one.
pub(crate) fn days(name: &str) -> Option<Duration> {
    let days: f64 = var(name)?.parse().ok()?;
    Duration::try_from_secs_f64(days * 86_400.0).ok()
}

/// The spec version `WORKFLOW_SPEC_VERSION` gives new runs.
pub(crate) fn spec_version() -> Option<u32> {
    let version = var("WORKFLOW_SPEC_VERSION")?;
    Some(
        version
            .parse()
            .ok()
            .filter(|version| {
                (SPEC_VERSION_SUPPORTS_SLOT_IDENTITY..=SPEC_VERSION_LOCKS).contains(version)
            })
            .unwrap_or(SPEC_VERSION_DEFAULT_MINTED),
    )
}
