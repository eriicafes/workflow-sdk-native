//! The environment variables a World's configuration falls back to.

#[cfg(any(feature = "local", feature = "postgres"))]
use std::{str::FromStr, time::Duration};

use super::{SPEC_VERSION_MAX_SUPPORTED, SPEC_VERSION_MIN_SUPPORTED};
use crate::Error;

/// A variable's value without the space around it, unless it is empty.
pub(crate) fn var(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

/// A variable's number, unless it is zero or not one.
#[cfg(any(feature = "local", feature = "postgres"))]
pub(crate) fn positive<T: FromStr + Default + PartialOrd>(name: &str) -> Option<T> {
    var(name)?
        .parse()
        .ok()
        .filter(|value| *value > T::default())
}

/// A variable's number of days, unless it is not one.
#[cfg(any(feature = "local", feature = "postgres"))]
pub(crate) fn days(name: &str) -> Option<Duration> {
    let days: f64 = var(name)?.parse().ok()?;
    Duration::try_from_secs_f64(days * 86_400.0).ok()
}

/// The spec version of the runs a World creates: `WORKFLOW_SPEC_VERSION`'s,
/// up to `minted`, the version the World's capabilities allow, which is also
/// the default.
pub(crate) fn spec_version(minted: u32) -> Result<u32, Error> {
    spec_version_of(var("WORKFLOW_SPEC_VERSION"), minted)
}

fn spec_version_of(value: Option<String>, minted: u32) -> Result<u32, Error> {
    let Some(value) = value else {
        return Ok(minted);
    };
    let version: u32 = value
        .parse()
        .ok()
        .filter(|version| (SPEC_VERSION_MIN_SUPPORTED..=SPEC_VERSION_MAX_SUPPORTED).contains(version))
        .ok_or_else(|| {
            Error::new(format!(
                "WORKFLOW_SPEC_VERSION must be an integer from {SPEC_VERSION_MIN_SUPPORTED} to {SPEC_VERSION_MAX_SUPPORTED}, got {value:?}"
            ))
        })?;
    if version > minted {
        tracing::warn!(
            "Ignoring WORKFLOW_SPEC_VERSION={version}: the World's capabilities allow new runs up to spec version {minted}"
        );
    }
    Ok(version.min(minted))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_spec_version_stays_in_the_supported_range() {
        let read = |value: &str, minted| spec_version_of(Some(value.to_owned()), minted).ok();
        assert_eq!(spec_version_of(None, 11).ok(), Some(11));
        assert_eq!(read("9", 11), Some(9));
        assert_eq!(read("11", 11), Some(11));
        assert_eq!(read("11", 9), Some(9));
        for refused in ["8", "12", "-1", "9.5", "latest"] {
            assert_eq!(read(refused, 11), None, "{refused}");
        }
    }
}
