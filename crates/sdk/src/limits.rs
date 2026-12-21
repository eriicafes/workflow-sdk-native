//! The execution limits a delivery reads from the environment, as the
//! Workflow SDK sets them.

use std::collections::HashSet;
use std::sync::{Mutex, OnceLock};

use crate::Limits;
use workflow_native_core::protocol::time::Millis;

/// The most steps `WORKFLOW_MAX_INLINE_STEPS` may set, as the Workflow SDK's
/// `MAX_MAX_INLINE_STEPS`.
const MAX_INLINE_STEPS_LIMIT: u32 = 16;

/// Returns `limits` with each limit it leaves unset that the environment
/// sets filled in from it.
pub(crate) fn with_env(limits: &Limits) -> Limits {
    with_vars(limits, |name| std::env::var(name).ok())
}

/// Returns `limits` with each limit it leaves unset filled in from the
/// variables `var` reads:
///
/// - `WORKFLOW_MAX_INLINE_STEPS`: how many new steps an orchestrator runs
///   inline at once, clamped to 16.
/// - `WORKFLOW_V2_TIMEOUT_MS`: how long an orchestrator runs steps inline,
///   when it is a positive number.
/// - `WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS`: how long before the end of
///   that window it stops starting them, when it is a nonnegative number.
/// - `WORKFLOW_REPLAY_TIMEOUT_MS`: how long one replay may run.
/// - `WORKFLOW_MAX_EVENTS_OVERRIDE`: the most events a run may record.
///
/// An invalid value is ignored, with a warning for those the Workflow SDK
/// warns about.
pub(crate) fn with_vars(limits: &Limits, var: impl Fn(&str) -> Option<String>) -> Limits {
    let var = |name: &str| var(name).filter(|value| !value.is_empty());
    let mut limits = limits.clone();
    limits.max_inline_steps = limits
        .max_inline_steps
        .or_else(|| var("WORKFLOW_MAX_INLINE_STEPS").and_then(|raw| max_inline_steps(&raw)));
    limits.max_inline_steps_duration = limits.max_inline_steps_duration.or_else(|| {
        var("WORKFLOW_V2_TIMEOUT_MS")
            .and_then(|raw| millis(&raw))
            .filter(|ms| ms.0 > 0)
    });
    limits.inline_step_deadline_margin = limits
        .inline_step_deadline_margin
        .or_else(|| var("WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS").and_then(|raw| millis(&raw)));
    limits.replay_timeout = limits.replay_timeout.or_else(|| {
        var("WORKFLOW_REPLAY_TIMEOUT_MS").and_then(|raw| {
            let timeout = millis(&raw).filter(|ms| ms.0 > 0);
            if timeout.is_none() {
                warn_once(
                    &raw,
                    "ignoring WORKFLOW_REPLAY_TIMEOUT_MS: not a positive finite number; using default",
                );
            }
            timeout
        })
    });
    limits.max_events = limits.max_events.or_else(|| {
        var("WORKFLOW_MAX_EVENTS_OVERRIDE").and_then(|raw| {
            let limit = raw.trim().parse::<u32>().ok().filter(|&n| n > 0);
            if limit.is_none() {
                warn_once(
                    &raw,
                    "ignoring WORKFLOW_MAX_EVENTS_OVERRIDE: not a positive integer; using the World's limit",
                );
            }
            limit
        })
    });
    limits
}

/// Reads `WORKFLOW_MAX_INLINE_STEPS`, clamped to 16.
fn max_inline_steps(raw: &str) -> Option<u32> {
    let Ok(steps) = raw.trim().parse::<u64>() else {
        warn_once(
            raw,
            "ignoring WORKFLOW_MAX_INLINE_STEPS: not a nonnegative integer; using default",
        );
        return None;
    };
    if steps > u64::from(MAX_INLINE_STEPS_LIMIT) {
        warn_once(raw, "WORKFLOW_MAX_INLINE_STEPS above maximum; clamped");
        return Some(MAX_INLINE_STEPS_LIMIT);
    }
    Some(steps as u32)
}

/// Reads a nonnegative finite number of milliseconds, dropping any fraction.
fn millis(raw: &str) -> Option<Millis> {
    let ms = raw.trim().parse::<f64>().ok()?;
    (ms.is_finite() && ms >= 0.0 && ms <= u64::MAX as f64).then_some(Millis(ms as u64))
}

/// Logs `message` once per process for each ignored value `raw`.
fn warn_once(raw: &str, message: &str) {
    static WARNED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let key = format!("{message}\0{raw}");
    let mut warned = WARNED
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if warned.insert(key) {
        tracing::warn!(value = raw, "{message}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_limits_from_the_environment() {
        let limits = with_vars(
            &Limits::default(),
            vars(&[
                ("WORKFLOW_MAX_INLINE_STEPS", "5"),
                ("WORKFLOW_V2_TIMEOUT_MS", "90000"),
                ("WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS", "0"),
                ("WORKFLOW_REPLAY_TIMEOUT_MS", "120000.5"),
                ("WORKFLOW_MAX_EVENTS_OVERRIDE", "1000"),
            ]),
        );
        assert_eq!(limits.max_inline_steps, Some(5));
        assert_eq!(limits.max_inline_steps_duration, Some(Millis(90_000)));
        assert_eq!(limits.inline_step_deadline_margin, Some(Millis(0)));
        assert_eq!(limits.replay_timeout, Some(Millis(120_000)));
        assert_eq!(limits.max_events, Some(1000));
    }

    #[test]
    fn keeps_the_limits_already_set() {
        let set = Limits {
            max_inline_steps: Some(0),
            replay_timeout: Some(Millis(60_000)),
            ..Limits::default()
        };
        let limits = with_vars(
            &set,
            vars(&[
                ("WORKFLOW_MAX_INLINE_STEPS", "5"),
                ("WORKFLOW_REPLAY_TIMEOUT_MS", "120000"),
            ]),
        );
        assert_eq!(limits, set);
    }

    #[test]
    fn clamps_the_inline_steps_to_16() {
        let limits = with_vars(
            &Limits::default(),
            vars(&[("WORKFLOW_MAX_INLINE_STEPS", "40")]),
        );
        assert_eq!(limits.max_inline_steps, Some(16));
    }

    #[test]
    fn ignores_invalid_values() {
        for (name, value) in [
            ("WORKFLOW_MAX_INLINE_STEPS", "-1"),
            ("WORKFLOW_MAX_INLINE_STEPS", "two"),
            ("WORKFLOW_V2_TIMEOUT_MS", "0"),
            ("WORKFLOW_V2_TIMEOUT_MS", "inf"),
            ("WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS", "-5"),
            ("WORKFLOW_REPLAY_TIMEOUT_MS", "0"),
            ("WORKFLOW_REPLAY_TIMEOUT_MS", "NaN"),
            ("WORKFLOW_MAX_EVENTS_OVERRIDE", "0"),
            ("WORKFLOW_MAX_EVENTS_OVERRIDE", "1.5"),
            ("WORKFLOW_MAX_EVENTS_OVERRIDE", ""),
        ] {
            let limits = with_vars(&Limits::default(), vars(&[(name, value)]));
            assert_eq!(limits, Limits::default(), "{name}={value:?}");
        }
    }

    /// Returns a variable reader over `pairs`.
    fn vars(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let pairs: Vec<(String, String)> = pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        move |name| {
            pairs
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, value)| value.clone())
        }
    }
}
