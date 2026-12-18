//! Rate limits: a port of `@workflow/world`'s `rate-limits.ts`, the GCRA
//! rules a World reserves rate limit slots by. Each key's next free slot
//! (its theoretical arrival time, `tat`) is kept in epoch microseconds.

use crate::locks::{json_string, utf16_prefix};

/// The longest rate limit key, in UTF-8 bytes.
const MAX_RATE_KEY_BYTES: usize = 512;
/// Keys with this prefix are reserved for the SDK's own libraries.
const RESERVED_KEY_PREFIX: &str = "$";
/// The longest period: a day.
const MAX_RATE_PERIOD_MS: u64 = 24 * 60 * 60 * 1000;
/// The grace a woken call has to acquire, and its bounds.
const RATE_GRACE_FLOOR_MS: f64 = 5_000.0;
const RATE_GRACE_PERIOD_SHARE: f64 = 0.1;
const RATE_GRACE_MAX_MS: f64 = 60_000.0;
const RATE_GRACE_MAX_DOUBLING: f64 = 4.0;
/// The most times a call is reserved again for waking late.
pub(crate) const RATE_MAX_LATE_WAKES: u32 = 2;
/// The longest a call waits for its slot: 30 days.
pub(crate) const MAX_RATE_WAIT_MS: i64 = 30 * 24 * 60 * 60 * 1000;
/// JavaScript's largest safe integer.
const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;

/// What a rate limit call asks for.
#[derive(Clone, Debug)]
pub(crate) struct RateCall {
    pub(crate) key: String,
    pub(crate) limit: u64,
    pub(crate) period_ms: u64,
    pub(crate) burst: Option<u64>,
}

/// `assertRateLimitKeyAllowed`.
pub(crate) fn check_key_allowed(key: &str, allow_reserved_key: bool) -> Result<(), String> {
    if !allow_reserved_key && key.starts_with(RESERVED_KEY_PREFIX) {
        return Err(format!(
            "rate limit key {} starts with the reserved prefix \"{RESERVED_KEY_PREFIX}\": that namespace is reserved for Workflow SDK libraries. Set {{ allowReservedKey: true }} only if your caller is one.",
            json_string(&utf16_prefix(key, 64))
        ));
    }
    Ok(())
}

/// `validateRateLimitCall`.
pub(crate) fn validate(call: &RateCall) -> Result<(), String> {
    if call.key.is_empty() {
        return Err("rate limit key must be a non-empty string".into());
    }
    if call.key.len() > MAX_RATE_KEY_BYTES {
        return Err(format!(
            "rate limit key is {} bytes, more than the {MAX_RATE_KEY_BYTES} allowed",
            call.key.len()
        ));
    }
    if call.limit < 1 || call.limit > MAX_SAFE_INTEGER as u64 {
        return Err(format!(
            "rate limit must be a positive integer, got {}",
            call.limit
        ));
    }
    if call.period_ms < 1 || call.period_ms > MAX_SAFE_INTEGER as u64 {
        return Err(format!(
            "rate limit period must be a positive whole number of milliseconds, got {}",
            call.period_ms
        ));
    }
    if call.period_ms > MAX_RATE_PERIOD_MS {
        return Err(format!(
            "rate limit period of {}ms is longer than the 24 hours allowed",
            call.period_ms
        ));
    }
    if let Some(burst) = call.burst {
        if burst < 1 || burst > MAX_SAFE_INTEGER as u64 {
            return Err(format!(
                "rate limit burst must be a whole number of at least 1, got {burst}"
            ));
        }
        if (burst as u128 - 1) * call.period_ms as u128
            > MAX_RATE_PERIOD_MS as u128 * call.limit as u128
        {
            return Err(format!(
                "rate limit burst of {burst} saves up more than 24 hours of a limit of {} per {}ms",
                call.limit, call.period_ms
            ));
        }
    }
    Ok(())
}

/// `rateLimitIntervalUs`: the time one slot takes.
pub(crate) fn interval_us(call: &RateCall) -> i64 {
    ((call.period_ms as f64 * 1000.0 / call.limit as f64).ceil() as i64).max(1)
}

/// `rateLimitToleranceUs`: how far ahead of its tat a key admits, from its
/// burst.
pub(crate) fn tolerance_us(call: &RateCall) -> i64 {
    let burst = call.burst.unwrap_or(1) as f64;
    let exact_us = ((burst - 1.0) * call.period_ms as f64 * 1000.0 / call.limit as f64).ceil();
    let by_interval = (burst - 1.0) * interval_us(call) as f64;
    by_interval.min((call.period_ms as f64 * 1000.0).max(exact_us)) as i64
}

/// What `decideRateLimit` decided.
pub(crate) enum RateDecision {
    Reserved { acquire_at_us: i64, tat_us: i64 },
    DeadlineExceeded { would_acquire_at_us: i64 },
}

/// `decideRateLimit`: reserves the key's next slot unless it comes after
/// the deadline.
pub(crate) fn decide(
    tat_us: Option<i64>,
    interval_us: i64,
    tolerance_us: i64,
    now_us: i64,
    deadline_us: i64,
) -> RateDecision {
    let acquire_at_us = match tat_us {
        None => now_us,
        Some(tat) => now_us.max(tat - tolerance_us),
    };
    let deadline_us = deadline_us.min(MAX_SAFE_INTEGER - interval_us - tolerance_us);
    if acquire_at_us > deadline_us {
        return RateDecision::DeadlineExceeded {
            would_acquire_at_us: acquire_at_us,
        };
    }
    RateDecision::Reserved {
        acquire_at_us,
        tat_us: tat_us.unwrap_or(now_us).max(now_us) + interval_us,
    }
}

/// What a woken call does (`decideRateWake`).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Wake {
    Acquire,
    AcquireLate,
    ReserveAgain,
    Fail,
}

/// `decideRateWake`: whether a call woken at `now_ms` for its slot at
/// `acquire_at_ms` acquires, is reserved again or fails.
pub(crate) fn decide_wake(
    acquire_at_ms: i64,
    now_ms: i64,
    period_ms: u64,
    late_wakes: u32,
    expires_at_ms: i64,
) -> Wake {
    let late_by_ms = (now_ms - acquire_at_ms) as f64;
    if late_by_ms <= grace_ms(period_ms, late_wakes) {
        return Wake::Acquire;
    }
    if late_wakes < RATE_MAX_LATE_WAKES || late_by_ms > late_admit_max_ms(period_ms) {
        return Wake::ReserveAgain;
    }
    if now_ms > expires_at_ms {
        Wake::Fail
    } else {
        Wake::AcquireLate
    }
}

/// `rateGraceMs`.
fn grace_ms(period_ms: u64, late_wakes: u32) -> f64 {
    let first =
        (period_ms as f64 * RATE_GRACE_PERIOD_SHARE).clamp(RATE_GRACE_FLOOR_MS, RATE_GRACE_MAX_MS);
    (first * 2f64.powi(late_wakes as i32)).min(first * RATE_GRACE_MAX_DOUBLING)
}

/// `rateLateAdmitMaxMs`.
fn late_admit_max_ms(period_ms: u64) -> f64 {
    grace_ms(period_ms, RATE_MAX_LATE_WAKES) + period_ms as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(limit: u64, period_ms: u64, burst: Option<u64>) -> RateCall {
        RateCall {
            key: "k".into(),
            limit,
            period_ms,
            burst,
        }
    }

    #[test]
    fn slots_follow_the_interval() {
        let call = call(2, 1_000, None);
        let interval = interval_us(&call);
        assert_eq!(interval, 500_000);
        let RateDecision::Reserved {
            acquire_at_us,
            tat_us,
        } = decide(None, interval, 0, 0, i64::MAX)
        else {
            panic!("reserved");
        };
        assert_eq!((acquire_at_us, tat_us), (0, 500_000));
        let RateDecision::Reserved { acquire_at_us, .. } =
            decide(Some(tat_us), interval, 0, 0, i64::MAX)
        else {
            panic!("reserved");
        };
        assert_eq!(acquire_at_us, 500_000);
        assert!(matches!(
            decide(Some(tat_us), interval, 0, 0, 100),
            RateDecision::DeadlineExceeded { .. }
        ));
    }

    #[test]
    fn a_burst_admits_ahead_of_the_tat() {
        let call = call(1, 1_000, Some(3));
        assert_eq!(tolerance_us(&call), 2_000_000);
    }

    #[test]
    fn late_wakes_reserve_again_then_fail_past_the_deadline() {
        assert_eq!(decide_wake(0, 5_000, 1_000, 0, 100_000), Wake::Acquire);
        assert_eq!(decide_wake(0, 6_000, 1_000, 0, 100_000), Wake::ReserveAgain);
        assert_eq!(decide_wake(0, 21_000, 1_000, 2, 100_000), Wake::AcquireLate);
        assert_eq!(decide_wake(0, 21_000, 1_000, 2, 10_000), Wake::Fail);
    }
}
