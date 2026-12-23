//! Run ID checks: a port of `@workflow/world`'s `ulid.ts`.

use crate::protocol::time::Timestamp;

/// How far in the past a run ID's time may be: 24 hours, for the resilient
/// start's delayed messages.
const PAST_THRESHOLD_MS: i64 = 24 * 60 * 60 * 1000;
/// How far in the future a run ID's time may be: 5 minutes of clock skew.
const FUTURE_THRESHOLD_MS: i64 = 5 * 60 * 1000;
/// Characters in a ULID.
const ULID_LENGTH: usize = 26;
/// Leading zeros a slot-numbered event ID body carries.
const SLOT_LEADING_ZEROS: usize = 10;

/// `validateUlidTimestamp(runId, 'wrun_')`: refuses a run ID that is not a
/// ULID or whose time is too far from `now`, with the SDK's message.
pub fn validate_run_id(run_id: &str, now: Timestamp) -> Result<(), String> {
    let raw = run_id.strip_prefix("wrun_").unwrap_or(run_id);
    let Some(time) = time_of(raw) else {
        return Err(format!("Invalid runId: \"{run_id}\" is not a valid ULID"));
    };
    let diff = now.0 - time;
    if (diff > 0 && diff <= PAST_THRESHOLD_MS) || (diff <= 0 && -diff <= FUTURE_THRESHOLD_MS) {
        return Ok(());
    }
    let (direction, threshold) = if diff > 0 {
        ("past", PAST_THRESHOLD_MS)
    } else {
        ("future", FUTURE_THRESHOLD_MS)
    };
    Err(format!(
        "Invalid runId timestamp: embedded timestamp is {}s in the {direction} (threshold: {}s)",
        round_div(diff.abs(), 1000),
        round_div(threshold, 1000),
    ))
}

/// `ulidToDate`: the time a ULID holds, in milliseconds, with the region
/// tag bit cleared, or `None` for a string that is not one or is a
/// slot-numbered body.
pub fn time_of(ulid: &str) -> Option<i64> {
    let bytes = ulid.as_bytes();
    if bytes.len() != ULID_LENGTH || is_slot_body(bytes) {
        return None;
    }
    let mut digits = [0u8; ULID_LENGTH];
    for (digit, &byte) in digits.iter_mut().zip(bytes) {
        *digit = crockford(byte)?;
    }
    // The first character holds the time's top 3 bits. The highest is the
    // region tag bit of `@workflow/world-vercel`'s tagged run IDs, which
    // `runIdCreatedAt` clears before it reads the time.
    if digits[0] > 7 {
        return None;
    }
    digits[0] &= 0b011;
    let time = digits[..10]
        .iter()
        .fold(0i64, |time, &digit| time * 32 + i64::from(digit));
    Some(time)
}

/// A slot body: 26 decimal digits, the first ten zeros.
fn is_slot_body(bytes: &[u8]) -> bool {
    bytes[..SLOT_LEADING_ZEROS].iter().all(|&byte| byte == b'0')
        && bytes[SLOT_LEADING_ZEROS..].iter().all(u8::is_ascii_digit)
}

/// A Crockford base32 digit's value, either case, without I, L, O and U.
fn crockford(byte: u8) -> Option<u8> {
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let upper = byte.to_ascii_uppercase();
    ALPHABET
        .iter()
        .position(|&letter| letter == upper)
        .map(|value| value as u8)
}

/// `Math.round(a / b)` for nonnegative `a`.
fn round_div(numerator: i64, denominator: i64) -> i64 {
    (numerator + denominator / 2) / denominator
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_ulid_times() {
        assert_eq!(time_of("01ARYZ6S41TSV4RRFFQ69G5FAV"), Some(1469918176385));
        assert_eq!(time_of("00000000000000000000000001"), None);
        assert_eq!(time_of("8ZZZZZZZZZZZZZZZZZZZZZZZZZ"), None);
        assert_eq!(time_of("01ARYZ6S41TSV4RRFFQ69G5FAU"), None);
        // A region-tagged ID: the time's top bit set.
        assert_eq!(time_of("41ARYZ6S41TSV4RRFFQ69G5FAV"), Some(1469918176385));
    }

    #[test]
    fn refuses_run_ids_far_from_now() {
        let id = "wrun_01ARYZ6S41TSV4RRFFQ69G5FAV";
        let at = 1469918176385;
        assert_eq!(validate_run_id(id, Timestamp(at + 1000)), Ok(()));
        assert_eq!(validate_run_id(id, Timestamp(at - 1000)), Ok(()));
        assert_eq!(
            validate_run_id(id, Timestamp(at - 600_000)),
            Err("Invalid runId timestamp: embedded timestamp is 600s in the future (threshold: 300s)".into())
        );
        assert_eq!(
            validate_run_id("wrun_x", Timestamp(at)),
            Err("Invalid runId: \"wrun_x\" is not a valid ULID".into())
        );
    }
}
