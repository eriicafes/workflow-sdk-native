//! The run's seeded generator.
//!
//! Every ID, token and random value a run's workflow code uses is drawn from
//! one generator seeded with the run, so each replay draws the same values in
//! the same order. The generator is seedrandom's ARC4, seeded with
//! `<run ID>:<workflow name>:<deployment ID>`. Correlation IDs are monotonic
//! ULIDs at the run's creation time: the first draws 16 values and each later
//! one is the previous ULID plus one, drawing nothing. Hook tokens are 21
//! characters of Nano ID's URL alphabet read from the end of 34 drawn bytes.

use std::fmt;

/// Nano ID's URL alphabet, in the order Nano ID uses it.
pub const HOOK_TOKEN_ALPHABET: &[u8; 64] =
    b"useandom-26T198340PX75pxJACKVERYMINDBUSHWOLF_GQZbfghjklqvwyzrict";

const ULID_ENCODING: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const ULID_TIME_LENGTH: usize = 10;
const ULID_RANDOM_LENGTH: usize = 16;
const HOOK_TOKEN_BATCH: usize = 34;
const HOOK_TOKEN_LENGTH: usize = 21;

/// The generator of one run.
#[derive(Clone)]
pub struct RunSeed {
    random: Arc4,
    time: u64,
    last: [u8; ULID_RANDOM_LENGTH],
    minted: bool,
}

/// Why a seed or a draw failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SeedError {
    /// The run ID is not `wrun_` and a ULID.
    InvalidRunId(String),
    /// The run's monotonic ULIDs ran out.
    UlidOverflow,
}

impl fmt::Display for SeedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SeedError::InvalidRunId(id) => write!(f, "run ID {id:?} is not \"wrun_\" and a ULID"),
            SeedError::UlidOverflow => f.write_str("correlation ID sequence overflowed"),
        }
    }
}

impl std::error::Error for SeedError {}

impl RunSeed {
    /// Returns the generator of a run. The run ID must be `wrun_` and a ULID,
    /// whose time is the time of the run's correlation IDs.
    pub fn new(run_id: &str, workflow_name: &str, deployment_id: &str) -> Result<Self, SeedError> {
        let time = run_created_at(run_id)?;
        let seed = format!("{run_id}:{workflow_name}:{deployment_id}");
        Ok(RunSeed {
            random: Arc4::new(&seed),
            time,
            last: [0; ULID_RANDOM_LENGTH],
            minted: false,
        })
    }

    /// Returns the next value in [0, 1).
    pub fn float(&mut self) -> f64 {
        self.random.next()
    }

    /// Fills `out` with drawn bytes, each the floor of a value times 256.
    pub fn fill_bytes(&mut self, out: &mut [u8]) {
        for byte in out {
            *byte = (self.random.next() * 256.0) as u8;
        }
    }

    /// Returns the next correlation ULID.
    pub fn ulid(&mut self) -> Result<String, SeedError> {
        if !self.minted {
            // Each drawn character is prepended, so the first draw ends last.
            for index in (0..ULID_RANDOM_LENGTH).rev() {
                let position = (self.random.next() * 32.0) as usize % 32;
                self.last[index] = ULID_ENCODING[position];
            }
            self.minted = true;
        } else if !increment_base32(&mut self.last) {
            return Err(SeedError::UlidOverflow);
        }
        let mut id = [0u8; ULID_TIME_LENGTH + ULID_RANDOM_LENGTH];
        let mut time = self.time;
        for index in (0..ULID_TIME_LENGTH).rev() {
            id[index] = ULID_ENCODING[(time % 32) as usize];
            time /= 32;
        }
        id[ULID_TIME_LENGTH..].copy_from_slice(&self.last);
        Ok(String::from_utf8(id.to_vec()).expect("ULID characters are ASCII"))
    }

    /// Returns the next hook token.
    pub fn hook_token(&mut self) -> String {
        let mut random = [0u8; HOOK_TOKEN_BATCH];
        self.fill_bytes(&mut random);
        (0..HOOK_TOKEN_LENGTH)
            .map(|index| {
                HOOK_TOKEN_ALPHABET[(random[HOOK_TOKEN_BATCH - 1 - index] & 63) as usize] as char
            })
            .collect()
    }
}

/// A version 4 UUID made from values in [0, 1) as the Workflow SDK's
/// sandbox makes `crypto.randomUUID`: 31 values, one for each of its 36
/// characters but the hyphens at 8, 13, 18 and 23 and the `4` at 14; at 19
/// one of `89ab`, and elsewhere a hex digit.
pub fn uuid(mut value: impl FnMut() -> f64) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(36);
    for position in 0..36 {
        match position {
            8 | 13 | 18 | 23 => out.push('-'),
            14 => out.push('4'),
            19 => out.push(HEX[8 + (value() * 4.0).floor() as usize % 4] as char),
            _ => out.push(HEX[(value() * 16.0).floor() as usize % 16] as char),
        }
    }
    out
}

/// Returns the creation time encoded in a run ID, in Unix milliseconds: the
/// time of its ULID with the region tag bit cleared.
pub fn run_created_at(run_id: &str) -> Result<u64, SeedError> {
    let invalid = || SeedError::InvalidRunId(run_id.to_owned());
    // ULIDs are Crockford base32, read in either case as oklog/ulid reads them.
    let ulid = run_id.strip_prefix("wrun_").ok_or_else(invalid)?;
    let bytes = ulid.as_bytes();
    if bytes.len() != ULID_TIME_LENGTH + ULID_RANDOM_LENGTH {
        return Err(invalid());
    }
    let mut value: u128 = 0;
    for &byte in bytes {
        let upper = byte.to_ascii_uppercase();
        let digit = ULID_ENCODING
            .iter()
            .position(|&c| c == upper)
            .ok_or_else(invalid)?;
        value = (value << 5) | digit as u128;
    }
    // 26 characters hold 130 bits; a ULID uses 128, so the first is at most 7.
    if bytes[0] > b'7' {
        return Err(invalid());
    }
    let time = (value >> 80) as u64;
    Ok(time & !(0x80 << 40))
}

/// Returns the time of a ULID in Unix milliseconds, as the `ulid` package's
/// `decodeTime` reads it: 26 characters whose first ten are Crockford base32
/// in either case, holding at most 48 bits.
pub fn ulid_time(ulid: &str) -> Option<i64> {
    let bytes = ulid.as_bytes();
    if bytes.len() != ULID_TIME_LENGTH + ULID_RANDOM_LENGTH {
        return None;
    }
    let mut time: i64 = 0;
    for &byte in &bytes[..ULID_TIME_LENGTH] {
        let upper = byte.to_ascii_uppercase();
        let digit = ULID_ENCODING.iter().position(|&c| c == upper)?;
        time = time * 32 + digit as i64;
    }
    (time < 1 << 48).then_some(time)
}

/// Adds one to a base32 value in place and reports false when every
/// character was already the last of the alphabet.
fn increment_base32(value: &mut [u8]) -> bool {
    for byte in value.iter_mut().rev() {
        let position = ULID_ENCODING.iter().position(|c| c == byte).unwrap_or(0);
        if position < ULID_ENCODING.len() - 1 {
            *byte = ULID_ENCODING[position + 1];
            return true;
        }
        *byte = ULID_ENCODING[0];
    }
    false
}

/// seedrandom's default generator: RC4 keyed by the seed's UTF-16 code
/// units, with its first 256 outputs dropped, producing doubles with 52
/// random bits.
#[derive(Clone)]
struct Arc4 {
    i: u8,
    j: u8,
    s: [u8; 256],
}

impl Arc4 {
    fn new(seed: &str) -> Self {
        let mut key: Vec<u32> = Vec::new();
        let mut smear: u32 = 0;
        for (index, unit) in seed.encode_utf16().enumerate() {
            let slot = index & 255;
            if slot == key.len() {
                key.push(0);
            }
            smear ^= key[slot] * 19;
            key[slot] = (smear + unit as u32) & 255;
        }
        if key.is_empty() {
            key.push(0);
        }
        let mut s = [0u8; 256];
        for (index, value) in s.iter_mut().enumerate() {
            *value = index as u8;
        }
        let mut j: u32 = 0;
        for index in 0..256 {
            let t = s[index];
            j = (j + key[index % key.len()] + t as u32) & 255;
            s[index] = s[j as usize];
            s[j as usize] = t;
        }
        let mut arc4 = Arc4 { i: 0, j: 0, s };
        arc4.output(256);
        arc4
    }

    /// Returns the next `count` outputs as one big-endian number.
    fn output(&mut self, count: usize) -> f64 {
        let mut result = 0.0;
        for _ in 0..count {
            self.i = self.i.wrapping_add(1);
            let t = self.s[self.i as usize];
            self.j = self.j.wrapping_add(t);
            self.s[self.i as usize] = self.s[self.j as usize];
            self.s[self.j as usize] = t;
            let index = self.s[self.i as usize].wrapping_add(t);
            result = result * 256.0 + self.s[index as usize] as f64;
        }
        result
    }

    /// Returns a value in [0, 1).
    fn next(&mut self) -> f64 {
        const SIGNIFICANCE: f64 = (1u64 << 52) as f64;
        const OVERFLOW: f64 = (1u64 << 53) as f64;
        let mut n = self.output(6);
        let mut d = (1u64 << 48) as f64;
        let mut x = 0.0;
        while n < SIGNIFICANCE {
            n = (n + x) * 256.0;
            d *= 256.0;
            x = self.output(1);
        }
        while n >= OVERFLOW {
            n /= 2.0;
            d /= 2.0;
            x = ((x as u32) >> 1) as f64;
        }
        (n + x) / d
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_other_run_ids() {
        for id in [
            "",
            "01JQ8Z5K3M4N5P6Q7R8S9T0VWX",
            "wrun_",
            "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VW",
            "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWXY",
            "wrun_81JQ8Z5K3M4N5P6Q7R8S9T0VWX",
            "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWU",
        ] {
            assert!(run_created_at(id).is_err(), "{id}");
        }
    }

    #[test]
    fn reads_a_ulid_time_as_decode_time_does() {
        assert_eq!(ulid_time("01ARZ3NDEKTSV4RRFFQ69G5FAV"), Some(1469922850259));
        assert_eq!(ulid_time("01arz3ndektsv4rrffq69g5fav"), Some(1469922850259));
        assert_eq!(ulid_time("01ARZ3NDEK"), None);
        assert_eq!(ulid_time("01ARZ3NDEU TSV4RRFFQ69G5FA"), None);
        assert_eq!(ulid_time("8ZZZZZZZZZTSV4RRFFQ69G5FAV"), None);
    }

    #[test]
    fn ulid_overflow_is_an_error() {
        let mut seed = RunSeed::new("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX", "w", "").unwrap();
        seed.ulid().unwrap();
        seed.last = [b'Z'; ULID_RANDOM_LENGTH];
        assert_eq!(seed.ulid(), Err(SeedError::UlidOverflow));
    }
}
