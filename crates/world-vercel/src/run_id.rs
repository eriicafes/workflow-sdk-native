//! Run IDs tagged with their region, as `@workflow/world-vercel` mints them
//! (`createRunId`): a ULID whose top bit marks the tag, with the region in
//! bits 7..2 of byte 6 and a 5-bit version across byte 6 and byte 7. The
//! World routes a run's messages to its region's queue.

/// The prefix of a run ID.
pub const RUN_ID_PREFIX: &str = "wrun_";

/// The region a run is created in when none is known.
pub const DEFAULT_REGION: &str = "iad1";

/// The tag version this client writes.
pub const CURRENT_VERSION: u8 = 1;

/// Vercel's compute regions and the IDs run IDs carry for them. ID 0 is
/// the unknown region.
pub const REGIONS: [(&str, u8); 23] = [
    ("iad1", 1),
    ("sfo1", 2),
    ("pdx1", 3),
    ("cle1", 4),
    ("yul1", 5),
    ("gru1", 6),
    ("dub1", 7),
    ("lhr1", 8),
    ("cdg1", 9),
    ("fra1", 10),
    ("bru1", 11),
    ("arn1", 12),
    ("hel1", 13),
    ("zrh1", 14),
    ("cpt1", 15),
    ("dxb1", 16),
    ("bom1", 17),
    ("sin1", 18),
    ("hkg1", 19),
    ("hnd1", 20),
    ("icn1", 21),
    ("kix1", 22),
    ("syd1", 23),
];

/// Mints run IDs, each greater than the last, as the SDK's monotonic
/// factory does.
#[derive(Debug, Default)]
pub struct RunIds {
    last: Option<String>,
}

impl RunIds {
    /// A factory that has minted nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Mints a run ID in `region` (the default region when it is not a known
    /// one) from the time `millis` and 10 random bytes.
    pub fn next(&mut self, region: &str, millis: i64, random: [u8; 10]) -> String {
        let region_id = region_id(region).unwrap_or(1);
        let mut bytes = [0u8; 16];
        bytes[..6].copy_from_slice(&(millis.max(0) as u64).to_be_bytes()[2..]);
        bytes[6..].copy_from_slice(&random);
        let mut candidate = tag(bytes, region_id, CURRENT_VERSION);
        if let Some((last, mut previous)) = self
            .last
            .as_ref()
            .and_then(|last| Some((last, ulid_bytes(last)?)))
        {
            while candidate.as_str() <= last.as_str() {
                // Past the last ID's time, as the SDK bumps it.
                for byte in previous[..6].iter_mut().rev() {
                    let (sum, carry) = byte.overflowing_add(1);
                    *byte = sum;
                    if !carry {
                        break;
                    }
                }
                candidate = tag(previous, region_id, CURRENT_VERSION);
            }
        }
        self.last = Some(candidate.clone());
        format!("{RUN_ID_PREFIX}{candidate}")
    }
}

/// Tags a ULID with a region ID and a version, as `encode` does.
pub fn encode(ulid: &str, region_id: u8, version: u8) -> Option<String> {
    Some(tag(ulid_bytes(ulid)?, region_id, version))
}

/// The region a run ID is tagged with: `None` for an untagged ID, an ID
/// that is not a ULID, or one tagged with the unknown region or a region
/// this client does not know.
pub fn region_of(run_id: &str) -> Option<&'static str> {
    let bytes = ulid_bytes(run_id.strip_prefix(RUN_ID_PREFIX).unwrap_or(run_id))?;
    if bytes[0] & 0x80 == 0 {
        return None;
    }
    let id = (bytes[6] & 0xfc) >> 2;
    REGIONS
        .iter()
        .find(|(_, known)| *known == id)
        .map(|(name, _)| *name)
}

/// The ID of a known region.
pub fn region_id(region: &str) -> Option<u8> {
    REGIONS
        .iter()
        .find(|(name, _)| *name == region)
        .map(|(_, id)| *id)
}

const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

fn tag(mut bytes: [u8; 16], region_id: u8, version: u8) -> String {
    bytes[0] |= 0x80;
    bytes[6] = ((region_id & 0x3f) << 2) | ((version >> 3) & 0x03);
    bytes[7] = (bytes[7] & !0xe0) | ((version & 0x07) << 5);
    let value = u128::from_be_bytes(bytes);
    (0..26)
        .rev()
        .map(|digit| ALPHABET[((value >> (5 * digit)) & 31) as usize] as char)
        .collect()
}

/// Decodes a ULID's 16 bytes from Crockford's base32.
fn ulid_bytes(ulid: &str) -> Option<[u8; 16]> {
    if ulid.len() != 26 {
        return None;
    }
    let mut value: u128 = 0;
    for (index, byte) in ulid.bytes().enumerate() {
        let digit = ALPHABET
            .iter()
            .position(|known| *known == byte.to_ascii_uppercase())? as u128;
        if index == 0 && digit > 7 {
            return None;
        }
        value = (value << 5) | digit;
    }
    Some(value.to_be_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";

    #[test]
    fn encodes_as_the_sdk() {
        // run-id/index.test.ts.
        assert_eq!(encode(SAMPLE, 1, 1).unwrap(), "41ARZ3NDEK0GV4RRFFQ69G5FAV");
        assert_eq!(encode(SAMPLE, 7, 1).unwrap(), "41ARZ3NDEK3GV4RRFFQ69G5FAV");
        assert_eq!(encode(SAMPLE, 63, 1).unwrap(), "41ARZ3NDEKZGV4RRFFQ69G5FAV");
        assert_eq!(encode(SAMPLE, 0, 1).unwrap(), "41ARZ3NDEK00V4RRFFQ69G5FAV");
        assert_eq!(encode(SAMPLE, 1, 0).unwrap(), "41ARZ3NDEK0GB4RRFFQ69G5FAV");
        assert_eq!(encode(SAMPLE, 1, 31).unwrap(), "41ARZ3NDEK0ZV4RRFFQ69G5FAV");
        assert_eq!(encode(SAMPLE, 10, 5).unwrap(), "41ARZ3NDEK52V4RRFFQ69G5FAV");
    }

    #[test]
    fn reads_the_region() {
        assert_eq!(region_of("wrun_41ARZ3NDEK3GV4RRFFQ69G5FAV"), Some("dub1"));
        assert_eq!(region_of("wrun_41ARZ3NDEK00V4RRFFQ69G5FAV"), None);
        assert_eq!(region_of(&format!("wrun_{SAMPLE}")), None);
        assert_eq!(region_of("wrun_hc_x"), None);
    }

    #[test]
    fn mints_increasing_ids() {
        let mut ids = RunIds::new();
        let first = ids.next("fra1", 1_000, [0xff; 10]);
        let second = ids.next("fra1", 1_000, [0; 10]);
        assert!(second > first, "{second} > {first}");
        assert_eq!(region_of(&first), Some("fra1"));
        assert_eq!(region_of(&second), Some("fra1"));
        assert_eq!(
            region_of(&ids.next("nowhere", 2_000, [0; 10])),
            Some("iad1")
        );
    }
}
