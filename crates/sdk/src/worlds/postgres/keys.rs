//! Run encryption keys, as world-postgres resolves them (its
//! `encryption.ts`).
//!
//! The World answers `runs.getEncryptionKey` with a run's 32-byte key, or
//! none for a run stored unencrypted; the runtime and client encrypt and
//! decrypt the payloads with it. Keys come from a dated list of root keys
//! ([`EncryptionKeyEntry`], [`Config::encryption_keys`] or
//! `WORKFLOW_POSTGRES_ENCRYPTION_KEYS`), or from a function of the
//! application's ([`Config::get_encryption_key_for_run`]), not both. Each
//! run uses the newest entry whose `from` is at or before the run's
//! creation time, read from the ULID in its ID, so every process maps a run
//! to the same entry without I/O; its key is HKDF-SHA256 of that entry's
//! root key, with 32 zero bytes as salt and `workflow-postgres|<runId>` as
//! info. Runs created before the oldest entry, or under an entry without a
//! key, are stored unencrypted. Nothing about the key is stored with a run:
//! its ID picks the entry.
//!
//! [`Config::encryption_keys`]: super::Config::encryption_keys
//! [`Config::get_encryption_key_for_run`]: super::Config::get_encryption_key_for_run

use std::fmt;
use std::sync::Arc;

use base64::Engine;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use hkdf::Hkdf;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use sha2::Sha256;

use crate::Error;
use crate::worlds::BoxFuture;

/// The environment variable that holds the key list: a JSON array of
/// `{ "id", "from", "key" }` entries with base64 keys.
pub const ENCRYPTION_KEYS_ENV: &str = "WORKFLOW_POSTGRES_ENCRYPTION_KEYS";

/// The length of a root key and of a run's key.
const KEY_BYTES: usize = 32;

/// The prefix of a run ID, after which its ULID holds its creation time.
const RUN_ID_PREFIX: &str = "wrun_";

/// One root key of a key list, and the time from which it applies.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct EncryptionKeyEntry {
    /// Names the entry in error messages. Unique within the list.
    pub id: String,
    /// The first run creation time the entry applies to.
    pub from: KeyFrom,
    /// A 32-byte root key, or `None` for "no key": runs created from
    /// [`from`](Self::from) until the next entry are stored unencrypted.
    pub key: Option<RootKey>,
}

impl fmt::Debug for EncryptionKeyEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EncryptionKeyEntry")
            .field("id", &self.id)
            .field("from", &self.from)
            .field("key", &self.key.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

/// When a key list entry starts to apply.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum KeyFrom {
    /// An ISO 8601 time with `Z` or a UTC offset, such as
    /// `2027-01-15T00:00:00Z`, or a bare `YYYY-MM-DD` date, read as UTC.
    Time(String),
    /// Epoch milliseconds.
    Millis(f64),
}

/// A root key.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RootKey {
    /// The key in base64.
    Base64(String),
    /// The key's bytes.
    Bytes(Vec<u8>),
}

impl fmt::Debug for RootKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RootKey(<redacted>)")
    }
}

/// A function that resolves a run's 32-byte key from its ID and its
/// deployment, or `None` to store the run unencrypted, for key schemes a key
/// list doesn't cover. Every process must return the same key for a run,
/// and it is called on every delivery, so it should cache any I/O it does.
/// An error fails the operation that needed the key.
#[derive(Clone)]
pub struct EncryptionKeyFn(
    #[allow(clippy::type_complexity)]
    Arc<
        dyn Fn(String, String) -> BoxFuture<'static, Result<Option<[u8; 32]>, Error>> + Send + Sync,
    >,
);

impl EncryptionKeyFn {
    /// Wraps `resolve`, which is called with a run's ID and deployment.
    pub fn new<F, Fut>(resolve: F) -> Self
    where
        F: Fn(String, String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<[u8; 32]>, Error>> + Send + 'static,
    {
        EncryptionKeyFn(Arc::new(move |run_id, deployment_id| {
            Box::pin(resolve(run_id, deployment_id))
        }))
    }
}

impl fmt::Debug for EncryptionKeyFn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EncryptionKeyFn")
    }
}

/// How the World resolves runs' keys.
#[derive(Clone)]
pub(super) enum Keys {
    /// Every run is stored unencrypted.
    None,
    /// A key list.
    List(Arc<KeyList>),
    /// The application's function.
    Fn(EncryptionKeyFn),
}

impl Keys {
    /// The keys `keys` and `resolve` configure, `keys` falling back to
    /// `WORKFLOW_POSTGRES_ENCRYPTION_KEYS`. A malformed list, and a list
    /// with a function, are errors, so a misconfigured process refuses to
    /// start instead of failing every encrypted run it claims.
    pub(super) fn configure(
        keys: Option<&[EncryptionKeyEntry]>,
        resolve: Option<&EncryptionKeyFn>,
    ) -> Result<Self, Error> {
        let keys = match keys {
            Some(keys) => Some(keys.to_vec()),
            None => parse_encryption_keys_env(std::env::var(ENCRYPTION_KEYS_ENV).ok().as_deref())?,
        };
        if let Some(resolve) = resolve {
            if keys.is_some() {
                return Err(Error::new(
                    "Postgres World: pass either get_encryption_key_for_run or encryption keys (encryption_keys or WORKFLOW_POSTGRES_ENCRYPTION_KEYS), not both",
                ));
            }
            return Ok(Keys::Fn(resolve.clone()));
        }
        match keys {
            Some(keys) if !keys.is_empty() => Ok(Keys::List(Arc::new(KeyList::new(&keys)?))),
            _ => Ok(Keys::None),
        }
    }

    /// A run's key, or `None` for a run stored unencrypted.
    pub(super) async fn run_key(
        &self,
        run_id: &str,
        deployment_id: &str,
    ) -> Result<Option<[u8; 32]>, Error> {
        match self {
            Keys::None => Ok(None),
            Keys::List(list) => Ok(list.run_key(run_id)),
            Keys::Fn(resolve) => (resolve.0)(run_id.to_owned(), deployment_id.to_owned()).await,
        }
    }
}

/// A validated key list, newest entry first.
pub struct KeyList {
    entries: Vec<(f64, Option<[u8; KEY_BYTES]>)>,
}

impl fmt::Debug for KeyList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyList")
            .field("entries", &self.entries.len())
            .finish()
    }
}

impl KeyList {
    /// Validates a key list: every entry needs a non-empty, unique ID, a
    /// valid and unique `from`, and a 32-byte key or none.
    pub fn new(entries: &[EncryptionKeyEntry]) -> Result<Self, Error> {
        let mut ids = std::collections::BTreeSet::new();
        let mut froms: Vec<f64> = Vec::new();
        let mut resolved = Vec::with_capacity(entries.len());
        for entry in entries {
            let id = &entry.id;
            if id.is_empty() {
                return Err(invalid("every entry needs a non-empty string id"));
            }
            if !ids.insert(id.as_str()) {
                return Err(invalid(&format!("duplicate id {}", quoted(id))));
            }
            let from = parse_from(id, &entry.from)?;
            if froms.contains(&from) {
                return Err(invalid(&format!(
                    "entry {}: another entry has the same from",
                    quoted(id)
                )));
            }
            froms.push(from);
            resolved.push((from, parse_root_key(id, entry.key.as_ref())?));
        }
        resolved.sort_by(|a, b| b.0.total_cmp(&a.0));
        Ok(KeyList { entries: resolved })
    }

    /// A run's key, or `None` for a run stored unencrypted: an ID without a
    /// ULID time, or a run created before the oldest entry or under an entry
    /// without a key.
    pub fn run_key(&self, run_id: &str) -> Option<[u8; 32]> {
        let created_at = run_id.strip_prefix(RUN_ID_PREFIX).and_then(ulid_millis)? as f64;
        let (_, root) = self.entries.iter().find(|(from, _)| *from <= created_at)?;
        root.as_ref().map(|root| derive_run_key(root, run_id))
    }
}

/// A run's key: HKDF-SHA256 of the root key, with 32 zero bytes as salt
/// and `workflow-postgres|<runId>` as info.
pub fn derive_run_key(root: &[u8; 32], run_id: &str) -> [u8; 32] {
    let hkdf = Hkdf::<Sha256>::new(Some(&[0u8; 32]), root);
    let mut key = [0u8; 32];
    hkdf.expand(format!("workflow-postgres|{run_id}").as_bytes(), &mut key)
        .expect("32 bytes is a valid HKDF-SHA256 length");
    key
}

/// Parses the JSON key list of `WORKFLOW_POSTGRES_ENCRYPTION_KEYS`, `None`
/// when it is unset or blank. An entry's fields of the wrong type are
/// refused when the list is validated, as world-postgres refuses them.
pub fn parse_encryption_keys_env(
    value: Option<&str>,
) -> Result<Option<Vec<EncryptionKeyEntry>>, Error> {
    let Some(value) = value.filter(|value| !value.trim().is_empty()) else {
        return Ok(None);
    };
    let parsed: Json = serde_json::from_str(value)
        .map_err(|_| invalid_error("WORKFLOW_POSTGRES_ENCRYPTION_KEYS is not valid JSON".into()))?;
    let Json::Array(items) = parsed else {
        return Err(invalid(
            "WORKFLOW_POSTGRES_ENCRYPTION_KEYS must be a JSON array of { id, from, key } entries",
        ));
    };
    Ok(Some(
        items
            .into_iter()
            .map(|item| EncryptionKeyEntry {
                id: item
                    .get("id")
                    .and_then(Json::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                from: match item.get("from") {
                    Some(Json::String(time)) => KeyFrom::Time(time.clone()),
                    Some(Json::Number(millis)) => {
                        KeyFrom::Millis(millis.as_f64().unwrap_or(f64::NAN))
                    }
                    _ => KeyFrom::Millis(f64::NAN),
                },
                key: match item.get("key") {
                    Some(Json::Null) => None,
                    Some(Json::String(key)) => Some(RootKey::Base64(key.clone())),
                    // Not a key: refused as one of the wrong length.
                    _ => Some(RootKey::Bytes(Vec::new())),
                },
            })
            .collect(),
    ))
}

/// The refusal of a malformed key list.
fn invalid(message: &str) -> Error {
    invalid_error(message.to_owned())
}

fn invalid_error(message: String) -> Error {
    Error::new(format!("Invalid Postgres World encryption keys: {message}"))
}

/// A string as JSON quotes it.
fn quoted(text: &str) -> String {
    serde_json::to_string(text).unwrap_or_default()
}

/// An entry's root key: base64 of 32 bytes, or 32 bytes.
fn parse_root_key(id: &str, key: Option<&RootKey>) -> Result<Option<[u8; KEY_BYTES]>, Error> {
    let bytes = match key {
        None => return Ok(None),
        Some(RootKey::Base64(text)) => {
            let body = text.trim_end_matches('=');
            let shape = !body.is_empty()
                && text.len() - body.len() <= 2
                && body
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/');
            if !shape {
                return Err(invalid(&format!("entry {}: key is not base64", quoted(id))));
            }
            const LENIENT: GeneralPurpose = GeneralPurpose::new(
                &base64::alphabet::STANDARD,
                GeneralPurposeConfig::new()
                    .with_decode_padding_mode(DecodePaddingMode::Indifferent)
                    .with_decode_allow_trailing_bits(true),
            );
            // Text of base64's letters that holds no whole bytes is refused
            // for its length, as Node reads what it can of it.
            LENIENT.decode(body).unwrap_or_default()
        }
        Some(RootKey::Bytes(bytes)) => bytes.clone(),
    };
    <[u8; KEY_BYTES]>::try_from(bytes.as_slice())
        .map(Some)
        .map_err(|_| {
            invalid(&format!(
                "entry {}: key must be {KEY_BYTES} bytes, or null",
                quoted(id)
            ))
        })
}

/// An entry's `from`, in epoch milliseconds.
fn parse_from(id: &str, from: &KeyFrom) -> Result<f64, Error> {
    let time = match from {
        KeyFrom::Millis(millis) => *millis,
        KeyFrom::Time(text) => match parse_time(text) {
            Ok(Some(millis)) => millis as f64,
            Ok(None) => f64::NAN,
            Err(()) => {
                return Err(invalid(&format!(
                    "entry {}: from must be an ISO 8601 time with Z or a UTC offset, such as 2027-01-15T00:00:00Z",
                    quoted(id)
                )));
            }
        },
    };
    if !time.is_finite() {
        return Err(invalid(&format!(
            "entry {}: from is not a valid time",
            quoted(id)
        )));
    }
    Ok(time)
}

/// Reads an absolute ISO 8601 time as `Date.parse` does: a bare date
/// (UTC), or a date and time to the minute, second or fraction with `Z` or
/// an offset. `Err` for text of another shape, `None` for one of this shape
/// that names no time, such as a 13th month.
fn parse_time(text: &str) -> Result<Option<i64>, ()> {
    let bytes = text.as_bytes();
    let digits = |at: usize, len: usize| -> Result<i64, ()> {
        let part = bytes.get(at..at + len).ok_or(())?;
        if !part.iter().all(u8::is_ascii_digit) {
            return Err(());
        }
        Ok(part.iter().fold(0, |n, d| n * 10 + i64::from(d - b'0')))
    };
    let expect = |at: usize, byte: u8| -> Result<(), ()> {
        (bytes.get(at).map(u8::to_ascii_uppercase) == Some(byte))
            .then_some(())
            .ok_or(())
    };
    let year = digits(0, 4)?;
    expect(4, b'-')?;
    let month = digits(5, 2)?;
    expect(7, b'-')?;
    let day = digits(8, 2)?;
    let (mut hour, mut minute, mut second, mut millis, mut offset) = (0, 0, 0, 0, 0);
    let mut at = 10;
    if bytes.len() > at {
        expect(at, b'T')?;
        hour = digits(at + 1, 2)?;
        expect(at + 3, b':')?;
        minute = digits(at + 4, 2)?;
        at += 6;
        if bytes.get(at) == Some(&b':') {
            second = digits(at + 1, 2)?;
            at += 3;
            if bytes.get(at) == Some(&b'.') {
                let start = at + 1;
                let end = start
                    + bytes[start..]
                        .iter()
                        .take_while(|b| b.is_ascii_digit())
                        .count();
                if end == start {
                    return Err(());
                }
                let fraction = &text[start..end.min(start + 3)];
                millis = format!("{fraction:0<3}").parse().map_err(|_| ())?;
                at = end;
            }
        }
        match bytes.get(at).map(u8::to_ascii_uppercase) {
            Some(b'Z') if bytes.len() == at + 1 => {}
            Some(sign @ (b'+' | b'-')) if bytes.len() == at + 6 => {
                let hours = digits(at + 1, 2)?;
                expect(at + 3, b':')?;
                let minutes = digits(at + 4, 2)?;
                if hours > 23 || minutes > 59 {
                    return Ok(None);
                }
                offset = (hours * 60 + minutes) * if sign == b'+' { 1 } else { -1 };
            }
            _ => return Err(()),
        }
    }
    let valid = (1..=12).contains(&month)
        && (1..=31).contains(&day)
        && minute <= 59
        && second <= 59
        && (hour <= 23 || (hour == 24 && minute == 0 && second == 0 && millis == 0));
    if !valid {
        return Ok(None);
    }
    let days = days_from_civil(year, month, day);
    Ok(Some(
        ((days * 24 + hour) * 60 + minute - offset) * 60_000 + second * 1000 + millis,
    ))
}

/// Days from 1970-01-01 to a proleptic Gregorian date; a day past its
/// month's end runs into the next month, as `Date.parse` reads it.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let month_index = (month + 9) % 12;
    let doy = (153 * month_index + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// `ulidToDate`: the time of a ULID, or `None` for a string that isn't one,
/// or is a slot-numbered body, which holds no time.
fn ulid_millis(ulid: &str) -> Option<i64> {
    let bytes = ulid.as_bytes();
    if bytes.len() == 26 && bytes[..10].iter().all(|b| *b == b'0') {
        return None;
    }
    workflow_native_core::seed::ulid_time(ulid)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: i64 = 86_400_000;
    /// 2027-01-15T00:00:00Z.
    const T0: i64 = 1_799_971_200_000;

    /// A run ID created at `millis`.
    fn run_id_at(millis: i64) -> String {
        const ALPHABET: &[u8] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
        let mut time = millis;
        let mut head = [0u8; 10];
        for slot in head.iter_mut().rev() {
            *slot = ALPHABET[(time % 32) as usize];
            time /= 32;
        }
        let mut tail = [0u8; 16];
        getrandom::fill(&mut tail).unwrap();
        let tail: String = tail
            .iter()
            .map(|b| ALPHABET[(b % 32) as usize] as char)
            .collect();
        format!("wrun_{}{tail}", String::from_utf8(head.to_vec()).unwrap())
    }

    fn root_key() -> String {
        let mut key = [0u8; 32];
        getrandom::fill(&mut key).unwrap();
        base64::engine::general_purpose::STANDARD.encode(key)
    }

    fn entry(id: &str, from: KeyFrom, key: Option<&str>) -> EncryptionKeyEntry {
        EncryptionKeyEntry {
            id: id.into(),
            from,
            key: key.map(|key| RootKey::Base64(key.into())),
        }
    }

    fn millis(at: i64) -> KeyFrom {
        KeyFrom::Millis(at as f64)
    }

    fn error(entries: &[EncryptionKeyEntry]) -> String {
        KeyList::new(entries).unwrap_err().to_string()
    }

    #[test]
    fn derives_the_known_answer() {
        // Node's hkdfSync('sha256', Buffer.alloc(32, 7), new Uint8Array(32),
        // 'workflow-postgres|wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA', 32).
        let key = derive_run_key(&[7; 32], "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA");
        let hex: String = key.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex,
            "e116220e0ebe3ee63f031e0be94c28cf16c3606c197478b170557d49946c20cc"
        );
        let list = KeyList::new(&[entry(
            "k1",
            millis(0),
            Some("BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc="),
        )])
        .unwrap();
        assert_eq!(list.run_key("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA"), Some(key));
    }

    #[test]
    fn picks_the_newest_entry_at_or_before_the_run() {
        let (k1, k2) = (root_key(), root_key());
        let entries = [
            entry(
                "k2",
                KeyFrom::Time("2027-02-14T00:00:00.000Z".into()),
                Some(&k2),
            ),
            entry(
                "k1",
                KeyFrom::Time("2027-01-15T00:00:00.000Z".into()),
                Some(&k1),
            ),
        ];
        let list = KeyList::new(&entries).unwrap();
        // Before the oldest entry: unencrypted.
        assert_eq!(list.run_key(&run_id_at(T0 - 1)), None);
        let only_k1 = KeyList::new(&entries[1..]).unwrap();
        let only_k2 = KeyList::new(&[entry("k2", millis(T0), Some(&k2))]).unwrap();
        let early = run_id_at(T0);
        let late = run_id_at(T0 + 30 * DAY);
        assert_eq!(list.run_key(&early), only_k1.run_key(&early));
        assert_eq!(list.run_key(&late), only_k2.run_key(&late));
        assert_ne!(list.run_key(&late), only_k1.run_key(&late));
        // A distinct key per run, the same from another list of the same
        // entries.
        let (a, b) = (run_id_at(T0 + DAY), run_id_at(T0 + DAY));
        assert!(list.run_key(&a).is_some());
        assert_ne!(list.run_key(&a), list.run_key(&b));
        assert_eq!(
            KeyList::new(&entries).unwrap().run_key(&a),
            list.run_key(&a)
        );
        // The derivation.
        let mut root = [0u8; 32];
        root.copy_from_slice(
            &base64::engine::general_purpose::STANDARD
                .decode(&k1)
                .unwrap(),
        );
        assert_eq!(list.run_key(&early), Some(derive_run_key(&root, &early)));
    }

    #[test]
    fn a_null_entry_stores_runs_unencrypted_and_keeps_older_entries() {
        let k1 = root_key();
        let with_off = KeyList::new(&[
            entry("off", millis(T0 + 10 * DAY), None),
            entry("k1", millis(T0), Some(&k1)),
        ])
        .unwrap();
        let only_k1 = KeyList::new(&[entry("k1", millis(T0), Some(&k1))]).unwrap();
        assert_eq!(with_off.run_key(&run_id_at(T0 + 10 * DAY)), None);
        let older = run_id_at(T0 + DAY);
        assert_eq!(with_off.run_key(&older), only_k1.run_key(&older));
    }

    #[test]
    fn accepts_raw_key_bytes_and_absolute_times() {
        let k1 = root_key();
        let run_id = run_id_at(T0);
        let utc = KeyList::new(&[entry("k1", millis(T0), Some(&k1))]).unwrap();
        let bytes = KeyList::new(&[EncryptionKeyEntry {
            id: "k1".into(),
            from: millis(T0),
            key: Some(RootKey::Bytes(
                base64::engine::general_purpose::STANDARD
                    .decode(&k1)
                    .unwrap(),
            )),
        }])
        .unwrap();
        assert_eq!(bytes.run_key(&run_id), utc.run_key(&run_id));
        for from in [
            "2027-01-15",
            "2027-01-15T00:00:00Z",
            "2027-01-15T01:00:00+01:00",
            "2027-01-14T23:00-01:00",
        ] {
            let list = KeyList::new(&[entry("k1", KeyFrom::Time(from.into()), Some(&k1))]).unwrap();
            assert_eq!(list.run_key(&run_id), utc.run_key(&run_id), "{from}");
            assert_eq!(list.run_key(&run_id_at(T0 - 1)), None, "{from}");
        }
        assert_eq!(parse_time("2027-01-15T00:00:00.1234Z"), Ok(Some(T0 + 123)));
        assert_eq!(parse_time("2027-02-30"), Ok(Some(T0 + 46 * DAY)));
        assert_eq!(parse_time("2027-01-15T24:00Z"), Ok(Some(T0 + DAY)));
        assert_eq!(parse_time("2027-13-01"), Ok(None));
    }

    #[test]
    fn ids_without_a_ulid_time_are_unencrypted() {
        let list = KeyList::new(&[entry("k1", millis(T0), Some(&root_key()))]).unwrap();
        assert_eq!(list.run_key("wrun_test"), None);
        assert_eq!(list.run_key("not-a-run-id"), None);
        assert_eq!(list.run_key("wrun_00000000001234567890123456"), None);
    }

    #[test]
    fn refuses_malformed_lists() {
        let key = root_key();
        let short = base64::engine::general_purpose::STANDARD.encode([1u8; 16]);
        let cases: Vec<(&str, Vec<EncryptionKeyEntry>, &str)> = vec![
            (
                "a key that is not base64",
                vec![entry("k", millis(T0), Some("not base64!"))],
                "entry \"k\": key is not base64",
            ),
            (
                "a key that is not 32 bytes",
                vec![entry("k", millis(T0), Some(&short))],
                "entry \"k\": key must be 32 bytes, or null",
            ),
            (
                "an invalid from",
                vec![entry("k", KeyFrom::Time("soon".into()), Some(&key))],
                "from must be an ISO 8601 time",
            ),
            (
                "a from without a timezone",
                vec![entry(
                    "k",
                    KeyFrom::Time("2027-01-15T00:00:00".into()),
                    Some(&key),
                )],
                "from must be an ISO 8601 time",
            ),
            (
                "a from in a non-ISO format",
                vec![entry("k", KeyFrom::Time("Jan 15 2027".into()), Some(&key))],
                "from must be an ISO 8601 time",
            ),
            (
                "a missing id",
                vec![entry("", millis(T0), Some(&key))],
                "every entry needs a non-empty string id",
            ),
            (
                "a duplicate id",
                vec![
                    entry("k", millis(T0), Some(&key)),
                    entry("k", millis(T0 + DAY), Some(&key)),
                ],
                "duplicate id \"k\"",
            ),
            (
                "a duplicate from",
                vec![
                    entry("a", millis(T0), Some(&key)),
                    entry("b", millis(T0), Some(&key)),
                ],
                "entry \"b\": another entry has the same from",
            ),
        ];
        for (name, entries, want) in cases {
            let got = error(&entries);
            assert!(
                got.starts_with("Invalid Postgres World encryption keys: ") && got.contains(want),
                "{name}: {got}"
            );
        }
    }

    #[test]
    fn parses_the_environment_variable() {
        assert!(parse_encryption_keys_env(None).unwrap().is_none());
        assert!(parse_encryption_keys_env(Some("  ")).unwrap().is_none());
        let not_json = parse_encryption_keys_env(Some("[{"))
            .unwrap_err()
            .to_string();
        assert!(not_json.contains("not valid JSON"), "{not_json}");
        let object = parse_encryption_keys_env(Some(r#"{"id":"k"}"#))
            .unwrap_err()
            .to_string();
        assert!(object.contains("JSON array"), "{object}");
        // An entry with only an ID is refused for its from.
        let entries = parse_encryption_keys_env(Some(r#"[{"id":"k1"}]"#))
            .unwrap()
            .unwrap();
        assert!(error(&entries).contains("entry \"k1\": from is not a valid time"));
        let key = root_key();
        let entries = parse_encryption_keys_env(Some(&format!(
            r#"[{{"id":"k1","from":"2027-01-15T00:00:00Z","key":"{key}"}},{{"id":"off","from":{},"key":null}}]"#,
            T0 + DAY
        )))
        .unwrap()
        .unwrap();
        let list = KeyList::new(&entries).unwrap();
        assert!(list.run_key(&run_id_at(T0)).is_some());
        assert!(list.run_key(&run_id_at(T0 + DAY)).is_none());
    }

    #[tokio::test]
    async fn a_function_and_a_list_are_not_both_configured() {
        let resolve = EncryptionKeyFn::new(|_, _| async { Ok(Some([7u8; 32])) });
        let list = [entry("k1", millis(T0), Some(&root_key()))];
        let both = Keys::configure(Some(&list), Some(&resolve))
            .err()
            .unwrap()
            .to_string();
        assert!(both.contains("not both"), "{both}");
        let keys = Keys::configure(Some(&[]), Some(&resolve));
        assert!(keys.is_err(), "an empty list is still a list");
        let keys = Keys::configure(Some(&[]), None).unwrap();
        assert_eq!(keys.run_key(&run_id_at(T0), "d").await.unwrap(), None);
        let Keys::Fn(resolve) = Keys::configure(None, Some(&resolve)).unwrap_or(Keys::None) else {
            // The environment holds a key list: nothing to check here.
            return;
        };
        let keys = Keys::Fn(resolve);
        assert_eq!(keys.run_key("wrun_x", "d").await.unwrap(), Some([7u8; 32]));
    }
}
