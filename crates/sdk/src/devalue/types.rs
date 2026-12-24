//! JavaScript's built-in types as the Workflow SDK reduces them: Date, Set,
//! Map, URL, URLSearchParams, Headers, RegExp, BigInt, ArrayBuffer and the
//! typed arrays.

use std::fmt;
use std::marker::PhantomData;
use std::time::{Duration, SystemTime};

use serde::de::{self, Deserialize, Deserializer, IntoDeserializer, Visitor};
use serde::ser::{Serialize, Serializer};

use super::Error;
use super::de::decode_base64;
use super::ser::encode_base64;

/// The serde name of a type the serializer writes reduced, `[tag, value]`.
macro_rules! token {
    ($tag:literal) => {
        concat!("$workflow::devalue::", $tag)
    };
}
pub(crate) use token;

/// Reads the value a reduced type was reduced to. Formats other than
/// devalue hand over the value itself.
pub(crate) fn deserialize_typed<'de, D, T>(
    deserializer: D,
    token: &'static str,
) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    deserializer.deserialize_newtype_struct(token, Inner(PhantomData))
}

struct Inner<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de>> Visitor<'de> for Inner<T> {
    type Value = T;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a reduced value")
    }

    fn visit_newtype_struct<D: Deserializer<'de>>(self, deserializer: D) -> Result<T, D::Error> {
        T::deserialize(deserializer)
    }

    fn visit_bool<E: de::Error>(self, value: bool) -> Result<T, E> {
        T::deserialize(value.into_deserializer())
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<T, E> {
        T::deserialize(value.into_deserializer())
    }

    fn visit_u64<E: de::Error>(self, value: u64) -> Result<T, E> {
        T::deserialize(value.into_deserializer())
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<T, E> {
        T::deserialize(value.into_deserializer())
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<T, E> {
        T::deserialize(value.into_deserializer())
    }

    fn visit_string<E: de::Error>(self, value: String) -> Result<T, E> {
        T::deserialize(value.into_deserializer())
    }

    fn visit_seq<A: de::SeqAccess<'de>>(self, seq: A) -> Result<T, A::Error> {
        T::deserialize(de::value::SeqAccessDeserializer::new(seq))
    }

    fn visit_map<A: de::MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
        T::deserialize(de::value::MapAccessDeserializer::new(map))
    }
}

// ---- Date ----

/// The largest distance from the epoch a JavaScript `Date` holds, in
/// milliseconds: 100,000,000 days.
const MAX_DATE_MILLIS: i64 = 8_640_000_000_000_000;

/// A JavaScript `Date`: milliseconds since the Unix epoch, or an invalid
/// date.
///
/// It is written as the Workflow SDK writes a Date, as `toISOString` text,
/// or `.` when invalid. It reads that text, with or without milliseconds
/// or seconds, with `Z` or an offset, and a date alone as UTC midnight.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Date(Option<i64>);

impl Date {
    /// Returns the date a number of milliseconds after the epoch; one out
    /// of JavaScript's range is invalid.
    pub fn from_millis(millis: i64) -> Date {
        if millis.unsigned_abs() > MAX_DATE_MILLIS as u64 {
            return Date(None);
        }
        Date(Some(millis))
    }

    /// Returns an invalid date, JavaScript's `new Date(NaN)`.
    pub fn invalid() -> Date {
        Date(None)
    }

    /// Returns the current time, to the millisecond.
    pub fn now() -> Date {
        Date::from(SystemTime::now())
    }

    /// Returns the milliseconds since the epoch, or `None` for an invalid
    /// date.
    pub fn millis(&self) -> Option<i64> {
        self.0
    }

    /// Reports whether the date is valid.
    pub fn is_valid(&self) -> bool {
        self.0.is_some()
    }

    /// Returns the date as a `SystemTime`, or `None` for an invalid date.
    pub fn to_system_time(&self) -> Option<SystemTime> {
        let millis = self.0?;
        let offset = Duration::from_millis(millis.unsigned_abs());
        if millis >= 0 {
            SystemTime::UNIX_EPOCH.checked_add(offset)
        } else {
            SystemTime::UNIX_EPOCH.checked_sub(offset)
        }
    }

    /// Returns the date as `Date.prototype.toISOString` writes it, such as
    /// `2024-01-02T03:04:05.678Z`, or `None` for an invalid date.
    pub fn to_iso_string(&self) -> Option<String> {
        let millis = self.0?;
        let days = millis.div_euclid(86_400_000);
        let rest = millis.rem_euclid(86_400_000);
        let (year, month, day) = civil_from_days(days);
        let year = if (0..=9999).contains(&year) {
            format!("{year:04}")
        } else if year < 0 {
            format!("-{:06}", -year)
        } else {
            format!("+{year:06}")
        };
        Some(format!(
            "{year}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
            rest / 3_600_000,
            rest / 60_000 % 60,
            rest / 1000 % 60,
            rest % 1000
        ))
    }

    /// Parses ISO 8601 text as JavaScript's `Date` parses it: a date, or a
    /// date and time with `Z` or an offset. Returns `None` for text it does
    /// not read.
    pub fn parse(text: &str) -> Option<Date> {
        let (year, rest) = match text.as_bytes().first()? {
            sign @ (b'+' | b'-') => {
                let digits = text.get(1..7)?;
                let year = digits_value(digits)?;
                if *sign == b'-' && year == 0 {
                    return None;
                }
                (if *sign == b'-' { -year } else { year }, &text[7..])
            }
            _ => (digits_value(text.get(..4)?)?, &text[4..]),
        };
        let (month, rest) = match rest.strip_prefix('-') {
            Some(rest) => (digits_value(rest.get(..2)?)?, &rest[2..]),
            None => (1, rest),
        };
        let (day, rest) = match rest.strip_prefix('-') {
            Some(rest) => (digits_value(rest.get(..2)?)?, &rest[2..]),
            None => (1, rest),
        };
        if !(1..=12).contains(&month) || !(1..=days_in_month(year, month)).contains(&day) {
            return None;
        }
        let mut millis = days_from_civil(year, month, day) * 86_400_000;
        if let Some(time) = rest.strip_prefix('T') {
            let hour = digits_value(time.get(..2)?)?;
            let minute = digits_value(time.get(3..5).filter(|_| &time[2..3] == ":")?)?;
            let mut rest = &time[5..];
            let mut second = 0;
            let mut fraction = 0;
            if let Some(after) = rest.strip_prefix(':') {
                second = digits_value(after.get(..2)?)?;
                rest = &after[2..];
                if let Some(after) = rest.strip_prefix('.') {
                    let digits = after.bytes().take_while(u8::is_ascii_digit).count();
                    if digits == 0 {
                        return None;
                    }
                    for (index, digit) in after[..digits.min(3)].bytes().enumerate() {
                        fraction += i64::from(digit - b'0') * [100, 10, 1][index];
                    }
                    rest = &after[digits..];
                }
            }
            let offset = match rest {
                "Z" => 0,
                _ => {
                    let sign = match rest.as_bytes().first()? {
                        b'+' => 1,
                        b'-' => -1,
                        _ => return None,
                    };
                    if rest.len() != 6 || &rest[3..4] != ":" {
                        return None;
                    }
                    sign * (digits_value(&rest[1..3])? * 60 + digits_value(&rest[4..6])?)
                }
            };
            let valid_time = hour < 24 && minute < 60 && second < 60
                || hour == 24 && minute == 0 && second == 0 && fraction == 0;
            if !valid_time {
                return None;
            }
            millis += ((hour * 60 + minute - offset) * 60 + second) * 1000 + fraction;
        } else if !rest.is_empty() {
            return None;
        }
        let date = Date::from_millis(millis);
        date.is_valid().then_some(date)
    }
}

impl From<SystemTime> for Date {
    fn from(time: SystemTime) -> Self {
        let millis = match time.duration_since(SystemTime::UNIX_EPOCH) {
            Ok(after) => i64::try_from(after.as_millis()).unwrap_or(i64::MAX),
            Err(before) => {
                let before = before.duration();
                // Round toward negative infinity, as JavaScript's milliseconds do.
                let millis =
                    before.as_millis() + u128::from(before.subsec_nanos() % 1_000_000 != 0);
                -i64::try_from(millis).unwrap_or(i64::MAX)
            }
        };
        Date::from_millis(millis)
    }
}

impl fmt::Display for Date {
    /// Writes the date's ISO text, or `Invalid Date`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.to_iso_string() {
            Some(text) => f.write_str(&text),
            None => f.write_str("Invalid Date"),
        }
    }
}

impl Serialize for Date {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let text = self.to_iso_string().unwrap_or_else(|| ".".to_owned());
        serializer.serialize_newtype_struct(token!("Date"), &text)
    }
}

impl<'de> Deserialize<'de> for Date {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Text(String),
            Millis(f64),
        }
        match deserialize_typed(deserializer, token!("Date"))? {
            Wire::Text(text) if text == "." => Ok(Date::invalid()),
            Wire::Text(text) => Date::parse(&text)
                .ok_or_else(|| de::Error::custom(format!("invalid date {text:?}"))),
            Wire::Millis(millis) if millis.is_finite() => Ok(Date::from_millis(millis as i64)),
            Wire::Millis(_) => Ok(Date::invalid()),
        }
    }
}

fn digits_value(text: &str) -> Option<i64> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date, by Howard Hinnant's
/// `days_from_civil`.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// The proleptic Gregorian date of a day since 1970-01-01, by Howard
/// Hinnant's `civil_from_days`.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_index = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_index + 2) / 5 + 1;
    let month = if month_index < 10 {
        month_index + 3
    } else {
        month_index - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

// ---- Set and Map ----

/// A JavaScript `Set` of a collection's items, such as a `Vec`, a
/// `BTreeSet` or a `HashSet`.
///
/// Any sequence reads as a Set's items, and a Set reads as a sequence, so
/// the wrapper is only needed to write a Set.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Set<C>(pub C);

impl<C: Serialize> Serialize for Set<C> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct(token!("Set"), &self.0)
    }
}

impl<'de, C: Deserialize<'de>> Deserialize<'de> for Set<C> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_typed(deserializer, token!("Set")).map(Set)
    }
}

/// A JavaScript `Map` of a map's entries, such as a `BTreeMap` or a
/// `HashMap`.
///
/// A map whose keys are not strings is written as a Map on its own; the
/// wrapper writes a Map with string keys too, where a map would be written
/// as a plain object. A Map and an object both read as a map.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Map<M>(pub M);

impl<M: Serialize> Serialize for Map<M> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct(token!("Map"), &self.0)
    }
}

impl<'de, M: Deserialize<'de>> Deserialize<'de> for Map<M> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_typed(deserializer, token!("Map")).map(Map)
    }
}

// ---- URL and URLSearchParams ----

/// A JavaScript `URL`, as its `href`.
///
/// The text is kept as given; JavaScript parses it when it reads the URL,
/// and fails to read one that is not absolute.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Url(String);

impl Url {
    /// Returns a URL of its text.
    pub fn new(href: impl Into<String>) -> Url {
        Url(href.into())
    }

    /// Returns the URL's text.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the URL's text, consuming the URL.
    pub fn into_string(self) -> String {
        self.0
    }
}

impl From<String> for Url {
    fn from(href: String) -> Self {
        Url(href)
    }
}

impl From<&str> for Url {
    fn from(href: &str) -> Self {
        Url(href.to_owned())
    }
}

impl fmt::Display for Url {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Serialize for Url {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct(token!("URL"), &self.0)
    }
}

impl<'de> Deserialize<'de> for Url {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_typed(deserializer, token!("URL")).map(Url)
    }
}

/// A JavaScript `URLSearchParams`: name and value pairs, in order.
///
/// It is written as `application/x-www-form-urlencoded` text, as
/// `URLSearchParams.prototype.toString` writes it, or `.` when empty.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct UrlSearchParams(Vec<(String, String)>);

impl UrlSearchParams {
    /// Returns empty parameters.
    pub fn new() -> UrlSearchParams {
        UrlSearchParams::default()
    }

    /// Parses `application/x-www-form-urlencoded` text, with or without a
    /// leading `?`.
    pub fn parse(text: &str) -> UrlSearchParams {
        let text = text.strip_prefix('?').unwrap_or(text);
        let pairs = text
            .split('&')
            .filter(|pair| !pair.is_empty())
            .map(|pair| {
                let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
                (form_decode(name), form_decode(value))
            })
            .collect();
        UrlSearchParams(pairs)
    }

    /// Appends a pair.
    pub fn append(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.0.push((name.into(), value.into()));
    }

    /// Returns the first value of a name.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    /// Returns every value of a name, in order.
    pub fn get_all<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.0
            .iter()
            .filter(move |(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    /// Returns the pairs, in order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
    }

    /// Reports whether there are no pairs.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl<K: Into<String>, V: Into<String>> FromIterator<(K, V)> for UrlSearchParams {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(pairs: I) -> Self {
        UrlSearchParams(
            pairs
                .into_iter()
                .map(|(name, value)| (name.into(), value.into()))
                .collect(),
        )
    }
}

impl fmt::Display for UrlSearchParams {
    /// Writes the pairs as `application/x-www-form-urlencoded` text.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, (name, value)) in self.0.iter().enumerate() {
            if index > 0 {
                f.write_str("&")?;
            }
            form_encode(f, name)?;
            f.write_str("=")?;
            form_encode(f, value)?;
        }
        Ok(())
    }
}

impl Serialize for UrlSearchParams {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let text = if self.is_empty() {
            ".".to_owned()
        } else {
            self.to_string()
        };
        serializer.serialize_newtype_struct(token!("URLSearchParams"), &text)
    }
}

impl<'de> Deserialize<'de> for UrlSearchParams {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text: String = deserialize_typed(deserializer, token!("URLSearchParams"))?;
        if text == "." {
            return Ok(UrlSearchParams::new());
        }
        Ok(UrlSearchParams::parse(&text))
    }
}

/// Writes text as the URL Standard's `application/x-www-form-urlencoded`
/// serializer does.
fn form_encode(f: &mut fmt::Formatter<'_>, text: &str) -> fmt::Result {
    for byte in text.bytes() {
        match byte {
            b'*' | b'-' | b'.' | b'_' | b'0'..=b'9' | b'A'..=b'Z' | b'a'..=b'z' => {
                fmt::Write::write_char(f, byte as char)?;
            }
            b' ' => f.write_str("+")?,
            _ => write!(f, "%{byte:02X}")?,
        }
    }
    Ok(())
}

/// Reads `application/x-www-form-urlencoded` text: `+` is a space and
/// `%XX` a byte.
fn form_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        match bytes[at] {
            b'+' => out.push(b' '),
            b'%' if at + 2 < bytes.len() => {
                match std::str::from_utf8(&bytes[at + 1..at + 3])
                    .ok()
                    .and_then(|hex| u8::from_str_radix(hex, 16).ok())
                {
                    Some(byte) => {
                        out.push(byte);
                        at += 2;
                    }
                    None => out.push(b'%'),
                }
            }
            byte => out.push(byte),
        }
        at += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

// ---- Headers ----

/// JavaScript `Headers`: name and value pairs, names in lowercase.
///
/// It is written as JavaScript iterates `Headers`: names sorted, the values
/// of a name joined with `, `, and each `set-cookie` value on its own.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Headers(Vec<(String, String)>);

impl Headers {
    /// Returns empty headers.
    pub fn new() -> Headers {
        Headers::default()
    }

    /// Appends a value to a name.
    pub fn append(&mut self, name: impl AsRef<str>, value: impl Into<String>) {
        self.0
            .push((name.as_ref().to_ascii_lowercase(), value.into()));
    }

    /// Sets a name's value, replacing its others.
    pub fn set(&mut self, name: impl AsRef<str>, value: impl Into<String>) {
        let name = name.as_ref().to_ascii_lowercase();
        self.0.retain(|(key, _)| *key != name);
        self.0.push((name, value.into()));
    }

    /// Removes a name's values.
    pub fn remove(&mut self, name: &str) {
        let name = name.to_ascii_lowercase();
        self.0.retain(|(key, _)| *key != name);
    }

    /// Returns a name's values joined with `, `, as `Headers.get` does.
    pub fn get(&self, name: &str) -> Option<String> {
        let mut values = self.get_all(name).peekable();
        values.peek()?;
        Some(values.collect::<Vec<_>>().join(", "))
    }

    /// Returns each value of a name, in order.
    pub fn get_all<'a>(&'a self, name: &str) -> impl Iterator<Item = &'a str> + 'a {
        let name = name.to_ascii_lowercase();
        self.0
            .iter()
            .filter(move |(key, _)| *key == name)
            .map(|(_, value)| value.as_str())
    }

    /// Reports whether a name has a value.
    pub fn contains(&self, name: &str) -> bool {
        self.get_all(name).next().is_some()
    }

    /// Returns the pairs, in the order they were added.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
    }

    /// Reports whether there are no pairs.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns the entries as JavaScript iterates them: names sorted, a
    /// name's values joined with `, `, and each `set-cookie` value on its
    /// own.
    pub fn entries(&self) -> Vec<(String, String)> {
        let mut names: Vec<&str> = self.0.iter().map(|(name, _)| name.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        let mut entries = Vec::new();
        for name in names {
            if name == "set-cookie" {
                entries.extend(
                    self.get_all(name)
                        .map(|value| (name.to_owned(), value.to_owned())),
                );
            } else if let Some(value) = self.get(name) {
                entries.push((name.to_owned(), value));
            }
        }
        entries
    }
}

impl<K: AsRef<str>, V: Into<String>> FromIterator<(K, V)> for Headers {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(pairs: I) -> Self {
        let mut headers = Headers::new();
        for (name, value) in pairs {
            headers.append(name, value);
        }
        headers
    }
}

#[cfg(feature = "handlers")]
impl From<&http::HeaderMap> for Headers {
    /// Returns the headers of an `http` map; values that are not text are
    /// read as Latin-1, as JavaScript reads them.
    fn from(map: &http::HeaderMap) -> Self {
        map.iter()
            .map(|(name, value)| {
                let value: String = value.as_bytes().iter().map(|&byte| byte as char).collect();
                (name.as_str(), value)
            })
            .collect()
    }
}

#[cfg(feature = "handlers")]
impl TryFrom<&Headers> for http::HeaderMap {
    type Error = http::Error;

    fn try_from(headers: &Headers) -> Result<Self, http::Error> {
        let mut map = http::HeaderMap::new();
        for (name, value) in headers.iter() {
            map.append(
                http::HeaderName::try_from(name)?,
                http::HeaderValue::try_from(value)?,
            );
        }
        Ok(map)
    }
}

impl Serialize for Headers {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let entries: Vec<[String; 2]> = self
            .entries()
            .into_iter()
            .map(|(name, value)| [name, value])
            .collect();
        serializer.serialize_newtype_struct(token!("Headers"), &entries)
    }
}

impl<'de> Deserialize<'de> for Headers {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let entries: Vec<(String, String)> = deserialize_typed(deserializer, token!("Headers"))?;
        Ok(entries.into_iter().collect())
    }
}

// ---- RegExp ----

/// A JavaScript `RegExp`: its source and flags.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct RegExp {
    /// The pattern, as `RegExp.prototype.source` writes it.
    pub source: String,
    /// The flags, such as `gi`.
    pub flags: String,
}

impl RegExp {
    /// Returns a regular expression of its source and flags.
    pub fn new(source: impl Into<String>, flags: impl Into<String>) -> RegExp {
        RegExp {
            source: source.into(),
            flags: flags.into(),
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct RegExpFields<S> {
    source: S,
    flags: S,
}

impl Serialize for RegExp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let fields = RegExpFields {
            source: self.source.as_str(),
            flags: self.flags.as_str(),
        };
        serializer.serialize_newtype_struct(token!("RegExp"), &fields)
    }
}

impl<'de> Deserialize<'de> for RegExp {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let fields: RegExpFields<String> = deserialize_typed(deserializer, token!("RegExp"))?;
        Ok(RegExp {
            source: fields.source,
            flags: fields.flags,
        })
    }
}

// ---- BigInt ----

/// A JavaScript `BigInt` of any size, as its decimal digits.
///
/// `i128` and `u128` are written as BigInts on their own, and so are other
/// integers a JavaScript number cannot hold exactly; a BigInt reads into
/// any integer type it fits.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct BigInt(String);

impl BigInt {
    /// Returns the BigInt of decimal digits, with an optional leading `-`.
    pub fn parse(digits: &str) -> Result<BigInt, Error> {
        let unsigned = digits.strip_prefix('-').unwrap_or(digits);
        if unsigned.is_empty() || !unsigned.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(Error::message(format!("invalid BigInt {digits:?}")));
        }
        let trimmed = unsigned.trim_start_matches('0');
        Ok(BigInt(match trimmed {
            "" => "0".to_owned(),
            _ if digits.starts_with('-') => format!("-{trimmed}"),
            _ => trimmed.to_owned(),
        }))
    }

    /// Returns the decimal digits.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for BigInt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

macro_rules! big_int_from {
    ($($type:ty),*) => {$(
        impl From<$type> for BigInt {
            fn from(value: $type) -> Self {
                BigInt(value.to_string())
            }
        }

        impl TryFrom<&BigInt> for $type {
            type Error = Error;

            fn try_from(value: &BigInt) -> Result<Self, Error> {
                value.0.parse().map_err(|_| {
                    Error::message(format!("{} does not fit {}", value.0, stringify!($type)))
                })
            }
        }
    )*};
}

big_int_from!(i64, u64, i128, u128);

impl Serialize for BigInt {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_newtype_struct(token!("BigInt"), &self.0)
    }
}

impl<'de> Deserialize<'de> for BigInt {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Digits(String),
            Signed(i64),
            Unsigned(u64),
        }
        match deserialize_typed(deserializer, token!("BigInt"))? {
            Wire::Digits(digits) => BigInt::parse(&digits).map_err(de::Error::custom),
            Wire::Signed(value) => Ok(BigInt::from(value)),
            Wire::Unsigned(value) => Ok(BigInt::from(value)),
        }
    }
}

// ---- ArrayBuffer and typed arrays ----

macro_rules! byte_array {
    ($(#[$doc:meta])* $name:ident, $element:ty, $tag:literal) => {
        $(#[$doc])*
        ///
        /// It is written as the base64 of its bytes, each element
        /// little-endian, or `.` when empty, as the Workflow SDK writes it.
        #[derive(Clone, Debug, Default, PartialEq)]
        pub struct $name(pub Vec<$element>);

        impl $name {
            /// Returns the bytes, each element little-endian.
            pub fn to_bytes(&self) -> Vec<u8> {
                self.0.iter().flat_map(|element| element.to_le_bytes()).collect()
            }

            /// Reads the elements of their little-endian bytes.
            pub fn from_bytes(bytes: &[u8]) -> Result<Self, Error> {
                const SIZE: usize = std::mem::size_of::<$element>();
                if !bytes.len().is_multiple_of(SIZE) {
                    return Err(Error::message(format!(
                        "{} bytes are not a whole {}",
                        bytes.len(),
                        $tag
                    )));
                }
                Ok($name(
                    bytes
                        .chunks_exact(SIZE)
                        .map(|chunk| {
                            <$element>::from_le_bytes(chunk.try_into().expect("a whole element"))
                        })
                        .collect(),
                ))
            }
        }

        impl From<Vec<$element>> for $name {
            fn from(elements: Vec<$element>) -> Self {
                $name(elements)
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_newtype_struct(token!($tag), &encode_base64(&self.to_bytes()))
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let text: String = deserialize_typed(deserializer, token!($tag))?;
                let bytes = decode_base64(&text).map_err(de::Error::custom)?;
                $name::from_bytes(&bytes).map_err(de::Error::custom)
            }
        }
    };
}

byte_array!(
    /// A JavaScript `ArrayBuffer`.
    ArrayBuffer,
    u8,
    "ArrayBuffer"
);
byte_array!(
    /// A JavaScript `DataView`, as the bytes it views.
    DataView,
    u8,
    "DataViewBytes"
);
byte_array!(
    /// A JavaScript `Int8Array`.
    Int8Array,
    i8,
    "Int8Array"
);
byte_array!(
    /// A JavaScript `Uint8Array`. `serde_bytes` bytes are written as one
    /// too.
    Uint8Array,
    u8,
    "Uint8Array"
);
byte_array!(
    /// A JavaScript `Uint8ClampedArray`.
    Uint8ClampedArray,
    u8,
    "Uint8ClampedArray"
);
byte_array!(
    /// A JavaScript `Int16Array`.
    Int16Array,
    i16,
    "Int16Array"
);
byte_array!(
    /// A JavaScript `Uint16Array`.
    Uint16Array,
    u16,
    "Uint16Array"
);
byte_array!(
    /// A JavaScript `Int32Array`.
    Int32Array,
    i32,
    "Int32Array"
);
byte_array!(
    /// A JavaScript `Uint32Array`.
    Uint32Array,
    u32,
    "Uint32Array"
);
byte_array!(
    /// A JavaScript `Float32Array`.
    Float32Array,
    f32,
    "Float32Array"
);
byte_array!(
    /// A JavaScript `Float64Array`.
    Float64Array,
    f64,
    "Float64Array"
);
byte_array!(
    /// A JavaScript `BigInt64Array`.
    BigInt64Array,
    i64,
    "BigInt64Array"
);
byte_array!(
    /// A JavaScript `BigUint64Array`.
    BigUint64Array,
    u64,
    "BigUint64Array"
);

/// Reports whether a type's reduced value is base64 bytes.
pub(crate) fn is_bytes_tag(tag: &str) -> bool {
    matches!(
        tag,
        "ArrayBuffer"
            | "DataViewBytes"
            | "Int8Array"
            | "Uint8Array"
            | "Uint8ClampedArray"
            | "Int16Array"
            | "Uint16Array"
            | "Int32Array"
            | "Uint32Array"
            | "Float32Array"
            | "Float64Array"
            | "BigInt64Array"
            | "BigUint64Array"
    )
}
