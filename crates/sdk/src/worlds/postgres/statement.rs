//! SQL statements with bound values, and the columns they read that the
//! driver has no type of its own for.

use std::error::Error as StdError;

use serde_json::Value as Json;
use tokio_postgres::types::private::BytesMut;
use tokio_postgres::types::{Format, FromSql, IsNull, ToSql, Type, to_sql_checked};
use workflow_sdk_rs_protocol::time::Timestamp;

/// Microseconds from the Unix epoch to Postgres's, 2000-01-01.
const POSTGRES_EPOCH_MICROS: i64 = 946_684_800_000_000;

/// A statement's text, with its values as `$1`, `$2` and so on.
#[derive(Debug, Default)]
pub(super) struct Statement {
    pub(super) text: String,
    pub(super) args: Vec<Arg>,
}

/// A statement written out with its `$n` parameters, whose values
/// [`bind`](Statement::bind) adds in order.
pub(super) fn statement(text: impl Into<String>) -> Statement {
    Statement {
        text: text.into(),
        args: Vec::new(),
    }
}

impl Statement {
    /// Binds the next parameter's value.
    pub(super) fn bind(mut self, value: impl Into<Arg>) -> Self {
        self.args.push(value.into());
        self
    }
}

/// Statements under construction. A `;\n` in the SQL text it appends ends a
/// statement, and values are bound. The text names the World's schema as
/// `workflow.`, which is rewritten to the schema it was made for.
pub(super) struct Sql {
    /// What `workflow.` is rewritten to, when it is.
    schema: Option<String>,
    current: Statement,
    statements: Vec<Statement>,
}

impl Sql {
    /// No statements, for the World's schema `schema`.
    pub(super) fn new(schema: &str) -> Self {
        Sql {
            schema: (schema != "workflow").then(|| format!("{}.", super::schema::ident(schema))),
            current: Statement::default(),
            statements: Vec::new(),
        }
    }

    /// Appends SQL text.
    pub(super) fn push(&mut self, sql: &str) -> &mut Self {
        for (index, part) in sql.split(";\n").enumerate() {
            if index > 0 {
                self.end();
            }
            match &self.schema {
                Some(schema) => self
                    .current
                    .text
                    .push_str(&part.replace("workflow.", schema)),
                None => self.current.text.push_str(part),
            }
        }
        self
    }

    /// Appends another's statements, as statements of their own.
    pub(super) fn append(&mut self, other: Sql) {
        self.end();
        self.statements.extend(other.into_statements());
    }

    /// Ends the statement under construction.
    fn end(&mut self) {
        if !self.current.text.is_empty() {
            self.statements.push(std::mem::take(&mut self.current));
        }
    }

    /// The number of statements.
    pub(super) fn len(&self) -> usize {
        self.statements.len() + usize::from(!self.current.text.is_empty())
    }

    /// The statements.
    pub(super) fn into_statements(mut self) -> Vec<Statement> {
        self.end();
        self.statements
    }

    /// Appends a value.
    fn value(&mut self, value: impl Into<Arg>) -> &mut Self {
        self.current.args.push(value.into());
        self.current.text.push('$');
        self.current
            .text
            .push_str(&self.current.args.len().to_string());
        self
    }

    /// Appends text.
    pub(super) fn text(&mut self, value: &str) -> &mut Self {
        self.value(value)
    }

    /// Appends text, or `NULL`.
    pub(super) fn opt_text(&mut self, value: Option<&str>) -> &mut Self {
        self.value(value)
    }

    /// Appends text, or `NULL` for an empty string.
    pub(super) fn text_or_null(&mut self, value: &str) -> &mut Self {
        self.opt_text(Some(value).filter(|value| !value.is_empty()))
    }

    /// Appends an integer.
    pub(super) fn int(&mut self, value: impl Into<i128>) -> &mut Self {
        self.opt_int(Some(value))
    }

    /// Appends an integer, or `NULL`.
    pub(super) fn opt_int(&mut self, value: Option<impl Into<i128>>) -> &mut Self {
        self.value(Arg::Int(value.map(|value| {
            let value: i128 = value.into();
            i64::try_from(value).unwrap_or(i64::MAX)
        })))
    }

    /// Appends a boolean.
    pub(super) fn bool(&mut self, value: bool) -> &mut Self {
        self.value(value)
    }

    /// Appends bytes.
    pub(super) fn bytes(&mut self, value: &[u8]) -> &mut Self {
        self.opt_bytes(Some(value))
    }

    /// Appends bytes, or `NULL`.
    pub(super) fn opt_bytes(&mut self, value: Option<&[u8]>) -> &mut Self {
        self.value(Arg::Bytes(value.map(<[u8]>::to_vec)))
    }

    /// Appends a time, given in Unix milliseconds.
    pub(super) fn time(&mut self, millis: i64) -> &mut Self {
        self.opt_time(Some(millis))
    }

    /// Appends a time, or `NULL`.
    pub(super) fn opt_time(&mut self, millis: Option<i64>) -> &mut Self {
        self.value(Arg::Time(millis.map(|millis| millis.saturating_mul(1000))))
    }

    /// Appends a `jsonb` value.
    pub(super) fn json(&mut self, value: &Json) -> &mut Self {
        self.value(value).push("::jsonb")
    }

    /// Appends a text array.
    pub(super) fn text_array(&mut self, values: &[&str]) -> &mut Self {
        self.value(Arg::Texts(Some(
            values.iter().map(|value| text(value)).collect(),
        )))
        .push("::text[]")
    }
}

/// Text as Postgres takes it: it can't hold NUL.
fn text(value: &str) -> String {
    value.replace('\0', "\u{FFFD}")
}

/// A bound value, written as the type the server gave its parameter.
#[derive(Clone, Debug)]
pub(super) enum Arg {
    Text(Option<String>),
    Int(Option<i64>),
    Bool(Option<bool>),
    Bytes(Option<Vec<u8>>),
    /// A time in Unix microseconds.
    Time(Option<i64>),
    /// JSON text.
    Json(Option<String>),
    Texts(Option<Vec<String>>),
    Ints(Vec<i64>),
}

impl From<&str> for Arg {
    fn from(value: &str) -> Self {
        Arg::Text(Some(text(value)))
    }
}

impl From<&String> for Arg {
    fn from(value: &String) -> Self {
        value.as_str().into()
    }
}

impl From<Option<&str>> for Arg {
    fn from(value: Option<&str>) -> Self {
        Arg::Text(value.map(text))
    }
}

impl From<i64> for Arg {
    fn from(value: i64) -> Self {
        Arg::Int(Some(value))
    }
}

impl From<i32> for Arg {
    fn from(value: i32) -> Self {
        Arg::Int(Some(value.into()))
    }
}

impl From<Option<i32>> for Arg {
    fn from(value: Option<i32>) -> Self {
        Arg::Int(value.map(i64::from))
    }
}

impl From<bool> for Arg {
    fn from(value: bool) -> Self {
        Arg::Bool(Some(value))
    }
}

impl From<&Json> for Arg {
    fn from(value: &Json) -> Self {
        Arg::Json(Some(value.to_string()))
    }
}

impl From<&[String]> for Arg {
    fn from(values: &[String]) -> Self {
        Arg::Texts(Some(values.iter().map(|value| text(value)).collect()))
    }
}

impl From<Option<time::OffsetDateTime>> for Arg {
    fn from(value: Option<time::OffsetDateTime>) -> Self {
        Arg::Time(value.and_then(|at| i64::try_from(at.unix_timestamp_nanos() / 1000).ok()))
    }
}

impl From<time::OffsetDateTime> for Arg {
    fn from(value: time::OffsetDateTime) -> Self {
        Some(value).into()
    }
}

type ToSqlResult = Result<IsNull, Box<dyn StdError + Sync + Send>>;

impl Arg {
    /// Writes the value in Postgres's text format.
    fn write_text(&self, out: &mut BytesMut) -> IsNull {
        let written = match self {
            Arg::Text(Some(text)) | Arg::Json(Some(text)) => {
                out.extend_from_slice(text.as_bytes());
                return IsNull::No;
            }
            Arg::Int(Some(n)) => n.to_string(),
            Arg::Bool(Some(value)) => value.to_string(),
            Arg::Bytes(Some(bytes)) => {
                let mut hex = String::with_capacity(bytes.len() * 2 + 2);
                hex.push_str("\\x");
                for byte in bytes {
                    hex.push(char::from_digit(u32::from(byte >> 4), 16).unwrap_or('0'));
                    hex.push(char::from_digit(u32::from(byte & 15), 16).unwrap_or('0'));
                }
                hex
            }
            Arg::Time(Some(micros)) => timestamp_text(*micros),
            Arg::Texts(Some(texts)) => {
                let quoted: Vec<String> = texts
                    .iter()
                    .map(|text| format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\"")))
                    .collect();
                format!("{{{}}}", quoted.join(","))
            }
            Arg::Ints(ints) => {
                let ints: Vec<String> = ints.iter().map(i64::to_string).collect();
                format!("{{{}}}", ints.join(","))
            }
            _ => return IsNull::Yes,
        };
        out.extend_from_slice(written.as_bytes());
        IsNull::No
    }

    /// Writes the value in the binary format of `ty`.
    fn write_binary(&self, ty: &Type, out: &mut BytesMut) -> ToSqlResult {
        match self {
            Arg::Text(Some(text)) => out.extend_from_slice(text.as_bytes()),
            Arg::Int(Some(n)) => match *ty {
                Type::INT2 => out.extend_from_slice(&i16::try_from(*n)?.to_be_bytes()),
                Type::INT4 => out.extend_from_slice(&i32::try_from(*n)?.to_be_bytes()),
                Type::INT8 => out.extend_from_slice(&n.to_be_bytes()),
                _ => return Err(format!("an integer can't be written as {ty}").into()),
            },
            Arg::Bool(Some(value)) => out.extend_from_slice(&[u8::from(*value)]),
            Arg::Bytes(Some(bytes)) => out.extend_from_slice(bytes),
            Arg::Time(Some(micros)) => {
                out.extend_from_slice(&micros.saturating_sub(POSTGRES_EPOCH_MICROS).to_be_bytes())
            }
            Arg::Json(Some(text)) => {
                // `jsonb` starts with its format's version.
                if *ty == Type::JSONB {
                    out.extend_from_slice(&[1]);
                }
                out.extend_from_slice(text.as_bytes());
            }
            Arg::Texts(Some(texts)) => return texts.to_sql(ty, out),
            Arg::Ints(ints) if *ty == Type::INT4_ARRAY => {
                let ints = ints
                    .iter()
                    .map(|n| i32::try_from(*n))
                    .collect::<Result<Vec<i32>, _>>()?;
                return ints.to_sql(ty, out);
            }
            Arg::Ints(ints) => return ints.to_sql(ty, out),
            _ => return Ok(IsNull::Yes),
        }
        Ok(IsNull::No)
    }
}

impl ToSql for Arg {
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> ToSqlResult {
        match self.encode_format(ty) {
            Format::Text => Ok(self.write_text(out)),
            Format::Binary => self.write_binary(ty, out),
        }
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    /// Text for a parameter whose type only the server knows.
    fn encode_format(&self, ty: &Type) -> Format {
        if *ty == Type::UNKNOWN {
            Format::Text
        } else {
            Format::Binary
        }
    }

    to_sql_checked!();
}

/// A time in Unix microseconds in Postgres's text format.
fn timestamp_text(micros: i64) -> String {
    let at = time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(micros) * 1000)
        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
    let (era, year) = match at.year() {
        year if year > 0 => ("", year),
        year => (" BC", 1 - year),
    };
    format!(
        "{year:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}+00{era}",
        u8::from(at.month()),
        at.day(),
        at.hour(),
        at.minute(),
        at.second(),
        at.microsecond()
    )
}

/// An integer column of any width.
pub(super) struct Int(pub(super) i64);

impl<'a> FromSql<'a> for Int {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn StdError + Sync + Send>> {
        Ok(Int(match *ty {
            Type::INT2 => i64::from(i16::from_be_bytes(raw.try_into()?)),
            Type::INT4 => i64::from(i32::from_be_bytes(raw.try_into()?)),
            _ => i64::from_be_bytes(raw.try_into()?),
        }))
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::INT2 | Type::INT4 | Type::INT8)
    }
}

/// A `timestamptz` column, to the nearest millisecond.
pub(super) struct Time(pub(super) Timestamp);

impl<'a> FromSql<'a> for Time {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn StdError + Sync + Send>> {
        let micros = i64::from_be_bytes(raw.try_into()?).saturating_add(POSTGRES_EPOCH_MICROS);
        Ok(Time(Timestamp(micros.saturating_add(500).div_euclid(1000))))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TIMESTAMPTZ
    }
}

#[cfg(test)]
#[path = "statement_tests.rs"]
mod tests;
