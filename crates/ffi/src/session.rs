//! A delivery, and a World rules decision, over bytes: the safe half of the
//! C ABI and the wasm exports.
//!
//! A [`Session`] holds one [`Delivery`] and an output buffer. Each call
//! decodes its input in the session's [`Format`] and writes its output: the
//! call's [`Status`] as one byte, then on success the machine's reply, such
//! as its [`Next`], so a host reads what to do next without another call,
//! and on failure the error as UTF-8 text.
//!
//! A [`RulesSession`] does the same for one [`Rules`] decision: its output
//! is the machine's
//! [`RulesNext`](workflow_native_core::protocol::rules::RulesNext).

use std::panic::{AssertUnwindSafe, catch_unwind};

use serde::Serialize;
use serde::de::DeserializeOwned;
use workflow_native_core::delivery::Delivery;
use workflow_native_core::protocol::rules::{RulesAnswer, RulesStart};
use workflow_native_core::protocol::worker::{
    Command, DeliveryStart, HostMessage, Next, StepCommand,
};
use workflow_native_core::rules::Rules;

/// How messages are encoded across the boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    /// CBOR, the format hosts use.
    Cbor,
    /// JSON, for debugging and for hosts without a CBOR codec. Only with
    /// the `json` feature.
    #[cfg(feature = "json")]
    Json,
}

impl Format {
    /// Returns the format a C caller names: 0 is CBOR, 1 is JSON when the
    /// `json` feature is on.
    pub fn from_code(code: u32) -> Option<Self> {
        match code {
            0 => Some(Format::Cbor),
            #[cfg(feature = "json")]
            1 => Some(Format::Json),
            _ => None,
        }
    }
}

/// How a call ended. A call's output starts with it, as a byte.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Status {
    /// The call succeeded; the output holds the machine's next request.
    Ok = 0,
    /// The input did not decode; the output holds why.
    Decode = 1,
    /// The machine refused the message in its state; the output holds why.
    Protocol = 2,
    /// The call was made out of order, such as a send before start; the
    /// output holds why.
    Misuse = 3,
    /// The core panicked. The session is unusable and holds no delivery.
    Panic = 4,
}

/// One delivery driven over bytes.
pub struct Session {
    format: Format,
    delivery: Option<Delivery>,
    output: Vec<u8>,
}

impl Session {
    /// Returns a session that has not started a delivery.
    pub fn new(format: Format) -> Self {
        Session {
            format,
            delivery: None,
            output: Vec::new(),
        }
    }

    /// Starts the delivery from an encoded [`DeliveryStart`].
    pub fn start(&mut self, input: &[u8]) -> Status {
        self.guard(|session| {
            if session.delivery.is_some() {
                return Err((Status::Misuse, "the delivery has already started".into()));
            }
            let start: DeliveryStart = session.decode(input)?;
            session.delivery = Some(Delivery::start(start));
            session.next()
        })
    }

    /// Answers the machine with an encoded [`HostMessage`].
    pub fn send(&mut self, input: &[u8]) -> Status {
        self.guard(|session| {
            let message: HostMessage = session.decode(input)?;
            let delivery = session.delivery.as_mut().ok_or_else(not_started)?;
            delivery
                .send(message)
                .map_err(|error| (Status::Protocol, error.to_string()))?;
            session.next()
        })
    }

    /// Sends the machine an encoded [`Command`] of the workflow it has
    /// activated, and writes its [`CommandReply`] to the output.
    ///
    /// [`CommandReply`]: workflow_native_core::protocol::worker::CommandReply
    pub fn command(&mut self, input: &[u8]) -> Status {
        self.guard(|session| {
            let command: Command = session.decode(input)?;
            let delivery = session.delivery.as_mut().ok_or_else(not_started)?;
            delivery
                .command(command)
                .map_err(|error| (Status::Protocol, error.to_string()))
        })
    }

    /// Sends the machine an encoded [`StepCommand`] of a step the host runs
    /// for it, and writes its [`CommandReply`] to the output.
    ///
    /// [`CommandReply`]: workflow_native_core::protocol::worker::CommandReply
    pub fn step_command(&mut self, input: &[u8]) -> Status {
        self.guard(|session| {
            let command: StepCommand = session.decode(input)?;
            let delivery = session.delivery.as_mut().ok_or_else(not_started)?;
            delivery
                .step_command(command)
                .map_err(|error| (Status::Protocol, error.to_string()))
        })
    }

    /// Returns the output of the last call: its status byte, then its reply
    /// or error.
    pub fn output(&self) -> &[u8] {
        &self.output
    }

    /// Returns the reply or error of the last call, after its status byte.
    pub fn reply(&self) -> &[u8] {
        self.output.get(1..).unwrap_or_default()
    }

    /// Writes a misuse of the session, such as a null input, to the output.
    pub fn misuse(&mut self, message: &str) {
        fail(&mut self.output, Status::Misuse, message);
    }

    /// Runs a call and writes what it returns, or its error, to the output.
    /// A panic drops the delivery.
    fn guard<T: Serialize>(
        &mut self,
        call: impl FnOnce(&mut Self) -> Result<T, (Status, String)>,
    ) -> Status {
        let result = catch_unwind(AssertUnwindSafe(|| {
            let value = call(self)?;
            succeed(&mut self.output, self.format, &value)
        }));
        match result {
            Ok(Ok(())) => Status::Ok,
            Ok(Err((status, message))) => fail(&mut self.output, status, &message),
            Err(_) => {
                self.delivery = None;
                fail(&mut self.output, Status::Panic, "the core panicked")
            }
        }
    }

    fn next(&mut self) -> Result<Next, (Status, String)> {
        let delivery = self.delivery.as_ref().ok_or_else(not_started)?;
        Ok(delivery.next())
    }

    fn decode<T: DeserializeOwned>(&self, input: &[u8]) -> Result<T, (Status, String)> {
        decode(self.format, input).map_err(|error| (Status::Decode, error))
    }
}

/// One World rules decision driven over bytes.
pub struct RulesSession {
    format: Format,
    rules: Option<Rules>,
    output: Vec<u8>,
}

impl RulesSession {
    /// Returns a session that has not started a decision.
    pub fn new(format: Format) -> Self {
        RulesSession {
            format,
            rules: None,
            output: Vec::new(),
        }
    }

    /// Starts the decision from an encoded [`RulesStart`].
    pub fn start(&mut self, input: &[u8]) -> Status {
        self.guard(|session| {
            if session.rules.is_some() {
                return Err((Status::Misuse, "the decision has already started".into()));
            }
            let start: RulesStart =
                decode(session.format, input).map_err(|error| (Status::Decode, error))?;
            session.rules = Some(Rules::start(start));
            Ok(())
        })
    }

    /// Answers the machine's reads with an encoded [`RulesAnswer`].
    pub fn send(&mut self, input: &[u8]) -> Status {
        self.guard(|session| {
            let answer: RulesAnswer =
                decode(session.format, input).map_err(|error| (Status::Decode, error))?;
            let rules = session.rules.as_mut().ok_or_else(rules_not_started)?;
            rules
                .send(answer)
                .map_err(|error| (Status::Protocol, error.to_string()))
        })
    }

    /// Returns the output of the last call: its status byte, then its reply
    /// or error.
    pub fn output(&self) -> &[u8] {
        &self.output
    }

    /// Returns the reply or error of the last call, after its status byte.
    pub fn reply(&self) -> &[u8] {
        self.output.get(1..).unwrap_or_default()
    }

    /// Writes a misuse of the session, such as a null input, to the output.
    pub fn misuse(&mut self, message: &str) {
        fail(&mut self.output, Status::Misuse, message);
    }

    /// Runs a call and writes what the machine needs next, or the call's
    /// error, to the output. A panic drops the decision.
    fn guard(&mut self, call: impl FnOnce(&mut Self) -> Result<(), (Status, String)>) -> Status {
        let result = catch_unwind(AssertUnwindSafe(|| {
            call(self)?;
            let rules = self.rules.as_ref().ok_or_else(rules_not_started)?;
            succeed(&mut self.output, self.format, rules.next())
        }));
        match result {
            Ok(Ok(())) => Status::Ok,
            Ok(Err((status, message))) => fail(&mut self.output, status, &message),
            Err(_) => {
                self.rules = None;
                fail(&mut self.output, Status::Panic, "the core panicked")
            }
        }
    }
}

/// Writes a successful call's output: status 0, then `value`.
fn succeed<T: Serialize>(
    output: &mut Vec<u8>,
    format: Format,
    value: &T,
) -> Result<(), (Status, String)> {
    output.clear();
    output.push(Status::Ok as u8);
    encode(format, value, output)
        .map_err(|error| (Status::Decode, format!("encoding the output: {error}")))
}

/// Writes a failed call's output: its status, then its error. Returns the
/// status.
fn fail(output: &mut Vec<u8>, status: Status, message: &str) -> Status {
    output.clear();
    output.push(status as u8);
    output.extend_from_slice(message.as_bytes());
    status
}

pub(crate) fn decode<T: DeserializeOwned>(format: Format, input: &[u8]) -> Result<T, String> {
    match format {
        Format::Cbor => workflow_native_protocol::cbor::from_slice(input).map_err(cbor_error),
        #[cfg(feature = "json")]
        Format::Json => serde_json::from_slice(input).map_err(|error| error.to_string()),
    }
}

/// Describes a CBOR decoding error in words: the message of a value the
/// protocol's types refuse, or what makes the input malformed CBOR.
fn cbor_error<E: std::fmt::Debug>(error: cbor4ii::serde::DecodeError<E>) -> String {
    use cbor4ii::core::error::DecodeError as Malformed;
    let error = match error {
        cbor4ii::serde::DecodeError::Custom(message) => return message.into(),
        cbor4ii::serde::DecodeError::Core(error) => error,
    };
    let (reason, name) = match error {
        Malformed::Eof { name, .. } => ("the input ends early".to_string(), name),
        Malformed::Mismatch { name, found } => {
            (format!("unexpected initial byte {found:#04x}"), name)
        }
        Malformed::Unsupported { name, found } => {
            (format!("unsupported initial byte {found:#04x}"), name)
        }
        Malformed::LengthOverflow { name, .. } | Malformed::CastOverflow { name } => {
            ("a length is longer than the input".to_string(), name)
        }
        Malformed::RequireLength { name, .. } => {
            ("an indefinite length is not allowed here".to_string(), name)
        }
        Malformed::RequireUtf8 { name } => ("a text string is not UTF-8".to_string(), name),
        Malformed::DepthOverflow { name } => ("the input nests too deep".to_string(), name),
        other => return format!("not valid CBOR: {other:?}"),
    };
    format!("not valid CBOR: {reason} (reading {name})")
}

pub(crate) fn encode<T: Serialize>(
    format: Format,
    value: &T,
    output: &mut Vec<u8>,
) -> Result<(), String> {
    match format {
        Format::Cbor => workflow_native_protocol::cbor::to_writer(output, value)
            .map_err(|error| error.to_string()),
        #[cfg(feature = "json")]
        Format::Json => serde_json::to_writer(output, value).map_err(|error| error.to_string()),
    }
}

fn not_started() -> (Status, String) {
    (Status::Misuse, "the delivery has not started".into())
}

fn rules_not_started() -> (Status, String) {
    (Status::Misuse, "the decision has not started".into())
}
