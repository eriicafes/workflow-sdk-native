//! A delivery, and a client write decided on a Store, over bytes: the safe
//! half of the C ABI and the wasm exports.
//!
//! A [`Session`] holds one delivery's [`core::Session`] and an output
//! buffer. Each call
//! decodes its input in the session's [`Format`] and writes its output: the
//! call's [`Status`] as one byte, then on success the session's reply, such
//! as its next [`Turn`], so a host reads what to do next without another
//! call, and on failure the error as UTF-8 text.
//!
//! A [`CallSession`] does the same for one [`core::CallSession`]: its
//! output is the session's
//! [`CallNext`](workflow_sdk_rs_core::protocol::transactions::CallNext).
//!
//! A [`PureSession`] answers the core's pure calls.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;
use workflow_sdk_rs_core::protocol::transactions::{CallStart, TransactionAnswer};
use workflow_sdk_rs_core::protocol::worker::{
    Command, DeliveryStart, Feed, Host as Description, StepCommand, Turn,
};
use workflow_sdk_rs_core::session as core;
use workflow_sdk_rs_protocol::cbor::Decode;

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
    /// The call succeeded; the output holds the session's reply.
    Ok = 0,
    /// The input did not decode; the output holds why.
    Decode = 1,
    /// The session refused the message in its state; the output holds why.
    Protocol = 2,
    /// The call was made out of order, such as a feed before start; the
    /// output holds why.
    Misuse = 3,
    /// The core panicked. The session is unusable and holds no delivery.
    Panic = 4,
}

/// A host that deliveries start on, described over bytes once.
pub struct Host {
    format: Format,
    description: Option<Arc<Description>>,
    output: Vec<u8>,
}

impl Host {
    /// Returns a host that has not been described.
    pub fn new(format: Format) -> Self {
        Host {
            format,
            description: None,
            output: Vec::new(),
        }
    }

    /// Describes the host with an encoded
    /// [`Host`](workflow_sdk_rs_core::protocol::worker::Host), and writes a
    /// null reply to the output.
    pub fn describe(&mut self, input: &[u8]) -> Status {
        let result = catch_unwind(AssertUnwindSafe(|| {
            let description =
                decode(self.format, input).map_err(|error| (Status::Decode, error))?;
            self.description = Some(Arc::new(description));
            succeed(&mut self.output, self.format, &())
        }));
        match result {
            Ok(Ok(())) => Status::Ok,
            Ok(Err((status, message))) => fail(&mut self.output, status, &message),
            Err(panic) => fail(&mut self.output, Status::Panic, &panicked(panic.as_ref())),
        }
    }

    /// Returns the output of the last call: its status byte, then its reply
    /// or error.
    pub fn output(&self) -> &[u8] {
        &self.output
    }

    /// Writes a misuse of the host, such as a null input, to the output.
    pub fn misuse(&mut self, message: &str) {
        fail(&mut self.output, Status::Misuse, message);
    }
}

/// One delivery driven over bytes.
pub struct Session {
    format: Format,
    delivery: Option<core::Session>,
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

    /// Starts the delivery from an encoded [`DeliveryStart`] on `host`, which
    /// must be described, and writes its first [`Turn`] to the output.
    pub fn start(&mut self, host: &Host, input: &[u8]) -> Status {
        self.guard(|session| -> Result<Turn, _> {
            let Some(host) = &host.description else {
                return Err((Status::Misuse, "the host has not been described".into()));
            };
            if session.delivery.is_some() {
                return Err((Status::Misuse, "the delivery has already started".into()));
            }
            let start: DeliveryStart = session.decode(input)?;
            let (delivery, turn) = core::Session::start(host.clone(), start);
            session.delivery = Some(delivery);
            Ok(turn)
        })
    }

    /// Feeds the session an encoded [`Feed`], and writes its next [`Turn`]
    /// to the output.
    pub fn feed(&mut self, input: &[u8]) -> Status {
        self.guard(|session| {
            let feed: Feed = session.decode(input)?;
            let delivery = session.delivery.as_mut().ok_or_else(not_started)?;
            delivery
                .feed(feed)
                .map_err(|error| (Status::Protocol, error.to_string()))
        })
    }

    /// Sends the session an encoded [`Command`] of the workflow it
    /// replays, and writes its [`CommandReply`] to the output.
    ///
    /// [`CommandReply`]: workflow_sdk_rs_core::protocol::worker::CommandReply
    pub fn command(&mut self, input: &[u8]) -> Status {
        self.guard(|session| {
            let command: Command = session.decode(input)?;
            let delivery = session.delivery.as_mut().ok_or_else(not_started)?;
            delivery
                .command(command)
                .map_err(|error| (Status::Protocol, error.to_string()))
        })
    }

    /// Sends the session an encoded [`StepCommand`] of a step the host runs
    /// for it, and writes its [`CommandReply`] to the output.
    ///
    /// [`CommandReply`]: workflow_sdk_rs_core::protocol::worker::CommandReply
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
            Err(panic) => {
                self.delivery = None;
                fail(&mut self.output, Status::Panic, &panicked(panic.as_ref()))
            }
        }
    }

    fn decode<T: Decode + DeserializeOwned>(&self, input: &[u8]) -> Result<T, (Status, String)> {
        decode(self.format, input).map_err(|error| (Status::Decode, error))
    }
}

/// One client write decided on a Store, driven over bytes.
pub struct CallSession {
    format: Format,
    call: Option<core::CallSession>,
    output: Vec<u8>,
}

impl CallSession {
    /// Returns a session that has not started a call.
    pub fn new(format: Format) -> Self {
        CallSession {
            format,
            call: None,
            output: Vec::new(),
        }
    }

    /// Starts the call from an encoded [`CallStart`].
    pub fn start(&mut self, input: &[u8]) -> Status {
        self.guard(|session| {
            if session.call.is_some() {
                return Err((Status::Misuse, "the call has already started".into()));
            }
            let start: CallStart =
                decode(session.format, input).map_err(|error| (Status::Decode, error))?;
            session.call = Some(core::CallSession::start(start));
            Ok(())
        })
    }

    /// Answers the session's request with an encoded [`TransactionAnswer`].
    pub fn send(&mut self, input: &[u8]) -> Status {
        self.guard(|session| {
            let answer: TransactionAnswer =
                decode(session.format, input).map_err(|error| (Status::Decode, error))?;
            let call = session.call.as_mut().ok_or_else(call_not_started)?;
            call.send(answer)
                .map_err(|error| (Status::Protocol, error.0))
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

    /// Runs a call and writes what the session needs next, or the call's
    /// error, to the output. A panic drops the call.
    fn guard(&mut self, call: impl FnOnce(&mut Self) -> Result<(), (Status, String)>) -> Status {
        let result = catch_unwind(AssertUnwindSafe(|| {
            call(self)?;
            let session = self.call.as_ref().ok_or_else(call_not_started)?;
            succeed(&mut self.output, self.format, &session.next())
        }));
        match result {
            Ok(Ok(())) => Status::Ok,
            Ok(Err((status, message))) => fail(&mut self.output, status, &message),
            Err(panic) => {
                self.call = None;
                fail(&mut self.output, Status::Panic, &panicked(panic.as_ref()))
            }
        }
    }
}

/// The core's pure functions, called over bytes.
pub struct PureSession {
    format: Format,
    output: Vec<u8>,
}

impl PureSession {
    /// Returns a session for pure calls encoded in `format`.
    pub fn new(format: Format) -> Self {
        PureSession {
            format,
            output: Vec::new(),
        }
    }

    /// Answers an encoded [`PureCall`] with its [`PureReply`].
    ///
    /// [`PureCall`]: workflow_sdk_rs_protocol::pure::PureCall
    /// [`PureReply`]: workflow_sdk_rs_protocol::pure::PureReply
    pub fn call(&mut self, input: &[u8]) -> Status {
        let format = self.format;
        let result = catch_unwind(AssertUnwindSafe(|| {
            let call = decode(format, input).map_err(|error| (Status::Decode, error))?;
            let reply =
                workflow_sdk_rs_core::pure::call(call).map_err(|error| (Status::Misuse, error))?;
            succeed(&mut self.output, format, &reply)
        }));
        match result {
            Ok(Ok(())) => Status::Ok,
            Ok(Err((status, message))) => fail(&mut self.output, status, &message),
            Err(panic) => fail(&mut self.output, Status::Panic, &panicked(panic.as_ref())),
        }
    }

    /// Returns the output of the last call.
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

/// The error of a call the core panicked in, with the panic's message.
pub(crate) fn panicked(payload: &(dyn std::any::Any + Send)) -> String {
    let message = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown panic");
    format!("workflow runtime panicked: {message}")
}

/// Writes a failed call's output: its status, then its error. Returns the
/// status.
fn fail(output: &mut Vec<u8>, status: Status, message: &str) -> Status {
    output.clear();
    output.push(status as u8);
    output.extend_from_slice(message.as_bytes());
    status
}

pub(crate) fn decode<T: Decode + DeserializeOwned>(
    format: Format,
    input: &[u8],
) -> Result<T, String> {
    match format {
        Format::Cbor => {
            workflow_sdk_rs_protocol::cbor::from_slice(input).map_err(|error| error.to_string())
        }
        #[cfg(feature = "json")]
        Format::Json => serde_json::from_slice(input).map_err(|error| error.to_string()),
    }
}

pub(crate) fn encode<T: Serialize>(
    format: Format,
    value: &T,
    output: &mut Vec<u8>,
) -> Result<(), String> {
    match format {
        Format::Cbor => {
            workflow_sdk_rs_protocol::cbor::write(output, value).map_err(|error| error.to_string())
        }
        #[cfg(feature = "json")]
        Format::Json => serde_json::to_writer(output, value).map_err(|error| error.to_string()),
    }
}

fn not_started() -> (Status, String) {
    (Status::Misuse, "the delivery has not started".into())
}

fn call_not_started() -> (Status, String) {
    (Status::Misuse, "the call has not started".into())
}
