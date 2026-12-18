//! A delivery over bytes: the safe half of the C ABI and the wasm exports.
//!
//! A [`Session`] holds one [`Delivery`] and an output buffer. Each call
//! decodes its input in the session's [`Format`], and on success writes the
//! machine's [`Next`] to the output, so a host reads what to do next without
//! another call. On failure the output holds the error as UTF-8 text.

use std::panic::{AssertUnwindSafe, catch_unwind};

use serde::Serialize;
use serde::de::DeserializeOwned;
use workflow_native_core::delivery::Delivery;
use workflow_native_core::protocol::worker::{
    Command, DeliveryStart, HostMessage, Next, StepCommand,
};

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

/// How a call ended. The C ABI returns it as an integer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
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

    /// Writes the machine's [`Next`] to the output again.
    pub fn current(&mut self) -> Status {
        self.guard(Self::next)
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

    /// Returns the output of the last call.
    pub fn output(&self) -> &[u8] {
        &self.output
    }

    /// Runs a call and writes what it returns, or its error, to the output.
    /// A panic drops the delivery.
    fn guard<T: Serialize>(
        &mut self,
        call: impl FnOnce(&mut Self) -> Result<T, (Status, String)>,
    ) -> Status {
        let result = catch_unwind(AssertUnwindSafe(|| {
            let value = call(self)?;
            self.output.clear();
            encode(self.format, &value, &mut self.output)
                .map_err(|error| (Status::Decode, format!("encoding the output: {error}")))
        }));
        match result {
            Ok(Ok(())) => Status::Ok,
            Ok(Err((status, message))) => {
                self.output = message.into_bytes();
                status
            }
            Err(_) => {
                self.delivery = None;
                self.output = b"the core panicked".to_vec();
                Status::Panic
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

pub(crate) fn decode<T: DeserializeOwned>(format: Format, input: &[u8]) -> Result<T, String> {
    match format {
        Format::Cbor => cbor4ii::serde::from_slice(input).map_err(|error| error.to_string()),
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
        Format::Cbor => cbor4ii::serde::to_writer(output, value).map_err(|error| error.to_string()),
        #[cfg(feature = "json")]
        Format::Json => serde_json::to_writer(output, value).map_err(|error| error.to_string()),
    }
}

fn not_started() -> (Status, String) {
    (Status::Misuse, "the delivery has not started".into())
}
