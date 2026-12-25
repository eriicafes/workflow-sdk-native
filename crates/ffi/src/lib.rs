//! C ABI over the Workflow SDK native core, for Go, Swift and other native
//! hosts.
//!
//! A host drives one delivery per session:
//!
//! 1. `wfn_delivery_new` creates a session in a format: 0 for CBOR, or 1
//!    for JSON when built with the `json` feature.
//! 2. `wfn_delivery_start` starts it from an encoded `DeliveryStart`.
//! 3. The host reads the output, an encoded `Next`, with
//!    `wfn_delivery_output` and `wfn_delivery_output_len`, does what it
//!    asks and answers with `wfn_delivery_send` and an encoded
//!    `HostMessage`, which writes the next `Next`. It loops until `Next` is
//!    `done`.
//! 4. `wfn_delivery_free` frees the session.
//!
//! A World drives one World rules decision per `rules` session in the same
//! way: `wfn_rules_new`, `wfn_rules_start` with an encoded `RulesStart`,
//! then `wfn_rules_send` with an encoded `RulesAnswer` for each `read` the
//! output asks for, until it is `done`; `wfn_rules_output`,
//! `wfn_rules_output_len` and `wfn_rules_free` as for a delivery.
//!
//! Every call returns a status: 0 when it succeeded, and otherwise the
//! output holds the error as UTF-8 text. Input buffers stay the caller's; the
//! output belongs to the session and stays valid until its next call. Every
//! exported symbol starts with `wfn_`.

#[cfg(target_arch = "wasm32")]
mod host_zstd;
pub mod session;

use std::slice;

use session::{Format, RulesSession, Session, Status};

/// The status of a call: 0 succeeded, 1 the input did not decode, 2 the
/// machine refused the message, 3 the call was out of order or its
/// arguments were invalid, 4 the core panicked.
pub type WfnStatus = i32;

/// Returns the worker protocol version the core speaks, so a host can refuse
/// a core it does not match.
#[unsafe(no_mangle)]
pub extern "C" fn wfn_protocol_version() -> u32 {
    workflow_native_core::PROTOCOL_VERSION
}

/// Returns the World spec version the core follows.
#[unsafe(no_mangle)]
pub extern "C" fn wfn_spec_version() -> u32 {
    workflow_native_protocol::SPEC_VERSION
}

/// Creates a session whose messages are encoded in `format`: 0 for CBOR, 1
/// for JSON when the library is built with JSON. Returns null for another
/// format. Free it with
/// `wfn_delivery_free`. In WebAssembly it first installs the host's zstd in
/// the core.
#[unsafe(no_mangle)]
pub extern "C" fn wfn_delivery_new(format: u32) -> *mut Session {
    #[cfg(target_arch = "wasm32")]
    host_zstd::install();
    match Format::from_code(format) {
        Some(format) => Box::into_raw(Box::new(Session::new(format))),
        None => std::ptr::null_mut(),
    }
}

/// Starts the session's delivery from the encoded `DeliveryStart` at
/// `input`, `len` bytes long, and writes the first `Next` to the output.
///
/// # Safety
///
/// `session` is null or a live session from `wfn_delivery_new`, used by one
/// thread at a time. `input` points to `len` readable bytes, or `len` is 0.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfn_delivery_start(
    session: *mut Session,
    input: *const u8,
    len: usize,
) -> WfnStatus {
    // SAFETY: the caller passes a live session or null, and `len` readable
    // bytes at `input`.
    unsafe { call(session, input, len, Session::start) }
}

/// Answers the session's delivery with the encoded `HostMessage` at `input`,
/// `len` bytes long, and writes the next `Next` to the output.
///
/// # Safety
///
/// As for `wfn_delivery_start`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfn_delivery_send(
    session: *mut Session,
    input: *const u8,
    len: usize,
) -> WfnStatus {
    // SAFETY: as in `wfn_delivery_start`.
    unsafe { call(session, input, len, Session::send) }
}

/// Sends the encoded `Command` at `input`, `len` bytes long, of the workflow
/// the delivery has activated, and writes the `CommandReply` to the output.
///
/// # Safety
///
/// As for `wfn_delivery_start`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfn_delivery_command(
    session: *mut Session,
    input: *const u8,
    len: usize,
) -> WfnStatus {
    // SAFETY: as in `wfn_delivery_start`.
    unsafe { call(session, input, len, Session::command) }
}

/// Sends the encoded `StepCommand` at `input`, `len` bytes long, of a step
/// the host runs for the delivery, and writes the `CommandReply` to the
/// output.
///
/// # Safety
///
/// As for `wfn_delivery_start`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfn_delivery_step_command(
    session: *mut Session,
    input: *const u8,
    len: usize,
) -> WfnStatus {
    // SAFETY: as in `wfn_delivery_start`.
    unsafe { call(session, input, len, Session::step_command) }
}

/// Writes the delivery's current `Next` to the output again.
///
/// # Safety
///
/// `session` is null or a live session from `wfn_delivery_new`, used by one
/// thread at a time.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfn_delivery_next(session: *mut Session) -> WfnStatus {
    // SAFETY: the caller passes a live session or null.
    match unsafe { session.as_mut() } {
        Some(session) => session.current() as WfnStatus,
        None => Status::Misuse as WfnStatus,
    }
}

/// Returns the start of the output of the session's last call. It stays
/// valid until the session's next call or `wfn_delivery_free`.
///
/// # Safety
///
/// `session` is null or a live session from `wfn_delivery_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfn_delivery_output(session: *const Session) -> *const u8 {
    // SAFETY: the caller passes a live session or null.
    match unsafe { session.as_ref() } {
        Some(session) => session.output().as_ptr(),
        None => std::ptr::null(),
    }
}

/// Returns the length in bytes of the output of the session's last call.
///
/// # Safety
///
/// `session` is null or a live session from `wfn_delivery_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfn_delivery_output_len(session: *const Session) -> usize {
    // SAFETY: the caller passes a live session or null.
    match unsafe { session.as_ref() } {
        Some(session) => session.output().len(),
        None => 0,
    }
}

/// Frees a session. Null is ignored.
///
/// # Safety
///
/// `session` is null or a live session from `wfn_delivery_new`, not used
/// again after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfn_delivery_free(session: *mut Session) {
    if !session.is_null() {
        // SAFETY: the session came from `Box::into_raw` in
        // `wfn_delivery_new` and the caller does not use it again.
        drop(unsafe { Box::from_raw(session) });
    }
}

/// Creates a World rules session whose messages are encoded in `format`, as
/// `wfn_delivery_new` does. Free it with `wfn_rules_free`.
#[unsafe(no_mangle)]
pub extern "C" fn wfn_rules_new(format: u32) -> *mut RulesSession {
    match Format::from_code(format) {
        Some(format) => Box::into_raw(Box::new(RulesSession::new(format))),
        None => std::ptr::null_mut(),
    }
}

/// Starts the session's decision from the encoded `RulesStart` at `input`,
/// `len` bytes long, and writes the first `RulesNext` to the output.
///
/// # Safety
///
/// `session` is null or a live session from `wfn_rules_new`, used by one
/// thread at a time. `input` points to `len` readable bytes, or `len` is 0.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfn_rules_start(
    session: *mut RulesSession,
    input: *const u8,
    len: usize,
) -> WfnStatus {
    // SAFETY: the caller passes a live session or null, and `len` readable
    // bytes at `input`.
    unsafe { call(session, input, len, RulesSession::start) }
}

/// Answers the session's reads with the encoded `RulesAnswer` at `input`,
/// `len` bytes long, and writes the next `RulesNext` to the output.
///
/// # Safety
///
/// As for `wfn_rules_start`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfn_rules_send(
    session: *mut RulesSession,
    input: *const u8,
    len: usize,
) -> WfnStatus {
    // SAFETY: as in `wfn_rules_start`.
    unsafe { call(session, input, len, RulesSession::send) }
}

/// Returns the start of the output of the rules session's last call. It
/// stays valid until the session's next call or `wfn_rules_free`.
///
/// # Safety
///
/// `session` is null or a live session from `wfn_rules_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfn_rules_output(session: *const RulesSession) -> *const u8 {
    // SAFETY: the caller passes a live session or null.
    match unsafe { session.as_ref() } {
        Some(session) => session.output().as_ptr(),
        None => std::ptr::null(),
    }
}

/// Returns the length in bytes of the output of the rules session's last
/// call.
///
/// # Safety
///
/// `session` is null or a live session from `wfn_rules_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfn_rules_output_len(session: *const RulesSession) -> usize {
    // SAFETY: the caller passes a live session or null.
    match unsafe { session.as_ref() } {
        Some(session) => session.output().len(),
        None => 0,
    }
}

/// Frees a rules session. Null is ignored.
///
/// # Safety
///
/// `session` is null or a live session from `wfn_rules_new`, not used again
/// after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfn_rules_free(session: *mut RulesSession) {
    if !session.is_null() {
        // SAFETY: the session came from `Box::into_raw` in `wfn_rules_new`
        // and the caller does not use it again.
        drop(unsafe { Box::from_raw(session) });
    }
}

/// Runs a session call on the bytes at `input`.
///
/// # Safety
///
/// `session` is null or a live session, and `input` points to `len`
/// readable bytes or `len` is 0.
unsafe fn call<S>(
    session: *mut S,
    input: *const u8,
    len: usize,
    method: fn(&mut S, &[u8]) -> Status,
) -> WfnStatus {
    // SAFETY: the caller passes a live session or null.
    let Some(session) = (unsafe { session.as_mut() }) else {
        return Status::Misuse as WfnStatus;
    };
    // SAFETY: the caller passes `len` readable bytes at `input`.
    match unsafe { bytes(input, len) } {
        Some(bytes) => method(session, bytes) as WfnStatus,
        None => Status::Misuse as WfnStatus,
    }
}

/// The `len` bytes at `input`; `None` when `input` is null and `len` is not
/// 0.
///
/// # Safety
///
/// `input` points to `len` readable bytes that outlive the slice, or `len`
/// is 0.
unsafe fn bytes<'a>(input: *const u8, len: usize) -> Option<&'a [u8]> {
    if len == 0 {
        Some(&[])
    } else if input.is_null() {
        None
    } else {
        // SAFETY: the caller passes `len` readable bytes at `input`.
        Some(unsafe { slice::from_raw_parts(input, len) })
    }
}
