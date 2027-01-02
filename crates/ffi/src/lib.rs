//! C ABI over the Workflow SDK native core, for Go, Swift and other native
//! hosts.
//!
//! A host describes itself once, `wdk_host_new` then `wdk_host_describe`
//! with an encoded `Host`, and starts its deliveries on that until
//! `wdk_host_free`. It drives one delivery per session:
//!
//! 1. `wdk_delivery_new` creates a session in a format: 0 for CBOR, or 1
//!    for JSON when built with the `json` feature.
//! 2. `wdk_delivery_start` starts it on the host from an encoded
//!    `DeliveryStart` and returns the first `Turn`.
//! 3. The host carries out the turn's actions and feeds their answers with
//!    `wdk_delivery_feed` and an encoded `Feed`, which returns the next
//!    `Turn`. While the workflow replays and while steps run, it sends their
//!    commands with `wdk_delivery_command` and `wdk_delivery_step_command`.
//!    It loops until a turn holds `done`.
//! 4. `wdk_delivery_free` frees the session.
//!
//! On a World with transactions, a turn may also ask to `read` records or
//! `commit` a write, which the host answers with a `transaction` answer. Such a
//! World has each client write decided in a `call` session the same way:
//! `wdk_call_new`, `wdk_call_start` with an encoded `CallStart`, then
//! `wdk_call_send` with an encoded `TransactionAnswer` for each `read` or
//! `commit` the output asks for, until it is `done`, and `wdk_call_free`.
//!
//! The core's pure functions, which hosts call rather than keep copies of
//! (a queue's routing, stream names and frames, run keys, the payload
//! envelope), take a `pure` session: `wdk_pure_new`, then `wdk_pure_call`
//! with an encoded `PureCall` for each, which returns its `PureReply`, and
//! `wdk_pure_free`.
//!
//! Every call returns its output, a [`WfnOutput`]: a status byte, then on
//! success the encoded reply, and otherwise the error as UTF-8 text. Status
//! 0 succeeded, 1 the input did not decode, 2 the session refused the
//! message, 3 the call was out of order or its arguments were invalid, and
//! 4 the core panicked, with the panic's message. Input buffers stay the caller's; the output belongs
//! to the session and stays valid until its next call. Every exported
//! symbol starts with `wdk_`.

#[cfg(target_arch = "wasm32")]
mod host_zstd;
#[cfg(any(target_arch = "wasm32", test))]
mod panic_report;
pub mod session;

use std::slice;

use session::{CallSession, Format, Host, PureSession, Session, Status};

/// The output of a call: where it is in memory and its length in bytes. Its
/// first byte is the call's status. In WebAssembly, where a function returns
/// one value, it is a 64-bit integer instead, the address in its low 32 bits
/// and the length in its high 32 bits.
#[cfg(not(target_arch = "wasm32"))]
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct WfnOutput {
    /// The output's first byte.
    pub ptr: *const u8,
    /// The output's length in bytes, the status byte included.
    pub len: usize,
}

/// The output of a call: its address in the low 32 bits and its length in
/// bytes in the high 32 bits. Its first byte is the call's status.
#[cfg(target_arch = "wasm32")]
pub type WfnOutput = u64;

/// The output of a call made on a null session.
static NO_SESSION: &[u8] = b"\x03the session is null";

/// Returns the worker protocol version the core speaks, so a host can refuse
/// a core it does not match.
#[unsafe(no_mangle)]
pub extern "C" fn wdk_protocol_version() -> u32 {
    workflow_sdk_rs_core::PROTOCOL_VERSION
}

/// Returns the World spec version the core follows.
#[unsafe(no_mangle)]
pub extern "C" fn wdk_spec_version() -> u32 {
    workflow_sdk_rs_protocol::SPEC_VERSION
}

/// Creates a host that deliveries start on, whose description is encoded in
/// `format`, as `wdk_delivery_new` takes it. Describe it with
/// `wdk_host_describe` and free it with `wdk_host_free`.
#[unsafe(no_mangle)]
pub extern "C" fn wdk_host_new(format: u32) -> *mut Host {
    #[cfg(target_arch = "wasm32")]
    panic_report::install();
    match Format::from_code(format) {
        Some(format) => Box::into_raw(Box::new(Host::new(format))),
        None => std::ptr::null_mut(),
    }
}

/// Describes the host with the encoded `Host` at `input`, `len` bytes long,
/// and returns null. The deliveries started on the host before keep its
/// earlier description.
///
/// # Safety
///
/// `host` is null or a live host from `wdk_host_new`, used by one thread at
/// a time. `input` points to `len` readable bytes, or `len` is 0.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wdk_host_describe(
    host: *mut Host,
    input: *const u8,
    len: usize,
) -> WfnOutput {
    // SAFETY: the caller passes a live host or null, and `len` readable
    // bytes at `input`.
    unsafe { call(host, input, len, Host::describe) }
}

/// Frees a host. Null is ignored. The deliveries started on it go on.
///
/// # Safety
///
/// `host` is null or a live host from `wdk_host_new`, not used again after
/// this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wdk_host_free(host: *mut Host) {
    if !host.is_null() {
        // SAFETY: the host came from `Box::into_raw` in `wdk_host_new` and
        // the caller does not use it again.
        drop(unsafe { Box::from_raw(host) });
    }
}

/// Creates a session whose messages are encoded in `format`: 0 for CBOR, 1
/// for JSON when the library is built with JSON. Returns null for another
/// format. Free it with
/// `wdk_delivery_free`. In WebAssembly it first installs the host's zstd in
/// the core.
#[unsafe(no_mangle)]
pub extern "C" fn wdk_delivery_new(format: u32) -> *mut Session {
    #[cfg(target_arch = "wasm32")]
    {
        host_zstd::install();
        panic_report::install();
    }
    match Format::from_code(format) {
        Some(format) => Box::into_raw(Box::new(Session::new(format))),
        None => std::ptr::null_mut(),
    }
}

/// Starts the session's delivery on `host` from the encoded `DeliveryStart`
/// at `input`, `len` bytes long, and returns the first `Turn`.
///
/// # Safety
///
/// `session` is null or a live session from `wdk_delivery_new`, and `host`
/// null or a live host from `wdk_host_new`, each used by one thread at a
/// time. `input` points to `len` readable bytes, or `len` is 0.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wdk_delivery_start(
    session: *mut Session,
    host: *const Host,
    input: *const u8,
    len: usize,
) -> WfnOutput {
    // SAFETY: the caller passes a live host or null.
    let host = unsafe { host.as_ref() };
    let start = |session: &mut Session, input: &[u8]| match host {
        Some(host) => session.start(host, input),
        None => {
            session.misuse("the host is null");
            Status::Misuse
        }
    };
    // SAFETY: the caller passes a live session or null, and `len` readable
    // bytes at `input`.
    unsafe { call(session, input, len, start) }
}

/// Feeds the session's delivery the encoded `Feed` at `input`, `len` bytes
/// long, and returns the next `Turn`.
///
/// # Safety
///
/// As for `wdk_delivery_start`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wdk_delivery_feed(
    session: *mut Session,
    input: *const u8,
    len: usize,
) -> WfnOutput {
    // SAFETY: as in `wdk_delivery_start`.
    unsafe { call(session, input, len, Session::feed) }
}

/// Sends the encoded `Command` at `input`, `len` bytes long, of the workflow
/// the delivery replays, and returns the `CommandReply`.
///
/// # Safety
///
/// As for `wdk_delivery_start`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wdk_delivery_command(
    session: *mut Session,
    input: *const u8,
    len: usize,
) -> WfnOutput {
    // SAFETY: as in `wdk_delivery_start`.
    unsafe { call(session, input, len, Session::command) }
}

/// Sends the encoded `StepCommand` at `input`, `len` bytes long, of a step
/// the host runs for the delivery, and returns the `CommandReply`.
///
/// # Safety
///
/// As for `wdk_delivery_start`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wdk_delivery_step_command(
    session: *mut Session,
    input: *const u8,
    len: usize,
) -> WfnOutput {
    // SAFETY: as in `wdk_delivery_start`.
    unsafe { call(session, input, len, Session::step_command) }
}

/// Frees a session. Null is ignored.
///
/// # Safety
///
/// `session` is null or a live session from `wdk_delivery_new`, not used
/// again after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wdk_delivery_free(session: *mut Session) {
    if !session.is_null() {
        // SAFETY: the session came from `Box::into_raw` in
        // `wdk_delivery_new` and the caller does not use it again.
        drop(unsafe { Box::from_raw(session) });
    }
}

/// Creates a call session whose messages are encoded in `format`, as
/// `wdk_delivery_new` does. Free it with `wdk_call_free`.
#[unsafe(no_mangle)]
pub extern "C" fn wdk_call_new(format: u32) -> *mut CallSession {
    #[cfg(target_arch = "wasm32")]
    panic_report::install();
    match Format::from_code(format) {
        Some(format) => Box::into_raw(Box::new(CallSession::new(format))),
        None => std::ptr::null_mut(),
    }
}

/// Starts the session's call from the encoded `CallStart` at `input`,
/// `len` bytes long, and returns the first `CallNext`.
///
/// # Safety
///
/// `session` is null or a live session from `wdk_call_new`, used by one
/// thread at a time. `input` points to `len` readable bytes, or `len` is 0.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wdk_call_start(
    session: *mut CallSession,
    input: *const u8,
    len: usize,
) -> WfnOutput {
    // SAFETY: the caller passes a live session or null, and `len` readable
    // bytes at `input`.
    unsafe { call(session, input, len, CallSession::start) }
}

/// Answers the session's request with the encoded `TransactionAnswer` at
/// `input`, `len` bytes long, and returns the next `CallNext`.
///
/// # Safety
///
/// As for `wdk_call_start`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wdk_call_send(
    session: *mut CallSession,
    input: *const u8,
    len: usize,
) -> WfnOutput {
    // SAFETY: as in `wdk_call_start`.
    unsafe { call(session, input, len, CallSession::send) }
}

/// Frees a call session. Null is ignored.
///
/// # Safety
///
/// `session` is null or a live session from `wdk_call_new`, not used again
/// after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wdk_call_free(session: *mut CallSession) {
    if !session.is_null() {
        // SAFETY: the session came from `Box::into_raw` in `wdk_call_new`
        // and the caller does not use it again.
        drop(unsafe { Box::from_raw(session) });
    }
}

/// Creates a session for pure calls encoded in `format`, as
/// `wdk_delivery_new` does, installing the host's zstd in WebAssembly as it
/// does. Free it with `wdk_pure_free`.
#[unsafe(no_mangle)]
pub extern "C" fn wdk_pure_new(format: u32) -> *mut PureSession {
    #[cfg(target_arch = "wasm32")]
    {
        host_zstd::install();
        panic_report::install();
    }
    match Format::from_code(format) {
        Some(format) => Box::into_raw(Box::new(PureSession::new(format))),
        None => std::ptr::null_mut(),
    }
}

/// Answers the encoded `PureCall` at `input`, `len` bytes long, with its
/// `PureReply`.
///
/// # Safety
///
/// `session` is null or a live session from `wdk_pure_new`, used by one
/// thread at a time. `input` points to `len` readable bytes, or `len` is 0.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wdk_pure_call(
    session: *mut PureSession,
    input: *const u8,
    len: usize,
) -> WfnOutput {
    // SAFETY: the caller passes a live session or null, and `len` readable
    // bytes at `input`.
    unsafe { call(session, input, len, PureSession::call) }
}

/// Frees a pure session. Null is ignored.
///
/// # Safety
///
/// `session` is null or a live session from `wdk_pure_new`, not used again
/// after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wdk_pure_free(session: *mut PureSession) {
    if !session.is_null() {
        // SAFETY: the session came from `Box::into_raw` in `wdk_pure_new`
        // and the caller does not use it again.
        drop(unsafe { Box::from_raw(session) });
    }
}

/// Runs a session call on the bytes at `input` and returns its output.
///
/// # Safety
///
/// `session` is null or a live session, and `input` points to `len`
/// readable bytes or `len` is 0.
unsafe fn call<S: Output>(
    session: *mut S,
    input: *const u8,
    len: usize,
    method: impl FnOnce(&mut S, &[u8]) -> Status,
) -> WfnOutput {
    // SAFETY: the caller passes a live session or null.
    let Some(session) = (unsafe { session.as_mut() }) else {
        return output(NO_SESSION);
    };
    // SAFETY: the caller passes `len` readable bytes at `input`.
    match unsafe { bytes(input, len) } {
        Some(bytes) => {
            method(session, bytes);
        }
        None => session.misuse("the input is null"),
    }
    output(session.output())
}

/// A session's output.
trait Output {
    fn output(&self) -> &[u8];
    fn misuse(&mut self, message: &str);
}

impl Output for Host {
    fn output(&self) -> &[u8] {
        Host::output(self)
    }

    fn misuse(&mut self, message: &str) {
        Host::misuse(self, message);
    }
}

impl Output for Session {
    fn output(&self) -> &[u8] {
        Session::output(self)
    }

    fn misuse(&mut self, message: &str) {
        Session::misuse(self, message);
    }
}

impl Output for PureSession {
    fn output(&self) -> &[u8] {
        PureSession::output(self)
    }

    fn misuse(&mut self, message: &str) {
        PureSession::misuse(self, message);
    }
}

impl Output for CallSession {
    fn output(&self) -> &[u8] {
        CallSession::output(self)
    }

    fn misuse(&mut self, message: &str) {
        CallSession::misuse(self, message);
    }
}

/// Returns where `bytes` are, as a call returns its output.
#[cfg(not(target_arch = "wasm32"))]
fn output(bytes: &[u8]) -> WfnOutput {
    WfnOutput {
        ptr: bytes.as_ptr(),
        len: bytes.len(),
    }
}

/// Returns where `bytes` are, as a call returns its output.
#[cfg(target_arch = "wasm32")]
fn output(bytes: &[u8]) -> WfnOutput {
    bytes.as_ptr() as u64 | (bytes.len() as u64) << 32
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
