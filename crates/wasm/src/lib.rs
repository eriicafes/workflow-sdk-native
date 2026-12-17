//! WebAssembly build of the Workflow SDK native core, for JavaScript runtimes
//! (the Workflow SDK) and for wazero (Go).
//!
//! The module exports plain functions over linear memory, with messages as
//! CBOR byte buffers, so it needs no JavaScript glue and loads the same in
//! every runtime. Every export starts with `wfn_`.

/// Returns the worker protocol version the core speaks.
#[unsafe(no_mangle)]
pub extern "C" fn wfn_protocol_version() -> u32 {
    workflow_native_core::PROTOCOL_VERSION
}

/// Returns the World spec version the core follows.
#[unsafe(no_mangle)]
pub extern "C" fn wfn_spec_version() -> u32 {
    workflow_native_protocol::SPEC_VERSION
}
