//! C ABI over the Workflow SDK native core, for Go, Swift and other native
//! hosts.
//!
//! Messages cross the boundary as CBOR byte buffers owned by the side that
//! allocated them. Every exported symbol starts with `wfn_`.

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
