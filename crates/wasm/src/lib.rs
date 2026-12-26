//! WebAssembly build of the Workflow SDK native core, for JavaScript runtimes
//! and for Go through wazero.
//!
//! The module exports the C ABI of `workflow-sdk-rs-ffi` over linear memory,
//! plus `wfs_alloc` and `wfs_free`, so a host can place its input in the
//! module's memory. It imports only zstd from its host, `zstd_compress` and
//! `zstd_decompress` from the module `wfn` (`workflow-sdk-rs-ffi`'s
//! `host_zstd`), and loads the same in every runtime. A panic traps. It
//! speaks CBOR only, unless built with the `json` feature.

pub use workflow_sdk_rs_ffi::*;

/// Allocates `len` bytes in the module's memory for the host to write input
/// into. Returns null when `len` is 0. Free it with `wfs_free`.
#[unsafe(no_mangle)]
pub extern "C" fn wfs_alloc(len: usize) -> *mut u8 {
    if len == 0 {
        return std::ptr::null_mut();
    }
    let mut buffer = Vec::<u8>::with_capacity(len);
    let pointer = buffer.as_mut_ptr();
    std::mem::forget(buffer);
    pointer
}

/// Frees `len` bytes that `wfs_alloc` returned. Null is ignored.
///
/// # Safety
///
/// `pointer` is null or came from `wfs_alloc(len)` and is not used again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn wfs_free(pointer: *mut u8, len: usize) {
    if !pointer.is_null() {
        // SAFETY: `wfs_alloc(len)` made the allocation with capacity `len`
        // as an empty `Vec<u8>`, and the caller does not use it again.
        drop(unsafe { Vec::from_raw_parts(pointer, 0, len) });
    }
}
