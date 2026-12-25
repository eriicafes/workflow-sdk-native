//! The host's zstd, which the WebAssembly module compresses and decompresses
//! payloads with. The module imports it from the `wfn` module:
//!
//! - `zstd_compress(data, len, out) -> isize` compresses the `len` bytes at
//!   `data` into one zstd frame at level 3 with its content size, as
//!   `node:zlib`'s `zstdCompressSync` writes it at that level. It allocates
//!   the frame's `n` bytes with the module's `wfn_alloc(n)`, writes them
//!   there, stores their address at `out` and returns `n`. It returns -1
//!   when the host has no zstd encoder; the core then compresses with gzip.
//! - `zstd_decompress(data, len, max, out) -> isize` decompresses the zstd
//!   frames in the `len` bytes at `data` in the same way, returning their
//!   length; `out` is left alone when it is 0. It returns -1 when the host
//!   has no zstd decoder, which the module's own decoder then stands in for,
//!   -2 when the frames are not valid, and -3 when they open to more than
//!   `max` bytes.
//!
//! The host reads `data` before it calls `wfn_alloc`, which can grow the
//! module's memory.

use workflow_native_core::envelope::{self, EnvelopeError, Zstd};

#[link(wasm_import_module = "wfn")]
unsafe extern "C" {
    fn zstd_compress(data: *const u8, len: usize, out: *mut *mut u8) -> isize;
    fn zstd_decompress(data: *const u8, len: usize, max: usize, out: *mut *mut u8) -> isize;
}

/// Installs the host's zstd in the core's envelope, once.
pub(crate) fn install() {
    envelope::set_zstd(&HostZstd);
}

/// The zstd the module imports from its host.
struct HostZstd;

impl Zstd for HostZstd {
    fn compress(&self, data: &[u8]) -> Option<Vec<u8>> {
        let mut out = std::ptr::null_mut();
        // SAFETY: the host reads the `data.len()` bytes at `data` and writes
        // only to `out`, as the import's contract says.
        let len = unsafe { zstd_compress(data.as_ptr(), data.len(), &mut out) };
        // SAFETY: a length of at least 0 is that of bytes the host
        // allocated with `wfn_alloc(len)` and wrote at `out`.
        unsafe { taken(len, out) }
    }

    fn decompress(&self, data: &[u8], max: usize) -> Result<Vec<u8>, EnvelopeError> {
        let mut out = std::ptr::null_mut();
        // SAFETY: as in `compress`.
        let len = unsafe { zstd_decompress(data.as_ptr(), data.len(), max, &mut out) };
        match len {
            -1 => {
                let decoder = ruzstd::decoding::StreamingDecoder::new(data)
                    .map_err(|_| EnvelopeError::Decompress)?;
                envelope::read_bounded(decoder, 0, max)
            }
            -3 => Err(EnvelopeError::TooLarge),
            // SAFETY: as in `compress`.
            _ => unsafe { taken(len, out) }.ok_or(EnvelopeError::Decompress),
        }
    }
}

/// Takes the `len` bytes the host wrote at `out`, or returns `None` for a
/// negative length.
///
/// # Safety
///
/// When `len` is above 0, `out` is an allocation of `wfn_alloc(len)` that
/// holds `len` initialized bytes and is not used again.
unsafe fn taken(len: isize, out: *mut u8) -> Option<Vec<u8>> {
    match len {
        ..0 => None,
        0 => Some(Vec::new()),
        // SAFETY: `wfn_alloc(len)` made `out` as a `Vec<u8>` of capacity
        // `len`, and the host wrote its `len` bytes.
        _ => Some(unsafe { Vec::from_raw_parts(out, len as usize, len as usize) }),
    }
}
