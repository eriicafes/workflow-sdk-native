//! The message of a panic in WebAssembly, where a panic traps the module
//! before the call can return it: the host reads it with
//! `wdk_panic_message` once a call traps.

use std::sync::{Mutex, Once};

use crate::session::panicked;

/// The error of the last panic not yet read, as a call that caught it
/// would return it.
static MESSAGE: Mutex<Vec<u8>> = Mutex::new(Vec::new());

/// The message `wdk_panic_message` last returned, kept until its next call
/// so the host can copy it.
static READ: Mutex<Vec<u8>> = Mutex::new(Vec::new());

/// Records each panic's message before the module traps. Installed once.
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
pub(crate) fn install() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        std::panic::set_hook(Box::new(|info| {
            *lock(&MESSAGE) = panicked(info.payload()).into_bytes();
        }));
    });
}

/// Returns where the message of the last panic is, the address in the low
/// 32 bits and the length in the high 32, as UTF-8 text: "workflow runtime
/// panicked: " and the panic's message. Reading it clears it: its length is
/// 0 when nothing panicked since the last read, so a later trap that is not
/// a panic reports no stale message. The text stays valid until the next
/// call.
#[unsafe(no_mangle)]
pub extern "C" fn wdk_panic_message() -> u64 {
    let taken = std::mem::take(&mut *lock(&MESSAGE));
    let mut read = lock(&READ);
    *read = taken;
    ((read.len() as u64) << 32) | (read.as_ptr() as usize as u64)
}

/// Locks `slot`, whether or not a panic poisoned it.
fn lock(slot: &Mutex<Vec<u8>>) -> std::sync::MutexGuard<'_, Vec<u8>> {
    slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_message_is_cleared_once_read() {
        let message = b"workflow runtime panicked: boom".to_vec();
        *lock(&MESSAGE) = message.clone();
        // Only a 32-bit address fits the result's low half, so read what it
        // points at, the kept message.
        wdk_panic_message();
        assert_eq!(*lock(&READ), message);
        wdk_panic_message();
        assert!(lock(&READ).is_empty());
        assert!(lock(&MESSAGE).is_empty());
    }
}
