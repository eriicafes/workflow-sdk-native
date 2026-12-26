//! The message of a panic in WebAssembly, where a panic traps the module
//! before the call can return it: the host reads it with
//! `wdk_panic_message` once a call traps.

use std::sync::{Mutex, Once};

use crate::session::panicked;

/// The error of the last panic, as a call that caught it would return it.
static MESSAGE: Mutex<Vec<u8>> = Mutex::new(Vec::new());

/// Records each panic's message before the module traps. Installed once.
pub(crate) fn install() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        std::panic::set_hook(Box::new(|info| {
            if let Ok(mut message) = MESSAGE.lock() {
                *message = panicked(info.payload()).into_bytes();
            }
        }));
    });
}

/// Returns where the message of the last panic is, the address in the low
/// 32 bits and the length in the high 32, as UTF-8 text: "workflow runtime
/// panicked: " and the panic's message. Its length is 0 when nothing
/// panicked.
#[unsafe(no_mangle)]
pub extern "C" fn wdk_panic_message() -> u64 {
    let message = MESSAGE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    ((message.len() as u64) << 32) | (message.as_ptr() as usize as u64)
}
