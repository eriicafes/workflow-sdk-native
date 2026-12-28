//! Hash tables of what a delivery keys by the SDK's own IDs, with a hash
//! that costs a few instructions rather than SipHash's rounds. Tables keyed
//! by user data keep the standard library's, whose collisions a sender
//! can't choose.

use std::hash::{BuildHasherDefault, Hasher};

pub(crate) type HashMap<K, V> = std::collections::HashMap<K, V, BuildHasherDefault<IdHasher>>;
pub(crate) type HashSet<K> = std::collections::HashSet<K, BuildHasherDefault<IdHasher>>;

/// A multiplicative hash over the words of a key.
#[derive(Clone, Copy, Default)]
pub(crate) struct IdHasher(u64);

/// An odd constant whose products spread over the high bits, as `rustc-hash`
/// uses.
const FACTOR: u64 = 0xf135_7aea_2e62_a9c5;

impl IdHasher {
    fn add(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(5) ^ word).wrapping_mul(FACTOR);
    }
}

impl Hasher for IdHasher {
    fn write(&mut self, bytes: &[u8]) {
        let (words, rest) = bytes.as_chunks::<8>();
        for word in words {
            self.add(u64::from_le_bytes(*word));
        }
        let last = rest
            .iter()
            .fold(0, |last, byte| (last << 8) | u64::from(*byte));
        self.add(last ^ ((bytes.len() as u64) << 56));
    }

    fn write_u8(&mut self, n: u8) {
        self.add(n.into());
    }

    fn write_u32(&mut self, n: u32) {
        self.add(n.into());
    }

    fn write_u64(&mut self, n: u64) {
        self.add(n);
    }

    fn write_usize(&mut self, n: usize) {
        self.add(n as u64);
    }

    /// The table takes its bucket from the low bits, so the high ones, which
    /// every byte of the key reaches, come first.
    fn finish(&self) -> u64 {
        self.0.rotate_left(26)
    }
}
