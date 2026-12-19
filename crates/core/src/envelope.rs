//! The payload envelope.
//!
//! SDKs hand the core devalue text; the core stores it as a `Payload`: the
//! text behind a `devl` prefix, optionally compressed behind `zstd` or
//! `gzip`, and optionally encrypted with the run's key behind `encr` or
//! sealed to its public key behind `encp`. Layers nest in that order only:
//! encryption outside compression outside `devl`, as the Workflow SDK
//! writes them.

use std::fmt;
use std::io::{Read, Write};

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use hkdf::Hkdf;
use rand_chacha::ChaCha20Rng;
use rand_core::{RngCore, SeedableRng};
use sha2::Sha256;
use x25519_dalek::{PublicKey, StaticSecret};

/// The prefix of devalue text.
pub const PREFIX_DEVALUE: &[u8; 4] = b"devl";
/// The prefix of zstd-compressed bytes.
pub const PREFIX_ZSTD: &[u8; 4] = b"zstd";
/// The prefix of gzip-compressed bytes.
pub const PREFIX_GZIP: &[u8; 4] = b"gzip";
/// The prefix of bytes encrypted with the run's key.
pub const PREFIX_ENCRYPTED: &[u8; 4] = b"encr";
/// The prefix of bytes sealed to the run's public key.
pub const PREFIX_SEALED: &[u8; 4] = b"encp";

/// Bytes shorter than this are not compressed.
pub const COMPRESSION_MIN_BYTES: usize = 1024;
/// The most bytes a compressed layer opens to.
pub const DECOMPRESSED_MAX_BYTES: usize = 100_000_000;

const PREFIX_LENGTH: usize = 4;
const NONCE_LENGTH: usize = 12;
const TAG_LENGTH: usize = 16;
const KEY_LENGTH: usize = 32;
const SCALAR_INFO: &[u8] = b"workflow/encp/x25519/v1";
const CONTENT_KEY_INFO: &[u8] = b"workflow/encp/aes256gcm/v1";

/// The codec to compress with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    /// No compression.
    None,
    /// gzip, for runs whose readers lack zstd.
    Gzip,
    /// zstd.
    Zstd,
}

/// How to encrypt a payload.
#[derive(Clone, Copy)]
pub enum Encryption<'a> {
    /// Not encrypted.
    None,
    /// Encrypted with a run's key behind `encr`, for the run's own payloads.
    Run(&'a RunKeys),
    /// Sealed to a run's public key behind `encp`, for payloads written into
    /// a run by someone who does not hold its key.
    Sealed(&'a [u8; KEY_LENGTH]),
}

/// The keys of one run, derived from its 32-byte key.
#[derive(Clone)]
pub struct RunKeys {
    aes: [u8; KEY_LENGTH],
    secret: StaticSecret,
    public: PublicKey,
}

impl RunKeys {
    /// Derives a run's keys: AES-256-GCM with the key itself, and the X25519
    /// key pair whose scalar is HKDF-SHA256 of the key.
    pub fn new(run_key: &[u8; KEY_LENGTH]) -> Self {
        let mut scalar = [0u8; KEY_LENGTH];
        hkdf(run_key, SCALAR_INFO, &mut scalar);
        let secret = StaticSecret::from(scalar);
        let public = PublicKey::from(&secret);
        RunKeys {
            aes: *run_key,
            secret,
            public,
        }
    }

    /// Returns the run's public key, the one payloads are sealed to.
    pub fn public_key(&self) -> [u8; KEY_LENGTH] {
        self.public.to_bytes()
    }
}

/// The randomness the envelope uses for nonces and ephemeral keys: ChaCha20
/// seeded with entropy the host gives each delivery.
pub struct Entropy(ChaCha20Rng);

impl Entropy {
    /// Returns the generator seeded with the host's 32 bytes.
    pub fn new(seed: [u8; 32]) -> Self {
        Entropy(ChaCha20Rng::from_seed(seed))
    }

    fn fill(&mut self, out: &mut [u8]) {
        self.0.fill_bytes(out);
    }
}

/// Why a payload could not be opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnvelopeError {
    /// The payload is shorter than a prefix.
    Short,
    /// A layer's prefix is not one the envelope allows at that place.
    UnexpectedPrefix([u8; 4]),
    /// The payload is encrypted and no run keys were given.
    NoKey,
    /// Decryption failed: another key, or altered bytes.
    Decrypt,
    /// A compressed layer is not valid.
    Decompress,
    /// A compressed layer opens to more than `DECOMPRESSED_MAX_BYTES`.
    TooLarge,
}

impl fmt::Display for EnvelopeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EnvelopeError::Short => f.write_str("payload is too short to hold a format prefix"),
            EnvelopeError::UnexpectedPrefix(prefix) => {
                write!(
                    f,
                    "unexpected payload prefix {:?}",
                    String::from_utf8_lossy(prefix)
                )
            }
            EnvelopeError::NoKey => f.write_str("payload is encrypted and no run key is available"),
            EnvelopeError::Decrypt => f.write_str("payload could not be decrypted"),
            EnvelopeError::Decompress => f.write_str("payload could not be decompressed"),
            EnvelopeError::TooLarge => {
                write!(
                    f,
                    "payload decompresses to more than {DECOMPRESSED_MAX_BYTES} bytes"
                )
            }
        }
    }
}

impl std::error::Error for EnvelopeError {}

/// Wraps devalue text in the envelope. Text of at least
/// `COMPRESSION_MIN_BYTES`, prefix included, is compressed with `compression`
/// when that saves at least 5%.
pub fn wrap(
    text: &[u8],
    compression: Compression,
    encryption: Encryption<'_>,
    entropy: &mut Entropy,
) -> Vec<u8> {
    let mut data = prefixed(PREFIX_DEVALUE, text);
    if let Some(compressed) = compress(&data, compression) {
        data = compressed;
    }
    match encryption {
        Encryption::None => data,
        Encryption::Run(keys) => {
            let mut nonce = [0u8; NONCE_LENGTH];
            entropy.fill(&mut nonce);
            prefixed(PREFIX_ENCRYPTED, &aes_encrypt(&keys.aes, &nonce, &data))
        }
        Encryption::Sealed(recipient) => {
            let mut ephemeral = [0u8; KEY_LENGTH];
            let mut nonce = [0u8; NONCE_LENGTH];
            entropy.fill(&mut ephemeral);
            entropy.fill(&mut nonce);
            let ephemeral = StaticSecret::from(ephemeral);
            let ephemeral_public = PublicKey::from(&ephemeral);
            let recipient = PublicKey::from(*recipient);
            let shared = ephemeral.diffie_hellman(&recipient);
            let key = content_key(shared.as_bytes(), &ephemeral_public, &recipient);
            let mut out = Vec::with_capacity(
                PREFIX_LENGTH + KEY_LENGTH + NONCE_LENGTH + data.len() + TAG_LENGTH,
            );
            out.extend_from_slice(PREFIX_SEALED);
            out.extend_from_slice(ephemeral_public.as_bytes());
            out.extend_from_slice(&aes_encrypt(&key, &nonce, &data));
            out
        }
    }
}

/// Opens a payload to its devalue text. Encrypted payloads need the run's
/// keys.
pub fn open(payload: &[u8], keys: Option<&RunKeys>) -> Result<Vec<u8>, EnvelopeError> {
    let (prefix, rest) = split(payload)?;
    let decrypted;
    let mut data = payload;
    match prefix {
        PREFIX_ENCRYPTED => {
            let keys = keys.ok_or(EnvelopeError::NoKey)?;
            decrypted = aes_decrypt(&keys.aes, rest)?;
            data = &decrypted;
        }
        PREFIX_SEALED => {
            let keys = keys.ok_or(EnvelopeError::NoKey)?;
            decrypted = unseal(keys, rest)?;
            data = &decrypted;
        }
        _ => {}
    }
    let (prefix, rest) = split(data)?;
    let decompressed;
    match prefix {
        PREFIX_ZSTD => {
            decompressed = read_bounded(
                ruzstd::decoding::StreamingDecoder::new(rest)
                    .map_err(|_| EnvelopeError::Decompress)?,
            )?;
            data = &decompressed;
        }
        PREFIX_GZIP => {
            decompressed = read_bounded(flate2::read::GzDecoder::new(rest))?;
            data = &decompressed;
        }
        _ => {}
    }
    let (prefix, rest) = split(data)?;
    if prefix != PREFIX_DEVALUE {
        return Err(EnvelopeError::UnexpectedPrefix(*prefix));
    }
    Ok(rest.to_vec())
}

/// Returns the prefix of a payload's outer layer, or `None` when it is
/// shorter than a prefix.
pub fn outer_prefix(payload: &[u8]) -> Option<&[u8; 4]> {
    split(payload).ok().map(|(prefix, _)| prefix)
}

fn split(data: &[u8]) -> Result<(&[u8; 4], &[u8]), EnvelopeError> {
    let (prefix, rest) = data
        .split_first_chunk::<PREFIX_LENGTH>()
        .ok_or(EnvelopeError::Short)?;
    Ok((prefix, rest))
}

fn prefixed(prefix: &[u8; 4], data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(PREFIX_LENGTH + data.len());
    out.extend_from_slice(prefix);
    out.extend_from_slice(data);
    out
}

/// Compresses data, returning `None` when it is too short or the
/// compressed layer would not save at least 5%.
fn compress(data: &[u8], compression: Compression) -> Option<Vec<u8>> {
    if data.len() < COMPRESSION_MIN_BYTES {
        return None;
    }
    let (prefix, compressed) = match compression {
        Compression::None => return None,
        Compression::Zstd => (
            PREFIX_ZSTD,
            ruzstd::encoding::compress_to_vec(data, ruzstd::encoding::CompressionLevel::Fastest),
        ),
        Compression::Gzip => {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder
                .write_all(data)
                .expect("writing to a Vec does not fail");
            (
                PREFIX_GZIP,
                encoder.finish().expect("writing to a Vec does not fail"),
            )
        }
    };
    // Kept only when the wrapped layer is under 95% of the input, as the
    // SDK computes it.
    let wrapped = (PREFIX_LENGTH + compressed.len()) as f64;
    if wrapped >= data.len() as f64 * 0.95 {
        return None;
    }
    Some(prefixed(prefix, &compressed))
}

fn read_bounded(reader: impl Read) -> Result<Vec<u8>, EnvelopeError> {
    let mut out = Vec::new();
    reader
        .take(DECOMPRESSED_MAX_BYTES as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|_| EnvelopeError::Decompress)?;
    if out.len() > DECOMPRESSED_MAX_BYTES {
        return Err(EnvelopeError::TooLarge);
    }
    Ok(out)
}

/// Returns `[nonce][ciphertext and tag]`.
fn aes_encrypt(key: &[u8; KEY_LENGTH], nonce: &[u8; NONCE_LENGTH], data: &[u8]) -> Vec<u8> {
    let cipher = Aes256Gcm::new(key.into());
    let sealed = cipher
        .encrypt(Nonce::from_slice(nonce), data)
        .expect("AES-GCM encrypts any payload under 64 GiB");
    let mut out = Vec::with_capacity(NONCE_LENGTH + sealed.len());
    out.extend_from_slice(nonce);
    out.extend_from_slice(&sealed);
    out
}

fn aes_decrypt(key: &[u8; KEY_LENGTH], data: &[u8]) -> Result<Vec<u8>, EnvelopeError> {
    if data.len() < NONCE_LENGTH + TAG_LENGTH {
        return Err(EnvelopeError::Decrypt);
    }
    let (nonce, sealed) = data.split_at(NONCE_LENGTH);
    Aes256Gcm::new(key.into())
        .decrypt(Nonce::from_slice(nonce), sealed)
        .map_err(|_| EnvelopeError::Decrypt)
}

/// Opens `[ephemeral public key][nonce][ciphertext and tag]`.
fn unseal(keys: &RunKeys, data: &[u8]) -> Result<Vec<u8>, EnvelopeError> {
    let (ephemeral, rest) = data
        .split_first_chunk::<KEY_LENGTH>()
        .ok_or(EnvelopeError::Decrypt)?;
    let ephemeral = PublicKey::from(*ephemeral);
    let shared = keys.secret.diffie_hellman(&ephemeral);
    // WebCrypto refuses a low-order point's all-zero secret, so the core does too.
    if !shared.was_contributory() {
        return Err(EnvelopeError::Decrypt);
    }
    let key = content_key(shared.as_bytes(), &ephemeral, &keys.public);
    aes_decrypt(&key, rest)
}

/// The AES key of a sealed payload: HKDF-SHA256 of the shared secret, with
/// the ephemeral and recipient public keys in its info.
fn content_key(
    shared: &[u8; KEY_LENGTH],
    ephemeral: &PublicKey,
    recipient: &PublicKey,
) -> [u8; KEY_LENGTH] {
    let mut info = Vec::with_capacity(CONTENT_KEY_INFO.len() + 2 * KEY_LENGTH);
    info.extend_from_slice(CONTENT_KEY_INFO);
    info.extend_from_slice(ephemeral.as_bytes());
    info.extend_from_slice(recipient.as_bytes());
    let mut key = [0u8; KEY_LENGTH];
    hkdf(shared, &info, &mut key);
    key
}

/// HKDF-SHA256 with a salt of 32 zero bytes.
fn hkdf(material: &[u8], info: &[u8], out: &mut [u8; KEY_LENGTH]) {
    Hkdf::<Sha256>::new(Some(&[0u8; 32]), material)
        .expand(info, out)
        .expect("32 bytes is a valid HKDF-SHA256 length");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decompression_is_bounded() {
        let data = vec![b'a'; DECOMPRESSED_MAX_BYTES + 1];
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(&data).unwrap();
        let payload = prefixed(PREFIX_GZIP, &encoder.finish().unwrap());
        assert_eq!(open(&payload, None), Err(EnvelopeError::TooLarge));
    }

    #[test]
    fn sealing_refuses_a_low_order_point() {
        let keys = RunKeys::new(&[7; 32]);
        let mut sealed = vec![0u8; KEY_LENGTH + NONCE_LENGTH + TAG_LENGTH];
        sealed[..KEY_LENGTH].fill(0);
        assert_eq!(unseal(&keys, &sealed), Err(EnvelopeError::Decrypt));
    }
}
