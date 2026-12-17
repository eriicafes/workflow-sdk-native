//! The payload vectors in `spec/vectors/payload`.

use std::fs;

use serde::Deserialize;
use workflow_native_core::envelope::{self, Compression, Encryption, Entropy, RunKeys};

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
enum Vector {
    #[serde(rename_all = "camelCase")]
    RunKeys {
        name: String,
        run_key: String,
        public_key: String,
    },
    #[serde(rename_all = "camelCase")]
    Open {
        name: String,
        run_key: Option<String>,
        payload: String,
        text: Option<String>,
        error: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Wrap {
        name: String,
        text: Option<String>,
        text_hex: Option<String>,
        compression: String,
        encryption: String,
        run_key: Option<String>,
        outer: String,
    },
}

fn run_keys(hex: &str) -> RunKeys {
    RunKeys::new(&hex::decode(hex).unwrap().try_into().unwrap())
}

#[test]
fn payload_vectors() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/payload");
    let mut entropy = Entropy::new([9; 32]);
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        match vector {
            Vector::RunKeys {
                name,
                run_key,
                public_key,
            } => {
                assert_eq!(
                    hex::encode(run_keys(&run_key).public_key()),
                    public_key,
                    "{name}"
                );
            }
            Vector::Open {
                name,
                run_key,
                payload,
                text,
                error,
            } => {
                let keys = run_key.as_deref().map(run_keys);
                let opened = envelope::open(&hex::decode(payload).unwrap(), keys.as_ref());
                match (text, error) {
                    (Some(text), None) => {
                        assert_eq!(opened.as_deref(), Ok(text.as_bytes()), "{name}")
                    }
                    (None, Some(_)) => assert!(opened.is_err(), "{name}: opened to {opened:?}"),
                    _ => panic!("{name}: an open vector has a text or an error"),
                }
            }
            Vector::Wrap {
                name,
                text,
                text_hex,
                compression,
                encryption,
                run_key,
                outer,
            } => {
                let text = match (text, text_hex) {
                    (Some(text), None) => text.into_bytes(),
                    (None, Some(hex)) => hex::decode(hex).unwrap(),
                    _ => panic!("{name}: a wrap vector has a text or a textHex"),
                };
                let compression = match compression.as_str() {
                    "none" => Compression::None,
                    "gzip" => Compression::Gzip,
                    "zstd" => Compression::Zstd,
                    other => panic!("{name}: compression {other}"),
                };
                let keys = run_key.as_deref().map(run_keys);
                let public = keys.as_ref().map(RunKeys::public_key);
                let encryption = match encryption.as_str() {
                    "none" => Encryption::None,
                    "run" => Encryption::Run(keys.as_ref().unwrap()),
                    "sealed" => Encryption::Sealed(public.as_ref().unwrap()),
                    other => panic!("{name}: encryption {other}"),
                };
                let payload = envelope::wrap(&text, compression, encryption, &mut entropy);
                assert_eq!(
                    envelope::outer_prefix(&payload),
                    Some(outer.as_bytes().try_into().unwrap()),
                    "{name}"
                );
                assert_eq!(envelope::open(&payload, keys.as_ref()), Ok(text), "{name}");
                if keys.is_none() {
                    continue;
                }
                // Without the key it opens only when it is not encrypted.
                assert!(envelope::open(&payload, None).is_err(), "{name}");
            }
        }
        count += 1;
    }
    assert!(count > 0);
}
