//! The seed vectors in `spec/vectors/seed`.

use std::fs;

use serde::Deserialize;
use workflow_native_core::seed::{RunSeed, run_created_at};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Vector {
    name: String,
    run_id: String,
    workflow_name: String,
    deployment_id: String,
    created_at: u64,
    draws: Vec<Draw>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum Draw {
    Float(f64),
    Ulid(String),
    HookToken(String),
    Bytes(String),
}

#[test]
fn seed_vectors() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/seed");
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let name = &vector.name;
        assert_eq!(
            run_created_at(&vector.run_id).unwrap(),
            vector.created_at,
            "{name}"
        );
        let mut seed =
            RunSeed::new(&vector.run_id, &vector.workflow_name, &vector.deployment_id).unwrap();
        for (index, draw) in vector.draws.iter().enumerate() {
            match draw {
                Draw::Float(want) => assert_eq!(seed.float(), *want, "{name}: draw {index}"),
                Draw::Ulid(want) => assert_eq!(&seed.ulid().unwrap(), want, "{name}: draw {index}"),
                Draw::HookToken(want) => {
                    assert_eq!(&seed.hook_token(), want, "{name}: draw {index}")
                }
                Draw::Bytes(want) => {
                    let want = hex::decode(want).unwrap();
                    let mut got = vec![0; want.len()];
                    seed.fill_bytes(&mut got);
                    assert_eq!(got, want, "{name}: draw {index}");
                }
            }
        }
        count += 1;
    }
    assert!(count > 0);
}
