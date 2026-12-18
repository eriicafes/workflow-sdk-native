//! The error vectors in `spec/vectors/errors`.

use std::fs;

use serde::Deserialize;
use workflow_native_core::error::{Cause, ErrorRecord, FieldValue};

#[derive(Deserialize)]
struct Vector {
    name: String,
    error: Record,
    text: String,
}

#[derive(Deserialize)]
struct Record {
    r#type: String,
    name: Option<String>,
    message: String,
    cause: Option<Box<Record>>,
    stack: Option<String>,
    #[serde(default)]
    fields: Vec<(String, serde_json::Value)>,
}

impl Record {
    fn into_error(self) -> ErrorRecord {
        ErrorRecord {
            r#type: self.r#type,
            name: self.name,
            message: self.message,
            fields: self
                .fields
                .into_iter()
                .map(|(key, value)| {
                    let value = match value {
                        serde_json::Value::String(value) => FieldValue::String(value),
                        serde_json::Value::Bool(value) => FieldValue::Bool(value),
                        serde_json::Value::Number(value) => {
                            FieldValue::Int(value.as_i64().unwrap())
                        }
                        other => panic!("field value {other}"),
                    };
                    (key, value)
                })
                .collect(),
            cause: self
                .cause
                .map(|cause| Box::new(Cause::Record(cause.into_error()))),
            stack: self.stack,
            workflow_error: false,
        }
    }
}

#[test]
fn error_vectors() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/errors");
    let mut count = 0;
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let vector: Vector = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(
            vector.error.into_error().to_devalue(),
            vector.text,
            "{}",
            vector.name
        );
        count += 1;
    }
    assert!(count > 0);
}
