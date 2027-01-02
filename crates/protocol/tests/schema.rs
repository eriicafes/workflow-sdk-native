//! The wire types' JSON Schema, `spec/schema/protocol.json`, stays current.
//! Run with `UPDATE_SCHEMA=1` to rewrite it after changing a wire type.
#![cfg(feature = "schema")]

use std::collections::BTreeMap;
use std::fs;

use schemars::generate::SchemaSettings;
use serde_json::{Map, Value, json};
use workflow_sdk_rs_protocol::client::{ClientCall, ClientResult};
use workflow_sdk_rs_protocol::event::Event;
use workflow_sdk_rs_protocol::pure::{PureCall, PureReply};
use workflow_sdk_rs_protocol::transactions::{CallNext, CallStart, TransactionAnswer};
use workflow_sdk_rs_protocol::worker::{
    Command, CommandReply, DeliveryStart, Feed, Host, ReplayResult, StepCommand, Turn,
};
use workflow_sdk_rs_protocol::world::{Features, Spec, WorldCall, WorldError, WorldResult};

#[test]
fn schema_is_current() {
    let mut generator = SchemaSettings::draft2020_12().into_generator();
    let mut roots = Map::new();
    macro_rules! roots {
        ($($ty:ty),*) => {$(
            roots.insert(stringify!($ty).into(), generator.subschema_for::<$ty>().to_value());
        )*};
    }
    roots!(
        Host,
        DeliveryStart,
        Turn,
        Feed,
        Command,
        StepCommand,
        CommandReply,
        ReplayResult,
        WorldCall,
        WorldResult,
        WorldError,
        Event,
        ClientCall,
        ClientResult,
        Features,
        Spec,
        CallStart,
        CallNext,
        TransactionAnswer,
        PureCall,
        PureReply
    );
    let schema = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "Workflow SDK native wire types",
        "description": "Generated from crates/protocol by tests/schema.rs; do not edit.",
        "roots": roots,
        "$defs": Value::Object(generator.take_definitions(true).into_iter().collect::<BTreeMap<_, _>>().into_iter().collect()),
    });
    let text = serde_json::to_string_pretty(&schema).unwrap() + "\n";
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/schema/protocol.json"
    );
    if std::env::var_os("UPDATE_SCHEMA").is_some() {
        fs::create_dir_all(std::path::Path::new(path).parent().unwrap()).unwrap();
        fs::write(path, &text).unwrap();
    }
    let stored = fs::read_to_string(path).unwrap_or_default();
    assert!(
        stored == text,
        "spec/schema/protocol.json is stale: run UPDATE_SCHEMA=1 cargo test -p workflow-sdk-rs-protocol --features schema --test schema"
    );
}
