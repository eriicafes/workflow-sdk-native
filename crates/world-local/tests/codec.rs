//! The fields the codec tags are exactly the protocol's times and payloads
//! in the entities and events world-local stores.

use serde_json::Value;
use workflow_native_world_local::codec::{PAYLOAD_FIELDS, TIME_FIELDS};

#[test]
fn tagged_fields_match_the_schema() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/schema/protocol.json"
    );
    let schema: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let defs = schema["$defs"].as_object().unwrap();
    let stored = |name: &str| {
        [
            "Run",
            "Step",
            "Hook",
            "Wait",
            "Event",
            "HookResumeContext",
            "HookForceClaim",
        ]
        .contains(&name)
            || name.ends_with("Data")
    };
    let mut checked = 0;
    for (name, def) in defs.iter().filter(|(name, _)| stored(name)) {
        let Some(properties) = def["properties"].as_object() else {
            continue;
        };
        for (field, shape) in properties {
            let text = shape.to_string();
            let time = text.contains("\"#/$defs/Timestamp\"");
            let payload = text.contains("\"#/$defs/Payload\"");
            assert_eq!(
                time,
                TIME_FIELDS.contains(&field.as_str()) && !payload,
                "{name}.{field}: {text}"
            );
            if PAYLOAD_FIELDS.contains(&field.as_str()) || payload {
                assert!(payload, "{name}.{field} is no payload: {text}");
            }
            checked += 1;
        }
    }
    assert!(checked > 50);
}
