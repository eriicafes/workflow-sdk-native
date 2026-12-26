//! The state vectors in `spec/vectors/state`: scenarios the Workflow SDK ran
//! against its `StateContext`s, replayed against the core's.

use std::collections::HashMap;

use serde_json::Value as J;

use super::*;

/// Expands the runs the generator squeezed: `\0`, a character, its count,
/// `\0`.
fn expand(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\0' {
            out.push(c);
            continue;
        }
        let repeated = chars.next().expect("a squeezed run's character");
        let count: String = chars.by_ref().take_while(|&c| c != '\0').collect();
        let count: usize = count.parse().expect("a squeezed run's length");
        out.extend(std::iter::repeat_n(repeated, count));
    }
    out
}

fn text(op: &J, field: &str) -> Option<String> {
    op.get(field).and_then(J::as_str).map(expand)
}

/// Whether two payloads hold the same value.
fn same(a: &str, b: &str) -> bool {
    let mut context = StateContext::new();
    let a_items = parse_items(a.as_bytes()).expect("a payload");
    let b_items = parse_items(b.as_bytes()).expect("a payload");
    let a = Emit::new(&a_items).value(&mut context, a_items.root);
    let b = Emit::new(&b_items).value(&mut context, b_items.root);
    a.is_some() && a == b
}

fn run(file: &str, vector: &J) {
    let mut contexts: HashMap<String, StateContext> = HashMap::new();
    let mut steps: HashMap<String, StepState> = HashMap::new();
    let mut next = 0u64;
    let mut allocate = move || {
        next += 1;
        format!("v{next}")
    };
    for (index, op) in vector["ops"].as_array().expect("ops").iter().enumerate() {
        let at = format!("{file} op {index} ({})", op["op"]);
        let name = op["context"].as_str().expect("a context").to_owned();
        if op["op"] == "context" {
            let mut context = StateContext::new();
            if op["writesSourceRefs"] == J::Bool(false) {
                context.set_writes_source_refs(false);
            }
            contexts.insert(name, context);
            continue;
        }
        let context = contexts.get_mut(&name).expect("a known context");
        let payload = text(op, "text").unwrap_or_default();
        let expect = text(op, "expect");
        match op["op"].as_str().expect("an op") {
            "source" => context
                .add_source(op["id"].as_str().expect("an id"), payload.as_bytes())
                .expect(&at),
            "ingest" => context
                .ingest(payload.as_bytes(), op["source"].as_str())
                .expect(&at),
            "write" => {
                let input = op["input"] == J::Bool(true);
                let write = if input {
                    Write::StepInput
                } else {
                    Write::StepOutput
                };
                let tracked = op["tracked"] == J::Bool(true);
                let step = (op["step"] == J::Bool(true))
                    .then(|| steps.remove(&name).expect("a step that read its input"));
                // The vectors' tracked values are the ones the SDK's
                // workflow froze: each argument, or the whole output.
                let got = if tracked {
                    let items = parse_items(payload.as_bytes()).expect(&at);
                    let roots = zone_roots(&items, input && envelope(&items));
                    match &step {
                        Some(step) => context.in_step_layer(step, |context| {
                            context.write_items(&items, write, Some(roots), &mut allocate)
                        }),
                        None => context.write_items(&items, write, Some(roots), &mut allocate),
                    }
                    // The SDK's payloads carry no marks to remove.
                    .map(|written| written.filter(|written| *written != payload))
                } else {
                    match &step {
                        Some(step) => {
                            context.write_step_output(step, payload.as_bytes(), &mut allocate)
                        }
                        None => context.write(payload.as_bytes(), write, &mut allocate),
                    }
                }
                .expect(&at);
                assert_eq!(got, expect, "{at}");
            }
            "readInput" | "read" => {
                let got = if op["op"] == "readInput" {
                    let (got, step) = context.read_step_input(payload.as_bytes()).expect(&at);
                    steps.insert(name.clone(), step);
                    got
                } else {
                    context.read(payload.as_bytes(), false).expect(&at)
                };
                let want = expect.clone().unwrap_or_else(|| payload.clone());
                let got = got.unwrap_or_else(|| payload.clone());
                assert!(same(&got, &want), "{at}: read {got}, want {want}");
            }
            "readFails" => {
                let input = op["input"] == J::Bool(true);
                let error = context.read(payload.as_bytes(), input).expect_err(&at);
                let message = op["error"].as_str().expect("an error");
                let want = if op["missing"] == J::Bool(true) {
                    StateError::Missing(message.into())
                } else {
                    StateError::Invalid(message.into())
                };
                assert_eq!(error, want, "{at}");
            }
            "needsRecovery" => {
                assert_eq!(
                    J::Bool(context.needs_recovery(payload.as_bytes())),
                    op["expect"],
                    "{at}"
                );
            }
            other => panic!("{at}: unknown op {other}"),
        }
    }
}

#[test]
fn state_vectors() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/state");
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .expect("the state vectors")
        .map(|entry| entry.expect("an entry").path())
        .collect();
    files.sort();
    assert!(!files.is_empty());
    for path in files {
        let file = path
            .file_name()
            .expect("a name")
            .to_string_lossy()
            .into_owned();
        let vector: J =
            serde_json::from_slice(&std::fs::read(&path).expect("a vector")).expect("JSON");
        run(&file, &vector);
    }
}

/// The marker added or removed in place is what writing the whole payload
/// again gives.
#[test]
fn outline_matches_a_full_write() {
    let payloads = [
        r#"[{"args":1},[2],{"a":3},"x"]"#,
        r#"[{"args":1},[2,3],"x",1]"#,
        r#"[{"args":1,"closureVars":2},[3],{"n":3},1]"#,
        r#"[{"args":1,"thisVal":-1},[2],[3,4],2.5,"a\"],1"]"#,
        r#"[{"args":1},[]]"#,
    ];
    let mut context = StateContext::new();
    for payload in payloads {
        // As devalue writes it.
        let items = parse_items(payload.as_bytes()).unwrap();
        let payload = Emit::new(&items).finish(&mut context);
        let payload = payload.as_str();
        let items = parse_items(payload.as_bytes()).unwrap();
        let mut emit = Emit::new(&items);
        emit.mark = true;
        let full = emit.finish(&mut context);
        let outline = Outline::of(payload.as_bytes()).expect(payload);
        assert_eq!(
            outline.marked().as_deref(),
            Some(full.as_str()),
            "{payload}"
        );

        let items = parse_items(full.as_bytes()).unwrap();
        let mut emit = Emit::new(&items);
        emit.strip_mark = true;
        let stripped = emit.finish(&mut context);
        let outline = Outline::of(full.as_bytes()).expect(&full);
        assert_eq!(
            outline.unmarked().as_deref(),
            Some(stripped.as_str()),
            "{full}"
        );
    }
}

/// A value an SDK wraps in `Frozen` is written as the same value frozen,
/// without the wrapper.
#[test]
fn frozen_marks_are_tracked_and_removed() {
    let ids = || {
        let mut n = 0;
        move || {
            n += 1;
            format!("v{n}")
        }
    };
    let plain = r#"[{"args":1},[2],{"a":3},1]"#;
    let marked = r#"[{"args":1},[2],["Frozen",3],{"a":4},1]"#;
    let items = parse_items(plain.as_bytes()).unwrap();
    let roots = zone_roots(&items, true);
    let want = StateContext::new()
        .write_items(&items, Write::StepInput, Some(roots), &mut ids())
        .unwrap()
        .unwrap();
    assert!(want.contains("StateRefV1"), "{want}");
    let got = StateContext::new()
        .write(marked.as_bytes(), Write::StepInput, &mut ids())
        .unwrap();
    assert_eq!(got.as_deref(), Some(want.as_str()));

    // A step whose input the workflow didn't mark writes no records.
    let output = StateContext::new()
        .write_step_output(
            &StepState::default(),
            br#"[["Frozen",1],{"a":2},1]"#,
            &mut ids(),
        )
        .unwrap();
    assert_eq!(output.as_deref(), Some(r#"[{"a":1},1]"#));
}
