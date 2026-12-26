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

/// Whether two payloads hold the same data, without the marks of the
/// first.
fn same(a: &str, b: &str) -> bool {
    let mut context = StateContext::new();
    let mut a_items = parse_items(a.as_bytes()).expect("a payload");
    unwrap_frozen(&mut a_items);
    let b_items = parse_items(b.as_bytes()).expect("a payload");
    let a = Emit::new(&a_items).value(&mut context, a_items.root);
    let b = Emit::new(&b_items).value(&mut context, b_items.root);
    matches!((a, b), (Some(a), Some(b)) if equal(&context.arena, a, b))
}

/// Whether two values hold the same data, `Map`s and `Set`s included.
fn equal(arena: &Arena, a: Id, b: Id) -> bool {
    if a == b {
        return true;
    }
    match (arena.get(a), arena.get(b)) {
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len()
                && a.iter().zip(b.iter()).all(|(a, b)| match (a, b) {
                    (Some(a), Some(b)) => equal(arena, *a, *b),
                    (None, None) => true,
                    _ => false,
                })
        }
        (
            Value::Object {
                null_proto: a_null,
                entries: a,
            },
            Value::Object {
                null_proto: b_null,
                entries: b,
            },
        ) => {
            a_null == b_null
                && a.len() == b.len()
                && a.iter()
                    .zip(b.iter())
                    .all(|((ka, a), (kb, b))| ka == kb && equal(arena, *a, *b))
        }
        (Value::Typed { tag: ta, parts: a }, Value::Typed { tag: tb, parts: b }) => {
            ta == tb
                && a.len() == b.len()
                && a.iter().zip(b.iter()).all(|(a, b)| match (a, b) {
                    (Leaf::Value(a), Leaf::Value(b)) => equal(arena, *a, *b),
                    (a, b) => a == b,
                })
        }
        _ => false,
    }
}

/// The objects a vector's reads handed the workflow, by label, and the
/// tokens the core handed them with.
#[derive(Default)]
struct Labels {
    tokens: HashMap<String, String>,
    labels: HashMap<String, String>,
}

impl Labels {
    /// Takes the tokens a read's output gives the objects the vector
    /// labels: each object of the SDK's read, found at the same place in
    /// the core's, must have one token, and each token one object.
    fn read(&mut self, at: &str, op: &J, want: &str, got: &str) {
        let Some(labels) = op["labels"].as_object() else {
            return;
        };
        let want = parse_items(want.as_bytes()).expect("a payload");
        let got = parse_items(got.as_bytes()).expect("a payload");
        let mut found: HashMap<i64, String> = HashMap::new();
        let mut seen = HashSet::new();
        walk(&want, want.root, &got, got.root, &mut found, &mut seen, at);
        for (index, label) in labels {
            let index: i64 = index.parse().expect("an index");
            let label = label.as_str().expect("a label").to_owned();
            let Some(token) = found.get(&index) else {
                continue;
            };
            match self.tokens.get(&label) {
                Some(known) => assert_eq!(known, token, "{at}: {label} read as another object"),
                None => {
                    if let Some(other) = self.labels.get(token) {
                        panic!("{at}: {label} read as the object {other} is");
                    }
                    self.tokens.insert(label.clone(), token.clone());
                    self.labels.insert(token.clone(), label);
                }
            }
        }
    }

    /// The marks a host writes a vector's write with: the objects read
    /// before with their tokens, and the frozen objects without.
    fn marks(&self, op: &J) -> Option<Marks> {
        let mut tokens = Vec::new();
        if let Some(labels) = op["labels"].as_object() {
            for (index, label) in labels {
                if let Some(token) = self.tokens.get(label.as_str().expect("a label")) {
                    tokens.push((index.parse().expect("an index"), utf16(token)));
                }
            }
        }
        let frozen: HashSet<i64> = op["frozen"]
            .as_array()
            .map(|frozen| {
                frozen
                    .iter()
                    .map(|i| i.as_i64().expect("an index"))
                    .collect()
            })
            .unwrap_or_default();
        let mut targets: Vec<i64> = frozen
            .iter()
            .copied()
            .chain(tokens.iter().map(|(at, _)| *at))
            .collect();
        targets.sort_unstable();
        targets.dedup();
        (!targets.is_empty()).then_some(Marks {
            targets,
            tokens,
            frozen,
        })
    }
}

/// Walks the SDK's read and the core's together, noting the token of each
/// object of the SDK's the core wrapped with one.
fn walk(
    want: &Items,
    want_at: i64,
    got: &Items,
    got_at: i64,
    found: &mut HashMap<i64, String>,
    seen: &mut HashSet<i64>,
    at: &str,
) {
    if want_at < 0 || got_at < 0 {
        return;
    }
    let mut got_at = got_at;
    let mut token = None;
    while let Item::Tagged { tag, parts } = &got.items[got_at as usize]
        && utf16_eq(tag, FROZEN_TAG)
    {
        let [Part::Ref(inner), Part::String(t)] = parts.as_slice() else {
            panic!("{at}: a mark without a token");
        };
        token = Some(String::from_utf16_lossy(t));
        got_at = *inner;
    }
    if let Some(token) = token {
        match found.get(&want_at) {
            Some(known) => assert_eq!(known, &token, "{at}: one object read as two"),
            None => {
                found.insert(want_at, token);
            }
        }
    }
    if !seen.insert(want_at) {
        return;
    }
    match (&want.items[want_at as usize], &got.items[got_at as usize]) {
        (
            Item::Array { slots, .. },
            Item::Array {
                slots: got_slots, ..
            },
        ) => {
            for ((_, a), (_, b)) in slots.iter().zip(got_slots) {
                walk(want, *a, got, *b, found, seen, at);
            }
        }
        (
            Item::Object { entries, .. },
            Item::Object {
                entries: got_entries,
                ..
            },
        ) => {
            for (key, a) in entries {
                if let Some((_, b)) = got_entries.iter().find(|(k, _)| k == key) {
                    walk(want, *a, got, *b, found, seen, at);
                }
            }
        }
        (
            Item::Tagged { parts, .. },
            Item::Tagged {
                parts: got_parts, ..
            },
        ) => {
            for (a, b) in parts.iter().zip(got_parts) {
                if let (Part::Ref(a), Part::Ref(b)) = (a, b) {
                    walk(want, *a, got, *b, found, seen, at);
                }
            }
        }
        _ => {}
    }
}

fn run(file: &str, vector: &J) {
    let mut contexts: HashMap<String, StateContext> = HashMap::new();
    let mut labels = Labels::default();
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
            context.set_marks_identity(true);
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
                let step = (op["step"] == J::Bool(true))
                    .then(|| steps.remove(&name).expect("a step that read its input"));
                // The host marks what the SDK's workflow froze, and the
                // objects it was handed before with their tokens.
                let items = parse_items(payload.as_bytes()).expect(&at);
                let marks = labels.marks(op);
                let got = match &step {
                    Some(step) => context.in_step_layer(step, |context| {
                        context.write_items(&items, write, marks, &mut allocate)
                    }),
                    None => context.write_items(&items, write, marks, &mut allocate),
                }
                // The SDK's payloads carry no marks to remove.
                .map(|written| written.filter(|written| *written != payload))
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
                labels.read(&at, op, &want, &got);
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
    let marks = Marks {
        frozen: roots.iter().copied().collect(),
        targets: roots,
        tokens: Vec::new(),
    };
    let want = StateContext::new()
        .write_items(&items, Write::StepInput, Some(marks), &mut ids())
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
