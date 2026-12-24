//! Reading devalue text far enough to splice it into another value.
//!
//! The core never decodes SDK values. It only needs to place a value an SDK
//! encoded, such as the error a step threw, inside an error of its own. In
//! devalue a value is a flat array whose items refer to each other by index,
//! so splicing appends the value's items and shifts every index they hold.
//! Everything else in the text is copied as it was written.

use std::fmt;

/// devalue's index of a sparse array's marker.
const SPARSE: i64 = -7;

/// The deepest nesting of arrays and objects the parser reads. devalue
/// flattens values into items that refer to each other by index, so its
/// text nests a few levels at most; the limit keeps the parser's recursion
/// within a small stack.
pub(crate) const MAX_DEPTH: usize = 512;

/// devalue text whose items can be appended to another value.
#[derive(Clone, Debug, PartialEq)]
pub struct Spliceable {
    root: Root,
}

#[derive(Clone, Debug, PartialEq)]
enum Root {
    /// A value devalue writes as one of its constants, such as `undefined`.
    Constant(i64),
    /// The items of a flattened value; the first is the root.
    Items(Vec<Node>),
}

/// A JSON value with its leaves kept as written.
#[derive(Clone, Debug, PartialEq)]
enum Node {
    /// A string, number, boolean or null, as written.
    Leaf(String),
    /// An integer, as written and as read.
    Int(String, i64),
    Array(Vec<Node>),
    Object(Vec<(String, Node)>),
}

/// Text that is not devalue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DevalueError(String);

impl fmt::Display for DevalueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid devalue text: {}", self.0)
    }
}

impl std::error::Error for DevalueError {}

impl Spliceable {
    /// Reads devalue text.
    pub fn parse(text: &[u8]) -> Result<Self, DevalueError> {
        let text = std::str::from_utf8(text).map_err(|_| DevalueError("not UTF-8".into()))?;
        let mut parser = Parser {
            text,
            at: 0,
            depth: 0,
        };
        parser.space();
        let node = parser.value()?;
        parser.space();
        if parser.at != text.len() {
            return Err(parser.error("trailing text"));
        }
        let root = match node {
            Node::Int(_, value) if value < 0 => Root::Constant(value),
            Node::Array(items) if !items.is_empty() => Root::Items(items),
            _ => return Err(DevalueError("not a devalue value".into())),
        };
        Ok(Spliceable { root })
    }

    /// Reports whether the value is an object whose `key` holds `true`.
    pub fn has_true_key(&self, key: &str) -> bool {
        let Root::Items(items) = &self.root else {
            return false;
        };
        let Some(Node::Object(entries)) = items.first() else {
            return false;
        };
        let quoted = serde_json::to_string(key).expect("a string encodes");
        entries.iter().any(|(name, value)| {
            *name == quoted
                && matches!(value, Node::Int(_, index) if matches!(item(items, *index), Some(Node::Leaf(leaf)) if leaf == "true"))
        })
    }

    /// Returns the stack of an error the value holds: the non-empty string
    /// the `stack` key of a typed value such as `["Error", i]` refers to.
    pub fn error_stack(&self) -> Option<String> {
        let Root::Items(items) = &self.root else {
            return None;
        };
        let Some(Node::Array(root)) = items.first() else {
            return None;
        };
        let [Node::Leaf(tag), Node::Int(_, object)] = root.as_slice() else {
            return None;
        };
        if !tag.starts_with('"') {
            return None;
        }
        let Some(Node::Object(entries)) = item(items, *object) else {
            return None;
        };
        let (_, Node::Int(_, stack)) = entries.iter().find(|(key, _)| key == "\"stack\"")? else {
            return None;
        };
        let Some(Node::Leaf(stack)) = item(items, *stack) else {
            return None;
        };
        let stack: String = serde_json::from_str(stack).ok()?;
        (!stack.is_empty()).then_some(stack)
    }

    /// Appends the value's items to `items`, which hold the value it is
    /// spliced into, and returns the index that refers to it.
    pub fn append_to(&self, items: &mut Vec<String>) -> i64 {
        match &self.root {
            Root::Constant(value) => *value,
            Root::Items(nodes) => {
                let offset = items.len() as i64;
                for node in nodes {
                    let mut out = String::new();
                    write_item(node, offset, &mut out);
                    items.push(out);
                }
                offset
            }
        }
    }
}

/// Returns the item at an index, none for devalue's constants.
fn item(items: &[Node], index: i64) -> Option<&Node> {
    usize::try_from(index)
        .ok()
        .and_then(|index| items.get(index))
}

/// Writes one top-level item with its indices shifted by `offset`.
fn write_item(node: &Node, offset: i64, out: &mut String) {
    match node {
        Node::Leaf(_) | Node::Int(..) => write_node(node, out, &|_| false, offset),
        Node::Object(_) => write_node(node, out, &|_| true, offset),
        Node::Array(items) => {
            let is_ref: Box<dyn Fn(usize) -> bool> = match items.first() {
                Some(Node::Leaf(tag)) if tag.starts_with('"') => match tag.as_str() {
                    "\"Set\"" | "\"Map\"" => Box::new(|position| position >= 1),
                    // [null, key, index, key, index, ...], or a custom
                    // reviver's [null, index].
                    "\"null\"" if items.len() == 2 => Box::new(|position| position == 1),
                    "\"null\"" => Box::new(|position| position >= 2 && position % 2 == 0),
                    // Builtins whose payload is a string, custom revivers and
                    // typed arrays, whose later items are offsets, all refer
                    // by their second item at most.
                    _ => Box::new(|position| position == 1),
                },
                Some(Node::Int(_, SPARSE)) => {
                    Box::new(|position| position >= 3 && position % 2 == 1)
                }
                _ => Box::new(|_| true),
            };
            write_node(node, out, &is_ref, offset);
        }
    }
}

/// Writes a node; `is_ref` says which of its children are indices.
fn write_node(node: &Node, out: &mut String, is_ref: &dyn Fn(usize) -> bool, offset: i64) {
    match node {
        Node::Leaf(raw) => out.push_str(raw),
        Node::Int(raw, _) => out.push_str(raw),
        Node::Array(items) => {
            out.push('[');
            for (position, item) in items.iter().enumerate() {
                if position > 0 {
                    out.push(',');
                }
                write_child(item, is_ref(position), offset, out);
            }
            out.push(']');
        }
        Node::Object(entries) => {
            out.push('{');
            for (position, (key, value)) in entries.iter().enumerate() {
                if position > 0 {
                    out.push(',');
                }
                out.push_str(key);
                out.push(':');
                write_child(value, is_ref(position), offset, out);
            }
            out.push('}');
        }
    }
}

fn write_child(node: &Node, is_ref: bool, offset: i64, out: &mut String) {
    match node {
        Node::Int(_, value) if is_ref && *value >= 0 => out.push_str(&(value + offset).to_string()),
        // Children of items are indices or plain strings and numbers; nested
        // structures never hold indices.
        _ => write_node(node, out, &|_| false, offset),
    }
}

struct Parser<'a> {
    text: &'a str,
    at: usize,
    /// The arrays and objects the parser is inside.
    depth: usize,
}

impl Parser<'_> {
    fn error(&self, what: &str) -> DevalueError {
        DevalueError(format!("{what} at byte {}", self.at))
    }

    fn peek(&self) -> Option<u8> {
        self.text.as_bytes().get(self.at).copied()
    }

    fn space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.at += 1;
        }
    }

    fn value(&mut self) -> Result<Node, DevalueError> {
        match self.peek() {
            Some(b'[' | b'{') => {
                if self.depth == MAX_DEPTH {
                    return Err(self.error("nested too deeply"));
                }
                self.depth += 1;
                let node = self.structure();
                self.depth -= 1;
                node
            }
            Some(b'"') => Ok(Node::Leaf(self.string()?)),
            Some(b'-' | b'0'..=b'9') => self.number(),
            _ => {
                for literal in ["true", "false", "null"] {
                    if self.text[self.at..].starts_with(literal) {
                        self.at += literal.len();
                        return Ok(Node::Leaf(literal.to_owned()));
                    }
                }
                Err(self.error("unexpected character"))
            }
        }
    }

    /// Reads the array or object at the parser's position.
    fn structure(&mut self) -> Result<Node, DevalueError> {
        match self.peek() {
            Some(b'[') => {
                self.at += 1;
                let mut items = Vec::new();
                self.space();
                if self.peek() == Some(b']') {
                    self.at += 1;
                    return Ok(Node::Array(items));
                }
                loop {
                    self.space();
                    items.push(self.value()?);
                    self.space();
                    match self.peek() {
                        Some(b',') => self.at += 1,
                        Some(b']') => {
                            self.at += 1;
                            return Ok(Node::Array(items));
                        }
                        _ => return Err(self.error("expected , or ]")),
                    }
                }
            }
            Some(b'{') => {
                self.at += 1;
                let mut entries = Vec::new();
                self.space();
                if self.peek() == Some(b'}') {
                    self.at += 1;
                    return Ok(Node::Object(entries));
                }
                loop {
                    self.space();
                    if self.peek() != Some(b'"') {
                        return Err(self.error("expected a key"));
                    }
                    let key = self.string()?;
                    self.space();
                    if self.peek() != Some(b':') {
                        return Err(self.error("expected :"));
                    }
                    self.at += 1;
                    self.space();
                    entries.push((key, self.value()?));
                    self.space();
                    match self.peek() {
                        Some(b',') => self.at += 1,
                        Some(b'}') => {
                            self.at += 1;
                            return Ok(Node::Object(entries));
                        }
                        _ => return Err(self.error("expected , or }")),
                    }
                }
            }
            _ => Err(self.error("expected [ or {")),
        }
    }

    /// Reads a string and returns it as written, quotes included.
    fn string(&mut self) -> Result<String, DevalueError> {
        let start = self.at;
        self.at += 1;
        loop {
            match self.peek() {
                None => return Err(self.error("unterminated string")),
                Some(b'"') => {
                    self.at += 1;
                    return Ok(self.text[start..self.at].to_owned());
                }
                Some(b'\\') => self.at += 2,
                Some(_) => self.at += 1,
            }
        }
    }

    fn number(&mut self) -> Result<Node, DevalueError> {
        let start = self.at;
        while matches!(
            self.peek(),
            Some(b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
        ) {
            self.at += 1;
        }
        let raw = &self.text[start..self.at];
        if let Ok(value) = raw.parse::<i64>() {
            return Ok(Node::Int(raw.to_owned(), value));
        }
        if raw.parse::<f64>().is_err() {
            return Err(self.error("invalid number"));
        }
        Ok(Node::Leaf(raw.to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn splice(text: &str, before: usize) -> String {
        let mut items = vec!["0".to_owned(); before];
        let root = Spliceable::parse(text.as_bytes())
            .unwrap()
            .append_to(&mut items);
        format!("{root} {}", items[before..].join(","))
    }

    #[test]
    fn shifts_indices_and_keeps_the_rest() {
        assert_eq!(
            splice(
                r#"[{"a":1,"b":-1,"c":2},"x\u003C",[3,-2,4],5,["Date","2020-01-01T00:00:00.000Z"]]"#,
                10
            ),
            r#"10 {"a":11,"b":-1,"c":12},"x\u003C",[13,-2,14],5,["Date","2020-01-01T00:00:00.000Z"]"#
        );
        assert_eq!(
            splice(r#"[["Map",1,2],"k",["Set",1]]"#, 3),
            r#"3 ["Map",4,5],"k",["Set",4]"#
        );
        assert_eq!(
            splice(
                r#"[["null","a",1,"b",2],1.5,["Uint8Array",3,0,2],["ArrayBuffer","AAA="]]"#,
                1
            ),
            r#"1 ["null","a",2,"b",3],1.5,["Uint8Array",4,0,2],["ArrayBuffer","AAA="]"#
        );
        assert_eq!(
            splice(r#"[[-7,5,0,1,4,2],"a","b"]"#, 2),
            r#"2 [-7,5,0,3,4,4],"a","b""#
        );
        assert_eq!(
            splice(r#"[["FatalError",1],{"message":2},"m"]"#, 4),
            r#"4 ["FatalError",5],{"message":6},"m""#
        );
    }

    #[test]
    fn a_constant_is_its_own_index() {
        assert_eq!(splice("-1", 3), "-1 ");
    }

    #[test]
    fn reads_an_error_stack() {
        let error = |text: &str| Spliceable::parse(text.as_bytes()).unwrap().error_stack();
        assert_eq!(
            error(
                r#"[["Error",1],{"name":2,"message":3,"stack":4},"Error","a","Error: a\n    at f"]"#
            ),
            Some("Error: a\n    at f".to_owned())
        );
        assert_eq!(error(r#"[["Error",1],{"message":2,"stack":-1},"a"]"#), None);
        assert_eq!(
            error(r#"[["Error",1],{"message":2,"stack":3},"a",""]"#),
            None
        );
        assert_eq!(error(r#"[{"stack":1},"a"]"#), None);
    }

    #[test]
    fn refuses_other_text() {
        for text in ["", "[]", "5", "{}", "[1,", "\"a\"", "[1] x"] {
            assert!(Spliceable::parse(text.as_bytes()).is_err(), "{text}");
        }
    }

    #[test]
    fn refuses_text_nested_too_deeply() {
        let nested = |depth: usize| format!("{}{}", "[".repeat(depth), "]".repeat(depth));
        assert!(Spliceable::parse(nested(MAX_DEPTH).as_bytes()).is_ok());
        let error = Spliceable::parse(nested(MAX_DEPTH + 1).as_bytes()).unwrap_err();
        assert!(error.to_string().contains("nested too deeply"), "{error}");
        let objects = format!(
            "{}1{}",
            r#"{"a":"#.repeat(MAX_DEPTH + 1),
            "}".repeat(MAX_DEPTH + 1)
        );
        assert!(Spliceable::parse(format!("[{objects}]").as_bytes()).is_err());
    }
}
