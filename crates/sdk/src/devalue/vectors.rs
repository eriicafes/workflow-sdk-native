//! The JavaScript types against the Workflow SDK's own serializer
//! (`testdata/sdk.json`, written by `testdata/generate.mjs`) and
//! go-workflow's devalue.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Debug;
use std::time::{Duration, SystemTime};

use serde::de::DeserializeOwned;
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize};

use super::*;

fn sdk() -> HashMap<String, String> {
    serde_json::from_str(include_str!("testdata/sdk.json")).expect("sdk.json")
}

/// Asserts that a value is written as the SDK writes it, and that the text
/// reads back into the type and is written the same again.
#[track_caller]
fn known<T: Serialize + DeserializeOwned>(
    vectors: &HashMap<String, String>,
    name: &str,
    value: &T,
) {
    let expected = &vectors[name];
    assert_eq!(&to_string(value).unwrap(), expected, "{name} written");
    let read: T = from_str(expected).unwrap_or_else(|error| panic!("{name} read: {error}"));
    assert_eq!(
        &to_string(&read).unwrap(),
        expected,
        "{name} read and written"
    );
}

/// Asserts that a value survives a round trip.
#[track_caller]
fn round_trip<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: T) {
    let text = to_string(&value).unwrap();
    assert_eq!(from_str::<T>(&text).unwrap(), value, "{text}");
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Point {
    x: i32,
    y: i32,
}

impl SerializationClass for Point {
    const CLASS_ID: &'static str = "class//./point//Point";
}

/// A Map's entries in a given order, whatever their keys.
struct Pairs(Vec<(Value, Value)>);

impl Serialize for Pairs {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in &self.0 {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for Pairs {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Entries;
        impl<'de> serde::de::Visitor<'de> for Entries {
            type Value = Pairs;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Pairs, A::Error> {
                let mut pairs = Vec::new();
                while let Some(entry) = map.next_entry()? {
                    pairs.push(entry);
                }
                Ok(Pairs(pairs))
            }
        }
        deserializer.deserialize_map(Entries)
    }
}

fn stacked(name: &str, message: &str) -> JsError {
    JsError::new(name, message).with_stack(format!("{name}: {message}"))
}

#[test]
fn every_sdk_vector_reads_and_writes_back_as_a_value() {
    for (name, text) in sdk() {
        let value: Value = from_str(&text).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(to_string(&value).unwrap(), text, "{name}");
        assert_eq!(value.to_string(), text, "{name} displayed");
    }
}

#[test]
fn dates_match_the_sdk() {
    let v = sdk();
    known(
        &v,
        "date",
        &Date::parse("2024-01-02T03:04:05.678Z").unwrap(),
    );
    known(&v, "dateEpoch", &Date::from_millis(0));
    known(&v, "dateBeforeEpoch", &Date::from_millis(-14_182_940_000));
    known(
        &v,
        "dateFarFuture",
        &Date::from_millis(8_640_000_000_000_000),
    );
    known(
        &v,
        "dateNegativeYear",
        &Date::from_millis(-62_198_755_200_000),
    );
    known(&v, "dateInvalid", &Date::invalid());
    let date: Date = from_str(&v["date"]).unwrap();
    assert_eq!(date.millis(), Some(1_704_164_645_678));
    assert!(!from_str::<Date>(&v["dateInvalid"]).unwrap().is_valid());
    // A Date also reads as its text, as before.
    assert_eq!(
        from_str::<String>(&v["date"]).unwrap(),
        "2024-01-02T03:04:05.678Z"
    );
}

#[test]
fn dates_parse_and_convert() {
    let parse = |text| Date::parse(text).and_then(|date| date.millis());
    assert_eq!(parse("2024-01-02"), Some(1_704_153_600_000));
    assert_eq!(parse("2024-01-02T03:04Z"), Some(1_704_164_640_000));
    assert_eq!(parse("2024-01-02T03:04:05+01:00"), Some(1_704_161_045_000));
    assert_eq!(parse("2024-01-02T03:04:05.6789Z"), Some(1_704_164_645_678));
    assert_eq!(
        parse("+275760-09-13T00:00:00.000Z"),
        Some(8_640_000_000_000_000)
    );
    assert_eq!(parse("+275760-09-13T00:00:00.001Z"), None);
    assert_eq!(parse("-000000-01-01T00:00:00Z"), None);
    assert_eq!(parse("2024-02-30"), None);
    assert_eq!(parse("2024-01-02T03:04:05"), None);
    assert_eq!(parse("2024-01-02T25:00Z"), None);
    assert_eq!(parse("2024-01-02T24:00Z"), Some(1_704_240_000_000));
    assert!(!Date::from_millis(8_640_000_000_000_001).is_valid());

    let time = SystemTime::UNIX_EPOCH + Duration::from_millis(1_704_164_645_678);
    assert_eq!(Date::from(time).to_system_time(), Some(time));
    let before = SystemTime::UNIX_EPOCH - Duration::from_micros(1_500);
    assert_eq!(Date::from(before).millis(), Some(-2));
    assert_eq!(Date::invalid().to_string(), "Invalid Date");
    for millis in [
        0,
        1,
        -1,
        951_782_400_000,
        -62_198_755_200_000,
        253_402_300_799_999,
    ] {
        let date = Date::from_millis(millis);
        assert_eq!(Date::parse(&date.to_string()), Some(date), "{date}");
    }
    from_str::<Date>(r#"[["Date",1],"yesterday"]"#).unwrap_err();
}

#[test]
fn collections_match_the_sdk() {
    let v = sdk();
    known(
        &v,
        "set",
        &Set(vec![Value::from("a"), Value::from(1), Value::from("b")]),
    );
    known(&v, "setEmpty", &Set(Vec::<u8>::new()));
    known(
        &v,
        "map",
        &Map(Pairs(vec![
            (Value::from("k"), Value::from(1)),
            (Value::from(2), Value::from("v")),
        ])),
    );
    known(
        &v,
        "mapStringKeys",
        &Map(BTreeMap::from([("a".to_owned(), 1)])),
    );
    // Without the wrapper, a map of string keys is an object.
    assert_eq!(
        to_string(&BTreeMap::from([("a", 1)])).unwrap(),
        r#"[{"a":1},1]"#
    );
    let set: Set<BTreeSet<String>> = from_str(r#"[["Set",1],[2,3],"b","a"]"#).unwrap();
    assert_eq!(set.0, BTreeSet::from(["a".to_owned(), "b".to_owned()]));
    let map: Map<BTreeMap<String, u8>> = from_str(&v["mapStringKeys"]).unwrap();
    assert_eq!(map.0["a"], 1);
    // An object reads as a Map, and an array as a Set.
    let map: Map<BTreeMap<String, u8>> = from_str(r#"[{"a":1},1]"#).unwrap();
    assert_eq!(map.0["a"], 1);
    let set: Set<Vec<u8>> = from_str("[[1],7]").unwrap();
    assert_eq!(set.0, vec![7]);
    round_trip(Set(BTreeSet::from([1u8, 2])));
    round_trip(Map(BTreeMap::from([(1u8, "x".to_owned())])));
}

#[test]
fn urls_and_search_params_match_the_sdk() {
    let v = sdk();
    known(&v, "url", &Url::new("https://example.com/a?b=c#d"));
    let params: UrlSearchParams = [("a", "1"), ("b", "x y&z")].into_iter().collect();
    known(&v, "urlSearchParams", &params);
    known(&v, "urlSearchParamsEmpty", &UrlSearchParams::new());
    let read: UrlSearchParams = from_str(&v["urlSearchParams"]).unwrap();
    assert_eq!(read.get("b"), Some("x y&z"));
    assert_eq!(read, params);
    let parsed = UrlSearchParams::parse("?a=%E2%9C%93&a=2&b&=c&%zz");
    assert_eq!(parsed.get_all("a").collect::<Vec<_>>(), ["✓", "2"]);
    assert_eq!(parsed.get("b"), Some(""));
    assert_eq!(parsed.get(""), Some("c"));
    assert_eq!(parsed.get("%zz"), Some(""));
    assert_eq!(
        [("✓", "*-._ ~")]
            .into_iter()
            .collect::<UrlSearchParams>()
            .to_string(),
        "%E2%9C%93=*-._+%7E"
    );
    round_trip(Url::new("https://example.com/"));
    round_trip(parsed);
}

#[test]
fn headers_match_the_sdk() {
    let v = sdk();
    let headers: Headers = [("Content-Type", "text/plain"), ("x-a", "1"), ("X-A", "2")]
        .into_iter()
        .collect();
    known(&v, "headers", &headers);
    known(&v, "headersEmpty", &Headers::new());
    assert_eq!(headers.get("X-a").as_deref(), Some("1, 2"));
    assert_eq!(headers.get_all("x-a").collect::<Vec<_>>(), ["1", "2"]);
    let read: Headers = from_str(&v["headers"]).unwrap();
    assert_eq!(read.entries(), headers.entries());

    let mut cookies = Headers::new();
    cookies.append("Set-Cookie", "a=1");
    cookies.append("set-cookie", "b=2");
    cookies.set("b", "x");
    cookies.set("B", "y");
    assert_eq!(
        cookies.entries(),
        [
            ("b".to_owned(), "y".to_owned()),
            ("set-cookie".to_owned(), "a=1".to_owned()),
            ("set-cookie".to_owned(), "b=2".to_owned()),
        ]
    );
    cookies.remove("B");
    assert!(!cookies.contains("b"));
}

#[test]
fn regexps_and_big_ints_match_the_sdk() {
    let v = sdk();
    known(&v, "regExp", &RegExp::new(r"a+b\/c", "gi"));
    known(
        &v,
        "bigInt",
        &BigInt::parse("12345678901234567890").unwrap(),
    );
    known(&v, "bigIntNegative", &BigInt::from(-42i64));
    // Integers a number cannot hold exactly are written as BigInts.
    assert_eq!(
        to_string(&12_345_678_901_234_567_890u64).unwrap(),
        v["bigInt"]
    );
    assert_eq!(to_string(&-42i64).unwrap(), "[-42]");
    assert_eq!(
        to_string(&((1u64 << 53) - 1)).unwrap(),
        "[9007199254740991]"
    );
    assert_eq!(
        to_string(&(1u64 << 53)).unwrap(),
        r#"[["BigInt",1],"9007199254740992"]"#
    );
    assert_eq!(
        to_string(&i64::MIN).unwrap(),
        r#"[["BigInt",1],"-9223372036854775808"]"#
    );
    assert_eq!(
        from_str::<u64>(&v["bigInt"]).unwrap(),
        12_345_678_901_234_567_890
    );
    assert_eq!(from_str::<i64>(&v["bigIntNegative"]).unwrap(), -42);
    let big = BigInt::parse("-000123").unwrap();
    assert_eq!(big.as_str(), "-123");
    assert_eq!(i128::try_from(&big).unwrap(), -123);
    u64::try_from(&big).unwrap_err();
    BigInt::parse("12a").unwrap_err();
    assert_eq!(BigInt::parse("-0").unwrap().as_str(), "0");
    // devalue's own BigInt holds its digits in place.
    assert_eq!(
        from_str::<BigInt>(r#"[["BigInt","7"]]"#).unwrap(),
        BigInt::from(7u64)
    );
    round_trip(RegExp::new("^$", ""));
}

#[test]
fn byte_arrays_match_the_sdk() {
    let v = sdk();
    let bytes = vec![1, 2, 3, 250, 255, 0, 128, 64];
    known(&v, "uint8Array", &Uint8Array(bytes.clone()));
    known(&v, "uint8ArrayEmpty", &Uint8Array::default());
    known(&v, "arrayBuffer", &ArrayBuffer(bytes.clone()));
    known(&v, "arrayBufferEmpty", &ArrayBuffer::default());
    known(&v, "dataView", &DataView(vec![3, 250, 255]));
    known(&v, "int8Array", &Int8Array(vec![-128, -1, 0, 1, 127]));
    known(
        &v,
        "uint8ClampedArray",
        &Uint8ClampedArray(vec![0, 255, 128]),
    );
    known(&v, "int16Array", &Int16Array(vec![-32768, -1, 0, 1, 32767]));
    known(&v, "uint16Array", &Uint16Array(vec![0, 1, 65535]));
    known(
        &v,
        "int32Array",
        &Int32Array(vec![i32::MIN, -1, 0, i32::MAX]),
    );
    known(&v, "uint32Array", &Uint32Array(vec![0, 1, u32::MAX]));
    known(
        &v,
        "float32Array",
        &Float32Array(vec![1.5, -0.25, f32::INFINITY]),
    );
    known(&v, "float64Array", &Float64Array(vec![1.5, -0.1, f64::NAN]));
    known(
        &v,
        "bigInt64Array",
        &BigInt64Array(vec![i64::MIN, -1, 0, i64::MAX]),
    );
    known(&v, "bigUint64Array", &BigUint64Array(vec![0, u64::MAX]));
    // serde_bytes bytes are a Uint8Array, an empty one `.`.
    assert_eq!(
        to_string(&serde_bytes::ByteBuf::from(bytes.clone())).unwrap(),
        v["uint8Array"]
    );
    assert_eq!(
        to_string(&serde_bytes::ByteBuf::new()).unwrap(),
        v["uint8ArrayEmpty"]
    );
    let empty: serde_bytes::ByteBuf = from_str(&v["uint8ArrayEmpty"]).unwrap();
    assert!(empty.is_empty());
    let read: Vec<u8> = from_str::<serde_bytes::ByteBuf>(&v["arrayBuffer"])
        .unwrap()
        .into_vec();
    assert_eq!(read, bytes);
    let floats: Float64Array = from_str(&v["float64Array"]).unwrap();
    assert_eq!(floats.0[..2], [1.5, -0.1]);
    assert!(floats.0[2].is_nan());
    from_str::<Int16Array>(r#"[["Int16Array",1],"AQ=="]"#).unwrap_err();
    round_trip(Int32Array(vec![7, -7]));
    round_trip(BigUint64Array(vec![]));
}

#[test]
fn errors_match_the_sdk() {
    let v = sdk();
    known(&v, "error", &stacked("Error", "boom"));
    known(
        &v,
        "errorNamed",
        &JsError::new("MyError", "custom").with_stack("Error: custom"),
    );
    known(
        &v,
        "errorCause",
        &stacked("Error", "outer").with_cause(stacked("Error", "inner")),
    );
    known(&v, "errorNoStack", &JsError::new("Error", "nostack"));
    for (vector, name, message) in [
        ("typeError", "TypeError", "bad type"),
        ("rangeError", "RangeError", "bad range"),
        ("referenceError", "ReferenceError", "bad ref"),
        ("syntaxError", "SyntaxError", "bad syntax"),
        ("evalError", "EvalError", "bad eval"),
        ("uriError", "URIError", "bad uri"),
        ("fatalError", "FatalError", "fatal"),
    ] {
        known(&v, vector, &stacked(name, message));
    }
    known(
        &v,
        "aggregateError",
        &stacked("AggregateError", "many").with_property(
            "errors",
            vec![stacked("Error", "one").into(), Value::from("two")],
        ),
    );
    known(
        &v,
        "retryableError",
        &stacked("RetryableError", "later").with_property("retryAfter", 1_893_456_000_000.0),
    );
    let conflict = "Hook token \"tok\" is already in use by another workflow (run \"wrun_OTHER\")\n╰▶ docs: https://workflow-sdk.dev/err/hook-conflict";
    known(
        &v,
        "hookConflictError",
        &stacked("HookConflictError", conflict)
            .with_cause(Value::Undefined)
            .with_property("token", "tok")
            .with_property("conflictingRunId", "wrun_OTHER"),
    );
    let failed = "Lock \"key\" failed before it was held (timeout)\n╰▶ docs: https://workflow-sdk.dev/err/lock-failed";
    known(
        &v,
        "lockFailedError",
        &stacked("LockFailedError", failed)
            .with_cause(Value::Undefined)
            .with_property("key", "key")
            .with_property("reason", "timeout"),
    );
    known(
        &v,
        "domException",
        &JsError::dom_exception("AbortError", "aborted").with_stack("AbortError: aborted"),
    );

    let named: JsError = from_str(&v["errorNamed"]).unwrap();
    assert_eq!(
        (named.kind.as_str(), named.name.as_str()),
        ("Error", "MyError")
    );
    assert_eq!(named.to_string(), "MyError: custom");
    let typed: JsError = from_str(&v["typeError"]).unwrap();
    assert_eq!(
        (typed.kind.as_str(), typed.name.as_str()),
        ("TypeError", "TypeError")
    );
    let dom: JsError = from_str(&v["domException"]).unwrap();
    assert_eq!(
        (dom.kind.as_str(), dom.name.as_str()),
        ("DOMException", "AbortError")
    );
    let caused: JsError = from_str(&v["errorCause"]).unwrap();
    let cause = JsError::from_value(*caused.cause.unwrap()).unwrap();
    assert_eq!(cause.message, "inner");
    let retry: JsError = from_str(&v["retryableError"]).unwrap();
    assert_eq!(
        retry.property("retryAfter").and_then(Value::as_f64),
        Some(1_893_456_000_000.0)
    );
    let missing: JsError = from_str(&v["errorNoStack"]).unwrap();
    assert_eq!((missing.stack, missing.cause), (None, None));
    from_str::<JsError>(r#"["x"]"#).unwrap_err();
}

#[test]
fn requests_and_responses_match_the_sdk() {
    let v = sdk();
    let mut request = Request::new("POST", "https://example.com/hook?x=1");
    request.headers.append("Content-Type", "application/json");
    request.headers.append("x-id", "7");
    known(&v, "request", &request);
    assert_eq!(from_str::<Request>(&v["request"]).unwrap(), request);
    known(
        &v,
        "requestGet",
        &Request::new("GET", "https://example.com/"),
    );

    let mut response = Response::new(201);
    response.status_text = "Created".into();
    response.headers.append("x-a", "1");
    known(&v, "response", &response);
    assert_eq!(from_str::<Response>(&v["response"]).unwrap(), response);
    known(&v, "responseDefault", &Response::default());

    // A webhook's request, with its body, response stream and signal.
    let mut webhook = Request::new("PUT", "https://example.com/w");
    webhook.body = Some(Value::typed(
        "ReadableStream",
        Value::Object(vec![
            ("name".into(), "strm_body".into()),
            ("type".into(), "bytes".into()),
        ]),
    ));
    webhook.response_writable = Some(Value::typed(
        "WritableStream",
        Value::Object(vec![("name".into(), "strm_response".into())]),
    ));
    webhook.signal = Some(Value::typed(
        "AbortSignal",
        Value::Object(vec![("aborted".into(), true.into())]),
    ));
    let text = to_string(&webhook).unwrap();
    assert!(text.contains(r#""responseWritable":"#), "{text}");
    round_trip(webhook);
}

#[test]
fn class_instances_match_the_sdk() {
    let v = sdk();
    known(&v, "instance", &Instance(Point { x: 1, y: 2 }));
    known(&v, "class", &Class::of::<Point>());
    let any: AnyInstance = from_str(&v["instance"]).unwrap();
    assert_eq!(any.class_id, Point::CLASS_ID);
    assert_eq!(any.data.get("y"), Some(&Value::Number(2.0)));
    assert_eq!(to_string(&any).unwrap(), v["instance"]);

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Other;
    impl SerializationClass for Other {
        const CLASS_ID: &'static str = "class//./other//Other";
    }
    let error = from_str::<Instance<Other>>(&v["instance"]).unwrap_err();
    assert!(
        error.to_string().contains("class//./other//Other"),
        "{error}"
    );

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Holder {
        #[serde(with = "instance")]
        point: Point,
    }
    round_trip(Holder {
        point: Point { x: 3, y: -4 },
    });
    let text = to_string(&Holder {
        point: Point { x: 1, y: 2 },
    })
    .unwrap();
    assert!(text.contains(r#"["Instance","#), "{text}");
}

#[test]
fn mixed_values_match_the_sdk() {
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Mixed {
        when: Date,
        tags: Set<Vec<String>>,
        link: Url,
        n: BigInt,
    }
    let v = sdk();
    known(
        &v,
        "mixed",
        &Mixed {
            when: Date::from_millis(1000),
            tags: Set(vec!["x".into()]),
            link: Url::new("https://a.example/"),
            n: BigInt::from(1u64),
        },
    );
}

#[test]
fn values_keep_reduced_types() {
    let v = sdk();
    let value: Value = from_str(&v["mixed"]).unwrap();
    assert_eq!(
        value.get("when").and_then(Value::as_typed),
        Some(("Date", &Value::String("1970-01-01T00:00:01.000Z".into())))
    );
    // A Value inside a struct, an option and a tuple keeps its type too.
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Holder {
        any: Value,
        maybe: Option<Value>,
    }
    round_trip(Holder {
        any: Value::typed("Date", "2024-01-02T03:04:05.678Z".into()),
        maybe: Some(Value::typed("BigInt", "1".into())),
    });
    let (first, second): (Value, Value) = from_str(r#"[[1],["URL",2],"https://a/"]"#).unwrap();
    assert_eq!(first, Value::typed("URL", "https://a/".into()));
    assert_eq!(second, Value::Undefined);
    // Typed values convert to and from a Value.
    let date = Date::from_millis(0);
    let value = to_value(&date).unwrap();
    assert_eq!(value.as_typed().map(|(tag, _)| tag), Some("Date"));
    assert_eq!(from_value::<Date>(value).unwrap(), date);
    for value in [
        Value::Undefined,
        Value::Null,
        Value::Number(f64::NEG_INFINITY),
        Value::Array(vec![Value::Bool(true), Value::Null]),
        Value::Object(vec![]),
        Value::typed("Map", Value::Array(vec![])),
    ] {
        round_trip(value);
    }
    // Other formats get the value each type reduces to.
    assert_eq!(
        serde_json::to_string(&(Date::from_millis(0), Url::new("https://a/"))).unwrap(),
        r#"["1970-01-01T00:00:00.000Z","https://a/"]"#
    );
    let (date, url): (Date, Url) =
        serde_json::from_str(r#"["1970-01-01T00:00:00.000Z","https://a/"]"#).unwrap();
    assert_eq!((date.millis(), url.as_str()), (Some(0), "https://a/"));
    let value: Value = serde_json::from_str(r#"{"a":[1,null,"x"]}"#).unwrap();
    assert_eq!(
        value,
        Value::Object(vec![(
            "a".into(),
            Value::Array(vec![Value::Number(1.0), Value::Null, "x".into()])
        )])
    );
}

/// Text go-workflow's devalue writes (`devalue.Marshal`).
#[test]
fn go_workflow_values_read() {
    let date: Date = from_str(r#"[["Date",1],"2024-01-02T03:04:05.678Z"]"#).unwrap();
    assert_eq!(date.millis(), Some(1_704_164_645_678));
    let big: BigInt = from_str(r#"[["BigInt",1],"12345678901234567890"]"#).unwrap();
    assert_eq!(big.as_str(), "12345678901234567890");
    let url: Url = from_str(r#"[["URL",1],"https://example.com/a?b=c#d"]"#).unwrap();
    assert_eq!(url.as_str(), "https://example.com/a?b=c#d");
    let bytes: Uint8Array = from_str(r#"[["Uint8Array",1],"AQID"]"#).unwrap();
    assert_eq!(bytes.0, [1, 2, 3]);
    let empty: Uint8Array = from_str(r#"[["Uint8Array",1],"."]"#).unwrap();
    assert!(empty.0.is_empty());
    // go-workflow writes each value of a name as its own entry.
    let headers: Headers = from_str(
        r#"[["Headers",1],[2,5,8],[3,4],"content-type","text/plain",[6,7],"x-a","1",[9,10],"x-a","2"]"#,
    )
    .unwrap();
    assert_eq!(headers.get("x-a").as_deref(), Some("1, 2"));
    let error: JsError = from_str(r#"[["Error",1],{"message":2,"stack":-1},"boom"]"#).unwrap();
    assert_eq!(
        (
            error.kind.as_str(),
            error.name.as_str(),
            error.message.as_str()
        ),
        ("Error", "Error", "boom")
    );

    // The same values written by Rust are go-workflow's text.
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Mixed {
        when: Date,
        link: Url,
        n: BigInt,
        bytes: serde_bytes::ByteBuf,
        head: Headers,
        big: u64,
    }
    let go = r#"[{"when":1,"link":3,"n":5,"bytes":7,"head":9,"big":14},["Date",2],"1970-01-01T00:00:01.000Z",["URL",4],"https://example.com/a?b=c#d",["BigInt",6],"1",["Uint8Array",8],"CQ==",["Headers",10],[11],[12,13],"x-id","7",["BigInt",15],"1152921504606846976"]"#;
    let mixed = Mixed {
        when: Date::from_millis(1000),
        link: Url::new("https://example.com/a?b=c#d"),
        n: BigInt::from(1u64),
        bytes: serde_bytes::ByteBuf::from(vec![9]),
        head: [("X-Id", "7")].into_iter().collect(),
        big: 1 << 60,
    };
    assert_eq!(to_string(&mixed).unwrap(), go);
    assert_eq!(from_str::<Mixed>(go).unwrap(), mixed);
}
