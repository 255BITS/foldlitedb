use foldlitedb_portable_engine::{canonical_json, compare_json_keys, Engine};
use serde_json::{json, Value};
use std::cmp::Ordering;

const METRICS: &[u8] = include_bytes!("../../../src/foldlitedb/portable_assets/metrics.wasm");

fn fixture() -> Value {
    serde_json::from_str(include_str!("../../../tests/fixtures/query_keys.json")).unwrap()
}

fn module() -> Vec<u8> {
    let fixture = fixture();
    let bytes = wat::parse_str(fixture["wat"].as_str().unwrap()).unwrap();
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    assert_eq!(
        fixture["hex"], hex,
        "shared browser fixture must match its WAT"
    );
    bytes
}

fn execute(engine: &mut Engine, request: Value) -> Value {
    engine.execute(request).unwrap()
}

fn query_keys(engine: &mut Engine, mut request: Value) -> Value {
    request["op"] = json!("query");
    request["limit"] = json!(1024);
    Value::Array(
        execute(engine, request)["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["key"].clone())
            .collect(),
    )
}

fn ingest_keys(engine: &mut Engine) {
    execute(engine, json!({"op":"ingest","documents":[{"payload":{}}]}));
}

fn engine() -> Engine {
    let mut engine = Engine::open(":memory:", &module()).unwrap();
    ingest_keys(&mut engine);
    engine
}

#[test]
fn reordered_object_members_preserve_identity_replay_and_exact_queries() {
    let original = json!({"a": 10, "b": 0});
    let reordered = json!({"b": 0, "a": 10});
    assert_eq!(canonical_json(&reordered).unwrap(), r#"{"a":10,"b":0}"#);
    assert_eq!(compare_json_keys(&original, &reordered), Ordering::Equal);

    // U+10000 precedes U+E000 in UTF-16 canonical names. Query collation
    // compares U+E000 first, so its value decides the order below.
    let left = json!({"\u{e000}": 1, "\u{10000}": 2});
    let right = json!({"\u{10000}": 1, "\u{e000}": 2});
    assert_eq!(
        canonical_json(&left).unwrap(),
        "{\"\u{10000}\":2,\"\u{e000}\":1}"
    );
    assert_eq!(compare_json_keys(&left, &right), Ordering::Less);

    let mut engine = Engine::open(":memory:", &module()).unwrap();
    let request =
        |key: &Value| json!({"op":"ingest","documents":[{"id":"d","payload":{"nested":[key]}}]});
    assert_eq!(execute(&mut engine, request(&original))["inserted"], 1);
    assert_eq!(execute(&mut engine, request(&reordered))["replayed"], 1);
    for key in [&original, &reordered] {
        assert_eq!(
            query_keys(&mut engine, json!({"key":key})),
            json!([original])
        );
    }
}

#[test]
fn portable_json_collation_uses_types_numbers_compound_keys_and_unicode_scalars() {
    let fixture = fixture();
    let keys = fixture["keys"].as_array().unwrap();
    for (index, left) in keys.iter().enumerate() {
        for (other_index, right) in keys.iter().enumerate() {
            assert_eq!(
                compare_json_keys(left, right),
                index.cmp(&other_index),
                "{left} versus {right}"
            );
        }
    }
    assert_eq!(compare_json_keys(&json!(-0.0), &json!(0)), Ordering::Equal);
    assert_eq!(compare_json_keys(&json!(2.0), &json!(2)), Ordering::Equal);
    assert_eq!(
        compare_json_keys(&json!({"b":2,"a":1}), &json!({"a":1.0,"b":2.0})),
        Ordering::Equal
    );
    assert_eq!(
        compare_json_keys(&json!("\n"), &json!("\"")),
        Ordering::Less
    );
    assert_eq!(
        compare_json_keys(&json!("\""), &json!("\\")),
        Ordering::Less
    );
    let mut engine = engine();
    assert_eq!(query_keys(&mut engine, json!({})), fixture["keys"]);

    // Query presentation order must not alter the established batch sequence
    // allocation or change-feed order, which use canonical group identity.
    let changes = execute(&mut engine, json!({"op":"changes","limit":1024}));
    let actual: Vec<_> = changes["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| canonical_json(&row["key"]).unwrap())
        .collect();
    let mut expected: Vec<_> = keys
        .iter()
        .map(|key| canonical_json(key).unwrap())
        .collect();
    expected.sort();
    assert_eq!(actual, expected);
}

#[test]
fn ranges_distinguish_omitted_and_null_bounds_and_honor_inclusivity() {
    let mut engine = engine();
    for (request, expected) in [
        (json!({"start_key":2,"end_key":10}), json!([2, 10])),
        (
            json!({"start_key":2,"end_key":10,"inclusive_start":false}),
            json!([10]),
        ),
        (
            json!({"start_key":2,"end_key":10,"inclusive_end":false}),
            json!([2]),
        ),
        (json!({"start_key":2,"end_key":2}), json!([2])),
        (
            json!({"start_key":2,"end_key":2,"inclusive_start":false}),
            json!([]),
        ),
        (
            json!({"start_key":2,"end_key":2,"inclusive_end":false}),
            json!([]),
        ),
        (json!({"start_key":10,"end_key":2}), json!([])),
        (json!({"end_key":null}), json!([null])),
        (json!({"end_key":null,"inclusive_end":false}), json!([])),
        (
            json!({"start_key":null,"end_key":true,"inclusive_start":false}),
            json!([false, true]),
        ),
        (json!({"key":null}), json!([null])),
        (json!({"key":2.0}), json!([2])),
        (json!({"key":{"a":2.0}}), json!([{"a":2}])),
        (
            json!({"start_key":["sales","alice"],"end_key":["sales","bob"]}),
            json!([
                ["sales", "alice"],
                ["sales", "alice", 2],
                ["sales", "alice", 10]
            ]),
        ),
    ] {
        assert_eq!(
            query_keys(&mut engine, request.clone()),
            expected,
            "{request}"
        );
    }
}

#[test]
fn prefixes_are_explicit_type_specific_and_structural() {
    let mut engine = engine();
    for (request, expected) in [
        (json!({"prefix":"ali"}), json!(["alice", "alice/one"])),
        (json!({"prefix":"\u{10ffff}"}), json!(["\u{10ffff}"])),
        (json!({"prefix":"missing"}), json!([])),
        (
            json!({"prefix":["sales","alice"]}),
            json!([
                ["sales", "alice"],
                ["sales", "alice", 2],
                ["sales", "alice", 10]
            ]),
        ),
        (json!({"prefix":["sal"]}), json!([])),
        (json!({"prefix":[0.0]}), json!([[0]])),
        (json!({"prefix":[[0.0]]}), json!([[[0]], [[0], 1]])),
    ] {
        assert_eq!(
            query_keys(&mut engine, request.clone()),
            expected,
            "{request}"
        );
    }
    let fixture = fixture();
    for (prefix, matching_type) in [(json!(""), "string"), (json!([]), "array")] {
        let expected: Vec<_> = fixture["keys"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|key| {
                if matching_type == "string" {
                    key.is_string()
                } else {
                    key.is_array()
                }
            })
            .cloned()
            .collect();
        assert_eq!(
            query_keys(&mut engine, json!({"prefix":prefix})),
            json!(expected)
        );
    }
}

#[test]
fn invalid_selectors_and_continuations_fail_explicitly() {
    let mut engine = engine();
    for selector in [
        json!({"key":null,"start_key":null}),
        json!({"key":2,"prefix":[]}),
        json!({"start_key":2,"prefix":[]}),
        json!({"end_key":null,"prefix":""}),
        json!({"prefix":null}),
        json!({"prefix":2}),
        json!({"prefix":false}),
        json!({"prefix":{}}),
        json!({"inclusive_start":1}),
        json!({"inclusive_end":null}),
        json!({"inclusive_start":"true"}),
    ] {
        let mut request = selector.clone();
        request["op"] = json!("query");
        assert!(engine.execute(request).is_err(), "accepted {selector}");
    }
    let first = execute(
        &mut engine,
        json!({"op":"query","start_key":2,"end_key":10,"limit":1}),
    );
    let mut request = json!({"op":"query","start_key":2,"end_key":10,
                             "cursor":first["cursor"],"after":first["after"]});
    request["end_key"] = json!(11);
    assert!(engine
        .execute(request)
        .unwrap_err()
        .contains("different query selector"));
    let mut token: Value = serde_json::from_str(first["after"].as_str().unwrap()).unwrap();
    for forged in ["2.0", "not json", "11"] {
        token[3] = json!(forged);
        assert!(engine
            .execute(json!({"op":"query","start_key":2,"end_key":10,
            "cursor":first["cursor"],"after":token.to_string()}))
            .is_err());
    }
    for invalid in [
        json!(17),
        json!("not json"),
        json!(json!([first["cursor"], "2"]).to_string()),
    ] {
        assert!(engine
            .execute(json!({"op":"query","after":invalid}))
            .is_err());
    }
    // Page-size changes preserve the same selection and snapshot.
    let next = execute(
        &mut engine,
        json!({"op":"query","start_key":2,"end_key":10,
        "cursor":first["cursor"],"after":first["after"],"limit":25}),
    );
    assert_eq!(next["rows"][0]["key"], 10);
    assert_eq!(next["complete"], true);
}

#[test]
fn range_pages_pin_a_snapshot_while_ingestion_continues() {
    let mut engine = Engine::open(":memory:", METRICS).unwrap();
    execute(
        &mut engine,
        json!({"op":"ingest","documents":[
            {"payload":{"metric":"alice/01","value":1}},
            {"payload":{"metric":"alice/03","value":3}},
            {"payload":{"metric":"bob/01","value":100}}
        ]}),
    );
    let first = execute(
        &mut engine,
        json!({"op":"query","prefix":"alice/","limit":1}),
    );
    execute(
        &mut engine,
        json!({"op":"ingest","documents":[
            {"payload":{"metric":"alice/02","value":2}},
            {"payload":{"metric":"alice/03","value":30}}
        ]}),
    );
    let second = execute(
        &mut engine,
        json!({"op":"query","prefix":"alice/",
        "cursor":first["cursor"],"after":first["after"],"limit":1}),
    );
    assert_eq!(first["rows"][0]["key"], "alice/01");
    assert_eq!(second["rows"][0]["key"], "alice/03");
    assert_eq!(second["rows"][0]["result"]["sum"], 3);
    assert_eq!(second["complete"], true);
    assert!(engine
        .execute(json!({"op":"query","prefix":"alice/","after":first["after"]}))
        .is_err());
    let current = execute(&mut engine, json!({"op":"query","prefix":"alice/"}));
    assert_eq!(current["rows"].as_array().unwrap().len(), 3);
    assert_eq!(current["rows"][2]["result"]["sum"], 33);
}

#[test]
fn derived_query_index_and_continuations_survive_valid_checkpoint_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("keys.fold");
    let module = module();
    let mut engine = Engine::open(path.to_str().unwrap(), &module).unwrap();
    ingest_keys(&mut engine);
    let first = execute(
        &mut engine,
        json!({"op":"query","start_key":2,"end_key":10,"limit":1}),
    );
    let checkpoint = execute(&mut engine, json!({"op":"filtered_changes","key":2}));
    let resume = json!({"op":"filtered_changes","key":2,"since":checkpoint["cursor"]});
    let log = std::fs::read(&path).unwrap();
    drop(engine);
    let mut reopened = Engine::open(path.to_str().unwrap(), &module).unwrap();
    assert_eq!(
        execute(&mut reopened, json!({"op":"stats"}))["cache"]["status"],
        "loaded"
    );
    assert_eq!(query_keys(&mut reopened, json!({})), fixture()["keys"]);
    let second = execute(
        &mut reopened,
        json!({"op":"query","start_key":2,"end_key":10,
        "cursor":first["cursor"],"after":first["after"],"limit":1}),
    );
    assert_eq!(second["rows"][0]["key"], 10);
    assert_eq!(second["complete"], true);
    assert_eq!(execute(&mut reopened, resume.clone())["rows"], json!([]));
    assert_eq!(std::fs::read(&path).unwrap(), log);
    drop(reopened);
    std::fs::remove_file(path.with_file_name("keys.fold.cache")).unwrap();
    let mut rebuilt = Engine::open(path.to_str().unwrap(), &module).unwrap();
    assert_eq!(query_keys(&mut rebuilt, json!({})), fixture()["keys"]);
    assert!(rebuilt.execute(resume).unwrap_err().contains("generation"));
    assert!(rebuilt
        .execute(json!({"op":"query","start_key":2,"end_key":10,
        "cursor":first["cursor"],"after":first["after"]}))
        .is_err());
}

#[test]
fn filtered_changes_apply_query_collation_in_original_sequence_order() {
    let mut engine = engine();
    ingest_keys(&mut engine);
    let changes = execute(&mut engine, json!({"op":"changes","limit":1024}));
    for mut selector in [
        json!({"key":null}),
        json!({"key":2.0}),
        json!({"key":{"a":2.0}}),
        json!({"prefix":"ali"}),
        json!({"prefix":["sales","alice"]}),
        json!({"prefix":[[0.0]]}),
        json!({"start_key":null,"end_key":true,"inclusive_start":false}),
        json!({"end_key":null}),
        json!({"start_key":10,"end_key":2}),
        json!({"start_key":["sales"],"end_key":["sales","alice",10],"inclusive_end":false}),
    ] {
        let selected = query_keys(&mut engine, selector.clone());
        let expected: Vec<_> = changes["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| selected.as_array().unwrap().contains(&row["key"]))
            .collect();
        selector["op"] = json!("filtered_changes");
        let page = execute(&mut engine, selector.clone());
        assert_eq!(page["rows"], json!(expected), "{selector}");
        assert_eq!(page["complete"], true);
    }
}

#[test]
fn filtered_changes_bound_scans_advance_empty_pages_and_seek_exact_keys() {
    let mut engine = Engine::open(":memory:", METRICS).unwrap();
    let snapshot = execute(&mut engine, json!({"op":"query"}));
    let batch = json!({"op":"ingest","documents":[
        {"payload":{"metric":"a","value":1}},
        {"payload":{"metric":"b","value":2}},
        {"payload":{"metric":"c","value":3}}
    ]});
    execute(&mut engine, batch.clone());
    let mut selected = json!({"op":"filtered_changes","prefix":"c","scan_limit":1,
                              "since":snapshot["cursor"]});
    for _ in 0..2 {
        let empty = execute(&mut engine, selected.clone());
        assert_eq!(empty["scanned"], 1);
        assert_eq!(empty["rows"], json!([]));
        assert_eq!(empty["complete"], false);
        assert_ne!(empty["cursor"], selected["since"]);
        selected["since"] = empty["cursor"].clone();
    }
    // Changes follow live commits, including those made between pages.
    execute(&mut engine, batch);
    selected["scan_limit"] = json!(1024);
    selected["limit"] = json!(1);
    let first = execute(&mut engine, selected.clone());
    assert_eq!(first["rows"][0]["result"]["sum"], 3);
    assert_eq!(first["scanned"], 1);
    assert_eq!(first["complete"], false);
    selected["since"] = first["cursor"].clone();
    let second = execute(&mut engine, selected.clone());
    assert_eq!(second["rows"][0]["result"]["sum"], 6);
    assert_eq!(second["scanned"], 3);
    assert_eq!(second["complete"], true);
    // A per-key seek skips unrelated versions even with a one-version budget.
    let partial = execute(&mut engine, json!({"op":"changes","limit":1}));
    let exact = execute(
        &mut engine,
        json!({"op":"filtered_changes","key":"c",
                                           "since":partial["cursor"],"scan_limit":1}),
    );
    assert_eq!(exact["rows"], first["rows"]);
    assert_eq!(exact["scanned"], 1);
    assert_eq!(exact["complete"], false);
    let missing = execute(
        &mut engine,
        json!({"op":"filtered_changes","key":"missing"}),
    );
    assert_eq!(missing["scanned"], 0);
    assert_eq!(missing["complete"], true);

    // Even non-emitting documents advance a completed poll's high-water mark.
    execute(
        &mut engine,
        json!({"op":"ingest","documents":[{"source":"_internal","payload":{}}]}),
    );
    selected["since"] = second["cursor"].clone();
    let empty = execute(&mut engine, selected.clone());
    assert_eq!(empty["complete"], true);
    assert_eq!(empty["scanned"], 0);
    assert_ne!(empty["cursor"], selected["since"]);
    selected["since"] = empty["cursor"].clone();
    assert_eq!(execute(&mut engine, selected), empty);
}

#[test]
fn change_requests_reject_ignored_selectors_and_incompatible_tokens() {
    let mut engine = engine();
    for option in [
        "key",
        "prefix",
        "start_key",
        "end_key",
        "inclusive_end",
        "scan_limit",
        "filter",
    ] {
        assert!(
            engine.execute(json!({"op":"changes",option:null})).is_err(),
            "{option}"
        );
    }
    for options in [
        json!({}),
        json!({"inclusive_end":true}),
        json!({"key":null,"prefix":""}),
        json!({"key":1,"typo":2}),
        json!({"prefix":null}),
        json!({"end_key":null,"inclusive_end":1}),
        json!({"key":1,"scan_limit":0}),
        json!({"key":1,"scan_limit":1025}),
        json!({"key":1,"scan_limit":false}),
        json!({"key":1,"since":"["}),
    ] {
        let mut request = options.clone();
        request["op"] = json!("filtered_changes");
        assert!(engine.execute(request).is_err(), "{options}");
    }
    let first = execute(
        &mut engine,
        json!({"op":"filtered_changes","start_key":2,"limit":1}),
    );
    for mut request in [
        json!({"op":"filtered_changes","start_key":2,"inclusive_start":false}),
        json!({"op":"filtered_changes","start_key":3}),
        json!({"op":"filtered_changes","prefix":"x"}),
        json!({"op":"changes"}),
    ] {
        request["since"] = first["cursor"].clone();
        assert!(engine.execute(request).is_err());
    }
    assert!(engine
        .execute(json!({"op":"query","cursor":first["cursor"]}))
        .is_err());
    let last = execute(
        &mut engine,
        json!({"op":"filtered_changes","start_key":2.0,
                                      "inclusive_start":true,"since":first["cursor"]}),
    );
    assert_eq!(last["complete"], true);
    assert!(engine
        .execute(json!({"op":"filtered_changes","start_key":3,
                                        "since":last["cursor"]}))
        .is_err());
}

#[test]
fn change_cursor_size_does_not_grow_with_the_selector() {
    let mut engine = engine();
    let prefix = "private".repeat(1024);
    let mut request = json!({"op":"filtered_changes","prefix":prefix});
    let page = execute(&mut engine, request.clone());
    let token = page["cursor"].as_str().unwrap();
    assert!(token.len() < 256);
    assert!(!token.contains("private"));
    request["since"] = page["cursor"].clone();
    assert_eq!(execute(&mut engine, request)["cursor"], page["cursor"]);
}
