use foldlitedb_portable_engine::{canonical_json, Engine};
use serde_json::{json, Value};

const METRICS: &[u8] = include_bytes!("../../../src/foldlitedb/portable_assets/metrics.wasm");
const CATALOGUE: &[u8] = include_bytes!("../../../src/foldlitedb/portable_assets/catalogue.wasm");

fn execute(engine: &mut Engine, request: Value) -> Value {
    engine.execute(request).unwrap()
}
fn insert(engine: &mut Engine, metric: &str, value: f64) -> Value {
    execute(
        engine,
        json!({"op":"ingest","documents":[{"payload":{"metric":metric,"value":value}}]}),
    )
}

#[test]
fn actual_assemblyscript_metrics_survive_reopen_and_replay() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("metrics.db");
    let mut engine = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    let response = execute(
        &mut engine,
        json!({"op":"ingest","documents":[
            {"id":"one","source":"sensor","position":0,"payload":{"metric":"temperature","value":12}},
            {"id":"two","source":"sensor","position":1,"payload":{"metric":"temperature","value":18}},
            {"payload":{"metric":"humidity","value":25}},
            {"payload":{"ignored":true}}
        ]}),
    );
    assert_eq!(response["inserted"], 4);
    let stats = execute(&mut engine, json!({"op":"stats"}));
    assert_eq!(stats["checkpoints"], json!({"default":1,"sensor":1}));
    let snapshot = execute(&mut engine, json!({"op":"query"}));
    assert_eq!(
        snapshot["rows"][1]["result"],
        json!({"count":2,"sum":30,"mean":15,"min":12,"max":18})
    );
    assert_eq!(snapshot["rows"][0]["key"], "humidity");
    drop(engine);
    let mut engine = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    assert_eq!(execute(&mut engine, json!({"op":"query"})), snapshot);
    let replay = execute(
        &mut engine,
        json!({"op":"ingest","documents":[
            {"id":"one","source":"sensor","payload":{"value":12.0,"metric":"temperature"}},
            {"source":"sensor","position":1,"payload":{"value":18,"metric":"temperature"}}
        ]}),
    );
    assert_eq!(replay["replayed"], 2);
    assert_eq!(replay["inserted"], 0);
    assert_eq!(replay["documents"][1]["id"], "two");
    let reopened = execute(&mut engine, json!({"op":"stats"}));
    for field in ["documents", "sequence", "checkpoints", "cursor"] {
        assert_eq!(reopened[field], stats[field]);
    }
    assert_eq!(reopened["cache"]["status"], "loaded");
    assert_eq!(reopened["replay_batches"], 0);
}

#[test]
fn snapshots_changes_and_document_exports_are_continuous() {
    let mut engine = Engine::open(":memory:", METRICS).unwrap();
    for key in ["alpha", "beta", "gamma"] {
        insert(&mut engine, key, 1.0);
    }
    let first = execute(&mut engine, json!({"op":"query","limit":1}));
    assert_eq!(first["rows"][0]["key"], "alpha");
    assert_eq!(first["complete"], false);
    insert(&mut engine, "beta", 5.0);
    insert(&mut engine, "delta", 8.0);
    let second = execute(
        &mut engine,
        json!({"op":"query","cursor":first["cursor"],"after":first["after"],"limit":1}),
    );
    assert_eq!(second["rows"][0]["key"], "beta");
    assert_eq!(second["rows"][0]["result"]["sum"], 1);
    let third = execute(
        &mut engine,
        json!({"op":"query","cursor":second["cursor"],"after":second["after"],"limit":1}),
    );
    assert_eq!(third["rows"][0]["key"], "gamma");
    assert_eq!(third["complete"], true);
    let changes = execute(
        &mut engine,
        json!({"op":"changes","since":first["cursor"],"limit":1}),
    );
    assert_eq!(changes["rows"][0]["key"], "beta");
    assert_eq!(changes["rows"][0]["result"]["sum"], 6);
    assert_eq!(changes["complete"], false);
    let rest = execute(
        &mut engine,
        json!({"op":"changes","since":changes["cursor"],"limit":1}),
    );
    assert_eq!(rest["rows"][0]["key"], "delta");
    assert_eq!(rest["complete"], true);
    assert_eq!(
        execute(&mut engine, json!({"op":"changes","since":rest["cursor"]}))["rows"],
        json!([])
    );
    let export = execute(
        &mut engine,
        json!({"op":"documents","limit":2,"cursor":first["cursor"]}),
    );
    assert_eq!(export["documents"].as_array().unwrap().len(), 2);
    let next = execute(
        &mut engine,
        json!({"op":"documents","limit":2,"cursor":export["cursor"],"after":export["after"]}),
    );
    assert_eq!(next["documents"].as_array().unwrap().len(), 1);
    assert_eq!(next["complete"], true);
    assert!(engine
        .execute(json!({"op":"query","after":first["after"]}))
        .is_err());
    let mut another = Engine::open(":memory:", METRICS).unwrap();
    assert!(another
        .execute(json!({"op":"query","cursor":first["cursor"]}))
        .is_err());
}

#[test]
fn change_positions_inside_a_batch_are_only_valid_for_changes() {
    let mut engine = Engine::open(":memory:", METRICS).unwrap();
    let empty = engine.current_cursor().unwrap();
    let first = execute(
        &mut engine,
        json!({"op":"ingest","documents":[
            {"payload":{"metric":"a","value":1}},
            {"payload":{"metric":"b","value":2}}
        ]}),
    );
    let page = execute(&mut engine, json!({"op":"changes","since":0,"limit":1}));
    assert_eq!(page["complete"], false);
    assert_eq!(page["rows"][0]["key"], "a");
    for op in ["query", "documents", "document_batches"] {
        let err = engine
            .execute(json!({"op":op,"cursor":page["cursor"]}))
            .unwrap_err();
        assert!(err.contains("committed batch boundary"), "{op}: {err}");
    }
    let rest = execute(&mut engine, json!({"op":"changes","since":page["cursor"]}));
    assert_eq!(rest["rows"][0]["key"], "b");
    assert_eq!(rest["cursor"], first["cursor"]);
    insert(&mut engine, "c", 3.0);
    assert_eq!(
        execute(&mut engine, json!({"op":"query","cursor":empty}))["rows"],
        json!([])
    );
    let snapshot = execute(&mut engine, json!({"op":"query","cursor":rest["cursor"]}));
    assert_eq!(snapshot["rows"].as_array().unwrap().len(), 2);
}

#[test]
fn callback_coverage_finds_the_next_batch_up_to_a_historical_snapshot() {
    let mut engine = Engine::open(":memory:", METRICS).unwrap();
    let mut cursors = vec![engine.current_cursor().unwrap()];
    for i in 0..128 {
        execute(
            &mut engine,
            json!({"op":"ingest","documents":[
                {"source":"_meta","payload":i}, {"source":"_meta","payload":i}
            ]}),
        );
        cursors.push(engine.current_cursor().unwrap());
    }
    for end in [0, 1, 63, 127, 128] {
        for start in 0..=end {
            let page = execute(
                &mut engine,
                json!({"op":"document_batches","since":2*start,"cursor":cursors[end]}),
            );
            let next = end.min(start + 1);
            assert_eq!(page["sequence"], 2 * next);
            assert_eq!(page["complete"], next == end);
            if start == end {
                assert_eq!(page["documents"], json!([]));
            } else {
                assert_eq!(page["documents"][0]["payload"], start);
                assert_eq!(page["documents"][1]["payload"], start);
            }
        }
    }
    // Coverage must be an exact boundary at or before the pinned snapshot.
    for since in [1, 127, 130] {
        assert!(engine
            .execute(json!({"op":"document_batches","since":since,"cursor":cursors[64]}))
            .unwrap_err()
            .contains("Callback coverage"));
    }
}

#[test]
fn conflicts_roll_back_documents_checkpoints_and_view_changes() {
    let mut engine = Engine::open(":memory:", METRICS).unwrap();
    execute(
        &mut engine,
        json!({"op":"ingest","documents":[{"id":"existing","source":"s","position":0,"payload":{"metric":"a","value":1}}]}),
    );
    let before = execute(&mut engine, json!({"op":"stats"}));
    assert!(engine
        .execute(json!({"op":"ingest","documents":[
            {"id":"tentative","source":"s","position":1,"payload":{"metric":"a","value":2}},
            {"id":"existing","source":"s","payload":{"metric":"a","value":999}}
        ]}))
        .is_err());
    assert_eq!(execute(&mut engine, json!({"op":"stats"})), before);
    assert_eq!(
        execute(&mut engine, json!({"op":"query"}))["rows"][0]["result"]["sum"],
        1
    );
    assert_eq!(
        execute(&mut engine, json!({"op":"documents"}))["documents"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert!(engine
        .execute(json!({"op":"ingest","documents":[{"payload":{},"position":9007199254740992u64}]}))
        .is_err());
}

#[test]
fn exclusive_owner_prevents_lost_updates_and_can_be_reopened() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("metrics.db");
    let mut first = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    insert(&mut first, "same", 2.0);
    assert!(Engine::open(path.to_str().unwrap(), METRICS)
        .err()
        .unwrap()
        .contains("already open"));
    drop(first);
    let mut second = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    insert(&mut second, "same", 3.0);
    drop(second);
    let mut first = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    insert(&mut first, "same", 4.0);
    assert_eq!(
        execute(&mut first, json!({"op":"query"}))["rows"][0]["result"]["sum"],
        9
    );
    assert_eq!(execute(&mut first, json!({"op":"stats"}))["documents"], 3);
}

#[test]
fn ordered_structured_catalogue_uses_the_same_native_runtime() {
    let mut engine = Engine::open(":memory:", CATALOGUE).unwrap();
    execute(
        &mut engine,
        json!({"op":"ingest","documents":[
            {"payload":{"category":"books","id":"a","title":"Original"}},
            {"payload":{"category":"books","id":"b","title":"Second"}},
            {"payload":{"category":"books","id":"a","title":"Revised"}}
        ]}),
    );
    execute(
        &mut engine,
        json!({"op":"ingest","documents":[{"payload":{"category":"books","id":"b","title":"Second","deleted":true}}]}),
    );
    let query = execute(&mut engine, json!({"op":"query","key":"books"}));
    assert_eq!(
        query["rows"][0]["result"],
        json!({"count":1,"items":{"a":"Revised"}})
    );
}

#[test]
fn canonical_keys_match_javascript_numbers_and_utf16_object_order() {
    assert_eq!(
        canonical_json(&json!({"z":1.0,"a":-0.0,"b":[1e-7,1e21,1e20]})).unwrap(),
        "{\"a\":0,\"b\":[1e-7,1e+21,100000000000000000000],\"z\":1}"
    );
    assert_eq!(
        canonical_json(&json!({"\u{e000}":1,"\u{10000}":2})).unwrap(),
        "{\"𐀀\":2,\"\":1}"
    );
}

fn failing_module(loop_forever: bool) -> Vec<u8> {
    let descriptor =
        r#"{"ok":{"abi":1,"name":"test","version":"1","state_version":"1","mergeable":false}}"#;
    let escaped: String = descriptor
        .bytes()
        .map(|byte| format!("\\{byte:02x}"))
        .collect();
    let failure = if loop_forever {
        "(loop $forever (br $forever)) (i32.const 0)"
    } else {
        "unreachable"
    };
    wat::parse_str(format!(
        r#"(module
        (memory (export "memory") 10 256)
        (data (i32.const 300000) "{escaped}")
        (func (export "abi_version") (result i32) i32.const 1)
        (func (export "input_ptr") (result i32) i32.const 0)
        (func (export "input_capacity") (result i32) i32.const 262144)
        (func (export "output_ptr") (result i32) i32.const 300000)
        (func (export "execute") (param i32) (result i32)
          (if (result i32) (i32.eq (i32.load8_u (i32.const 7)) (i32.const 100))
              (then (i32.const {length})) (else {failure}))))"#,
        length = descriptor.len()
    ))
    .unwrap()
}

#[test]
fn wasm_traps_and_fuel_exhaustion_are_atomic_and_do_not_hang() {
    for looping in [false, true] {
        let mut engine = Engine::open(":memory:", &failing_module(looping)).unwrap();
        let error = engine
            .execute(json!({"op":"ingest","documents":[{"payload":{"anything":true}}]}))
            .unwrap_err();
        assert!(error.contains("Wasm execution failed"), "{error}");
        assert_eq!(execute(&mut engine, json!({"op":"stats"}))["documents"], 0);
        assert_eq!(execute(&mut engine, json!({"op":"stats"}))["sequence"], 0);
    }
    let imports = wat::parse_str(
        "(module (import \"env\" \"f\" (func)) (memory (export \"memory\") 10 256))",
    )
    .unwrap();
    assert!(Engine::open(":memory:", &imports)
        .err()
        .unwrap()
        .contains("must not import"));
    let unbounded = wat::parse_str("(module (memory (export \"memory\") 10))").unwrap();
    assert!(Engine::open(":memory:", &unbounded)
        .err()
        .unwrap()
        .contains("16 MiB"));
}

#[test]
fn document_ids_are_source_scoped_and_retries_preserve_identity() {
    let mut engine = Engine::open(":memory:", METRICS).unwrap();
    execute(
        &mut engine,
        json!({"op":"ingest","documents":[
            {"id":"same","source":"a","position":3,"payload":{"metric":"x","value":1}},
            {"id":"same","source":"b","position":7,"payload":{"metric":"x","value":2}}
        ]}),
    );
    let replay = execute(
        &mut engine,
        json!({"op":"ingest","documents":[
            {"id":"same","source":"a","payload":{"metric":"x","value":1}},
            {"id":"same","source":"b","payload":{"metric":"x","value":2}}
        ]}),
    );
    assert_eq!(replay["replayed"], 2);
    assert_eq!(replay["documents"][0]["position"], 3);
    assert_eq!(replay["documents"][1]["position"], 7);
    assert!(engine
        .execute(json!({"op":"ingest","documents":[
            {"id":"same","source":"a","position":4,"payload":{"metric":"x","value":1}}
        ]}))
        .is_err());
    assert_eq!(execute(&mut engine, json!({"op":"stats"}))["documents"], 2);
}

fn static_response_module(response: Value) -> Vec<u8> {
    let text = response.to_string();
    let escaped: String = text.bytes().map(|byte| format!("\\{byte:02x}")).collect();
    wat::parse_str(format!(
        r#"(module
        (memory (export "memory") 10 256)
        (data (i32.const 300000) "{escaped}")
        (func (export "abi_version") (result i32) i32.const 1)
        (func (export "input_ptr") (result i32) i32.const 0)
        (func (export "input_capacity") (result i32) i32.const 262144)
        (func (export "output_ptr") (result i32) i32.const 300000)
        (func (export "execute") (param i32) (result i32) i32.const {length}))"#,
        length = text.len()
    ))
    .unwrap()
}

#[test]
fn malformed_descriptors_and_ambiguous_envelopes_are_rejected() {
    let valid = json!({"abi":1,"name":"valid","version":"1","state_version":"1","mergeable":false});
    for field in ["name", "version", "state_version"] {
        let mut descriptor = valid.clone();
        descriptor[field] = json!("");
        assert!(Engine::open(
            ":memory:",
            &static_response_module(json!({"ok":descriptor}))
        )
        .err()
        .unwrap()
        .contains("descriptor"));
    }
    let mut invalid = valid.clone();
    invalid["mergeable"] = json!("true");
    assert!(
        Engine::open(":memory:", &static_response_module(json!({"ok":invalid})))
            .err()
            .unwrap()
            .contains("descriptor")
    );
    assert!(Engine::open(
        ":memory:",
        &static_response_module(json!({"ok":valid,"error":"ambiguous"}))
    )
    .err()
    .unwrap()
    .contains("exactly one"));
    assert!(
        Engine::open(":memory:", &static_response_module(json!({"error":42})))
            .err()
            .unwrap()
            .contains("string")
    );
    assert!(Engine::open(":memory:", b"(module)").is_err());
}

#[test]
fn browser_number_spellings_are_normalized_for_mapping_export_and_replay() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("large-numbers.db");
    let mut engine = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    // JSON.stringify(1e18 + 128) emits 1000000000000000100, whose integer value
    // differs from the represented double. As in the Python host, an integer
    // literal must be exact; importers parse browser numbers as doubles first.
    for literal in ["1000000000000000100", "9007199254740993"] {
        let wire = format!(
            r#"{{"op":"ingest","documents":[{{"id":"large","payload":{{"metric":"x","value":{literal}}}}}]}}"#
        );
        let error = engine
            .execute(serde_json::from_str(&wire).unwrap())
            .unwrap_err();
        assert!(
            error.contains(literal) && error.contains("IEEE-754"),
            "{error}"
        );
    }
    assert_eq!(execute(&mut engine, json!({"op":"stats"}))["documents"], 0);
    let wire = r#"{"op":"ingest","documents":[{"id":"large","payload":{"metric":"x","value":1.0000000000000001e18,"nested":[9007199254740992,9007199254740994]}}]}"#;
    let inserted = execute(&mut engine, serde_json::from_str(wire).unwrap());
    let payload = inserted["documents"][0]["payload"].clone();
    let expected = 1e18_f64 + 128.0;
    assert_eq!(payload["value"].as_f64(), Some(expected));
    assert!(payload["value"].is_f64());
    assert_eq!(payload["nested"][0].as_f64(), Some(9_007_199_254_740_992.0));
    assert_eq!(payload["nested"][1].as_f64(), Some(9_007_199_254_740_994.0));
    // The AssemblyScript reducer spells its double sum as 1000000000000000100;
    // that guest spelling denotes the double and is accepted.
    let rows = execute(&mut engine, json!({"op":"query"}));
    assert_eq!(rows["rows"][0]["result"]["sum"].as_f64(), Some(expected));
    let exported = execute(&mut engine, json!({"op":"documents"}));
    assert_eq!(payload, exported["documents"][0]["payload"]);
    let replay = execute(&mut engine, serde_json::from_str(wire).unwrap());
    assert_eq!(replay["replayed"], 1);
    let replay = execute(
        &mut engine,
        json!({"op":"ingest","documents":[{"id":"large","payload":payload}]}),
    );
    assert_eq!(replay["replayed"], 1);
    // Replies use a float/exponent representation, retaining double semantics
    // for clients such as Python whose JSON integer parser is arbitrary precision.
    let reply = serde_json::to_string(&exported).unwrap();
    // serde_json 1.0.157 writes an explicit plus for positive exponents.
    // Either spelling must round-trip as the same double, never an integer.
    assert!(
        reply.contains("1.0000000000000001e+18") || reply.contains("1.0000000000000001e18"),
        "{reply}"
    );
    let decoded: Value = serde_json::from_str(&reply).unwrap();
    let value = &decoded["documents"][0]["payload"]["value"];
    assert!(value.is_f64());
    assert_eq!(value.as_f64(), Some(expected));
    drop(engine);
    let mut reopened = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    assert_eq!(execute(&mut reopened, json!({"op":"documents"})), exported);
    drop(reopened);
    fs_remove_cache(&path);
    let mut rebuilt = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    // A rebuilt cache is a new generation; documents and results still agree.
    assert_eq!(
        execute(&mut rebuilt, json!({"op":"documents"}))["documents"],
        exported["documents"]
    );
    assert_eq!(
        execute(&mut rebuilt, json!({"op":"query"}))["rows"],
        rows["rows"]
    );
}

fn fs_remove_cache(path: &std::path::Path) {
    let mut cache = path.as_os_str().to_owned();
    cache.push(".cache");
    std::fs::remove_file(cache).unwrap();
}

#[test]
fn payload_integers_must_be_exact_doubles_matching_the_python_rule() {
    // Python: int(float(n)) == n. Boundaries around 2^53 and the 64-bit range.
    let accepted: Vec<Value> = vec![
        json!(9_007_199_254_740_991_u64),
        json!(-9_007_199_254_740_991_i64),
        json!(9_007_199_254_740_992_u64),
        json!(-9_007_199_254_740_992_i64),
        json!(9_007_199_254_740_994_u64),
        json!(-9_007_199_254_740_994_i64),
        json!(i64::MIN),
        json!(1_u64 << 63),
        json!(0),
        json!(9_007_199_254_740_993.0_f64),
    ];
    let rejected: Vec<Value> = vec![
        json!(9_007_199_254_740_993_u64),
        json!(-9_007_199_254_740_993_i64),
        json!(u64::MAX),
        json!(i64::MAX),
        json!(i64::MIN + 1),
    ];
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("exact.db");
    let mut engine = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    for (index, value) in rejected.iter().enumerate() {
        let log = std::fs::read(&path).unwrap();
        for payload in [
            json!({"metric":"x","value":value}),
            json!({"metric":"x","value":1,"nested":{"deep":[value]}}),
        ] {
            let error = engine
                .execute(json!({"op":"ingest","documents":[
                    {"id":format!("ok-{index}"),"payload":{"metric":"y","value":1}},
                    {"id":format!("bad-{index}"),"payload":payload}
                ]}))
                .unwrap_err();
            assert!(
                error.contains(&value.to_string()) && error.contains("exactly representable"),
                "{error}"
            );
            let error = engine
                .execute(json!({"op":"preview","payload":payload}))
                .unwrap_err();
            assert!(error.contains(&value.to_string()), "{error}");
        }
        let error = engine
            .execute(json!({"op":"query","key":value}))
            .unwrap_err();
        assert!(error.contains(&value.to_string()), "{error}");
        // Validation precedes the durable append: no batch prefix is written.
        assert_eq!(std::fs::read(&path).unwrap(), log);
        assert_eq!(execute(&mut engine, json!({"op":"stats"}))["documents"], 0);
    }
    let documents: Vec<Value> = accepted
        .iter()
        .enumerate()
        .map(
            |(index, value)| json!({"id":index.to_string(),"payload":{"metric":"n","value":value}}),
        )
        .collect();
    let inserted = execute(&mut engine, json!({"op":"ingest","documents":documents}));
    assert_eq!(inserted["inserted"], accepted.len());
    for (document, value) in inserted["documents"]
        .as_array()
        .unwrap()
        .iter()
        .zip(&accepted)
    {
        assert_eq!(document["payload"]["value"].as_f64(), value.as_f64());
    }
    let exported = execute(&mut engine, json!({"op":"documents"}));
    let result = execute(&mut engine, json!({"op":"query"}))["rows"].clone();
    drop(engine);
    let mut reopened = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    assert_eq!(execute(&mut reopened, json!({"op":"documents"})), exported);
    let rebuilt = execute(&mut reopened, json!({"op":"rebuild"}));
    assert_eq!(rebuilt["documents"], accepted.len());
    assert_eq!(
        execute(&mut reopened, json!({"op":"query"}))["rows"],
        result
    );
}

#[test]
fn finite_float_bits_survive_json_parsing_mapping_storage_and_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("precise-floats.db");
    let mut engine = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    let decimals = ["-9.281557522556183e-188", "-1.7486753975874687e180"];
    for (index, decimal) in decimals.iter().enumerate() {
        let wire = format!(
            r#"{{"op":"ingest","documents":[{{"id":"{index}","payload":{{"metric":"m{index}","value":{decimal}}}}}]}}"#
        );
        let inserted = execute(&mut engine, serde_json::from_str(&wire).unwrap());
        let expected = decimal.parse::<f64>().unwrap().to_bits();
        let payload = &inserted["documents"][0]["payload"];
        assert_eq!(payload["value"].as_f64().unwrap().to_bits(), expected);
        // Both parsing the request and encoding the normalized payload for Wasm
        // must preserve the original binary double.
        let row = execute(&mut engine, json!({"op":"query","key":format!("m{index}")}));
        assert_eq!(
            row["rows"][0]["result"]["sum"].as_f64().unwrap().to_bits(),
            expected
        );
    }
    drop(engine);
    let mut reopened = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    let exported = execute(&mut reopened, json!({"op":"documents"}));
    for (index, decimal) in decimals.iter().enumerate() {
        let expected = decimal.parse::<f64>().unwrap().to_bits();
        assert_eq!(
            exported["documents"][index]["payload"]["value"]
                .as_f64()
                .unwrap()
                .to_bits(),
            expected
        );
        let response = serde_json::to_string(&exported["documents"][index]["payload"]).unwrap();
        let reparsed: Value = serde_json::from_str(&response).unwrap();
        assert_eq!(reparsed["value"].as_f64().unwrap().to_bits(), expected);
    }
}

#[test]
fn advertised_batch_limit_processes_1024_normal_documents() {
    let mut engine = Engine::open(":memory:", METRICS).unwrap();
    let documents: Vec<_> = (0..1024)
        .map(|value| json!({"payload":{"metric":"x","value":value}}))
        .collect();
    let ingested = execute(&mut engine, json!({"op":"ingest","documents":documents}));
    assert_eq!(ingested["inserted"], 1024);
    let rows = execute(&mut engine, json!({"op":"query"}));
    assert_eq!(rows["rows"][0]["result"]["count"], 1024);
    assert_eq!(rows["rows"][0]["result"]["sum"], 523776);
}

#[test]
fn bounded_fuel_processes_128_documents_with_varied_float_magnitudes() {
    let mut engine = Engine::open(":memory:", METRICS).unwrap();
    // Keep values positive to avoid cancellation obscuring an overflow; magnitudes
    // span denormals, normal tiny values and large finite exponents.
    let values: Vec<_> = (0..128)
        .map(|index| {
            let exponent = -320 + index * 628 / 127;
            1.2345678901234567 * 10.0_f64.powi(exponent)
        })
        .collect();
    let expected: f64 = values.iter().sum();
    let documents: Vec<_> = values
        .iter()
        .map(|value| json!({"payload":{"metric":"x","value":value}}))
        .collect();
    let ingested = execute(&mut engine, json!({"op":"ingest","documents":documents}));
    assert_eq!(ingested["inserted"], 128);
    let rows = execute(&mut engine, json!({"op":"query"}));
    assert_eq!(rows["rows"][0]["result"]["count"], 128);
    assert_eq!(
        rows["rows"][0]["result"]["sum"].as_f64().unwrap().to_bits(),
        expected.to_bits()
    );
}

#[test]
fn response_depth_matches_browser_envelope_counting() {
    let mut nested = Value::Null;
    for _ in 0..65 {
        nested = json!([nested]);
    }
    let descriptor = json!({"abi":1,"name":"deep","version":"1","state_version":"1","mergeable":false,"extra":nested});
    let error = Engine::open(
        ":memory:",
        &static_response_module(json!({"ok":descriptor})),
    )
    .err()
    .unwrap();
    assert!(error.contains("nesting exceeds 64"), "{error}");
    // Envelope=0, descriptor=1, extra=2, then 62 nested arrays put the final
    // primitive leaf at exactly64 and remain valid.
    let mut nested = Value::Null;
    for _ in 0..62 {
        nested = json!([nested]);
    }
    let descriptor = json!({"abi":1,"name":"boundary","version":"1","state_version":"1","mergeable":false,"extra":nested});
    assert!(Engine::open(
        ":memory:",
        &static_response_module(json!({"ok":descriptor}))
    )
    .is_ok());
}

fn moving_output_module(output_pointer: usize) -> Vec<u8> {
    let response =
        json!({"ok":{"abi":1,"name":"moved","version":"1","state_version":"1","mergeable":false}})
            .to_string();
    let escaped: String = response
        .bytes()
        .map(|byte| format!("\\{byte:02x}"))
        .collect();
    wat::parse_str(format!(
        r#"(module
        (memory (export "memory") 16 256)
        (global $output (mut i32) (i32.const 300000))
        (data (i32.const 600000) "{escaped}")
        (func (export "abi_version") (result i32) i32.const 1)
        (func (export "input_ptr") (result i32) i32.const 0)
        (func (export "input_capacity") (result i32) i32.const 262144)
        (func (export "output_ptr") (result i32) global.get $output)
        (func (export "execute") (param i32) (result i32)
            i32.const {output_pointer} global.set $output i32.const {length}))"#,
        length = response.len()
    ))
    .unwrap()
}

#[test]
fn output_pointer_is_read_and_validated_after_execution() {
    let mut engine = Engine::open(":memory:", &moving_output_module(600000)).unwrap();
    assert_eq!(
        execute(&mut engine, json!({"op":"descriptor"}))["name"],
        "moved"
    );
    for pointer in [100, 1048500] {
        let error = Engine::open(":memory:", &moving_output_module(pointer))
            .err()
            .unwrap();
        assert!(
            error.contains("output buffer must be in bounds and disjoint"),
            "{error}"
        );
    }
}

#[test]
fn internal_sources_starting_with_underscore_are_stored_without_wasm_mapping() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("internal.db");
    let mut engine = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    let big_string = "x".repeat(300_000);
    let response = execute(
        &mut engine,
        json!({"op":"ingest","documents":[
            {"id":"ckpt-1","source":"_view:metrics","position":0,"payload":{"data":big_string}}
        ]}),
    );
    assert_eq!(response["inserted"], 1);
    let stats = execute(&mut engine, json!({"op":"stats"}));
    assert_eq!(stats["checkpoints"]["_view:metrics"], 0);
    let query = execute(&mut engine, json!({"op":"query"}));
    assert_eq!(query["rows"].as_array().unwrap().len(), 0);
    drop(engine);
    let mut reopened = Engine::open(path.to_str().unwrap(), METRICS).unwrap();
    let reopened_stats = execute(&mut reopened, json!({"op":"stats"}));
    assert_eq!(reopened_stats["checkpoints"]["_view:metrics"], 0);
    assert_eq!(reopened_stats["cache"]["status"], "loaded");
}

#[test]
fn shared_host_conformance_corpus_covers_sources_depth_and_output_buffers() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/portable_conformance.json"
    ))
    .unwrap();
    for case in fixture["source_cases"].as_array().unwrap() {
        let mut engine = Engine::open(":memory:", METRICS).unwrap();
        let record = json!({"id":"one","source":case["source"],"payload":{"metric":"x","value":2}});
        let accepted = execute(&mut engine, json!({"op":"ingest","documents":[record]}));
        assert_eq!(accepted["inserted"], 1);
        let rows = execute(&mut engine, json!({"op":"query"}));
        assert_eq!(
            rows["rows"].as_array().unwrap().len(),
            usize::from(case["mapped"].as_bool().unwrap())
        );
        assert_eq!(
            execute(&mut engine, json!({"op":"documents"}))["documents"][0]["source"],
            case["source"]
        );
        let replay = execute(&mut engine, json!({"op":"ingest","documents":[record]}));
        assert_eq!(replay["replayed"], 1);
        execute(&mut engine, json!({"op":"rebuild"}));
        assert_eq!(
            execute(&mut engine, json!({"op":"query"}))["rows"],
            rows["rows"]
        );
    }
    for case in fixture["payload_depth_cases"].as_array().unwrap() {
        let mut engine = Engine::open(":memory:", METRICS).unwrap();
        let mut payload = Value::Null;
        for _ in 0..case["depth"].as_u64().unwrap() {
            payload = json!([payload]);
        }
        let accepted = engine.execute(json!({"op":"ingest","documents":[{"payload":payload}]}));
        assert_eq!(
            accepted.is_ok(),
            case["accepted"].as_bool().unwrap(),
            "depth {}: {accepted:?}",
            case["depth"]
        );
    }
    for case in fixture["output_modules"].as_array().unwrap() {
        let bytes = wat::parse_str(case["wat"].as_str().unwrap()).unwrap();
        let hex = bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_eq!(
            hex,
            case["hex"].as_str().unwrap(),
            "Fixture binary must match its reviewable WAT source"
        );
        let accepted = Engine::open(":memory:", &bytes);
        assert_eq!(
            accepted.is_ok(),
            case["accepted"].as_bool().unwrap(),
            "pointer {}",
            case["output_pointer"]
        );
        if let Err(error) = accepted {
            assert!(
                error.contains("output buffer must be in bounds and disjoint"),
                "{error}"
            );
        }
    }
}

#[test]
fn lazy_canonical_replay_accepts_equivalent_numbers_and_rejects_conflicts() {
    use foldlitedb_portable_engine::ErrorKind;

    let mut engine = Engine::open(":memory:", METRICS).unwrap();
    execute(
        &mut engine,
        json!({"op":"ingest","documents":[
            {"id":"d1","source":"s","position":0,"payload":{"metric":"m","value":12,"zero":0,"big":9007199254740992u64}}
        ]}),
    );
    // Equivalent numeric spellings (-0.0 vs 0, 12.0 vs 12, float vs exact integer > 2^53)
    // and different key order must replay as identical.
    let replay = execute(
        &mut engine,
        json!({"op":"ingest","documents":[
            {"id":"d1","source":"s","payload":{"big":9007199254740992.0,"zero":-0.0,"value":12.0,"metric":"m"}},
            {"source":"s","position":0,"payload":{"metric":"m","value":12.0,"zero":0.0,"big":9007199254740992.0}}
        ]}),
    );
    assert_eq!(replay["inserted"], 0);
    assert_eq!(replay["replayed"], 2);

    // Conflicting payload against committed state (by id and by position).
    for conflict_req in [
        json!({"op":"ingest","documents":[
            {"id":"d1","source":"s","payload":{"metric":"m","value":13,"zero":0,"big":9007199254740992u64}}
        ]}),
        json!({"op":"ingest","documents":[
            {"source":"s","position":0,"payload":{"metric":"m","value":12,"zero":1,"big":9007199254740992u64}}
        ]}),
        // Conflicting replay within the same batch after a new insert.
        json!({"op":"ingest","documents":[
            {"id":"d2","source":"s","position":1,"payload":{"metric":"m","value":1}},
            {"id":"d2","source":"s","position":1,"payload":{"metric":"m","value":2}}
        ]}),
    ] {
        let err = engine.execute_typed(conflict_req).unwrap_err();
        assert_eq!(err.kind, ErrorKind::DocumentConflict, "{}", err.message);
    }
    assert_eq!(execute(&mut engine, json!({"op":"stats"}))["documents"], 1);
}

/// Equal as JSON doubles: `1` and `1.0` are the same number, `true` is not.
fn same_json(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(left), Value::Number(right)) => left.as_f64() == right.as_f64(),
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len() && left.iter().zip(right).all(|(l, r)| same_json(l, r))
        }
        (Value::Object(left), Value::Object(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .all(|(name, l)| right.get(name).is_some_and(|r| same_json(l, r)))
        }
        _ => left == right,
    }
}

#[test]
fn shared_host_conformance_histories_match_the_independent_oracle() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/portable_conformance.json"
    ))
    .unwrap();
    let trace = include_bytes!("../../../tests/fixtures/trace_view.wasm");
    for history in fixture["histories"].as_array().unwrap() {
        assert_eq!(history["module"], "trace");
        let mut engine = Engine::open(":memory:", trace).unwrap();
        for step in history["steps"].as_array().unwrap() {
            let label = format!("{}: {}", history["name"], step["request"]);
            let reply = engine.execute(step["request"].clone());
            if let Some(message) = step["message"].as_str() {
                let error = reply.err().unwrap_or_else(|| panic!("accepted {label}"));
                assert!(error.contains(message), "{error}: {label}");
                continue;
            }
            let reply = reply.unwrap_or_else(|error| panic!("{error}: {label}"));
            if let Some(expected) = step["reply"].as_object() {
                for (name, value) in expected {
                    assert_eq!(&reply[name], value, "{label}");
                }
            } else {
                let rows = reply["rows"].as_array().unwrap();
                let actual: Vec<_> = rows
                    .iter()
                    .map(|row| json!([row["key"], row["state"]]))
                    .collect();
                assert!(
                    same_json(&json!(actual), &step["rows"]),
                    "{label}\n{actual:?}"
                );
            }
        }
    }
}
