use super::*;
use serde_json::json;

#[test]
fn test_pipeline_on_failure_ignore_failure_and_entry_validation() {
    // 1. Pipeline-level on_failure recovers and sets _ingest.on_failure_message
    let pipe_recover: IngestPipeline = serde_json::from_value(json!({
        "processors": [
            123,
            {},
            { "fail": { "message": "boom on {{env}}" } }
        ],
        "on_failure": [
            { "set": { "field": "handled", "value": true } }
        ]
    }))
    .unwrap();
    let mut doc = json!({"env": "prod"});
    assert_eq!(pipe_recover.apply(&mut doc).unwrap(), PipelineOutcome::Keep);
    assert_eq!(doc["handled"], json!(true));
    assert!(doc["_ingest"]["on_failure_message"].as_str().unwrap().contains("boom on prod"));

    // 2. Pipeline-level on_failure drops document
    let pipe_drop: IngestPipeline = serde_json::from_value(json!({
        "processors": [{ "fail": {} }],
        "on_failure": [{ "drop": {} }]
    }))
    .unwrap();
    let mut doc2 = json!({});
    assert_eq!(pipe_drop.apply(&mut doc2).unwrap(), PipelineOutcome::Dropped);

    // 3. Processor-level on_failure drops document & ignore_failure keeps document
    let pipe_proc: IngestPipeline = serde_json::from_value(json!({
        "processors": [
            { "fail": { "ignore_failure": true } },
            { "fail": { "on_failure": [{ "drop": {} }] } }
        ]
    }))
    .unwrap();
    let mut doc3 = json!({});
    assert_eq!(pipe_proc.apply(&mut doc3).unwrap(), PipelineOutcome::Dropped);

    // 4. Non-object processor config -> ParsingException
    let bad_cfg: IngestPipeline = serde_json::from_value(json!({
        "processors": [{ "set": "not-an-object" }]
    }))
    .unwrap();
    assert!(bad_cfg.apply(&mut json!({})).is_err());

    // 5. Unsupported processor kind -> ParsingException
    let bad_kind: IngestPipeline = serde_json::from_value(json!({
        "processors": [{ "nonexistent_proc": {} }]
    }))
    .unwrap();
    assert!(bad_kind.apply(&mut json!({})).is_err());

    // 6. Deeply nested foreach hits run_processor_entry depth guard
    let mut nested = json!({"set": {"field": "_ingest._value", "value": "x"}});
    for _ in 0..=MAX_PIPELINE_DEPTH {
        nested = json!({
            "foreach": {
                "field": "_ingest._value",
                "processor": nested
            }
        });
    }
    let mut deep_val = json!("leaf");
    for _ in 0..=MAX_PIPELINE_DEPTH {
        deep_val = json!([deep_val]);
    }
    let mut deep_doc = json!({"_ingest": {"_value": deep_val}});
    let deep_pipe = IngestPipeline {
        description: None,
        processors: vec![nested],
        on_failure: Vec::new(),
    };
    assert!(deep_pipe.apply(&mut deep_doc).is_err());
}

#[test]
fn test_set_append_remove_rename_and_mustache() {
    let pipe: IngestPipeline = serde_json::from_value(json!({
        "processors": [
            // set with override=false does not overwrite existing
            { "set": { "field": "keep", "value": "new", "override": false } },
            // mustache with bool, array, missing field
            { "set": { "field": "tpl", "value": "{{flag}}-{{arr}}-{{missing}}" } },
            // append to missing (null), scalar, existing array, with allow_duplicates=false
            { "append": { "field": "tags_new", "value": ["a", "{{env}}"] } },
            { "append": { "field": "scalar_to_arr", "value": "second" } },
            { "append": { "field": "dedup", "value": ["x", "y", "x"], "allow_duplicates": false } },
            // rename nested field
            { "rename": { "field": "nested.old", "target_field": "nested.renamed" } },
            { "rename": { "field": "absent", "target_field": "x", "ignore_missing": true } },
            // remove single field, array of fields, and invalid field type ignored
            { "remove": { "field": "drop_me" } },
            { "remove": { "field": ["drop_a", "nested.drop_b"] } },
            { "remove": { "field": 123 } }
        ]
    }))
    .unwrap();

    let mut doc = json!({
        "keep": "orig",
        "flag": true,
        "arr": [1, 2],
        "env": "prod",
        "scalar_to_arr": "first",
        "dedup": ["x"],
        "nested": { "old": 42, "drop_b": "gone" },
        "drop_me": 1,
        "drop_a": 2
    });
    assert_eq!(pipe.apply(&mut doc).unwrap(), PipelineOutcome::Keep);
    assert_eq!(doc["keep"], json!("orig"));
    assert_eq!(doc["tpl"], json!("true-[1,2]-"));
    assert_eq!(doc["tags_new"], json!(["a", "prod"]));
    assert_eq!(doc["scalar_to_arr"], json!(["first", "second"]));
    assert_eq!(doc["dedup"], json!(["x", "y"]));
    assert_eq!(doc["nested"]["renamed"], json!(42));
    assert!(doc["nested"].get("old").is_none());
    assert!(doc["nested"].get("drop_b").is_none());
    assert!(doc.get("drop_me").is_none());
    assert!(doc.get("drop_a").is_none());

    // Missing field error for rename & missing value for append/set
    let p_rename_err: IngestPipeline = serde_json::from_value(json!({
        "processors": [{ "rename": { "field": "nope", "target_field": "y" } }]
    }))
    .unwrap();
    assert!(p_rename_err.apply(&mut json!({})).is_err());

    let p_append_err: IngestPipeline = serde_json::from_value(json!({
        "processors": [{ "append": { "field": "x" } }]
    }))
    .unwrap();
    assert!(p_append_err.apply(&mut json!({})).is_err());
}

#[test]
fn test_string_transforms_split_join_gsub_html_urldecode() {
    let pipe: IngestPipeline = serde_json::from_value(json!({
        "processors": [
            { "uppercase": { "field": "u", "target_field": "u_out" } },
            { "trim": { "field": "t" } },
            { "html_strip": { "field": "html" } },
            { "urldecode": { "field": "url" } },
            { "split": { "field": "csv", "separator": ",", "target_field": "parts" } },
            // Invalid regex separator falls back to literal split
            { "split": { "field": "bracket", "separator": "[" } },
            { "join": { "field": "mixed", "separator": "-", "target_field": "joined" } },
            { "gsub": { "field": "text", "pattern": "\\d+", "replacement": "#" } }
        ]
    }))
    .unwrap();

    let mut doc = json!({
        "u": "abc",
        "t": "  trimmed  ",
        "html": "<div>Hello <b>World</b></div>",
        "url": "hello+world%20%2F%ZZ%2",
        "csv": "a,b,c",
        "bracket": "x[y[z",
        "mixed": ["a", 1, true],
        "text": "order 123 item 45"
    });
    assert_eq!(pipe.apply(&mut doc).unwrap(), PipelineOutcome::Keep);
    assert_eq!(doc["u_out"], json!("ABC"));
    assert_eq!(doc["t"], json!("trimmed"));
    assert_eq!(doc["html"], json!("Hello World"));
    assert_eq!(doc["url"], json!("hello world /%ZZ%2"));
    assert_eq!(doc["parts"], json!(["a", "b", "c"]));
    assert_eq!(doc["bracket"], json!(["x", "y", "z"]));
    assert_eq!(doc["joined"], json!("a-1-true"));
    assert_eq!(doc["text"], json!("order # item #"));

    // Error branches for missing fields & invalid gsub regex
    for bad in [
        json!({"lowercase": {"field": "missing"}}),
        json!({"split": {"field": "missing", "separator": ","}}),
        json!({"join": {"field": "missing", "separator": ","}}),
        json!({"gsub": {"field": "x", "pattern": "[bad", "replacement": ""}}),
    ] {
        let p = IngestPipeline {
            description: None,
            processors: vec![bad],
            on_failure: Vec::new(),
        };
        assert!(p.apply(&mut json!({"x": "ok"})).is_err());
    }
}

#[test]
fn test_convert_bytes_json_and_date_processors() {
    let pipe: IngestPipeline = serde_json::from_value(json!({
        "processors": [
            { "convert": { "field": "f_str", "type": "double" } },
            { "convert": { "field": "b_yes", "type": "boolean" } },
            { "convert": { "field": "b_no", "type": "boolean" } },
            { "convert": { "field": "num_to_str", "type": "string" } },
            { "convert": { "field": "bool_to_str", "type": "string" } },
            { "convert": { "field": "arr_to_str", "type": "string" } },
            { "convert": { "field": "auto_int", "type": "auto" } },
            { "convert": { "field": "auto_float", "type": "auto" } },
            { "convert": { "field": "auto_true", "type": "auto" } },
            { "convert": { "field": "auto_false", "type": "auto" } },
            { "convert": { "field": "auto_str", "type": "auto" } },
            { "bytes": { "field": "sz_b", "target_field": "sz_b_out" } },
            { "bytes": { "field": "sz_kb" } },
            { "bytes": { "field": "sz_mb" } },
            { "bytes": { "field": "sz_gb" } },
            { "bytes": { "field": "sz_tb" } },
            { "json": { "field": "payload_str", "target_field": "payload" } },
            { "date": { "field": "ts_raw" } },
            { "date": { "field": "ts_raw", "target_field": "parsed_ts" } }
        ]
    }))
    .unwrap();

    let mut doc = json!({
        "f_str": "3.25",
        "b_yes": "yes",
        "b_no": "no",
        "num_to_str": 99,
        "bool_to_str": false,
        "arr_to_str": [1, 2],
        "auto_int": "42",
        "auto_float": "2.5",
        "auto_true": "TRUE",
        "auto_false": "false",
        "auto_str": "hello",
        "sz_b": "128b",
        "sz_kb": "2kb",
        "sz_mb": "1m",
        "sz_gb": "1gb",
        "sz_tb": "1tb",
        "payload_str": "{\"k\": 1}",
        "ts_raw": "2026-06-15 10:00:00"
    });
    assert_eq!(pipe.apply(&mut doc).unwrap(), PipelineOutcome::Keep);
    assert_eq!(doc["f_str"], json!(3.25));
    assert_eq!(doc["b_yes"], json!(true));
    assert_eq!(doc["b_no"], json!(false));
    assert_eq!(doc["num_to_str"], json!("99"));
    assert_eq!(doc["bool_to_str"], json!("false"));
    assert_eq!(doc["arr_to_str"], json!("[1,2]"));
    assert_eq!(doc["auto_int"], json!(42));
    assert_eq!(doc["auto_float"], json!(2.5));
    assert_eq!(doc["auto_true"], json!(true));
    assert_eq!(doc["auto_false"], json!(false));
    assert_eq!(doc["auto_str"], json!("hello"));
    assert_eq!(doc["sz_b_out"], json!(128));
    assert_eq!(doc["sz_kb"], json!(2048));
    assert_eq!(doc["sz_mb"], json!(1_048_576));
    assert_eq!(doc["sz_gb"], json!(1_073_741_824_u64));
    assert_eq!(doc["sz_tb"], json!(1_099_511_627_776_u64));
    assert_eq!(doc["payload"], json!({"k": 1}));
    assert!(doc["@timestamp"].as_str().unwrap().starts_with("2026-06-15T10:00:00"));
    assert_eq!(doc["parsed_ts"], doc["@timestamp"]);

    // Error paths for convert, bytes, json
    for bad in [
        json!({"convert": {"field": "missing", "type": "integer"}}),
        json!({"convert": {"field": "bad", "type": "float"}}),
        json!({"convert": {"field": "bad", "type": "boolean"}}),
        json!({"convert": {"field": "bad", "type": "unknown_type"}}),
        json!({"bytes": {"field": "missing"}}),
        json!({"bytes": {"field": "bad"}}),
        json!({"bytes": {"field": "bad_unit"}}),
        json!({"json": {"field": "missing"}}),
        json!({"json": {"field": "bad"}}),
    ] {
        let p = IngestPipeline {
            description: None,
            processors: vec![bad],
            on_failure: Vec::new(),
        };
        assert!(p.apply(&mut json!({"bad": "not_valid", "bad_unit": "10pb"})).is_err());
    }
}

#[test]
fn test_grok_dissect_kv_user_agent_geoip_fingerprint_dot_expander_foreach_pipeline() {
    let sub_pipe: IngestPipeline = serde_json::from_value(json!({
        "processors": [{ "set": { "field": "from_sub", "value": "ok" } }]
    }))
    .unwrap();

    let pipe: IngestPipeline = serde_json::from_value(json!({
        "processors": [
            // grok covering TIMESTAMP_ISO8601, SPACE (unnamed), GREEDYDATA, unknown DATA macro, and huge integer overflow
            {
                "grok": {
                    "field": "log",
                    "patterns": [
                        "no_match_first",
                        "%{TIMESTAMP_ISO8601:ts}%{SPACE}%{WORD:big_num} %{CUSTOM_MACRO:tag} %{GREEDYDATA:rest}"
                    ]
                }
            },
            // dissect with prefix and empty skip placeholder %{}
            { "dissect": { "field": "dline", "pattern": "PREFIX:%{} %{k1}=%{k2}" } },
            // kv with target_field
            { "kv": { "field": "kv_raw", "target_field": "kv_obj" } },
            // user_agent + geoip
            { "user_agent": { "field": "ua_edge", "target_field": "ua1" } },
            { "user_agent": { "field": "ua_chrome", "target_field": "ua2" } },
            { "user_agent": { "field": "ua_ff", "target_field": "ua3" } },
            { "user_agent": { "field": "ua_safari", "target_field": "ua4" } },
            { "user_agent": { "field": "ua_curl", "target_field": "ua5" } },
            { "user_agent": { "field": "ua_other", "target_field": "ua6" } },
            { "geoip": { "field": "priv_ip", "target_field": "geo_priv" } },
            { "geoip": { "field": "pub_ip", "target_field": "geo_pub" } },
            // fingerprint
            { "fingerprint": { "fields": ["k1", "k2", "missing_f"], "target_field": "fp" } },
            // dot_expander
            { "dot_expander": { "field": "a.b.c" } },
            // foreach
            {
                "foreach": {
                    "field": "items",
                    "processor": { "uppercase": { "field": "_ingest._value" } }
                }
            },
            // nested pipeline via mustache name
            { "pipeline": { "name": "{{next_pipe}}" } }
        ]
    }))
    .unwrap();

    let mut doc = json!({
        "log": "2026-06-15T10:00:00Z 99999999999999999999999999 tag1 rest of message",
        "dline": "PREFIX:skip_me alpha=beta",
        "kv_raw": "a=1 b=\"two\" invalid_token",
        "ua_edge": "Mozilla/5.0 (Windows NT 10.0) Chrome/120.0 Edg/120.0",
        "ua_chrome": "Mozilla/5.0 (Macintosh; Intel Mac OS X) Chrome/120.0",
        "ua_ff": "Mozilla/5.0 (X11; Linux x86_64) Firefox/120.0",
        "ua_safari": "Mozilla/5.0 (iPhone; CPU iPhone OS) Safari/605.1",
        "ua_curl": "curl/8.4.0 (Android Mobile)",
        "ua_other": "CustomBot/1.0",
        "priv_ip": "192.168.1.10",
        "pub_ip": "8.8.8.8",
        "a.b.c": "expanded",
        "items": ["foo", "bar"],
        "next_pipe": "sub_ok"
    });

    let outcome = pipe
        .apply_with_resolver(&mut doc, &|name| {
            if name == "sub_ok" {
                Some(sub_pipe.clone())
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(outcome, PipelineOutcome::Keep);
    assert_eq!(doc["ts"], json!("2026-06-15T10:00:00Z"));
    // Exceeds i64::MAX so stays String
    assert_eq!(doc["big_num"], json!("99999999999999999999999999"));
    assert_eq!(doc["tag"], json!("tag1"));
    assert_eq!(doc["rest"], json!("rest of message"));
    assert_eq!(doc["k1"], json!("alpha"));
    assert_eq!(doc["k2"], json!("beta"));
    assert_eq!(doc["kv_obj"]["a"], json!("1"));
    assert_eq!(doc["kv_obj"]["b"], json!("two"));

    // User agent assertions across all browser/OS/device branches
    assert_eq!(doc["ua1"]["name"], json!("Edge"));
    assert_eq!(doc["ua1"]["os"]["name"], json!("Windows"));
    assert_eq!(doc["ua1"]["device"]["name"], json!("Desktop"));
    assert_eq!(doc["ua2"]["name"], json!("Chrome"));
    assert_eq!(doc["ua2"]["os"]["name"], json!("macOS"));
    assert_eq!(doc["ua3"]["name"], json!("Firefox"));
    assert_eq!(doc["ua3"]["os"]["name"], json!("Linux"));
    assert_eq!(doc["ua4"]["name"], json!("Safari"));
    assert_eq!(doc["ua4"]["os"]["name"], json!("iOS"));
    assert_eq!(doc["ua4"]["device"]["name"], json!("Mobile"));
    assert_eq!(doc["ua5"]["name"], json!("curl"));
    assert_eq!(doc["ua5"]["os"]["name"], json!("Android"));
    assert_eq!(doc["ua5"]["device"]["name"], json!("Mobile"));
    assert_eq!(doc["ua6"]["name"], json!("Other"));
    assert_eq!(doc["ua6"]["os"]["name"], json!("Other"));

    // GeoIP
    assert_eq!(doc["geo_priv"]["country_iso_code"], json!("PRIVATE"));
    assert_eq!(doc["geo_pub"]["country_iso_code"], json!("UNSPECIFIED"));

    // Fingerprint (64 hex chars SHA-256)
    assert_eq!(doc["fp"].as_str().unwrap().len(), 64);

    // Dot expander
    assert!(doc.get("a.b.c").is_none());
    assert_eq!(doc["a"]["b"]["c"], json!("expanded"));

    // Foreach & nested pipeline
    assert_eq!(doc["items"], json!(["FOO", "BAR"]));
    assert_eq!(doc["from_sub"], json!("ok"));

    // Error paths for dissect, kv, user_agent, geoip, foreach, nested pipeline
    for bad in [
        json!({"dissect": {"field": "missing", "pattern": "%{a}"}}),
        json!({"dissect": {"field": "d", "pattern": "PREFIX:%{a}"}}),
        json!({"dissect": {"field": "d", "pattern": "%{a}---%{b}"}}),
        json!({"kv": {"field": "missing"}}),
        json!({"user_agent": {"field": "missing"}}),
        json!({"geoip": {"field": "missing"}}),
        json!({"foreach": {"field": "items"}}),
        json!({"pipeline": {"name": "not_found_pipeline"}}),
    ] {
        let p = IngestPipeline {
            description: None,
            processors: vec![bad],
            on_failure: Vec::new(),
        };
        assert!(p.apply(&mut json!({"d": "no_match"})).is_err());
    }
}
