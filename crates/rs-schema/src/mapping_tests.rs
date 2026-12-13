use super::*;
use crate::analyzer::AnalysisSettings;
use serde_json::json;

#[test]
fn test_dynamic_mode_serde_and_field_type_helpers() {
    // Serialize all DynamicMode variants
    assert_eq!(json!(DynamicMode::True), json!(true));
    assert_eq!(json!(DynamicMode::False), json!(false));
    assert_eq!(json!(DynamicMode::Strict), json!("strict"));

    // Deserialize all accepted formats
    assert_eq!(serde_json::from_value::<DynamicMode>(json!(true)).unwrap(), DynamicMode::True);
    assert_eq!(serde_json::from_value::<DynamicMode>(json!(false)).unwrap(), DynamicMode::False);
    assert_eq!(serde_json::from_value::<DynamicMode>(json!("true")).unwrap(), DynamicMode::True);
    assert_eq!(serde_json::from_value::<DynamicMode>(json!("false")).unwrap(), DynamicMode::False);
    assert_eq!(serde_json::from_value::<DynamicMode>(json!("strict")).unwrap(), DynamicMode::Strict);
    assert_eq!(serde_json::from_value::<DynamicMode>(json!("runtime")).unwrap(), DynamicMode::False);

    // Invalid DynamicMode values
    assert!(serde_json::from_value::<DynamicMode>(json!("invalid")).is_err());
    assert!(serde_json::from_value::<DynamicMode>(json!(123)).is_err());

    // FieldType classification helpers
    for ft in [
        FieldType::Long,
        FieldType::Integer,
        FieldType::Short,
        FieldType::Byte,
        FieldType::UnsignedLong,
        FieldType::Date,
        FieldType::DateNanos,
    ] {
        assert!(ft.is_integer_like());
        assert!(!ft.is_float_like());
        assert!(!ft.is_range_type());
    }
    for ft in [
        FieldType::Double,
        FieldType::Float,
        FieldType::HalfFloat,
        FieldType::ScaledFloat,
        FieldType::RankFeature,
    ] {
        assert!(ft.is_float_like());
        assert!(!ft.is_integer_like());
    }
    for ft in [
        FieldType::IntegerRange,
        FieldType::LongRange,
        FieldType::FloatRange,
        FieldType::DoubleRange,
        FieldType::DateRange,
        FieldType::IpRange,
    ] {
        assert!(ft.is_range_type());
    }
    assert!(!FieldType::Text.is_integer_like());
    assert!(!FieldType::Keyword.is_float_like());

    // copy_to deserialization: null, string, array, invalid
    let fm_null: FieldMapping = serde_json::from_value(json!({"type": "keyword", "copy_to": null})).unwrap();
    assert!(fm_null.copy_to.is_empty());
    let fm_arr: FieldMapping =
        serde_json::from_value(json!({"type": "keyword", "copy_to": ["a", "b"]})).unwrap();
    assert_eq!(fm_arr.copy_to, vec!["a", "b"]);
    assert!(serde_json::from_value::<FieldMapping>(json!({"type": "keyword", "copy_to": 99})).is_err());

    // effective_analyzer / effective_search_analyzer
    let mut fm = FieldMapping::simple(FieldType::Text);
    assert_eq!(fm.effective_analyzer(), "standard");
    assert_eq!(fm.effective_search_analyzer(), "standard");
    fm.analyzer = Some("ik_max_word".into());
    assert_eq!(fm.effective_analyzer(), "ik_max_word");
    assert_eq!(fm.effective_search_analyzer(), "ik_max_word");
    fm.search_analyzer = Some("ik_smart".into());
    assert_eq!(fm.effective_search_analyzer(), "ik_smart");
}

#[test]
fn test_dynamic_templates_all_match_conditions_and_regex() {
    let mapping = IndexMapping::from_es_json(json!({
        "dynamic_templates": [
            {
                "regex_rule": {
                    "match_mapping_type": "string",
                    "match_pattern": "regex",
                    "match": "^code_[0-9]+$",
                    "unmatch": "^code_999$",
                    "mapping": { "type": "keyword", "ignore_above": 64 }
                }
            },
            {
                "path_rule": {
                    "match_mapping_type": "*",
                    "path_match": "meta.tag_?",
                    "path_unmatch": "meta.tag_x",
                    "mapping": { "type": "keyword" }
                }
            },
            {
                "bad_regex_rule": {
                    "match_pattern": "regex",
                    "match": "[unclosed",
                    "mapping": { "type": "keyword" }
                }
            },
            {
                "num_template": {
                    "match_mapping_type": "long",
                    "mapping": { "type": "integer", "coerce": true }
                }
            }
        ]
    }))
    .unwrap();

    // to_es_json preserves dynamic_templates & non-default dynamic
    let mut m_copy = mapping.clone();
    m_copy.dynamic = DynamicMode::False;
    let exported = m_copy.to_es_json();
    assert_eq!(exported["dynamic"], json!(false));
    assert!(exported["dynamic_templates"].is_array());
    assert!(exported["properties"].is_object());

    let doc = json!({
        "code_123": "ABC",
        "code_999": "unmatched falls back to text",
        "plain_bool": true,
        "plain_float": 3.14,
        "plain_date": "2026-05-01T00:00:00Z",
        "plain_int": 7,
        "arr_vals": [null, "hello"],
        "null_field": null,
        "meta": {
            "tag_a": "matched",
            "tag_x": "unmatched"
        }
    });

    let (_ex, patch) = mapping.extract_document(&doc).unwrap();
    let patch = patch.unwrap();
    assert_eq!(patch.resolve_field("code_123").unwrap().field_type, Some(FieldType::Keyword));
    // code_999 excluded by unmatch -> falls back to default dynamic text
    assert_eq!(patch.resolve_field("code_999").unwrap().field_type, Some(FieldType::Text));
    assert_eq!(patch.resolve_field("plain_int").unwrap().field_type, Some(FieldType::Integer));
    assert_eq!(patch.resolve_field("meta.tag_a").unwrap().field_type, Some(FieldType::Keyword));
    assert_eq!(patch.resolve_field("meta.tag_x").unwrap().field_type, Some(FieldType::Text));

    // dynamic_type_name / infer_mapping_from_value direct checks
    assert_eq!(dynamic_type_name(&json!(null)), None);
    assert_eq!(dynamic_type_name(&json!(true)), Some("boolean"));
    assert_eq!(dynamic_type_name(&json!(42)), Some("long"));
    assert_eq!(dynamic_type_name(&json!(1.5)), Some("double"));
    assert_eq!(dynamic_type_name(&json!("2026-01-01")), Some("date"));
    assert_eq!(dynamic_type_name(&json!([null, 10])), Some("long"));
    assert_eq!(dynamic_type_name(&json!({"a": 1})), Some("object"));
    assert!(infer_mapping_from_value(&json!(null)).is_none());
    assert!(infer_mapping_from_value(&json!([null])).is_none());
}

#[test]
fn test_merge_mapping_conflicts_upgrades_multifields_and_resolution() {
    let mut base = IndexMapping::from_es_json(json!({
        "properties": {
            "title": { "type": "text" },
            "container": {
                "properties": {
                    "leaf": { "type": "keyword" }
                }
            },
            "bad_alias": { "type": "alias" },
            "good_alias": { "type": "alias", "path": "container.leaf" }
        }
    }))
    .unwrap();

    // Non-existent path / missing nested key returns None
    assert!(base.resolve_field("missing").is_none());
    assert!(base.resolve_field("container.missing").is_none());
    assert!(base.resolve_field("title.missing").is_none());
    assert_eq!(base.resolve_alias("bad_alias"), "bad_alias");
    assert_eq!(base.resolve_field("good_alias").unwrap().field_type, Some(FieldType::Keyword));

    // Type conflict error
    let conflict = IndexMapping::from_es_json(json!({
        "properties": { "title": { "type": "long" } }
    }))
    .unwrap();
    assert!(base.merge_mapping(&conflict).is_err());

    // Upgrade untyped container + add multi-field to title + update dynamic & dynamic_templates
    let patch = IndexMapping::from_es_json(json!({
        "dynamic": "strict",
        "dynamic_templates": [
            { "t": { "match": "*", "mapping": { "type": "keyword" } } }
        ],
        "properties": {
            "title": {
                "type": "text",
                "fields": {
                    "raw": { "type": "keyword" }
                }
            },
            "container": {
                "type": "object",
                "properties": {
                    "extra": { "type": "long" }
                }
            }
        }
    }))
    .unwrap();
    assert!(base.merge_mapping(&patch).unwrap());
    assert_eq!(base.dynamic, DynamicMode::Strict);
    assert_eq!(base.dynamic_templates.len(), 1);
    assert_eq!(base.resolve_field("title.raw").unwrap().field_type, Some(FieldType::Keyword));
    assert_eq!(base.resolve_field("container").unwrap().field_type, Some(FieldType::Object));
    assert_eq!(base.resolve_field("container.extra").unwrap().field_type, Some(FieldType::Long));

    let flat = base.flattened_field_types();
    assert_eq!(flat.get("title.raw"), Some(&FieldType::Keyword));
    assert_eq!(flat.get("container.extra"), Some(&FieldType::Long));

    // Non-object document fails
    assert!(base.extract_document(&json!([1, 2, 3])).is_err());
    // Invalid mapping JSON fails
    assert!(IndexMapping::from_es_json(json!({"properties": "bad"})).is_err());
}

#[test]
fn test_composite_field_types_extraction_and_errors() {
    let analysis = AnalysisSettings::from_es_json(&json!({
        "normalizer": {
            "low": { "filter": ["lowercase"] }
        }
    }))
    .unwrap();

    let mapping = IndexMapping::from_es_json(json!({
        "dynamic": false,
        "properties": {
            "geo_arr_single": { "type": "geo_point" },
            "geo_arr_multi": { "type": "geo_point" },
            "shape_poly": { "type": "geo_shape" },
            "shape_wkt": { "type": "geo_shape" },
            "flat": { "type": "flattened", "normalizer": "low" },
            "rfeatures": { "type": "rank_features" },
            "sparse": { "type": "sparse_vector" },
            "perq": { "type": "percolator" },
            "irange": { "type": "integer_range" },
            "drange": { "type": "date_range" },
            "iprange": { "type": "ip_range" },
            "vec": { "type": "dense_vector", "dims": 3, "similarity": "dot_product" },
            "join_p": { "type": "join" },
            "join_c": { "type": "join" },
            "comp_str": { "type": "completion" },
            "comp_arr": { "type": "completion" },
            "comp_obj": { "type": "completion" },
            "comp_other": { "type": "completion" },
            "sayt": { "type": "search_as_you_type" },
            "bin": { "type": "binary" },
            "kw_limit": { "type": "keyword", "ignore_above": 5 },
            "no_index": { "type": "keyword", "index": false, "doc_values": false },
            "disabled_arr": { "type": "keyword", "enabled": false },
            "src_copy": { "type": "keyword", "copy_to": "unmapped_dest" },
            "alias_f": { "type": "alias", "path": "src_copy" },
            "nested_items": {
                "type": "nested",
                "properties": {
                    "name": { "type": "keyword" }
                }
            }
        }
    }))
    .unwrap();

    let doc = json!({
        "ignored_by_dynamic_false": "skip",
        "geo_arr_single": [121.47, 31.23],
        "geo_arr_multi": [{"lat": 31.23, "lon": 121.47}, "39.90,116.40"],
        "shape_poly": {
            "type": "Polygon",
            "coordinates": [[[120.0, 30.0], [122.0, 30.0], [122.0, 32.0], [120.0, 32.0]]]
        },
        "shape_wkt": "POINT (121.47 31.23)",
        "flat": {
            "Host": "Web01",
            "tags": ["Prod", null, {"tier": "Edge"}]
        },
        "rfeatures": { "pagerank": 2.5, "ignored": "str" },
        "sparse": { "rust": 1.2, "search": 0.8, "bad": "no" },
        "perq": { "match": { "title": "rust" } },
        "irange": { "gte": 10, "lte": "20" },
        "drange": { "gt": "2026-01-01T00:00:00Z", "lt": 1_800_000_000_000_i64 },
        "iprange": { "gte": "10.0.0.1", "lte": "10.0.0.254" },
        "vec": [0.1, 0.2, 0.3],
        "join_p": "question",
        "join_c": { "name": "answer", "parent": "q1" },
        "comp_str": "rustsearch",
        "comp_arr": ["alpha", {"input": ["beta", "gamma", 123], "weight": 8.0}],
        "comp_obj": { "input": "delta", "weight": 5.0 },
        "comp_other": 999,
        "sayt": "RustSearch Engine",
        "bin": "aGVsbG8=",
        "kw_limit": "this_is_too_long",
        "no_index": "hidden",
        "disabled_arr": ["skip"],
        "src_copy": "CopiedVal",
        "alias_f": "scalar_on_alias",
        "nested_items": [{"name": "item1"}, null, {"name": "item2"}]
    });

    let (ex, patch) = mapping.extract_document_with_analysis(&doc, Some(&analysis)).unwrap();
    assert!(patch.is_none());

    // geo_point array single & multi
    assert_eq!(
        ex.f64_fields.iter().filter(|(k, _)| k == "geo_arr_single.__lat").count(),
        1
    );
    assert_eq!(
        ex.f64_fields.iter().filter(|(k, _)| k == "geo_arr_multi.__lat").count(),
        2
    );

    // geo_shape polygon centroid = (31.0, 121.0)
    assert!(ex.f64_fields.iter().any(|(k, v)| k == "shape_poly.__lat" && (*v - 31.0).abs() < 1e-6));
    assert!(ex.f64_fields.iter().any(|(k, v)| k == "shape_poly.__lon" && (*v - 121.0).abs() < 1e-6));
    assert!(ex.present_fields.contains(&"shape_wkt".to_string()));

    // flattened with normalizer
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "flat.Host" && v == "web01"));
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "flat" && v == "web01"));
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "flat.tags.tier" && v == "edge"));

    // rank_features & sparse_vector
    assert!(ex.f64_fields.iter().any(|(k, v)| k == "rfeatures.pagerank" && (*v - 2.5).abs() < 1e-6));
    assert!(ex.f64_fields.iter().any(|(k, v)| k == "sparse.rust" && (*v - 1.2).abs() < 1e-6));
    assert!(ex.text_fields.iter().any(|(k, _, a)| k == "sparse" && a == "whitespace"));

    // percolator
    assert!(ex.keyword_fields.iter().any(|(k, _)| k == "perq"));

    // ranges
    assert!(ex.f64_fields.iter().any(|(k, v)| k == "irange.__gte" && (*v - 10.0).abs() < 1e-6));
    assert!(ex.f64_fields.iter().any(|(k, v)| k == "irange.__lte" && (*v - 20.0).abs() < 1e-6));
    assert!(ex.f64_fields.iter().any(|(k, _)| k == "drange.__gte"));
    assert!(ex.f64_fields.iter().any(|(k, _)| k == "drange.__lte"));
    assert!(ex.f64_fields.iter().any(|(k, _)| k == "iprange.__gte"));
    assert!(ex.f64_fields.iter().any(|(k, _)| k == "iprange.__lte"));

    // dense_vector
    assert!(ex.vector_fields.iter().any(|(k, v, sim)| k == "vec" && v.len() == 3 && sim == "dot_product"));

    // join
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "join_p.__name" && v == "question"));
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "join_c.__parent" && v == "q1"));

    // completion
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "comp_str.__suggest" && v == "rustsearch"));
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "comp_arr.__suggest" && v == "gamma"));
    assert!(ex.f64_fields.iter().any(|(k, v)| k == "comp_arr.__weight" && (*v - 8.0).abs() < 1e-6));
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "comp_obj.__suggest" && v == "delta"));

    // search_as_you_type & binary & ignore_above & index:false & copy_to unmapped
    assert!(ex.text_fields.iter().any(|(k, _, a)| k == "sayt._index_prefix" && a == "edge_ngram"));
    assert!(ex.text_fields.iter().any(|(k, _, a)| k == "sayt._2gram" && a == "ngram"));
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "sayt.__suggest" && v == "RustSearch Engine"));
    assert!(ex.present_fields.contains(&"bin".to_string()));
    assert!(!ex.keyword_fields.iter().any(|(k, _)| k == "kw_limit"));
    assert!(!ex.present_fields.contains(&"no_index".to_string()));
    assert!(ex.text_fields.iter().any(|(k, v, _)| k == "unmapped_dest" && v == "CopiedVal"));
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "unmapped_dest.keyword" && v == "CopiedVal"));

    // nested
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "nested_items.name" && v == "item1"));
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "nested_items.name" && v == "item2"));
    assert!(ex.i64_fields.iter().any(|(k, v)| k == "nested_items.__nested_len" && *v == 2));
    let name_nis: Vec<i64> = ex
        .i64_fields
        .iter()
        .filter(|(k, _)| k == "nested_items.name.__ni")
        .map(|(_, v)| *v)
        .collect();
    assert_eq!(name_nis, vec![0, 1]);
    // Internal nested index columns must not pollute present_fields (`_field_names`).
    assert!(!ex.present_fields.contains(&"nested_items.__nested_len".to_string()));
    assert!(!ex.present_fields.contains(&"nested_items.name.__ni".to_string()));

    // Empty nested array and single-object nested value
    let (ex_empty_n, _) = mapping
        .extract_document(&json!({"nested_items": []}))
        .unwrap();
    assert!(!ex_empty_n.i64_fields.iter().any(|(k, _)| k == "nested_items.__nested_len"));
    let (ex_obj_n, _) = mapping
        .extract_document(&json!({"nested_items": {"name": "solo"}}))
        .unwrap();
    assert!(ex_obj_n.i64_fields.iter().any(|(k, v)| k == "nested_items.__nested_len" && *v == 1));

    // Error paths for dense_vector, join, range
    assert!(mapping.extract_document(&json!({"vec": [0.1, "nan", 0.3]})).is_err());
    assert!(mapping.extract_document(&json!({"vec": [0.1, 0.2]})).is_err());
    assert!(mapping.extract_document(&json!({"join_p": 123})).is_err());
    assert!(mapping.extract_document(&json!({"join_p": {"parent": "p"}})).is_err());
    assert!(mapping.extract_document(&json!({"irange": "not-an-object"})).is_err());
}

#[test]
fn test_scalar_coercions_and_parsing_error_branches() {
    let mapping = IndexMapping::from_es_json(json!({
        "properties": {
            "i": { "type": "long" },
            "f": { "type": "double" },
            "b": { "type": "boolean" },
            "b_strict": { "type": "boolean", "coerce": false },
            "d": { "type": "date" },
            "kw": { "type": "keyword" }
        }
    }))
    .unwrap();

    // Coercions: bool->long, float->long, string->double, string/num->bool, number/bool/object->keyword
    let (ex, _) = mapping
        .extract_document(&json!({
            "i": [true, false, 3.7, "42"],
            "f": "2.75",
            "b": ["true", "false", "1", "0", 5, 0],
            "d": 1_700_000_000_000_i64,
            "kw": [123, true]
        }))
        .unwrap();
    let ivals: Vec<i64> = ex.i64_fields.iter().filter(|(k, _)| k == "i").map(|(_, v)| *v).collect();
    assert_eq!(ivals, vec![1, 0, 3, 42]);
    assert!(ex.f64_fields.iter().any(|(k, v)| k == "f" && (*v - 2.75).abs() < 1e-6));
    let bvals: Vec<bool> = ex.bool_fields.iter().filter(|(k, _)| k == "b").map(|(_, v)| *v).collect();
    assert_eq!(bvals, vec![true, false, true, false, true, false]);
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "kw" && v == "123"));
    assert!(ex.keyword_fields.iter().any(|(k, v)| k == "kw" && v == "true"));

    // Error paths
    assert!(mapping.extract_document(&json!({"f": true})).is_err());
    assert!(mapping.extract_document(&json!({"f": "not-a-float"})).is_err());
    assert!(mapping.extract_document(&json!({"b": "maybe"})).is_err());
    assert!(mapping.extract_document(&json!({"b_strict": "true"})).is_err());
    assert!(mapping.extract_document(&json!({"b_strict": 1})).is_err());
    assert!(mapping.extract_document(&json!({"d": true})).is_err());
    assert!(mapping.extract_document(&json!({"d": "not-a-date"})).is_err());

    // Direct value_to_string check for non-primitive fallback
    assert_eq!(value_to_string(&json!(null)), "null");
    assert_eq!(value_to_string(&json!([1, 2])), "[1,2]");

    // Disabled field reached via extract_value_with_mapping directly
    let mut dummy_out = ExtractedDoc::default();
    let mut disabled = FieldMapping::simple(FieldType::Keyword);
    disabled.enabled = false;
    let mut patch_fm = disabled.clone();
    let mut has_patch = false;
    let mut cq = Vec::new();
    extract_value_with_mapping(
        &json!("x"),
        "f",
        &disabled,
        &[],
        DynamicMode::True,
        None,
        &mut dummy_out,
        &mut patch_fm,
        &mut has_patch,
        &mut cq,
    )
    .unwrap();
    assert!(dummy_out.keyword_fields.is_empty());
}
