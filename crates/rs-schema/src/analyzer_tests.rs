use super::*;
use serde_json::json;

#[test]
fn test_analysis_settings_is_empty_and_parsing() {
    let empty = AnalysisSettings::default();
    assert!(empty.is_empty());

    let invalid = AnalysisSettings::from_es_json(&json!({"analyzer": "not-an-object"}));
    assert!(invalid.is_err());

    let with_cf = AnalysisSettings::from_es_json(&json!({
        "char_filter": {"m": {"type": "mapping", "mappings": ["a => b"]}}
    }))
    .unwrap();
    assert!(!with_cf.is_empty());

    let with_tok = AnalysisSettings::from_es_json(&json!({
        "tokenizer": {"t": {"type": "keyword"}}
    }))
    .unwrap();
    assert!(!with_tok.is_empty());

    let with_filter = AnalysisSettings::from_es_json(&json!({
        "filter": {"f": {"type": "lowercase"}}
    }))
    .unwrap();
    assert!(!with_filter.is_empty());

    let with_analyzer = AnalysisSettings::from_es_json(&json!({
        "analyzer": {"a": {"type": "whitespace"}}
    }))
    .unwrap();
    assert!(!with_analyzer.is_empty());

    let with_norm = AnalysisSettings::from_es_json(&json!({
        "normalizer": {"n": {"filter": ["lowercase"]}}
    }))
    .unwrap();
    assert!(!with_norm.is_empty());
}

#[test]
fn test_all_builtin_analyzers() {
    let texts = |name: &str, input: &str| -> Vec<String> {
        AnalyzerRegistry::analyze(name, input)
            .into_iter()
            .map(|t| t.text)
            .collect()
    };

    assert_eq!(texts("keyword", "Hello World"), vec!["Hello World"]);
    assert!(texts("keyword", "").is_empty());

    assert_eq!(
        texts("whitespace", "  Hello   Rust\tSearch\n "),
        vec!["Hello", "Rust", "Search"]
    );
    assert_eq!(texts("whitespace", "single"), vec!["single"]);

    assert_eq!(
        texts("simple", "Hello123 World_Test!"),
        vec!["hello", "world", "test"]
    );
    assert_eq!(texts("simple", "TrailingAlpha"), vec!["trailingalpha"]);

    assert_eq!(
        texts("stop", "The quick brown fox is in the box"),
        vec!["quick", "brown", "fox", "box"]
    );

    assert_eq!(
        texts("english", "The cities are playing boxes with dogs and class"),
        vec!["city", "play", "box", "dog", "class"]
    );

    let smartcn = texts("smartcn", "清华大学计算机系");
    assert!(!smartcn.is_empty());
    let zh = texts("chinese", "自然语言处理技术");
    assert!(!zh.is_empty());
    let cjk = texts("cjk", "搜索引擎优化");
    assert!(!cjk.is_empty());

    // ngram analyzer: default min=2, max=4; single char token "a" kept as-is
    let ng = texts("ngram", "a rust");
    assert!(ng.contains(&"a".to_string()));
    assert!(ng.contains(&"ru".to_string()));
    assert!(ng.contains(&"rus".to_string()));
    assert!(ng.contains(&"rust".to_string()));
    assert!(ng.contains(&"st".to_string()));

    // edge_ngram analyzer: default min=1, max=10
    let eng = texts("edge_ngram", "rust");
    assert_eq!(eng, vec!["r", "ru", "rus", "rust"]);

    // pattern analyzer
    assert_eq!(texts("pattern", "foo-bar,baz!"), vec!["foo", "bar", "baz"]);

    // unknown falls back to standard
    assert_eq!(texts("unknown_fallback", "Hello World"), vec!["hello", "world"]);
}

#[test]
fn test_custom_analyzer_types_and_stopwords() {
    let settings = AnalysisSettings::from_es_json(&json!({
        "analyzer": {
            "std_custom_stop": {
                "type": "standard",
                "stopwords": ["foo", "bar"]
            },
            "std_zh_stop": {
                "type": "standard",
                "stopwords": "_chinese_"
            },
            "std_none_stop": {
                "type": "standard",
                "stopwords": "_none_"
            },
            "std_en_stop": {
                "type": "standard",
                "stopwords": "_english_"
            },
            "std_other_stop": {
                "type": "standard",
                "stopwords": 123
            },
            "ws_a": { "type": "whitespace" },
            "simple_a": { "type": "simple" },
            "kw_a": { "type": "keyword" },
            "stop_default": { "type": "stop" },
            "stop_custom": { "type": "stop", "stopwords": ["alpha"] },
            "pat_lower": { "type": "pattern", "pattern": "[,;]+", "lowercase": true },
            "pat_case": { "type": "pattern", "pattern": "[,;]+", "lowercase": false },
            "pat_bad_regex": { "type": "pattern", "pattern": "[unclosed" },
            "en_a": { "type": "english" },
            "fp_a": { "type": "fingerprint" },
            "custom_default_tok": {
                "type": "custom",
                "filter": ["uppercase"]
            }
        }
    }))
    .unwrap();

    let run = |name: &str, text: &str| -> Vec<String> {
        AnalyzerRegistry::analyze_with_settings(name, text, Some(&settings))
            .into_iter()
            .map(|t| t.text)
            .collect()
    };

    assert_eq!(run("std_custom_stop", "Foo rust BAR"), vec!["rust"]);
    assert_eq!(run("std_zh_stop", "我 的 搜索"), vec!["搜", "索"]);
    assert_eq!(run("std_none_stop", "the a and"), vec!["the", "a", "and"]);
    assert_eq!(run("std_en_stop", "the rust and"), vec!["rust"]);
    assert_eq!(run("std_other_stop", "the rust and"), vec!["rust"]);

    assert_eq!(run("ws_a", "A B"), vec!["A", "B"]);
    assert_eq!(run("simple_a", "A1B"), vec!["a", "b"]);
    assert_eq!(run("kw_a", "A B"), vec!["A B"]);
    assert_eq!(run("stop_default", "The dog"), vec!["dog"]);
    assert_eq!(run("stop_custom", "Alpha beta"), vec!["beta"]);

    assert_eq!(run("pat_lower", "Foo,Bar;Baz"), vec!["foo", "bar", "baz"]);
    assert_eq!(run("pat_case", "Foo,Bar;"), vec!["Foo", "Bar"]);
    // Invalid regex falls back to standard analyzer
    assert_eq!(run("pat_bad_regex", "Hello World"), vec!["hello", "world"]);

    assert_eq!(run("en_a", "Running dogs"), vec!["runn", "dog"]);
    assert_eq!(
        run("fp_a", "Café  zebra café alpha!"),
        vec!["alpha cafe zebra"]
    );
    assert_eq!(run("custom_default_tok", "hello world"), vec!["HELLO", "WORLD"]);
}

#[test]
fn test_normalizers_builtin_and_custom_with_char_filters() {
    let settings = AnalysisSettings::from_es_json(&json!({
        "char_filter": {
            "dash_to_space": {
                "type": "mapping",
                "mappings": ["- => _", "ignored_rule_without_arrow"]
            }
        },
        "normalizer": {
            "custom_norm": {
                "char_filter": ["dash_to_space", "html_strip", "unknown_cf"],
                "filter": ["lowercase", "asciifolding", "trim"]
            }
        }
    }))
    .unwrap();

    assert_eq!(
        AnalyzerRegistry::normalize("custom_norm", " <b>Foo-Café</b> ", Some(&settings)),
        "foo_cafe"
    );

    // Built-in normalizers
    assert_eq!(AnalyzerRegistry::normalize("lowercase", "AbC", None), "abc");
    assert_eq!(AnalyzerRegistry::normalize("uppercase", "AbC", None), "ABC");
    assert_eq!(
        AnalyzerRegistry::normalize("asciifolding", "Café Ñoño", None),
        "Cafe Nono"
    );
    assert_eq!(AnalyzerRegistry::normalize("trim", "  hi  ", None), "hi");
    assert_eq!(
        AnalyzerRegistry::normalize("unknown_norm", "AbC", None),
        "abc"
    );
}

#[test]
fn test_analyze_ad_hoc_all_paths_and_errors() {
    let settings = AnalysisSettings::from_es_json(&json!({
        "char_filter": {
            "strip_digits": {
                "type": "pattern_replace",
                "pattern": "\\d+",
                "replacement": ""
            }
        },
        "tokenizer": {
            "my_path": {
                "type": "path_hierarchy",
                "delimiter": "/"
            }
        },
        "filter": {
            "only_len3": {
                "type": "length",
                "min": 3,
                "max": 6
            }
        }
    }))
    .unwrap();

    // Missing or non-string/array text -> error
    assert!(AnalyzerRegistry::analyze_ad_hoc(&json!({}), None).is_err());
    assert!(AnalyzerRegistry::analyze_ad_hoc(&json!({"text": 42}), None).is_err());

    // Text as array + analyzer
    let toks = AnalyzerRegistry::analyze_ad_hoc(
        &json!({"analyzer": "standard", "text": ["Hello", "Rust"]}),
        None,
    )
    .unwrap();
    let words: Vec<&str> = toks.iter().map(|t| t.text.as_str()).collect();
    assert_eq!(words, vec!["hello", "rust"]);

    // Ad-hoc with normalizer
    let norm_toks = AnalyzerRegistry::analyze_ad_hoc(
        &json!({"normalizer": "uppercase", "text": "hello"}),
        None,
    )
    .unwrap();
    assert_eq!(norm_toks.len(), 1);
    assert_eq!(norm_toks[0].text, "HELLO");

    // Ad-hoc with named + inline char_filter, named tokenizer, named + inline filter
    let adhoc = AnalyzerRegistry::analyze_ad_hoc(
        &json!({
            "text": "/usr/local/bin123",
            "char_filter": [
                "strip_digits",
                {"type": "mapping", "mappings": ["local => opt"]},
                {"type": "pattern_replace", "pattern": "[bad_regex", "replacement": "x"},
                {"type": "unknown_cf_type"}
            ],
            "tokenizer": "my_path",
            "filter": ["lowercase"]
        }),
        Some(&settings),
    )
    .unwrap();
    let paths: Vec<&str> = adhoc.iter().map(|t| t.text.as_str()).collect();
    assert_eq!(paths, vec!["/usr", "/usr/opt", "/usr/opt/bin"]);

    // Ad-hoc default tokenizer (omitted) + named & inline filters
    let def_tok = AnalyzerRegistry::analyze_ad_hoc(
        &json!({
            "text": "a bb ccc ddddddd",
            "filter": [
                "only_len3",
                {"type": "uppercase"}
            ]
        }),
        Some(&settings),
    )
    .unwrap();
    assert_eq!(def_tok.len(), 1);
    assert_eq!(def_tok[0].text, "CCC");
}

#[test]
fn test_char_filters_and_html_strip_entities() {
    let html = "<p>A &amp; B &lt; C &gt; D &quot;E&quot; F&nbsp;G &unknown; H</p>";
    let stripped = strip_html(html);
    assert!(stripped.contains("A & B < C > D \"E\" F G &unknown; H"));

    // Inline html_strip via ad_hoc
    let toks = AnalyzerRegistry::analyze_ad_hoc(
        &json!({
            "text": "<b>Hello&nbsp;World</b>",
            "char_filter": [{"type": "html_strip"}],
            "tokenizer": "whitespace"
        }),
        None,
    )
    .unwrap();
    let words: Vec<&str> = toks.iter().map(|t| t.text.as_str()).collect();
    assert_eq!(words, vec!["Hello", "World"]);
}

#[test]
fn test_all_tokenizers_inline_and_builtin() {
    let run = |tok_val: Value, text: &str| -> Vec<String> {
        AnalyzerRegistry::analyze_ad_hoc(
            &json!({"text": text, "tokenizer": tok_val}),
            None,
        )
        .unwrap()
        .into_iter()
        .map(|t| t.text)
        .collect()
    };

    // Built-in tokenizers by name
    assert_eq!(run(json!("keyword"), "A B"), vec!["A B"]);
    assert_eq!(run(json!("whitespace"), "A B"), vec!["A", "B"]);
    assert_eq!(run(json!("letter"), "A1B"), vec!["a", "b"]);
    assert_eq!(run(json!("lowercase"), "A1B"), vec!["a", "b"]);
    assert!(!run(json!("ik_smart"), "中华人民共和国").is_empty());
    assert!(!run(json!("ik_max_word"), "中华人民共和国").is_empty());
    assert!(!run(json!("ngram"), "rust").is_empty());
    assert!(!run(json!("edge_ngram"), "rust").is_empty());
    assert_eq!(run(json!("path_hierarchy"), "/a/b/c"), vec!["/a", "/a/b", "/a/b/c"]);
    assert_eq!(run(json!("unknown_tok"), "Hello World"), vec!["hello", "world"]);

    // Inline tokenizer definitions
    assert_eq!(
        run(json!({"type": "ngram", "min_gram": 2, "max_gram": 3}), "abc"),
        vec!["ab", "abc", "bc"]
    );
    assert!(run(json!({"type": "ngram", "min_gram": 5, "max_gram": 6}), "ab").is_empty());

    assert_eq!(
        run(json!({"type": "edge_ngram", "min_gram": 1, "max_gram": 3}), "rust"),
        vec!["r", "ru", "rus"]
    );
    assert_eq!(
        run(json!({"type": "pattern", "pattern": ":"}), "a:b:c"),
        vec!["a", "b", "c"]
    );
    assert_eq!(
        run(json!({"type": "path_hierarchy", "delimiter": "|"}), "a|b|c"),
        vec!["a", "a|b", "a|b|c"]
    );
    assert!(run(json!({"type": "path_hierarchy", "delimiter": ""}), "a/b").is_empty());
    assert!(run(json!({"type": "path_hierarchy", "delimiter": "/"}), "").is_empty());

    // Fallback to builtin tokenizer from inline object
    assert_eq!(run(json!({"type": "whitespace"}), "X Y"), vec!["X", "Y"]);

    // Direct test of analyze_raw_ngram edge_only = true + unicode multi-byte
    let edge_raw = analyze_raw_ngram("搜索A", 1, 3, true);
    let edge_texts: Vec<&str> = edge_raw.iter().map(|t| t.text.as_str()).collect();
    assert_eq!(edge_texts, vec!["搜", "搜索", "搜索a"]);
    let full_raw = analyze_raw_ngram("搜索", 1, 2, false);
    let full_texts: Vec<&str> = full_raw.iter().map(|t| t.text.as_str()).collect();
    assert_eq!(full_texts, vec!["搜", "搜索", "索"]);
}

#[test]
fn test_all_token_filters_builtin_and_inline() {
    let run = |filters: Value, text: &str| -> Vec<String> {
        AnalyzerRegistry::analyze_ad_hoc(
            &json!({"text": text, "tokenizer": "whitespace", "filter": filters}),
            None,
        )
        .unwrap()
        .into_iter()
        .map(|t| t.text)
        .collect()
    };

    // Built-in named filters
    assert_eq!(run(json!(["uppercase"]), "hi"), vec!["HI"]);
    assert_eq!(run(json!(["lowercase"]), "HI"), vec!["hi"]);
    assert_eq!(run(json!(["stop"]), "the cat and dog"), vec!["cat", "dog"]);
    assert_eq!(run(json!(["porter_stem"]), "running boxes"), vec!["runn", "box"]);
    assert_eq!(run(json!(["stemmer"]), "played cities"), vec!["play", "city"]);
    assert_eq!(run(json!(["kstem"]), "cats"), vec!["cat"]);
    assert_eq!(run(json!(["snowball"]), "glass"), vec!["glass"]);
    assert_eq!(run(json!(["unique"]), "a b a c b"), vec!["a", "b", "c"]);
    assert_eq!(run(json!(["reverse"]), "abc def"), vec!["cba", "fed"]);
    assert_eq!(run(json!(["unknown_filter"]), "keep"), vec!["keep"]);

    // Inline filter defs
    assert_eq!(
        run(json!([{"type": "stemmer"}]), "cities playing"),
        vec!["city", "play"]
    );
    assert_eq!(
        run(json!([{"type": "stop"}]), "the rust"),
        vec!["rust"]
    );
    assert_eq!(
        run(json!([{"type": "stop", "stopwords": ["custom"]}]), "custom keep"),
        vec!["keep"]
    );
    assert_eq!(
        run(json!([{"type": "length", "min": 2, "max": 4}]), "a bb cccc ddddd"),
        vec!["bb", "cccc"]
    );

    // ngram & edge_ngram token filters (with short token skipped)
    assert_eq!(
        run(json!([{"type": "edge_ngram", "min_gram": 2, "max_gram": 3}]), "a rust"),
        vec!["ru", "rus"]
    );
    assert_eq!(
        run(json!([{"type": "ngram", "min_gram": 2, "max_gram": 3}]), "a abc"),
        vec!["ab", "abc", "bc"]
    );

    // pattern_replace token filter (valid regex, empty token dropped, invalid regex passthrough)
    assert_eq!(
        run(
            json!([{"type": "pattern_replace", "pattern": "[0-9]+", "replacement": ""}]),
            "a1b 123 c"
        ),
        vec!["ab", "c"]
    );
    assert_eq!(
        run(
            json!([{"type": "pattern_replace", "pattern": "[invalid", "replacement": "x"}]),
            "keep"
        ),
        vec!["keep"]
    );

    // shingle with output_unigrams = false
    assert_eq!(
        run(
            json!([{"type": "shingle", "min_shingle_size": 2, "max_shingle_size": 3, "output_unigrams": false}]),
            "a b c"
        ),
        vec!["a b", "a b c", "b c"]
    );

    // synonym_graph
    assert_eq!(
        run(
            json!([{"type": "synonym_graph", "synonyms": ["ny => newyork", "fast, quick"]}]),
            "ny fast"
        ),
        vec!["newyork", "fast", "quick"]
    );

    // unknown inline filter type
    assert_eq!(
        run(json!([{"type": "does_not_exist"}]), "stay"),
        vec!["stay"]
    );
}

#[test]
fn test_fold_ascii_and_simple_english_stem_all_branches() {
    assert_eq!(
        fold_ascii("áàâäãåÁÀÂÄÃÅéèêëÉÈÊËíìîïÍÌÎÏóòôöõøÓÒÔÖÕØúùûüÚÙÛÜñÑçÇýÿZ"),
        "aaaaaaAAAAAAeeeeEEEEiiiiIIIIooooooOOOOOOuuuuUUUUnNcCyyZ"
    );

    // Short words <= 3 unchanged
    assert_eq!(simple_english_stem("is"), "is");
    assert_eq!(simple_english_stem("the"), "the");
    // Suffix rules
    assert_eq!(simple_english_stem("cities"), "city");
    assert_eq!(simple_english_stem("playing"), "play");
    assert_eq!(simple_english_stem("walked"), "walk");
    assert_eq!(simple_english_stem("boxes"), "box");
    assert_eq!(simple_english_stem("dogs"), "dog");
    // Double 's' preserved
    assert_eq!(simple_english_stem("class"), "class");
    // Unmatched word returned lowercased
    assert_eq!(simple_english_stem("Rust"), "rust");
}

#[test]
fn test_utf16_offsets_for_ascii_cjk_and_surrogate_pair_emoji() {
    // Pure ASCII fast path: byte offset == UTF-16 offset.
    let ascii = AnalyzerRegistry::analyze("standard", "hello world");
    assert_eq!(ascii[0].start_offset, 0);
    assert_eq!(ascii[0].end_offset, 5);
    assert_eq!(ascii[1].start_offset, 6);
    assert_eq!(ascii[1].end_offset, 11);

    // Chinese BMP characters (3 UTF-8 bytes each, 1 UTF-16 code unit each):
    // "分布式搜索引擎" -> 7 UTF-16 units total, NOT 21 UTF-8 bytes!
    let cjk = AnalyzerRegistry::analyze("ik_smart", "分布式搜索引擎");
    assert!(!cjk.is_empty());
    assert_eq!(cjk.first().unwrap().start_offset, 0);
    assert_eq!(cjk.last().unwrap().end_offset, 7);

    // Emoji surrogate pair (4 UTF-8 bytes = 2 UTF-16 code units): "🚀 rust"
    // "🚀" occupies UTF-16 [0..2], space is [2..3], "rust" is [3..7].
    let emoji = AnalyzerRegistry::analyze("whitespace", "🚀 rust");
    assert_eq!(emoji.len(), 2);
    assert_eq!((emoji[0].start_offset, emoji[0].end_offset), (0, 2));
    assert_eq!((emoji[1].start_offset, emoji[1].end_offset), (3, 7));

    // Keyword & pattern & ngram tokenizers on CJK
    let kw = AnalyzerRegistry::analyze("keyword", "中文测试");
    assert_eq!((kw[0].start_offset, kw[0].end_offset), (0, 4));
    let pat = AnalyzerRegistry::analyze_ad_hoc(
        &json!({"text": "北京,上海", "tokenizer": {"type": "pattern", "pattern": ","}}),
        None,
    )
    .unwrap();
    assert_eq!((pat[0].start_offset, pat[0].end_offset), (0, 2));
    assert_eq!((pat[1].start_offset, pat[1].end_offset), (3, 5));
}
