use jieba_rs::Jieba;
use regex::Regex;
use rs_common::{Result, RsError};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::sync::OnceLock;
use unicode_segmentation::UnicodeSegmentation;

static JIEBA: OnceLock<Jieba> = OnceLock::new();

fn jieba() -> &'static Jieba {
    JIEBA.get_or_init(Jieba::new)
}

const EN_STOPWORDS: &[&str] = &[
    "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into", "is",
    "it", "no", "not", "of", "on", "or", "such", "that", "the", "their", "then", "there",
    "these", "they", "this", "to", "was", "will", "with",
];

const ZH_STOPWORDS: &[&str] = &[
    "的", "了", "在", "是", "我", "有", "和", "就", "不", "人", "都", "一", "一个", "上", "也",
    "很", "到", "说", "要", "去", "你", "会", "着", "没有", "看", "好", "自己", "这",
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Token {
    pub text: String,
    pub position: u32,
    pub start_offset: usize,
    pub end_offset: usize,
}

/// Custom `settings.analysis` registry aligned with Elasticsearch index analysis settings.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AnalysisSettings {
    #[serde(default)]
    pub char_filter: BTreeMap<String, Value>,
    #[serde(default)]
    pub tokenizer: BTreeMap<String, Value>,
    #[serde(default)]
    pub filter: BTreeMap<String, Value>,
    #[serde(default)]
    pub analyzer: BTreeMap<String, Value>,
    #[serde(default)]
    pub normalizer: BTreeMap<String, Value>,
}

impl AnalysisSettings {
    pub fn is_empty(&self) -> bool {
        self.char_filter.is_empty()
            && self.tokenizer.is_empty()
            && self.filter.is_empty()
            && self.analyzer.is_empty()
            && self.normalizer.is_empty()
    }

    pub fn from_es_json(val: &Value) -> Result<Self> {
        serde_json::from_value(val.clone())
            .map_err(|e| RsError::IllegalArgument(format!("invalid analysis settings: {e}")))
    }
}

/// Built-in + custom analyzer registry supporting ES standard analyzers, zero-plugin Chinese
/// analyzers (`ik_smart`, `ik_max_word`, `smartcn`, `chinese`), custom `settings.analysis`
/// pipelines (`char_filter` -> `tokenizer` -> `token_filter`), and `normalizer`.
#[derive(Debug, Default, Clone)]
pub struct AnalyzerRegistry;

impl AnalyzerRegistry {
    pub fn analyze(analyzer_name: &str, text: &str) -> Vec<Token> {
        Self::analyze_with_settings(analyzer_name, text, None)
    }

    pub fn analyze_with_settings(
        analyzer_name: &str,
        text: &str,
        settings: Option<&AnalysisSettings>,
    ) -> Vec<Token> {
        if let Some(cfg) = settings {
            if let Some(def) = cfg.analyzer.get(analyzer_name) {
                if let Ok(toks) = run_analyzer_def(def, text, Some(cfg)) {
                    return toks;
                }
            }
        }
        run_builtin_analyzer(analyzer_name, text)
    }

    /// Normalizes a keyword string via a named normalizer from `settings.analysis.normalizer`
    /// or built-in normalizer (`lowercase`).
    pub fn normalize(
        normalizer_name: &str,
        text: &str,
        settings: Option<&AnalysisSettings>,
    ) -> String {
        if let Some(cfg) = settings {
            if let Some(def) = cfg.normalizer.get(normalizer_name) {
                let mut current = text.to_string();
                if let Some(cfs) = def.get("char_filter").and_then(|v| v.as_array()) {
                    for cf in cfs.iter().filter_map(|v| v.as_str()) {
                        current = apply_char_filter(cf, &current, Some(cfg));
                    }
                }
                let mut tokens = analyze_keyword(&current);
                if let Some(filters) = def.get("filter").and_then(|v| v.as_array()) {
                    for f in filters.iter().filter_map(|v| v.as_str()) {
                        tokens = apply_token_filter(f, tokens, Some(cfg));
                    }
                }
                return tokens
                    .into_iter()
                    .map(|t| t.text)
                    .collect::<Vec<_>>()
                    .join("");
            }
        }
        match normalizer_name {
            "lowercase" => text.to_lowercase(),
            "uppercase" => text.to_uppercase(),
            "asciifolding" => fold_ascii(text),
            "trim" => text.trim().to_string(),
            _ => text.to_lowercase(),
        }
    }

    /// Executes an ad-hoc `/_analyze` or `/{index}/_analyze` request body.
    pub fn analyze_ad_hoc(
        spec: &Value,
        settings: Option<&AnalysisSettings>,
    ) -> Result<Vec<Token>> {
        let text = match spec.get("text") {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Array(arr)) => arr
                .iter()
                .filter_map(|v| v.as_str())
                .collect::<Vec<_>>()
                .join(" "),
            _ => {
                return Err(RsError::ParsingException(
                    "_analyze request requires 'text' string or array".into(),
                ));
            }
        };

        if let Some(analyzer_name) = spec.get("analyzer").and_then(|v| v.as_str()) {
            return Ok(Self::analyze_with_settings(analyzer_name, &text, settings));
        }
        if let Some(norm_name) = spec.get("normalizer").and_then(|v| v.as_str()) {
            let out = Self::normalize(norm_name, &text, settings);
            return Ok(analyze_keyword(&out));
        }

        // Custom ad-hoc char_filter + tokenizer + filter pipeline
        let mut current = text;
        if let Some(cfs) = spec.get("char_filter").and_then(|v| v.as_array()) {
            for cf in cfs {
                current = apply_char_filter_value(cf, &current, settings);
            }
        }
        let mut tokens = if let Some(tok_v) = spec.get("tokenizer") {
            apply_tokenizer_value(tok_v, &current, settings)
        } else {
            analyze_standard(&current)
        };
        if let Some(filters) = spec.get("filter").and_then(|v| v.as_array()) {
            for f in filters {
                tokens = apply_token_filter_value(f, tokens, settings);
            }
        }
        Ok(tokens)
    }
}

fn run_analyzer_def(
    def: &Value,
    text: &str,
    settings: Option<&AnalysisSettings>,
) -> Result<Vec<Token>> {
    let atype = def
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("custom");
    match atype {
        "standard" => {
            let mut toks = analyze_standard(text);
            if let Some(sw) = def.get("stopwords") {
                toks = filter_stopwords_from_value(toks, sw);
            }
            Ok(toks)
        }
        "whitespace" => Ok(analyze_whitespace(text)),
        "simple" => Ok(analyze_simple(text)),
        "keyword" => Ok(analyze_keyword(text)),
        "stop" => {
            let toks = analyze_simple(text);
            if let Some(sw) = def.get("stopwords") {
                Ok(filter_stopwords_from_value(toks, sw))
            } else {
                Ok(apply_stop_filter(toks, EN_STOPWORDS))
            }
        }
        "pattern" => {
            let pat = def.get("pattern").and_then(|v| v.as_str()).unwrap_or(r"\W+");
            let lowercase = def.get("lowercase").and_then(|v| v.as_bool()).unwrap_or(true);
            let mut toks = analyze_pattern(text, pat);
            if lowercase {
                for t in &mut toks {
                    t.text = t.text.to_lowercase();
                }
            }
            Ok(toks)
        }
        "english" => Ok(run_builtin_analyzer("english", text)),
        "fingerprint" => {
            let mut toks = analyze_standard(&fold_ascii(text));
            toks.sort_by(|a, b| a.text.cmp(&b.text));
            toks.dedup_by(|a, b| a.text == b.text);
            let joined = toks.into_iter().map(|t| t.text).collect::<Vec<_>>().join(" ");
            Ok(analyze_keyword(&joined))
        }
        _ => {
            // "custom"
            let mut current = text.to_string();
            if let Some(cfs) = def.get("char_filter").and_then(|v| v.as_array()) {
                for cf in cfs {
                    current = apply_char_filter_value(cf, &current, settings);
                }
            }
            let mut tokens = if let Some(tok_v) = def.get("tokenizer") {
                apply_tokenizer_value(tok_v, &current, settings)
            } else {
                analyze_standard(&current)
            };
            if let Some(filters) = def.get("filter").and_then(|v| v.as_array()) {
                for f in filters {
                    tokens = apply_token_filter_value(f, tokens, settings);
                }
            }
            Ok(tokens)
        }
    }
}

fn run_builtin_analyzer(analyzer_name: &str, text: &str) -> Vec<Token> {
    match analyzer_name {
        "keyword" => analyze_keyword(text),
        "whitespace" => analyze_whitespace(text),
        "simple" => analyze_simple(text),
        "stop" => apply_stop_filter(analyze_simple(text), EN_STOPWORDS),
        "english" => {
            let toks = analyze_standard(text);
            let toks = apply_stop_filter(toks, EN_STOPWORDS);
            toks.into_iter()
                .map(|mut t| {
                    t.text = simple_english_stem(&t.text);
                    t
                })
                .collect()
        }
        "ik_smart" | "smartcn" => analyze_chinese(text, false),
        "ik_max_word" | "chinese" | "cjk" => analyze_chinese(text, true),
        "ngram" => analyze_ngram(text, 2, 4, false),
        "edge_ngram" => analyze_ngram(text, 1, 10, true),
        "pattern" => analyze_pattern(text, r"\W+"),
        // "standard" or fallback
        _ => analyze_standard(text),
    }
}

fn apply_char_filter_value(
    cf: &Value,
    text: &str,
    settings: Option<&AnalysisSettings>,
) -> String {
    if let Some(name) = cf.as_str() {
        return apply_char_filter(name, text, settings);
    }
    apply_char_filter_def(cf, text)
}

fn apply_char_filter(name: &str, text: &str, settings: Option<&AnalysisSettings>) -> String {
    if let Some(cfg) = settings {
        if let Some(def) = cfg.char_filter.get(name) {
            return apply_char_filter_def(def, text);
        }
    }
    match name {
        "html_strip" => strip_html(text),
        _ => text.to_string(),
    }
}

fn apply_char_filter_def(def: &Value, text: &str) -> String {
    let kind = def.get("type").and_then(|v| v.as_str()).unwrap_or("");
    match kind {
        "html_strip" => strip_html(text),
        "mapping" => {
            let mut out = text.to_string();
            if let Some(arr) = def.get("mappings").and_then(|v| v.as_array()) {
                for rule in arr.iter().filter_map(|v| v.as_str()) {
                    if let Some((lhs, rhs)) = rule.split_once("=>") {
                        out = out.replace(lhs.trim(), rhs.trim());
                    }
                }
            }
            out
        }
        "pattern_replace" => {
            let pat = def.get("pattern").and_then(|v| v.as_str()).unwrap_or("");
            let repl = def.get("replacement").and_then(|v| v.as_str()).unwrap_or("");
            if let Ok(re) = Regex::new(pat) {
                re.replace_all(text, repl).to_string()
            } else {
                text.to_string()
            }
        }
        _ => text.to_string(),
    }
}

fn strip_html(input: &str) -> String {
    // Only strip properly closed `<...>` tags so plain math like `a < b` is preserved.
    let mut stripped = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(lt) = rest.find('<') {
        stripped.push_str(&rest[..lt]);
        let after_lt = &rest[lt + 1..];
        if let Some(gt) = after_lt.find('>') {
            stripped.push(' ');
            rest = &after_lt[gt + 1..];
        } else {
            stripped.push('<');
            rest = after_lt;
            break;
        }
    }
    stripped.push_str(rest);

    // Single-pass HTML entity decode so `&amp;lt;` decodes once to `&lt;` (never `<`).
    let mut out = String::with_capacity(stripped.len());
    let mut s = stripped.as_str();
    while let Some(amp) = s.find('&') {
        out.push_str(&s[..amp]);
        let tail = &s[amp..];
        if let Some(r) = tail.strip_prefix("&amp;") {
            out.push('&');
            s = r;
        } else if let Some(r) = tail.strip_prefix("&lt;") {
            out.push('<');
            s = r;
        } else if let Some(r) = tail.strip_prefix("&gt;") {
            out.push('>');
            s = r;
        } else if let Some(r) = tail.strip_prefix("&quot;") {
            out.push('"');
            s = r;
        } else if let Some(r) = tail.strip_prefix("&nbsp;") {
            out.push(' ');
            s = r;
        } else {
            out.push('&');
            s = &tail[1..];
        }
    }
    out.push_str(s);
    out
}

fn apply_tokenizer_value(
    tok: &Value,
    text: &str,
    settings: Option<&AnalysisSettings>,
) -> Vec<Token> {
    if let Some(name) = tok.as_str() {
        if let Some(cfg) = settings {
            if let Some(def) = cfg.tokenizer.get(name) {
                return apply_tokenizer_def(def, text);
            }
        }
        return run_builtin_tokenizer(name, text);
    }
    apply_tokenizer_def(tok, text)
}

fn apply_tokenizer_def(def: &Value, text: &str) -> Vec<Token> {
    let kind = def
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("standard");
    match kind {
        "ngram" => {
            let min = def.get("min_gram").and_then(|v| v.as_u64()).unwrap_or(1).max(1) as usize;
            let max = (def.get("max_gram").and_then(|v| v.as_u64()).unwrap_or(2) as usize)
                .max(min)
                .min(min.saturating_add(20));
            analyze_raw_ngram(text, min, max, false)
        }
        "edge_ngram" => {
            let min = def.get("min_gram").and_then(|v| v.as_u64()).unwrap_or(1).max(1) as usize;
            let max = (def.get("max_gram").and_then(|v| v.as_u64()).unwrap_or(10) as usize)
                .max(min)
                .min(min.saturating_add(20));
            analyze_ngram(text, min, max, true)
        }
        "pattern" => {
            let pat = def.get("pattern").and_then(|v| v.as_str()).unwrap_or(r"\W+");
            analyze_pattern(text, pat)
        }
        "path_hierarchy" => {
            let delim = def
                .get("delimiter")
                .and_then(|v| v.as_str())
                .unwrap_or("/");
            analyze_path_hierarchy(text, delim)
        }
        other => run_builtin_tokenizer(other, text),
    }
}

fn run_builtin_tokenizer(name: &str, text: &str) -> Vec<Token> {
    match name {
        "keyword" => analyze_keyword(text),
        "whitespace" => analyze_whitespace(text),
        "letter" | "lowercase" => analyze_simple(text),
        "ik_smart" | "smartcn" => analyze_chinese(text, false),
        "ik_max_word" | "chinese" => analyze_chinese(text, true),
        "ngram" => analyze_ngram(text, 2, 4, false),
        "edge_ngram" => analyze_ngram(text, 1, 10, true),
        "path_hierarchy" => analyze_path_hierarchy(text, "/"),
        _ => analyze_standard(text),
    }
}

fn apply_token_filter_value(
    f: &Value,
    tokens: Vec<Token>,
    settings: Option<&AnalysisSettings>,
) -> Vec<Token> {
    if let Some(name) = f.as_str() {
        return apply_token_filter(name, tokens, settings);
    }
    apply_token_filter_def(f, tokens)
}

fn apply_token_filter(
    name: &str,
    tokens: Vec<Token>,
    settings: Option<&AnalysisSettings>,
) -> Vec<Token> {
    if let Some(cfg) = settings {
        if let Some(def) = cfg.filter.get(name) {
            return apply_token_filter_def(def, tokens);
        }
    }
    match name {
        "lowercase" => tokens
            .into_iter()
            .map(|mut t| {
                t.text = t.text.to_lowercase();
                t
            })
            .collect(),
        "uppercase" => tokens
            .into_iter()
            .map(|mut t| {
                t.text = t.text.to_uppercase();
                t
            })
            .collect(),
        "trim" => tokens
            .into_iter()
            .map(|mut t| {
                t.text = t.text.trim().to_string();
                t
            })
            .filter(|t| !t.text.is_empty())
            .collect(),
        "asciifolding" => tokens
            .into_iter()
            .map(|mut t| {
                t.text = fold_ascii(&t.text);
                t
            })
            .collect(),
        "stop" => apply_stop_filter(tokens, EN_STOPWORDS),
        "porter_stem" | "stemmer" | "kstem" | "snowball" => tokens
            .into_iter()
            .map(|mut t| {
                t.text = simple_english_stem(&t.text);
                t
            })
            .collect(),
        "unique" => {
            let mut seen = HashSet::new();
            tokens
                .into_iter()
                .filter(|t| seen.insert(t.text.clone()))
                .collect()
        }
        "reverse" => tokens
            .into_iter()
            .map(|mut t| {
                t.text = t.text.chars().rev().collect();
                t
            })
            .collect(),
        _ => tokens,
    }
}

fn apply_token_filter_def(def: &Value, tokens: Vec<Token>) -> Vec<Token> {
    let kind = def.get("type").and_then(|v| v.as_str()).unwrap_or("");
    match kind {
        "lowercase" | "uppercase" | "trim" | "asciifolding" | "unique" | "reverse"
        | "porter_stem" | "kstem" | "snowball" => apply_token_filter(kind, tokens, None),
        "stemmer" => tokens
            .into_iter()
            .map(|mut t| {
                t.text = simple_english_stem(&t.text);
                t
            })
            .collect(),
        "stop" => {
            if let Some(sw) = def.get("stopwords") {
                filter_stopwords_from_value(tokens, sw)
            } else {
                apply_stop_filter(tokens, EN_STOPWORDS)
            }
        }
        "synonym" | "synonym_graph" => {
            let rules = def
                .get("synonyms")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str())
                        .map(|s| s.to_string())
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            apply_synonym_filter(tokens, &rules)
        }
        "length" => {
            let min = def.get("min").and_then(|v| v.as_u64()).unwrap_or(0) as usize;
            let max = def
                .get("max")
                .and_then(|v| v.as_u64())
                .unwrap_or(usize::MAX as u64) as usize;
            tokens
                .into_iter()
                .filter(|t| {
                    let len = t.text.chars().count();
                    len >= min && len <= max
                })
                .collect()
        }
        "ngram" | "edge_ngram" => {
            let min = def.get("min_gram").and_then(|v| v.as_u64()).unwrap_or(1).max(1) as usize;
            let max = (def.get("max_gram").and_then(|v| v.as_u64()).unwrap_or(4) as usize)
                .max(min)
                .min(min.saturating_add(20));
            let edge_only = kind == "edge_ngram";
            let mut out = Vec::new();
            for tok in tokens {
                let chars: Vec<char> = tok.text.chars().collect();
                let len = chars.len();
                if len < min {
                    continue;
                }
                if edge_only {
                    for g in min..=max.min(len) {
                        out.push(Token {
                            text: chars[..g].iter().collect(),
                            position: tok.position,
                            start_offset: tok.start_offset,
                            end_offset: tok.end_offset,
                        });
                    }
                } else {
                    for start in 0..len {
                        for g in min..=max {
                            if start + g <= len {
                                out.push(Token {
                                    text: chars[start..start + g].iter().collect(),
                                    position: tok.position,
                                    start_offset: tok.start_offset,
                                    end_offset: tok.end_offset,
                                });
                            }
                        }
                    }
                }
            }
            out
        }
        "pattern_replace" => {
            let pat = def.get("pattern").and_then(|v| v.as_str()).unwrap_or("");
            let repl = def.get("replacement").and_then(|v| v.as_str()).unwrap_or("");
            let Ok(re) = Regex::new(pat) else {
                return tokens;
            };
            tokens
                .into_iter()
                .map(|mut t| {
                    t.text = re.replace_all(&t.text, repl).to_string();
                    t
                })
                .filter(|t| !t.text.is_empty())
                .collect()
        }
        "shingle" => {
            let min = def
                .get("min_shingle_size")
                .and_then(|v| v.as_u64())
                .unwrap_or(2)
                .max(2) as usize;
            let max = (def
                .get("max_shingle_size")
                .and_then(|v| v.as_u64())
                .unwrap_or(2) as usize)
                .max(min)
                .min(min.saturating_add(10));
            let output_unigrams = def
                .get("output_unigrams")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let mut out = Vec::new();
            for i in 0..tokens.len() {
                if output_unigrams {
                    out.push(tokens[i].clone());
                }
                for size in min..=max {
                    if i + size <= tokens.len() {
                        let joined = tokens[i..i + size]
                            .iter()
                            .map(|t| t.text.as_str())
                            .collect::<Vec<_>>()
                            .join(" ");
                        out.push(Token {
                            text: joined,
                            position: tokens[i].position,
                            start_offset: tokens[i].start_offset,
                            end_offset: tokens[i + size - 1].end_offset,
                        });
                    }
                }
            }
            out
        }
        _ => tokens,
    }
}

fn filter_stopwords_from_value(tokens: Vec<Token>, sw: &Value) -> Vec<Token> {
    match sw {
        Value::String(s) if s == "_english_" => apply_stop_filter(tokens, EN_STOPWORDS),
        Value::String(s) if s == "_chinese_" => apply_stop_filter(tokens, ZH_STOPWORDS),
        Value::String(s) if s == "_none_" => tokens,
        Value::Array(arr) => {
            let set: HashSet<String> = arr
                .iter()
                .filter_map(|v| v.as_str())
                .map(|s| s.to_lowercase())
                .collect();
            tokens
                .into_iter()
                .filter(|t| !set.contains(&t.text.to_lowercase()))
                .collect()
        }
        _ => apply_stop_filter(tokens, EN_STOPWORDS),
    }
}

fn apply_stop_filter(tokens: Vec<Token>, list: &[&str]) -> Vec<Token> {
    tokens
        .into_iter()
        .filter(|t| {
            let low = t.text.to_lowercase();
            !list.iter().any(|w| *w == low)
        })
        .collect()
}

fn apply_synonym_filter(tokens: Vec<Token>, rules: &[String]) -> Vec<Token> {
    // Parse rules: "a, b => c" (explicit replacement) or "a, b, c" (bidirectional expansion)
    let mut replace_map: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut expand_map: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for rule in rules {
        if let Some((lhs, rhs)) = rule.split_once("=>") {
            let targets: Vec<String> = rhs
                .split(',')
                .map(|s| s.trim().to_lowercase())
                .filter(|s| !s.is_empty())
                .collect();
            for src in lhs.split(',').map(|s| s.trim().to_lowercase()) {
                if !src.is_empty() {
                    replace_map.entry(src).or_default().extend(targets.clone());
                }
            }
        } else {
            let group: Vec<String> = rule
                .split(',')
                .map(|s| s.trim().to_lowercase())
                .filter(|s| !s.is_empty())
                .collect();
            for term in &group {
                let entry = expand_map.entry(term.clone()).or_default();
                for other in &group {
                    if other != term && !entry.contains(other) {
                        entry.push(other.clone());
                    }
                }
            }
        }
    }

    let mut out = Vec::with_capacity(tokens.len());
    for tok in tokens {
        let key = tok.text.to_lowercase();
        if let Some(repls) = replace_map.get(&key) {
            for r in repls {
                out.push(Token {
                    text: r.clone(),
                    position: tok.position,
                    start_offset: tok.start_offset,
                    end_offset: tok.end_offset,
                });
            }
        } else {
            out.push(tok.clone());
            if let Some(syns) = expand_map.get(&key) {
                for s in syns {
                    out.push(Token {
                        text: s.clone(),
                        position: tok.position,
                        start_offset: tok.start_offset,
                        end_offset: tok.end_offset,
                    });
                }
            }
        }
    }
    out
}

fn fold_ascii(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            'á' | 'à' | 'â' | 'ä' | 'ã' | 'å' => 'a',
            'Á' | 'À' | 'Â' | 'Ä' | 'Ã' | 'Å' => 'A',
            'é' | 'è' | 'ê' | 'ë' => 'e',
            'É' | 'È' | 'Ê' | 'Ë' => 'E',
            'í' | 'ì' | 'î' | 'ï' => 'i',
            'Í' | 'Ì' | 'Î' | 'Ï' => 'I',
            'ó' | 'ò' | 'ô' | 'ö' | 'õ' | 'ø' => 'o',
            'Ó' | 'Ò' | 'Ô' | 'Ö' | 'Õ' | 'Ø' => 'O',
            'ú' | 'ù' | 'û' | 'ü' => 'u',
            'Ú' | 'Ù' | 'Û' | 'Ü' => 'U',
            'ñ' => 'n',
            'Ñ' => 'N',
            'ç' => 'c',
            'Ç' => 'C',
            'ý' | 'ÿ' => 'y',
            other => other,
        })
        .collect()
}

fn simple_english_stem(word: &str) -> String {
    let w = word.to_lowercase();
    if w.len() <= 3 {
        return w;
    }
    for (suffix, repl, min_stem) in [
        ("ies", "y", 2usize),
        ("ing", "", 3),
        ("ed", "", 3),
        ("es", "", 3),
        ("s", "", 3),
    ] {
        if let Some(stem) = w.strip_suffix(suffix) {
            if stem.len() >= min_stem && !(suffix == "s" && w.ends_with("ss")) {
                return format!("{stem}{repl}");
            }
        }
    }
    w
}

/// Converts token UTF-8 byte offsets into ES/Lucene-compatible UTF-16 code unit offsets.
/// O(1) zero-allocation fast path when `text` is pure ASCII.
#[inline]
fn remap_byte_offsets_to_utf16(text: &str, tokens: &mut [Token]) {
    if text.is_ascii() || tokens.is_empty() {
        return;
    }
    let mut b2u = vec![0usize; text.len() + 1];
    let mut u16_pos = 0usize;
    for (b_idx, ch) in text.char_indices() {
        let end_b = b_idx + ch.len_utf8();
        for slot in &mut b2u[b_idx..end_b] {
            *slot = u16_pos;
        }
        u16_pos += ch.len_utf16();
    }
    b2u[text.len()] = u16_pos;
    for tok in tokens {
        tok.start_offset = b2u.get(tok.start_offset).copied().unwrap_or(u16_pos);
        tok.end_offset = b2u.get(tok.end_offset).copied().unwrap_or(u16_pos);
    }
}

fn analyze_keyword(text: &str) -> Vec<Token> {
    if text.is_empty() {
        return Vec::new();
    }
    vec![Token {
        text: text.to_string(),
        position: 0,
        start_offset: 0,
        end_offset: text.encode_utf16().count(),
    }]
}

fn analyze_whitespace(text: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut pos = 0u32;
    let mut in_word = false;
    let mut start = 0usize;

    for (idx, ch) in text.char_indices() {
        if ch.is_whitespace() {
            if in_word {
                tokens.push(Token {
                    text: text[start..idx].to_string(),
                    position: pos,
                    start_offset: start,
                    end_offset: idx,
                });
                pos += 1;
                in_word = false;
            }
        } else if !in_word {
            start = idx;
            in_word = true;
        }
    }
    if in_word {
        tokens.push(Token {
            text: text[start..].to_string(),
            position: pos,
            start_offset: start,
            end_offset: text.len(),
        });
    }
    remap_byte_offsets_to_utf16(text, &mut tokens);
    tokens
}

fn analyze_simple(text: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut pos = 0u32;
    let mut start = None;

    for (idx, ch) in text.char_indices() {
        if ch.is_alphabetic() {
            if start.is_none() {
                start = Some(idx);
            }
        } else if let Some(s) = start.take() {
            tokens.push(Token {
                text: text[s..idx].to_lowercase(),
                position: pos,
                start_offset: s,
                end_offset: idx,
            });
            pos += 1;
        }
    }
    if let Some(s) = start {
        tokens.push(Token {
            text: text[s..].to_lowercase(),
            position: pos,
            start_offset: s,
            end_offset: text.len(),
        });
    }
    remap_byte_offsets_to_utf16(text, &mut tokens);
    tokens
}

fn analyze_pattern(text: &str, pattern: &str) -> Vec<Token> {
    let Ok(re) = Regex::new(pattern) else {
        return analyze_standard(text);
    };
    let mut tokens = Vec::new();
    let mut pos = 0u32;
    let mut last = 0usize;
    for m in re.find_iter(text) {
        if m.start() > last {
            let slice = &text[last..m.start()];
            tokens.push(Token {
                text: slice.to_string(),
                position: pos,
                start_offset: last,
                end_offset: m.start(),
            });
            pos += 1;
        }
        last = m.end();
    }
    if last < text.len() {
        tokens.push(Token {
            text: text[last..].to_string(),
            position: pos,
            start_offset: last,
            end_offset: text.len(),
        });
    }
    remap_byte_offsets_to_utf16(text, &mut tokens);
    tokens
}

fn analyze_path_hierarchy(text: &str, delim: &str) -> Vec<Token> {
    if text.is_empty() || delim.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut pos = 0u32;
    let mut search_from = if text.starts_with(delim) { delim.len() } else { 0 };
    while let Some(idx) = text[search_from..].find(delim) {
        let end = search_from + idx;
        if end > 0 {
            out.push(Token {
                text: text[..end].to_string(),
                position: pos,
                start_offset: 0,
                end_offset: end,
            });
            pos += 1;
        }
        search_from = end + delim.len();
    }
    if !text.is_empty() {
        out.push(Token {
            text: text.to_string(),
            position: pos,
            start_offset: 0,
            end_offset: text.len(),
        });
    }
    remap_byte_offsets_to_utf16(text, &mut out);
    out
}

/// Standard analyzer aligned with ES UAX#29: splits alphanumeric words, splits CJK by char, lowercases.
fn analyze_standard(text: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut pos = 0u32;
    for (byte_offset, word) in text.split_word_bound_indices() {
        if word.chars().all(|c| !c.is_alphanumeric()) {
            continue;
        }
        tokens.push(Token {
            text: word.to_lowercase(),
            position: pos,
            start_offset: byte_offset,
            end_offset: byte_offset + word.len(),
        });
        pos += 1;
    }
    remap_byte_offsets_to_utf16(text, &mut tokens);
    tokens
}

/// Built-in Chinese analyzer powered by jieba-rs, dropping punctuation and lowercasing ASCII tokens.
fn analyze_chinese(text: &str, search_mode: bool) -> Vec<Token> {
    let j = jieba();
    let raw_tokens = if search_mode {
        j.tokenize(text, jieba_rs::TokenizeMode::Search, false)
    } else {
        j.tokenize(text, jieba_rs::TokenizeMode::Default, false)
    };

    let mut char_to_utf16: Vec<usize> = Vec::with_capacity(text.chars().count() + 1);
    let mut u16_acc = 0usize;
    for ch in text.chars() {
        char_to_utf16.push(u16_acc);
        u16_acc += ch.len_utf16();
    }
    char_to_utf16.push(u16_acc);

    let mut tokens = Vec::with_capacity(raw_tokens.len());
    let mut pos = 0u32;
    for t in raw_tokens {
        if t.word.chars().all(|c| !c.is_alphanumeric()) {
            continue;
        }
        let start_offset = char_to_utf16.get(t.start).copied().unwrap_or(0);
        let end_offset = char_to_utf16.get(t.end).copied().unwrap_or(u16_acc);
        tokens.push(Token {
            text: t.word.to_lowercase(),
            position: pos,
            start_offset,
            end_offset,
        });
        pos += 1;
    }
    tokens
}

fn analyze_raw_ngram(text: &str, min_gram: usize, max_gram: usize, edge_only: bool) -> Vec<Token> {
    let chars: Vec<(usize, char)> = text.char_indices().collect();
    let len = chars.len();
    let mut out = Vec::new();
    let mut pos = 0u32;
    if len < min_gram {
        return out;
    }
    if edge_only {
        for g in min_gram..=max_gram.min(len) {
            let end_byte = if g == len { text.len() } else { chars[g].0 };
            out.push(Token {
                text: text[..end_byte].to_lowercase(),
                position: pos,
                start_offset: 0,
                end_offset: end_byte,
            });
            pos += 1;
        }
    } else {
        for start in 0..len {
            for g in min_gram..=max_gram {
                if start + g <= len {
                    let sb = chars[start].0;
                    let eb = if start + g == len {
                        text.len()
                    } else {
                        chars[start + g].0
                    };
                    out.push(Token {
                        text: text[sb..eb].to_lowercase(),
                        position: pos,
                        start_offset: sb,
                        end_offset: eb,
                    });
                    pos += 1;
                }
            }
        }
    }
    remap_byte_offsets_to_utf16(text, &mut out);
    out
}

fn analyze_ngram(text: &str, min_gram: usize, max_gram: usize, edge_only: bool) -> Vec<Token> {
    let base_tokens = analyze_standard(text);
    let mut out = Vec::new();
    let mut pos = 0u32;

    for tok in base_tokens {
        let chars: Vec<(usize, char)> = tok.text.char_indices().collect();
        let len = chars.len();
        if len < min_gram {
            out.push(Token {
                text: tok.text,
                position: pos,
                start_offset: tok.start_offset,
                end_offset: tok.end_offset,
            });
            pos += 1;
            continue;
        }
        if edge_only {
            for g in min_gram..=max_gram.min(len) {
                let end_byte = if g == len { tok.text.len() } else { chars[g].0 };
                out.push(Token {
                    text: tok.text[..end_byte].to_string(),
                    position: pos,
                    start_offset: tok.start_offset,
                    end_offset: tok.start_offset + end_byte,
                });
                pos += 1;
            }
        } else {
            for start in 0..len {
                for g in min_gram..=max_gram {
                    if start + g <= len {
                        let start_byte = chars[start].0;
                        let end_byte = if start + g == len {
                            tok.text.len()
                        } else {
                            chars[start + g].0
                        };
                        out.push(Token {
                            text: tok.text[start_byte..end_byte].to_string(),
                            position: pos,
                            start_offset: tok.start_offset + start_byte,
                            end_offset: tok.start_offset + end_byte,
                        });
                        pos += 1;
                    }
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_standard_analyzer() {
        let toks = AnalyzerRegistry::analyze("standard", "Hello RustSearch 8.15!");
        let words: Vec<&str> = toks.iter().map(|t| t.text.as_str()).collect();
        assert_eq!(words, vec!["hello", "rustsearch", "8.15"]);
    }

    #[test]
    fn test_chinese_ik_analyzers() {
        let smart = AnalyzerRegistry::analyze("ik_smart", "南京市长江大桥搜索引擎");
        assert!(smart.iter().any(|t| t.text == "搜索引擎"));
        let max_word = AnalyzerRegistry::analyze("ik_max_word", "中华人民共和国搜索引擎");
        assert!(max_word.len() >= 3);
    }

    #[test]
    fn test_custom_analysis_synonyms_html_strip_and_normalizer() {
        let settings = AnalysisSettings::from_es_json(&json!({
            "char_filter": {
                "no_html": { "type": "html_strip" }
            },
            "filter": {
                "my_syn": {
                    "type": "synonym",
                    "synonyms": ["es, elasticsearch => rustsearch", "fast, quick"]
                }
            },
            "analyzer": {
                "custom_search": {
                    "type": "custom",
                    "char_filter": ["no_html"],
                    "tokenizer": "standard",
                    "filter": ["lowercase", "asciifolding", "my_syn"]
                }
            },
            "normalizer": {
                "kw_norm": {
                    "filter": ["lowercase", "asciifolding", "trim"]
                }
            }
        }))
        .unwrap();

        let toks = AnalyzerRegistry::analyze_with_settings(
            "custom_search",
            "<b>Café ES</b> is fast",
            Some(&settings),
        );
        let words: Vec<&str> = toks.iter().map(|t| t.text.as_str()).collect();
        assert!(words.contains(&"cafe"));
        assert!(words.contains(&"rustsearch"));
        assert!(words.contains(&"quick"));

        let norm = AnalyzerRegistry::normalize("kw_norm", "  Café  ", Some(&settings));
        assert_eq!(norm, "cafe");
    }

    #[test]
    fn test_analyzer_shingle_zero_html_strip_and_ngram_bounds() {
        // 1. shingle with min_shingle_size: 0 must not underflow panic
        let settings = AnalysisSettings::from_es_json(&json!({
            "filter": {
                "bad_shingle": { "type": "shingle", "min_shingle_size": 0, "max_shingle_size": 2 }
            },
            "analyzer": {
                "shingle_a": { "type": "custom", "tokenizer": "standard", "filter": ["bad_shingle"] }
            }
        }))
        .unwrap();
        let toks = AnalyzerRegistry::analyze_with_settings("shingle_a", "hello world", Some(&settings));
        assert!(!toks.is_empty());

        // 2. strip_html must not swallow text after unclosed '<' and must not double-unescape `&amp;lt;`
        assert_eq!(strip_html("a < b and c").trim(), "a < b and c");
        assert_eq!(strip_html("&amp;lt;script&amp;gt;"), "&lt;script&gt;");
    }
}

#[cfg(test)]
#[path = "analyzer_tests.rs"]
mod analyzer_tests;
