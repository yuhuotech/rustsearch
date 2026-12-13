use crate::date::parse_date_to_millis;
use crate::script::{ScriptSpec, eval_bool_expr, execute_doc_script, get_dotted, get_or_create_dotted_mut};
use chrono::DateTime;
use regex::Regex;
use rs_common::{Result, RsError};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

const MAX_PIPELINE_DEPTH: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipelineOutcome {
    Keep,
    Dropped,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestPipeline {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub processors: Vec<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on_failure: Vec<Value>,
}

impl IngestPipeline {
    /// Executes all processors sequentially on a mutable JSON document (no nested pipeline lookup).
    pub fn apply(&self, doc: &mut Value) -> Result<PipelineOutcome> {
        self.apply_with_resolver(doc, &|_| None)
    }

    /// Executes all processors with nested `pipeline` processor lookup support and full `on_failure` handling.
    pub fn apply_with_resolver<F>(&self, doc: &mut Value, resolve: &F) -> Result<PipelineOutcome>
    where
        F: Fn(&str) -> Option<IngestPipeline>,
    {
        self.apply_with_resolver_depth(doc, resolve, 0)
    }

    fn apply_with_resolver_depth<F>(
        &self,
        doc: &mut Value,
        resolve: &F,
        depth: usize,
    ) -> Result<PipelineOutcome>
    where
        F: Fn(&str) -> Option<IngestPipeline>,
    {
        if depth > MAX_PIPELINE_DEPTH {
            return Err(RsError::IllegalArgument(format!(
                "ingest pipeline exceeded maximum nesting depth ({MAX_PIPELINE_DEPTH})"
            )));
        }
        for proc_val in &self.processors {
            match run_processor_entry(proc_val, doc, resolve, depth) {
                Ok(PipelineOutcome::Keep) => {}
                Ok(PipelineOutcome::Dropped) => return Ok(PipelineOutcome::Dropped),
                Err(err) => {
                    if !self.on_failure.is_empty() {
                        set_failure_metadata(doc, &err);
                        for fp in &self.on_failure {
                            if run_processor_entry(fp, doc, resolve, depth + 1)?
                                == PipelineOutcome::Dropped
                            {
                                return Ok(PipelineOutcome::Dropped);
                            }
                        }
                        return Ok(PipelineOutcome::Keep);
                    }
                    return Err(err);
                }
            }
        }
        Ok(PipelineOutcome::Keep)
    }
}

fn set_failure_metadata(doc: &mut Value, err: &RsError) {
    *get_or_create_dotted_mut(doc, "_ingest.on_failure_message") =
        Value::String(err.to_string());
}

fn run_processor_entry<F>(
    proc_val: &Value,
    doc: &mut Value,
    resolve: &F,
    depth: usize,
) -> Result<PipelineOutcome>
where
    F: Fn(&str) -> Option<IngestPipeline>,
{
    if depth > MAX_PIPELINE_DEPTH {
        return Err(RsError::IllegalArgument(format!(
            "ingest pipeline exceeded maximum nesting depth ({MAX_PIPELINE_DEPTH})"
        )));
    }
    let Some(obj) = proc_val.as_object() else {
        return Ok(PipelineOutcome::Keep);
    };
    let Some((kind, cfg)) = obj.iter().next() else {
        return Ok(PipelineOutcome::Keep);
    };
    let map = cfg.as_object().ok_or_else(|| {
        RsError::ParsingException(format!("processor [{kind}] config must be an object"))
    })?;

    // Conditional execution: `"if": "ctx.env == 'prod'"`
    if let Some(cond) = map.get("if").and_then(|v| v.as_str()) {
        let empty = Map::new();
        if !eval_bool_expr(cond, doc, &empty)? {
            return Ok(PipelineOutcome::Keep);
        }
    }

    let ignore_failure = map
        .get("ignore_failure")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let proc_on_failure = map.get("on_failure").and_then(|v| v.as_array());

    match apply_processor(kind, map, doc, resolve, depth) {
        Ok(outcome) => Ok(outcome),
        Err(err) => {
            if let Some(handlers) = proc_on_failure {
                set_failure_metadata(doc, &err);
                for h in handlers {
                    if run_processor_entry(h, doc, resolve, depth + 1)?
                        == PipelineOutcome::Dropped
                    {
                        return Ok(PipelineOutcome::Dropped);
                    }
                }
                Ok(PipelineOutcome::Keep)
            } else if ignore_failure {
                Ok(PipelineOutcome::Keep)
            } else {
                Err(err)
            }
        }
    }
}

fn apply_processor<F>(
    kind: &str,
    map: &Map<String, Value>,
    doc: &mut Value,
    resolve: &F,
    depth: usize,
) -> Result<PipelineOutcome>
where
    F: Fn(&str) -> Option<IngestPipeline>,
{
    let ignore_missing = map
        .get("ignore_missing")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    match kind {
        "set" => {
            let field = req_str(map, "field", kind)?;
            let value = map
                .get("value")
                .cloned()
                .ok_or_else(|| RsError::ParsingException("set processor missing 'value'".into()))?;
            let rendered = render_mustache_value(&value, doc);
            let override_val = map.get("override").and_then(|v| v.as_bool()).unwrap_or(true);
            if override_val || get_dotted(doc, &field).is_none() {
                *get_or_create_dotted_mut(doc, &field) = rendered;
            }
        }
        "append" => {
            let field = req_str(map, "field", kind)?;
            let raw_val = map
                .get("value")
                .cloned()
                .ok_or_else(|| RsError::ParsingException("append processor missing 'value'".into()))?;
            let allow_dup = map
                .get("allow_duplicates")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let items: Vec<Value> = match raw_val {
                Value::Array(arr) => arr
                    .into_iter()
                    .map(|v| render_mustache_value(&v, doc))
                    .collect(),
                other => vec![render_mustache_value(&other, doc)],
            };
            let target = get_or_create_dotted_mut(doc, &field);
            if !target.is_array() {
                if target.is_null() {
                    *target = Value::Array(Vec::new());
                } else {
                    let prev = target.clone();
                    *target = Value::Array(vec![prev]);
                }
            }
            let arr = target.as_array_mut().unwrap();
            for item in items {
                if allow_dup || !arr.contains(&item) {
                    arr.push(item);
                }
            }
        }
        "remove" => {
            if let Some(field) = map.get("field") {
                let fields: Vec<&str> = match field {
                    Value::String(s) => vec![s.as_str()],
                    Value::Array(arr) => arr.iter().filter_map(|v| v.as_str()).collect(),
                    _ => Vec::new(),
                };
                for f in fields {
                    remove_dotted(doc, f);
                }
            }
        }
        "rename" => {
            let field = req_str(map, "field", kind)?;
            let target = req_str(map, "target_field", kind)?;
            if let Some(val) = remove_dotted(doc, &field) {
                *get_or_create_dotted_mut(doc, &target) = val;
            } else if !ignore_missing {
                return Err(RsError::IllegalArgument(format!(
                    "rename processor: field [{field}] not present"
                )));
            }
        }
        "lowercase" => transform_string_field(doc, map, ignore_missing, |s| s.to_lowercase())?,
        "uppercase" => transform_string_field(doc, map, ignore_missing, |s| s.to_uppercase())?,
        "trim" => transform_string_field(doc, map, ignore_missing, |s| s.trim().to_string())?,
        "html_strip" => transform_string_field(doc, map, ignore_missing, strip_html_tags)?,
        "urldecode" => transform_string_field(doc, map, ignore_missing, percent_decode)?,
        "split" => {
            let field = req_str(map, "field", kind)?;
            let sep = req_str(map, "separator", kind)?;
            let target = map
                .get("target_field")
                .and_then(|v| v.as_str())
                .unwrap_or(&field)
                .to_string();
            if let Some(s) = get_dotted(doc, &field)
                .and_then(|v| v.as_str())
                .map(|x| x.to_string())
            {
                let parts: Vec<Value> = match Regex::new(&sep) {
                    Ok(re) => re.split(&s).map(|p| Value::String(p.to_string())).collect(),
                    Err(_) => s.split(&sep).map(|p| Value::String(p.to_string())).collect(),
                };
                *get_or_create_dotted_mut(doc, &target) = Value::Array(parts);
            } else if !ignore_missing {
                return Err(RsError::IllegalArgument(format!("split: missing [{field}]")));
            }
        }
        "join" => {
            let field = req_str(map, "field", kind)?;
            let sep = req_str(map, "separator", kind)?;
            let target = map
                .get("target_field")
                .and_then(|v| v.as_str())
                .unwrap_or(&field)
                .to_string();
            if let Some(arr) = get_dotted(doc, &field).and_then(|v| v.as_array()).cloned() {
                let joined = arr
                    .iter()
                    .map(|v| match v {
                        Value::String(s) => s.clone(),
                        other => other.to_string(),
                    })
                    .collect::<Vec<_>>()
                    .join(&sep);
                *get_or_create_dotted_mut(doc, &target) = Value::String(joined);
            } else if !ignore_missing {
                return Err(RsError::IllegalArgument(format!("join: missing array [{field}]")));
            }
        }
        "gsub" => {
            let pat = req_str(map, "pattern", kind)?;
            let repl = req_str(map, "replacement", kind)?;
            let re = Regex::new(&pat)
                .map_err(|e| RsError::ParsingException(format!("gsub invalid regex: {e}")))?;
            transform_string_field(doc, map, ignore_missing, |s| {
                re.replace_all(s, repl.as_str()).to_string()
            })?;
        }
        "convert" => {
            let field = req_str(map, "field", kind)?;
            let target = map
                .get("target_field")
                .and_then(|v| v.as_str())
                .unwrap_or(&field)
                .to_string();
            let ctype = req_str(map, "type", kind)?;
            if let Some(val) = get_dotted(doc, &field).cloned() {
                let converted = convert_value(&val, &ctype)?;
                *get_or_create_dotted_mut(doc, &target) = converted;
            } else if !ignore_missing {
                return Err(RsError::IllegalArgument(format!(
                    "convert: field [{field}] missing"
                )));
            }
        }
        "bytes" => {
            let field = req_str(map, "field", kind)?;
            let target = map
                .get("target_field")
                .and_then(|v| v.as_str())
                .unwrap_or(&field)
                .to_string();
            if let Some(s) = get_dotted(doc, &field)
                .and_then(|v| v.as_str())
                .map(|x| x.to_string())
            {
                let parsed = parse_human_bytes(&s)?;
                *get_or_create_dotted_mut(doc, &target) = json!(parsed);
            } else if !ignore_missing {
                return Err(RsError::IllegalArgument(format!("bytes: missing [{field}]")));
            }
        }
        "json" => {
            let field = req_str(map, "field", kind)?;
            let target = map
                .get("target_field")
                .and_then(|v| v.as_str())
                .unwrap_or(&field)
                .to_string();
            if let Some(s) = get_dotted(doc, &field)
                .and_then(|v| v.as_str())
                .map(|x| x.to_string())
            {
                let parsed: Value = serde_json::from_str(&s).map_err(|e| {
                    RsError::ParsingException(format!("json processor failed on [{field}]: {e}"))
                })?;
                *get_or_create_dotted_mut(doc, &target) = parsed;
            } else if !ignore_missing {
                return Err(RsError::IllegalArgument(format!("json: missing [{field}]")));
            }
        }
        "date" => {
            let field = req_str(map, "field", kind)?;
            let target = map
                .get("target_field")
                .and_then(|v| v.as_str())
                .unwrap_or("@timestamp")
                .to_string();
            if let Some(s) = get_dotted(doc, &field)
                .and_then(|v| v.as_str())
                .map(|x| x.to_string())
            {
                if let Some(ms) = parse_date_to_millis(&s) {
                    if let Some(dt) = DateTime::from_timestamp_millis(ms) {
                        *get_or_create_dotted_mut(doc, &target) = Value::String(dt.to_rfc3339());
                    }
                }
            }
        }
        "grok" => {
            let field = req_str(map, "field", kind)?;
            let patterns: Vec<String> = map
                .get("patterns")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default();
            if let Some(text) = get_dotted(doc, &field)
                .and_then(|v| v.as_str())
                .map(|x| x.to_string())
            {
                for pat in patterns {
                    let regex_str = expand_grok_pattern(&pat);
                    if let Ok(re) = Regex::new(&regex_str) {
                        if let Some(caps) = re.captures(&text) {
                            for name in re.capture_names().flatten() {
                                if let Some(m) = caps.name(name) {
                                    let val_str = m.as_str();
                                    let val = if is_canonical_integer(val_str) {
                                        if let Ok(i) = val_str.parse::<i64>() {
                                            Value::from(i)
                                        } else {
                                            Value::String(val_str.to_string())
                                        }
                                    } else {
                                        Value::String(val_str.to_string())
                                    };
                                    *get_or_create_dotted_mut(doc, name) = val;
                                }
                            }
                            break;
                        }
                    }
                }
            }
        }
        "dissect" => {
            let field = req_str(map, "field", kind)?;
            let pattern = req_str(map, "pattern", kind)?;
            if let Some(text) = get_dotted(doc, &field)
                .and_then(|v| v.as_str())
                .map(|x| x.to_string())
            {
                let extracted = run_dissect(&pattern, &text)?;
                for (k, v) in extracted {
                    if !k.is_empty() {
                        *get_or_create_dotted_mut(doc, &k) = Value::String(v);
                    }
                }
            } else if !ignore_missing {
                return Err(RsError::IllegalArgument(format!("dissect: missing [{field}]")));
            }
        }
        "kv" => {
            let field = req_str(map, "field", kind)?;
            let field_split = map
                .get("field_split")
                .and_then(|v| v.as_str())
                .unwrap_or(" ");
            let value_split = map
                .get("value_split")
                .and_then(|v| v.as_str())
                .unwrap_or("=");
            let target = map.get("target_field").and_then(|v| v.as_str());
            if let Some(text) = get_dotted(doc, &field)
                .and_then(|v| v.as_str())
                .map(|x| x.to_string())
            {
                let mut pairs = Map::new();
                for part in text.split(field_split) {
                    if let Some((k, v)) = part.split_once(value_split) {
                        let key = k.trim().trim_matches('"');
                        let val = v.trim().trim_matches('"');
                        if !key.is_empty() {
                            pairs.insert(key.to_string(), Value::String(val.to_string()));
                        }
                    }
                }
                if let Some(tf) = target {
                    *get_or_create_dotted_mut(doc, tf) = Value::Object(pairs);
                } else {
                    for (k, v) in pairs {
                        *get_or_create_dotted_mut(doc, &k) = v;
                    }
                }
            } else if !ignore_missing {
                return Err(RsError::IllegalArgument(format!("kv: missing [{field}]")));
            }
        }
        "user_agent" => {
            let field = req_str(map, "field", kind)?;
            let target = map
                .get("target_field")
                .and_then(|v| v.as_str())
                .unwrap_or("user_agent");
            if let Some(ua) = get_dotted(doc, &field)
                .and_then(|v| v.as_str())
                .map(|x| x.to_string())
            {
                *get_or_create_dotted_mut(doc, target) = parse_user_agent(&ua);
            } else if !ignore_missing {
                return Err(RsError::IllegalArgument(format!("user_agent: missing [{field}]")));
            }
        }
        "geoip" => {
            let field = req_str(map, "field", kind)?;
            let target = map
                .get("target_field")
                .and_then(|v| v.as_str())
                .unwrap_or("geoip");
            if let Some(ip) = get_dotted(doc, &field)
                .and_then(|v| v.as_str())
                .map(|x| x.to_string())
            {
                *get_or_create_dotted_mut(doc, target) = lookup_geoip_basic(&ip);
            } else if !ignore_missing {
                return Err(RsError::IllegalArgument(format!("geoip: missing [{field}]")));
            }
        }
        "fingerprint" => {
            let fields: Vec<String> = map
                .get("fields")
                .and_then(|v| v.as_array())
                .map(|a| {
                    a.iter()
                        .filter_map(|x| x.as_str().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default();
            let target = map
                .get("target_field")
                .and_then(|v| v.as_str())
                .unwrap_or("fingerprint");
            let mut hasher = Sha256::new();
            for f in &fields {
                hasher.update(f.as_bytes());
                hasher.update(b":");
                if let Some(v) = get_dotted(doc, f) {
                    hasher.update(v.to_string().as_bytes());
                }
                hasher.update(b"|");
            }
            let digest = hex::encode(hasher.finalize());
            *get_or_create_dotted_mut(doc, target) = Value::String(digest);
        }
        "dot_expander" => {
            let field = req_str(map, "field", kind)?;
            if let Some(obj) = doc.as_object_mut() {
                if let Some(val) = obj.remove(&field) {
                    *get_or_create_dotted_mut(doc, &field) = val;
                }
            }
        }
        "drop" => {
            return Ok(PipelineOutcome::Dropped);
        }
        "fail" => {
            let msg = map
                .get("message")
                .map(|v| render_mustache_value(v, doc))
                .and_then(|v| v.as_str().map(|s| s.to_string()))
                .unwrap_or_else(|| "pipeline fail processor triggered".to_string());
            return Err(RsError::IllegalArgument(msg));
        }
        "pipeline" => {
            let raw_name = req_str(map, "name", kind)?;
            let rendered = render_mustache_str(&raw_name, doc);
            if let Some(sub) = resolve(&rendered) {
                return sub.apply_with_resolver_depth(doc, resolve, depth + 1);
            }
            return Err(RsError::IllegalArgument(format!(
                "nested pipeline [{rendered}] not found"
            )));
        }
        "foreach" => {
            let field = req_str(map, "field", kind)?;
            let inner_proc = map
                .get("processor")
                .ok_or_else(|| RsError::ParsingException("foreach missing 'processor'".into()))?;
            if let Some(arr) = get_dotted(doc, &field).and_then(|v| v.as_array()).cloned() {
                let mut out_arr = Vec::with_capacity(arr.len());
                for item in arr {
                    let mut temp = json!({"_ingest": {"_value": item}});
                    let _ = run_processor_entry(inner_proc, &mut temp, resolve, depth + 1)?;
                    out_arr.push(
                        get_dotted(&temp, "_ingest._value")
                            .cloned()
                            .unwrap_or(Value::Null),
                    );
                }
                *get_or_create_dotted_mut(doc, &field) = Value::Array(out_arr);
            }
        }
        "script" => {
            let spec = ScriptSpec::from_es_json(&Value::Object(map.clone()))?;
            execute_doc_script(doc, &spec)?;
        }
        other => {
            return Err(RsError::ParsingException(format!(
                "unsupported ingest processor [{other}]"
            )));
        }
    }
    Ok(PipelineOutcome::Keep)
}

fn render_mustache_value(val: &Value, doc: &Value) -> Value {
    match val {
        Value::String(s) if s.contains("{{") => Value::String(render_mustache_str(s, doc)),
        other => other.clone(),
    }
}

fn render_mustache_str(tpl: &str, doc: &Value) -> String {
    let re = Regex::new(r"\{\{\s*([a-zA-Z0-9_.\-]+)\s*\}\}").unwrap();
    re.replace_all(tpl, |caps: &regex::Captures| {
        let path = caps.get(1).map(|m| m.as_str()).unwrap_or("");
        match get_dotted(doc, path) {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Number(n)) => n.to_string(),
            Some(Value::Bool(b)) => b.to_string(),
            Some(other) => other.to_string(),
            None => String::new(),
        }
    })
    .to_string()
}

fn run_dissect(pattern: &str, text: &str) -> Result<Vec<(String, String)>> {
    // Convert `%{field1} %{field2} - %{field3}` into sequential delimiter matching
    let re = Regex::new(r"%\{([^}]*)\}").unwrap();
    let mut keys = Vec::new();
    let mut delims = Vec::new();
    let mut last = 0usize;
    for m in re.captures_iter(pattern) {
        let full = m.get(0).unwrap();
        delims.push(&pattern[last..full.start()]);
        keys.push(m.get(1).unwrap().as_str().trim().to_string());
        last = full.end();
    }
    delims.push(&pattern[last..]);

    let mut cursor = text;
    if !delims[0].is_empty() {
        cursor = cursor.strip_prefix(delims[0]).ok_or_else(|| {
            RsError::IllegalArgument(format!("dissect pattern [{pattern}] failed to match prefix"))
        })?;
    }
    let mut out = Vec::with_capacity(keys.len());
    for (idx, key) in keys.iter().enumerate() {
        let next_delim = delims[idx + 1];
        let val = if next_delim.is_empty() {
            let v = cursor.to_string();
            cursor = "";
            v
        } else if let Some(pos) = cursor.find(next_delim) {
            let v = cursor[..pos].to_string();
            cursor = &cursor[pos + next_delim.len()..];
            v
        } else {
            return Err(RsError::IllegalArgument(format!(
                "dissect pattern [{pattern}] failed to find delimiter [{next_delim}]"
            )));
        };
        if !key.is_empty() {
            out.push((key.clone(), val));
        }
    }
    Ok(out)
}

fn convert_value(val: &Value, ctype: &str) -> Result<Value> {
    let raw = match val {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        other => other.to_string(),
    };
    match ctype {
        "integer" | "long" => raw
            .parse::<i64>()
            .ok()
            .or_else(|| {
                raw.parse::<f64>()
                    .ok()
                    .filter(|f| f.is_finite())
                    .map(|f| f as i64)
            })
            .map(|i| json!(i))
            .ok_or_else(|| RsError::IllegalArgument(format!("cannot convert [{raw}] to {ctype}"))),
        "float" | "double" => raw
            .parse::<f64>()
            .ok()
            .filter(|f| f.is_finite())
            .map(|f| json!(f))
            .ok_or_else(|| RsError::IllegalArgument(format!("cannot convert [{raw}] to {ctype}"))),
        "boolean" => match raw.to_lowercase().as_str() {
            "true" | "1" | "yes" => Ok(Value::Bool(true)),
            "false" | "0" | "no" => Ok(Value::Bool(false)),
            _ => Err(RsError::IllegalArgument(format!(
                "cannot convert [{raw}] to boolean"
            ))),
        },
        "string" => Ok(Value::String(raw)),
        "auto" => {
            if let Ok(i) = raw.parse::<i64>() {
                Ok(json!(i))
            } else if let Ok(f) = raw.parse::<f64>() {
                Ok(json!(f))
            } else if raw.eq_ignore_ascii_case("true") {
                Ok(Value::Bool(true))
            } else if raw.eq_ignore_ascii_case("false") {
                Ok(Value::Bool(false))
            } else {
                Ok(Value::String(raw))
            }
        }
        other => Err(RsError::IllegalArgument(format!(
            "unsupported convert type [{other}]"
        ))),
    }
}

fn parse_human_bytes(s: &str) -> Result<u64> {
    let low = s.trim().to_ascii_lowercase();
    let idx = low
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(low.len());
    let num: f64 = low[..idx]
        .parse()
        .map_err(|_| RsError::IllegalArgument(format!("invalid byte size [{s}]")))?;
    let unit = low[idx..].trim();
    let mult = match unit {
        "" | "b" => 1.0,
        "kb" | "k" => 1024.0,
        "mb" | "m" => 1024.0 * 1024.0,
        "gb" | "g" => 1024.0 * 1024.0 * 1024.0,
        "tb" | "t" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        _ => return Err(RsError::IllegalArgument(format!("unknown byte unit [{unit}]"))),
    };
    Ok((num * mult).round() as u64)
}

fn strip_html_tags(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut in_tag = false;
    for c in input.chars() {
        match c {
            '<' => in_tag = true,
            '>' => in_tag = false,
            _ if !in_tag => out.push(c),
            _ => {}
        }
    }
    out
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex_str) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(b) = u8::from_str_radix(hex_str, 16) {
                    out.push(b);
                    i += 3;
                    continue;
                }
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

fn parse_user_agent(ua: &str) -> Value {
    let browser = if ua.contains("Edg/") {
        "Edge"
    } else if ua.contains("Chrome/") {
        "Chrome"
    } else if ua.contains("Firefox/") {
        "Firefox"
    } else if ua.contains("Safari/") {
        "Safari"
    } else if ua.contains("curl/") {
        "curl"
    } else {
        "Other"
    };
    let os = if ua.contains("Mac OS X") || ua.contains("Macintosh") {
        "macOS"
    } else if ua.contains("Windows") {
        "Windows"
    } else if ua.contains("Android") {
        "Android"
    } else if ua.contains("iPhone") || ua.contains("iPad") {
        "iOS"
    } else if ua.contains("Linux") {
        "Linux"
    } else {
        "Other"
    };
    let device = if ua.contains("Mobile") || ua.contains("iPhone") || ua.contains("Android") {
        "Mobile"
    } else {
        "Desktop"
    };
    json!({
        "original": ua,
        "name": browser,
        "os": { "name": os },
        "device": { "name": device }
    })
}

fn lookup_geoip_basic(ip: &str) -> Value {
    if crate::geo::ip_in_cidr(ip, "10.0.0.0/8")
        || crate::geo::ip_in_cidr(ip, "172.16.0.0/12")
        || crate::geo::ip_in_cidr(ip, "192.168.0.0/16")
        || crate::geo::ip_in_cidr(ip, "127.0.0.0/8")
    {
        return json!({
            "ip": ip,
            "country_iso_code": "PRIVATE",
            "city_name": "Internal",
            "location": { "lat": 0.0, "lon": 0.0 }
        });
    }
    json!({
        "ip": ip,
        "country_iso_code": "UNSPECIFIED",
        "location": { "lat": 0.0, "lon": 0.0 }
    })
}

fn transform_string_field<F: Fn(&str) -> String>(
    doc: &mut Value,
    map: &Map<String, Value>,
    ignore_missing: bool,
    f: F,
) -> Result<()> {
    let field = req_str(map, "field", "string_transform")?;
    let target = map
        .get("target_field")
        .and_then(|v| v.as_str())
        .unwrap_or(&field)
        .to_string();
    if let Some(s) = get_dotted(doc, &field)
        .and_then(|v| v.as_str())
        .map(|x| x.to_string())
    {
        *get_or_create_dotted_mut(doc, &target) = Value::String(f(&s));
    } else if !ignore_missing {
        return Err(RsError::IllegalArgument(format!(
            "processor: field [{field}] missing or not string"
        )));
    }
    Ok(())
}

fn remove_dotted(val: &mut Value, path: &str) -> Option<Value> {
    let parts: Vec<&str> = path.split('.').collect();
    if parts.is_empty() {
        return None;
    }
    let mut cur = val;
    for p in &parts[..parts.len() - 1] {
        cur = cur.as_object_mut()?.get_mut(*p)?;
    }
    cur.as_object_mut()?.remove(*parts.last().unwrap())
}

fn req_str(map: &Map<String, Value>, key: &str, ctx: &str) -> Result<String> {
    map.get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .ok_or_else(|| RsError::ParsingException(format!("processor [{ctx}] missing '{key}'")))
}

/// Returns true only for canonical base-10 integers without leading zeros (so "00123" stays a String).
fn is_canonical_integer(s: &str) -> bool {
    let digits = s.strip_prefix('-').unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    digits.len() == 1 || !digits.starts_with('0')
}

fn expand_grok_pattern(pat: &str) -> String {
    let token_re = Regex::new(r"%\{([A-Z0-9_]+)(?::([a-zA-Z0-9_]+))?\}").unwrap();
    token_re
        .replace_all(pat, |caps: &regex::Captures| {
            let kind = caps.get(1).map(|m| m.as_str()).unwrap_or("DATA");
            let sub = match kind {
                "IP" | "IPV4" => r"(?:\d{1,3}\.){3}\d{1,3}",
                "INT" | "NUMBER" => r"-?\d+(?:\.\d+)?",
                "WORD" => r"\w+",
                "NOTSPACE" => r"\S+",
                "SPACE" => r"\s*",
                "TIMESTAMP_ISO8601" => {
                    r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?"
                }
                "GREEDYDATA" => r".*",
                _ => r".*?",
            };
            if let Some(name) = caps.get(2) {
                format!("(?P<{}>{})", name.as_str(), sub)
            } else {
                format!("(?:{sub})")
            }
        })
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_ingest_pipeline_grok_set_lowercase_script() {
        let pipe: IngestPipeline = serde_json::from_value(json!({
            "description": "access log parser",
            "processors": [
                {
                    "grok": {
                        "field": "raw",
                        "patterns": ["%{IP:client_ip} %{WORD:method} %{NOTSPACE:path} %{NUMBER:status}"]
                    }
                },
                { "lowercase": { "field": "method" } },
                { "set": { "field": "env", "value": "prod" } },
                { "script": { "source": "ctx._source.is_ok = params.ok", "params": { "ok": true } } }
            ]
        }))
        .unwrap();

        let mut doc = json!({"raw": "10.0.0.5 GET /api/orders 200"});
        assert_eq!(pipe.apply(&mut doc).unwrap(), PipelineOutcome::Keep);
        assert_eq!(doc["client_ip"], "10.0.0.5");
        assert_eq!(doc["method"], "get");
        assert_eq!(doc["path"], "/api/orders");
        assert_eq!(doc["status"], 200);
        assert_eq!(doc["env"], "prod");
        assert_eq!(doc["is_ok"], true);
    }

    #[test]
    fn test_ingest_advanced_dissect_kv_if_on_failure_mustache_drop() {
        let pipe: IngestPipeline = serde_json::from_value(json!({
            "processors": [
                { "dissect": { "field": "msg", "pattern": "%{svc} | %{kv_part}" } },
                { "kv": { "field": "kv_part", "field_split": "&", "value_split": "=" } },
                { "convert": { "field": "code", "type": "integer" } },
                { "set": { "field": "label", "value": "{{svc}}-{{code}}" } },
                { "drop": { "if": "ctx.code == 404" } },
                { "convert": { "field": "bad_num", "type": "integer", "ignore_missing": false, "on_failure": [
                    { "set": { "field": "recovered", "value": true } }
                ]}}
            ]
        }))
        .unwrap();

        let mut ok_doc = json!({"msg": "auth | code=200&user=alice", "bad_num": "NaN"});
        assert_eq!(pipe.apply(&mut ok_doc).unwrap(), PipelineOutcome::Keep);
        assert_eq!(ok_doc["svc"], "auth");
        assert_eq!(ok_doc["code"], 200);
        assert_eq!(ok_doc["label"], "auth-200");
        assert_eq!(ok_doc["recovered"], true);

        let mut drop_doc = json!({"msg": "auth | code=404&user=bob"});
        assert_eq!(pipe.apply(&mut drop_doc).unwrap(), PipelineOutcome::Dropped);
    }

    #[test]
    fn test_pipeline_recursion_limit_and_grok_leading_zeros() {
        // 1. Self-recursive pipeline must fail cleanly instead of stack-overflowing
        let loop_pipe: IngestPipeline = serde_json::from_value(json!({
            "processors": [{ "pipeline": { "name": "self_loop" } }]
        }))
        .unwrap();
        let mut doc = json!({"a": 1});
        let res = loop_pipe.apply_with_resolver(&mut doc, &|name| {
            if name == "self_loop" {
                Some(loop_pipe.clone())
            } else {
                None
            }
        });
        assert!(res.is_err(), "recursive pipeline should return error");

        // 2. Grok must NOT destroy leading zeros (e.g. zip codes / IDs like "00123")
        let grok_pipe: IngestPipeline = serde_json::from_value(json!({
            "processors": [{
                "grok": {
                    "field": "raw",
                    "patterns": ["%{WORD:zip} %{NUMBER:status}"]
                }
            }]
        }))
        .unwrap();
        let mut d2 = json!({"raw": "00123 200"});
        grok_pipe.apply(&mut d2).unwrap();
        assert_eq!(d2["zip"], json!("00123"), "grok destroyed leading zeros");
        assert_eq!(d2["status"], json!(200));
    }
}

#[cfg(test)]
#[path = "pipeline_tests.rs"]
mod pipeline_tests;
