use crate::date::parse_date_to_millis;
use crate::script::{ScriptSpec, execute_doc_script, get_dotted, get_or_create_dotted_mut};
use chrono::DateTime;
use regex::Regex;
use rs_common::{Result, RsError};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestPipeline {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub processors: Vec<Value>,
}

impl IngestPipeline {
    /// Executes all processors sequentially on a mutable JSON document.
    pub fn apply(&self, doc: &mut Value) -> Result<()> {
        for proc_val in &self.processors {
            let Some(obj) = proc_val.as_object() else {
                continue;
            };
            let Some((kind, cfg)) = obj.iter().next() else {
                continue;
            };
            apply_processor(kind, cfg, doc)?;
        }
        Ok(())
    }
}

fn apply_processor(kind: &str, cfg: &Value, doc: &mut Value) -> Result<()> {
    let map = cfg.as_object().ok_or_else(|| {
        RsError::ParsingException(format!("processor [{kind}] config must be an object"))
    })?;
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
            let override_val = map.get("override").and_then(|v| v.as_bool()).unwrap_or(true);
            if override_val || get_dotted(doc, &field).is_none() {
                *get_or_create_dotted_mut(doc, &field) = value;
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
        "split" => {
            let field = req_str(map, "field", kind)?;
            let sep = req_str(map, "separator", kind)?;
            let target = map
                .get("target_field")
                .and_then(|v| v.as_str())
                .unwrap_or(&field)
                .to_string();
            if let Some(s) = get_dotted(doc, &field).and_then(|v| v.as_str()).map(|x| x.to_string())
            {
                let re = Regex::new(&sep).unwrap_or_else(|_| Regex::new(&regex::escape(&sep)).unwrap());
                let parts: Vec<Value> = re.split(&s).map(|p| Value::String(p.to_string())).collect();
                *get_or_create_dotted_mut(doc, &target) = Value::Array(parts);
            } else if !ignore_missing {
                return Err(RsError::IllegalArgument(format!("split: missing [{field}]")));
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
        "json" => {
            let field = req_str(map, "field", kind)?;
            let target = map
                .get("target_field")
                .and_then(|v| v.as_str())
                .unwrap_or(&field)
                .to_string();
            if let Some(s) = get_dotted(doc, &field).and_then(|v| v.as_str()).map(|x| x.to_string())
            {
                let parsed: Value = serde_json::from_str(&s).map_err(|e| {
                    RsError::ParsingException(format!("json processor failed on [{field}]: {e}"))
                })?;
                *get_or_create_dotted_mut(doc, &target) = parsed;
            }
        }
        "date" => {
            let field = req_str(map, "field", kind)?;
            let target = map
                .get("target_field")
                .and_then(|v| v.as_str())
                .unwrap_or("@timestamp")
                .to_string();
            if let Some(s) = get_dotted(doc, &field).and_then(|v| v.as_str()).map(|x| x.to_string())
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
            if let Some(text) = get_dotted(doc, &field).and_then(|v| v.as_str()).map(|x| x.to_string())
            {
                for pat in patterns {
                    let regex_str = expand_grok_pattern(&pat);
                    if let Ok(re) = Regex::new(&regex_str) {
                        if let Some(caps) = re.captures(&text) {
                            for name in re.capture_names().flatten() {
                                if let Some(m) = caps.name(name) {
                                    let val_str = m.as_str();
                                    let val = if let Ok(i) = val_str.parse::<i64>() {
                                        Value::from(i)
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
        "script" => {
            let spec = ScriptSpec::from_es_json(cfg)?;
            execute_doc_script(doc, &spec)?;
        }
        other => {
            return Err(RsError::ParsingException(format!(
                "unsupported ingest processor [{other}]"
            )));
        }
    }
    Ok(())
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
    if let Some(s) = get_dotted(doc, &field).and_then(|v| v.as_str()).map(|x| x.to_string()) {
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

/// Expands common Grok tokens like `%{IP:client_ip}`, `%{NUMBER:status}`, `%{WORD:method}`, `%{DATA:msg}`, `%{GREEDYDATA:rest}`.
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
                "TIMESTAMP_ISO8601" => r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?",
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
        pipe.apply(&mut doc).unwrap();
        assert_eq!(doc["client_ip"], "10.0.0.5");
        assert_eq!(doc["method"], "get");
        assert_eq!(doc["path"], "/api/orders");
        assert_eq!(doc["status"], 200);
        assert_eq!(doc["env"], "prod");
        assert_eq!(doc["is_ok"], true);
    }
}
