use rs_common::{Result, RsError};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

/// Lightweight sandboxed script engine covering the highest-frequency Elasticsearch Painless subset
/// without requiring a JVM:
/// - Document mutations (`ctx._source.field = expr`, `+=`, `-=`, `*=`, `.add(expr)`, `.remove('field')`)
/// - Numeric / boolean expressions (`doc['price'].value * params.rate + 10`, `params.total > 100`)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScriptSpec {
    pub source: String,
    #[serde(default)]
    pub lang: Option<String>,
    #[serde(default)]
    pub params: Map<String, Value>,
}

impl ScriptSpec {
    pub fn from_es_json(val: &Value) -> Result<Self> {
        if let Some(s) = val.as_str() {
            return Ok(Self {
                source: s.to_string(),
                lang: Some("painless".into()),
                params: Map::new(),
            });
        }
        let obj = val
            .as_object()
            .ok_or_else(|| RsError::ParsingException("script must be string or object".into()))?;
        let source = obj
            .get("source")
            .or_else(|| obj.get("inline"))
            .and_then(|v| v.as_str())
            .ok_or_else(|| RsError::ParsingException("script missing 'source'".into()))?
            .to_string();
        let lang = obj
            .get("lang")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let params = obj
            .get("params")
            .and_then(|v| v.as_object())
            .cloned()
            .unwrap_or_default();
        Ok(Self {
            source,
            lang,
            params,
        })
    }
}

/// Applies mutation statements onto a document `_source` JSON object (for `_update`, `_update_by_query`, Ingest `script`).
pub fn execute_doc_script(doc: &mut Value, script: &ScriptSpec) -> Result<()> {
    if !doc.is_object() {
        return Err(RsError::IllegalArgument("script target document must be a JSON object".into()));
    }
    for raw_stmt in script.source.split(';') {
        let stmt = raw_stmt.trim();
        if stmt.is_empty() {
            continue;
        }
        exec_single_statement(doc, stmt, &script.params)?;
    }
    Ok(())
}

fn exec_single_statement(doc: &mut Value, stmt: &str, params: &Map<String, Value>) -> Result<()> {
    // 1. ctx._source.remove('field') or ctx._source.remove("field")
    if let Some(rest) = stmt.strip_prefix("ctx._source.remove(") {
        if let Some(inner) = rest.strip_suffix(')') {
            let key = inner.trim().trim_matches('\'').trim_matches('"');
            if let Some(map) = doc.as_object_mut() {
                map.remove(key);
            }
            return Ok(());
        }
    }

    // 2. ctx._source.<field>.add(<expr>)
    if let Some(rest) = stmt.strip_prefix("ctx._source.") {
        if let Some(add_idx) = rest.find(".add(") {
            if rest.ends_with(')') {
                let path = &rest[..add_idx];
                let expr = &rest[add_idx + 5..rest.len() - 1];
                let val = eval_value_expr(expr, doc, params)?;
                let target = get_or_create_dotted_mut(doc, path);
                match target {
                    Value::Array(arr) => arr.push(val),
                    Value::Null => *target = Value::Array(vec![val]),
                    other => {
                        let prev = other.clone();
                        *other = Value::Array(vec![prev, val]);
                    }
                }
                return Ok(());
            }
        }
    }

    // 3. Compound assignment: +=, -=, *=, /=
    for op in ["+=", "-=", "*=", "/="] {
        if let Some((lhs, rhs)) = stmt.split_once(op) {
            let path = lhs
                .trim()
                .strip_prefix("ctx._source.")
                .ok_or_else(|| {
                    RsError::ParsingException(format!("script LHS must start with ctx._source.: {stmt}"))
                })?
                .trim();
            let rhs_num = eval_numeric_expr(rhs.trim(), doc, params)?;
            let cur_val = get_dotted(doc, path).and_then(val_as_f64).unwrap_or(0.0);
            let next = match op {
                "+=" => cur_val + rhs_num,
                "-=" => cur_val - rhs_num,
                "*=" => cur_val * rhs_num,
                "/=" => {
                    if rhs_num.abs() < 1e-12 {
                        0.0
                    } else {
                        cur_val / rhs_num
                    }
                }
                _ => cur_val,
            };
            let json_val = if (next - next.round()).abs() < 1e-9 && next.abs() < i64::MAX as f64 {
                json!(next.round() as i64)
            } else {
                json!(next)
            };
            *get_or_create_dotted_mut(doc, path) = json_val;
            return Ok(());
        }
    }

    // 4. Plain assignment: ctx._source.<path> = <expr>
    if let Some((lhs, rhs)) = stmt.split_once('=') {
        let path = lhs
            .trim()
            .strip_prefix("ctx._source.")
            .ok_or_else(|| {
                RsError::ParsingException(format!("unsupported script statement: {stmt}"))
            })?
            .trim();
        let val = eval_value_expr(rhs.trim(), doc, params)?;
        *get_or_create_dotted_mut(doc, path) = val;
        return Ok(());
    }

    Err(RsError::ParsingException(format!(
        "unsupported painless statement [{stmt}]"
    )))
}

/// Evaluates a numeric expression such as `doc['price'].value * params.rate + 10`.
pub fn eval_numeric_expr(expr: &str, doc: &Value, params: &Map<String, Value>) -> Result<f64> {
    let tokens = tokenize_expr(expr);
    let mut pos = 0;
    let v = parse_add_sub(&tokens, &mut pos, doc, params)?;
    Ok(v)
}

/// Evaluates a boolean comparison expression (used in `bucket_selector` and conditional pipelines).
pub fn eval_bool_expr(expr: &str, doc: &Value, params: &Map<String, Value>) -> Result<bool> {
    let trimmed = expr.trim();
    if let Some((l, r)) = trimmed.split_once("&&") {
        return Ok(eval_bool_expr(l, doc, params)? && eval_bool_expr(r, doc, params)?);
    }
    if let Some((l, r)) = trimmed.split_once("||") {
        return Ok(eval_bool_expr(l, doc, params)? || eval_bool_expr(r, doc, params)?);
    }
    for op in [">=", "<=", "==", "!=", ">", "<"] {
        if let Some((l, r)) = trimmed.split_once(op) {
            let lv = eval_numeric_expr(l, doc, params)?;
            let rv = eval_numeric_expr(r, doc, params)?;
            return Ok(match op {
                ">=" => lv >= rv,
                "<=" => lv <= rv,
                "==" => (lv - rv).abs() < 1e-9,
                "!=" => (lv - rv).abs() >= 1e-9,
                ">" => lv > rv,
                "<" => lv < rv,
                _ => false,
            });
        }
    }
    Ok(eval_numeric_expr(trimmed, doc, params)? != 0.0)
}

pub fn eval_value_expr(expr: &str, doc: &Value, params: &Map<String, Value>) -> Result<Value> {
    let t = expr.trim();
    if (t.starts_with('\'') && t.ends_with('\'')) || (t.starts_with('"') && t.ends_with('"')) {
        return Ok(Value::String(t[1..t.len() - 1].to_string()));
    }
    if t == "true" {
        return Ok(Value::Bool(true));
    }
    if t == "false" {
        return Ok(Value::Bool(false));
    }
    if t == "null" {
        return Ok(Value::Null);
    }
    if let Some(pname) = t.strip_prefix("params.") {
        if let Some(v) = params.get(pname) {
            return Ok(v.clone());
        }
    }
    if let Some(path) = t.strip_prefix("ctx._source.") {
        if let Some(v) = get_dotted(doc, path) {
            return Ok(v.clone());
        }
    }
    let num = eval_numeric_expr(t, doc, params)?;
    if (num - num.round()).abs() < 1e-9 && num.abs() < i64::MAX as f64 {
        Ok(json!(num.round() as i64))
    } else {
        Ok(json!(num))
    }
}

#[derive(Debug, Clone)]
enum ExprTok {
    Num(f64),
    Ident(String),
    Plus,
    Minus,
    Star,
    Slash,
    LParen,
    RParen,
}

fn tokenize_expr(s: &str) -> Vec<ExprTok> {
    let mut out = Vec::new();
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i] as char;
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        match c {
            '+' => {
                out.push(ExprTok::Plus);
                i += 1;
            }
            '-' => {
                out.push(ExprTok::Minus);
                i += 1;
            }
            '*' => {
                out.push(ExprTok::Star);
                i += 1;
            }
            '/' => {
                out.push(ExprTok::Slash);
                i += 1;
            }
            '(' => {
                out.push(ExprTok::LParen);
                i += 1;
            }
            ')' => {
                out.push(ExprTok::RParen);
                i += 1;
            }
            '0'..='9' => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                    i += 1;
                }
                let n = s[start..i].parse::<f64>().unwrap_or(0.0);
                out.push(ExprTok::Num(n));
            }
            _ => {
                // Consume identifiers including `doc['field.name'].value` or `params.rate`
                let start = i;
                while i < bytes.len() {
                    let ch = bytes[i] as char;
                    if ch.is_whitespace() || matches!(ch, '+' | '-' | '*' | '/' | '(' | ')') {
                        break;
                    }
                    i += 1;
                }
                out.push(ExprTok::Ident(s[start..i].to_string()));
            }
        }
    }
    out
}

fn parse_add_sub(
    toks: &[ExprTok],
    pos: &mut usize,
    doc: &Value,
    params: &Map<String, Value>,
) -> Result<f64> {
    let mut acc = parse_mul_div(toks, pos, doc, params)?;
    while *pos < toks.len() {
        match toks[*pos] {
            ExprTok::Plus => {
                *pos += 1;
                acc += parse_mul_div(toks, pos, doc, params)?;
            }
            ExprTok::Minus => {
                *pos += 1;
                acc -= parse_mul_div(toks, pos, doc, params)?;
            }
            _ => break,
        }
    }
    Ok(acc)
}

fn parse_mul_div(
    toks: &[ExprTok],
    pos: &mut usize,
    doc: &Value,
    params: &Map<String, Value>,
) -> Result<f64> {
    let mut acc = parse_unary(toks, pos, doc, params)?;
    while *pos < toks.len() {
        match toks[*pos] {
            ExprTok::Star => {
                *pos += 1;
                acc *= parse_unary(toks, pos, doc, params)?;
            }
            ExprTok::Slash => {
                *pos += 1;
                let rhs = parse_unary(toks, pos, doc, params)?;
                acc = if rhs.abs() < 1e-12 { 0.0 } else { acc / rhs };
            }
            _ => break,
        }
    }
    Ok(acc)
}

fn parse_unary(
    toks: &[ExprTok],
    pos: &mut usize,
    doc: &Value,
    params: &Map<String, Value>,
) -> Result<f64> {
    if *pos < toks.len() {
        if matches!(toks[*pos], ExprTok::Minus) {
            *pos += 1;
            return Ok(-parse_primary(toks, pos, doc, params)?);
        }
        if matches!(toks[*pos], ExprTok::Plus) {
            *pos += 1;
        }
    }
    parse_primary(toks, pos, doc, params)
}

fn parse_primary(
    toks: &[ExprTok],
    pos: &mut usize,
    doc: &Value,
    params: &Map<String, Value>,
) -> Result<f64> {
    if *pos >= toks.len() {
        return Ok(0.0);
    }
    match &toks[*pos] {
        ExprTok::Num(n) => {
            *pos += 1;
            Ok(*n)
        }
        ExprTok::LParen => {
            *pos += 1;
            let v = parse_add_sub(toks, pos, doc, params)?;
            if *pos < toks.len() && matches!(toks[*pos], ExprTok::RParen) {
                *pos += 1;
            }
            Ok(v)
        }
        ExprTok::Ident(name) => {
            let ident = name.clone();
            *pos += 1;
            Ok(resolve_ident_num(&ident, doc, params))
        }
        _ => {
            *pos += 1;
            Ok(0.0)
        }
    }
}

fn resolve_ident_num(ident: &str, doc: &Value, params: &Map<String, Value>) -> f64 {
    if let Some(p) = ident.strip_prefix("params.") {
        return params.get(p).and_then(val_as_f64).unwrap_or(0.0);
    }
    // `doc['price'].value` or `doc["price"].value`
    if let Some(rest) = ident.strip_prefix("doc[") {
        if let Some(end) = rest.find(']') {
            let field = rest[..end].trim_matches('\'').trim_matches('"');
            return get_dotted(doc, field).and_then(val_as_f64).unwrap_or(0.0);
        }
    }
    if let Some(path) = ident.strip_prefix("ctx._source.") {
        return get_dotted(doc, path).and_then(val_as_f64).unwrap_or(0.0);
    }
    params
        .get(ident)
        .or_else(|| get_dotted(doc, ident))
        .and_then(val_as_f64)
        .unwrap_or(0.0)
}

fn val_as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.parse::<f64>().ok(),
        Value::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        _ => None,
    }
}

pub fn get_dotted<'a>(val: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = val;
    for p in path.split('.') {
        cur = cur.get(p)?;
    }
    Some(cur)
}

pub fn get_or_create_dotted_mut<'a>(val: &'a mut Value, path: &str) -> &'a mut Value {
    let mut cur = val;
    for p in path.split('.') {
        if !cur.is_object() {
            *cur = Value::Object(Map::new());
        }
        cur = cur
            .as_object_mut()
            .unwrap()
            .entry(p.to_string())
            .or_insert(Value::Null);
    }
    cur
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_painless_subset_doc_mutation_and_eval() {
        let mut doc = json!({"price": 100, "count": 2, "tags": ["rust"]});
        let script = ScriptSpec::from_es_json(&json!({
            "source": "ctx._source.count += params.inc; ctx._source.tags.add(params.tag); ctx._source.total = ctx._source.price * ctx._source.count",
            "params": { "inc": 3, "tag": "fast" }
        }))
        .unwrap();
        execute_doc_script(&mut doc, &script).unwrap();
        assert_eq!(doc["count"], 5);
        assert_eq!(doc["total"], 500);
        assert_eq!(doc["tags"], json!(["rust", "fast"]));

        let mut p = Map::new();
        p.insert("rate".into(), json!(0.85));
        let discounted = eval_numeric_expr("doc['price'].value * params.rate + 5", &doc, &p).unwrap();
        assert!((discounted - 90.0).abs() < 1e-6);
        assert!(eval_bool_expr("params.rate < 1 && doc['count'].value >= 5", &doc, &p).unwrap());
    }
}
