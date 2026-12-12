use crate::date::parse_date_to_millis;
use rs_common::{Result, RsError};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DynamicMode {
    #[default]
    True,
    False,
    Strict,
}

impl Serialize for DynamicMode {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            DynamicMode::True => serializer.serialize_bool(true),
            DynamicMode::False => serializer.serialize_bool(false),
            DynamicMode::Strict => serializer.serialize_str("strict"),
        }
    }
}

impl<'de> Deserialize<'de> for DynamicMode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let v = Value::deserialize(deserializer)?;
        match v {
            Value::Bool(true) => Ok(DynamicMode::True),
            Value::Bool(false) => Ok(DynamicMode::False),
            Value::String(s) => match s.as_str() {
                "true" => Ok(DynamicMode::True),
                "false" => Ok(DynamicMode::False),
                "strict" => Ok(DynamicMode::Strict),
                "runtime" => Ok(DynamicMode::False),
                other => Err(serde::de::Error::custom(format!("invalid dynamic mode: {other}"))),
            },
            _ => Err(serde::de::Error::custom("dynamic must be bool or 'strict'")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldType {
    Text,
    Keyword,
    Long,
    Integer,
    Short,
    Byte,
    Double,
    Float,
    HalfFloat,
    ScaledFloat,
    Boolean,
    Date,
    Object,
    Nested,
    Ip,
    DenseVector,
}

impl FieldType {
    pub fn is_integer_like(self) -> bool {
        matches!(
            self,
            FieldType::Long | FieldType::Integer | FieldType::Short | FieldType::Byte | FieldType::Date
        )
    }

    pub fn is_float_like(self) -> bool {
        matches!(
            self,
            FieldType::Double | FieldType::Float | FieldType::HalfFloat | FieldType::ScaledFloat
        )
    }
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FieldMapping {
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub field_type: Option<FieldType>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub analyzer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub search_analyzer: Option<String>,
    #[serde(default = "default_true")]
    pub index: bool,
    #[serde(default = "default_true")]
    pub doc_values: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, FieldMapping>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub properties: BTreeMap<String, FieldMapping>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dynamic: Option<DynamicMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ignore_above: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dims: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub similarity: Option<String>,
}

impl FieldMapping {
    pub fn simple(field_type: FieldType) -> Self {
        Self {
            field_type: Some(field_type),
            analyzer: None,
            search_analyzer: None,
            index: true,
            doc_values: field_type != FieldType::Text && field_type != FieldType::DenseVector,
            fields: BTreeMap::new(),
            properties: BTreeMap::new(),
            dynamic: None,
            ignore_above: None,
            format: None,
            dims: None,
            similarity: None,
        }
    }

    /// Standard ES dynamic text mapping: `type: text` plus `fields.keyword` (ignore_above: 256).
    pub fn dynamic_text() -> Self {
        let mut fields = BTreeMap::new();
        let mut kw = Self::simple(FieldType::Keyword);
        kw.ignore_above = Some(256);
        fields.insert("keyword".to_string(), kw);
        Self {
            field_type: Some(FieldType::Text),
            analyzer: None,
            search_analyzer: None,
            index: true,
            doc_values: false,
            fields,
            properties: BTreeMap::new(),
            dynamic: None,
            ignore_above: None,
            format: None,
            dims: None,
            similarity: None,
        }
    }

    pub fn object() -> Self {
        Self {
            field_type: None,
            analyzer: None,
            search_analyzer: None,
            index: true,
            doc_values: false,
            fields: BTreeMap::new(),
            properties: BTreeMap::new(),
            dynamic: None,
            ignore_above: None,
            format: None,
            dims: None,
            similarity: None,
        }
    }

    pub fn effective_analyzer(&self) -> &str {
        self.analyzer.as_deref().unwrap_or("standard")
    }

    pub fn effective_search_analyzer(&self) -> &str {
        self.search_analyzer
            .as_deref()
            .or(self.analyzer.as_deref())
            .unwrap_or("standard")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct IndexMapping {
    #[serde(default)]
    pub dynamic: DynamicMode,
    #[serde(default)]
    pub properties: BTreeMap<String, FieldMapping>,
}

/// Flattened, typed fields extracted from a raw JSON document for indexing into inverted + columnar stores.
#[derive(Debug, Default, Clone)]
pub struct ExtractedDoc {
    /// `(field_path, text_value, analyzer_name)`
    pub text_fields: Vec<(String, String, String)>,
    /// `(field_path, exact_value)`
    pub keyword_fields: Vec<(String, String)>,
    /// `(field_path, i64_value)` - covers long/integer/short/byte/date (epoch ms)
    pub i64_fields: Vec<(String, i64)>,
    /// `(field_path, f64_value)` - covers double/float
    pub f64_fields: Vec<(String, f64)>,
    /// `(field_path, bool_value)`
    pub bool_fields: Vec<(String, bool)>,
    /// `(field_path, f32_vector, similarity)` - covers dense_vector fields for HNSW indexing
    pub vector_fields: Vec<(String, Vec<f32>, String)>,
    /// Distinct field names present on this document (for `exists` queries).
    pub present_fields: Vec<String>,
}

impl IndexMapping {
    pub fn from_es_json(val: Value) -> Result<Self> {
        serde_json::from_value(val)
            .map_err(|e| RsError::MapperParsing(format!("invalid mapping definition: {e}")))
    }

    pub fn to_es_json(&self) -> Value {
        let mut obj = Map::new();
        if self.dynamic != DynamicMode::True {
            obj.insert("dynamic".to_string(), json!(self.dynamic));
        }
        obj.insert("properties".to_string(), json!(self.properties));
        Value::Object(obj)
    }

    /// Resolves dotted field paths like `user.name` or multi-fields like `title.keyword`.
    pub fn resolve_field(&self, path: &str) -> Option<&FieldMapping> {
        let parts: Vec<&str> = path.split('.').collect();
        if parts.is_empty() {
            return None;
        }
        let mut current = self.properties.get(parts[0])?;
        for part in &parts[1..] {
            if let Some(sub) = current.properties.get(*part) {
                current = sub;
            } else if let Some(multi) = current.fields.get(*part) {
                current = multi;
            } else {
                return None;
            }
        }
        Some(current)
    }

    /// Returns a flat map of every leaf field path -> FieldType (useful for Console & Query Planner).
    pub fn flattened_field_types(&self) -> BTreeMap<String, FieldType> {
        let mut out = BTreeMap::new();
        collect_flat_types("", &self.properties, &mut out);
        out
    }

    /// Merges `patch` into `self`, checking type conflicts. Returns `true` if any new field was added.
    pub fn merge_mapping(&mut self, patch: &IndexMapping) -> Result<bool> {
        if patch.dynamic != DynamicMode::True {
            self.dynamic = patch.dynamic;
        }
        merge_properties(&mut self.properties, &patch.properties, "")
    }

    /// Extracts typed values from a JSON object according to this mapping.
    /// When `dynamic == True`, unknown fields are inferred and returned in an optional `IndexMapping` patch.
    pub fn extract_document(&self, doc: &Value) -> Result<(ExtractedDoc, Option<IndexMapping>)> {
        let obj = doc.as_object().ok_or_else(|| {
            RsError::MapperParsing("document source must be a JSON object".to_string())
        })?;

        let mut extracted = ExtractedDoc::default();
        let mut patch = IndexMapping {
            dynamic: self.dynamic,
            properties: BTreeMap::new(),
        };
        let mut has_patch = false;

        extract_object(
            obj,
            "",
            &self.properties,
            self.dynamic,
            &mut extracted,
            &mut patch.properties,
            &mut has_patch,
        )?;

        extracted.present_fields.sort();
        extracted.present_fields.dedup();

        Ok((extracted, if has_patch { Some(patch) } else { None }))
    }
}

fn collect_flat_types(
    prefix: &str,
    props: &BTreeMap<String, FieldMapping>,
    out: &mut BTreeMap<String, FieldType>,
) {
    for (name, fm) in props {
        let full = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}.{name}")
        };
        if let Some(ft) = fm.field_type {
            out.insert(full.clone(), ft);
        }
        for (sub_name, sub_fm) in &fm.fields {
            if let Some(ft) = sub_fm.field_type {
                out.insert(format!("{full}.{sub_name}"), ft);
            }
        }
        if !fm.properties.is_empty() {
            collect_flat_types(&full, &fm.properties, out);
        }
    }
}

fn merge_properties(
    target: &mut BTreeMap<String, FieldMapping>,
    incoming: &BTreeMap<String, FieldMapping>,
    prefix: &str,
) -> Result<bool> {
    let mut changed = false;
    for (name, inc_fm) in incoming {
        let full_path = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}.{name}")
        };
        if let Some(existing) = target.get_mut(name) {
            if let (Some(et), Some(it)) = (existing.field_type, inc_fm.field_type) {
                if et != it {
                    return Err(RsError::MapperParsing(format!(
                        "mapper [{full_path}] cannot be changed from type [{et:?}] to [{it:?}]"
                    )));
                }
            } else if existing.field_type.is_none() && inc_fm.field_type.is_some() {
                existing.field_type = inc_fm.field_type;
                changed = true;
            }
            if !inc_fm.fields.is_empty() {
                for (mf_name, mf) in &inc_fm.fields {
                    if !existing.fields.contains_key(mf_name) {
                        existing.fields.insert(mf_name.clone(), mf.clone());
                        changed = true;
                    }
                }
            }
            if !inc_fm.properties.is_empty() {
                if merge_properties(&mut existing.properties, &inc_fm.properties, &full_path)? {
                    changed = true;
                }
            }
        } else {
            target.insert(name.clone(), inc_fm.clone());
            changed = true;
        }
    }
    Ok(changed)
}

fn extract_object(
    obj: &Map<String, Value>,
    prefix: &str,
    known_props: &BTreeMap<String, FieldMapping>,
    dynamic: DynamicMode,
    out: &mut ExtractedDoc,
    patch_props: &mut BTreeMap<String, FieldMapping>,
    has_patch: &mut bool,
) -> Result<()> {
    for (key, val) in obj {
        if val.is_null() {
            continue;
        }
        let full_path = if prefix.is_empty() {
            key.clone()
        } else {
            format!("{prefix}.{key}")
        };

        if let Some(fm) = known_props.get(key) {
            let eff_dyn = fm.dynamic.unwrap_or(dynamic);
            extract_value_with_mapping(
                val,
                &full_path,
                fm,
                eff_dyn,
                out,
                patch_props.entry(key.clone()).or_insert_with(|| fm.clone()),
                has_patch,
            )?;
        } else {
            match dynamic {
                DynamicMode::False => {
                    // Store only in _source, do not index.
                    continue;
                }
                DynamicMode::Strict => {
                    return Err(RsError::MapperParsing(format!(
                        "mapping set to strict, dynamic introduction of [{full_path}] is not allowed"
                    )));
                }
                DynamicMode::True => {
                    if let Some(inferred) = infer_mapping_from_value(val) {
                        *has_patch = true;
                        let entry = patch_props
                            .entry(key.clone())
                            .or_insert_with(|| inferred.clone());
                        extract_value_with_mapping(
                            val, &full_path, &inferred, dynamic, out, entry, has_patch,
                        )?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn infer_mapping_from_value(val: &Value) -> Option<FieldMapping> {
    match val {
        Value::Null => None,
        Value::Bool(_) => Some(FieldMapping::simple(FieldType::Boolean)),
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                Some(FieldMapping::simple(FieldType::Long))
            } else {
                Some(FieldMapping::simple(FieldType::Double))
            }
        }
        Value::String(s) => {
            if looks_like_date_string(s) && parse_date_to_millis(s).is_some() {
                Some(FieldMapping::simple(FieldType::Date))
            } else {
                Some(FieldMapping::dynamic_text())
            }
        }
        Value::Array(arr) => arr.iter().find_map(infer_mapping_from_value),
        Value::Object(_) => Some(FieldMapping::object()),
    }
}

fn looks_like_date_string(s: &str) -> bool {
    let b = s.as_bytes();
    // Require explicit date separators ('-' or '/') so arbitrary numeric IDs aren't treated as dates.
    b.len() >= 10
        && b[0..4].iter().all(|c| c.is_ascii_digit())
        && (b[4] == b'-' || b[4] == b'/')
        && b[5..7].iter().all(|c| c.is_ascii_digit())
        && (b[7] == b'-' || b[7] == b'/')
}

fn extract_value_with_mapping(
    val: &Value,
    full_path: &str,
    fm: &FieldMapping,
    dynamic: DynamicMode,
    out: &mut ExtractedDoc,
    patch_fm: &mut FieldMapping,
    has_patch: &mut bool,
) -> Result<()> {
    match val {
        Value::Null => Ok(()),
        Value::Array(items) => {
            if fm.field_type == Some(FieldType::DenseVector) {
                let mut vec = Vec::with_capacity(items.len());
                for item in items {
                    let f = item.as_f64().ok_or_else(|| {
                        RsError::MapperParsing(format!(
                            "dense_vector field [{full_path}] elements must be numbers"
                        ))
                    })? as f32;
                    vec.push(f);
                }
                if let Some(expected_dims) = fm.dims {
                    if vec.len() != expected_dims {
                        return Err(RsError::MapperParsing(format!(
                            "dense_vector field [{full_path}] expected [{expected_dims}] dims, got [{}]",
                            vec.len()
                        )));
                    }
                }
                let sim = fm
                    .similarity
                    .clone()
                    .unwrap_or_else(|| "cosine".to_string());
                out.vector_fields.push((full_path.to_string(), vec, sim));
                out.present_fields.push(full_path.to_string());
                return Ok(());
            }
            for item in items {
                extract_value_with_mapping(item, full_path, fm, dynamic, out, patch_fm, has_patch)?;
            }
            Ok(())
        }
        Value::Object(sub_obj) => {
            let mut sub_patch = BTreeMap::new();
            let mut sub_has_patch = false;
            extract_object(
                sub_obj,
                full_path,
                &fm.properties,
                dynamic,
                out,
                &mut sub_patch,
                &mut sub_has_patch,
            )?;
            if sub_has_patch {
                *has_patch = true;
                for (k, v) in sub_patch {
                    patch_fm.properties.entry(k).or_insert(v);
                }
            }
            Ok(())
        }
        _ => {
            if !fm.index && !fm.doc_values {
                return Ok(());
            }
            let ft = fm.field_type.unwrap_or(FieldType::Keyword);
            extract_scalar(val, full_path, ft, fm, out)?;

            // Populate multi-fields (e.g. `title.keyword`).
            for (sub_name, sub_fm) in &fm.fields {
                if let Some(sub_ft) = sub_fm.field_type {
                    let sub_path = format!("{full_path}.{sub_name}");
                    extract_scalar(val, &sub_path, sub_ft, sub_fm, out)?;
                }
            }
            Ok(())
        }
    }
}

fn extract_scalar(
    val: &Value,
    path: &str,
    ft: FieldType,
    fm: &FieldMapping,
    out: &mut ExtractedDoc,
) -> Result<()> {
    match ft {
        FieldType::Text => {
            let s = value_to_string(val);
            out.text_fields
                .push((path.to_string(), s, fm.effective_analyzer().to_string()));
            out.present_fields.push(path.to_string());
        }
        FieldType::Keyword | FieldType::Ip => {
            let s = value_to_string(val);
            if let Some(limit) = fm.ignore_above {
                if s.len() > limit {
                    return Ok(());
                }
            }
            out.keyword_fields.push((path.to_string(), s));
            out.present_fields.push(path.to_string());
        }
        FieldType::Long | FieldType::Integer | FieldType::Short | FieldType::Byte => {
            let v = match val {
                Value::Number(n) => n
                    .as_i64()
                    .or_else(|| n.as_u64().map(|u| u as i64))
                    .or_else(|| n.as_f64().map(|f| f as i64)),
                Value::String(s) => s.trim().parse::<i64>().ok(),
                Value::Bool(b) => Some(if *b { 1 } else { 0 }),
                _ => None,
            }
            .ok_or_else(|| {
                RsError::MapperParsing(format!(
                    "failed to parse field [{path}] of type [{ft:?}] from value [{val}]"
                ))
            })?;
            out.i64_fields.push((path.to_string(), v));
            out.present_fields.push(path.to_string());
        }
        FieldType::Double | FieldType::Float | FieldType::HalfFloat | FieldType::ScaledFloat => {
            let v = match val {
                Value::Number(n) => n.as_f64(),
                Value::String(s) => s.trim().parse::<f64>().ok(),
                _ => None,
            }
            .ok_or_else(|| {
                RsError::MapperParsing(format!(
                    "failed to parse field [{path}] of type [{ft:?}] from value [{val}]"
                ))
            })?;
            out.f64_fields.push((path.to_string(), v));
            out.present_fields.push(path.to_string());
        }
        FieldType::Boolean => {
            let v = match val {
                Value::Bool(b) => *b,
                Value::String(s) => match s.to_lowercase().as_str() {
                    "true" | "1" => true,
                    "false" | "0" => false,
                    _ => {
                        return Err(RsError::MapperParsing(format!(
                            "failed to parse boolean field [{path}] from [{s}]"
                        )));
                    }
                },
                Value::Number(n) => n.as_i64().unwrap_or(0) != 0,
                _ => {
                    return Err(RsError::MapperParsing(format!(
                        "failed to parse boolean field [{path}]"
                    )));
                }
            };
            out.bool_fields.push((path.to_string(), v));
            out.present_fields.push(path.to_string());
        }
        FieldType::Date => {
            let ms = match val {
                Value::Number(n) => n.as_i64(),
                Value::String(s) => parse_date_to_millis(s),
                _ => None,
            }
            .ok_or_else(|| {
                RsError::MapperParsing(format!(
                    "failed to parse date field [{path}] from value [{val}]"
                ))
            })?;
            out.i64_fields.push((path.to_string(), ms));
            out.present_fields.push(path.to_string());
        }
        FieldType::Object | FieldType::Nested | FieldType::DenseVector => {}
    }
    Ok(())
}

fn value_to_string(val: &Value) -> String {
    match val {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_dynamic_mapping_inference() {
        let mapping = IndexMapping::default();
        let doc = json!({
            "title": "RustSearch 高性能引擎",
            "status": 200,
            "latency": 12.5,
            "ok": true,
            "@timestamp": "2026-12-12T10:00:00Z",
            "meta": {
                "region": "cn-east"
            }
        });

        let (extracted, patch) = mapping.extract_document(&doc).unwrap();
        assert!(patch.is_some());
        let patch = patch.unwrap();

        let mut merged = mapping.clone();
        assert!(merged.merge_mapping(&patch).unwrap());
        assert_eq!(
            merged.resolve_field("title").unwrap().field_type,
            Some(FieldType::Text)
        );
        assert_eq!(
            merged.resolve_field("title.keyword").unwrap().field_type,
            Some(FieldType::Keyword)
        );
        assert_eq!(
            merged.resolve_field("@timestamp").unwrap().field_type,
            Some(FieldType::Date)
        );
        assert_eq!(
            merged.resolve_field("meta.region").unwrap().field_type,
            Some(FieldType::Text)
        );

        assert!(extracted.keyword_fields.iter().any(|(k, _)| k == "title.keyword"));
        assert!(extracted.i64_fields.iter().any(|(k, v)| k == "status" && *v == 200));
        assert!(extracted.f64_fields.iter().any(|(k, v)| k == "latency" && (*v - 12.5).abs() < 1e-6));
    }

    #[test]
    fn test_strict_dynamic_rejects_unknown_field() {
        let mapping = IndexMapping {
            dynamic: DynamicMode::Strict,
            properties: BTreeMap::new(),
        };
        let doc = json!({"unknown": "val"});
        let err = mapping.extract_document(&doc).unwrap_err();
        assert_eq!(err.es_error_type(), "mapper_parsing_exception");
    }
}
