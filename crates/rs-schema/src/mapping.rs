use crate::analyzer::{AnalysisSettings, AnalyzerRegistry};
use crate::date::parse_date_to_millis;
use crate::geo::GeoPoint;
use regex::Regex;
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
    ConstantKeyword,
    Wildcard,
    Long,
    Integer,
    Short,
    Byte,
    UnsignedLong,
    Double,
    Float,
    HalfFloat,
    ScaledFloat,
    Boolean,
    Date,
    DateNanos,
    Object,
    Nested,
    Flattened,
    Ip,
    DenseVector,
    SparseVector,
    GeoPoint,
    GeoShape,
    Join,
    Completion,
    SearchAsYouType,
    Binary,
    IntegerRange,
    LongRange,
    FloatRange,
    DoubleRange,
    DateRange,
    IpRange,
    Alias,
    Percolator,
    RankFeature,
    RankFeatures,
    Version,
}

impl FieldType {
    pub fn is_integer_like(self) -> bool {
        matches!(
            self,
            FieldType::Long
                | FieldType::Integer
                | FieldType::Short
                | FieldType::Byte
                | FieldType::UnsignedLong
                | FieldType::Date
                | FieldType::DateNanos
        )
    }

    pub fn is_float_like(self) -> bool {
        matches!(
            self,
            FieldType::Double
                | FieldType::Float
                | FieldType::HalfFloat
                | FieldType::ScaledFloat
                | FieldType::RankFeature
        )
    }

    pub fn is_range_type(self) -> bool {
        matches!(
            self,
            FieldType::IntegerRange
                | FieldType::LongRange
                | FieldType::FloatRange
                | FieldType::DoubleRange
                | FieldType::DateRange
                | FieldType::IpRange
        )
    }
}

fn default_true() -> bool {
    true
}

fn deserialize_string_or_vec<'de, D>(deserializer: D) -> std::result::Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = Option::<Value>::deserialize(deserializer)?;
    match v {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::String(s)) => Ok(vec![s]),
        Some(Value::Array(arr)) => Ok(arr
            .into_iter()
            .filter_map(|x| x.as_str().map(|s| s.to_string()))
            .collect()),
        _ => Err(serde::de::Error::custom("copy_to must be string or array of strings")),
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FieldMapping {
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub field_type: Option<FieldType>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub analyzer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub search_analyzer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub normalizer: Option<String>,
    #[serde(default = "default_true")]
    pub index: bool,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_true")]
    pub doc_values: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coerce: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub null_value: Option<Value>,
    #[serde(
        default,
        deserialize_with = "deserialize_string_or_vec",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub copy_to: Vec<String>,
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
    /// Target field path for `type: "alias"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Fixed value for `type: "constant_keyword"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    /// Parent/child relation graph for `type: "join"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub relations: Option<Value>,
    /// Scaling factor for `type: "scaled_float"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scaling_factor: Option<f64>,
}

impl FieldMapping {
    pub fn simple(field_type: FieldType) -> Self {
        Self {
            field_type: Some(field_type),
            analyzer: None,
            search_analyzer: None,
            normalizer: None,
            index: true,
            enabled: true,
            doc_values: !matches!(
                field_type,
                FieldType::Text | FieldType::DenseVector | FieldType::Binary | FieldType::Percolator
            ),
            coerce: None,
            null_value: None,
            copy_to: Vec::new(),
            fields: BTreeMap::new(),
            properties: BTreeMap::new(),
            dynamic: None,
            ignore_above: None,
            format: None,
            dims: None,
            similarity: None,
            path: None,
            value: None,
            relations: None,
            scaling_factor: None,
        }
    }

    /// Standard ES dynamic text mapping: `type: text` plus `fields.keyword` (ignore_above: 256).
    pub fn dynamic_text() -> Self {
        let mut fields = BTreeMap::new();
        let mut kw = Self::simple(FieldType::Keyword);
        kw.ignore_above = Some(256);
        fields.insert("keyword".to_string(), kw);
        let mut fm = Self::simple(FieldType::Text);
        fm.fields = fields;
        fm
    }

    pub fn object() -> Self {
        let mut fm = Self::simple(FieldType::Object);
        fm.field_type = None;
        fm.doc_values = false;
        fm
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DynamicTemplateRule {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_mapping_type: Option<String>,
    #[serde(rename = "match", default, skip_serializing_if = "Option::is_none")]
    pub match_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unmatch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_pattern: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path_match: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path_unmatch: Option<String>,
    pub mapping: Value,
}

impl DynamicTemplateRule {
    pub fn matches(&self, field_name: &str, full_path: &str, inferred_type: &str) -> bool {
        if let Some(expected) = &self.match_mapping_type {
            if expected != "*" && expected != inferred_type {
                return false;
            }
        }
        let is_regex = self.match_pattern.as_deref() == Some("regex");
        if let Some(m) = &self.match_name {
            if !pattern_match(m, field_name, is_regex) {
                return false;
            }
        }
        if let Some(u) = &self.unmatch {
            if pattern_match(u, field_name, is_regex) {
                return false;
            }
        }
        if let Some(pm) = &self.path_match {
            if !pattern_match(pm, full_path, is_regex) {
                return false;
            }
        }
        if let Some(pu) = &self.path_unmatch {
            if pattern_match(pu, full_path, is_regex) {
                return false;
            }
        }
        true
    }

    pub fn instantiate(&self, field_name: &str, inferred_type: &str) -> Option<FieldMapping> {
        let substituted = substitute_template_value(&self.mapping, field_name, inferred_type);
        serde_json::from_value(substituted).ok()
    }
}

fn substitute_template_value(val: &Value, field_name: &str, inferred_type: &str) -> Value {
    match val {
        Value::String(s) => Value::String(
            s.replace("{name}", field_name)
                .replace("{dynamic_type}", inferred_type),
        ),
        Value::Array(arr) => Value::Array(
            arr.iter()
                .map(|v| substitute_template_value(v, field_name, inferred_type))
                .collect(),
        ),
        Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                let nk = k
                    .replace("{name}", field_name)
                    .replace("{dynamic_type}", inferred_type);
                out.insert(nk, substitute_template_value(v, field_name, inferred_type));
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

fn pattern_match(pattern: &str, candidate: &str, is_regex: bool) -> bool {
    if is_regex {
        return Regex::new(pattern)
            .map(|r| r.is_match(candidate))
            .unwrap_or(false);
    }
    let mut re_str = String::from("^");
    for ch in pattern.chars() {
        match ch {
            '*' => re_str.push_str(".*"),
            '?' => re_str.push('.'),
            other => re_str.push_str(&regex::escape(&other.to_string())),
        }
    }
    re_str.push('$');
    Regex::new(&re_str)
        .map(|r| r.is_match(candidate))
        .unwrap_or(false)
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct IndexMapping {
    #[serde(default)]
    pub dynamic: DynamicMode,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dynamic_templates: Vec<BTreeMap<String, DynamicTemplateRule>>,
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
    /// `(field_path, f64_value)` - covers double/float/geo_point coords/rank_feature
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
        if !self.dynamic_templates.is_empty() {
            obj.insert("dynamic_templates".to_string(), json!(self.dynamic_templates));
        }
        obj.insert("properties".to_string(), json!(self.properties));
        Value::Object(obj)
    }

    /// Resolves field aliases (`type: "alias"`) to their target canonical field path.
    pub fn resolve_alias<'a>(&'a self, path: &'a str) -> &'a str {
        if let Some(fm) = self.resolve_field_raw(path) {
            if fm.field_type == Some(FieldType::Alias) {
                if let Some(target) = fm.path.as_deref() {
                    return target;
                }
            }
        }
        path
    }

    fn resolve_field_raw(&self, path: &str) -> Option<&FieldMapping> {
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

    /// Resolves dotted field paths like `user.name`, multi-fields like `title.keyword`, or field aliases.
    pub fn resolve_field(&self, path: &str) -> Option<&FieldMapping> {
        let target = self.resolve_alias(path);
        self.resolve_field_raw(target)
    }

    /// Returns a flat map of every leaf field path -> FieldType (useful for Console & Query Planner).
    pub fn flattened_field_types(&self) -> BTreeMap<String, FieldType> {
        let mut out = BTreeMap::new();
        collect_flat_types("", &self.properties, &mut out);
        out
    }

    /// Merges `patch` into `self`, checking type conflicts. Returns `true` if any new field was added.
    pub fn merge_mapping(&mut self, patch: &IndexMapping) -> Result<bool> {
        let mut changed = false;
        if patch.dynamic != DynamicMode::True {
            self.dynamic = patch.dynamic;
            changed = true;
        }
        if !patch.dynamic_templates.is_empty() {
            self.dynamic_templates = patch.dynamic_templates.clone();
            changed = true;
        }
        if merge_properties(&mut self.properties, &patch.properties, "")? {
            changed = true;
        }
        Ok(changed)
    }

    pub fn extract_document(&self, doc: &Value) -> Result<(ExtractedDoc, Option<IndexMapping>)> {
        self.extract_document_with_analysis(doc, None)
    }

    /// Extracts typed values from a JSON object according to this mapping and optional custom analysis settings.
    pub fn extract_document_with_analysis(
        &self,
        doc: &Value,
        analysis: Option<&AnalysisSettings>,
    ) -> Result<(ExtractedDoc, Option<IndexMapping>)> {
        let obj = doc.as_object().ok_or_else(|| {
            RsError::MapperParsing("document source must be a JSON object".to_string())
        })?;

        let mut extracted = ExtractedDoc::default();
        let mut patch = IndexMapping {
            dynamic: self.dynamic,
            dynamic_templates: Vec::new(),
            properties: BTreeMap::new(),
        };
        let mut has_patch = false;
        let mut copy_queue: Vec<(String, Value)> = Vec::new();

        extract_object(
            obj,
            "",
            &self.properties,
            &self.dynamic_templates,
            self.dynamic,
            analysis,
            &mut extracted,
            &mut patch.properties,
            &mut has_patch,
            &mut copy_queue,
        )?;

        // Populate `constant_keyword` fields automatically on every document
        emit_constant_keywords("", &self.properties, &mut extracted);

        // Execute `copy_to` destinations after main extraction
        for (target_field, copied_val) in copy_queue {
            if let Some(target_fm) = self.resolve_field(&target_field) {
                let mut dummy_patch = target_fm.clone();
                let mut dummy_changed = false;
                let mut nested_copy = Vec::new();
                extract_value_with_mapping(
                    &copied_val,
                    &target_field,
                    target_fm,
                    &self.dynamic_templates,
                    DynamicMode::False,
                    analysis,
                    &mut extracted,
                    &mut dummy_patch,
                    &mut dummy_changed,
                    &mut nested_copy,
                )?;
            } else {
                // Default copy_to destination acts as dynamic text
                let s = value_to_string(&copied_val);
                extracted
                    .text_fields
                    .push((target_field.clone(), s.clone(), "standard".to_string()));
                extracted.keyword_fields.push((format!("{target_field}.keyword"), s));
                extracted.present_fields.push(target_field);
            }
        }

        extracted.present_fields.sort();
        extracted.present_fields.dedup();

        Ok((extracted, if has_patch { Some(patch) } else { None }))
    }
}

fn emit_constant_keywords(
    prefix: &str,
    props: &BTreeMap<String, FieldMapping>,
    out: &mut ExtractedDoc,
) {
    for (name, fm) in props {
        let full = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}.{name}")
        };
        if fm.field_type == Some(FieldType::ConstantKeyword) {
            if let Some(val) = &fm.value {
                out.keyword_fields.push((full.clone(), val.clone()));
                out.present_fields.push(full.clone());
            }
        }
        if !fm.properties.is_empty() {
            emit_constant_keywords(&full, &fm.properties, out);
        }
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

#[allow(clippy::too_many_arguments)]
fn extract_object(
    obj: &Map<String, Value>,
    prefix: &str,
    known_props: &BTreeMap<String, FieldMapping>,
    dynamic_templates: &[BTreeMap<String, DynamicTemplateRule>],
    dynamic: DynamicMode,
    analysis: Option<&AnalysisSettings>,
    out: &mut ExtractedDoc,
    patch_props: &mut BTreeMap<String, FieldMapping>,
    has_patch: &mut bool,
    copy_queue: &mut Vec<(String, Value)>,
) -> Result<()> {
    for (key, val) in obj {
        let full_path = if prefix.is_empty() {
            key.clone()
        } else {
            format!("{prefix}.{key}")
        };

        if let Some(fm) = known_props.get(key) {
            if !fm.enabled {
                continue;
            }
            if val.is_null() {
                if let Some(nv) = &fm.null_value {
                    extract_value_with_mapping(
                        nv,
                        &full_path,
                        fm,
                        dynamic_templates,
                        fm.dynamic.unwrap_or(dynamic),
                        analysis,
                        out,
                        patch_props.entry(key.clone()).or_insert_with(|| fm.clone()),
                        has_patch,
                        copy_queue,
                    )?;
                }
                continue;
            }
            let eff_dyn = fm.dynamic.unwrap_or(dynamic);
            extract_value_with_mapping(
                val,
                &full_path,
                fm,
                dynamic_templates,
                eff_dyn,
                analysis,
                out,
                patch_props.entry(key.clone()).or_insert_with(|| fm.clone()),
                has_patch,
                copy_queue,
            )?;
        } else {
            if val.is_null() {
                continue;
            }
            match dynamic {
                DynamicMode::False => continue,
                DynamicMode::Strict => {
                    return Err(RsError::MapperParsing(format!(
                        "mapping set to strict, dynamic introduction of [{full_path}] is not allowed"
                    )));
                }
                DynamicMode::True => {
                    let inferred = match_dynamic_template(dynamic_templates, key, &full_path, val)
                        .or_else(|| infer_mapping_from_value(val));
                    if let Some(inferred) = inferred {
                        *has_patch = true;
                        let entry = patch_props
                            .entry(key.clone())
                            .or_insert_with(|| inferred.clone());
                        extract_value_with_mapping(
                            val,
                            &full_path,
                            &inferred,
                            dynamic_templates,
                            dynamic,
                            analysis,
                            out,
                            entry,
                            has_patch,
                            copy_queue,
                        )?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn match_dynamic_template(
    templates: &[BTreeMap<String, DynamicTemplateRule>],
    field_name: &str,
    full_path: &str,
    val: &Value,
) -> Option<FieldMapping> {
    if templates.is_empty() {
        return None;
    }
    let dyn_type = dynamic_type_name(val)?;
    for tpl_entry in templates {
        for rule in tpl_entry.values() {
            if rule.matches(field_name, full_path, dyn_type) {
                if let Some(fm) = rule.instantiate(field_name, dyn_type) {
                    return Some(fm);
                }
            }
        }
    }
    None
}

fn dynamic_type_name(val: &Value) -> Option<&'static str> {
    match val {
        Value::Null => None,
        Value::Bool(_) => Some("boolean"),
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                Some("long")
            } else {
                Some("double")
            }
        }
        Value::String(s) => {
            if looks_like_date_string(s) && parse_date_to_millis(s).is_some() {
                Some("date")
            } else {
                Some("string")
            }
        }
        Value::Array(arr) => arr.iter().find_map(dynamic_type_name),
        Value::Object(_) => Some("object"),
    }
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
    b.len() >= 10
        && b[0..4].iter().all(|c| c.is_ascii_digit())
        && (b[4] == b'-' || b[4] == b'/')
        && b[5..7].iter().all(|c| c.is_ascii_digit())
        && (b[7] == b'-' || b[7] == b'/')
}

#[allow(clippy::too_many_arguments)]
fn extract_value_with_mapping(
    val: &Value,
    full_path: &str,
    fm: &FieldMapping,
    dynamic_templates: &[BTreeMap<String, DynamicTemplateRule>],
    dynamic: DynamicMode,
    analysis: Option<&AnalysisSettings>,
    out: &mut ExtractedDoc,
    patch_fm: &mut FieldMapping,
    has_patch: &mut bool,
    copy_queue: &mut Vec<(String, Value)>,
) -> Result<()> {
    if !fm.enabled {
        return Ok(());
    }
    let ft = fm.field_type;

    // Special composite field types that accept JSON objects/arrays directly
    if let Some(ft_val) = ft {
        match ft_val {
            FieldType::GeoPoint => {
                if let Value::Array(arr) = val {
                    // Distinguish `[lon, lat]` single point vs array of points
                    if arr.len() == 2 && arr[0].is_number() && arr[1].is_number() {
                        extract_geo_point(val, full_path, out)?;
                    } else {
                        for item in arr {
                            extract_geo_point(item, full_path, out)?;
                        }
                    }
                } else {
                    extract_geo_point(val, full_path, out)?;
                }
                return Ok(());
            }
            FieldType::GeoShape => {
                extract_geo_shape(val, full_path, out)?;
                return Ok(());
            }
            FieldType::Join => {
                extract_join(val, full_path, out)?;
                return Ok(());
            }
            FieldType::Completion => {
                extract_completion(val, full_path, out)?;
                return Ok(());
            }
            FieldType::Flattened => {
                extract_flattened(val, full_path, fm, analysis, out);
                return Ok(());
            }
            FieldType::RankFeatures => {
                if let Some(map) = val.as_object() {
                    for (k, v) in map {
                        if let Some(num) = v.as_f64().filter(|f| f.is_finite()) {
                            let sub = format!("{full_path}.{k}");
                            out.f64_fields.push((sub.clone(), num));
                            out.present_fields.push(sub);
                        }
                    }
                    out.present_fields.push(full_path.to_string());
                }
                return Ok(());
            }
            FieldType::SparseVector => {
                if let Some(map) = val.as_object() {
                    let mut tokens = Vec::new();
                    for (k, v) in map {
                        if let Some(w) = v.as_f64().filter(|f| f.is_finite()) {
                            let sub = format!("{full_path}.{k}");
                            out.f64_fields.push((sub, w));
                            tokens.push(k.as_str());
                        }
                    }
                    if !tokens.is_empty() {
                        out.text_fields.push((
                            full_path.to_string(),
                            tokens.join(" "),
                            "whitespace".to_string(),
                        ));
                    }
                    out.present_fields.push(full_path.to_string());
                }
                return Ok(());
            }
            FieldType::Percolator => {
                let raw = serde_json::to_string(val).unwrap_or_default();
                out.keyword_fields.push((full_path.to_string(), raw));
                out.present_fields.push(full_path.to_string());
                return Ok(());
            }
            FieldType::Nested => {
                // Index nested elements with explicit element-index columns (`{path}.__nested_len`
                // and `{sub_field}.__ni`) so nested queries and nested sub-aggregations execute
                // directly over columnar mmap slices without decompressing `_source`.
                let elems: Vec<&Value> = match val {
                    Value::Array(arr) => arr.iter().filter(|v| !v.is_null()).collect(),
                    Value::Object(_) => vec![val],
                    _ => Vec::new(),
                };
                if elems.is_empty() {
                    return Ok(());
                }
                out.i64_fields
                    .push((format!("{full_path}.__nested_len"), elems.len() as i64));

                let mut elem_fm = fm.clone();
                elem_fm.field_type = Some(FieldType::Object);
                let mut ni_entries: Vec<(String, i64)> = Vec::new();
                for (elem_idx, elem) in elems.into_iter().enumerate() {
                    let kw_s = out.keyword_fields.len();
                    let i64_s = out.i64_fields.len();
                    let f64_s = out.f64_fields.len();
                    extract_value_with_mapping(
                        elem,
                        full_path,
                        &elem_fm,
                        dynamic_templates,
                        dynamic,
                        analysis,
                        out,
                        patch_fm,
                        has_patch,
                        copy_queue,
                    )?;
                    let e_i64 = elem_idx as i64;
                    for (k, _) in &out.keyword_fields[kw_s..] {
                        ni_entries.push((format!("{k}.__ni"), e_i64));
                    }
                    for (k, _) in &out.i64_fields[i64_s..] {
                        if !k.ends_with(".__ni") && !k.ends_with(".__nested_len") {
                            ni_entries.push((format!("{k}.__ni"), e_i64));
                        }
                    }
                    for (k, _) in &out.f64_fields[f64_s..] {
                        ni_entries.push((format!("{k}.__ni"), e_i64));
                    }
                }
                out.i64_fields.extend(ni_entries);
                return Ok(());
            }
            t if t.is_range_type() => {
                extract_range_field(val, full_path, t, out)?;
                return Ok(());
            }
            _ => {}
        }
    }

    match val {
        Value::Null => Ok(()),
        Value::Array(items) => {
            if ft == Some(FieldType::DenseVector) {
                let mut vec = Vec::with_capacity(items.len());
                for item in items {
                    let f = item
                        .as_f64()
                        .map(|n| n as f32)
                        .filter(|v| v.is_finite())
                        .ok_or_else(|| {
                            RsError::MapperParsing(format!(
                                "dense_vector field [{full_path}] elements must be finite numbers"
                            ))
                        })?;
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
                extract_value_with_mapping(
                    item,
                    full_path,
                    fm,
                    dynamic_templates,
                    dynamic,
                    analysis,
                    out,
                    patch_fm,
                    has_patch,
                    copy_queue,
                )?;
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
                dynamic_templates,
                dynamic,
                analysis,
                out,
                &mut sub_patch,
                &mut sub_has_patch,
                copy_queue,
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
            let effective_ft = ft.unwrap_or(FieldType::Keyword);
            extract_scalar(val, full_path, effective_ft, fm, analysis, out)?;

            for dest in &fm.copy_to {
                copy_queue.push((dest.clone(), val.clone()));
            }

            // Populate multi-fields (e.g. `title.keyword`).
            for (sub_name, sub_fm) in &fm.fields {
                if let Some(sub_ft) = sub_fm.field_type {
                    let sub_path = format!("{full_path}.{sub_name}");
                    extract_scalar(val, &sub_path, sub_ft, sub_fm, analysis, out)?;
                }
            }
            Ok(())
        }
    }
}

fn extract_geo_point(val: &Value, path: &str, out: &mut ExtractedDoc) -> Result<()> {
    let pt = GeoPoint::from_es_value(val)?;
    out.f64_fields.push((format!("{path}.__lat"), pt.lat));
    out.f64_fields.push((format!("{path}.__lon"), pt.lon));
    out.keyword_fields
        .push((path.to_string(), format!("{:.6},{:.6}", pt.lat, pt.lon)));
    out.keyword_fields
        .push((format!("{path}.__geohash"), pt.geohash(8)));
    out.present_fields.push(path.to_string());
    Ok(())
}

fn extract_geo_shape(val: &Value, path: &str, out: &mut ExtractedDoc) -> Result<()> {
    // Store raw GeoJSON/WKT and extract centroid if coordinates exist
    let raw = serde_json::to_string(val).unwrap_or_default();
    out.keyword_fields.push((path.to_string(), raw));
    if let Some(coords) = val.get("coordinates") {
        let mut pts = Vec::new();
        collect_geojson_coords(coords, &mut pts);
        if !pts.is_empty() {
            let lat = pts.iter().map(|p| p.lat).sum::<f64>() / pts.len() as f64;
            let lon = pts.iter().map(|p| p.lon).sum::<f64>() / pts.len() as f64;
            out.f64_fields.push((format!("{path}.__lat"), lat));
            out.f64_fields.push((format!("{path}.__lon"), lon));
        }
    }
    out.present_fields.push(path.to_string());
    Ok(())
}

fn collect_geojson_coords(v: &Value, out: &mut Vec<GeoPoint>) {
    if let Some(arr) = v.as_array() {
        if arr.len() >= 2 && arr[0].is_number() && arr[1].is_number() {
            if let Ok(pt) = GeoPoint::new(arr[1].as_f64().unwrap_or(0.0), arr[0].as_f64().unwrap_or(0.0)) {
                out.push(pt);
            }
        } else {
            for item in arr {
                collect_geojson_coords(item, out);
            }
        }
    }
}

fn extract_join(val: &Value, path: &str, out: &mut ExtractedDoc) -> Result<()> {
    match val {
        Value::String(name) => {
            out.keyword_fields.push((path.to_string(), name.clone()));
            out.keyword_fields
                .push((format!("{path}.__name"), name.clone()));
            out.present_fields.push(path.to_string());
        }
        Value::Object(map) => {
            let name = map
                .get("name")
                .and_then(|v| v.as_str())
                .ok_or_else(|| RsError::MapperParsing(format!("join field [{path}] missing 'name'")))?;
            out.keyword_fields.push((path.to_string(), name.to_string()));
            out.keyword_fields
                .push((format!("{path}.__name"), name.to_string()));
            if let Some(parent) = map.get("parent").and_then(|v| v.as_str()) {
                out.keyword_fields
                    .push((format!("{path}.__parent"), parent.to_string()));
            }
            out.present_fields.push(path.to_string());
        }
        _ => {
            return Err(RsError::MapperParsing(format!(
                "join field [{path}] must be string or object"
            )));
        }
    }
    Ok(())
}

fn extract_completion(val: &Value, path: &str, out: &mut ExtractedDoc) -> Result<()> {
    let mut inputs = Vec::new();
    let mut weight = 1.0_f64;
    match val {
        Value::String(s) => inputs.push(s.clone()),
        Value::Array(arr) => {
            for item in arr {
                if let Some(s) = item.as_str() {
                    inputs.push(s.to_string());
                } else if let Some(obj) = item.as_object() {
                    if let Some(inp) = obj.get("input") {
                        collect_strings(inp, &mut inputs);
                    }
                    if let Some(w) = obj.get("weight").and_then(|v| v.as_f64()) {
                        weight = weight.max(w);
                    }
                }
            }
        }
        Value::Object(obj) => {
            if let Some(inp) = obj.get("input") {
                collect_strings(inp, &mut inputs);
            }
            if let Some(w) = obj.get("weight").and_then(|v| v.as_f64()) {
                weight = w;
            }
        }
        _ => {}
    }
    for inp in inputs {
        out.text_fields
            .push((path.to_string(), inp.clone(), "edge_ngram".to_string()));
        out.keyword_fields.push((format!("{path}.__suggest"), inp));
    }
    out.f64_fields.push((format!("{path}.__weight"), weight));
    out.present_fields.push(path.to_string());
    Ok(())
}

fn collect_strings(val: &Value, out: &mut Vec<String>) {
    match val {
        Value::String(s) => out.push(s.clone()),
        Value::Array(arr) => {
            for item in arr {
                if let Some(s) = item.as_str() {
                    out.push(s.to_string());
                }
            }
        }
        _ => {}
    }
}

fn extract_flattened(
    val: &Value,
    path: &str,
    fm: &FieldMapping,
    analysis: Option<&AnalysisSettings>,
    out: &mut ExtractedDoc,
) {
    match val {
        Value::Object(map) => {
            for (k, v) in map {
                extract_flattened(v, &format!("{path}.{k}"), fm, analysis, out);
                if !v.is_object() && !v.is_array() && !v.is_null() {
                    let s = normalize_if_needed(value_to_string(v), fm, analysis);
                    out.keyword_fields.push((path.to_string(), s));
                }
            }
            out.present_fields.push(path.to_string());
        }
        Value::Array(arr) => {
            for item in arr {
                extract_flattened(item, path, fm, analysis, out);
            }
        }
        Value::Null => {}
        other => {
            let s = normalize_if_needed(value_to_string(other), fm, analysis);
            out.keyword_fields.push((path.to_string(), s));
            out.present_fields.push(path.to_string());
        }
    }
}

fn extract_range_field(val: &Value, path: &str, ft: FieldType, out: &mut ExtractedDoc) -> Result<()> {
    let Some(map) = val.as_object() else {
        return Err(RsError::MapperParsing(format!(
            "range field [{path}] must be a JSON object with gte/gt/lte/lt"
        )));
    };
    let parse_bound = |v: &Value| -> Option<f64> {
        match ft {
            FieldType::DateRange => v
                .as_i64()
                .map(|m| m as f64)
                .or_else(|| v.as_str().and_then(parse_date_to_millis).map(|m| m as f64)),
            FieldType::IpRange => v
                .as_str()
                .and_then(crate::geo::parse_ipv4_u32)
                .map(|ip| ip as f64),
            _ => v
                .as_f64()
                .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
                .filter(|f| f.is_finite()),
        }
    };
    if let Some(lo) = map.get("gte").or_else(|| map.get("gt")).and_then(parse_bound) {
        out.f64_fields.push((format!("{path}.__gte"), lo));
    }
    if let Some(hi) = map.get("lte").or_else(|| map.get("lt")).and_then(parse_bound) {
        out.f64_fields.push((format!("{path}.__lte"), hi));
    }
    out.keyword_fields
        .push((path.to_string(), serde_json::to_string(val).unwrap_or_default()));
    out.present_fields.push(path.to_string());
    Ok(())
}

fn normalize_if_needed(s: String, fm: &FieldMapping, analysis: Option<&AnalysisSettings>) -> String {
    if let Some(norm) = &fm.normalizer {
        AnalyzerRegistry::normalize(norm, &s, analysis)
    } else {
        s
    }
}

fn extract_scalar(
    val: &Value,
    path: &str,
    ft: FieldType,
    fm: &FieldMapping,
    analysis: Option<&AnalysisSettings>,
    out: &mut ExtractedDoc,
) -> Result<()> {
    let allow_coerce = fm.coerce.unwrap_or(true);
    match ft {
        FieldType::Text => {
            let s = value_to_string(val);
            out.text_fields
                .push((path.to_string(), s, fm.effective_analyzer().to_string()));
            out.present_fields.push(path.to_string());
        }
        FieldType::SearchAsYouType => {
            let s = value_to_string(val);
            out.text_fields
                .push((path.to_string(), s.clone(), fm.effective_analyzer().to_string()));
            out.text_fields
                .push((format!("{path}._index_prefix"), s.clone(), "edge_ngram".to_string()));
            out.text_fields
                .push((format!("{path}._2gram"), s.clone(), "ngram".to_string()));
            out.keyword_fields.push((format!("{path}.__suggest"), s));
            out.present_fields.push(path.to_string());
        }
        FieldType::Keyword
        | FieldType::ConstantKeyword
        | FieldType::Wildcard
        | FieldType::Ip
        | FieldType::Version => {
            let s = normalize_if_needed(value_to_string(val), fm, analysis);
            if let Some(limit) = fm.ignore_above {
                if s.len() > limit {
                    return Ok(());
                }
            }
            out.keyword_fields.push((path.to_string(), s));
            out.present_fields.push(path.to_string());
        }
        FieldType::Binary => {
            // Binary is stored in _source only; mark field present for exists
            out.present_fields.push(path.to_string());
        }
        FieldType::Long
        | FieldType::Integer
        | FieldType::Short
        | FieldType::Byte
        | FieldType::UnsignedLong => {
            let v = match val {
                Value::Number(n) => n
                    .as_i64()
                    .or_else(|| n.as_u64().map(|u| u as i64))
                    .or_else(|| if allow_coerce { n.as_f64().map(|f| f as i64) } else { None }),
                Value::String(s) if allow_coerce => s.trim().parse::<i64>().ok(),
                Value::Bool(b) if allow_coerce => Some(if *b { 1 } else { 0 }),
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
        FieldType::Double
        | FieldType::Float
        | FieldType::HalfFloat
        | FieldType::ScaledFloat
        | FieldType::RankFeature => {
            let v = match val {
                Value::Number(n) => n.as_f64(),
                Value::String(s) if allow_coerce => s.trim().parse::<f64>().ok(),
                _ => None,
            }
            .filter(|f| f.is_finite())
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
                Value::String(s) if allow_coerce => match s.to_lowercase().as_str() {
                    "true" | "1" => true,
                    "false" | "0" => false,
                    _ => {
                        return Err(RsError::MapperParsing(format!(
                            "failed to parse boolean field [{path}] from [{s}]"
                        )));
                    }
                },
                Value::Number(n) if allow_coerce => n.as_i64().unwrap_or(0) != 0,
                _ => {
                    return Err(RsError::MapperParsing(format!(
                        "failed to parse boolean field [{path}]"
                    )));
                }
            };
            out.bool_fields.push((path.to_string(), v));
            out.present_fields.push(path.to_string());
        }
        FieldType::Date | FieldType::DateNanos => {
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
        FieldType::Object
        | FieldType::Nested
        | FieldType::DenseVector
        | FieldType::GeoPoint
        | FieldType::GeoShape
        | FieldType::Join
        | FieldType::Completion
        | FieldType::Flattened
        | FieldType::Alias
        | FieldType::Percolator
        | FieldType::RankFeatures
        | FieldType::SparseVector
        | FieldType::IntegerRange
        | FieldType::LongRange
        | FieldType::FloatRange
        | FieldType::DoubleRange
        | FieldType::DateRange
        | FieldType::IpRange => {}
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
            dynamic_templates: Vec::new(),
            properties: BTreeMap::new(),
        };
        let doc = json!({"unknown": "val"});
        let err = mapping.extract_document(&doc).unwrap_err();
        assert_eq!(err.es_error_type(), "mapper_parsing_exception");
    }

    #[test]
    fn test_dynamic_templates_copy_to_normalizer_null_value_and_geo() {
        let mapping = IndexMapping::from_es_json(json!({
            "dynamic_templates": [
                {
                    "strings_as_keywords": {
                        "match_mapping_type": "string",
                        "match": "*_id",
                        "mapping": { "type": "keyword" }
                    }
                }
            ],
            "properties": {
                "brand": {
                    "type": "keyword",
                    "normalizer": "lowercase",
                    "copy_to": "all_text",
                    "null_value": "UNKNOWN"
                },
                "all_text": { "type": "text" },
                "location": { "type": "geo_point" },
                "strict_num": { "type": "long", "coerce": false },
                "raw_blob": { "type": "object", "enabled": false },
                "env": { "type": "constant_keyword", "value": "prod" },
                "brand_alias": { "type": "alias", "path": "brand" }
            }
        }))
        .unwrap();

        let doc = json!({
            "brand": "Apple",
            "user_id": "u-99",
            "location": { "lat": 31.23, "lon": 121.47 },
            "raw_blob": { "ignored": 123 }
        });
        let (ex, patch) = mapping.extract_document(&doc).unwrap();
        assert!(ex.keyword_fields.iter().any(|(k, v)| k == "brand" && v == "apple"));
        assert!(ex.keyword_fields.iter().any(|(k, v)| k == "user_id" && v == "u-99"));
        assert!(ex.text_fields.iter().any(|(k, v, _)| k == "all_text" && v == "Apple"));
        assert!(ex.f64_fields.iter().any(|(k, _)| k == "location.__lat"));
        assert!(ex.keyword_fields.iter().any(|(k, v)| k == "env" && v == "prod"));
        assert!(!ex.present_fields.iter().any(|k| k.starts_with("raw_blob")));
        assert_eq!(mapping.resolve_alias("brand_alias"), "brand");

        let mut merged = mapping.clone();
        merged.merge_mapping(&patch.unwrap()).unwrap();
        assert_eq!(
            merged.resolve_field("user_id").unwrap().field_type,
            Some(FieldType::Keyword)
        );

        // null_value triggers when brand is null
        let (ex_null, _) = mapping.extract_document(&json!({"brand": null})).unwrap();
        assert!(ex_null.keyword_fields.iter().any(|(k, v)| k == "brand" && v == "unknown"));

        // coerce: false rejects string into long
        assert!(mapping.extract_document(&json!({"strict_num": "42"})).is_err());
    }

    #[test]
    fn test_dynamic_template_instantiate_prevents_json_injection() {
        let rule = DynamicTemplateRule {
            match_mapping_type: Some("string".into()),
            match_name: Some("*".into()),
            unmatch: None,
            path_match: None,
            path_unmatch: None,
            match_pattern: None,
            mapping: json!({
                "type": "keyword",
                "copy_to": ["target_{name}"]
            }),
        };
        // Field name containing quotes must NOT break JSON parsing or inject extra keys
        let injected_name = r#"x","type":"text","foo":""#;
        let fm = rule
            .instantiate(injected_name, "string")
            .expect("instantiate must handle quotes safely without JSON injection");
        assert_eq!(fm.field_type, Some(FieldType::Keyword));
        assert_eq!(fm.copy_to, vec![format!("target_{injected_name}")]);
    }
}

#[cfg(test)]
#[path = "mapping_tests.rs"]
mod mapping_tests;
