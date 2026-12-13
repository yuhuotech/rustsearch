use serde_json::{Value, json};
use thiserror::Error;

pub type Result<T> = std::result::Result<T, RsError>;

/// Unified error type that maps directly onto Elasticsearch 8.x REST error envelopes.
#[derive(Debug, Error)]
pub enum RsError {
    #[error("no such index [{0}]")]
    IndexNotFound(String),

    #[error("index [{0}] already exists")]
    ResourceAlreadyExists(String),

    #[error("document [{id}] not found in index [{index}]")]
    DocumentMissing { index: String, id: String },

    #[error("version conflict, document [{id}] already exists or sequence number mismatch: {reason}")]
    VersionConflict { id: String, reason: String },

    #[error("failed to parse mapping or field: {0}")]
    MapperParsing(String),

    #[error("failed to parse request or query: {0}")]
    ParsingException(String),

    #[error("illegal argument: {0}")]
    IllegalArgument(String),

    #[error("security exception: {0}")]
    SecurityException(String),

    #[error("circuit breaking exception: {0}")]
    CircuitBreaking(String),

    #[error("corrupt data: {0}")]
    CorruptData(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("internal error: {0}")]
    Internal(String),
}

impl RsError {
    pub fn status_code(&self) -> u16 {
        match self {
            RsError::IndexNotFound(_) | RsError::DocumentMissing { .. } => 404,
            RsError::SecurityException(_) => 403,
            RsError::ResourceAlreadyExists(_)
            | RsError::MapperParsing(_)
            | RsError::ParsingException(_)
            | RsError::IllegalArgument(_)
            | RsError::Json(_) => 400,
            RsError::VersionConflict { .. } => 409,
            RsError::CircuitBreaking(_) => 429,
            RsError::CorruptData(_) | RsError::Io(_) | RsError::Internal(_) => 500,
        }
    }

    pub fn es_error_type(&self) -> &'static str {
        match self {
            RsError::IndexNotFound(_) => "index_not_found_exception",
            RsError::ResourceAlreadyExists(_) => "resource_already_exists_exception",
            RsError::DocumentMissing { .. } => "document_missing_exception",
            RsError::VersionConflict { .. } => "version_conflict_engine_exception",
            RsError::MapperParsing(_) => "mapper_parsing_exception",
            RsError::ParsingException(_) | RsError::Json(_) => "parsing_exception",
            RsError::IllegalArgument(_) => "illegal_argument_exception",
            RsError::SecurityException(_) => "security_exception",
            RsError::CircuitBreaking(_) => "circuit_breaking_exception",
            RsError::CorruptData(_) => "corrupt_index_exception",
            RsError::Io(_) | RsError::Internal(_) => "internal_server_error",
        }
    }

    pub fn index_name(&self) -> Option<&str> {
        match self {
            RsError::IndexNotFound(idx) | RsError::ResourceAlreadyExists(idx) => Some(idx),
            RsError::DocumentMissing { index, .. } => Some(index),
            _ => None,
        }
    }

    /// Format as standard Elasticsearch 8.x error response envelope.
    pub fn to_es_json(&self) -> Value {
        let status = self.status_code();
        let error_type = self.es_error_type();
        let reason = self.to_string();

        let mut cause = serde_json::Map::new();
        cause.insert("type".to_string(), json!(error_type));
        cause.insert("reason".to_string(), json!(reason));
        if let Some(idx) = self.index_name() {
            cause.insert("index".to_string(), json!(idx));
            cause.insert("resource.type".to_string(), json!("index_or_alias"));
            cause.insert("resource.id".to_string(), json!(idx));
        }

        let mut error_obj = cause.clone();
        error_obj.insert("root_cause".to_string(), json!([Value::Object(cause)]));

        json!({
            "error": Value::Object(error_obj),
            "status": status
        })
    }
}

#[cfg(test)]
#[path = "error_tests.rs"]
mod error_tests;
