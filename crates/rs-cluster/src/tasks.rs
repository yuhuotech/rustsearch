use chrono::Utc;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskRecord {
    pub id: String,
    pub node: String,
    pub action: String,
    pub description: String,
    pub start_time_in_millis: i64,
    pub completed_at_millis: Option<i64>,
    pub cancellable: bool,
    pub cancelled: bool,
    pub completed: bool,
    pub response: Option<Value>,
    pub error: Option<String>,
    #[serde(default)]
    pub owner: Option<String>,
}

impl TaskRecord {
    pub fn running_time_in_nanos(&self) -> i64 {
        let end = self
            .completed_at_millis
            .unwrap_or_else(|| Utc::now().timestamp_millis());
        end.saturating_sub(self.start_time_in_millis) * 1_000_000
    }

    pub fn to_es_task_json(&self) -> Value {
        let mut obj = serde_json::Map::new();
        obj.insert("node".into(), json!(self.node));
        obj.insert("id".into(), json!(self.id));
        obj.insert("type".into(), json!("transport"));
        obj.insert("action".into(), json!(self.action));
        obj.insert("description".into(), json!(self.description));
        obj.insert("start_time_in_millis".into(), json!(self.start_time_in_millis));
        obj.insert("running_time_in_nanos".into(), json!(self.running_time_in_nanos()));
        obj.insert("cancellable".into(), json!(self.cancellable));
        obj.insert("cancelled".into(), json!(self.cancelled));
        Value::Object(obj)
    }

    pub fn to_es_get_json(&self) -> Value {
        let mut root = serde_json::Map::new();
        root.insert("completed".into(), json!(self.completed));
        root.insert("task".into(), self.to_es_task_json());
        if let Some(resp) = &self.response {
            root.insert("response".into(), resp.clone());
        }
        if let Some(err) = &self.error {
            root.insert("error".into(), json!({ "type": "task_failed", "reason": err }));
        }
        Value::Object(root)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AsyncSearchRecord {
    pub id: String,
    pub is_partial: bool,
    pub is_running: bool,
    pub start_time_in_millis: i64,
    pub expiration_time_in_millis: i64,
    pub response: Option<Value>,
    pub error: Option<String>,
    #[serde(default)]
    pub owner: Option<String>,
}

impl AsyncSearchRecord {
    pub fn to_es_json(&self) -> Value {
        let mut root = serde_json::Map::new();
        root.insert("id".into(), json!(self.id));
        root.insert("is_partial".into(), json!(self.is_partial));
        root.insert("is_running".into(), json!(self.is_running));
        root.insert("start_time_in_millis".into(), json!(self.start_time_in_millis));
        root.insert("expiration_time_in_millis".into(), json!(self.expiration_time_in_millis));
        if let Some(resp) = &self.response {
            root.insert("response".into(), resp.clone());
        }
        if let Some(err) = &self.error {
            root.insert("error".into(), json!({ "type": "search_phase_execution_exception", "reason": err }));
        }
        Value::Object(root)
    }
}

/// Manages long-running background tasks (`?wait_for_completion=false`, `/_tasks`) and `/_async_search` sessions.
pub struct TaskManager {
    node_name: String,
    seq: AtomicU64,
    tasks: DashMap<String, TaskRecord>,
    async_searches: DashMap<String, AsyncSearchRecord>,
}

impl TaskManager {
    pub fn new(node_name: String) -> Self {
        Self {
            node_name,
            seq: AtomicU64::new(1),
            tasks: DashMap::new(),
            async_searches: DashMap::new(),
        }
    }

    pub fn start_task(&self, action: &str, description: &str, cancellable: bool) -> String {
        self.start_task_with_owner(action, description, cancellable, None)
    }

    pub fn start_task_with_owner(
        &self,
        action: &str,
        description: &str,
        cancellable: bool,
        owner: Option<String>,
    ) -> String {
        let n = self.seq.fetch_add(1, Ordering::Relaxed);
        let id = format!("{}:{}", self.node_name, n);
        let rec = TaskRecord {
            id: id.clone(),
            node: self.node_name.clone(),
            action: action.to_string(),
            description: description.to_string(),
            start_time_in_millis: Utc::now().timestamp_millis(),
            completed_at_millis: None,
            cancellable,
            cancelled: false,
            completed: false,
            response: None,
            error: None,
            owner,
        };
        self.tasks.insert(id.clone(), rec);
        id
    }

    pub fn complete_task(&self, id: &str, response: Value) {
        if let Some(mut entry) = self.tasks.get_mut(id) {
            entry.completed = true;
            entry.completed_at_millis = Some(Utc::now().timestamp_millis());
            entry.response = Some(response);
        }
    }

    pub fn fail_task(&self, id: &str, error: String) {
        if let Some(mut entry) = self.tasks.get_mut(id) {
            entry.completed = true;
            entry.completed_at_millis = Some(Utc::now().timestamp_millis());
            entry.error = Some(error);
        }
    }

    pub fn cancel_task(&self, id: &str) -> Option<TaskRecord> {
        let mut entry = self.tasks.get_mut(id)?;
        if entry.cancellable {
            entry.cancelled = true;
            entry.completed = true;
            entry.completed_at_millis = Some(Utc::now().timestamp_millis());
        }
        Some(entry.clone())
    }

    pub fn get_task(&self, id: &str) -> Option<TaskRecord> {
        self.tasks.get(id).map(|e| e.clone())
    }

    pub fn list_tasks(&self, include_completed: bool) -> Vec<TaskRecord> {
        self.tasks
            .iter()
            .filter(|e| include_completed || !e.completed)
            .map(|e| e.clone())
            .collect()
    }

    pub fn start_async_search(&self, keep_alive_ms: i64) -> String {
        self.start_async_search_with_owner(keep_alive_ms, None)
    }

    pub fn start_async_search_with_owner(
        &self,
        keep_alive_ms: i64,
        owner: Option<String>,
    ) -> String {
        let id = format!("Fm{}", uuid::Uuid::new_v4().simple());
        let now = Utc::now().timestamp_millis();
        self.async_searches.insert(
            id.clone(),
            AsyncSearchRecord {
                id: id.clone(),
                is_partial: true,
                is_running: true,
                start_time_in_millis: now,
                expiration_time_in_millis: now.saturating_add(keep_alive_ms.clamp(60_000, 86_400_000)),
                response: None,
                error: None,
                owner,
            },
        );
        id
    }

    pub fn complete_async_search(&self, id: &str, response: Value) {
        if let Some(mut entry) = self.async_searches.get_mut(id) {
            entry.is_running = false;
            entry.is_partial = false;
            entry.response = Some(response);
        }
    }

    pub fn fail_async_search(&self, id: &str, err: String) {
        if let Some(mut entry) = self.async_searches.get_mut(id) {
            entry.is_running = false;
            entry.is_partial = false;
            entry.error = Some(err);
        }
    }

    pub fn get_async_search(&self, id: &str) -> Option<AsyncSearchRecord> {
        let now = Utc::now().timestamp_millis();
        let rec = self.async_searches.get(id)?.clone();
        if rec.expiration_time_in_millis < now {
            self.async_searches.remove(id);
            return None;
        }
        Some(rec)
    }

    pub fn delete_async_search(&self, id: &str) -> bool {
        self.async_searches.remove(id).is_some()
    }
}
