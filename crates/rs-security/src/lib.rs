use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use chrono::Utc;
use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use rand::RngCore;
use rs_common::{Result, RsError};
use rs_storage::wildcard_match;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::Sha256;
use std::collections::{BTreeMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use subtle::ConstantTimeEq;
use uuid::Uuid;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionPrivilege {
    Read,
    Write,
    Manage,
    ClusterAdmin,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FieldSecuritySpec {
    #[serde(default)]
    pub grant: Vec<String>,
    #[serde(default)]
    pub except: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexPrivilegeRule {
    pub names: Vec<String>,
    pub privileges: Vec<String>, // "all" | "read" | "write" | "manage" | "create_index" | "delete"
    #[serde(default)]
    pub field_security: Option<FieldSecuritySpec>,
    /// Optional ES Document-Level Security (DLS) query JSON (object or stringified JSON).
    #[serde(default)]
    pub query: Option<Value>,
}

#[derive(Debug, Clone, Default)]
pub struct DlsFlsPolicy {
    pub unrestricted: bool,
    pub dls_query: Option<Value>,
    pub fls_includes: Vec<String>,
    pub fls_excludes: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoleMappingSpec {
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub roles: Vec<String>,
    #[serde(default)]
    pub rules: Value,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEvent {
    pub timestamp_ms: i64,
    pub event_type: String,
    pub username: String,
    pub method: String,
    pub path: String,
    pub allowed: bool,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoleSpec {
    pub name: String,
    #[serde(default)]
    pub cluster: Vec<String>, // "all" | "monitor" | "manage"
    #[serde(default)]
    pub indices: Vec<IndexPrivilegeRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserRecord {
    pub username: String,
    pub password_salt: String,
    pub password_hash: String,
    pub roles: Vec<String>,
    pub enabled: bool,
    #[serde(default)]
    pub full_name: Option<String>,
    #[serde(default)]
    pub email: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiKeyRecord {
    pub id: String,
    pub name: String,
    pub key_hash: String,
    pub username: String,
    pub roles: Vec<String>,
    pub created_at_ms: i64,
    pub expiration_ms: Option<i64>,
    pub invalidated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthenticatedPrincipal {
    pub username: String,
    pub roles: Vec<String>,
    pub auth_type: String, // "basic" | "api_key" | "anonymous"
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct SecurityStoreData {
    users: BTreeMap<String, UserRecord>,
    roles: BTreeMap<String, RoleSpec>,
    api_keys: BTreeMap<String, ApiKeyRecord>,
    #[serde(default)]
    role_mappings: BTreeMap<String, RoleMappingSpec>,
}

/// Persistent RBAC Security Manager supporting ES-compatible Basic Auth, API Keys, Users, Roles,
/// Document-Level Security (DLS), Field-Level Security (FLS), Role Mappings, and Audit Logging.
pub struct SecurityManager {
    pub enabled: bool,
    path: PathBuf,
    audit_path: PathBuf,
    data: RwLock<SecurityStoreData>,
    audit_ring: RwLock<VecDeque<AuditEvent>>,
}

impl SecurityManager {
    pub fn open(data_dir: &Path, enabled: bool, bootstrap_password: Option<&str>) -> Result<Self> {
        let path = data_dir.join("security_store.json");
        let mut store = if path.exists() {
            let bytes = std::fs::read(&path)?;
            serde_json::from_slice::<SecurityStoreData>(&bytes)?
        } else {
            SecurityStoreData::default()
        };

        // Ensure built-in superuser, reader, and writer roles always exist.
        store.roles.entry("superuser".into()).or_insert(RoleSpec {
            name: "superuser".into(),
            cluster: vec!["all".into()],
            indices: vec![IndexPrivilegeRule {
                names: vec!["*".into()],
                privileges: vec!["all".into()],
                field_security: None,
                query: None,
            }],
        });
        store.roles.entry("reader".into()).or_insert(RoleSpec {
            name: "reader".into(),
            cluster: vec!["monitor".into()],
            indices: vec![IndexPrivilegeRule {
                names: vec!["*".into()],
                privileges: vec!["read".into()],
                field_security: None,
                query: None,
            }],
        });
        store.roles.entry("writer".into()).or_insert(RoleSpec {
            name: "writer".into(),
            cluster: vec!["monitor".into()],
            indices: vec![IndexPrivilegeRule {
                names: vec!["*".into()],
                privileges: vec!["read".into(), "write".into(), "create_index".into()],
                field_security: None,
                query: None,
            }],
        });

        // Bootstrap default `elastic` superuser if no users exist yet.
        if !store.users.contains_key("elastic") {
            let pwd = bootstrap_password.unwrap_or("rustsearch");
            let (salt, hash) = hash_password(pwd);
            store.users.insert(
                "elastic".into(),
                UserRecord {
                    username: "elastic".into(),
                    password_salt: salt,
                    password_hash: hash,
                    roles: vec!["superuser".into()],
                    enabled: true,
                    full_name: Some("Built-in Superuser".into()),
                    email: None,
                },
            );
        }

        let mgr = Self {
            enabled,
            path,
            audit_path: data_dir.join("security_audit.jsonl"),
            data: RwLock::new(store),
            audit_ring: RwLock::new(VecDeque::with_capacity(256)),
        };
        mgr.persist()?;
        Ok(mgr)
    }

    fn persist(&self) -> Result<()> {
        let guard = self.data.read();
        let bytes = serde_json::to_vec_pretty(&*guard)?;
        let tmp = self.path.with_extension("json.tmp");
        {
            let mut f: File = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }

    /// Authenticates `Authorization` header (`Basic ...` or `ApiKey ...`).
    pub fn authenticate_header(&self, auth_header: Option<&str>) -> std::result::Result<AuthenticatedPrincipal, &'static str> {
        if !self.enabled {
            return Ok(AuthenticatedPrincipal {
                username: "anonymous".into(),
                roles: vec!["superuser".into()],
                auth_type: "anonymous".into(),
            });
        }
        let Some(raw) = auth_header else {
            return Err("missing authentication credentials");
        };
        if let Some(b64) = raw.strip_prefix("Basic ") {
            let decoded = B64.decode(b64.trim()).map_err(|_| "invalid Basic header")?;
            let text = String::from_utf8(decoded).map_err(|_| "invalid UTF-8 credentials")?;
            let (user, pass) = text.split_once(':').ok_or("malformed Basic credentials")?;
            let guard = self.data.read();
            let rec = guard
                .users
                .get(user)
                .ok_or("invalid username or password")?;
            if !rec.enabled || !verify_password(pass, &rec.password_salt, &rec.password_hash) {
                return Err("invalid username or password");
            }
            let mut effective_roles = rec.roles.clone();
            apply_role_mappings(&guard.role_mappings, &rec.username, &mut effective_roles);
            return Ok(AuthenticatedPrincipal {
                username: rec.username.clone(),
                roles: effective_roles,
                auth_type: "basic".into(),
            });
        }
        if let Some(b64) = raw
            .strip_prefix("ApiKey ")
            .or_else(|| raw.strip_prefix("Bearer "))
        {
            let decoded = B64.decode(b64.trim()).map_err(|_| "invalid ApiKey header")?;
            let text = String::from_utf8(decoded).map_err(|_| "invalid ApiKey encoding")?;
            let (id, secret) = text.split_once(':').ok_or("malformed ApiKey token")?;
            let guard = self.data.read();
            let rec = guard.api_keys.get(id).ok_or("unknown API key")?;
            if rec.invalidated {
                return Err("API key invalidated");
            }
            if let Some(exp) = rec.expiration_ms {
                if Utc::now().timestamp_millis() > exp {
                    return Err("API key expired");
                }
            }
            let expected = hash_secret(id, secret);
            if expected.as_bytes().ct_eq(rec.key_hash.as_bytes()).unwrap_u8() != 1 {
                return Err("invalid API key secret");
            }
            return Ok(AuthenticatedPrincipal {
                username: rec.username.clone(),
                roles: rec.roles.clone(),
                auth_type: "api_key".into(),
            });
        }
        Err("unsupported Authorization scheme (expected Basic or ApiKey)")
    }

    pub fn is_superuser(&self, principal: &AuthenticatedPrincipal) -> bool {
        !self.enabled || principal.roles.iter().any(|r| r == "superuser")
    }

    /// Prevents non-superusers from granting `superuser` or `cluster: ["all"]` roles.
    pub fn can_grant_roles(
        &self,
        principal: &AuthenticatedPrincipal,
        target_roles: &[String],
    ) -> bool {
        if self.is_superuser(principal) {
            return true;
        }
        let guard = self.data.read();
        for rname in target_roles {
            if rname == "superuser" {
                return false;
            }
            if let Some(spec) = guard.roles.get(rname) {
                if spec.cluster.iter().any(|c| c == "all") {
                    return false;
                }
            }
        }
        true
    }

    /// Verifies that a principal owns a stateful resource (PIT, Scroll, Task, AsyncSearch) or is superuser.
    pub fn authorize_owner(
        &self,
        principal: Option<&AuthenticatedPrincipal>,
        owner: Option<&str>,
    ) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        let Some(p) = principal else {
            return Err(RsError::SecurityException(
                "missing authentication credentials".into(),
            ));
        };
        if self.is_superuser(p) {
            return Ok(());
        }
        if owner == Some(p.username.as_str()) {
            return Ok(());
        }
        Err(RsError::SecurityException(format!(
            "user [{}] is not authorized to access resource owned by another user",
            p.username
        )))
    }

    /// Checks RBAC authorization for a single concrete index/pattern token.
    pub fn authorize_single_index(
        &self,
        principal: &AuthenticatedPrincipal,
        idx: &str,
        action: ActionPrivilege,
    ) -> bool {
        if !self.enabled {
            return true;
        }
        let guard = self.data.read();
        for role_name in &principal.roles {
            if role_name == "superuser" {
                return true;
            }
            let Some(role) = guard.roles.get(role_name) else {
                continue;
            };
            for rule in &role.indices {
                let name_ok = rule
                    .names
                    .iter()
                    .any(|pat| pat == "*" || wildcard_match(pat, idx));
                if !name_ok {
                    continue;
                }
                let priv_ok = rule.privileges.iter().any(|p| match action {
                    ActionPrivilege::Read => matches!(p.as_str(), "all" | "read"),
                    ActionPrivilege::Write => {
                        matches!(p.as_str(), "all" | "write" | "create_index")
                    }
                    ActionPrivilege::Manage => {
                        matches!(p.as_str(), "all" | "manage" | "delete" | "create_index")
                    }
                    ActionPrivilege::ClusterAdmin => p == "all",
                });
                if priv_ok {
                    return true;
                }
            }
        }
        false
    }

    /// Checks RBAC authorization for an index pattern (comma-separated targets checked individually)
    /// or cluster-scoped action.
    pub fn authorize(
        &self,
        principal: &AuthenticatedPrincipal,
        index_target: Option<&str>,
        action: ActionPrivilege,
    ) -> bool {
        if !self.enabled {
            return true;
        }
        if let Some(raw) = index_target {
            let parts: Vec<&str> = raw
                .split(',')
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .collect();
            if parts.is_empty() {
                return false;
            }
            return parts
                .iter()
                .all(|part| self.authorize_single_index(principal, part, action));
        }

        let guard = self.data.read();
        for role_name in &principal.roles {
            if role_name == "superuser" {
                return true;
            }
            let Some(role) = guard.roles.get(role_name) else {
                continue;
            };
            let ok = match action {
                ActionPrivilege::Read => role
                    .cluster
                    .iter()
                    .any(|c| matches!(c.as_str(), "all" | "monitor" | "manage")),
                ActionPrivilege::Write | ActionPrivilege::Manage | ActionPrivilege::ClusterAdmin => {
                    role.cluster.iter().any(|c| c == "all" || c == "manage")
                }
            };
            if ok {
                return true;
            }
        }
        false
    }

    /// Resolves effective Document-Level Security (DLS) query and Field-Level Security (FLS) filters
    /// for a principal reading `index_target` (plus optional extra target names such as data stream name).
    /// Strictly Fail-Closed: malformed DLS queries or missing read rules yield `match_none`.
    pub fn resolve_dls_fls(
        &self,
        principal: &AuthenticatedPrincipal,
        index_target: &str,
    ) -> DlsFlsPolicy {
        self.resolve_dls_fls_with_aliases(principal, index_target, &[])
    }

    pub fn resolve_dls_fls_with_aliases(
        &self,
        principal: &AuthenticatedPrincipal,
        index_target: &str,
        extra_names: &[&str],
    ) -> DlsFlsPolicy {
        if !self.enabled || principal.roles.iter().any(|r| r == "superuser") {
            return DlsFlsPolicy {
                unrestricted: true,
                ..Default::default()
            };
        }
        let guard = self.data.read();
        let mut matched_any_rule = false;
        let mut dls_queries: Vec<Value> = Vec::new();
        let mut any_unrestricted_docs = false;
        let mut fls_grants: Vec<String> = Vec::new();
        let mut fls_excepts: Vec<String> = Vec::new();
        let mut any_unrestricted_fields = false;

        for role_name in &principal.roles {
            let Some(role) = guard.roles.get(role_name) else {
                continue;
            };
            for rule in &role.indices {
                let name_ok = rule.names.iter().any(|pat| {
                    pat == "*"
                        || wildcard_match(pat, index_target)
                        || extra_names.iter().any(|alt| wildcard_match(pat, alt))
                });
                if !name_ok {
                    continue;
                }
                let can_read = rule
                    .privileges
                    .iter()
                    .any(|p| matches!(p.as_str(), "all" | "read"));
                if !can_read {
                    continue;
                }
                matched_any_rule = true;
                if let Some(q) = &rule.query {
                    // ES allows `query` to be either a JSON object or a stringified JSON query.
                    // Fail-Closed: invalid DLS syntax evaluates to `match_none` instead of opening access.
                    let parsed_q = if let Some(s) = q.as_str() {
                        serde_json::from_str::<Value>(s)
                            .ok()
                            .filter(|v| v.is_object())
                    } else if q.is_object() {
                        Some(q.clone())
                    } else {
                        None
                    };
                    match parsed_q {
                        Some(pq) => dls_queries.push(pq),
                        None => dls_queries.push(serde_json::json!({ "match_none": {} })),
                    }
                } else {
                    any_unrestricted_docs = true;
                }

                if let Some(fs) = &rule.field_security {
                    for g in &fs.grant {
                        if !fls_grants.contains(g) {
                            fls_grants.push(g.clone());
                        }
                    }
                    for e in &fs.except {
                        if !fls_excepts.contains(e) {
                            fls_excepts.push(e.clone());
                        }
                    }
                } else {
                    any_unrestricted_fields = true;
                }
            }
        }

        if !matched_any_rule {
            return DlsFlsPolicy {
                unrestricted: false,
                dls_query: Some(serde_json::json!({ "match_none": {} })),
                fls_includes: Vec::new(),
                fls_excludes: vec!["*".into()],
            };
        }

        let dls_query = if any_unrestricted_docs || dls_queries.is_empty() {
            None
        } else if dls_queries.len() == 1 {
            dls_queries.into_iter().next()
        } else {
            Some(serde_json::json!({
                "bool": {
                    "should": dls_queries,
                    "minimum_should_match": 1
                }
            }))
        };

        let (fls_includes, fls_excludes) = if any_unrestricted_fields {
            (Vec::new(), Vec::new())
        } else {
            (fls_grants, fls_excepts)
        };

        DlsFlsPolicy {
            unrestricted: dls_query.is_none() && fls_includes.is_empty() && fls_excludes.is_empty(),
            dls_query,
            fls_includes,
            fls_excludes,
        }
    }

    pub fn change_password(&self, username: &str, new_password: &str) -> Result<bool> {
        let (salt, hash) = hash_password(new_password);
        let updated = {
            let mut g = self.data.write();
            if let Some(u) = g.users.get_mut(username) {
                u.password_salt = salt;
                u.password_hash = hash;
                true
            } else {
                false
            }
        };
        if updated {
            self.persist()?;
        }
        Ok(updated)
    }

    pub fn upsert_role_mapping(&self, mapping: RoleMappingSpec) -> Result<bool> {
        let created = {
            let mut g = self.data.write();
            let existed = g.role_mappings.contains_key(&mapping.name);
            g.role_mappings.insert(mapping.name.clone(), mapping);
            !existed
        };
        self.persist()?;
        Ok(created)
    }

    pub fn delete_role_mapping(&self, name: &str) -> Result<bool> {
        let removed = self.data.write().role_mappings.remove(name).is_some();
        if removed {
            self.persist()?;
        }
        Ok(removed)
    }

    pub fn list_role_mappings(&self) -> Vec<RoleMappingSpec> {
        self.data.read().role_mappings.values().cloned().collect()
    }

    pub fn record_audit(
        &self,
        event_type: &str,
        username: &str,
        method: &str,
        path: &str,
        allowed: bool,
        detail: &str,
    ) {
        let ev = AuditEvent {
            timestamp_ms: Utc::now().timestamp_millis(),
            event_type: event_type.to_string(),
            username: username.to_string(),
            method: method.to_string(),
            path: path.to_string(),
            allowed,
            detail: detail.to_string(),
        };
        {
            let mut ring = self.audit_ring.write();
            if ring.len() >= 1000 {
                ring.pop_front();
            }
            ring.push_back(ev.clone());
        }
        if let Ok(line) = serde_json::to_string(&ev) {
            if let Ok(mut f) = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.audit_path)
            {
                let _ = writeln!(f, "{line}");
            }
        }
    }

    pub fn recent_audit_events(&self, limit: usize) -> Vec<AuditEvent> {
        let ring = self.audit_ring.read();
        ring.iter()
            .rev()
            .take(limit.max(1))
            .cloned()
            .collect()
    }

    // ---------- Management CRUD ----------

    pub fn upsert_user(
        &self,
        username: String,
        password: String,
        roles: Vec<String>,
        full_name: Option<String>,
        email: Option<String>,
        enabled: bool,
    ) -> Result<bool> {
        let (salt, hash) = hash_password(&password);
        let created = {
            let mut g = self.data.write();
            let existed = g.users.contains_key(&username);
            g.users.insert(
                username.clone(),
                UserRecord {
                    username,
                    password_salt: salt,
                    password_hash: hash,
                    roles,
                    enabled,
                    full_name,
                    email,
                },
            );
            !existed
        };
        self.persist()?;
        Ok(created)
    }

    pub fn delete_user(&self, username: &str) -> Result<bool> {
        let removed = self.data.write().users.remove(username).is_some();
        if removed {
            self.persist()?;
        }
        Ok(removed)
    }

    pub fn list_users(&self) -> Vec<UserRecord> {
        self.data.read().users.values().cloned().collect()
    }

    pub fn upsert_role(&self, role: RoleSpec) -> Result<bool> {
        let created = {
            let mut g = self.data.write();
            let existed = g.roles.contains_key(&role.name);
            g.roles.insert(role.name.clone(), role);
            !existed
        };
        self.persist()?;
        Ok(created)
    }

    pub fn delete_role(&self, name: &str) -> Result<bool> {
        let removed = self.data.write().roles.remove(name).is_some();
        if removed {
            self.persist()?;
        }
        Ok(removed)
    }

    pub fn list_roles(&self) -> Vec<RoleSpec> {
        self.data.read().roles.values().cloned().collect()
    }

    /// Issues an ES-compatible API key returning `(id, raw_secret, base64_encoded_token)`.
    pub fn create_api_key(
        &self,
        name: String,
        username: String,
        roles: Vec<String>,
        expiration_ms: Option<i64>,
    ) -> Result<(String, String, String)> {
        let id = format!("rsak_{}", Uuid::now_v7().simple());
        let mut raw_secret_bytes = [0u8; 24];
        rand::thread_rng().fill_bytes(&mut raw_secret_bytes);
        let secret = hex::encode(raw_secret_bytes);
        let encoded = B64.encode(format!("{id}:{secret}"));
        let key_hash = hash_secret(&id, &secret);

        let rec = ApiKeyRecord {
            id: id.clone(),
            name,
            key_hash,
            username,
            roles,
            created_at_ms: Utc::now().timestamp_millis(),
            expiration_ms,
            invalidated: false,
        };
        self.data.write().api_keys.insert(id.clone(), rec);
        self.persist()?;
        Ok((id, secret, encoded))
    }

    pub fn invalidate_api_key(&self, id: &str) -> Result<bool> {
        let changed = {
            let mut g = self.data.write();
            if let Some(k) = g.api_keys.get_mut(id) {
                k.invalidated = true;
                true
            } else {
                false
            }
        };
        if changed {
            self.persist()?;
        }
        Ok(changed)
    }

    pub fn list_api_keys(&self) -> Vec<ApiKeyRecord> {
        self.data.read().api_keys.values().cloned().collect()
    }
}

fn apply_role_mappings(
    mappings: &BTreeMap<String, RoleMappingSpec>,
    username: &str,
    out_roles: &mut Vec<String>,
) {
    for rm in mappings.values() {
        if !rm.enabled {
            continue;
        }
        if role_mapping_matches(&rm.rules, username) {
            for r in &rm.roles {
                if !out_roles.contains(r) {
                    out_roles.push(r.clone());
                }
            }
        }
    }
}

fn role_mapping_matches(rule: &Value, username: &str) -> bool {
    let Some(obj) = rule.as_object() else {
        return false;
    };
    if let Some(field_obj) = obj.get("field").and_then(|v| v.as_object()) {
        if let Some(target_user) = field_obj.get("username").and_then(|v| v.as_str()) {
            return wildcard_match(target_user, username);
        }
    }
    if let Some(all) = obj.get("all").and_then(|v| v.as_array()) {
        return !all.is_empty() && all.iter().all(|r| role_mapping_matches(r, username));
    }
    if let Some(any) = obj.get("any").and_then(|v| v.as_array()) {
        return any.iter().any(|r| role_mapping_matches(r, username));
    }
    if let Some(except) = obj.get("except") {
        return !role_mapping_matches(except, username);
    }
    false
}

fn hash_password(password: &str) -> (String, String) {
    let mut salt_bytes = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut salt_bytes);
    let salt = hex::encode(salt_bytes);
    let hash = derive_hash(&salt, password);
    (salt, hash)
}

fn verify_password(password: &str, salt: &str, expected_hash: &str) -> bool {
    let actual = derive_hash(salt, password);
    actual.as_bytes().ct_eq(expected_hash.as_bytes()).unwrap_u8() == 1
}

/// Stretched HMAC-SHA256 password derivation (10,000 iterations) with zero native C dependencies.
fn derive_hash(salt: &str, secret: &str) -> String {
    let mut state = hash_secret(salt, secret);
    for _ in 0..10_000 {
        state = hash_secret(salt, &state);
    }
    state
}

fn hash_secret(key: &str, msg: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(key.as_bytes()).expect("hmac key");
    mac.update(msg.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

pub fn ensure_auth_error(msg: &str) -> RsError {
    RsError::SecurityException(msg.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_basic_auth_api_key_and_rbac_enforcement() {
        let dir = tempdir().unwrap();
        let mgr = SecurityManager::open(dir.path(), true, Some("secret123")).unwrap();

        // 1. Default elastic superuser Basic auth
        let hdr = format!("Basic {}", B64.encode("elastic:secret123"));
        let p = mgr.authenticate_header(Some(&hdr)).unwrap();
        assert_eq!(p.username, "elastic");
        assert!(mgr.authorize(&p, Some("any-index"), ActionPrivilege::Manage));

        // Wrong password rejected
        let bad = format!("Basic {}", B64.encode("elastic:wrong"));
        assert!(mgr.authenticate_header(Some(&bad)).is_err());

        // 2. Scoped role with DLS & FLS + user + API key
        mgr.upsert_role(RoleSpec {
            name: "logs_reader".into(),
            cluster: vec!["monitor".into()],
            indices: vec![IndexPrivilegeRule {
                names: vec!["logs-*".into()],
                privileges: vec!["read".into()],
                field_security: Some(FieldSecuritySpec {
                    grant: vec!["*".into()],
                    except: vec!["secret".into()],
                }),
                query: Some(serde_json::json!({ "term": { "tenant": "acme" } })),
            }],
        })
        .unwrap();
        let (kid, _sec, encoded) = mgr
            .create_api_key("ci-reader".into(), "bot".into(), vec!["logs_reader".into()], None)
            .unwrap();
        let api_hdr = format!("ApiKey {encoded}");
        let p2 = mgr.authenticate_header(Some(&api_hdr)).unwrap();
        assert!(mgr.authorize(&p2, Some("logs-2026"), ActionPrivilege::Read));
        assert!(!mgr.authorize(&p2, Some("logs-2026"), ActionPrivilege::Write));
        assert!(!mgr.authorize(&p2, Some("secrets-idx"), ActionPrivilege::Read));

        let dls_fls = mgr.resolve_dls_fls(&p2, "logs-2026");
        assert!(!dls_fls.unrestricted);
        assert_eq!(dls_fls.dls_query.unwrap()["term"]["tenant"], "acme");
        assert_eq!(dls_fls.fls_excludes, vec!["secret".to_string()]);

        // 3. Password change + Role Mapping + Audit Log
        mgr.upsert_user("alice".into(), "oldpw".into(), vec![], None, None, true)
            .unwrap();
        mgr.change_password("alice", "newpw").unwrap();
        mgr.upsert_role_mapping(RoleMappingSpec {
            name: "map-alice".into(),
            enabled: true,
            roles: vec!["logs_reader".into()],
            rules: serde_json::json!({ "field": { "username": "ali*" } }),
        })
        .unwrap();
        let alice_hdr = format!("Basic {}", B64.encode("alice:newpw"));
        let pa = mgr.authenticate_header(Some(&alice_hdr)).unwrap();
        assert!(pa.roles.contains(&"logs_reader".to_string()));

        mgr.record_audit("access_granted", "alice", "GET", "/logs-2026/_search", true, "ok");
        assert_eq!(mgr.recent_audit_events(10).len(), 1);

        // 4. Invalidate API key
        mgr.invalidate_api_key(&kid).unwrap();
        assert!(mgr.authenticate_header(Some(&api_hdr)).is_err());
    }
}

#[cfg(test)]
mod lib_tests;
