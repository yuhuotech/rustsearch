use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use chrono::Utc;
use hmac::{Hmac, Mac};
use parking_lot::RwLock;
use rand::RngCore;
use rs_common::{Result, RsError};
use rs_storage::wildcard_match;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::collections::BTreeMap;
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexPrivilegeRule {
    pub names: Vec<String>,
    pub privileges: Vec<String>, // "all" | "read" | "write" | "manage" | "create_index" | "delete"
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
}

/// Persistent RBAC Security Manager supporting ES-compatible Basic Auth, API Keys, Users, and Roles.
pub struct SecurityManager {
    pub enabled: bool,
    path: PathBuf,
    data: RwLock<SecurityStoreData>,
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
            }],
        });
        store.roles.entry("reader".into()).or_insert(RoleSpec {
            name: "reader".into(),
            cluster: vec!["monitor".into()],
            indices: vec![IndexPrivilegeRule {
                names: vec!["*".into()],
                privileges: vec!["read".into()],
            }],
        });
        store.roles.entry("writer".into()).or_insert(RoleSpec {
            name: "writer".into(),
            cluster: vec!["monitor".into()],
            indices: vec![IndexPrivilegeRule {
                names: vec!["*".into()],
                privileges: vec!["read".into(), "write".into(), "create_index".into()],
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
            data: RwLock::new(store),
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
            return Ok(AuthenticatedPrincipal {
                username: rec.username.clone(),
                roles: rec.roles.clone(),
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

    /// Checks RBAC authorization for an index pattern and privilege level.
    pub fn authorize(
        &self,
        principal: &AuthenticatedPrincipal,
        index_target: Option<&str>,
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
            match action {
                ActionPrivilege::ClusterAdmin => {
                    if role.cluster.iter().any(|c| c == "all" || c == "manage") {
                        return true;
                    }
                }
                _ => {
                    if let Some(idx) = index_target {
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
                    } else if role
                        .cluster
                        .iter()
                        .any(|c| matches!(c.as_str(), "all" | "monitor" | "manage"))
                    {
                        return true;
                    }
                }
            }
        }
        false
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
    RsError::IllegalArgument(format!("security_exception: {msg}"))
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

        // 2. Scoped role + user + API key
        mgr.upsert_role(RoleSpec {
            name: "logs_reader".into(),
            cluster: vec!["monitor".into()],
            indices: vec![IndexPrivilegeRule {
                names: vec!["logs-*".into()],
                privileges: vec!["read".into()],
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

        // 3. Invalidate API key
        mgr.invalidate_api_key(&kid).unwrap();
        assert!(mgr.authenticate_header(Some(&api_hdr)).is_err());
    }
}
