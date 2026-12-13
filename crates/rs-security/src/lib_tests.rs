use super::*;
use serde_json::json;
use tempfile::tempdir;

#[test]
fn test_disabled_security_and_reopen_persistence() {
    let dir = tempdir().unwrap();

    // 1. Disabled mode returns anonymous superuser and permits all actions/owners/DLS
    let disabled_mgr = SecurityManager::open(dir.path(), false, Some("initpass")).unwrap();
    let anon = disabled_mgr.authenticate_header(None).unwrap();
    assert_eq!(anon.username, "anonymous");
    assert_eq!(anon.roles, vec!["superuser".to_string()]);
    assert_eq!(anon.auth_type, "anonymous");
    assert!(disabled_mgr.is_superuser(&anon));
    assert!(disabled_mgr.authorize_single_index(&anon, "any", ActionPrivilege::ClusterAdmin));
    assert!(disabled_mgr.authorize(&anon, Some("any"), ActionPrivilege::Manage));
    assert!(disabled_mgr.authorize(&anon, None, ActionPrivilege::ClusterAdmin));
    assert!(disabled_mgr.authorize_owner(None, Some("other")).is_ok());
    assert!(disabled_mgr.resolve_dls_fls(&anon, "any").unrestricted);

    // Mutate state and reopen from disk to exercise SecurityStoreData deserialization path
    assert!(disabled_mgr
        .upsert_user(
            "persisted".into(),
            "pw123".into(),
            vec!["reader".into()],
            Some("Persisted User".into()),
            Some("p@example.com".into()),
            true,
        )
        .unwrap());
    assert!(!disabled_mgr
        .upsert_user(
            "persisted".into(),
            "pw456".into(),
            vec!["reader".into()],
            None,
            None,
            true,
        )
        .unwrap());

    let reopened = SecurityManager::open(dir.path(), true, Some("ignored")).unwrap();
    let hdr = format!("Basic {}", B64.encode("persisted:pw456"));
    let principal = reopened.authenticate_header(Some(&hdr)).unwrap();
    assert_eq!(principal.username, "persisted");
    assert_eq!(principal.auth_type, "basic");
}

#[test]
fn test_authentication_error_branches_basic_apikey_bearer_and_scheme() {
    let dir = tempdir().unwrap();
    let mgr = SecurityManager::open(dir.path(), true, Some("adminpw")).unwrap();

    // Missing header
    assert_eq!(
        mgr.authenticate_header(None).unwrap_err(),
        "missing authentication credentials"
    );

    // Unsupported scheme
    assert_eq!(
        mgr.authenticate_header(Some("Digest foo=bar")).unwrap_err(),
        "unsupported Authorization scheme (expected Basic or ApiKey)"
    );

    // Basic auth malformed cases
    assert_eq!(
        mgr.authenticate_header(Some("Basic !!!not-base64!!!")).unwrap_err(),
        "invalid Basic header"
    );
    let invalid_utf8_b64 = B64.encode([0xff, 0xfe, 0xfd]);
    assert_eq!(
        mgr.authenticate_header(Some(&format!("Basic {invalid_utf8_b64}")))
            .unwrap_err(),
        "invalid UTF-8 credentials"
    );
    let no_colon = B64.encode("elastic_no_colon");
    assert_eq!(
        mgr.authenticate_header(Some(&format!("Basic {no_colon}")))
            .unwrap_err(),
        "malformed Basic credentials"
    );
    let unknown_user = B64.encode("nobody:pw");
    assert_eq!(
        mgr.authenticate_header(Some(&format!("Basic {unknown_user}")))
            .unwrap_err(),
        "invalid username or password"
    );

    // Disabled user rejected
    mgr.upsert_user(
        "disabled_u".into(),
        "pw".into(),
        vec!["reader".into()],
        None,
        None,
        false,
    )
    .unwrap();
    let disabled_hdr = format!("Basic {}", B64.encode("disabled_u:pw"));
    assert_eq!(
        mgr.authenticate_header(Some(&disabled_hdr)).unwrap_err(),
        "invalid username or password"
    );

    // API key malformed / unknown / wrong secret / expired / Bearer prefix
    assert_eq!(
        mgr.authenticate_header(Some("ApiKey ***")).unwrap_err(),
        "invalid ApiKey header"
    );
    assert_eq!(
        mgr.authenticate_header(Some(&format!("ApiKey {invalid_utf8_b64}")))
            .unwrap_err(),
        "invalid ApiKey encoding"
    );
    assert_eq!(
        mgr.authenticate_header(Some(&format!("ApiKey {}", B64.encode("no_colon"))))
            .unwrap_err(),
        "malformed ApiKey token"
    );
    assert_eq!(
        mgr.authenticate_header(Some(&format!("ApiKey {}", B64.encode("missing:sec"))))
            .unwrap_err(),
        "unknown API key"
    );

    // Expired API key
    let (_exp_id, _exp_sec, exp_tok) = mgr
        .create_api_key("expired".into(), "bot".into(), vec!["reader".into()], Some(1))
        .unwrap();
    assert_eq!(
        mgr.authenticate_header(Some(&format!("ApiKey {exp_tok}")))
            .unwrap_err(),
        "API key expired"
    );

    // Valid future-expiring API key with Bearer scheme & wrong-secret check
    let future_ms = Utc::now().timestamp_millis() + 600_000;
    let (valid_id, _valid_sec, valid_tok) = mgr
        .create_api_key(
            "active".into(),
            "bot".into(),
            vec!["reader".into()],
            Some(future_ms),
        )
        .unwrap();
    let bearer_p = mgr
        .authenticate_header(Some(&format!("Bearer {valid_tok}")))
        .unwrap();
    assert_eq!(bearer_p.username, "bot");
    assert_eq!(bearer_p.auth_type, "api_key");

    let wrong_secret_tok = B64.encode(format!("{valid_id}:totally_wrong_secret"));
    assert_eq!(
        mgr.authenticate_header(Some(&format!("ApiKey {wrong_secret_tok}")))
            .unwrap_err(),
        "invalid API key secret"
    );

    // Invalidating non-existent key returns false
    assert!(!mgr.invalidate_api_key("rsak_nonexistent").unwrap());
    assert!(mgr.invalidate_api_key(&valid_id).unwrap());
    assert_eq!(
        mgr.authenticate_header(Some(&format!("ApiKey {valid_tok}")))
            .unwrap_err(),
        "API key invalidated"
    );
    assert_eq!(mgr.list_api_keys().len(), 2);
}

#[test]
fn test_rbac_grant_roles_owner_and_cluster_index_privileges() {
    let dir = tempdir().unwrap();
    let mgr = SecurityManager::open(dir.path(), true, Some("adminpw")).unwrap();

    mgr.upsert_role(RoleSpec {
        name: "cluster_all_role".into(),
        cluster: vec!["all".into()],
        indices: vec![],
    })
    .unwrap();
    mgr.upsert_role(RoleSpec {
        name: "ops_manager".into(),
        cluster: vec!["manage".into()],
        indices: vec![
            IndexPrivilegeRule {
                names: vec!["app-*".into()],
                privileges: vec!["manage".into(), "write".into()],
                field_security: None,
                query: None,
            },
            IndexPrivilegeRule {
                names: vec!["admin-*".into()],
                privileges: vec!["all".into()],
                field_security: None,
                query: None,
            },
        ],
    })
    .unwrap();

    let super_p = AuthenticatedPrincipal {
        username: "elastic".into(),
        roles: vec!["superuser".into()],
        auth_type: "basic".into(),
    };
    let ops_p = AuthenticatedPrincipal {
        username: "ops".into(),
        roles: vec!["nonexistent_role".into(), "ops_manager".into()],
        auth_type: "basic".into(),
    };
    let reader_p = AuthenticatedPrincipal {
        username: "viewer".into(),
        roles: vec!["ghost".into(), "reader".into()],
        auth_type: "basic".into(),
    };

    // can_grant_roles
    assert!(mgr.can_grant_roles(&super_p, &["superuser".into()]));
    assert!(!mgr.can_grant_roles(&ops_p, &["superuser".into()]));
    assert!(!mgr.can_grant_roles(&ops_p, &["cluster_all_role".into()]));
    assert!(mgr.can_grant_roles(&ops_p, &["reader".into(), "unknown_role".into()]));

    // authorize_owner
    let missing_err = mgr.authorize_owner(None, Some("ops")).unwrap_err();
    assert_eq!(missing_err.status_code(), 403);
    assert!(mgr.authorize_owner(Some(&super_p), Some("someone_else")).is_ok());
    assert!(mgr.authorize_owner(Some(&ops_p), Some("ops")).is_ok());
    let denied_err = mgr.authorize_owner(Some(&ops_p), Some("viewer")).unwrap_err();
    assert_eq!(denied_err.status_code(), 403);
    assert!(mgr.authorize_owner(Some(&ops_p), None).is_err());

    // authorize_single_index with unknown role skipped + ClusterAdmin check
    assert!(mgr.authorize_single_index(&ops_p, "app-1", ActionPrivilege::Write));
    assert!(mgr.authorize_single_index(&ops_p, "app-1", ActionPrivilege::Manage));
    assert!(!mgr.authorize_single_index(&ops_p, "app-1", ActionPrivilege::ClusterAdmin));
    assert!(mgr.authorize_single_index(&ops_p, "admin-1", ActionPrivilege::ClusterAdmin));

    // authorize: empty comma-separated index target returns false
    assert!(!mgr.authorize(&ops_p, Some(" , , "), ActionPrivilege::Read));
    assert!(mgr.authorize(&ops_p, Some("app-1,app-2"), ActionPrivilege::Write));
    assert!(!mgr.authorize(&ops_p, Some("app-1,secret"), ActionPrivilege::Write));

    // Cluster-scoped authorize (index_target = None)
    assert!(mgr.authorize(&super_p, None, ActionPrivilege::ClusterAdmin));
    assert!(mgr.authorize(&reader_p, None, ActionPrivilege::Read));
    assert!(!mgr.authorize(&reader_p, None, ActionPrivilege::Write));
    assert!(!mgr.authorize(&reader_p, None, ActionPrivilege::Manage));
    assert!(mgr.authorize(&ops_p, None, ActionPrivilege::Read));
    assert!(mgr.authorize(&ops_p, None, ActionPrivilege::Manage));
    assert!(mgr.authorize(&ops_p, None, ActionPrivilege::ClusterAdmin));

    // ensure_auth_error helper
    let sec_err = ensure_auth_error("custom forbidden");
    assert_eq!(sec_err.status_code(), 403);
    assert_eq!(sec_err.es_error_type(), "security_exception");
    assert!(sec_err.to_string().contains("custom forbidden"));
}

#[test]
fn test_dls_fls_fail_closed_stringified_multi_query_and_aliases() {
    let dir = tempdir().unwrap();
    let mgr = SecurityManager::open(dir.path(), true, Some("adminpw")).unwrap();

    mgr.upsert_role(RoleSpec {
        name: "write_only".into(),
        cluster: vec![],
        indices: vec![IndexPrivilegeRule {
            names: vec!["logs-*".into()],
            privileges: vec!["write".into()],
            field_security: None,
            query: None,
        }],
    })
    .unwrap();

    mgr.upsert_role(RoleSpec {
        name: "dls_str_valid".into(),
        cluster: vec![],
        indices: vec![IndexPrivilegeRule {
            names: vec!["ds-logs".into()],
            privileges: vec!["read".into()],
            field_security: Some(FieldSecuritySpec {
                grant: vec!["message".into(), "ts".into()],
                except: vec!["pii".into()],
            }),
            query: Some(Value::String(r#"{"term":{"env":"prod"}}"#.into())),
        }],
    })
    .unwrap();

    mgr.upsert_role(RoleSpec {
        name: "dls_obj_extra".into(),
        cluster: vec![],
        indices: vec![IndexPrivilegeRule {
            names: vec![".ds-ds-logs-*".into()],
            privileges: vec!["read".into()],
            field_security: Some(FieldSecuritySpec {
                grant: vec!["message".into(), "host".into()],
                except: vec!["pii".into(), "token".into()],
            }),
            query: Some(json!({"term": {"region": "us"}})),
        }],
    })
    .unwrap();

    mgr.upsert_role(RoleSpec {
        name: "dls_malformed_str".into(),
        cluster: vec![],
        indices: vec![IndexPrivilegeRule {
            names: vec!["bad-*".into()],
            privileges: vec!["read".into()],
            field_security: None,
            query: Some(Value::String("{not valid json".into())),
        }],
    })
    .unwrap();

    mgr.upsert_role(RoleSpec {
        name: "dls_non_object".into(),
        cluster: vec![],
        indices: vec![IndexPrivilegeRule {
            names: vec!["badnum-*".into()],
            privileges: vec!["read".into()],
            field_security: None,
            query: Some(json!(12345)),
        }],
    })
    .unwrap();

    // 1. Unknown role + write-only role -> no read rules matched -> Fail-Closed match_none & exclude all
    let p_write = AuthenticatedPrincipal {
        username: "writer_u".into(),
        roles: vec!["missing_role".into(), "write_only".into()],
        auth_type: "basic".into(),
    };
    let pol_none = mgr.resolve_dls_fls(&p_write, "logs-2026");
    assert!(!pol_none.unrestricted);
    assert_eq!(pol_none.dls_query, Some(json!({"match_none": {}})));
    assert!(pol_none.fls_includes.is_empty());
    assert_eq!(pol_none.fls_excludes, vec!["*".to_string()]);

    // 2. Multiple DLS rules combined via bool.should + alias match + deduplicated FLS
    let p_multi = AuthenticatedPrincipal {
        username: "analyst".into(),
        roles: vec!["dls_str_valid".into(), "dls_obj_extra".into()],
        auth_type: "basic".into(),
    };
    let pol_multi = mgr.resolve_dls_fls_with_aliases(&p_multi, ".ds-ds-logs-000001", &["ds-logs"]);
    assert!(!pol_multi.unrestricted);
    let q = pol_multi.dls_query.unwrap();
    assert_eq!(q["bool"]["minimum_should_match"], 1);
    assert_eq!(q["bool"]["should"].as_array().unwrap().len(), 2);
    assert_eq!(pol_multi.fls_includes, vec!["message", "ts", "host"]);
    assert_eq!(pol_multi.fls_excludes, vec!["pii", "token"]);

    // 3. Malformed stringified DLS query -> Fail-Closed match_none
    let p_bad_str = AuthenticatedPrincipal {
        username: "bad1".into(),
        roles: vec!["dls_malformed_str".into()],
        auth_type: "basic".into(),
    };
    let pol_bad_str = mgr.resolve_dls_fls(&p_bad_str, "bad-1");
    assert!(!pol_bad_str.unrestricted);
    assert_eq!(pol_bad_str.dls_query, Some(json!({"match_none": {}})));

    // 4. Non-object / non-string DLS query (number) -> Fail-Closed match_none
    let p_bad_num = AuthenticatedPrincipal {
        username: "bad2".into(),
        roles: vec!["dls_non_object".into()],
        auth_type: "basic".into(),
    };
    let pol_bad_num = mgr.resolve_dls_fls(&p_bad_num, "badnum-1");
    assert!(!pol_bad_num.unrestricted);
    assert_eq!(pol_bad_num.dls_query, Some(json!({"match_none": {}})));

    // 5. Unrestricted role overrides restricted role in union
    let p_union = AuthenticatedPrincipal {
        username: "broad".into(),
        roles: vec!["dls_str_valid".into(), "reader".into()],
        auth_type: "basic".into(),
    };
    let pol_union = mgr.resolve_dls_fls(&p_union, "ds-logs");
    assert!(pol_union.unrestricted);
    assert!(pol_union.dls_query.is_none());
    assert!(pol_union.fls_includes.is_empty());
    assert!(pol_union.fls_excludes.is_empty());
}

#[test]
fn test_role_mapping_rules_crud_and_default_enabled() {
    // Serde default_true() for RoleMappingSpec::enabled
    let deserialized: RoleMappingSpec =
        serde_json::from_str(r#"{"name":"auto","roles":["reader"],"rules":{}}"#).unwrap();
    assert!(deserialized.enabled);

    // Direct unit checks of role_mapping_matches combinators
    assert!(!role_mapping_matches(&Value::Null, "alice"));
    assert!(!role_mapping_matches(&json!({"field": {"group": "ops"}}), "alice"));
    assert!(!role_mapping_matches(&json!({"unknown_key": true}), "alice"));

    // `all`: empty returns false, all match returns true, partial returns false
    assert!(!role_mapping_matches(&json!({"all": []}), "alice"));
    assert!(role_mapping_matches(
        &json!({
            "all": [
                {"field": {"username": "ali*"}},
                {"field": {"username": "*ce"}}
            ]
        }),
        "alice"
    ));
    assert!(!role_mapping_matches(
        &json!({
            "all": [
                {"field": {"username": "ali*"}},
                {"field": {"username": "bob*"}}
            ]
        }),
        "alice"
    ));

    // `any` & `except`
    assert!(role_mapping_matches(
        &json!({
            "any": [
                {"field": {"username": "bob"}},
                {"field": {"username": "alice"}}
            ]
        }),
        "alice"
    ));
    assert!(!role_mapping_matches(
        &json!({"any": [{"field": {"username": "bob"}}]}),
        "alice"
    ));
    assert!(role_mapping_matches(
        &json!({"except": {"field": {"username": "bob"}}}),
        "alice"
    ));
    assert!(!role_mapping_matches(
        &json!({"except": {"field": {"username": "alice"}}}),
        "alice"
    ));

    // Disabled role mapping is skipped during apply_role_mappings + CRUD delete/list
    let dir = tempdir().unwrap();
    let mgr = SecurityManager::open(dir.path(), true, Some("adminpw")).unwrap();
    mgr.upsert_user("carol".into(), "pw".into(), vec![], None, None, true)
        .unwrap();

    assert!(mgr
        .upsert_role_mapping(RoleMappingSpec {
            name: "disabled-map".into(),
            enabled: false,
            roles: vec!["superuser".into()],
            rules: json!({"field": {"username": "carol"}}),
        })
        .unwrap());
    assert!(mgr
        .upsert_role_mapping(RoleMappingSpec {
            name: "enabled-map".into(),
            enabled: true,
            roles: vec!["reader".into()],
            rules: json!({"except": {"field": {"username": "bob"}}}),
        })
        .unwrap());
    assert_eq!(mgr.list_role_mappings().len(), 2);

    let carol_hdr = format!("Basic {}", B64.encode("carol:pw"));
    let p = mgr.authenticate_header(Some(&carol_hdr)).unwrap();
    assert_eq!(p.roles, vec!["reader".to_string()]);

    assert!(mgr.delete_role_mapping("disabled-map").unwrap());
    assert!(!mgr.delete_role_mapping("disabled-map").unwrap());
    assert_eq!(mgr.list_role_mappings().len(), 1);
}

#[test]
fn test_user_role_password_delete_and_audit_ring_eviction() {
    let dir = tempdir().unwrap();
    let mgr = SecurityManager::open(dir.path(), true, Some("adminpw")).unwrap();

    // change_password on nonexistent user returns false
    assert!(!mgr.change_password("ghost_user", "newpw").unwrap());

    // User & Role CRUD + delete
    mgr.upsert_user("temp_u".into(), "pw".into(), vec![], None, None, true)
        .unwrap();
    assert!(mgr.list_users().iter().any(|u| u.username == "temp_u"));
    assert!(mgr.delete_user("temp_u").unwrap());
    assert!(!mgr.delete_user("temp_u").unwrap());

    mgr.upsert_role(RoleSpec {
        name: "temp_r".into(),
        cluster: vec![],
        indices: vec![],
    })
    .unwrap();
    assert!(mgr.list_roles().iter().any(|r| r.name == "temp_r"));
    assert!(mgr.delete_role("temp_r").unwrap());
    assert!(!mgr.delete_role("temp_r").unwrap());

    // Audit ring cap at 1000 events + JSONL persistence
    for i in 0..1005 {
        mgr.record_audit("auth", "elastic", "GET", &format!("/idx/{i}"), true, "ok");
    }
    let all_recent = mgr.recent_audit_events(2000);
    assert_eq!(all_recent.len(), 1000);
    assert_eq!(all_recent[0].path, "/idx/1004");
    assert_eq!(all_recent[999].path, "/idx/5");
    assert_eq!(mgr.recent_audit_events(0).len(), 1);

    let audit_content = std::fs::read_to_string(dir.path().join("security_audit.jsonl")).unwrap();
    assert_eq!(audit_content.lines().count(), 1005);
}
