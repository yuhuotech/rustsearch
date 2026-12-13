use super::*;
use crate::test_support::{TestHarness, basic_auth};
use axum::http::Method;
use rs_security::{IndexPrivilegeRule, RoleSpec};
use serde_json::json;

#[tokio::test]
async fn test_state_auth_data_streams_wildcards_missing_creds_and_errors() {
    let h = TestHarness::new_with_security("adminpass").await;
    let admin = basic_auth("elastic", "adminpass");

    // Prepare a data stream `ds-metrics` and concrete indices `logs-a`, `secret-b`
    let (st, _) = h
        .send_auth(
            Method::PUT,
            "/_index_template/ds_tpl",
            &admin,
            Some(json!({
                "index_patterns": ["ds-*"],
                "data_stream": {}
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = h
        .send_auth(Method::PUT, "/_data_stream/ds-metrics", &admin, None)
        .await;
    assert_eq!(st, StatusCode::OK);
    let ds_meta = h.state.engine.get_data_streams(Some("ds-metrics"));
    assert_eq!(ds_meta.len(), 1);
    let backing_idx = ds_meta[0].indices[0].clone();

    let (st, _) = h.send_auth(Method::PUT, "/logs-a", &admin, None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = h.send_auth(Method::PUT, "/secret-b", &admin, None).await;
    assert_eq!(st, StatusCode::OK);

    // Role 1: grants access directly by data stream name `ds-metrics` + `logs-*`
    h.state
        .security
        .upsert_role(RoleSpec {
            name: "ds_by_name".into(),
            cluster: vec!["monitor".into()],
            indices: vec![
                IndexPrivilegeRule {
                    names: vec!["ds-metrics".into()],
                    privileges: vec!["read".into(), "write".into()],
                    query: None,
                    field_security: None,
                },
                IndexPrivilegeRule {
                    names: vec!["logs-*".into()],
                    privileges: vec!["read".into()],
                    query: None,
                    field_security: None,
                },
            ],
        })
        .unwrap();

    // Role 2: grants access ONLY via backing index pattern `.ds-ds-metrics-*`
    h.state
        .security
        .upsert_role(RoleSpec {
            name: "ds_by_backing".into(),
            cluster: vec![],
            indices: vec![IndexPrivilegeRule {
                names: vec![backing_idx.clone()],
                privileges: vec!["read".into()],
                query: None,
                field_security: None,
            }],
        })
        .unwrap();

    // Role 3: no access at all
    h.state
        .security
        .upsert_role(RoleSpec {
            name: "no_access".into(),
            cluster: vec![],
            indices: vec![],
        })
        .unwrap();

    let p_ds_name = AuthenticatedPrincipal {
        username: "u_ds".into(),
        roles: vec!["ds_by_name".into()],
        auth_type: "native".into(),
    };
    let p_ds_backing = AuthenticatedPrincipal {
        username: "u_backing".into(),
        roles: vec!["ds_by_backing".into()],
        auth_type: "native".into(),
    };
    let p_none = AuthenticatedPrincipal {
        username: "u_none".into(),
        roles: vec!["no_access".into()],
        auth_type: "native".into(),
    };
    let p_super = AuthenticatedPrincipal {
        username: "elastic".into(),
        roles: vec!["superuser".into()],
        auth_type: "native".into(),
    };

    // 1. is_concrete_index_authorized via data stream name (lines 50-55)
    assert!(h.state.is_concrete_index_authorized(
        &p_ds_name,
        &backing_idx,
        ActionPrivilege::Read
    ));
    assert!(!h.state.is_concrete_index_authorized(
        &p_none,
        &backing_idx,
        ActionPrivilege::Read
    ));

    // 2. ensure_index_action error & edge paths
    // Missing principal (lines 72-74)
    let err = h
        .state
        .ensure_index_action(None, "logs-a", ActionPrivilege::Read)
        .unwrap_err();
    assert!(matches!(err, RsError::SecurityException(_)));

    // Empty / comma-only target (lines 85-88)
    let err = h
        .state
        .ensure_index_action(Some(&p_ds_name), " , , ", ActionPrivilege::Read)
        .unwrap_err();
    assert!(matches!(err, RsError::SecurityException(_)));

    // Data stream authorized directly by name
    assert!(
        h.state
            .ensure_index_action(Some(&p_ds_name), "ds-metrics", ActionPrivilege::Write)
            .is_ok()
    );
    // Data stream authorized via all backing indices (lines 97-101)
    assert!(
        h.state
            .ensure_index_action(Some(&p_ds_backing), "ds-metrics", ActionPrivilege::Read)
            .is_ok()
    );
    // Data stream unauthorized (lines 103-106)
    let err = h
        .state
        .ensure_index_action(Some(&p_none), "ds-metrics", ActionPrivilege::Read)
        .unwrap_err();
    assert!(matches!(err, RsError::SecurityException(_)));

    // Existing concrete index authorized (lines 112-123)
    assert!(
        h.state
            .ensure_index_action(Some(&p_ds_name), "logs-a", ActionPrivilege::Read)
            .is_ok()
    );
    // Non-existent index authorized vs unauthorized (lines 127-132)
    assert!(
        h.state
            .ensure_index_action(Some(&p_ds_name), "logs-future", ActionPrivilege::Read)
            .is_ok()
    );
    let err = h
        .state
        .ensure_index_action(Some(&p_ds_name), "secret-future", ActionPrivilege::Write)
        .unwrap_err();
    assert!(matches!(err, RsError::SecurityException(_)));

    // 3. resolve_authorized_read_pattern
    // Missing principal (lines 150-152)
    assert!(matches!(
        h.state.resolve_authorized_read_pattern(None, "logs-*"),
        Err(RsError::SecurityException(_))
    ));

    // Superuser sees all
    let all_super = h
        .state
        .resolve_authorized_read_pattern(Some(&p_super), "_all")
        .unwrap();
    assert!(all_super.len() >= 3);

    // Wildcard matching authorized indices (lines 170-175, 187-190) + deduplication
    let matched = h
        .state
        .resolve_authorized_read_pattern(Some(&p_ds_name), "logs-*,logs-a")
        .unwrap();
    assert_eq!(matched.len(), 1);
    assert_eq!(matched[0].name, "logs-a");

    // Wildcard matching no authorized indices AND pattern itself unauthorized -> 403 (lines 177-186)
    assert!(matches!(
        h.state
            .resolve_authorized_read_pattern(Some(&p_ds_name), "secret-*"),
        Err(RsError::SecurityException(_))
    ));

    // Wildcard matching no indices, but pattern IS authorized -> Ok(empty)
    let empty_ok = h
        .state
        .resolve_authorized_read_pattern(Some(&p_ds_name), "logs-nonexistent-*")
        .unwrap();
    assert!(empty_ok.is_empty());

    // Global wildcard filters to only readable indices (including ds-metrics backing index)
    let all_user = h
        .state
        .resolve_authorized_read_pattern(Some(&p_ds_name), "*")
        .unwrap();
    let names: Vec<&str> = all_user.iter().map(|i| i.name.as_str()).collect();
    assert!(names.contains(&"logs-a"));
    assert!(names.contains(&backing_idx.as_str()));
    assert!(!names.contains(&"secret-b"));
}

#[tokio::test]
async fn test_state_api_error_from_serde_json_and_helpers() {
    // ApiError::from(serde_json::Error) (lines 215-217)
    let json_err = serde_json::from_str::<Value>("{bad").unwrap_err();
    let api_err: ApiError = json_err.into();
    let resp = api_err.into_response();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/json; charset=utf-8"
    );

    // es_security_error 401 vs 403
    let r401 = es_security_error(StatusCode::UNAUTHORIZED, "bad creds");
    assert_eq!(r401.status(), StatusCode::UNAUTHORIZED);
    assert!(r401.headers().contains_key(header::WWW_AUTHENTICATE));

    let r403 = es_security_error(StatusCode::FORBIDDEN, "denied");
    assert_eq!(r403.status(), StatusCode::FORBIDDEN);
    assert!(!r403.headers().contains_key(header::WWW_AUTHENTICATE));

    // parse_refresh_param
    assert!(parse_refresh_param(Some("true")));
    assert!(parse_refresh_param(Some("wait_for")));
    assert!(parse_refresh_param(Some("")));
    assert!(!parse_refresh_param(Some("false")));
    assert!(!parse_refresh_param(None));
}
