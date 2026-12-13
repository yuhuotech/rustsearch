use super::*;

#[test]
fn test_all_rs_error_variants_status_type_index_and_es_json() {
    let io_err: RsError = std::io::Error::new(std::io::ErrorKind::NotFound, "disk gone").into();
    let json_err: RsError = serde_json::from_str::<Value>("{bad").unwrap_err().into();

    let cases: Vec<(RsError, u16, &str, Option<&str>)> = vec![
        (
            RsError::IndexNotFound("orders".into()),
            404,
            "index_not_found_exception",
            Some("orders"),
        ),
        (
            RsError::ResourceAlreadyExists("orders".into()),
            400,
            "resource_already_exists_exception",
            Some("orders"),
        ),
        (
            RsError::DocumentMissing {
                index: "orders".into(),
                id: "doc-1".into(),
            },
            404,
            "document_missing_exception",
            Some("orders"),
        ),
        (
            RsError::VersionConflict {
                id: "doc-1".into(),
                reason: "seq_no mismatch".into(),
            },
            409,
            "version_conflict_engine_exception",
            None,
        ),
        (
            RsError::MapperParsing("invalid type".into()),
            400,
            "mapper_parsing_exception",
            None,
        ),
        (
            RsError::ParsingException("unknown query".into()),
            400,
            "parsing_exception",
            None,
        ),
        (
            RsError::IllegalArgument("bad arg".into()),
            400,
            "illegal_argument_exception",
            None,
        ),
        (
            RsError::SecurityException("forbidden".into()),
            403,
            "security_exception",
            None,
        ),
        (
            RsError::CircuitBreaking("oom".into()),
            429,
            "circuit_breaking_exception",
            None,
        ),
        (
            RsError::CorruptData("crc mismatch".into()),
            500,
            "corrupt_index_exception",
            None,
        ),
        (io_err, 500, "internal_server_error", None),
        (json_err, 400, "parsing_exception", None),
        (
            RsError::Internal("boom".into()),
            500,
            "internal_server_error",
            None,
        ),
    ];

    for (err, expected_status, expected_type, expected_idx) in cases {
        assert_eq!(err.status_code(), expected_status, "err={err}");
        assert_eq!(err.es_error_type(), expected_type, "err={err}");
        assert_eq!(err.index_name(), expected_idx, "err={err}");

        let envelope = err.to_es_json();
        assert_eq!(envelope["status"], expected_status);
        assert_eq!(envelope["error"]["type"], expected_type);
        assert_eq!(envelope["error"]["reason"], err.to_string());
        assert_eq!(envelope["error"]["root_cause"][0]["type"], expected_type);
        assert_eq!(envelope["error"]["root_cause"][0]["reason"], err.to_string());

        if let Some(idx) = expected_idx {
            assert_eq!(envelope["error"]["index"], idx);
            assert_eq!(envelope["error"]["resource.type"], "index_or_alias");
            assert_eq!(envelope["error"]["resource.id"], idx);
            assert_eq!(envelope["error"]["root_cause"][0]["index"], idx);
            assert_eq!(
                envelope["error"]["root_cause"][0]["resource.type"],
                "index_or_alias"
            );
            assert_eq!(envelope["error"]["root_cause"][0]["resource.id"], idx);
        } else {
            assert!(envelope["error"].get("index").is_none());
            assert!(envelope["error"].get("resource.type").is_none());
        }
    }
}
