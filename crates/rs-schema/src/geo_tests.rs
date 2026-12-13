use super::*;
use serde_json::json;

#[test]
fn test_geopoint_new_bounds_and_errors() {
    assert!(GeoPoint::new(0.0, 0.0).is_ok());
    assert!(GeoPoint::new(-90.0, -180.0).is_ok());
    assert!(GeoPoint::new(90.0, 180.0).is_ok());

    assert!(GeoPoint::new(90.001, 0.0).is_err());
    assert!(GeoPoint::new(-90.001, 0.0).is_err());
    assert!(GeoPoint::new(0.0, 180.001).is_err());
    assert!(GeoPoint::new(0.0, -180.001).is_err());
    assert!(GeoPoint::new(f64::NAN, 0.0).is_err());
    assert!(GeoPoint::new(0.0, f64::INFINITY).is_err());
}

#[test]
fn test_geopoint_from_es_value_all_formats_and_errors() {
    // Object with stringified numbers
    let p = GeoPoint::from_es_value(&json!({"lat": "31.23", "lon": "121.47"})).unwrap();
    assert!((p.lat - 31.23).abs() < 1e-9);
    assert!((p.lon - 121.47).abs() < 1e-9);

    // Object missing lat/lon
    assert!(GeoPoint::from_es_value(&json!({"lon": 121.47})).is_err());
    assert!(GeoPoint::from_es_value(&json!({"lat": 31.23})).is_err());
    assert!(GeoPoint::from_es_value(&json!({"lat": "abc", "lon": 121.47})).is_err());

    // Array errors
    assert!(GeoPoint::from_es_value(&json!(["bad", 31.23])).is_err());
    assert!(GeoPoint::from_es_value(&json!([121.47, "bad"])).is_err());
    assert!(GeoPoint::from_es_value(&json!([121.47])).is_err());

    // String formats: "lat,lon"
    let p_csv = GeoPoint::from_es_value(&json!("31.23, 121.47")).unwrap();
    assert!((p_csv.lat - 31.23).abs() < 1e-9);
    assert!((p_csv.lon - 121.47).abs() < 1e-9);
    assert!(GeoPoint::from_es_value(&json!("abc,121.47")).is_err());
    assert!(GeoPoint::from_es_value(&json!("31.23,xyz")).is_err());
    assert!(GeoPoint::from_es_value(&json!("99.0,121.47")).is_err());

    // String formats: WKT POINT (lon lat)
    let p_wkt = GeoPoint::from_es_value(&json!("POINT (121.47 31.23)")).unwrap();
    assert!((p_wkt.lat - 31.23).abs() < 1e-9);
    assert!((p_wkt.lon - 121.47).abs() < 1e-9);
    let p_wkt_lower = GeoPoint::from_es_value(&json!("point(-73.9857 40.7484)")).unwrap();
    assert!((p_wkt_lower.lat - 40.7484).abs() < 1e-9);
    assert!((p_wkt_lower.lon - (-73.9857)).abs() < 1e-9);

    // Invalid WKT POINT
    assert!(GeoPoint::from_es_value(&json!("POINT (bad 31.23)")).is_err());
    assert!(GeoPoint::from_es_value(&json!("POINT (121.47 bad)")).is_err());
    assert!(GeoPoint::from_es_value(&json!("POINT (121.47)")).is_err());

    // Geohash via Value::String
    let gh = p.geohash(7);
    let p_gh = GeoPoint::from_es_value(&json!(gh)).unwrap();
    assert!(p.distance_meters(p_gh) < 200.0);

    // Unsupported JSON types
    assert!(GeoPoint::from_es_value(&json!(42)).is_err());
    assert!(GeoPoint::from_es_value(&json!(true)).is_err());
    assert!(GeoPoint::from_es_value(&json!(null)).is_err());
}

#[test]
fn test_geohash_encode_decode_edge_cases() {
    assert!(decode_geohash("").is_err());
    // Invalid base32 chars ('a', 'i', 'l', 'o' are not in geohash alphabet)
    assert!(decode_geohash("wtw3a").is_err());
    assert!(decode_geohash("wtw3i").is_err());
    assert!(decode_geohash("wtw3!").is_err());

    // Precision clamping (0 -> 1, 99 -> 12)
    assert_eq!(encode_geohash(0.0, 0.0, 0).len(), 1);
    assert_eq!(encode_geohash(0.0, 0.0, 99).len(), 12);

    // Round-trip across all four hemispheres
    for (lat, lon) in [
        (37.7749, -122.4194),
        (-33.8688, 151.2093),
        (-23.5505, -46.6333),
        (51.5074, 0.1278),
    ] {
        let orig = GeoPoint::new(lat, lon).unwrap();
        let hash = orig.geohash(8);
        assert_eq!(hash.len(), 8);
        let decoded = decode_geohash(&hash.to_uppercase()).unwrap();
        assert!(orig.distance_meters(decoded) < 50.0);
    }

    // Distance to self is 0
    let pt = GeoPoint::new(31.23, 121.47).unwrap();
    assert!(pt.distance_meters(pt).abs() < 1e-9);
}

#[test]
fn test_parse_distance_meters_all_units_and_errors() {
    let cases = [
        ("100", 100.0),
        ("100m", 100.0),
        ("2.5meters", 2.5),
        ("1meter", 1.0),
        ("3km", 3_000.0),
        ("1kilometer", 1_000.0),
        ("2kilometers", 2_000.0),
        ("50cm", 0.5),
        ("100centimeters", 1.0),
        ("250mm", 0.25),
        ("1000millimeters", 1.0),
        ("1mi", 1_609.344),
        ("2miles", 3_218.688),
        ("1mile", 1_609.344),
        ("10yd", 9.144),
        ("1yard", 0.9144),
        ("2yards", 1.8288),
        ("10ft", 3.048),
        ("1foot", 0.3048),
        ("2feet", 0.6096),
        ("10in", 0.254),
        ("1inch", 0.0254),
        ("2inches", 0.0508),
        ("1nmi", 1_852.0),
        ("2nm", 3_704.0),
        ("1nauticalmiles", 1_852.0),
    ];
    for (spec, expected) in cases {
        let got = parse_distance_meters(spec).unwrap_or_else(|e| panic!("{spec}: {e}"));
        assert!(
            (got - expected).abs() < 1e-6,
            "spec={spec} got={got} expected={expected}"
        );
    }

    assert!(parse_distance_meters("abc").is_err());
    assert!(parse_distance_meters("10lightyears").is_err());
}

#[test]
fn test_point_in_polygon_and_ip_cidr_boundaries() {
    let pt = GeoPoint::new(1.0, 1.0).unwrap();
    // Fewer than 3 vertices -> always false
    assert!(!point_in_polygon(pt, &[]));
    assert!(!point_in_polygon(
        pt,
        &[
            GeoPoint::new(0.0, 0.0).unwrap(),
            GeoPoint::new(2.0, 2.0).unwrap(),
        ]
    ));

    // parse_ipv4_u32
    assert_eq!(parse_ipv4_u32("127.0.0.1"), Some(0x7f00_0001));
    assert_eq!(parse_ipv4_u32("not-an-ip"), None);

    // ip_in_cidr without slash (exact match)
    assert!(ip_in_cidr("192.168.1.1", "192.168.1.1"));
    assert!(ip_in_cidr(" 192.168.1.1 ", "192.168.1.1"));
    assert!(!ip_in_cidr("192.168.1.2", "192.168.1.1"));

    // /0 matches every valid IPv4
    assert!(ip_in_cidr("8.8.8.8", "0.0.0.0/0"));
    assert!(ip_in_cidr("255.255.255.255", "10.0.0.0/0"));

    // /32 exact, /33 invalid
    assert!(ip_in_cidr("10.1.2.3", "10.1.2.3/32"));
    assert!(!ip_in_cidr("10.1.2.4", "10.1.2.3/32"));
    assert!(!ip_in_cidr("10.1.2.3", "10.1.2.3/33"));

    // Invalid IP, network, or prefix
    assert!(!ip_in_cidr("bad-ip", "10.0.0.0/8"));
    assert!(!ip_in_cidr("10.0.0.1", "bad-net/8"));
    assert!(!ip_in_cidr("10.0.0.1", "10.0.0.0/abc"));
}
