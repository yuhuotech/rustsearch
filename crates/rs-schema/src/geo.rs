use rs_common::{Result, RsError};
use serde::{Deserialize, Serialize};
use serde_json::Value;

const EARTH_RADIUS_M: f64 = 6_371_008.7714;
const GEOHASH_BASE32: &[u8; 32] = b"0123456789bcdefghjkmnpqrstuvwxyz";

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct GeoPoint {
    pub lat: f64,
    pub lon: f64,
}

impl GeoPoint {
    pub fn new(lat: f64, lon: f64) -> Result<Self> {
        if !lat.is_finite() || !lon.is_finite() || !(-90.0..=90.0).contains(&lat) || !(-180.0..=180.0).contains(&lon) {
            return Err(RsError::MapperParsing(format!(
                "invalid geo_point coordinates: lat={lat}, lon={lon}"
            )));
        }
        Ok(Self { lat, lon })
    }

    /// Parses all standard ES geo_point representations:
    /// - Object: `{"lat": 31.23, "lon": 121.47}`
    /// - Array: `[lon, lat]` (GeoJSON order)
    /// - String: `"31.23,121.47"` or `"POINT (121.47 31.23)"` or geohash `"wtw3sjq"`
    pub fn from_es_value(val: &Value) -> Result<Self> {
        match val {
            Value::Object(map) => {
                let lat = map
                    .get("lat")
                    .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
                    .ok_or_else(|| RsError::MapperParsing("geo_point object missing 'lat'".into()))?;
                let lon = map
                    .get("lon")
                    .and_then(|v| v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
                    .ok_or_else(|| RsError::MapperParsing("geo_point object missing 'lon'".into()))?;
                Self::new(lat, lon)
            }
            Value::Array(arr) if arr.len() >= 2 => {
                let lon = arr[0]
                    .as_f64()
                    .ok_or_else(|| RsError::MapperParsing("geo_point array[0] (lon) must be number".into()))?;
                let lat = arr[1]
                    .as_f64()
                    .ok_or_else(|| RsError::MapperParsing("geo_point array[1] (lat) must be number".into()))?;
                Self::new(lat, lon)
            }
            Value::String(s) => Self::from_str_es(s),
            _ => Err(RsError::MapperParsing(format!(
                "unsupported geo_point representation: {val}"
            ))),
        }
    }

    pub fn from_str_es(raw: &str) -> Result<Self> {
        let s = raw.trim();
        if let Some((a, b)) = s.split_once(',') {
            let lat = a
                .trim()
                .parse::<f64>()
                .map_err(|_| RsError::MapperParsing(format!("invalid geo_point lat in '{s}'")))?;
            let lon = b
                .trim()
                .parse::<f64>()
                .map_err(|_| RsError::MapperParsing(format!("invalid geo_point lon in '{s}'")))?;
            return Self::new(lat, lon);
        }
        let upper = s.to_ascii_uppercase();
        if let Some(rest) = upper.strip_prefix("POINT") {
            let inner = rest.trim().trim_start_matches('(').trim_end_matches(')');
            let parts: Vec<&str> = inner.split_whitespace().collect();
            if parts.len() >= 2 {
                let lon = parts[0].parse::<f64>().map_err(|_| {
                    RsError::MapperParsing(format!("invalid WKT POINT lon in '{s}'"))
                })?;
                let lat = parts[1].parse::<f64>().map_err(|_| {
                    RsError::MapperParsing(format!("invalid WKT POINT lat in '{s}'"))
                })?;
                return Self::new(lat, lon);
            }
        }
        decode_geohash(s)
    }

    /// Great-circle Haversine distance in meters.
    pub fn distance_meters(self, other: Self) -> f64 {
        let lat1 = self.lat.to_radians();
        let lat2 = other.lat.to_radians();
        let dlat = (other.lat - self.lat).to_radians();
        let dlon = (other.lon - self.lon).to_radians();
        let a = (dlat * 0.5).sin().powi(2) + lat1.cos() * lat2.cos() * (dlon * 0.5).sin().powi(2);
        let c = 2.0 * a.sqrt().atan2((1.0 - a).max(0.0).sqrt());
        EARTH_RADIUS_M * c
    }

    pub fn geohash(self, precision: usize) -> String {
        encode_geohash(self.lat, self.lon, precision)
    }
}

pub fn encode_geohash(lat: f64, lon: f64, precision: usize) -> String {
    let prec = precision.clamp(1, 12);
    let mut lat_range = (-90.0_f64, 90.0_f64);
    let mut lon_range = (-180.0_f64, 180.0_f64);
    let mut is_lon = true;
    let mut bit = 0u8;
    let mut ch = 0u8;
    let mut out = String::with_capacity(prec);

    while out.len() < prec {
        if is_lon {
            let mid = (lon_range.0 + lon_range.1) * 0.5;
            if lon >= mid {
                ch |= 1 << (4 - bit);
                lon_range.0 = mid;
            } else {
                lon_range.1 = mid;
            }
        } else {
            let mid = (lat_range.0 + lat_range.1) * 0.5;
            if lat >= mid {
                ch |= 1 << (4 - bit);
                lat_range.0 = mid;
            } else {
                lat_range.1 = mid;
            }
        }
        is_lon = !is_lon;
        if bit < 4 {
            bit += 1;
        } else {
            out.push(GEOHASH_BASE32[ch as usize] as char);
            bit = 0;
            ch = 0;
        }
    }
    out
}

pub fn decode_geohash(hash: &str) -> Result<GeoPoint> {
    if hash.is_empty() {
        return Err(RsError::MapperParsing("empty geohash".into()));
    }
    let mut lat_range = (-90.0_f64, 90.0_f64);
    let mut lon_range = (-180.0_f64, 180.0_f64);
    let mut is_lon = true;

    for b in hash.bytes() {
        let lower = b.to_ascii_lowercase();
        let Some(idx) = GEOHASH_BASE32.iter().position(|c| *c == lower) else {
            return Err(RsError::MapperParsing(format!("invalid geohash '{hash}'")));
        };
        for mask in [16u8, 8, 4, 2, 1] {
            if is_lon {
                let mid = (lon_range.0 + lon_range.1) * 0.5;
                if (idx as u8) & mask != 0 {
                    lon_range.0 = mid;
                } else {
                    lon_range.1 = mid;
                }
            } else {
                let mid = (lat_range.0 + lat_range.1) * 0.5;
                if (idx as u8) & mask != 0 {
                    lat_range.0 = mid;
                } else {
                    lat_range.1 = mid;
                }
            }
            is_lon = !is_lon;
        }
    }
    GeoPoint::new(
        (lat_range.0 + lat_range.1) * 0.5,
        (lon_range.0 + lon_range.1) * 0.5,
    )
}

/// Parses ES distance strings like `"10km"`, `"500m"`, `"2mi"`, `"100yd"`, `"50ft"`, `"1nmi"`.
pub fn parse_distance_meters(raw: &str) -> Result<f64> {
    let s = raw.trim().to_ascii_lowercase();
    let split_idx = s
        .find(|c: char| !c.is_ascii_digit() && c != '.' && c != '-')
        .unwrap_or(s.len());
    let num: f64 = s[..split_idx]
        .trim()
        .parse()
        .map_err(|_| RsError::ParsingException(format!("invalid geo distance: '{raw}'")))?;
    let unit = s[split_idx..].trim();
    let factor = match unit {
        "" | "m" | "meters" | "meter" => 1.0,
        "km" | "kilometers" | "kilometer" => 1_000.0,
        "cm" | "centimeters" => 0.01,
        "mm" | "millimeters" => 0.001,
        "mi" | "miles" | "mile" => 1_609.344,
        "yd" | "yards" | "yard" => 0.9144,
        "ft" | "feet" | "foot" => 0.3048,
        "in" | "inch" | "inches" => 0.0254,
        "nmi" | "nm" | "nauticalmiles" => 1_852.0,
        other => {
            return Err(RsError::ParsingException(format!(
                "unsupported geo distance unit: '{other}'"
            )));
        }
    };
    Ok(num * factor)
}

/// Ray-casting point-in-polygon check (handles standard lat/lon polygons).
pub fn point_in_polygon(pt: GeoPoint, polygon: &[GeoPoint]) -> bool {
    if polygon.len() < 3 {
        return false;
    }
    let mut inside = false;
    let mut j = polygon.len() - 1;
    for i in 0..polygon.len() {
        let yi = polygon[i].lat;
        let xi = polygon[i].lon;
        let yj = polygon[j].lat;
        let xj = polygon[j].lon;
        let intersects = ((yi > pt.lat) != (yj > pt.lat))
            && (pt.lon < (xj - xi) * (pt.lat - yi) / ((yj - yi) + 1e-18) + xi);
        if intersects {
            inside = !inside;
        }
        j = i;
    }
    inside
}

/// Parses an IPv4 string to u32 or checks IPv4 CIDR membership (for `ip_range` aggregations & CIDR `term` queries).
pub fn parse_ipv4_u32(s: &str) -> Option<u32> {
    s.trim().parse::<std::net::Ipv4Addr>().ok().map(u32::from)
}

pub fn ip_in_cidr(ip_str: &str, cidr: &str) -> bool {
    let Some((net_s, prefix_s)) = cidr.split_once('/') else {
        return ip_str.trim() == cidr.trim();
    };
    let (Some(ip), Some(net), Ok(prefix)) = (
        parse_ipv4_u32(ip_str),
        parse_ipv4_u32(net_s),
        prefix_s.trim().parse::<u32>(),
    ) else {
        return false;
    };
    if prefix == 0 {
        return true;
    }
    if prefix > 32 {
        return false;
    }
    let mask = u32::MAX << (32 - prefix);
    (ip & mask) == (net & mask)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_geopoint_parse_distance_and_polygon() {
        let sh = GeoPoint::from_es_value(&json!({"lat": 31.2304, "lon": 121.4737})).unwrap();
        let bj = GeoPoint::from_es_value(&json!([116.4074, 39.9042])).unwrap();
        let dist_km = sh.distance_meters(bj) / 1000.0;
        assert!(dist_km > 1050.0 && dist_km < 1090.0);

        let gh = sh.geohash(6);
        let decoded = GeoPoint::from_str_es(&gh).unwrap();
        assert!(sh.distance_meters(decoded) < 1500.0);

        assert!((parse_distance_meters("5km").unwrap() - 5000.0).abs() < 1e-6);
        assert!(ip_in_cidr("10.0.1.42", "10.0.0.0/16"));
        assert!(!ip_in_cidr("192.168.1.1", "10.0.0.0/16"));

        let poly = vec![
            GeoPoint::new(30.0, 120.0).unwrap(),
            GeoPoint::new(32.0, 120.0).unwrap(),
            GeoPoint::new(32.0, 122.0).unwrap(),
            GeoPoint::new(30.0, 122.0).unwrap(),
        ];
        assert!(point_in_polygon(sh, &poly));
        assert!(!point_in_polygon(bj, &poly));
    }
}

#[cfg(test)]
#[path = "geo_tests.rs"]
mod geo_tests;
