use serde_json::{Map, Value};

/// Applies Elasticsearch `?filter_path=` projection & exclusion rules to a JSON response value.
/// Supports comma-separated paths, `*` (single segment wildcard), `**` (recursive wildcard),
/// and `-path` exclusions (e.g. `hits.hits._id,-hits.hits._source.secret`).
pub fn apply_filter_path(val: Value, filter_path_param: &str) -> Value {
    let mut includes: Vec<Vec<&str>> = Vec::new();
    let mut excludes: Vec<Vec<&str>> = Vec::new();
    for raw in filter_path_param.split(',') {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(neg) = trimmed.strip_prefix('-') {
            let segs: Vec<&str> = neg.split('.').filter(|s| !s.is_empty()).collect();
            if !segs.is_empty() {
                excludes.push(segs);
            }
        } else {
            let segs: Vec<&str> = trimmed.split('.').filter(|s| !s.is_empty()).collect();
            if !segs.is_empty() {
                includes.push(segs);
            }
        }
    }
    if includes.is_empty() && excludes.is_empty() {
        return val;
    }

    let mut cur = if includes.is_empty() {
        val
    } else {
        filter_include(&val, &[], &includes).unwrap_or(Value::Object(Map::new()))
    };

    if !excludes.is_empty() {
        filter_exclude(&mut cur, &[], &excludes);
    }
    cur
}

fn filter_include(val: &Value, path: &[&str], includes: &[Vec<&str>]) -> Option<Value> {
    if includes.iter().any(|pat| pattern_matches(pat, path)) {
        return Some(val.clone());
    }
    match val {
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                let mut next = path.to_vec();
                next.push(k.as_str());
                if includes.iter().any(|pat| pattern_could_match_prefix(pat, &next)) {
                    if let Some(fv) = filter_include(v, &next, includes) {
                        out.insert(k.clone(), fv);
                    }
                }
            }
            if out.is_empty() && !path.is_empty() {
                None
            } else {
                Some(Value::Object(out))
            }
        }
        Value::Array(arr) => {
            let mut out = Vec::new();
            for item in arr {
                if let Some(fv) = filter_include(item, path, includes) {
                    out.push(fv);
                }
            }
            if out.is_empty() {
                None
            } else {
                Some(Value::Array(out))
            }
        }
        _ => None,
    }
}

fn filter_exclude(val: &mut Value, path: &[&str], excludes: &[Vec<&str>]) {
    match val {
        Value::Object(map) => {
            let keys: Vec<String> = map.keys().cloned().collect();
            for k in keys {
                let mut next = path.to_vec();
                next.push(k.as_str());
                if excludes.iter().any(|pat| pattern_matches(pat, &next)) {
                    map.remove(&k);
                } else if let Some(v) = map.get_mut(&k) {
                    filter_exclude(v, &next, excludes);
                }
            }
        }
        Value::Array(arr) => {
            for item in arr.iter_mut() {
                filter_exclude(item, path, excludes);
            }
        }
        _ => {}
    }
}

fn pattern_matches(pat: &[&str], path: &[&str]) -> bool {
    pattern_match_dp(pat, path)
}

fn pattern_match_dp(pat: &[&str], path: &[&str]) -> bool {
    if pat.is_empty() {
        return path.is_empty();
    }
    if pat[0] == "**" {
        return pattern_match_dp(&pat[1..], path)
            || (!path.is_empty() && pattern_match_dp(pat, &path[1..]));
    }
    if path.is_empty() {
        return false;
    }
    if segment_match(pat[0], path[0]) {
        pattern_match_dp(&pat[1..], &path[1..])
    } else {
        false
    }
}

fn pattern_could_match_prefix(pat: &[&str], prefix: &[&str]) -> bool {
    if pat.is_empty() {
        return prefix.is_empty();
    }
    if pat[0] == "**" {
        return true;
    }
    if prefix.is_empty() {
        return true;
    }
    if segment_match(pat[0], prefix[0]) {
        pattern_could_match_prefix(&pat[1..], &prefix[1..])
    } else {
        false
    }
}

fn segment_match(pat: &str, seg: &str) -> bool {
    if pat == "*" || pat == seg {
        return true;
    }
    rs_storage::wildcard_match(pat, seg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_filter_path_include_wildcard_and_exclude() {
        let v = json!({
            "took": 5,
            "_shards": { "total": 1 },
            "hits": {
                "total": { "value": 2, "relation": "eq" },
                "hits": [
                    { "_id": "1", "_source": { "name": "a", "secret": "x" } },
                    { "_id": "2", "_source": { "name": "b", "secret": "y" } }
                ]
            }
        });
        let f1 = apply_filter_path(v.clone(), "hits.total.value,hits.hits._id");
        assert!(f1.get("took").is_none());
        assert_eq!(f1["hits"]["total"]["value"], 2);
        assert_eq!(f1["hits"]["hits"][0]["_id"], "1");
        assert!(f1["hits"]["hits"][0].get("_source").is_none());

        let f2 = apply_filter_path(v, "-took,-**.secret");
        assert!(f2.get("took").is_none());
        assert_eq!(f2["hits"]["hits"][0]["_source"]["name"], "a");
        assert!(f2["hits"]["hits"][0]["_source"].get("secret").is_none());
    }
}
