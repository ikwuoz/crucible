use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

const MAX_DIFF_ENTRIES: usize = 64;
const MAX_DIFF_VALUE_BYTES: usize = 2048;
const MAX_TRACE_REQUEST_BODY_CHARS: usize = 4096;

#[derive(Debug, Error)]
pub enum OracleError {
    #[error("invalid ignore path pattern: {0}")]
    InvalidIgnorePath(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OracleConfig {
    /// JSON paths to ignore during structural comparison (e.g. `$.timestamp`, `$.items[*].id`).
    pub ignore_paths: Vec<String>,
    /// Maximum allowed ratio of `candidate_p95 / incumbent_p95` (e.g. `1.25`).
    pub max_latency_ratio: f64,
    /// Minimum latency floor in ms below which ratio regressions are ignored
    /// (prevents noisy failures on 0ms vs 1ms localhost responses).
    pub min_latency_floor_ms: u64,
    /// Minimum number of paired samples required before enforcing the p95 latency gate.
    pub min_samples_for_p95: usize,
    /// Fail immediately whenever the candidate returns HTTP 5xx, even if incumbent also returned 5xx.
    pub fail_on_candidate_5xx: bool,
}

impl Default for OracleConfig {
    fn default() -> Self {
        Self {
            ignore_paths: vec!["$.timestamp".to_string(), "$.request_id".to_string()],
            max_latency_ratio: 1.25,
            min_latency_floor_ms: 5,
            min_samples_for_p95: 5,
            fail_on_candidate_5xx: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestMeta {
    pub req_id: String,
    pub method: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
}

impl RequestMeta {
    pub fn new(
        req_id: impl Into<String>,
        method: impl Into<String>,
        path: impl Into<String>,
        body: Option<String>,
    ) -> Self {
        Self {
            req_id: req_id.into(),
            method: method.into(),
            path: path.into(),
            body,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResponseSample {
    pub status: u16,
    pub body: Vec<u8>,
    pub latency_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureKind {
    StatusMismatch,
    Candidate5xx,
    JsonDiff,
    BodyMismatch,
    LatencyRegression,
    InvariantViolation,
    CandidateTransportError,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JsonDiffEntry {
    pub path: String,
    pub incumbent: Option<Value>,
    pub candidate: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailureTrace {
    pub req_id: String,
    pub method: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_body: Option<String>,
    pub kind: FailureKind,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incumbent_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub candidate_status: Option<u16>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diffs: Vec<JsonDiffEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incumbent_latency_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub candidate_latency_ms: Option<u64>,
}

impl FailureTrace {
    pub fn to_json_pretty(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }
}

#[derive(Debug, Clone)]
enum PathSegment {
    Key(String),
    ArrayWildcard,
    ArrayIndex(usize),
}

fn parse_ignore_path(raw: &str) -> Vec<PathSegment> {
    let trimmed = raw
        .trim()
        .strip_prefix("$.")
        .or_else(|| raw.trim().strip_prefix('$'))
        .unwrap_or(raw.trim());

    let mut segments = Vec::new();
    for part in trimmed.split('.').filter(|p| !p.is_empty()) {
        if let Some(bracket_pos) = part.find('[') {
            let key = &part[..bracket_pos];
            if !key.is_empty() {
                segments.push(PathSegment::Key(key.to_string()));
            }
            let mut rest = &part[bracket_pos..];
            while let Some(end) = rest.find(']') {
                let inner = &rest[1..end];
                if inner == "*" || inner.is_empty() {
                    segments.push(PathSegment::ArrayWildcard);
                } else if let Ok(idx) = inner.parse::<usize>() {
                    segments.push(PathSegment::ArrayIndex(idx));
                }
                rest = &rest[end + 1..];
                if !rest.starts_with('[') {
                    break;
                }
            }
        } else {
            segments.push(PathSegment::Key(part.to_string()));
        }
    }
    segments
}

fn strip_path(value: &mut Value, segments: &[PathSegment]) {
    if segments.is_empty() {
        return;
    }
    match (&segments[0], value) {
        (PathSegment::Key(k), Value::Object(map)) => {
            if segments.len() == 1 {
                map.remove(k);
            } else if let Some(child) = map.get_mut(k) {
                strip_path(child, &segments[1..]);
            }
        }
        (PathSegment::ArrayWildcard, Value::Array(arr)) => {
            if segments.len() == 1 {
                arr.clear();
            } else {
                for item in arr.iter_mut() {
                    strip_path(item, &segments[1..]);
                }
            }
        }
        (PathSegment::ArrayIndex(idx), Value::Array(arr)) => {
            if let Some(item) = arr.get_mut(*idx) {
                if segments.len() == 1 {
                    *item = Value::Null;
                } else {
                    strip_path(item, &segments[1..]);
                }
            }
        }
        _ => {}
    }
}

fn bound_diff_value(val: &Value) -> Value {
    match serde_json::to_string(val) {
        Ok(s) if s.len() <= MAX_DIFF_VALUE_BYTES => val.clone(),
        Ok(s) => {
            let preview: String = s.chars().take(256).collect();
            Value::String(format!("<truncated {} bytes: {preview}...>", s.len()))
        }
        Err(_) => Value::String("<unserializable value>".to_string()),
    }
}

fn truncate_opt_str(body: &Option<String>, max_chars: usize) -> Option<String> {
    body.as_ref().map(|s| {
        if s.chars().count() <= max_chars {
            s.clone()
        } else {
            let truncated: String = s.chars().take(max_chars).collect();
            format!("{truncated}...")
        }
    })
}

fn diff_json_values(
    path: &str,
    incumbent: &Value,
    candidate: &Value,
    diffs: &mut Vec<JsonDiffEntry>,
) {
    if diffs.len() >= MAX_DIFF_ENTRIES {
        return;
    }
    match (incumbent, candidate) {
        (Value::Object(inc_map), Value::Object(cand_map)) => {
            let mut keys: Vec<&String> = inc_map.keys().chain(cand_map.keys()).collect();
            keys.sort();
            keys.dedup();
            for key in keys {
                if diffs.len() >= MAX_DIFF_ENTRIES {
                    return;
                }
                let child_path = format!("{path}.{key}");
                match (inc_map.get(key), cand_map.get(key)) {
                    (Some(iv), Some(cv)) => diff_json_values(&child_path, iv, cv, diffs),
                    (Some(iv), None) => diffs.push(JsonDiffEntry {
                        path: child_path,
                        incumbent: Some(bound_diff_value(iv)),
                        candidate: None,
                    }),
                    (None, Some(cv)) => diffs.push(JsonDiffEntry {
                        path: child_path,
                        incumbent: None,
                        candidate: Some(bound_diff_value(cv)),
                    }),
                    (None, None) => {}
                }
            }
        }
        (Value::Array(inc_arr), Value::Array(cand_arr)) => {
            let max_len = inc_arr.len().max(cand_arr.len());
            for idx in 0..max_len {
                if diffs.len() >= MAX_DIFF_ENTRIES {
                    return;
                }
                let child_path = format!("{path}[{idx}]");
                match (inc_arr.get(idx), cand_arr.get(idx)) {
                    (Some(iv), Some(cv)) => diff_json_values(&child_path, iv, cv, diffs),
                    (Some(iv), None) => diffs.push(JsonDiffEntry {
                        path: child_path,
                        incumbent: Some(bound_diff_value(iv)),
                        candidate: None,
                    }),
                    (None, Some(cv)) => diffs.push(JsonDiffEntry {
                        path: child_path,
                        incumbent: None,
                        candidate: Some(bound_diff_value(cv)),
                    }),
                    (None, None) => {}
                }
            }
        }
        _ => {
            if incumbent != candidate {
                diffs.push(JsonDiffEntry {
                    path: path.to_string(),
                    incumbent: Some(bound_diff_value(incumbent)),
                    candidate: Some(bound_diff_value(candidate)),
                });
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct DiffOracle {
    config: OracleConfig,
    compiled_ignores: Vec<Vec<PathSegment>>,
}

impl DiffOracle {
    pub fn new(config: OracleConfig) -> Self {
        let compiled_ignores = config
            .ignore_paths
            .iter()
            .map(|p| parse_ignore_path(p))
            .filter(|segs| !segs.is_empty())
            .collect();
        Self {
            config,
            compiled_ignores,
        }
    }

    pub fn config(&self) -> &OracleConfig {
        &self.config
    }

    #[allow(clippy::result_large_err)]
    pub fn compare_pair(
        &self,
        req: &RequestMeta,
        incumbent: &ResponseSample,
        candidate: &ResponseSample,
    ) -> Result<(), FailureTrace> {
        let bounded_req_body = truncate_opt_str(&req.body, MAX_TRACE_REQUEST_BODY_CHARS);
        if self.config.fail_on_candidate_5xx && candidate.status >= 500 {
            return Err(FailureTrace {
                req_id: req.req_id.clone(),
                method: req.method.clone(),
                path: req.path.clone(),
                request_body: bounded_req_body,
                kind: FailureKind::Candidate5xx,
                reason: format!("candidate returned 5xx status {}", candidate.status),
                incumbent_status: Some(incumbent.status),
                candidate_status: Some(candidate.status),
                diffs: Vec::new(),
                incumbent_latency_ms: Some(incumbent.latency_ms),
                candidate_latency_ms: Some(candidate.latency_ms),
            });
        }

        if incumbent.status != candidate.status {
            return Err(FailureTrace {
                req_id: req.req_id.clone(),
                method: req.method.clone(),
                path: req.path.clone(),
                request_body: bounded_req_body,
                kind: FailureKind::StatusMismatch,
                reason: format!(
                    "status mismatch: incumbent={} candidate={}",
                    incumbent.status, candidate.status
                ),
                incumbent_status: Some(incumbent.status),
                candidate_status: Some(candidate.status),
                diffs: Vec::new(),
                incumbent_latency_ms: Some(incumbent.latency_ms),
                candidate_latency_ms: Some(candidate.latency_ms),
            });
        }

        let inc_json: Result<Value, _> = serde_json::from_slice(&incumbent.body);
        let cand_json: Result<Value, _> = serde_json::from_slice(&candidate.body);

        match (inc_json, cand_json) {
            (Ok(mut inc_val), Ok(mut cand_val)) => {
                for ignore in &self.compiled_ignores {
                    strip_path(&mut inc_val, ignore);
                    strip_path(&mut cand_val, ignore);
                }
                let mut diffs = Vec::new();
                diff_json_values("$", &inc_val, &cand_val, &mut diffs);
                if !diffs.is_empty() {
                    let preview = diffs
                        .iter()
                        .take(3)
                        .map(|d| d.path.as_str())
                        .collect::<Vec<_>>()
                        .join(", ");
                    let capped_note = if diffs.len() >= MAX_DIFF_ENTRIES {
                        "+"
                    } else {
                        ""
                    };
                    return Err(FailureTrace {
                        req_id: req.req_id.clone(),
                        method: req.method.clone(),
                        path: req.path.clone(),
                        request_body: bounded_req_body,
                        kind: FailureKind::JsonDiff,
                        reason: format!(
                            "json structural diff ({}{} difference(s), e.g. {})",
                            diffs.len(),
                            capped_note,
                            preview
                        ),
                        incumbent_status: Some(incumbent.status),
                        candidate_status: Some(candidate.status),
                        diffs,
                        incumbent_latency_ms: Some(incumbent.latency_ms),
                        candidate_latency_ms: Some(candidate.latency_ms),
                    });
                }
                Ok(())
            }
            _ => {
                if incumbent.body != candidate.body {
                    let inc_preview = truncate_lossy(&incumbent.body, 160);
                    let cand_preview = truncate_lossy(&candidate.body, 160);
                    return Err(FailureTrace {
                        req_id: req.req_id.clone(),
                        method: req.method.clone(),
                        path: req.path.clone(),
                        request_body: bounded_req_body,
                        kind: FailureKind::BodyMismatch,
                        reason: format!(
                            "raw body mismatch: incumbent={inc_preview:?} candidate={cand_preview:?}"
                        ),
                        incumbent_status: Some(incumbent.status),
                        candidate_status: Some(candidate.status),
                        diffs: Vec::new(),
                        incumbent_latency_ms: Some(incumbent.latency_ms),
                        candidate_latency_ms: Some(candidate.latency_ms),
                    });
                }
                Ok(())
            }
        }
    }

    pub fn transport_failure(
        &self,
        req: &RequestMeta,
        incumbent: &ResponseSample,
        err: impl Into<String>,
    ) -> FailureTrace {
        FailureTrace {
            req_id: req.req_id.clone(),
            method: req.method.clone(),
            path: req.path.clone(),
            request_body: truncate_opt_str(&req.body, MAX_TRACE_REQUEST_BODY_CHARS),
            kind: FailureKind::CandidateTransportError,
            reason: err.into(),
            incumbent_status: Some(incumbent.status),
            candidate_status: None,
            diffs: Vec::new(),
            incumbent_latency_ms: Some(incumbent.latency_ms),
            candidate_latency_ms: None,
        }
    }

    #[allow(clippy::result_large_err)]
    pub fn verify_invariant(
        &self,
        path: &str,
        resp: &ResponseSample,
    ) -> Result<(), FailureTrace> {
        let parsed: Option<Value> = serde_json::from_slice(&resp.body).ok();
        let is_ok_field = parsed
            .as_ref()
            .and_then(|v| v.get("ok"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        if resp.status == 200 && is_ok_field {
            return Ok(());
        }

        let body_preview = truncate_lossy(&resp.body, 256);
        Err(FailureTrace {
            req_id: "invariant-probe".to_string(),
            method: "GET".to_string(),
            path: path.to_string(),
            request_body: None,
            kind: FailureKind::InvariantViolation,
            reason: format!(
                "invariant check failed: status={} body={body_preview}",
                resp.status
            ),
            incumbent_status: None,
            candidate_status: Some(resp.status),
            diffs: Vec::new(),
            incumbent_latency_ms: None,
            candidate_latency_ms: Some(resp.latency_ms),
        })
    }
}

fn truncate_lossy(bytes: &[u8], max_chars: usize) -> String {
    let s = String::from_utf8_lossy(bytes);
    if s.chars().count() <= max_chars {
        s.into_owned()
    } else {
        let truncated: String = s.chars().take(max_chars).collect();
        format!("{truncated}...")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionSummary {
    pub passed: u64,
    pub failed: u64,
    pub incumbent_p50_ms: Option<u64>,
    pub incumbent_p95_ms: Option<u64>,
    pub candidate_p50_ms: Option<u64>,
    pub candidate_p95_ms: Option<u64>,
    pub p95_speedup: Option<f64>,
    pub first_failure: Option<FailureTrace>,
}

#[derive(Debug, Clone)]
pub struct OracleSession {
    config: OracleConfig,
    passed: u64,
    failed: u64,
    incumbent_latencies_ms: Vec<u64>,
    candidate_latencies_ms: Vec<u64>,
    first_failure: Option<FailureTrace>,
}

impl OracleSession {
    pub fn new(config: OracleConfig) -> Self {
        Self {
            config,
            passed: 0,
            failed: 0,
            incumbent_latencies_ms: Vec::new(),
            candidate_latencies_ms: Vec::new(),
            first_failure: None,
        }
    }

    pub fn record_pass(&mut self, incumbent_latency_ms: u64, candidate_latency_ms: u64) {
        self.passed += 1;
        self.incumbent_latencies_ms.push(incumbent_latency_ms);
        self.candidate_latencies_ms.push(candidate_latency_ms);
    }

    pub fn record_failure(&mut self, trace: FailureTrace) {
        self.failed += 1;
        if self.first_failure.is_none() {
            self.first_failure = Some(trace);
        }
    }

    pub fn passed(&self) -> u64 {
        self.passed
    }

    pub fn failed(&self) -> u64 {
        self.failed
    }

    #[allow(clippy::result_large_err)]
    pub fn evaluate_latency_gate(&self) -> Result<(), FailureTrace> {
        if self.incumbent_latencies_ms.len() < self.config.min_samples_for_p95 {
            return Ok(());
        }
        let inc_p95 = percentile(&self.incumbent_latencies_ms, 95.0).unwrap_or(0);
        let cand_p95 = percentile(&self.candidate_latencies_ms, 95.0).unwrap_or(0);

        if cand_p95 <= self.config.min_latency_floor_ms {
            return Ok(());
        }

        let budget = (inc_p95.max(1) as f64) * self.config.max_latency_ratio;
        if (cand_p95 as f64) > budget {
            return Err(FailureTrace {
                req_id: "latency-gate".to_string(),
                method: "GATE".to_string(),
                path: "*".to_string(),
                request_body: None,
                kind: FailureKind::LatencyRegression,
                reason: format!(
                    "candidate p95 ({cand_p95}ms) exceeded budget ({budget:.1}ms = incumbent p95 {inc_p95}ms * {})",
                    self.config.max_latency_ratio
                ),
                incumbent_status: None,
                candidate_status: None,
                diffs: Vec::new(),
                incumbent_latency_ms: Some(inc_p95),
                candidate_latency_ms: Some(cand_p95),
            });
        }
        Ok(())
    }

    pub fn summary(&self) -> SessionSummary {
        let incumbent_p50_ms = percentile(&self.incumbent_latencies_ms, 50.0);
        let incumbent_p95_ms = percentile(&self.incumbent_latencies_ms, 95.0);
        let candidate_p50_ms = percentile(&self.candidate_latencies_ms, 50.0);
        let candidate_p95_ms = percentile(&self.candidate_latencies_ms, 95.0);
        let p95_speedup = match (incumbent_p95_ms, candidate_p95_ms) {
            (Some(inc), Some(cand)) if cand > 0 => Some(inc as f64 / cand as f64),
            (Some(inc), Some(0)) if inc > 0 => Some(inc as f64),
            _ => None,
        };

        SessionSummary {
            passed: self.passed,
            failed: self.failed,
            incumbent_p50_ms,
            incumbent_p95_ms,
            candidate_p50_ms,
            candidate_p95_ms,
            p95_speedup,
            first_failure: self.first_failure.clone(),
        }
    }
}

/// Nearest-rank percentile computation (0.0..=100.0).
pub fn percentile(values: &[u64], pct: f64) -> Option<u64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let clamped = pct.clamp(0.0, 100.0);
    let rank = ((clamped / 100.0) * sorted.len() as f64).ceil() as usize;
    let idx = rank.saturating_sub(1).min(sorted.len() - 1);
    Some(sorted[idx])
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample(status: u16, body: &[u8], latency_ms: u64) -> ResponseSample {
        ResponseSample {
            status,
            body: body.to_vec(),
            latency_ms,
        }
    }

    fn req() -> RequestMeta {
        RequestMeta::new("req-1", "POST", "/transfer", Some(r#"{"amount":10}"#.into()))
    }

    #[test]
    fn json_key_order_is_canonical() {
        let oracle = DiffOracle::new(OracleConfig::default());
        let inc = sample(200, br#"{"a":1,"b":{"x":true,"y":[1,2]}}"#, 10);
        let cand = sample(200, br#"{"b":{"y":[1,2],"x":true},"a":1}"#, 8);
        assert!(oracle.compare_pair(&req(), &inc, &cand).is_ok());
    }

    #[test]
    fn ignore_paths_strip_nested_and_wildcard_fields() {
        let oracle = DiffOracle::new(OracleConfig {
            ignore_paths: vec![
                "$.timestamp".into(),
                "$.meta.request_id".into(),
                "$.entries[*].id".into(),
            ],
            ..Default::default()
        });
        let inc = sample(
            200,
            br#"{"balance":100,"timestamp":1,"meta":{"request_id":"a","v":1},"entries":[{"id":"1","amt":5},{"id":"2","amt":6}]}"#,
            10,
        );
        let cand = sample(
            200,
            br#"{"balance":100,"timestamp":999,"meta":{"request_id":"z","v":1},"entries":[{"id":"x","amt":5},{"id":"y","amt":6}]}"#,
            9,
        );
        assert!(oracle.compare_pair(&req(), &inc, &cand).is_ok());
    }

    #[test]
    fn detects_json_structural_diff_with_exact_path() {
        let oracle = DiffOracle::new(OracleConfig::default());
        let inc = sample(200, br#"{"account":"alice","balance":950}"#, 10);
        let cand = sample(200, br#"{"account":"alice","balance":949}"#, 10);
        let trace = oracle.compare_pair(&req(), &inc, &cand).unwrap_err();
        assert_eq!(trace.kind, FailureKind::JsonDiff);
        assert_eq!(trace.diffs.len(), 1);
        assert_eq!(trace.diffs[0].path, "$.balance");
        assert_eq!(trace.diffs[0].incumbent, Some(json!(950)));
        assert_eq!(trace.diffs[0].candidate, Some(json!(949)));
    }

    #[test]
    fn detects_status_mismatch_and_candidate_5xx() {
        let oracle = DiffOracle::new(OracleConfig::default());
        let inc = sample(200, b"{}", 10);
        let cand_400 = sample(400, b"{}", 10);
        let err = oracle.compare_pair(&req(), &inc, &cand_400).unwrap_err();
        assert_eq!(err.kind, FailureKind::StatusMismatch);

        let inc_500 = sample(500, b"err", 10);
        let cand_500 = sample(500, b"err", 10);
        let err_5xx = oracle.compare_pair(&req(), &inc_500, &cand_500).unwrap_err();
        assert_eq!(err_5xx.kind, FailureKind::Candidate5xx);
    }

    #[test]
    fn detects_non_json_body_mismatch() {
        let oracle = DiffOracle::new(OracleConfig::default());
        let inc = sample(200, b"hello world", 5);
        let cand = sample(200, b"hello mars", 5);
        let err = oracle.compare_pair(&req(), &inc, &cand).unwrap_err();
        assert_eq!(err.kind, FailureKind::BodyMismatch);
    }

    #[test]
    fn latency_gate_catches_p95_regression_and_passes_speedup() {
        let cfg = OracleConfig {
            max_latency_ratio: 1.2,
            min_latency_floor_ms: 5,
            min_samples_for_p95: 5,
            ..Default::default()
        };

        let mut slow_session = OracleSession::new(cfg.clone());
        for _ in 0..10 {
            slow_session.record_pass(20, 40);
        }
        let err = slow_session.evaluate_latency_gate().unwrap_err();
        assert_eq!(err.kind, FailureKind::LatencyRegression);

        let mut fast_session = OracleSession::new(cfg);
        for _ in 0..10 {
            fast_session.record_pass(50, 10);
        }
        assert!(fast_session.evaluate_latency_gate().is_ok());
        let summary = fast_session.summary();
        assert_eq!(summary.incumbent_p95_ms, Some(50));
        assert_eq!(summary.candidate_p95_ms, Some(10));
        assert!(summary.p95_speedup.unwrap() >= 4.9);
    }

    #[test]
    fn invariant_probe_validates_status_and_ok_flag() {
        let oracle = DiffOracle::new(OracleConfig::default());
        let good = sample(200, br#"{"ok":true,"total_balance":30000}"#, 2);
        assert!(oracle.verify_invariant("/__invariant", &good).is_ok());

        let bad_flag = sample(200, br#"{"ok":false,"total_balance":29999}"#, 2);
        let err = oracle.verify_invariant("/__invariant", &bad_flag).unwrap_err();
        assert_eq!(err.kind, FailureKind::InvariantViolation);

        let bad_status = sample(500, br#"{"ok":false}"#, 2);
        assert!(oracle.verify_invariant("/__invariant", &bad_status).is_err());
    }

    #[test]
    fn failure_trace_serializes_to_json() {
        let oracle = DiffOracle::new(OracleConfig::default());
        let inc = sample(200, br#"{"ok":true}"#, 12);
        let cand = sample(200, br#"{"ok":false}"#, 8);
        let trace = oracle.compare_pair(&req(), &inc, &cand).unwrap_err();
        let raw = trace.to_json_pretty().unwrap();
        let roundtrip: FailureTrace = serde_json::from_str(&raw).unwrap();
        assert_eq!(roundtrip.kind, FailureKind::JsonDiff);
        assert_eq!(roundtrip.diffs[0].path, "$.ok");
    }
}
