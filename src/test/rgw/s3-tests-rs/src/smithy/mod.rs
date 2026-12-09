//! Smithy 2.0 AST extraction and conformance model loader for S3, IAM, and STS.
//!
//! Translated from `s3tests/smithy/model.py` and `s3tests/smithy/test_smithy_model.py`
//! in Ceph PR #74993.
//!
//! Extracts a compact, deterministic conformance snapshot from the upstream AWS
//! Smithy models published in <https://github.com/aws/api-models-aws>, or loads
//! the vendored snapshot offline for deterministic CI runs.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::OnceCell;

pub const DEFAULT_REPO: &str = "aws/api-models-aws";
pub const DEFAULT_REF: &str = "main";
pub const SNAPSHOT_SCHEMA_VERSION: u32 = 1;

pub const DEFAULT_SERVICES: &[&str] = &["s3", "iam", "sts"];

/// Compact vendored snapshot embedded at compile time so offline runs work
/// regardless of working directory.
pub const VENDORED_SNAPSHOT_JSON: &str = include_str!("aws_models_snapshot.json");

#[derive(Debug, Clone, Copy)]
pub struct ServiceSpec {
    pub key: &'static str,
    pub api_version: &'static str,
    pub repo_path: &'static str,
    pub filename: &'static str,
}

pub const SERVICE_SPECS: &[ServiceSpec] = &[
    ServiceSpec {
        key: "s3",
        api_version: "2006-03-01",
        repo_path: "models/s3/service/2006-03-01/s3-2006-03-01.json",
        filename: "s3-2006-03-01.json",
    },
    ServiceSpec {
        key: "iam",
        api_version: "2010-05-08",
        repo_path: "models/iam/service/2010-05-08/iam-2010-05-08.json",
        filename: "iam-2010-05-08.json",
    },
    ServiceSpec {
        key: "sts",
        api_version: "2011-06-15",
        repo_path: "models/sts/service/2011-06-15/sts-2011-06-15.json",
        filename: "sts-2011-06-15.json",
    },
];

pub fn service_spec(key: &str) -> Option<&'static ServiceSpec> {
    SERVICE_SPECS.iter().find(|s| s.key == key)
}

/// Standard AWS Query / SigV4 protocol errors that AWS services may return on
/// any operation even though they are not repeated in each operation's Smithy
/// `errors` list. Notably, service-specific resource errors such as
/// `NoSuchEntity` or `ConcurrentModification` are NOT in this set.
pub const AWS_COMMON_QUERY_ERRORS: &[(&str, u16)] = &[
    ("AccessDenied", 403),
    ("AccessDeniedException", 403),
    ("AuthFailure", 401),
    ("IncompleteSignature", 400),
    ("InternalFailure", 500),
    ("InvalidAction", 400),
    ("InvalidClientTokenId", 403),
    ("InvalidParameterCombination", 400),
    ("InvalidParameterValue", 400),
    ("InvalidQueryParameter", 400),
    ("MalformedQueryString", 404),
    ("MissingAction", 400),
    ("MissingAuthenticationToken", 403),
    ("MissingParameter", 400),
    ("OptInRequired", 403),
    ("RequestExpired", 400),
    ("ServiceUnavailable", 503),
    ("SignatureDoesNotMatch", 403),
    ("Throttling", 400),
    ("ThrottlingException", 400),
    ("ValidationError", 400),
];

/// Conditional / ETag / precondition HTTP headers to highlight in S3 extraction.
const CONDITIONAL_HEADER_PREFIXES: &[&str] = &[
    "if-",
    "x-amz-copy-source-if-",
    "x-amz-if-match-",
    "x-amz-object-if-",
    "x-amz-rename-source-if-",
];

/// Default on-disk path of the vendored snapshot within this crate.
pub fn default_snapshot_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .join("smithy")
        .join("aws_models_snapshot.json")
}

// Struct fields are ordered alphabetically so `serde_json::to_string_pretty`
// matches Python's `json.dump(..., indent=2, sort_keys=True)`.

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotSource {
    pub commit_date: Option<String>,
    pub commit_sha: Option<String>,
    #[serde(rename = "ref")]
    pub git_ref: String,
    pub repo: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationContract {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conditional_headers: Option<Vec<String>>,
    pub errors: BTreeMap<String, Option<u16>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_code: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_params: Option<BTreeMap<String, bool>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_inputs: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subresources: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
}

impl OperationContract {
    pub fn subresources(&self) -> &[String] {
        self.subresources.as_deref().unwrap_or(&[])
    }

    pub fn conditional_headers(&self) -> &[String] {
        self.conditional_headers.as_deref().unwrap_or(&[])
    }

    pub fn query_params(&self) -> Option<&BTreeMap<String, bool>> {
        self.query_params.as_ref()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceContract {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blob_sha: Option<String>,
    pub operation_count: usize,
    pub operations: BTreeMap<String, OperationContract>,
    pub protocol: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_path: Option<String>,
    pub service_id: String,
    pub version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub schema_version: u32,
    pub services: BTreeMap<String, ServiceContract>,
    pub source: SnapshotSource,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceDiff {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_operations: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_subresources: Option<Vec<[String; 3]>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified_operations: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed_operations: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed_subresources: Option<Vec<[String; 3]>>,
}

#[derive(Debug, Clone)]
pub struct ConformanceModels {
    pub snapshot: Snapshot,
    pub origin: String,
}

impl ConformanceModels {
    pub fn source(&self) -> &SnapshotSource {
        &self.snapshot.source
    }

    pub fn service(&self, name: &str) -> &ServiceContract {
        self.snapshot
            .services
            .get(name)
            .unwrap_or_else(|| panic!("Smithy snapshot missing service '{name}'"))
    }

    pub fn operations(&self, service_name: &str) -> &BTreeMap<String, OperationContract> {
        &self.service(service_name).operations
    }

    /// Return S3 operations for `target` ("bucket" | "object") that declare a
    /// static sub-resource query parameter (excluding pure `x-id`).
    pub fn s3_subresource_operations(
        &self,
        target: &str,
        method: Option<&str>,
    ) -> Vec<&OperationContract> {
        let mut result: Vec<&OperationContract> = self
            .operations("s3")
            .values()
            .filter(|op| {
                if op.target.as_deref() != Some(target) {
                    return false;
                }
                if let Some(m) = method {
                    if op.method.as_deref() != Some(m) {
                        return false;
                    }
                }
                !op.subresources().is_empty()
            })
            .collect();
        result.sort_by(|a, b| {
            (
                a.method.as_deref().unwrap_or(""),
                a.subresources(),
                a.name.as_str(),
            )
                .cmp(&(
                    b.method.as_deref().unwrap_or(""),
                    b.subresources(),
                    b.name.as_str(),
                ))
        });
        result
    }

    /// Return S3 operations declaring conditional headers (or a specific header,
    /// matched case-insensitively).
    pub fn s3_conditional_operations(&self, header: Option<&str>) -> Vec<&OperationContract> {
        let target_low = header.map(|h| h.to_ascii_lowercase());
        let mut result: Vec<&OperationContract> = self
            .operations("s3")
            .values()
            .filter(|op| {
                let conds = op.conditional_headers();
                if conds.is_empty() {
                    return false;
                }
                if let Some(ref want) = target_low {
                    if !conds.iter().any(|h| h.to_ascii_lowercase() == *want) {
                        return false;
                    }
                }
                true
            })
            .collect();
        result.sort_by(|a, b| a.name.cmp(&b.name));
        result
    }

    /// Return `{error_code: http_status}` permitted for an IAM/STS operation.
    pub fn allowed_query_errors(
        &self,
        service_name: &str,
        op_name: &str,
        include_common: bool,
    ) -> BTreeMap<String, Option<u16>> {
        let op = self
            .operations(service_name)
            .get(op_name)
            .unwrap_or_else(|| panic!("Smithy model for '{service_name}' missing op '{op_name}'"));
        let mut allowed = op.errors.clone();
        if include_common {
            for &(code, status) in AWS_COMMON_QUERY_ERRORS {
                allowed.entry(code.to_string()).or_insert(Some(status));
            }
        }
        allowed
    }
}

fn short_name(shape_id: &str) -> &str {
    shape_id
        .split_once('#')
        .map(|(_, name)| name)
        .unwrap_or(shape_id)
}

fn is_conditional_header(header_name: &str) -> bool {
    let low = header_name.to_ascii_lowercase();
    CONDITIONAL_HEADER_PREFIXES
        .iter()
        .any(|prefix| low.starts_with(prefix))
}

/// Split a Smithy HTTP URI into `(path, static_subresources)`.
///
/// Filters out pure SDK disambiguators (`x-id=...`) so only real S3
/// sub-resource query parameters remain (e.g. `metrics`, `annotation`,
/// `default-storage-class`, `select-type=2`).
fn parse_uri_subresources(uri: &str) -> (String, Vec<String>) {
    let Some((path, raw_query)) = uri.split_once('?') else {
        return (uri.to_string(), Vec::new());
    };
    let mut subresources = Vec::new();
    for part in raw_query.split('&') {
        if part.is_empty() {
            continue;
        }
        let key = part.split_once('=').map(|(k, _)| k).unwrap_or(part);
        if key == "x-id" {
            continue;
        }
        subresources.push(part.to_string());
    }
    (path.to_string(), subresources)
}

fn s3_target(path: &str) -> &'static str {
    if path.contains("{Key+}") || path.contains("{Key}") {
        "object"
    } else if path.contains("{Bucket}") {
        "bucket"
    } else {
        "service"
    }
}

fn extract_error_info(shapes: &serde_json::Map<String, Value>, error_shape_id: &str) -> (String, Option<u16>) {
    let shape = shapes.get(error_shape_id).and_then(Value::as_object);
    let traits = shape.and_then(|s| s.get("traits")).and_then(Value::as_object);

    if let Some(query_err) = traits
        .and_then(|t| t.get("aws.protocols#awsQueryError"))
        .and_then(Value::as_object)
    {
        let code = query_err
            .get("code")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| short_name(error_shape_id))
            .to_string();
        let status = query_err
            .get("httpResponseCode")
            .and_then(Value::as_u64)
            .map(|n| n as u16);
        return (code, status);
    }

    let code = short_name(error_shape_id).to_string();
    let http_err = traits
        .and_then(|t| t.get("smithy.api#httpError"))
        .and_then(Value::as_u64)
        .map(|n| n as u16);
    (code, http_err)
}

fn extract_service_shape(raw_model: &Value) -> Result<(&str, &serde_json::Map<String, Value>), String> {
    let shapes = raw_model
        .get("shapes")
        .and_then(Value::as_object)
        .ok_or_else(|| "Smithy model missing top-level 'shapes' object".to_string())?;
    for (shape_id, shape_val) in shapes {
        if let Some(obj) = shape_val.as_object() {
            if obj.get("type").and_then(Value::as_str) == Some("service") {
                return Ok((shape_id.as_str(), obj));
            }
        }
    }
    Err("No Smithy service shape found in model".to_string())
}

/// Extract a compact conformance contract from a raw Smithy 2.0 JSON AST.
pub fn extract_service_contract(service_key: &str, raw_model: &Value) -> Result<ServiceContract, String> {
    let shapes = raw_model
        .get("shapes")
        .and_then(Value::as_object)
        .ok_or_else(|| "Smithy model missing 'shapes'".to_string())?;
    let (service_id, service_shape) = extract_service_shape(raw_model)?;
    let service_traits = service_shape
        .get("traits")
        .and_then(Value::as_object);

    let protocol = if service_traits
        .map(|t| t.contains_key("aws.protocols#awsQuery"))
        .unwrap_or(false)
    {
        "awsQuery"
    } else if service_traits
        .map(|t| t.contains_key("aws.protocols#restXml"))
        .unwrap_or(false)
    {
        "restXml"
    } else {
        "unknown"
    };

    let mut op_targets: Vec<&str> = service_shape
        .get("operations")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.get("target").and_then(Value::as_str))
                .collect()
        })
        .unwrap_or_default();
    op_targets.sort();

    let mut operations = BTreeMap::new();
    for op_id in op_targets {
        let op_shape = shapes.get(op_id).and_then(Value::as_object);
        let op_name = short_name(op_id).to_string();
        let op_traits = op_shape
            .and_then(|s| s.get("traits"))
            .and_then(Value::as_object);

        let mut errors = BTreeMap::new();
        if let Some(err_refs) = op_shape
            .and_then(|s| s.get("errors"))
            .and_then(Value::as_array)
        {
            for err_ref in err_refs {
                if let Some(target) = err_ref.get("target").and_then(Value::as_str) {
                    let (code, http_status) = extract_error_info(shapes, target);
                    errors.insert(code, http_status);
                }
            }
        }

        let input_id = op_shape
            .and_then(|s| s.get("input"))
            .and_then(|i| i.get("target"))
            .and_then(Value::as_str);
        let input_members = input_id
            .and_then(|id| shapes.get(id))
            .and_then(|s| s.get("members"))
            .and_then(Value::as_object);

        let mut headers = Vec::new();
        let mut conditional_headers = Vec::new();
        let mut query_params = BTreeMap::new();
        let mut required_inputs = Vec::new();

        if let Some(members) = input_members {
            let mut member_names: Vec<&String> = members.keys().collect();
            member_names.sort();
            for member_name in member_names {
                let Some(member_def) = members.get(member_name).and_then(Value::as_object) else {
                    continue;
                };
                let m_traits = member_def.get("traits").and_then(Value::as_object);
                let is_req = m_traits
                    .map(|t| t.contains_key("smithy.api#required"))
                    .unwrap_or(false);
                if is_req {
                    required_inputs.push(member_name.clone());
                }
                if let Some(hdr) = m_traits
                    .and_then(|t| t.get("smithy.api#httpHeader"))
                    .and_then(Value::as_str)
                {
                    headers.push(hdr.to_string());
                    if is_conditional_header(hdr) {
                        conditional_headers.push(hdr.to_string());
                    }
                }
                if let Some(qp) = m_traits
                    .and_then(|t| t.get("smithy.api#httpQuery"))
                    .and_then(Value::as_str)
                {
                    query_params.insert(qp.to_string(), is_req);
                }
            }
        }

        headers.sort();
        conditional_headers.sort();
        required_inputs.sort();

        let entry = if let Some(http_trait) = op_traits
            .and_then(|t| t.get("smithy.api#http"))
            .and_then(Value::as_object)
        {
            let uri = http_trait
                .get("uri")
                .and_then(Value::as_str)
                .unwrap_or("/")
                .to_string();
            let (path, subresources) = parse_uri_subresources(&uri);
            let method = http_trait
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or("GET")
                .to_string();
            let http_code = http_trait
                .get("code")
                .and_then(Value::as_u64)
                .unwrap_or(200) as u16;
            let target = s3_target(&path).to_string();

            OperationContract {
                conditional_headers: Some(conditional_headers),
                errors,
                headers: Some(headers),
                http_code: Some(http_code),
                method: Some(method),
                name: op_name.clone(),
                path: Some(path),
                query_params: Some(query_params),
                required_inputs: None,
                subresources: Some(subresources),
                target: Some(target),
                uri: Some(uri),
            }
        } else {
            OperationContract {
                conditional_headers: None,
                errors,
                headers: None,
                http_code: None,
                method: None,
                name: op_name.clone(),
                path: None,
                query_params: None,
                required_inputs: Some(required_inputs),
                subresources: None,
                target: None,
                uri: None,
            }
        };

        operations.insert(op_name, entry);
    }

    let version = service_shape
        .get("version")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| {
            service_spec(service_key)
                .map(|s| s.api_version.to_string())
                .unwrap_or_default()
        });

    Ok(ServiceContract {
        blob_sha: None,
        operation_count: operations.len(),
        operations,
        protocol: protocol.to_string(),
        repo_path: service_spec(service_key).map(|s| s.repo_path.to_string()),
        service_id: service_id.to_string(),
        version,
    })
}

/// Build a complete multi-service extracted conformance snapshot.
pub fn build_snapshot(
    raw_models: &BTreeMap<String, Value>,
    source_repo: &str,
    git_ref: &str,
    commit_sha: Option<String>,
    commit_date: Option<String>,
    blob_shas: Option<&BTreeMap<String, String>>,
) -> Result<Snapshot, String> {
    let mut services = BTreeMap::new();
    for (svc_key, raw) in raw_models {
        let mut contract = extract_service_contract(svc_key, raw)?;
        if let Some(shas) = blob_shas {
            if let Some(sha) = shas.get(svc_key) {
                contract.blob_sha = Some(sha.clone());
            }
        }
        services.insert(svc_key.clone(), contract);
    }

    Ok(Snapshot {
        schema_version: SNAPSHOT_SCHEMA_VERSION,
        services,
        source: SnapshotSource {
            commit_date,
            commit_sha,
            git_ref: git_ref.to_string(),
            repo: source_repo.to_string(),
        },
    })
}

fn find_raw_model_file(base_dir: &Path, service_key: &str) -> Result<PathBuf, String> {
    let spec = service_spec(service_key)
        .ok_or_else(|| format!("Unknown Smithy service key '{service_key}'"))?;
    let candidates = [
        base_dir.join(spec.repo_path),
        base_dir.join(spec.filename),
        base_dir.join(format!("{service_key}.json")),
    ];
    for candidate in &candidates {
        if candidate.is_file() {
            return Ok(candidate.clone());
        }
    }
    let checked: Vec<String> = candidates.iter().map(|c| c.display().to_string()).collect();
    Err(format!(
        "Could not find raw Smithy model for '{service_key}' in {} (checked: {})",
        base_dir.display(),
        checked.join(", ")
    ))
}

/// Extract a conformance snapshot from a local directory or `aws/api-models-aws` checkout.
pub fn load_from_raw_dir(model_dir: &Path, services: &[&str]) -> Result<ConformanceModels, String> {
    let mut raw_models = BTreeMap::new();
    for &svc in services {
        let path = find_raw_model_file(model_dir, svc)?;
        let content = std::fs::read_to_string(&path)
            .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
        let parsed: Value = serde_json::from_str(&content)
            .map_err(|e| format!("failed to parse {}: {e}", path.display()))?;
        raw_models.insert(svc.to_string(), parsed);
    }
    let snapshot = build_snapshot(
        &raw_models,
        &model_dir.display().to_string(),
        "local",
        None,
        None,
        None,
    )?;
    Ok(ConformanceModels {
        snapshot,
        origin: format!("raw-dir:{}", model_dir.display()),
    })
}

fn percent_encode_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Fetch the latest raw Smithy JSON models from GitHub and extract a snapshot.
pub async fn fetch_raw_models_from_github(
    repo: &str,
    git_ref: &str,
    services: &[&str],
    timeout_secs: u64,
) -> Result<Snapshot, String> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_secs))
        .user_agent("ceph-s3-tests-rs-smithy")
        .build()
        .map_err(|e| format!("failed to build HTTP client: {e}"))?;

    let token = std::env::var("GITHUB_TOKEN")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| std::env::var("GH_TOKEN").ok().filter(|s| !s.is_empty()));

    let mut commit_sha: Option<String> = None;
    let mut commit_date: Option<String> = None;

    let meta_url = format!(
        "https://api.github.com/repos/{repo}/commits/{}",
        percent_encode_component(git_ref)
    );
    let mut meta_req = client.get(&meta_url);
    if let Some(ref tok) = token {
        meta_req = meta_req.bearer_auth(tok);
    }
    if let Ok(resp) = meta_req.send().await {
        if resp.status().is_success() {
            if let Ok(body) = resp.text().await {
                if let Ok(meta) = serde_json::from_str::<Value>(&body) {
                    commit_sha = meta.get("sha").and_then(Value::as_str).map(str::to_string);
                    commit_date = meta
                        .get("commit")
                        .and_then(|c| c.get("committer"))
                        .and_then(|c| c.get("date"))
                        .and_then(Value::as_str)
                        .map(str::to_string);
                }
            }
        }
    }

    let fetch_ref = commit_sha.as_deref().unwrap_or(git_ref);
    let mut raw_models = BTreeMap::new();
    for &svc in services {
        let spec = service_spec(svc)
            .ok_or_else(|| format!("Unknown Smithy service key '{svc}'"))?;
        let raw_url = format!(
            "https://raw.githubusercontent.com/{repo}/{fetch_ref}/{}",
            spec.repo_path
        );
        let mut req = client.get(&raw_url);
        if let Some(ref tok) = token {
            req = req.bearer_auth(tok);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("GET {raw_url} failed: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(format!("GET {raw_url} returned HTTP {status}"));
        }
        let body = resp
            .text()
            .await
            .map_err(|e| format!("failed to read body from {raw_url}: {e}"))?;
        let parsed: Value = serde_json::from_str(&body)
            .map_err(|e| format!("failed to parse JSON from {raw_url}: {e}"))?;
        raw_models.insert(svc.to_string(), parsed);
    }

    build_snapshot(
        &raw_models,
        repo,
        git_ref,
        commit_sha,
        commit_date,
        None,
    )
}

/// Compute a structured conformance diff between two extracted snapshots.
pub fn diff_snapshots(old: &Snapshot, new: &Snapshot) -> BTreeMap<String, ServiceDiff> {
    let mut changes = BTreeMap::new();
    let all_svcs: BTreeSet<&String> = old
        .services
        .keys()
        .chain(new.services.keys())
        .collect();

    for svc in all_svcs {
        let empty = BTreeMap::new();
        let old_ops = old
            .services
            .get(svc)
            .map(|s| &s.operations)
            .unwrap_or(&empty);
        let new_ops = new
            .services
            .get(svc)
            .map(|s| &s.operations)
            .unwrap_or(&empty);

        let added: Vec<String> = new_ops
            .keys()
            .filter(|k| !old_ops.contains_key(*k))
            .cloned()
            .collect();
        let removed: Vec<String> = old_ops
            .keys()
            .filter(|k| !new_ops.contains_key(*k))
            .cloned()
            .collect();
        let modified: Vec<String> = old_ops
            .iter()
            .filter_map(|(name, old_op)| {
                new_ops
                    .get(name)
                    .filter(|new_op| *new_op != old_op)
                    .map(|_| name.clone())
            })
            .collect();

        let subres_set = |ops: &BTreeMap<String, OperationContract>| -> BTreeSet<[String; 3]> {
            ops.values()
                .filter(|o| !o.subresources().is_empty())
                .map(|o| {
                    [
                        o.target.clone().unwrap_or_default(),
                        o.method.clone().unwrap_or_default(),
                        o.subresources().join("&"),
                    ]
                })
                .collect()
        };

        let old_subres = subres_set(old_ops);
        let new_subres = subres_set(new_ops);
        let added_subres: Vec<[String; 3]> = new_subres.difference(&old_subres).cloned().collect();
        let removed_subres: Vec<[String; 3]> = old_subres.difference(&new_subres).cloned().collect();

        if !added.is_empty()
            || !removed.is_empty()
            || !modified.is_empty()
            || !added_subres.is_empty()
            || !removed_subres.is_empty()
        {
            changes.insert(
                svc.clone(),
                ServiceDiff {
                    added_operations: (!added.is_empty()).then_some(added),
                    added_subresources: (!added_subres.is_empty()).then_some(added_subres),
                    modified_operations: (!modified.is_empty()).then_some(modified),
                    removed_operations: (!removed.is_empty()).then_some(removed),
                    removed_subresources: (!removed_subres.is_empty()).then_some(removed_subres),
                },
            );
        }
    }
    changes
}

pub fn serialize_snapshot(snapshot: &Snapshot) -> Result<String, String> {
    let mut s = serde_json::to_string_pretty(snapshot)
        .map_err(|e| format!("failed to serialize snapshot: {e}"))?;
    s.push('\n');
    Ok(s)
}

pub fn write_snapshot(snapshot: &Snapshot, path: &Path) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create directory {}: {e}", parent.display()))?;
    }
    let content = serialize_snapshot(snapshot)?;
    std::fs::write(path, content)
        .map_err(|e| format!("failed to write {}: {e}", path.display()))
}

pub fn load_snapshot_file(path: &Path) -> Result<ConformanceModels, String> {
    let content = std::fs::read_to_string(path)
        .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let snapshot: Snapshot = serde_json::from_str(&content)
        .map_err(|e| format!("failed to parse {}: {e}", path.display()))?;
    Ok(ConformanceModels {
        snapshot,
        origin: format!("snapshot:{}", path.display()),
    })
}

pub fn load_vendored_snapshot() -> Result<ConformanceModels, String> {
    let snapshot: Snapshot = serde_json::from_str(VENDORED_SNAPSHOT_JSON)
        .map_err(|e| format!("failed to parse vendored snapshot: {e}"))?;
    Ok(ConformanceModels {
        snapshot,
        origin: "vendored:aws_models_snapshot.json".to_string(),
    })
}

#[derive(Debug, Clone, Default)]
pub struct LoadOptions {
    pub model_dir: Option<PathBuf>,
    pub snapshot_path: Option<PathBuf>,
    pub live: bool,
    pub update: bool,
    pub repo: Option<String>,
    pub git_ref: Option<String>,
}

fn env_truthy(var: &str) -> bool {
    std::env::var(var)
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
}

/// Load conformance models according to options / environment settings.
///
/// Precedence:
///   1. `model_dir` / `S3TESTS_SMITHY_MODEL_DIR` (local raw Smithy JSON files)
///   2. `update` / `S3TESTS_SMITHY_UPDATE=1` (fetch live & write snapshot)
///   3. `live` / `S3TESTS_SMITHY_LIVE=1` (fetch live without writing snapshot)
///   4. `snapshot_path` / `S3TESTS_SMITHY_SNAPSHOT`
///   5. Vendored snapshot (`aws_models_snapshot.json`)
pub async fn load_conformance_models(opts: LoadOptions) -> Result<ConformanceModels, String> {
    let model_dir = opts.model_dir.or_else(|| {
        std::env::var("S3TESTS_SMITHY_MODEL_DIR")
            .ok()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
    });
    let snapshot_path = opts.snapshot_path.or_else(|| {
        std::env::var("S3TESTS_SMITHY_SNAPSHOT")
            .ok()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
    });
    let repo = opts.repo.unwrap_or_else(|| {
        std::env::var("S3TESTS_SMITHY_REPO")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_REPO.to_string())
    });
    let git_ref = opts.git_ref.unwrap_or_else(|| {
        std::env::var("S3TESTS_SMITHY_REF")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_REF.to_string())
    });
    let update = opts.update || env_truthy("S3TESTS_SMITHY_UPDATE");
    let live = opts.live || env_truthy("S3TESTS_SMITHY_LIVE");

    if let Some(dir) = model_dir {
        return load_from_raw_dir(&dir, DEFAULT_SERVICES);
    }

    if update || live {
        let snapshot = fetch_raw_models_from_github(&repo, &git_ref, DEFAULT_SERVICES, 30).await?;
        if update {
            let target = snapshot_path.unwrap_or_else(default_snapshot_path);
            write_snapshot(&snapshot, &target)?;
            return Ok(ConformanceModels {
                snapshot,
                origin: format!("updated:{}", target.display()),
            });
        }
        return Ok(ConformanceModels {
            snapshot,
            origin: format!("live:{repo}@{git_ref}"),
        });
    }

    if let Some(path) = snapshot_path {
        return load_snapshot_file(&path);
    }

    load_vendored_snapshot()
}

static CACHED_MODELS: OnceCell<Arc<ConformanceModels>> = OnceCell::const_new();

/// Process-cached Smithy conformance models honoring `S3TESTS_SMITHY_*` env vars.
pub async fn get_conformance_models() -> Arc<ConformanceModels> {
    CACHED_MODELS
        .get_or_init(|| async {
            Arc::new(
                load_conformance_models(LoadOptions::default())
                    .await
                    .expect("failed to load Smithy conformance models"),
            )
        })
        .await
        .clone()
}

/// Build a deterministic query string for a modeled S3 sub-resource operation.
pub fn build_subresource_query(op: &OperationContract) -> String {
    let mut parts: Vec<String> = op.subresources().to_vec();
    let present_keys: BTreeSet<String> = parts
        .iter()
        .map(|p| p.split_once('=').map(|(k, _)| k).unwrap_or(p).to_string())
        .collect();

    // Supply benign placeholder values for any required query parameters
    // (e.g., `id` on *MetricsConfiguration, `uploadId`, `partNumber`).
    if let Some(qparams) = op.query_params() {
        for (qname, &is_req) in qparams {
            if !is_req || present_keys.contains(qname) {
                continue;
            }
            let val = match qname.to_ascii_lowercase().as_str() {
                "partnumber" | "max-parts" | "max-keys" | "max-uploads" => "1",
                _ => "smithy-conformance",
            };
            parts.push(format!(
                "{}={}",
                percent_encode_component(qname),
                percent_encode_component(val)
            ));
        }
    }
    parts.join("&")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn minimal_s3_raw() -> Value {
        json!({
            "smithy": "2.0",
            "shapes": {
                "com.amazonaws.s3#AmazonS3": {
                    "type": "service",
                    "version": "2006-03-01",
                    "traits": {"aws.protocols#restXml": {}},
                    "operations": [
                        {"target": "com.amazonaws.s3#PutObject"},
                        {"target": "com.amazonaws.s3#DeleteBucketMetricsConfiguration"},
                        {"target": "com.amazonaws.s3#GetObjectAnnotation"}
                    ]
                },
                "com.amazonaws.s3#PutObject": {
                    "type": "operation",
                    "input": {"target": "com.amazonaws.s3#PutObjectRequest"},
                    "errors": [{"target": "com.amazonaws.s3#InvalidRequest"}],
                    "traits": {
                        "smithy.api#http": {
                            "method": "PUT",
                            "uri": "/{Bucket}/{Key+}?x-id=PutObject",
                            "code": 200
                        }
                    }
                },
                "com.amazonaws.s3#PutObjectRequest": {
                    "type": "structure",
                    "members": {
                        "Bucket": {"target": "smithy.api#String", "traits": {"smithy.api#required": {}, "smithy.api#httpLabel": {}}},
                        "Key": {"target": "smithy.api#String", "traits": {"smithy.api#required": {}, "smithy.api#httpLabel": {}}},
                        "IfMatch": {"target": "smithy.api#String", "traits": {"smithy.api#httpHeader": "If-Match"}},
                        "IfNoneMatch": {"target": "smithy.api#String", "traits": {"smithy.api#httpHeader": "If-None-Match"}}
                    }
                },
                "com.amazonaws.s3#DeleteBucketMetricsConfiguration": {
                    "type": "operation",
                    "input": {"target": "com.amazonaws.s3#DeleteBucketMetricsRequest"},
                    "traits": {
                        "smithy.api#http": {
                            "method": "DELETE",
                            "uri": "/{Bucket}?metrics",
                            "code": 204
                        }
                    }
                },
                "com.amazonaws.s3#DeleteBucketMetricsRequest": {
                    "type": "structure",
                    "members": {
                        "Bucket": {"target": "smithy.api#String", "traits": {"smithy.api#required": {}}},
                        "Id": {"target": "smithy.api#String", "traits": {"smithy.api#required": {}, "smithy.api#httpQuery": "id"}}
                    }
                },
                "com.amazonaws.s3#GetObjectAnnotation": {
                    "type": "operation",
                    "traits": {
                        "smithy.api#http": {
                            "method": "GET",
                            "uri": "/{Bucket}/{Key+}?annotation&x-id=GetObjectAnnotation",
                            "code": 200
                        }
                    }
                },
                "com.amazonaws.s3#InvalidRequest": {
                    "type": "structure",
                    "traits": {"smithy.api#error": "client", "smithy.api#httpError": 400}
                }
            }
        })
    }

    fn minimal_sts_raw() -> Value {
        json!({
            "smithy": "2.0",
            "shapes": {
                "com.amazonaws.sts#AWSSecurityTokenServiceV20110615": {
                    "type": "service",
                    "version": "2011-06-15",
                    "traits": {"aws.protocols#awsQuery": {}},
                    "operations": [{"target": "com.amazonaws.sts#AssumeRole"}]
                },
                "com.amazonaws.sts#AssumeRole": {
                    "type": "operation",
                    "input": {"target": "com.amazonaws.sts#AssumeRoleRequest"},
                    "errors": [{"target": "com.amazonaws.sts#MalformedPolicyDocumentException"}]
                },
                "com.amazonaws.sts#AssumeRoleRequest": {
                    "type": "structure",
                    "members": {
                        "RoleArn": {"target": "smithy.api#String", "traits": {"smithy.api#required": {}}},
                        "RoleSessionName": {"target": "smithy.api#String", "traits": {"smithy.api#required": {}}}
                    }
                },
                "com.amazonaws.sts#MalformedPolicyDocumentException": {
                    "type": "structure",
                    "traits": {
                        "smithy.api#error": "client",
                        "smithy.api#httpError": 400,
                        "aws.protocols#awsQueryError": {
                            "code": "MalformedPolicyDocument",
                            "httpResponseCode": 400
                        }
                    }
                }
            }
        })
    }

    #[test]
    fn test_extract_s3_and_sts_contracts() {
        let s3 = extract_service_contract("s3", &minimal_s3_raw()).unwrap();
        assert_eq!(s3.protocol, "restXml");
        assert_eq!(s3.operation_count, 3);

        let put_obj = &s3.operations["PutObject"];
        assert_eq!(put_obj.target.as_deref(), Some("object"));
        assert!(put_obj.subresources().is_empty()); // x-id filtered out
        assert_eq!(
            put_obj.conditional_headers(),
            &["If-Match".to_string(), "If-None-Match".to_string()]
        );
        assert_eq!(put_obj.errors.get("InvalidRequest"), Some(&Some(400)));

        let del_metrics = &s3.operations["DeleteBucketMetricsConfiguration"];
        assert_eq!(del_metrics.target.as_deref(), Some("bucket"));
        assert_eq!(del_metrics.method.as_deref(), Some("DELETE"));
        assert_eq!(del_metrics.subresources(), &["metrics".to_string()]);
        assert_eq!(
            del_metrics.query_params().unwrap().get("id"),
            Some(&true)
        );
        assert_eq!(
            build_subresource_query(del_metrics),
            "metrics&id=smithy-conformance"
        );

        let get_ann = &s3.operations["GetObjectAnnotation"];
        assert_eq!(get_ann.target.as_deref(), Some("object"));
        assert_eq!(get_ann.subresources(), &["annotation".to_string()]);

        let sts = extract_service_contract("sts", &minimal_sts_raw()).unwrap();
        assert_eq!(sts.protocol, "awsQuery");
        let assume = &sts.operations["AssumeRole"];
        assert_eq!(
            assume.errors.get("MalformedPolicyDocument"),
            Some(&Some(400))
        );
        assert!(!assume.errors.contains_key("NoSuchEntity"));
        assert!(!AWS_COMMON_QUERY_ERRORS
            .iter()
            .any(|(c, _)| *c == "NoSuchEntity"));
    }

    #[test]
    fn test_vendored_snapshot_integrity() {
        let path = default_snapshot_path();
        assert!(path.is_file(), "vendored snapshot missing at {}", path.display());
        let models = load_snapshot_file(&path).unwrap();

        assert_eq!(models.source().repo, "aws/api-models-aws");
        assert!(models.source().commit_sha.as_deref().is_some_and(|s| !s.is_empty()));
        assert!(models.service("s3").operation_count >= 100);
        assert!(models.service("iam").operation_count >= 150);
        assert!(models.service("sts").operation_count >= 10);

        // Key S3 sub-resources and conditional headers must be present
        let b_del_names: BTreeSet<&str> = models
            .s3_subresource_operations("bucket", Some("DELETE"))
            .into_iter()
            .map(|o| o.name.as_str())
            .collect();
        assert!(b_del_names.contains("DeleteBucketMetricsConfiguration"));
        assert!(b_del_names.contains("DeleteBucketMetadataConfiguration"));

        let o_put_names: BTreeSet<&str> = models
            .s3_subresource_operations("object", Some("PUT"))
            .into_iter()
            .map(|o| o.name.as_str())
            .collect();
        assert!(o_put_names.contains("PutObjectAnnotation"));
        assert!(o_put_names.contains("UpdateObjectEncryption"));
        assert!(o_put_names.contains("RenameObject"));

        let cond_names: BTreeSet<&str> = models
            .s3_conditional_operations(Some("If-Match"))
            .into_iter()
            .map(|o| o.name.as_str())
            .collect();
        for expected in [
            "PutObject",
            "DeleteObject",
            "CompleteMultipartUpload",
            "GetObject",
            "HeadObject",
        ] {
            assert!(
                cond_names.contains(expected),
                "expected {expected} in If-Match conditional operations"
            );
        }

        // IAM/STS modeled error checks that underpin #81352/#81353/#81354
        assert!(!models
            .allowed_query_errors("sts", "AssumeRole", true)
            .contains_key("NoSuchEntity"));
        assert!(!models
            .allowed_query_errors("iam", "PutRolePolicy", true)
            .contains_key("ConcurrentModification"));
        assert!(models
            .allowed_query_errors("iam", "DeleteUser", true)
            .contains_key("DeleteConflict"));
    }

    #[test]
    fn test_vendored_snapshot_roundtrip_deterministic() {
        let models = load_vendored_snapshot().unwrap();
        let reserialized = serialize_snapshot(&models.snapshot).unwrap();
        assert_eq!(
            reserialized, VENDORED_SNAPSHOT_JSON,
            "reserialized snapshot should match vendored JSON byte-for-byte"
        );
    }

    #[tokio::test]
    async fn test_diff_and_raw_dir_loading() {
        let tmp = tempfile::tempdir().unwrap();
        let raw_dir = tmp.path().join("raw");
        std::fs::create_dir_all(&raw_dir).unwrap();

        std::fs::write(
            raw_dir.join("s3-2006-03-01.json"),
            serde_json::to_string(&minimal_s3_raw()).unwrap(),
        )
        .unwrap();
        std::fs::write(
            raw_dir.join("sts-2011-06-15.json"),
            serde_json::to_string(&minimal_sts_raw()).unwrap(),
        )
        .unwrap();
        std::fs::write(
            raw_dir.join("iam-2010-05-08.json"),
            serde_json::to_string(&minimal_sts_raw()).unwrap(),
        )
        .unwrap();

        let initial = load_from_raw_dir(&raw_dir, DEFAULT_SERVICES).unwrap();
        let out_path = tmp.path().join("snapshot.json");
        write_snapshot(&initial.snapshot, &out_path).unwrap();
        let loaded_back = load_snapshot_file(&out_path).unwrap();
        assert!(diff_snapshots(&loaded_back.snapshot, &initial.snapshot).is_empty());

        // Add a brand-new S3 sub-resource operation and verify diff detects it
        let mut updated_s3 = minimal_s3_raw();
        updated_s3["shapes"]["com.amazonaws.s3#AmazonS3"]["operations"]
            .as_array_mut()
            .unwrap()
            .push(json!({"target": "com.amazonaws.s3#DeleteBucketFutureConfig"}));
        updated_s3["shapes"]["com.amazonaws.s3#DeleteBucketFutureConfig"] = json!({
            "type": "operation",
            "traits": {"smithy.api#http": {"method": "DELETE", "uri": "/{Bucket}?futureConfig", "code": 204}}
        });
        std::fs::write(
            raw_dir.join("s3-2006-03-01.json"),
            serde_json::to_string(&updated_s3).unwrap(),
        )
        .unwrap();

        let new_models = load_from_raw_dir(&raw_dir, DEFAULT_SERVICES).unwrap();
        let diff = diff_snapshots(&loaded_back.snapshot, &new_models.snapshot);
        let s3_diff = diff.get("s3").expect("expected s3 diff");
        assert_eq!(
            s3_diff.added_operations.as_deref(),
            Some(&["DeleteBucketFutureConfig".to_string()][..])
        );
        assert!(s3_diff
            .added_subresources
            .as_ref()
            .unwrap()
            .contains(&[
                "bucket".to_string(),
                "DELETE".to_string(),
                "futureConfig".to_string(),
            ]));

        // Verify load_conformance_models honors model_dir
        let via_loader = load_conformance_models(LoadOptions {
            model_dir: Some(raw_dir),
            ..Default::default()
        })
        .await
        .unwrap();
        assert!(via_loader
            .operations("s3")
            .contains_key("DeleteBucketFutureConfig"));
    }
}
