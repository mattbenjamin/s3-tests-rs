//! AWS Smithy-driven conformance test suite for S3, IAM, and STS.
//!
//! Translated from the vendored Python s3-tests suite in the Ceph tree
//! (Ceph PR #74993):
//!
//!   s3tests/functional/test_smithy_conformance.py -> s3_subresources.rs,
//!                                                    s3_conditional.rs,
//!                                                    s3_errors.rs,
//!                                                    iam_errors.rs,
//!                                                    sts_errors.rs
//!
//! Test names are kept identical to the Python ones so correspondence is
//! recoverable by grep.
//!
//! By default, tests run completely offline against the compact vendored
//! snapshot (`src/smithy/aws_models_snapshot.json`). Set `S3TESTS_SMITHY_LIVE=1`
//! to fetch the latest upstream AWS Smithy 2.0 models from `aws/api-models-aws`
//! at runtime, or point at a local checkout/snapshot via
//! `S3TESTS_SMITHY_MODEL_DIR` / `S3TESTS_SMITHY_SNAPSHOT`.

mod iam_errors;
mod s3_conditional;
mod s3_errors;
mod s3_subresources;
mod sts_errors;

use aws_sdk_iam::Client as IamClient;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_runtime_api::http::Response;
use rand::Rng;

use s3_tests_rs::config::get_config;
use s3_tests_rs::error::{extract_s3_error, S3ErrorInfo};
use s3_tests_rs::http::{get_endpoint_url, get_object_url, sigv4_request, RawResponse, SigV4Key};
use s3_tests_rs::smithy::ConformanceModels;

pub(crate) const SENTINEL_KEY: &str = "smithy-sentinel";
pub(crate) const SENTINEL_BODY: &[u8] = b"smithy-conformance-sentinel-payload";
pub(crate) const PROBE_XML: &[u8] = b"<SmithyConformanceProbe/>";

pub(crate) async fn get_body_bytes(
    resp: aws_sdk_s3::operation::get_object::GetObjectOutput,
) -> Vec<u8> {
    resp.body
        .collect()
        .await
        .expect("failed to read GetObject body")
        .into_bytes()
        .to_vec()
}

/// Send a SigV4-signed raw HTTP request directly to the configured S3 endpoint.
pub(crate) async fn send_signed_s3_request(
    method: reqwest::Method,
    bucket: &str,
    key: Option<&str>,
    query: &str,
    body: &[u8],
    extra_headers: &[(&str, &str)],
) -> RawResponse {
    let cfg = get_config();
    let base = match key {
        Some(k) => get_object_url(bucket, k),
        None => get_endpoint_url(bucket),
    };
    let url = if query.is_empty() {
        base
    } else {
        format!("{base}?{query}")
    };
    let sig_key = SigV4Key {
        access_key: &cfg.main_access_key,
        secret_key: &cfg.main_secret_key,
        session_token: None,
    };
    sigv4_request(method, &url, "s3", &sig_key, extra_headers, body)
        .await
        .expect("signed S3 request failed")
}

/// Assert that an IAM/STS SDK error's code (and HTTP status when modeled) is valid
/// according to the service's Smithy model + AWS common query errors.
pub(crate) fn assert_query_error_modeled<E>(
    models: &ConformanceModels,
    service: &str,
    op_name: &str,
    err: &SdkError<E, Response>,
) -> S3ErrorInfo
where
    E: ProvideErrorMetadata + std::fmt::Debug,
{
    let info = extract_s3_error(err);
    let allowed = models.allowed_query_errors(service, op_name, true);
    let modeled_names: Vec<&str> = models.operations(service)[op_name]
        .errors
        .keys()
        .map(String::as_str)
        .collect();
    assert!(
        allowed.contains_key(&info.error_code),
        "{service}.{op_name} returned unmodeled error {:?} (HTTP {}); Smithy modeled errors: {modeled_names:?}",
        info.error_code,
        info.status,
    );
    if let Some(expected_status) = allowed[&info.error_code] {
        assert_eq!(
            info.status, expected_status,
            "{service}.{op_name} returned HTTP {} for {:?}, expected HTTP {expected_status} per Smithy model",
            info.status, info.error_code,
        );
    }
    info
}

/// Generate a collision-free IAM entity name under `cfg.iam_name_prefix`.
pub(crate) fn make_iam_name(tag: &str) -> String {
    let cfg = get_config();
    let suffix: u32 = rand::thread_rng().gen();
    format!("{}{tag}{suffix:08x}", cfg.iam_name_prefix)
}

/// Read the `[iam root]` account ID from its own ARN (`arn:aws:iam::<account>:root`).
pub(crate) async fn account_id_of(root: &IamClient) -> String {
    let user = root
        .get_user()
        .send()
        .await
        .expect("GetUser failed for [iam root]");
    user.user()
        .expect("GetUser returned no user")
        .arn()
        .split(':')
        .nth(4)
        .expect("unexpected IAM root ARN format")
        .to_string()
}

/// Best-effort cleanup of an IAM role (inline policies, attached policies, then role).
pub(crate) async fn nuke_role(client: &IamClient, role_name: &str) {
    if let Ok(pols) = client.list_role_policies().role_name(role_name).send().await {
        for p in pols.policy_names() {
            let _ = client
                .delete_role_policy()
                .role_name(role_name)
                .policy_name(p)
                .send()
                .await;
        }
    }
    if let Ok(attached) = client
        .list_attached_role_policies()
        .role_name(role_name)
        .send()
        .await
    {
        for p in attached.attached_policies() {
            if let Some(arn) = p.policy_arn() {
                let _ = client
                    .detach_role_policy()
                    .role_name(role_name)
                    .policy_arn(arn)
                    .send()
                    .await;
            }
        }
    }
    let _ = client.delete_role().role_name(role_name).send().await;
}

/// Best-effort cleanup of an IAM user (groups, inline policies, access keys, then user).
pub(crate) async fn nuke_user(client: &IamClient, user_name: &str) {
    if let Ok(groups) = client.list_groups_for_user().user_name(user_name).send().await {
        for g in groups.groups() {
            let _ = client
                .remove_user_from_group()
                .group_name(g.group_name())
                .user_name(user_name)
                .send()
                .await;
        }
    }
    if let Ok(pols) = client.list_user_policies().user_name(user_name).send().await {
        for p in pols.policy_names() {
            let _ = client
                .delete_user_policy()
                .user_name(user_name)
                .policy_name(p)
                .send()
                .await;
        }
    }
    if let Ok(keys) = client.list_access_keys().user_name(user_name).send().await {
        for k in keys.access_key_metadata() {
            if let Some(kid) = k.access_key_id() {
                let _ = client
                    .delete_access_key()
                    .user_name(user_name)
                    .access_key_id(kid)
                    .send()
                    .await;
            }
        }
    }
    let _ = client.delete_user().user_name(user_name).send().await;
}

/// Best-effort cleanup of an IAM group (members, inline policies, then group).
pub(crate) async fn nuke_group(client: &IamClient, group_name: &str) {
    if let Ok(grp) = client.get_group().group_name(group_name).send().await {
        for u in grp.users() {
            let _ = client
                .remove_user_from_group()
                .group_name(group_name)
                .user_name(u.user_name())
                .send()
                .await;
        }
    }
    if let Ok(pols) = client
        .list_group_policies()
        .group_name(group_name)
        .send()
        .await
    {
        for p in pols.policy_names() {
            let _ = client
                .delete_group_policy()
                .group_name(group_name)
                .policy_name(p)
                .send()
                .await;
        }
    }
    let _ = client.delete_group().group_name(group_name).send().await;
}
