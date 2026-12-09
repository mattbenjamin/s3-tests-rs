//! STS error-surface conformance tests driven from the AWS Smithy 2.0 STS model.

use serde_json::json;

use s3_tests_rs::client::{get_iam_root_client, get_sts_client};
use s3_tests_rs::config::get_config;
use s3_tests_rs::fixtures::TestGuard;
use s3_tests_rs::smithy::get_conformance_models;

use super::{assert_query_error_modeled, make_iam_name, nuke_role};

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/81352"
)]
async fn test_smithy_sts_assume_role_missing_role_error_modeled() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    assert!(
        !models
            .allowed_query_errors("sts", "AssumeRole", true)
            .contains_key("NoSuchEntity"),
        "expected NoSuchEntity to be absent from sts.AssumeRole Smithy errors"
    );

    let sts = get_sts_client();
    let missing_arn = "arn:aws:iam:::role/smithy-nonexistent-role";

    let err = sts
        .assume_role()
        .role_arn(missing_arn)
        .role_session_name("smithy-conformance")
        .send()
        .await
        .expect_err("AssumeRole on missing role must fail");

    let info = assert_query_error_modeled(&models, "sts", "AssumeRole", &err);
    assert_eq!(
        (info.status, info.error_code.as_str()),
        (403, "AccessDenied"),
        "sts.AssumeRole on missing role returned ({}, {:?}), expected (403, 'AccessDenied')",
        info.status,
        info.error_code
    );
}

#[tokio::test]
async fn test_smithy_sts_assume_role_malformed_policy_error() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let iam_client = get_iam_root_client();
    let cfg = get_config();
    let path = &cfg.iam_path_prefix;
    let role_name = make_iam_name("smithy-sts-");

    let trust = json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": "*"},
            "Action": ["sts:AssumeRole"]
        }]
    })
    .to_string();

    let result = async {
        let role_arn = iam_client
            .create_role()
            .path(path)
            .role_name(&role_name)
            .assume_role_policy_document(&trust)
            .send()
            .await
            .unwrap()
            .role()
            .unwrap()
            .arn()
            .to_string();

        let sts = get_sts_client();
        let err = sts
            .assume_role()
            .role_arn(&role_arn)
            .role_session_name("smithy-bad-policy")
            .policy("not-valid-json")
            .send()
            .await
            .expect_err("AssumeRole with malformed policy must fail");

        let info = assert_query_error_modeled(&models, "sts", "AssumeRole", &err);
        assert_eq!(
            (info.status, info.error_code.as_str()),
            (400, "MalformedPolicyDocument")
        );
    };

    let outcome = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
    nuke_role(&iam_client, &role_name).await;
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
}

#[tokio::test]
async fn test_smithy_sts_invalid_duration_errors_modeled() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let sts = get_sts_client();

    let err = sts
        .get_session_token()
        .duration_seconds(10) // below AWS minimum of 900s
        .send()
        .await
        .expect_err("GetSessionToken with DurationSeconds=10 must fail");

    assert_query_error_modeled(&models, "sts", "GetSessionToken", &err);
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/84195"
)]
async fn test_smithy_sts_assume_role_malformed_arn_error_modeled() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let sts = get_sts_client();

    let err = sts
        .assume_role()
        .role_arn("not-a-valid-arn")
        .role_session_name("smithy-bad-arn")
        .send()
        .await
        .expect_err("AssumeRole with malformed ARN must fail");

    assert_query_error_modeled(&models, "sts", "AssumeRole", &err);
}
