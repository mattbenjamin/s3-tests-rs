//! S3 modeled error-code & HTTP status conformance tests driven from Smithy.

use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};

use s3_tests_rs::client::get_client;
use s3_tests_rs::expect_s3_err;
use s3_tests_rs::fixtures::{get_new_bucket, get_new_bucket_name, TestGuard};
use s3_tests_rs::http::ResponseHeaderCapture;
use s3_tests_rs::smithy::get_conformance_models;

use super::{get_body_bytes, SENTINEL_BODY};

#[tokio::test]
async fn test_smithy_s3_modeled_errors() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let s3_ops = models.operations("s3");
    let client = get_client();
    let bucket = get_new_bucket(Some(&client)).await;

    // GetObject on missing key -> NoSuchKey (404)
    let err = expect_s3_err!(
        client
            .get_object()
            .bucket(&bucket)
            .key("does-not-exist")
            .send()
            .await
    );
    assert!(s3_ops["GetObject"].errors.contains_key(&err.error_code));
    assert_eq!(err.error_code, "NoSuchKey");
    assert_eq!(err.status, 404);

    // AbortMultipartUpload on nonexistent upload -> NoSuchUpload (404)
    let err = expect_s3_err!(
        client
            .abort_multipart_upload()
            .bucket(&bucket)
            .key("does-not-exist")
            .upload_id("no-such-upload")
            .send()
            .await
    );
    assert!(s3_ops["AbortMultipartUpload"]
        .errors
        .contains_key(&err.error_code));
    assert_eq!(err.error_code, "NoSuchUpload");
    assert_eq!(err.status, 404);

    // HeadObject on missing key -> 404
    let err = expect_s3_err!(
        client
            .head_object()
            .bucket(&bucket)
            .key("does-not-exist")
            .send()
            .await
    );
    assert_eq!(err.status, 404);

    // GetObject on missing bucket -> NoSuchBucket (404)
    let missing_bucket = get_new_bucket_name();
    let err = expect_s3_err!(
        client
            .get_object()
            .bucket(&missing_bucket)
            .key("k")
            .send()
            .await
    );
    assert_eq!(err.error_code, "NoSuchBucket");
    assert_eq!(err.status, 404);
}

#[tokio::test]
async fn test_smithy_s3_success_http_status_codes() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let s3_ops = models.operations("s3");
    let client = get_client();
    let bucket = get_new_bucket_name();

    let cap = ResponseHeaderCapture::new();
    client
        .create_bucket()
        .bucket(&bucket)
        .customize()
        .interceptor(cap.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(Some(cap.status()), s3_ops["CreateBucket"].http_code);

    client
        .head_bucket()
        .bucket(&bucket)
        .customize()
        .interceptor(cap.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(Some(cap.status()), s3_ops["HeadBucket"].http_code);

    client
        .put_object()
        .bucket(&bucket)
        .key("k")
        .body(ByteStream::from_static(SENTINEL_BODY))
        .customize()
        .interceptor(cap.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(Some(cap.status()), s3_ops["PutObject"].http_code);

    client
        .head_object()
        .bucket(&bucket)
        .key("k")
        .customize()
        .interceptor(cap.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(Some(cap.status()), s3_ops["HeadObject"].http_code);

    let get_resp = client
        .get_object()
        .bucket(&bucket)
        .key("k")
        .customize()
        .interceptor(cap.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(Some(cap.status()), s3_ops["GetObject"].http_code);
    let _ = get_body_bytes(get_resp).await;

    let uid = client
        .create_multipart_upload()
        .bucket(&bucket)
        .key("mp")
        .send()
        .await
        .unwrap()
        .upload_id()
        .unwrap()
        .to_string();
    let part_etag = client
        .upload_part()
        .bucket(&bucket)
        .key("mp")
        .upload_id(&uid)
        .part_number(1)
        .body(ByteStream::from_static(b"mp-part"))
        .send()
        .await
        .unwrap()
        .e_tag()
        .unwrap_or_default()
        .to_string();
    let completed = CompletedMultipartUpload::builder()
        .parts(
            CompletedPart::builder()
                .part_number(1)
                .e_tag(part_etag)
                .build(),
        )
        .build();
    client
        .complete_multipart_upload()
        .bucket(&bucket)
        .key("mp")
        .upload_id(&uid)
        .multipart_upload(completed)
        .customize()
        .interceptor(cap.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(
        Some(cap.status()),
        s3_ops["CompleteMultipartUpload"].http_code
    );

    let uid2 = client
        .create_multipart_upload()
        .bucket(&bucket)
        .key("mp2")
        .send()
        .await
        .unwrap()
        .upload_id()
        .unwrap()
        .to_string();
    client
        .abort_multipart_upload()
        .bucket(&bucket)
        .key("mp2")
        .upload_id(&uid2)
        .customize()
        .interceptor(cap.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(
        Some(cap.status()),
        s3_ops["AbortMultipartUpload"].http_code
    );

    for k in ["k", "mp"] {
        client
            .delete_object()
            .bucket(&bucket)
            .key(k)
            .customize()
            .interceptor(cap.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(Some(cap.status()), s3_ops["DeleteObject"].http_code);
    }

    client
        .delete_bucket()
        .bucket(&bucket)
        .customize()
        .interceptor(cap.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(Some(cap.status()), s3_ops["DeleteBucket"].http_code);
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/83845"
)]
async fn test_smithy_s3_list_parts_bad_upload_id_no_such_upload() {
    let _guard = TestGuard::setup();
    let client = get_client();
    let bucket = get_new_bucket(Some(&client)).await;

    let err = expect_s3_err!(
        client
            .list_parts()
            .bucket(&bucket)
            .key("mp")
            .upload_id("no-such-upload")
            .send()
            .await
    );
    assert_eq!(
        (err.status, err.error_code.as_str()),
        (404, "NoSuchUpload"),
        "ListParts(UploadId='no-such-upload') returned ({}, {:?}), expected (404, 'NoSuchUpload')",
        err.status,
        err.error_code
    );
}
