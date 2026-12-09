//! S3 conditional headers & RFC 7232 ETag conformance tests dynamically
//! driven from the AWS Smithy 2.0 S3 model.

use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use aws_sdk_s3::Client as S3Client;

use s3_tests_rs::client::get_client;
use s3_tests_rs::error::extract_s3_error;
use s3_tests_rs::expect_s3_err;
use s3_tests_rs::fixtures::{get_new_bucket, TestGuard};
use s3_tests_rs::http::{zero_content_length, ResponseHeaderCapture};
use s3_tests_rs::smithy::get_conformance_models;

use super::{get_body_bytes, SENTINEL_BODY};

/// Invoke a Smithy-modeled `If-Match` operation and return `Ok(http_status)` or `Err(http_status)`.
async fn invoke_if_match(
    client: &S3Client,
    bucket: &str,
    key: &str,
    op_name: &str,
    if_match_value: &str,
) -> Result<u16, u16> {
    let capture = ResponseHeaderCapture::new();
    match op_name {
        "GetObject" => match client
            .get_object()
            .bucket(bucket)
            .key(key)
            .if_match(if_match_value)
            .customize()
            .interceptor(capture.clone())
            .send()
            .await
        {
            Ok(resp) => {
                let _ = get_body_bytes(resp).await;
                Ok(capture.status())
            }
            Err(e) => Err(extract_s3_error(&e).status),
        },
        "HeadObject" => match client
            .head_object()
            .bucket(bucket)
            .key(key)
            .if_match(if_match_value)
            .customize()
            .interceptor(capture.clone())
            .send()
            .await
        {
            Ok(_) => Ok(capture.status()),
            Err(e) => Err(extract_s3_error(&e).status),
        },
        "PutObject" => match client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from_static(b"updated"))
            .if_match(if_match_value)
            .customize()
            .interceptor(capture.clone())
            .send()
            .await
        {
            Ok(_) => Ok(capture.status()),
            Err(e) => Err(extract_s3_error(&e).status),
        },
        "DeleteObject" => match client
            .delete_object()
            .bucket(bucket)
            .key(key)
            .if_match(if_match_value)
            .customize()
            .interceptor(capture.clone())
            .send()
            .await
        {
            Ok(_) => Ok(capture.status()),
            Err(e) => Err(extract_s3_error(&e).status),
        },
        "CopyObject" => {
            let src_key = format!("{key}-src");
            client
                .put_object()
                .bucket(bucket)
                .key(&src_key)
                .body(ByteStream::from_static(b"copied"))
                .send()
                .await
                .unwrap();
            let val = if_match_value.to_string();
            match client
                .copy_object()
                .bucket(bucket)
                .key(key)
                .copy_source(format!("{bucket}/{src_key}"))
                .customize()
                .mutate_request(move |req| {
                    req.headers_mut().insert("if-match", val.clone());
                })
                .interceptor(capture.clone())
                .send()
                .await
            {
                Ok(_) => Ok(capture.status()),
                Err(e) => Err(extract_s3_error(&e).status),
            }
        }
        "CompleteMultipartUpload" => {
            let uid = client
                .create_multipart_upload()
                .bucket(bucket)
                .key(key)
                .send()
                .await
                .unwrap()
                .upload_id()
                .unwrap()
                .to_string();
            let part_etag = client
                .upload_part()
                .bucket(bucket)
                .key(key)
                .upload_id(&uid)
                .part_number(1)
                .body(ByteStream::from_static(b"mp-body"))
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
            match client
                .complete_multipart_upload()
                .bucket(bucket)
                .key(key)
                .upload_id(&uid)
                .multipart_upload(completed)
                .if_match(if_match_value)
                .customize()
                .interceptor(capture.clone())
                .send()
                .await
            {
                Ok(_) => Ok(capture.status()),
                Err(e) => {
                    let _ = client
                        .abort_multipart_upload()
                        .bucket(bucket)
                        .key(key)
                        .upload_id(&uid)
                        .send()
                        .await;
                    Err(extract_s3_error(&e).status)
                }
            }
        }
        other => panic!("Unsupported op_name: {other}"),
    }
}

/// Invoke a Smithy-modeled `If-None-Match` operation and return `Ok(http_status)` or `Err(http_status)`.
async fn invoke_if_none_match(
    client: &S3Client,
    bucket: &str,
    key: &str,
    op_name: &str,
    if_none_match_value: &str,
) -> Result<u16, u16> {
    let capture = ResponseHeaderCapture::new();
    match op_name {
        "GetObject" => match client
            .get_object()
            .bucket(bucket)
            .key(key)
            .if_none_match(if_none_match_value)
            .customize()
            .interceptor(capture.clone())
            .send()
            .await
        {
            Ok(resp) => {
                let _ = get_body_bytes(resp).await;
                Ok(capture.status())
            }
            Err(e) => Err(extract_s3_error(&e).status),
        },
        "HeadObject" => match client
            .head_object()
            .bucket(bucket)
            .key(key)
            .if_none_match(if_none_match_value)
            .customize()
            .interceptor(capture.clone())
            .send()
            .await
        {
            Ok(_) => Ok(capture.status()),
            Err(e) => Err(extract_s3_error(&e).status),
        },
        "PutObject" => match client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from_static(b"updated"))
            .if_none_match(if_none_match_value)
            .customize()
            .interceptor(capture.clone())
            .send()
            .await
        {
            Ok(_) => Ok(capture.status()),
            Err(e) => Err(extract_s3_error(&e).status),
        },
        "CopyObject" => {
            let src_key = format!("{key}-src");
            client
                .put_object()
                .bucket(bucket)
                .key(&src_key)
                .body(ByteStream::from_static(b"copied"))
                .send()
                .await
                .unwrap();
            let val = if_none_match_value.to_string();
            match client
                .copy_object()
                .bucket(bucket)
                .key(key)
                .copy_source(format!("{bucket}/{src_key}"))
                .customize()
                .mutate_request(move |req| {
                    req.headers_mut().insert("if-none-match", val.clone());
                })
                .interceptor(capture.clone())
                .send()
                .await
            {
                Ok(_) => Ok(capture.status()),
                Err(e) => Err(extract_s3_error(&e).status),
            }
        }
        "CompleteMultipartUpload" => {
            let uid = client
                .create_multipart_upload()
                .bucket(bucket)
                .key(key)
                .send()
                .await
                .unwrap()
                .upload_id()
                .unwrap()
                .to_string();
            let part_etag = client
                .upload_part()
                .bucket(bucket)
                .key(key)
                .upload_id(&uid)
                .part_number(1)
                .body(ByteStream::from_static(b"mp-body"))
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
            match client
                .complete_multipart_upload()
                .bucket(bucket)
                .key(key)
                .upload_id(&uid)
                .multipart_upload(completed)
                .if_none_match(if_none_match_value)
                .customize()
                .interceptor(capture.clone())
                .send()
                .await
            {
                Ok(_) => Ok(capture.status()),
                Err(e) => {
                    let _ = client
                        .abort_multipart_upload()
                        .bucket(bucket)
                        .key(key)
                        .upload_id(&uid)
                        .send()
                        .await;
                    Err(extract_s3_error(&e).status)
                }
            }
        }
        other => panic!("Unsupported op_name: {other}"),
    }
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/80924"
)]
async fn test_smithy_s3_if_match_whole_etag_exact_and_suffix() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let supported = [
        "GetObject",
        "HeadObject",
        "PutObject",
        "CopyObject",
        "DeleteObject",
        "CompleteMultipartUpload",
    ];
    let ops: Vec<_> = models
        .s3_conditional_operations(Some("If-Match"))
        .into_iter()
        .filter(|op| supported.contains(&op.name.as_str()))
        .collect();
    assert!(!ops.is_empty(), "expected Smithy If-Match operations");

    let client = get_client();
    let mut failures = Vec::new();

    for op in ops {
        let op_name = op.name.as_str();
        let bucket = get_new_bucket(Some(&client)).await;
        let key = "etag-target";

        let quoted_etag = client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(ByteStream::from_static(SENTINEL_BODY))
            .send()
            .await
            .unwrap()
            .e_tag()
            .unwrap()
            .to_string();
        let raw_etag = quoted_etag.trim_matches('"');

        // 1. Quoted ETag with trailing suffix must NOT match (must return 412)
        match invoke_if_match(&client, &bucket, key, op_name, &format!("\"{raw_etag}x\"")).await {
            Err(412) => {
                let actual = get_body_bytes(
                    client
                        .get_object()
                        .bucket(&bucket)
                        .key(key)
                        .send()
                        .await
                        .unwrap(),
                )
                .await;
                if actual != SENTINEL_BODY {
                    failures.push(format!("{op_name}: quoted suffix mutated object"));
                }
            }
            other => {
                failures.push(format!(
                    "{op_name} with quoted suffix If-Match returned {other:?}, expected Err(412)"
                ));
                // Restore sentinel in case a write/delete succeeded erroneously
                let _ = client
                    .put_object()
                    .bucket(&bucket)
                    .key(key)
                    .body(ByteStream::from_static(SENTINEL_BODY))
                    .send()
                    .await;
            }
        }

        // 2. Unquoted ETag with trailing suffix must NOT match (must return 412)
        match invoke_if_match(&client, &bucket, key, op_name, &format!("{raw_etag}x")).await {
            Err(412) => {
                let actual = get_body_bytes(
                    client
                        .get_object()
                        .bucket(&bucket)
                        .key(key)
                        .send()
                        .await
                        .unwrap(),
                )
                .await;
                if actual != SENTINEL_BODY {
                    failures.push(format!("{op_name}: unquoted suffix mutated object"));
                }
            }
            other => {
                failures.push(format!(
                    "{op_name} with unquoted suffix If-Match returned {other:?}, expected Err(412)"
                ));
                let _ = client
                    .put_object()
                    .bucket(&bucket)
                    .key(key)
                    .body(ByteStream::from_static(SENTINEL_BODY))
                    .send()
                    .await;
            }
        }

        // 3. Exact quoted ETag must match and succeed (2xx)
        match invoke_if_match(&client, &bucket, key, op_name, &quoted_etag).await {
            Ok(status) if (200..300).contains(&status) => {}
            other => {
                failures.push(format!(
                    "{op_name} rejected exact quoted If-Match={quoted_etag}: {other:?}"
                ));
            }
        }
    }

    assert!(
        failures.is_empty(),
        "{} If-Match conformance check(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/80924"
)]
async fn test_smithy_s3_get_if_match_etag_list_and_weak() {
    let _guard = TestGuard::setup();
    let client = get_client();
    let bucket = get_new_bucket(Some(&client)).await;
    let key = "etag-rfc7232";

    let quoted_etag = client
        .put_object()
        .bucket(&bucket)
        .key(key)
        .body(ByteStream::from_static(SENTINEL_BODY))
        .send()
        .await
        .unwrap()
        .e_tag()
        .unwrap()
        .to_string();
    let raw_etag = quoted_etag.trim_matches('"');

    // Comma-separated list where the matching ETag is NOT first must match
    let etag_list = format!("\"00000000000000000000000000000000\", {quoted_etag}");
    let resp = client
        .get_object()
        .bucket(&bucket)
        .key(key)
        .if_match(&etag_list)
        .send()
        .await
        .unwrap();
    assert_eq!(get_body_bytes(resp).await, SENTINEL_BODY);

    // If-None-Match with a list containing the object's ETag second must return 304
    let err = expect_s3_err!(
        client
            .get_object()
            .bucket(&bucket)
            .key(key)
            .if_none_match(&etag_list)
            .send()
            .await
    );
    assert_eq!(err.status, 304);

    // If-None-Match with suffix must NOT match (must return 200)
    let resp = client
        .get_object()
        .bucket(&bucket)
        .key(key)
        .if_none_match(format!("\"{raw_etag}x\""))
        .send()
        .await
        .unwrap();
    assert_eq!(get_body_bytes(resp).await, SENTINEL_BODY);

    // If-None-Match uses weak comparison per RFC 7232 -> W/"<etag>" matches -> 304
    let err = expect_s3_err!(
        client
            .get_object()
            .bucket(&bucket)
            .key(key)
            .if_none_match(format!("W/{quoted_etag}"))
            .send()
            .await
    );
    assert_eq!(err.status, 304);
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/80922"
)]
async fn test_smithy_s3_conditional_delete_missing_object_404() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    assert!(
        models.operations("s3")["DeleteObject"]
            .conditional_headers()
            .iter()
            .any(|h| h == "If-Match"),
        "expected If-Match in DeleteObject conditional headers"
    );

    let client = get_client();
    let bucket = get_new_bucket(Some(&client)).await;
    let key = "missing-lease";

    let etag = client
        .put_object()
        .bucket(&bucket)
        .key(key)
        .body(ByteStream::from_static(b"holder"))
        .send()
        .await
        .unwrap()
        .e_tag()
        .unwrap()
        .to_string();
    client
        .delete_object()
        .bucket(&bucket)
        .key(key)
        .send()
        .await
        .unwrap();

    for hdr in [etag.as_str(), "*"] {
        let err = expect_s3_err!(
            client
                .delete_object()
                .bucket(&bucket)
                .key(key)
                .if_match(hdr)
                .send()
                .await
        );
        assert_eq!(
            err.status, 404,
            "DeleteObject(IfMatch={hdr:?}) on missing key answered HTTP {}, expected 404",
            err.status
        );
    }
}

#[tokio::test]
async fn test_smithy_s3_if_none_match_star_on_existing() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let supported = [
        "GetObject",
        "HeadObject",
        "PutObject",
        "CopyObject",
        "CompleteMultipartUpload",
    ];
    let ops: Vec<_> = models
        .s3_conditional_operations(Some("If-None-Match"))
        .into_iter()
        .filter(|op| supported.contains(&op.name.as_str()))
        .collect();
    assert!(!ops.is_empty(), "expected Smithy If-None-Match operations");

    let client = get_client();
    let mut failures = Vec::new();

    for op in ops {
        let op_name = op.name.as_str();
        let bucket = get_new_bucket(Some(&client)).await;
        let key = "inm-target";
        client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(ByteStream::from_static(SENTINEL_BODY))
            .send()
            .await
            .unwrap();

        let expected = if matches!(op_name, "GetObject" | "HeadObject") {
            304
        } else {
            412
        };

        match invoke_if_none_match(&client, &bucket, key, op_name, "*").await {
            Err(status) if status == expected => {}
            other => {
                failures.push(format!(
                    "{op_name}(If-None-Match: *) on existing object answered {other:?}, expected Err({expected})"
                ));
            }
        }
        let actual = get_body_bytes(
            client
                .get_object()
                .bucket(&bucket)
                .key(key)
                .send()
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(actual, SENTINEL_BODY);
    }

    assert!(
        failures.is_empty(),
        "{} If-None-Match: * check(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/80924 https://tracker.ceph.com/issues/82230"
)]
async fn test_smithy_s3_copy_source_if_match_and_none_match() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let supported = ["CopyObject", "UploadPartCopy"];
    let ops: Vec<_> = models
        .s3_conditional_operations(Some("x-amz-copy-source-if-match"))
        .into_iter()
        .filter(|op| supported.contains(&op.name.as_str()))
        .collect();
    assert!(!ops.is_empty(), "expected Smithy copy-source conditional operations");

    let client = get_client();
    let mut failures = Vec::new();

    for op in ops {
        let op_name = op.name.as_str();
        let bucket = get_new_bucket(Some(&client)).await;
        let src_key = "copy-cond-src";
        let dst_key = "copy-cond-dst";

        let quoted_etag = client
            .put_object()
            .bucket(&bucket)
            .key(src_key)
            .body(ByteStream::from_static(SENTINEL_BODY))
            .send()
            .await
            .unwrap()
            .e_tag()
            .unwrap()
            .to_string();
        let raw_etag = quoted_etag.trim_matches('"');
        let suffix_etag = format!("\"{raw_etag}x\"");

        async fn run_copy(
            client: &S3Client,
            op_name: &str,
            bucket: &str,
            src_key: &str,
            dst_key: &str,
            if_match: Option<&str>,
            if_none_match: Option<&str>,
        ) -> Result<u16, u16> {
            let capture = ResponseHeaderCapture::new();
            let copy_source = format!("{bucket}/{src_key}");
            if op_name == "CopyObject" {
                let mut req = client
                    .copy_object()
                    .bucket(bucket)
                    .key(dst_key)
                    .copy_source(&copy_source);
                if let Some(v) = if_match {
                    req = req.copy_source_if_match(v);
                }
                if let Some(v) = if_none_match {
                    req = req.copy_source_if_none_match(v);
                }
                match req.customize().interceptor(capture.clone()).send().await {
                    Ok(_) => Ok(capture.status()),
                    Err(e) => Err(extract_s3_error(&e).status),
                }
            } else {
                let uid = client
                    .create_multipart_upload()
                    .bucket(bucket)
                    .key(dst_key)
                    .send()
                    .await
                    .unwrap()
                    .upload_id()
                    .unwrap()
                    .to_string();
                let mut req = client
                    .upload_part_copy()
                    .bucket(bucket)
                    .key(dst_key)
                    .upload_id(&uid)
                    .part_number(1)
                    .copy_source(&copy_source);
                if let Some(v) = if_match {
                    req = req.copy_source_if_match(v);
                }
                if let Some(v) = if_none_match {
                    req = req.copy_source_if_none_match(v);
                }
                let res = req
                    .customize()
                    .mutate_request(zero_content_length)
                    .interceptor(capture.clone())
                    .send()
                    .await;
                let _ = client
                    .abort_multipart_upload()
                    .bucket(bucket)
                    .key(dst_key)
                    .upload_id(&uid)
                    .send()
                    .await;
                match res {
                    Ok(_) => Ok(capture.status()),
                    Err(e) => Err(extract_s3_error(&e).status),
                }
            }
        }

        // 1. CopySourceIfMatch with suffix ETag must NOT match -> 412
        match run_copy(&client, op_name, &bucket, src_key, dst_key, Some(&suffix_etag), None).await {
            Err(412) => {}
            other => failures.push(format!(
                "{op_name}(CopySourceIfMatch={suffix_etag}) returned {other:?}, expected Err(412)"
            )),
        }

        // 2. CopySourceIfNoneMatch with suffix ETag must NOT match -> succeeds (200)
        match run_copy(&client, op_name, &bucket, src_key, dst_key, None, Some(&suffix_etag)).await {
            Ok(200) => {}
            other => failures.push(format!(
                "{op_name}(CopySourceIfNoneMatch={suffix_etag}) returned {other:?}, expected Ok(200)"
            )),
        }

        // 3. CopySourceIfNoneMatch with exact ETag on PUT must return 412 (not 304)
        match run_copy(&client, op_name, &bucket, src_key, dst_key, None, Some(&quoted_etag)).await {
            Err(412) => {}
            other => failures.push(format!(
                "{op_name}(CopySourceIfNoneMatch={quoted_etag}) returned {other:?}, expected Err(412)"
            )),
        }
    }

    assert!(
        failures.is_empty(),
        "{} CopySource conditional check(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
