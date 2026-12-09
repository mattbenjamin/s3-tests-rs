//! S3 bucket & object sub-resource dispatch safety tests dynamically driven
//! from the AWS Smithy 2.0 S3 model.

use aws_sdk_s3::primitives::ByteStream;

use s3_tests_rs::client::get_client;
use s3_tests_rs::fixtures::{get_new_bucket, get_new_bucket_name, TestGuard};
use s3_tests_rs::http::form_urlencode;
use s3_tests_rs::smithy::{build_subresource_query, get_conformance_models};

use super::{get_body_bytes, send_signed_s3_request, PROBE_XML, SENTINEL_BODY, SENTINEL_KEY};

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/80921"
)]
async fn test_smithy_s3_bucket_delete_subresource_keeps_bucket() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let client = get_client();
    let ops = models.s3_subresource_operations("bucket", Some("DELETE"));
    assert!(!ops.is_empty(), "expected modeled S3 bucket DELETE sub-resources");

    let mut failures = Vec::new();
    for op in ops {
        let bucket = get_new_bucket(Some(&client)).await;
        let query = build_subresource_query(op);

        let resp = send_signed_s3_request(
            reqwest::Method::DELETE,
            &bucket,
            None,
            &query,
            b"",
            &[],
        )
        .await;

        // Regardless of whether the sub-resource is implemented (204/404) or
        // unimplemented (405/501), the bucket itself must still exist.
        if let Err(err) = client.head_bucket().bucket(&bucket).send().await {
            failures.push(format!(
                "{} (DELETE /{bucket}?{query}) deleted the bucket! HTTP {}, HeadBucket failed: {err:?}",
                op.name, resp.status
            ));
        } else {
            let _ = client.delete_bucket().bucket(&bucket).send().await;
        }
    }

    assert!(
        failures.is_empty(),
        "{} bucket DELETE sub-resource(s) fell through to DeleteBucket:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/80921 https://tracker.ceph.com/issues/84193"
)]
async fn test_smithy_s3_bucket_put_subresource_not_create_bucket() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let client = get_client();
    let ops = models.s3_subresource_operations("bucket", Some("PUT"));
    assert!(!ops.is_empty(), "expected modeled S3 bucket PUT sub-resources");

    let mut failures = Vec::new();
    for op in ops {
        let bucket = get_new_bucket_name();
        let query = build_subresource_query(op);

        let resp = send_signed_s3_request(
            reqwest::Method::PUT,
            &bucket,
            None,
            &query,
            b"",
            &[],
        )
        .await;

        if client.head_bucket().bucket(&bucket).send().await.is_ok() {
            let _ = client.delete_bucket().bucket(&bucket).send().await;
            failures.push(format!(
                "{} (PUT /{bucket}?{query}) fell through to CreateBucket and created nonexistent bucket {bucket:?} (HTTP {})",
                op.name, resp.status
            ));
        }
    }

    assert!(
        failures.is_empty(),
        "{} bucket PUT sub-resource(s) fell through to CreateBucket:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/80921 https://tracker.ceph.com/issues/84193"
)]
async fn test_smithy_s3_bucket_get_subresource_not_list_objects() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let client = get_client();

    // Exclude legitimate object-listing sub-resources that return ListBucketResult
    let listing_subresources = ["list-type=2", "versions", "uploads"];
    let ops: Vec<_> = models
        .s3_subresource_operations("bucket", Some("GET"))
        .into_iter()
        .filter(|op| {
            !op.subresources()
                .iter()
                .any(|s| listing_subresources.contains(&s.as_str()))
        })
        .collect();
    assert!(!ops.is_empty(), "expected modeled non-listing S3 bucket GET sub-resources");

    let bucket = get_new_bucket(Some(&client)).await;
    client
        .put_object()
        .bucket(&bucket)
        .key(SENTINEL_KEY)
        .body(ByteStream::from_static(SENTINEL_BODY))
        .send()
        .await
        .unwrap();

    let mut failures = Vec::new();
    for op in ops {
        let query = build_subresource_query(op);
        let resp = send_signed_s3_request(
            reqwest::Method::GET,
            &bucket,
            None,
            &query,
            b"",
            &[],
        )
        .await;

        if resp.status == 200
            && resp.body.contains("<ListBucketResult")
            && resp.body.contains(SENTINEL_KEY)
        {
            failures.push(format!(
                "{} (GET /{bucket}?{query}) fell through to ListObjects and returned ListBucketResult containing {SENTINEL_KEY:?}",
                op.name
            ));
        }
    }

    assert!(
        failures.is_empty(),
        "{} bucket GET sub-resource(s) fell through to ListObjects:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
async fn test_smithy_s3_bucket_post_subresource_keeps_objects() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let client = get_client();

    // Exclude Multi-Object Delete (?delete) which is intentionally destructive
    let ops: Vec<_> = models
        .s3_subresource_operations("bucket", Some("POST"))
        .into_iter()
        .filter(|op| !op.subresources().iter().any(|s| s == "delete"))
        .collect();
    assert!(!ops.is_empty(), "expected modeled non-delete S3 bucket POST sub-resources");

    let bucket = get_new_bucket(Some(&client)).await;
    client
        .put_object()
        .bucket(&bucket)
        .key(SENTINEL_KEY)
        .body(ByteStream::from_static(SENTINEL_BODY))
        .send()
        .await
        .unwrap();

    let mut failures = Vec::new();
    for op in ops {
        let query = build_subresource_query(op);
        let resp = send_signed_s3_request(
            reqwest::Method::POST,
            &bucket,
            None,
            &query,
            PROBE_XML,
            &[("content-type", "application/xml")],
        )
        .await;

        if resp.status == 200 {
            failures.push(format!(
                "{} (POST /{bucket}?{query}) accepted bogus XML with HTTP 200",
                op.name
            ));
        }
        let obj = client
            .get_object()
            .bucket(&bucket)
            .key(SENTINEL_KEY)
            .send()
            .await
            .unwrap();
        assert_eq!(get_body_bytes(obj).await, SENTINEL_BODY);
    }

    assert!(
        failures.is_empty(),
        "{} bucket POST sub-resource(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/80921"
)]
async fn test_smithy_s3_object_delete_subresource_keeps_object() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let client = get_client();
    let ops = models.s3_subresource_operations("object", Some("DELETE"));
    assert!(!ops.is_empty(), "expected modeled S3 object DELETE sub-resources");

    let mut failures = Vec::new();
    for op in ops {
        let bucket = get_new_bucket(Some(&client)).await;
        client
            .put_object()
            .bucket(&bucket)
            .key(SENTINEL_KEY)
            .body(ByteStream::from_static(SENTINEL_BODY))
            .send()
            .await
            .unwrap();
        let query = build_subresource_query(op);

        let resp = send_signed_s3_request(
            reqwest::Method::DELETE,
            &bucket,
            Some(SENTINEL_KEY),
            &query,
            b"",
            &[],
        )
        .await;

        match client
            .get_object()
            .bucket(&bucket)
            .key(SENTINEL_KEY)
            .send()
            .await
        {
            Ok(obj) => {
                let actual = get_body_bytes(obj).await;
                if actual != SENTINEL_BODY {
                    failures.push(format!(
                        "{} (DELETE /{bucket}/{SENTINEL_KEY}?{query}) corrupted object data",
                        op.name
                    ));
                }
            }
            Err(err) => {
                failures.push(format!(
                    "{} (DELETE /{bucket}/{SENTINEL_KEY}?{query}) deleted the object! HTTP {}, GetObject failed: {err:?}",
                    op.name, resp.status
                ));
            }
        }
        let _ = client
            .delete_object()
            .bucket(&bucket)
            .key(SENTINEL_KEY)
            .send()
            .await;
        let _ = client.delete_bucket().bucket(&bucket).send().await;
    }

    assert!(
        failures.is_empty(),
        "{} object DELETE sub-resource(s) fell through to DeleteObject:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/80921"
)]
async fn test_smithy_s3_object_put_subresource_keeps_data() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let client = get_client();
    let ops = models.s3_subresource_operations("object", Some("PUT"));
    assert!(!ops.is_empty(), "expected modeled S3 object PUT sub-resources");

    let mut failures = Vec::new();
    for op in ops {
        let bucket = get_new_bucket(Some(&client)).await;
        client
            .put_object()
            .bucket(&bucket)
            .key(SENTINEL_KEY)
            .body(ByteStream::from_static(SENTINEL_BODY))
            .send()
            .await
            .unwrap();
        let query = build_subresource_query(op);

        let resp = send_signed_s3_request(
            reqwest::Method::PUT,
            &bucket,
            Some(SENTINEL_KEY),
            &query,
            PROBE_XML,
            &[("content-type", "application/xml")],
        )
        .await;

        let actual = get_body_bytes(
            client
                .get_object()
                .bucket(&bucket)
                .key(SENTINEL_KEY)
                .send()
                .await
                .unwrap(),
        )
        .await;
        if actual != SENTINEL_BODY {
            failures.push(format!(
                "{} (PUT /{bucket}/{SENTINEL_KEY}?{query}, HTTP {}) overwrote object data with {:?}",
                op.name,
                resp.status,
                String::from_utf8_lossy(&actual)
            ));
        }
        let _ = client
            .delete_object()
            .bucket(&bucket)
            .key(SENTINEL_KEY)
            .send()
            .await;
        let _ = client.delete_bucket().bucket(&bucket).send().await;
    }

    assert!(
        failures.is_empty(),
        "{} object PUT sub-resource(s) fell through to PutObject:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/80921"
)]
async fn test_smithy_s3_object_get_subresource_not_get_object() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let client = get_client();
    let ops = models.s3_subresource_operations("object", Some("GET"));
    assert!(!ops.is_empty(), "expected modeled S3 object GET sub-resources");

    let bucket = get_new_bucket(Some(&client)).await;
    client
        .put_object()
        .bucket(&bucket)
        .key(SENTINEL_KEY)
        .body(ByteStream::from_static(SENTINEL_BODY))
        .send()
        .await
        .unwrap();

    let mut failures = Vec::new();
    for op in ops {
        let query = build_subresource_query(op);
        let resp = send_signed_s3_request(
            reqwest::Method::GET,
            &bucket,
            Some(SENTINEL_KEY),
            &query,
            b"",
            &[],
        )
        .await;

        if resp.status == 200 && resp.body.as_bytes() == SENTINEL_BODY {
            failures.push(format!(
                "{} (GET /{bucket}/{SENTINEL_KEY}?{query}) fell through to GetObject and returned the raw object payload",
                op.name
            ));
        }
    }

    assert!(
        failures.is_empty(),
        "{} object GET sub-resource(s) fell through to GetObject:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[tokio::test]
async fn test_smithy_s3_object_post_subresource_keeps_data() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let client = get_client();
    let ops = models.s3_subresource_operations("object", Some("POST"));
    assert!(!ops.is_empty(), "expected modeled S3 object POST sub-resources");

    let bucket = get_new_bucket(Some(&client)).await;
    client
        .put_object()
        .bucket(&bucket)
        .key(SENTINEL_KEY)
        .body(ByteStream::from_static(SENTINEL_BODY))
        .send()
        .await
        .unwrap();

    for op in ops {
        let query = build_subresource_query(op);
        let _ = send_signed_s3_request(
            reqwest::Method::POST,
            &bucket,
            Some(SENTINEL_KEY),
            &query,
            PROBE_XML,
            &[("content-type", "application/xml")],
        )
        .await;

        let actual = get_body_bytes(
            client
                .get_object()
                .bucket(&bucket)
                .key(SENTINEL_KEY)
                .send()
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(
            actual, SENTINEL_BODY,
            "{} (POST /{bucket}/{SENTINEL_KEY}?{query}) corrupted sentinel object",
            op.name
        );
    }
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/84194 https://tracker.ceph.com/issues/83897"
)]
async fn test_smithy_s3_get_part_active_upload_not_list_parts() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    if !models.operations("s3").contains_key("GetPart") {
        eprintln!("GetPart not present in active Smithy model; skipping");
        return;
    }

    let client = get_client();
    let bucket = get_new_bucket(Some(&client)).await;
    let key = "getpart-target";
    let part_payload = b"getpart-conformance-payload";

    let uid = client
        .create_multipart_upload()
        .bucket(&bucket)
        .key(key)
        .send()
        .await
        .unwrap()
        .upload_id()
        .unwrap()
        .to_string();

    client
        .upload_part()
        .bucket(&bucket)
        .key(key)
        .upload_id(&uid)
        .part_number(1)
        .body(ByteStream::from_static(part_payload))
        .send()
        .await
        .unwrap();

    let query = format!("part&{}", form_urlencode(&[("uploadId", &uid), ("partNumber", "1")]));
    let resp = send_signed_s3_request(
        reqwest::Method::GET,
        &bucket,
        Some(key),
        &query,
        b"",
        &[],
    )
    .await;

    let _ = client
        .abort_multipart_upload()
        .bucket(&bucket)
        .key(key)
        .upload_id(&uid)
        .send()
        .await;

    if resp.status == 200 {
        assert!(
            !resp.body.contains("<ListPartsResult"),
            "GetPart (GET /{bucket}/{key}?{query}) fell through to ListParts and returned ListPartsResult XML with HTTP 200"
        );
        assert_eq!(resp.body.as_bytes(), part_payload);
    }
}
