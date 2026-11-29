//! User metadata written outside S3 that is not legal HTTP.
//!
//! An S3 PUT cannot store a user-metadata name that is not an HTTP token,
//! or a value with control characters:  the request's own headers could
//! not carry it.  A filesystem client can:  on nsfs every user-metadata
//! xattr on a file is returned as `x-amz-meta-<name>`, so a CR/LF in a
//! value written on the file would write arbitrary headers into every
//! S3 GET and HEAD of the object.  AWS's rule for metadata it cannot
//! return in headers:  "If some metadata contains unprintable
//! characters, it is not returned", and `x-amz-missing-meta` carries
//! their number.  RGW does the same (`rgw_user_meta_is_http_safe()`,
//! ceph `60593a50e87`).
//!
//! The xattrs are written through the `sideload` driver hint, as the
//! sideload tests write files:  `op=setxattr`, `meta=<name>`,
//! `value=<value>` sets the xattr the bucket's profile stores
//! `x-amz-meta-<name>` under, on the object's file, as a filesystem
//! client writing it would.  **The hint does not have that operation
//! yet** (it has `write`, `unlink` and `rename`);  until it does, and
//! until the gateway carries the filter, these tests skip.

use s3_tests_rs::admin::q;
use s3_tests_rs::client::get_client;
use s3_tests_rs::fixtures::{get_new_bucket, TestGuard};

use super::sideload::{nsfs_only, put, sideload};

/// Sets user metadata `name` = `value` on `key`'s file;  `None` where the
/// hint or its `setxattr` operation is not available, so the caller skips.
async fn set_meta_outside(bucket: &str, key: &str, name: &str, value: &str)
    -> Option<()> {
    let (name, value) = (q(name), q(value));
    sideload("setxattr", bucket, key,
             &[("meta", name.as_str()), ("value", value.as_str())])
        .await
        .map(|_| ())
}

/// A value with CR/LF is left out, not sent raw:  the header it would
/// have forged is not in the response, and the entry is counted.
#[cfg_attr(not(feature = "rgw_admin"), ignore = "requires rgw_admin feature")]
#[tokio::test]
async fn test_meta_value_with_crlf_is_left_out_and_counted() {
    let _guard = TestGuard::setup();
    if !nsfs_only().await {
        eprintln!("not nsfs;  nothing to check");
        return;
    }
    let bucket = get_new_bucket(Some(&get_client())).await;
    put(&bucket, "obj", "body").await;
    if set_meta_outside(&bucket, "obj", "probe", "a\r\nx-amz-meta-injected: yes")
        .await.is_none() {
        eprintln!("sideload setxattr unavailable;  nothing to check");
        return;
    }

    let get = get_client().get_object().bucket(&bucket).key("obj")
        .send().await.expect("GET");
    let meta = get.metadata().cloned().unwrap_or_default();
    assert!(!meta.contains_key("injected"), "a header was forged:  {meta:?}");
    assert!(!meta.contains_key("probe"), "the unsafe entry was returned:  {meta:?}");
    assert_eq!(get.missing_meta(), Some(1), "GET's x-amz-missing-meta");

    let head = get_client().head_object().bucket(&bucket).key("obj")
        .send().await.expect("HEAD");
    let meta = head.metadata().cloned().unwrap_or_default();
    assert!(!meta.contains_key("injected"), "a header was forged:  {meta:?}");
    assert_eq!(head.missing_meta(), Some(1), "HEAD's x-amz-missing-meta");
}

/// A name that is not an HTTP token is left out and counted.
#[cfg_attr(not(feature = "rgw_admin"), ignore = "requires rgw_admin feature")]
#[tokio::test]
async fn test_meta_name_not_a_token_is_left_out_and_counted() {
    let _guard = TestGuard::setup();
    if !nsfs_only().await {
        eprintln!("not nsfs;  nothing to check");
        return;
    }
    let bucket = get_new_bucket(Some(&get_client())).await;
    put(&bucket, "obj", "body").await;
    if set_meta_outside(&bucket, "obj", "bad name", "v").await.is_none() {
        eprintln!("sideload setxattr unavailable;  nothing to check");
        return;
    }

    let get = get_client().get_object().bucket(&bucket).key("obj")
        .send().await.expect("GET");
    let meta = get.metadata().cloned().unwrap_or_default();
    assert!(meta.keys().all(|k| !k.contains(' ')), "a non-token name was returned:  {meta:?}");
    assert_eq!(get.missing_meta(), Some(1), "GET's x-amz-missing-meta");
}

/// Legal metadata written outside is returned as it is, uncounted:  the
/// filter leaves out only what HTTP cannot carry.
#[cfg_attr(not(feature = "rgw_admin"), ignore = "requires rgw_admin feature")]
#[tokio::test]
async fn test_legal_meta_written_outside_is_returned() {
    let _guard = TestGuard::setup();
    if !nsfs_only().await {
        eprintln!("not nsfs;  nothing to check");
        return;
    }
    let bucket = get_new_bucket(Some(&get_client())).await;
    put(&bucket, "obj", "body").await;
    if set_meta_outside(&bucket, "obj", "plain", "fine value").await.is_none() {
        eprintln!("sideload setxattr unavailable;  nothing to check");
        return;
    }

    let get = get_client().get_object().bucket(&bucket).key("obj")
        .send().await.expect("GET");
    let meta = get.metadata().cloned().unwrap_or_default();
    assert_eq!(meta.get("plain").map(String::as_str), Some("fine value"), "{meta:?}");
    assert_eq!(get.missing_meta(), None, "nothing to count");
}
