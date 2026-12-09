//! IAM error-surface conformance tests driven from the AWS Smithy 2.0 IAM model.

use serde_json::json;

use s3_tests_rs::client::get_iam_root_client;
use s3_tests_rs::config::get_config;
use s3_tests_rs::fixtures::TestGuard;
use s3_tests_rs::smithy::get_conformance_models;

use super::{
    account_id_of, assert_query_error_modeled, make_iam_name, nuke_group, nuke_role, nuke_user,
};

#[tokio::test]
async fn test_smithy_iam_missing_entity_errors() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let client = get_iam_root_client();
    let missing = make_iam_name("smithy-missing-");
    let empty_policy = json!({"Version": "2012-10-17", "Statement": []}).to_string();

    macro_rules! check_no_such_entity {
        ($op:literal, $fut:expr) => {{
            let err = ($fut)
                .await
                .expect_err(concat!("expected iam.", $op, " to fail on missing entity"));
            let info = assert_query_error_modeled(&models, "iam", $op, &err);
            assert_eq!(
                (info.status, info.error_code.as_str()),
                (404, "NoSuchEntity"),
                "iam.{} on missing entity returned ({}, {:?}), expected (404, 'NoSuchEntity')",
                $op,
                info.status,
                info.error_code,
            );
        }};
    }

    check_no_such_entity!("GetRole", client.get_role().role_name(&missing).send());
    check_no_such_entity!("DeleteRole", client.delete_role().role_name(&missing).send());
    check_no_such_entity!("GetUser", client.get_user().user_name(&missing).send());
    check_no_such_entity!("DeleteUser", client.delete_user().user_name(&missing).send());
    check_no_such_entity!("GetGroup", client.get_group().group_name(&missing).send());
    check_no_such_entity!(
        "DeleteGroup",
        client.delete_group().group_name(&missing).send()
    );
    check_no_such_entity!(
        "PutRolePolicy",
        client
            .put_role_policy()
            .role_name(&missing)
            .policy_name("p")
            .policy_document(&empty_policy)
            .send()
    );
    check_no_such_entity!(
        "AttachRolePolicy",
        client
            .attach_role_policy()
            .role_name(&missing)
            .policy_arn("arn:aws:iam::aws:policy/ReadOnlyAccess")
            .send()
    );
    check_no_such_entity!(
        "DetachRolePolicy",
        client
            .detach_role_policy()
            .role_name(&missing)
            .policy_arn("arn:aws:iam::aws:policy/ReadOnlyAccess")
            .send()
    );
    check_no_such_entity!(
        "AddUserToGroup",
        client
            .add_user_to_group()
            .group_name(&missing)
            .user_name(&missing)
            .send()
    );
    check_no_such_entity!(
        "RemoveUserFromGroup",
        client
            .remove_user_from_group()
            .group_name(&missing)
            .user_name(&missing)
            .send()
    );
    check_no_such_entity!(
        "PutUserPolicy",
        client
            .put_user_policy()
            .user_name(&missing)
            .policy_name("p")
            .policy_document(&empty_policy)
            .send()
    );
    check_no_such_entity!(
        "DeleteUserPolicy",
        client
            .delete_user_policy()
            .user_name(&missing)
            .policy_name("p")
            .send()
    );
    check_no_such_entity!(
        "PutGroupPolicy",
        client
            .put_group_policy()
            .group_name(&missing)
            .policy_name("p")
            .policy_document(&empty_policy)
            .send()
    );
    check_no_such_entity!(
        "DeleteGroupPolicy",
        client
            .delete_group_policy()
            .group_name(&missing)
            .policy_name("p")
            .send()
    );
    check_no_such_entity!(
        "CreateAccessKey",
        client.create_access_key().user_name(&missing).send()
    );
    check_no_such_entity!(
        "DeleteAccessKey",
        client
            .delete_access_key()
            .user_name(&missing)
            .access_key_id("AKIAIOSFODNN7EXAMPLE")
            .send()
    );
}

#[tokio::test]
async fn test_smithy_iam_duplicate_and_malformed_errors() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let client = get_iam_root_client();
    let account_id = account_id_of(&client).await;
    let cfg = get_config();
    let path = &cfg.iam_path_prefix;

    let role_name = make_iam_name("smithy-role-");
    let user_name = make_iam_name("smithy-user-");
    let other_user = make_iam_name("smithy-user2-");
    let group_name = make_iam_name("smithy-group-");

    let trust = json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": [format!("arn:aws:iam::{account_id}:root")]},
            "Action": ["sts:AssumeRole"]
        }]
    })
    .to_string();

    let result = async {
        client
            .create_role()
            .path(path)
            .role_name(&role_name)
            .assume_role_policy_document(&trust)
            .send()
            .await
            .unwrap();
        let err = client
            .create_role()
            .path(path)
            .role_name(&role_name)
            .assume_role_policy_document(&trust)
            .send()
            .await
            .expect_err("duplicate CreateRole must fail");
        let info = assert_query_error_modeled(&models, "iam", "CreateRole", &err);
        assert_eq!(info.error_code, "EntityAlreadyExists");

        client
            .create_user()
            .path(path)
            .user_name(&user_name)
            .send()
            .await
            .unwrap();
        let err = client
            .create_user()
            .path(path)
            .user_name(&user_name)
            .send()
            .await
            .expect_err("duplicate CreateUser must fail");
        let info = assert_query_error_modeled(&models, "iam", "CreateUser", &err);
        assert_eq!(info.error_code, "EntityAlreadyExists");

        client
            .create_group()
            .path(path)
            .group_name(&group_name)
            .send()
            .await
            .unwrap();
        let err = client
            .create_group()
            .path(path)
            .group_name(&group_name)
            .send()
            .await
            .expect_err("duplicate CreateGroup must fail");
        let info = assert_query_error_modeled(&models, "iam", "CreateGroup", &err);
        assert_eq!(info.error_code, "EntityAlreadyExists");

        let err = client
            .put_role_policy()
            .role_name(&role_name)
            .policy_name("bad")
            .policy_document("not-valid-json")
            .send()
            .await
            .expect_err("malformed PutRolePolicy must fail");
        let info = assert_query_error_modeled(&models, "iam", "PutRolePolicy", &err);
        assert_eq!(info.error_code, "MalformedPolicyDocument");

        // UpdateUser rename onto an existing user name -> EntityAlreadyExists (409)
        client
            .create_user()
            .path(path)
            .user_name(&other_user)
            .send()
            .await
            .unwrap();
        let err = client
            .update_user()
            .user_name(&other_user)
            .new_user_name(&user_name)
            .send()
            .await
            .expect_err("UpdateUser onto existing user must fail");
        let info = assert_query_error_modeled(&models, "iam", "UpdateUser", &err);
        assert_eq!((info.status, info.error_code.as_str()), (409, "EntityAlreadyExists"));
    };

    let outcome = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
    nuke_user(&client, &other_user).await;
    nuke_role(&client, &role_name).await;
    nuke_user(&client, &user_name).await;
    nuke_group(&client, &group_name).await;
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/81353"
)]
async fn test_smithy_iam_delete_conflict_errors() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    let client = get_iam_root_client();
    let account_id = account_id_of(&client).await;
    let cfg = get_config();
    let path = &cfg.iam_path_prefix;

    let role_name = make_iam_name("smithy-delrole-");
    let user_name = make_iam_name("smithy-deluser-");
    let group_name = make_iam_name("smithy-delgroup-");

    let trust = json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": [format!("arn:aws:iam::{account_id}:root")]},
            "Action": ["sts:AssumeRole"]
        }]
    })
    .to_string();
    let allow_all = json!({
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Action": "s3:*", "Resource": "*"}]
    })
    .to_string();

    let result = async {
        // 1. DeleteRole with inline policy -> DeleteConflict (409)
        client
            .create_role()
            .path(path)
            .role_name(&role_name)
            .assume_role_policy_document(&trust)
            .send()
            .await
            .unwrap();
        client
            .put_role_policy()
            .role_name(&role_name)
            .policy_name("p1")
            .policy_document(&allow_all)
            .send()
            .await
            .unwrap();
        let err = client
            .delete_role()
            .role_name(&role_name)
            .send()
            .await
            .expect_err("DeleteRole with inline policy must fail");
        let info = assert_query_error_modeled(&models, "iam", "DeleteRole", &err);
        assert_eq!((info.status, info.error_code.as_str()), (409, "DeleteConflict"));

        // 2. DeleteGroup with member -> DeleteConflict (409)
        client
            .create_user()
            .path(path)
            .user_name(&user_name)
            .send()
            .await
            .unwrap();
        client
            .create_group()
            .path(path)
            .group_name(&group_name)
            .send()
            .await
            .unwrap();
        client
            .add_user_to_group()
            .group_name(&group_name)
            .user_name(&user_name)
            .send()
            .await
            .unwrap();
        let err = client
            .delete_group()
            .group_name(&group_name)
            .send()
            .await
            .expect_err("DeleteGroup with member must fail");
        let info = assert_query_error_modeled(&models, "iam", "DeleteGroup", &err);
        assert_eq!((info.status, info.error_code.as_str()), (409, "DeleteConflict"));

        // 3. DeleteUser while still in a group -> DeleteConflict (409) (#81353)
        let err = client
            .delete_user()
            .user_name(&user_name)
            .send()
            .await
            .expect_err("DeleteUser while in group must fail");
        let info = assert_query_error_modeled(&models, "iam", "DeleteUser", &err);
        assert_eq!((info.status, info.error_code.as_str()), (409, "DeleteConflict"));
    };

    let outcome = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
    nuke_group(&client, &group_name).await;
    nuke_user(&client, &user_name).await;
    nuke_role(&client, &role_name).await;
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
}

#[tokio::test]
#[cfg_attr(
    feature = "fails_on_rgw",
    ignore = "fails on rgw — https://tracker.ceph.com/issues/81354"
)]
async fn test_smithy_iam_concurrent_put_role_policy_only_modeled_errors() {
    let _guard = TestGuard::setup();
    let models = get_conformance_models().await;
    assert!(
        !models
            .allowed_query_errors("iam", "PutRolePolicy", true)
            .contains_key("ConcurrentModification"),
        "expected ConcurrentModification to be absent from PutRolePolicy Smithy errors"
    );

    let client = get_iam_root_client();
    let account_id = account_id_of(&client).await;
    let cfg = get_config();
    let path = &cfg.iam_path_prefix;
    let role_name = make_iam_name("smithy-race-");

    let trust = json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": [format!("arn:aws:iam::{account_id}:root")]},
            "Action": ["sts:AssumeRole"]
        }]
    })
    .to_string();
    let policy_doc = json!({
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Action": "s3:GetObject", "Resource": "*"}]
    })
    .to_string();

    client
        .create_role()
        .path(path)
        .role_name(&role_name)
        .assume_role_policy_document(&trust)
        .send()
        .await
        .unwrap();

    let result = async {
        let mut set = tokio::task::JoinSet::new();
        for idx in 0..48usize {
            let c = get_iam_root_client();
            let rn = role_name.clone();
            let doc = policy_doc.clone();
            set.spawn(async move {
                c.put_role_policy()
                    .role_name(&rn)
                    .policy_name(format!("p{idx}"))
                    .policy_document(&doc)
                    .send()
                    .await
            });
        }

        while let Some(res) = set.join_next().await {
            if let Err(err) = res.expect("task panicked") {
                assert_query_error_modeled(&models, "iam", "PutRolePolicy", &err);
            }
        }
    };

    let outcome = futures_util::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(result)).await;
    nuke_role(&client, &role_name).await;
    if let Err(payload) = outcome {
        std::panic::resume_unwind(payload);
    }
}
