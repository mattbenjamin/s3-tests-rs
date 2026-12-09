# s3-tests-rs — status

Counted 2026-10-28;  `test_sns` and `test_bn.py` recounted 2026-11-12.
Every number here is counted from the tree, and
the counting is mechanical enough to redo:  Rust tests by the `#[test]`
and `#[tokio::test]` attributes, Python tests by `^def test_`, and the
correspondence between them by set intersection of the names.

## What is here

Four kinds of work, seven modules.

| module | tests | source |
|---|---|---|
| `test_s3` | 751 | `test_s3.py`, `test_headers.py`, `rgw_multi/tests.py` |
| `test_iam` | 75 | `test_iam.py`, `test_sts.py`, plus new account coverage |
| `test_rgw` | 81 | original, except `quota.rs` from `s3_user_quota.pl` |
| `test_sns` | 64 | `test_sns.py`;  the HTTP subset of `test_bn.py`, and its Kafka tests whose topics are not persistent;  Kafka scenarios of our own;  original event-record, HTTPS and topic-configuration tests |
| `test_bench` | 7 | original — `elbencho` workload automation |
| `test_corpus` | 12 | original — the conversion corpus |
| `test_smithy` | 25 | `test_smithy_conformance.py` — AWS Smithy-driven S3/IAM/STS conformance |
| **total** | **999** | |

The Python sources are the s3-tests suite vendored in the Ceph tree at
`src/test/rgw/s3-tests/`;  `test_bn.py` is
`src/test/rgw/bucket_notification/test_bn.py`;  `s3_user_quota.pl` is
`qa/workunits/rgw/s3_user_quota.pl`.  Each module header names its own
source.

Beside the modules, `scripts/` holds two drivers that run the suite
rather than being part of it:  `validate.rs`, which runs it across the
nsfs deployments, and `adoption/standup.rs`, which stands NooBaa up for
the conversion corpus.  `docs/validation.md` describes both.

## Provenance, and how it is recoverable

**743 of 974 Rust tests carry a name that appears verbatim in a Ceph
Python file.**  Translated tests keep their Python names, which is what
makes the correspondence greppable rather than remembered:

| Python file | tests | ported | remaining |
|---|---|---|---|
| `test_s3.py` | 760 | 647 | 113 |
| `test_iam.py` | 89 | 65 | 24 |
| `test_headers.py` | 48 | 21 | 27 |
| `test_sts.py` | 34 | 1 | 33 |
| `test_s3select.py` | 34 | 0 | 34 |
| `test_sns.py` | 5 | 4 | 1 |
| `test_bn.py` | 87 | 10 | 77 |
| `test_s3control.py` | 1 | 0 | 1 |
| `test_utils.py` | 1 | 0 | 1 |
| `test_smithy_conformance.py` | 25 | 25 | 0 |
| **total** | **1084** | **773** | **311** |

`test_bn.py`'s Kafka tests whose topics are not persistent are
translated and keep their names (2026-11-12), as its HTTP tests in
`http_tests` do;  its SSL and SASL tests wait on a broker
`kafka-vstart.sh` can configure.  `test_sns.rs`'s other
`test_notification_kafka_*` are scenarios of our own, not
translations;  their events pass `test_bn.py`'s per-record checks.
AMQP, persistent topics and multisite are deliberately not ported.

One translation was renamed and so is not findable by name:

- `test_rgw/quota.rs` follows `s3_user_quota.pl`, user scope only.  The
  companion `s3_bucket_quota.pl` — bucket-scope quota, the zero and
  negative cases, enable and disable — is not ported.

## What does not run, and why

Three different things get called "ignored" and only the first is
unconditional.

**Unconditionally ignored: 25.**  These do not run anywhere.

**Conditionally gated:**  a test carries a `cfg_attr(…, ignore)` per
gate, and may carry several.

| gate | tests | meaning |
|---|---|---|
| `fails_on_dbstore` | 223 | known to fail on that backend |
| `fails_on_posix` | 167 | |
| `fails_on_nsfs` | 86 | |
| `fails_on_aws` | 59 | |
| `fails_on_rgw` | 35 | on by default |
| `fails_on_rados` | 17 | RGW over RADOS, for a filesystem driver's own S3 behaviour |
| `fails_on_noobaa` | 3 | NooBaa, for a capture from their gateway |
| `rgw_admin` | 68 | **requires** the feature — Admin Ops endpoints and driver hints |
| `has_vault` | 22 | **requires** a Vault sidecar |
| `has_keycloak` | 31 | **requires** an OIDC identity provider, `rgw-vstart.sh --with-keycloak` |

The `fails_on_*` gates are permanent annotations, not a to-do list:
the suite is meant to run against implementations it cannot
interrogate, so recording "this one does not pass here" is what works
against a black box.  `fails_on_rgw` is in `default`.

**The column counts whole tests ignored, and that is not the only
form a gate takes.**  A gate may instead sit inside a test body, as
`#[cfg(not(feature = …))]` around one assertion, so that the test
still runs and still guards everything else it checks.  Those do not
appear in a `nextest list` and so cannot appear above.  There are 53
of them for `fails_on_aws`, 2 for `fails_on_noobaa` and 1 for
`fails_on_posix`.

`fails_on_noobaa` is set by `scripts/adoption/standup.rs capture`,
which runs the conversion corpus against a NooBaa endpoint rather than
against RGW.  Its gates are the multipart ETag, which NooBaa returns as
`mtime-<base36>-ino-<base36>` rather than as a digest with a part
count;  `PutObjectLockConfiguration`, which answers `NotImplemented` at
the pinned commit;  and three scaffolding key names NooBaa accepts and
then hides from its own listings.

`has_kafka` is **not** a test gate — it is a build feature that pulls
in `rdkafka`.  The Kafka tests use the broker `[kafka] broker` names,
or else `127.0.0.1:9092`, where `rgw-vstart.sh --with-kafka` starts
one;  `validate.rs`'s `kafka` cell runs them, and then
`test_notification_kafka_idle_behaviour` alone (`-P kafka-idle`), since
any other Kafka test keeps the gateway's connection busy.  The HTTP notification
tests need nothing:  each starts its own endpoint.

## Remaining from `test_s3.py`, by area

113 tests, grouped by what they exercise:

| area | tests |
|---|---|
| bucket logging | 57 |
| SSE-KMS / SSE-S3 | 27 |
| conditional writes | 8 |
| cloud tier / restore | 7 |
| bucket policy | 4 |
| usage / stats | 2 |
| versioning | 2 |
| object attributes | 1 |
| other | 5 |

## Priorities, for the filesystem-backed drivers

Worth porting, in order:

1. **Conditional writes** (8).  `test_put_object_ifmatch_*` and
   `test_put_object_ifnonmatch_*`:  `If-Match` and `If-None-Match` on
   PUT, which has to be decided at the publish, not before it.
2. **Versioning** (2).  The largest area that nsfs and posix implement
   themselves rather than inherit.
3. **Object attributes** (1).  The multipart checksum through
   `GetObjectAttributes`, a newer API over the same metadata paths.

Needing infrastructure or a feature these drivers lack:

- **bucket logging** (57) — configuration is stored on nsfs and posix,
  but delivery is not implemented on either, so these cannot pass
- **SSE-KMS / SSE-S3** (27) — needs Vault;  SSE-C is already covered
- **STS** (33) and **S3 Select** (34) — need an OIDC IdP and the
  s3select module
- **cloud tier / restore** (7) — needs tiering
