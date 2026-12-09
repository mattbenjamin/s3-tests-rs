# s3-tests-rs

Started as a Rust translation of the
[Ceph s3-tests](https://github.com/ceph/s3-tests) S3 API compatibility suite, and
that is still the largest part. Four kinds of work live here now:

- **the s3-tests translation** — the S3 API compatibility surface
- **translations of larger Ceph test programs and qa workunits**, which makes them
  runnable against `vstart` without teuthology
- **calibrated `elbencho` workload automation** — performance as a repeatable run
- **the conversion corpus** — generates artifacts and captures rather than
  testing a feature

Targets Ceph RGW (and any S3-compatible endpoint) using the Rust-native AWS SDK.

| module | tests | source |
|---|---|---|
| `test_s3` | 751 | `test_s3.py`, `test_headers.py`, `rgw_multi/tests.py` |
| `test_iam` | 75 | `test_iam.py`, `test_sts.py`, plus new account coverage |
| `test_rgw` | 81 | original to this project, except `quota.rs` from `s3_user_quota.pl` |
| `test_sns` | 64 | `test_sns.py`;  the HTTP subset of `test_bn.py`, and its Kafka tests whose topics are not persistent;  Kafka scenarios of our own;  original event-record, HTTPS and topic-configuration tests |
| `test_bench` | 7 | original — `elbencho` automation |
| `test_corpus` | 12 | original — see `tests/test_corpus/README.md` |
| `test_smithy` | 25 | `test_smithy_conformance.py` — AWS Smithy-driven S3/IAM/STS conformance |

`STATUS.md` is the count of what is here, what each module was
translated from, what is gated and why, and what remains unported.
`docs/validation.md` is how the suite is run to validate RGW's nsfs
driver:  the deployments, `scripts/validate.rs`, and the adoption
matrix.

Every module header names what it was translated from, so the correspondence is
recoverable by reading rather than by asking. Translated tests keep their Python
names wherever possible, which is what makes `grep` work across the two suites.

## Stack

- **[aws-sdk-s3](https://crates.io/crates/aws-sdk-s3)** / `aws-sdk-iam` / `aws-sdk-sts` — async Rust AWS SDK (tokio)
- **[cargo-nextest](https://nexte.st/)** — test runner with per-test process isolation and parallelism
- **`#[tokio::test]`** — async test harness

## Prerequisites

1. **Rust toolchain** (stable, 2021 edition)
2. **cargo-nextest**:
   ```bash
   cargo install --locked cargo-nextest
   ```
3. **A running S3-compatible endpoint** (Ceph RGW via `vstart.sh`, or AWS, or another implementation)
4. **A config file** — same INI format as the Python suite. Copy `s3tests.conf.SAMPLE`
   from this repo and edit it for your cluster.

## Quick start

```bash
# 1. Copy and edit the sample config
cp s3tests.conf.SAMPLE my-s3tests.conf
$EDITOR my-s3tests.conf

# 2. Export it
export S3TEST_CONF=/path/to/my-s3tests.conf

# 3. Run all tests
cargo nextest run

# 4. See results
```

The suite runs a cleanup step automatically before the first test (via a
nextest setup script). This deletes any leftover buckets from prior runs.

## Configuration

The config file uses INI format, identical to the Python s3-tests. See
`s3tests.conf.SAMPLE` for a fully-commented example. The key sections are:

| Config section | Required | Purpose |
|---|---|---|
| `[DEFAULT]` | yes | `host`, `port`, `is_secure`, `ssl_verify` |
| `[fixtures]` | yes | `bucket prefix` template (`{random}` is replaced with random chars) |
| `[s3 main]` | yes | Primary test user: `access_key`, `secret_key`, `display_name`, `user_id`, `email` |
| `[s3 alt]` | yes | Secondary user for cross-user ACL/policy tests |
| `[s3 tenant]` | yes | Tenanted user for multi-tenancy tests |
| `[iam]` | yes | IAM service credentials for user-policy tests |
| `[iam root]` | yes | IAM account root user |
| `[iam alt root]` | yes | IAM account root in a different account |
| `[s3 cloud]` | no | Cloud-tier transition endpoint (if testing cloud transitions) |

### Optional settings in `[s3 main]`

```ini
# KMS key IDs for SSE-KMS tests (requires Vault or GKLM)
kms_keyid = 01234567-89ab-cdef-0123-456789abcdef

# Storage classes for transition tests
storage_classes = "LUKEWARM, FROZEN"

# Lifecycle debug interval — controls how fast LC processes rules (seconds)
# Must match vstart.sh: -o rgw_lc_debug_interval=10
lc_debug_interval = 10
```

### RGW vstart.sh options

For a full-featured test run, start the cluster with:

```bash
MON=1 OSD=1 MDS=0 MGR=1 RGW=1 ../src/vstart.sh -n -d \
  -o rgw_lc_debug_interval=10 \
  -o rgw_bucket_logging_object_roll_time=5 \
  -o rgw_sts_key=abcdefghijklmnop \
  -o rgw_s3_auth_use_sts=true
```

With `vstart.sh`, all required users (`[s3 main]`, `[s3 alt]`, `[s3 tenant]`,
`[iam]`, `[iam root]`, `[iam alt root]`) are created automatically with the
credentials shown in `s3tests.conf.SAMPLE`.

### Storage classes (for lifecycle transition tests)

Lifecycle transition tests require storage classes to be created in the
cluster. These must match the `storage_classes` setting in `s3tests.conf`:

```bash
# Add to zonegroup
sudo radosgw-admin zonegroup placement add \
  --rgw-zonegroup default --placement-id default-placement \
  --storage-class LUKEWARM
sudo radosgw-admin zonegroup placement add \
  --rgw-zonegroup default --placement-id default-placement \
  --storage-class FROZEN

# Add to zone (must also have entries here, or RGW reports
# "non existent dest placement" at lifecycle processing time)
sudo radosgw-admin zone placement add \
  --rgw-zone default --placement-id default-placement \
  --storage-class LUKEWARM --data-pool default.rgw.buckets.data
sudo radosgw-admin zone placement add \
  --rgw-zone default --placement-id default-placement \
  --storage-class FROZEN --data-pool default.rgw.buckets.data

sudo radosgw-admin period update --commit
```

Then restart RGW. Verify with:

```bash
sudo radosgw-admin zonegroup placement list
sudo radosgw-admin zone placement list
```

The corresponding `s3tests.conf` setting:

```ini
[s3 main]
storage_classes = "LUKEWARM, FROZEN"
```

## Running tests

### Environment variable

All commands below assume `S3TEST_CONF` is set:

```bash
export S3TEST_CONF=/path/to/s3tests.conf
```

### Run everything

```bash
# All active tests (excludes #[ignore]'d tests)
cargo nextest run

# Including ignored tests (e.g., SSE-KMS tests you've now configured)
cargo nextest run --run-ignored all
```

### Run a specific category (nextest profiles)

Profiles are defined in `.config/nextest.toml`.

**`baseline` is the pre-commit gate** for a filesystem-backed driver:
everything except lifecycle (slow), bucket logging (not implemented on
posix or nsfs), stress (ignored), and the tests that switch a
daemon-wide setting, at eight threads.  Each of those has a profile of
its own, run after `baseline` against the same gateway:

```bash
cargo nextest run -P baseline --features fails_on_nsfs,rgw_admin
cargo nextest run -P access-model-switch --features fails_on_nsfs,rgw_admin
cargo nextest run -P dynamic-groups --features fails_on_nsfs,rgw_admin
cargo nextest run -P role-identity --features fails_on_nsfs,rgw_admin
cargo nextest run -P listing-intervals --features fails_on_nsfs,rgw_admin
```

`dynamic-groups-membership` runs one of the `dynamic-groups` tests
again after a fixture user's group membership changes;
`scripts/validate.rs` makes the change.  `docs/validation.md` says what
each switch checks.

The rest each run only the tests in the named module:

```bash
cargo nextest run -P bucket-list       # ListObjects v1/v2, delimiters, prefixes
cargo nextest run -P object-ops        # CRUD, range, metadata, bucket naming
cargo nextest run -P multipart         # multipart upload/abort/list/copy
cargo nextest run -P versioning        # versioning, delete markers, null versions
cargo nextest run -P copy              # CopyObject, metadata, cross-bucket
cargo nextest run -P acl               # bucket/object ACLs, grants, cross-user
cargo nextest run -P tagging           # bucket/object tags, limits
cargo nextest run -P conditional       # if-match, if-modified-since, etc.
cargo nextest run -P encryption        # SSE-S3, SSE-C (many need SSE config)
cargo nextest run -P bucket-policy     # bucket policies, tag conditions
cargo nextest run -P object-lock       # lock config, retention, legal hold
cargo nextest run -P cors              # CORS configuration
cargo nextest run -P lifecycle         # lifecycle rules, expiration
cargo nextest run -P post-object       # POST (form-based) uploads
cargo nextest run -P bucket-logging    # bucket logging (needs rollover time)
cargo nextest run -P headers           # SigV2 header validation tests
cargo nextest run -P signing           # payload signing mode matrix
cargo nextest run -P sns               # SNS topic and notification config
cargo nextest run -P iam               # IAM user policies
cargo nextest run -P smithy            # AWS Smithy-driven S3/IAM/STS conformance
cargo nextest run -P basic             # bucket-list + object-ops + copy + conditional + cors + acl
cargo nextest run -P all               # everything, including infra-dependent
```

`-P all` runs each daemon-wide switch test alone, holding every test
thread, so the whole suite in one invocation is safe.

`bench-smoke` and `bench-soak` drive calibrated `elbencho` workloads:
a quick check under moderate load and a sustained high-thread-count
run.  Their tests are ignored by default, so run them with
`--run-ignored=all`;  they need `elbencho` on the host.

### Run a specific test

```bash
# By full name
cargo nextest run -E 'test(=bucket_list::test_bucket_list_empty)'

# By substring
cargo nextest run -E 'test(~versioning_obj_suspend)'

# All tests in a module
cargo nextest run -E 'test(multipart::)'

# Combine filters
cargo nextest run -E 'test(lifecycle::) & test(~expiration)'
```

### Run ignored tests

Tests are `#[ignore]`'d when they require infrastructure not universally
available (KMS, OIDC, etc.). Once you've set up the dependency:

```bash
# Run only ignored tests in a category
cargo nextest run -P encryption --run-ignored ignored-only

# Run both active and ignored
cargo nextest run -P encryption --run-ignored all
```

### Debugging a single test

`cargo nextest` runs tests in subprocesses, so it can't attach a debugger.
Use `cargo test` with `--no-run` to build the test binary, then run it under
`rust-gdb`:

```bash
# Build without running — prints the test binary path
S3TEST_CONF=../s3tests.conf cargo test --test test_s3 lifecycle::test_lifecycle_empty_filter --no-run

# Run under rust-gdb (use the binary path from the build output)
S3TEST_CONF=../s3tests.conf rust-gdb --args ./target/debug/deps/test_s3-HASH lifecycle::test_lifecycle_empty_filter
```

In gdb:
```
b test_lifecycle_empty_filter
r
```

Replace `HASH` with the actual hash suffix printed by `--no-run`, and
substitute the test name you want to debug.

### Run one test until it fails, under load

A race seen once in several baselines is reached faster by running the
test that showed it many times, beside the rest of the baseline as load.
nextest repeats a test with `--stress-count`, and stops at its first
failure;  `S3TEST_KEEP_FAILED=1` leaves that failure's buckets, users and
accounts for inspection and cleans up after every run that passed:

```bash
T='test(=versioning::test_versioned_concurrent_object_create_and_remove)'
cargo nextest run -P baseline --features fails_on_nsfs,rgw_admin -E "not $T" &
S3TEST_KEEP_FAILED=1 cargo nextest run --features fails_on_nsfs,rgw_admin \
    --stress-count 2000 -E "$T"
```

`S3TEST_NO_CLEANUP=1` leaves everything every test made, which a long
repetition runs into the user's bucket limit (`TooManyBuckets`).

### Fast-fail on server crash

When testing against a local RGW that may crash (e.g., an in-development SAL
backend), set `S3TEST_FAST_FAIL=1` to abort the run immediately when the
server becomes unreachable:

```bash
S3TEST_FAST_FAIL=1 cargo nextest run --no-fail-fast
```

Each test does a TCP connect check before running. On the first unreachable
test, a global flag is set and all subsequent tests panic instantly without
attempting a connection. This avoids wasting minutes sending requests at a
dead server.

### Manual cleanup

If tests are interrupted or you want to purge leftover buckets manually:

```bash
cargo run --example cleanup
```

### Backend-specific test filtering

Tests known to fail on specific backends are conditionally compiled using
cargo features, mirroring the Python suite's `@pytest.mark.fails_on_*` markers.

```bash
# Default: skip tests that fail on RGW (most common target)
cargo nextest run

# Running against AWS: skip AWS-known-failures instead
cargo nextest run --no-default-features --features fails_on_aws

# Running against dbstore
cargo nextest run --no-default-features --features fails_on_dbstore

# Running against nsfs (hierarchical filesystem namespace)
cargo nextest run --no-default-features --features fails_on_nsfs

# No filtering — run everything regardless of backend
cargo nextest run --no-default-features
```

| Feature | Default | Tests skipped | Notes |
|---|---|---|---|
| `fails_on_rgw` | **yes** | 35 | RGW-specific failures |
| `fails_on_aws` | no | 59 | Behaviors that differ from AWS (includes bucket logging) |
| `fails_on_dbstore` | no | 223 | Features not supported by dbstore |
| `fails_on_posix` | no | 167 | Features not supported by the posix driver |
| `fails_on_nsfs` | no | 86 | Not supported by nsfs, including the file-as-prefix conflict (see below) |
| `fails_on_rados` | no | 17 | A filesystem driver's own S3 behaviour, on RGW over RADOS |
| `fails_on_noobaa` | no | 3 | NooBaa's gateway;  set by `scripts/adoption/standup.rs capture` |

Three features enable tests rather than skipping them:  `rgw_admin`,
for tests that call Admin Ops endpoints and driver hints, `has_vault`,
for a Vault sidecar, and `has_keycloak`, for a Keycloak identity
provider.  The nsfs gate is `--features fails_on_nsfs,rgw_admin`.
`STATUS.md` has the counts and how they are taken.

#### nsfs file-as-prefix limitation

The nsfs driver maps S3 object keys to real filesystem directory
hierarchies — the `/` delimiter in a key creates actual directories.
This exposes the POSIX directory namespace constraint: a name in a
directory is either a file or a subdirectory, not both.  `PUT foo/bar`
creates file `bar` inside directory `foo`, but a subsequent
`PUT foo/bar/xyzzy` requires `bar` to be a directory, which fails
with `ENOTDIR`.

Other filesystem-backed drivers (e.g. posixdriver) avoid this by
flattening key paths.  Filesystems with richer namespace semantics
(resource forks, alternate data streams) could also sidestep this, but
the standard POSIX API does not expose such mechanisms.  The noobaa
nsfs implementation, which uses the same hierarchical mapping, has the
same limitation.  Tests tagged `fails_on_nsfs` exercise key patterns
that trigger this conflict.

## AWS Smithy conformance suite

`tests/test_smithy/` dynamically drives S3, IAM, and STS conformance checks from
AWS's published Smithy 2.0 models (`aws/api-models-aws`), mirroring
`s3tests/functional/test_smithy_conformance.py` (Ceph PR #74993). It covers
sub-resource dispatch safety for every modeled S3 bucket/object sub-resource,
RFC 7232 ETag / conditional header handling, and modeled error-code surfaces for
S3, IAM, and STS.

By default, tests run completely offline against the compact vendored snapshot
in `src/smithy/aws_models_snapshot.json`:

```bash
# Active conformance tests (respects default fails_on_rgw gating)
cargo nextest run -P smithy

# Full conformance suite including tests exposing open RGW trackers
cargo nextest run -P smithy --no-default-features

# Pull and run directly against the latest upstream Smithy models without modifying the repo
S3TESTS_SMITHY_LIVE=1 cargo nextest run -P smithy --no-default-features
```

To refresh the vendored snapshot or check for upstream model drift in CI:

```bash
cargo run --bin smithy-update -- --diff
cargo run --bin smithy-update -- --check
```

You can also point at a specific git ref or local checkout of
`aws/api-models-aws` via `S3TESTS_SMITHY_REF`, `S3TESTS_SMITHY_MODEL_DIR`, or
`S3TESTS_SMITHY_SNAPSHOT` (or `--ref` / `--from-dir` on `smithy-update`).
Offline unit tests for the Smithy extractor and updater run without a cluster:

```bash
cargo test --lib smithy
cargo test --bin smithy-update
```

## Validating RGW's nsfs driver

`docs/validation.md` covers the deployment semantics matrix, the
twelve gateway deployments a change to the driver is validated
against;  `scripts/validate.rs`, which runs them with one `sudo`
password;  and the adoption matrix, in which NooBaa writes a tree and
RGW is held to what NooBaa served from it.

**Read its "Before the first run" first.**  Running against nsfs with
impersonation needs things of the machine that a plain run does not:
a build on a mount without `nosuid`, data roots every user can reach,
`sudo`, and free fixture uids.  `validate.rs` takes your paths from a
config file, named by `VALIDATE_CONF` as the suite's is by
`S3TEST_CONF`, or else `~/.config/s3-tests-rs/validate.conf`;  that
document describes it.  It has no defaults of its own.

## Infrastructure constraints

Some S3 features require external services not present in a minimal test cluster.
Tests that need them are `#[ignore]`'d with a reason string.

| Dependency | Required for | # ignored |
|---|---|---|
| **KMS (Vault or GKLM)** | SSE-KMS encryption | 9 |
| **OIDC IdP (Keycloak)** | STS AssumeRoleWithWebIdentity;  built with `has_keycloak`, against `rgw-vstart.sh --with-keycloak` | 31 |
| **Kafka broker** | S3/SNS bucket notifications to Kafka;  built with `has_kafka`, run by `validate.rs`'s `kafka` cell | 0 |
| **Virtual-host DNS** | Virtual-hosted bucket URLs | 0 (not yet translated) |
| **Bucket logging rollover** | Bucket logging flush/ACL/auth tests | 3 |
| **Bucket logging** | Bucket logging tests | 1 |

Tests marked `#[ignore = "VERIFY: ..."]` fail both in this suite *and* in
the Python s3-tests on the same cluster. These are pre-existing RGW behavior
differences, not translation bugs.

## Known SDK/RGW interop issues

1. **Multipart copy + Content-Length**: RGW requires `Content-Length: 0` on
   `UploadPartCopy`. The Rust SDK omits it. **Resolved** via `customize().mutate_request()`
   interceptor.

2. **IAM XML element order**: RGW returns `<ResponseMetadata>` before
   `<GetUserPolicyResult>`. The Rust SDK parser expects the result first.
   Requests succeed (HTTP 200) but parsing fails. (7 IAM tests ignored)

3. **Transfer-Encoding chunked**: The Rust SDK's aws-chunked signing
   conflicts with `Transfer-Encoding: chunked`. (1 test ignored)

See `docs/sdk-limitations.md` for the full list and bypass strategies
(interceptors, raw HTTP + SigV4, cargo patch).

## Project layout

```
s3-tests-rs/
  s3tests.conf.SAMPLE       # example config (same format as Python suite)
  src/                       # shared library infrastructure
    config.rs                #   INI config parser (reuses s3tests.conf)
    client.rs                #   S3/IAM/STS client factories
    cleanup.rs               #   bucket cleanup (versioned, object-lock aware)
    fixtures.rs              #   bucket/object creation, multipart upload helpers
    error.rs                 #   S3ErrorInfo extraction, assert macros
    http.rs                  #   raw HTTP, SigV2/V4 signing, POST form uploads
    policy.rs                #   JSON policy builder for bucket policy tests
    random.rs                #   chunked random data generator
    admin.rs                 #   Admin Ops and driver-hint requests
    features.rs              #   what the gateway under test implements (GET /admin/features)
    hints.rs                 #   driver hints, put back when the test ends
    access_model.rs          #   the nsfs access model's invariant, for any test to assert
    corpus/                  #   the conversion corpus's shared code
    smithy/                  #   AWS Smithy 2.0 model extractor & vendored snapshot
    bin/corpus-compare.rs    #   compares two corpus captures
    bin/smithy-update.rs     #   refreshes/drift-checks the vendored Smithy snapshot
  scripts/
    validate.rs              # runs the suite across the nsfs deployments
    adoption/                # stands NooBaa up for the conversion corpus
  tests/
    test_rgw/                # RGW's own extensions:  nsfs, identity, Admin Ops
    test_corpus/             # the conversion corpus
    test_bench/              # elbencho workloads
    test_smithy/             # AWS Smithy-driven S3/IAM/STS conformance suite
    test_s3/                 # S3 API tests (18 modules, plus test_sns and test_iam)
      bucket_list.rs         #   list objects v1/v2, delimiters, prefixes, pagination
      object_ops.rs          #   CRUD, range requests, metadata, bucket naming
      acl.rs                 #   bucket/object ACLs, grant permissions, cross-user
      multipart.rs           #   multipart upload/abort/list, copy, error cases
      versioning.rs          #   versioning, delete markers, null versions
      lifecycle.rs           #   lifecycle rules, expiration (days/date/versioning)
      object_lock.rs         #   lock config, retention, legal hold
      copy.rs                #   copy object, metadata, cross-bucket, ACL
      tagging.rs             #   bucket/object tagging, limits, modify
      encryption.rs          #   SSE-S3, SSE-C (single + multipart)
      conditional.rs         #   conditional GET (if-match, if-modified-since, etc.)
      bucket_policy.rs       #   bucket policies, tag conditions
      cors.rs                #   CORS configuration (includes SigV2 presigned tests)
      headers.rs             #   SigV2 header validation (auth_aws2)
      signing.rs             #   payload signing mode matrix (4 modes × body sizes)
      post_object.rs         #   POST (form-based) uploads, policies, redirects
      bucket_logging.rs      #   bucket logging config, key formats, ACL/auth
    test_iam.rs              # IAM user policy tests
    test_sns.rs              # SNS topic CRUD and notification config
  examples/
    cleanup.rs               # manual bucket cleanup binary
  .config/
    nextest.toml             # nextest profiles and setup script
  docs/
    validation.md            # validating the nsfs driver, and the adoption matrix
    architecture-plan.md     # original architecture design
    translation-status.md    # module-by-module translation status
    sdk-limitations.md       # SDK limitations and bypass strategies
```

## Relationship to Python s3-tests

This project reuses the same `s3tests.conf` configuration file format and
the same RGW user setup as the Python s3-tests. Both suites can run against
the same cluster simultaneously (each uses its own random bucket prefix).

The nextest profiles roughly correspond to pytest markers from the original
suite. Test names are preserved where possible for traceability.

See `docs/translation-status.md` for a detailed mapping of Rust modules to
their Python source files and line numbers.
