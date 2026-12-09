//! CLI tool to pull the latest AWS Smithy models and refresh the vendored snapshot.
//!
//! Translated from `s3tests/smithy/update.py` in Ceph PR #74993.
//!
//! Usage examples:
//! ```text
//! # Refresh vendored snapshot from aws/api-models-aws main:
//! cargo run --bin smithy-update -- --diff
//!
//! # Check whether upstream has new operations/subresources/errors (CI drift check):
//! cargo run --bin smithy-update -- --check
//!
//! # Refresh from a specific git commit/tag or local clone of aws/api-models-aws:
//! cargo run --bin smithy-update -- --ref <sha>
//! cargo run --bin smithy-update -- --from-dir /path/to/api-models-aws
//! ```

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitCode;

use s3_tests_rs::smithy::{
    default_snapshot_path, diff_snapshots, fetch_raw_models_from_github, load_from_raw_dir,
    load_snapshot_file, write_snapshot, DEFAULT_REF, DEFAULT_REPO, DEFAULT_SERVICES,
};

#[derive(Debug)]
struct Args {
    repo: String,
    git_ref: String,
    from_dir: Option<PathBuf>,
    output: PathBuf,
    check: bool,
    diff: bool,
    timeout: u64,
    help: bool,
}

fn usage() -> String {
    format!(
        "usage: smithy-update [OPTIONS]\n\
         \n\
         Fetch the latest S3, IAM, and STS Smithy 2.0 models from aws/api-models-aws\n\
         and update the compact conformance snapshot.\n\
         \n\
         Options:\n\
           --repo <OWNER/REPO>  GitHub repository hosting Smithy models (default: {DEFAULT_REPO})\n\
           --ref <REF>          Git branch, tag, or commit SHA to fetch (default: {DEFAULT_REF})\n\
           --from-dir <DIR>     Extract from a local checkout or directory of raw Smithy JSON files\n\
           --output <PATH>      Destination snapshot path (default: {})\n\
           --check              Do not write; exit 1 if upstream conformance contracts differ\n\
           --diff               Print structured diff against the existing snapshot\n\
           --timeout <SECS>     HTTP timeout in seconds when fetching from GitHub (default: 30)\n\
           -h, --help           Show this help message",
        default_snapshot_path().display()
    )
}

fn parse_args<I, S>(iter: I) -> Result<Args, String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut args = Args {
        repo: DEFAULT_REPO.to_string(),
        git_ref: DEFAULT_REF.to_string(),
        from_dir: None,
        output: default_snapshot_path(),
        check: false,
        diff: false,
        timeout: 30,
        help: false,
    };

    let mut it = iter.into_iter();
    while let Some(raw) = it.next() {
        let flag = raw.as_ref();
        match flag {
            "-h" | "--help" => {
                args.help = true;
                return Ok(args);
            }
            "--check" => args.check = true,
            "--diff" => args.diff = true,
            "--repo" => {
                let val = it.next().ok_or("--repo requires a value")?;
                args.repo = val.as_ref().to_string();
            }
            "--ref" => {
                let val = it.next().ok_or("--ref requires a value")?;
                args.git_ref = val.as_ref().to_string();
            }
            "--from-dir" => {
                let val = it.next().ok_or("--from-dir requires a path")?;
                args.from_dir = Some(PathBuf::from(val.as_ref()));
            }
            "--output" => {
                let val = it.next().ok_or("--output requires a path")?;
                args.output = PathBuf::from(val.as_ref());
            }
            "--timeout" => {
                let val = it.next().ok_or("--timeout requires an integer")?;
                args.timeout = val
                    .as_ref()
                    .parse::<u64>()
                    .map_err(|_| format!("invalid --timeout value: {}", val.as_ref()))?;
            }
            other => {
                return Err(format!("unknown argument: {other}\n\n{}", usage()));
            }
        }
    }
    Ok(args)
}

async fn run(args: Args) -> Result<u8, String> {
    if args.help {
        println!("{}", usage());
        return Ok(0);
    }

    let new_snapshot = if let Some(ref dir) = args.from_dir {
        load_from_raw_dir(dir, DEFAULT_SERVICES)?.snapshot
    } else {
        fetch_raw_models_from_github(&args.repo, &args.git_ref, DEFAULT_SERVICES, args.timeout)
            .await?
    };

    let old_snapshot = if args.output.is_file() {
        Some(load_snapshot_file(&args.output)?.snapshot)
    } else {
        None
    };

    let has_changes: bool;
    let diff_json: Option<String>;

    if let Some(ref old) = old_snapshot {
        let changes = diff_snapshots(old, &new_snapshot);
        has_changes = !changes.is_empty();
        diff_json = if has_changes {
            Some(serde_json::to_string_pretty(&changes).map_err(|e| e.to_string())?)
        } else {
            None
        };
    } else {
        has_changes = true;
        diff_json = Some("{\n  \"initial\": true\n}".to_string());
    }

    let src = &new_snapshot.source;
    let counts: BTreeMap<&str, usize> = new_snapshot
        .services
        .iter()
        .map(|(k, v)| (k.as_str(), v.operation_count))
        .collect();
    println!(
        "Smithy source: {}@{} (commit={}, date={})",
        src.repo,
        src.git_ref,
        src.commit_sha.as_deref().unwrap_or("local"),
        src.commit_date.as_deref().unwrap_or("n/a")
    );
    println!("Extracted operations: {counts:?}");

    if args.diff || args.check {
        if let Some(ref dj) = diff_json {
            println!("Conformance diff:");
            println!("{dj}");
        } else {
            println!("No conformance differences detected.");
        }
    }

    if args.check {
        return Ok(if has_changes { 1 } else { 0 });
    }

    write_snapshot(&new_snapshot, &args.output)?;
    let size = std::fs::metadata(&args.output)
        .map(|m| m.len())
        .unwrap_or(0);
    println!("Wrote snapshot to {} ({size} bytes)", args.output.display());
    Ok(0)
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    match run(args).await {
        Ok(code) => ExitCode::from(code),
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn test_diff_and_cli_from_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let raw_dir = tmp.path().join("raw");
        std::fs::create_dir_all(&raw_dir).unwrap();

        let s3_raw = json!({
            "smithy": "2.0",
            "shapes": {
                "com.amazonaws.s3#AmazonS3": {
                    "type": "service",
                    "version": "2006-03-01",
                    "traits": {"aws.protocols#restXml": {}},
                    "operations": [{"target": "com.amazonaws.s3#DeleteBucketMetricsConfiguration"}]
                },
                "com.amazonaws.s3#DeleteBucketMetricsConfiguration": {
                    "type": "operation",
                    "traits": {"smithy.api#http": {"method": "DELETE", "uri": "/{Bucket}?metrics", "code": 204}}
                }
            }
        });
        let query_raw = json!({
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
                    "errors": []
                }
            }
        });

        std::fs::write(raw_dir.join("s3-2006-03-01.json"), s3_raw.to_string()).unwrap();
        std::fs::write(raw_dir.join("iam-2010-05-08.json"), query_raw.to_string()).unwrap();
        std::fs::write(raw_dir.join("sts-2011-06-15.json"), query_raw.to_string()).unwrap();

        let out_path = tmp.path().join("snapshot.json");
        let raw_str = raw_dir.to_string_lossy().to_string();
        let out_str = out_path.to_string_lossy().to_string();

        let a1 = parse_args(["--from-dir", &raw_str, "--output", &out_str]).unwrap();
        assert_eq!(run(a1).await.unwrap(), 0);
        assert!(out_path.is_file());

        let a2 = parse_args(["--from-dir", &raw_str, "--output", &out_str, "--check"]).unwrap();
        assert_eq!(run(a2).await.unwrap(), 0);

        // Add a new sub-resource op and verify --check returns exit code 1
        let mut s3_updated = s3_raw;
        s3_updated["shapes"]["com.amazonaws.s3#AmazonS3"]["operations"]
            .as_array_mut()
            .unwrap()
            .push(json!({"target": "com.amazonaws.s3#DeleteBucketFutureConfig"}));
        s3_updated["shapes"]["com.amazonaws.s3#DeleteBucketFutureConfig"] = json!({
            "type": "operation",
            "traits": {"smithy.api#http": {"method": "DELETE", "uri": "/{Bucket}?futureConfig", "code": 204}}
        });
        std::fs::write(raw_dir.join("s3-2006-03-01.json"), s3_updated.to_string()).unwrap();

        let a3 = parse_args(["--from-dir", &raw_str, "--output", &out_str, "--check"]).unwrap();
        assert_eq!(run(a3).await.unwrap(), 1);
    }
}
