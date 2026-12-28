//! Integration tests added by the reference solution.
//! They exercise checkpointing, crash recovery and bounded-queue determinism.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{SystemTime, UNIX_EPOCH};

fn rill() -> &'static str {
    env!("CARGO_BIN_EXE_rill")
}

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir =
        std::env::temp_dir().join(format!("rill-it-{}-{}-{}", name, std::process::id(), nanos));
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn generate(dir: &Path, events: u64) -> PathBuf {
    let path = dir.join("events.jsonl");
    let out = Command::new(rill())
        .args([
            "gen",
            "--seed",
            "1234",
            "--events",
            &events.to_string(),
            "--partitions",
            "3",
            "--windows",
            "5",
            "--out",
            path.to_str().unwrap(),
        ])
        .output()
        .expect("spawn gen");
    assert!(out.status.success(), "gen failed: {:?}", out);
    path
}

fn run_engine(
    input: &Path,
    dir: &Path,
    tag: &str,
    ckpt: Option<(&Path, u64)>,
    crash_at: Option<u64>,
) -> Output {
    let out_path = dir.join(format!("{tag}.jsonl"));
    let metrics = dir.join(format!("{tag}-metrics.json"));
    let mut cmd = Command::new(rill());
    cmd.args([
        "run",
        "--input",
        input.to_str().unwrap(),
        "--output",
        out_path.to_str().unwrap(),
        "--metrics",
        metrics.to_str().unwrap(),
        "--partitions",
        "3",
        "--window-ms",
        "30000",
        "--lateness-ms",
        "5000",
    ]);
    if let Some((ckpt_dir, every)) = ckpt {
        cmd.args([
            "--checkpoint-dir",
            ckpt_dir.to_str().unwrap(),
            "--checkpoint-every",
            &every.to_string(),
        ]);
    }
    if let Some(n) = crash_at {
        cmd.env("RILL_CRASH_AT_CHECKPOINT", n.to_string());
    }
    cmd.output().expect("spawn run")
}

#[test]
fn checkpoint_incremental_snapshot_matches_full_run() {
    let dir = temp_dir("checkpoint");
    let input = generate(&dir, 4000);
    let full = run_engine(&input, &dir, "full", None, None);
    assert!(full.status.success(), "full run failed: {:?}", full);
    let ckpt = dir.join("ckpt");
    let incremental = run_engine(&input, &dir, "incr", Some((&ckpt, 500)), None);
    assert!(
        incremental.status.success(),
        "checkpointed run failed: {:?}",
        incremental
    );
    let a = fs::read(dir.join("full.jsonl")).expect("read full output");
    let b = fs::read(dir.join("incr.jsonl")).expect("read incremental output");
    assert_eq!(
        a, b,
        "checkpointed output must equal the uninterrupted output"
    );
    assert!(
        ckpt.join("checkpoint.log").exists(),
        "incremental delta log missing"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn recover_after_crash_from_checkpoint() {
    let dir = temp_dir("recover");
    let input = generate(&dir, 4000);
    let full = run_engine(&input, &dir, "full", None, None);
    assert!(full.status.success(), "full run failed: {:?}", full);
    let ckpt = dir.join("ckpt");
    let crashed = run_engine(&input, &dir, "crashed", Some((&ckpt, 600)), Some(1));
    assert!(
        !crashed.status.success(),
        "crash hook must abort the process"
    );
    let resumed = run_engine(&input, &dir, "resumed", Some((&ckpt, 600)), None);
    assert!(
        resumed.status.success(),
        "resumed run failed: {:?}",
        resumed
    );
    let expected = fs::read(dir.join("full.jsonl")).expect("read full output");
    let actual = fs::read(dir.join("resumed.jsonl")).expect("read resumed output");
    assert_eq!(
        expected, actual,
        "recovered output must equal the uninterrupted output"
    );
    let metrics = fs::read_to_string(dir.join("resumed-metrics.json")).expect("read metrics");
    assert!(
        metrics.contains("\"events_read\":4000"),
        "events_read must cover the full stream: {metrics}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn bounded_queue_backpressure_is_deterministic() {
    let dir = temp_dir("bounded");
    let input = generate(&dir, 8000);
    let ckpt_a = dir.join("ckpt-a");
    let ckpt_b = dir.join("ckpt-b");
    let a = run_engine(&input, &dir, "a", Some((&ckpt_a, 250)), None);
    let b = run_engine(&input, &dir, "b", Some((&ckpt_b, 250)), None);
    assert!(a.status.success(), "run a failed: {:?}", a);
    assert!(b.status.success(), "run b failed: {:?}", b);
    let out_a = fs::read(dir.join("a.jsonl")).expect("read a");
    let out_b = fs::read(dir.join("b.jsonl")).expect("read b");
    assert_eq!(out_a, out_b, "bounded queue runs must be byte-identical");
    let metrics = fs::read_to_string(dir.join("a-metrics.json")).expect("read metrics");
    assert!(
        metrics.contains("\"events_read\":8000"),
        "events_read mismatch: {metrics}"
    );
    let _ = fs::remove_dir_all(&dir);
}
