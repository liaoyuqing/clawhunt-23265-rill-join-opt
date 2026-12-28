//! End-to-end tests for the Rill engine.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_ID: AtomicU64 = AtomicU64::new(0);

fn fresh_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "rill-test-{}-{}-{}",
        std::process::id(),
        tag,
        NEXT_ID.fetch_add(1, Ordering::SeqCst)
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn rill() -> Command {
    Command::new(env!("CARGO_BIN_EXE_rill"))
}

fn generate(dir: &Path, events: u64, seed: u64, windows: u64, hot_bps: u32) -> PathBuf {
    let input = dir.join("events.jsonl");
    let output = rill()
        .arg("gen")
        .args([
            "--seed",
            &seed.to_string(),
            "--events",
            &events.to_string(),
            "--partitions",
            "3",
            "--windows",
            &windows.to_string(),
            "--hot-partition-bps",
            &hot_bps.to_string(),
            "--out",
        ])
        .arg(&input)
        .output()
        .unwrap();
    assert!(output.status.success(), "gen failed: {output:?}");
    input
}

fn run_engine(
    input: &Path,
    output: &Path,
    metrics: &Path,
    checkpoint_dir: Option<&Path>,
    checkpoint_every: u64,
    crash_at: Option<u64>,
) -> Output {
    let mut command = rill();
    command
        .arg("run")
        .arg("--input")
        .arg(input)
        .arg("--output")
        .arg(output)
        .arg("--metrics")
        .arg(metrics)
        .args([
            "--partitions",
            "3",
            "--window-ms",
            "30000",
            "--lateness-ms",
            "5000",
        ]);
    if let Some(dir) = checkpoint_dir {
        command
            .arg("--checkpoint-dir")
            .arg(dir)
            .args(["--checkpoint-every", &checkpoint_every.to_string()]);
    }
    if let Some(limit) = crash_at {
        command.env("RILL_CRASH_AT_CHECKPOINT", limit.to_string());
    } else {
        command.env_remove("RILL_CRASH_AT_CHECKPOINT");
    }
    command.output().unwrap()
}

fn json_number(text: &str, key: &str) -> u64 {
    let needle = format!("\"{key}\":");
    let start = text
        .find(&needle)
        .unwrap_or_else(|| panic!("missing {key}"))
        + needle.len();
    let digits: String = text[start..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits.parse().unwrap()
}

fn json_array(text: &str, key: &str) -> String {
    let needle = format!("\"{key}\":[");
    let start = text
        .find(&needle)
        .unwrap_or_else(|| panic!("missing {key}"))
        + needle.len()
        - 1;
    let tail = &text[start..];
    let end = tail.find(']').unwrap();
    tail[..=end].to_string()
}

fn assert_same_counters(left: &str, right: &str) {
    for key in [
        "events_read",
        "duplicates",
        "late_dropped",
        "join_rows",
        "unmatched_orders",
        "unmatched_payments",
    ] {
        assert_eq!(
            json_number(left, key),
            json_number(right, key),
            "counter {key}"
        );
    }
    assert_eq!(
        json_array(left, "late_by_partition"),
        json_array(right, "late_by_partition")
    );
}

#[test]
fn checkpoint_crash_recovery_matches_uninterrupted() {
    let dir = fresh_dir("crash-recover");
    let input = generate(&dir, 4000, 11, 4, 0);
    let plain_output = dir.join("plain.jsonl");
    let plain_metrics = dir.join("plain.json");
    let plain = run_engine(&input, &plain_output, &plain_metrics, None, 0, None);
    assert!(plain.status.success(), "{plain:?}");
    let checkpoint_dir = dir.join("ckpt");
    let crashed = run_engine(
        &input,
        &dir.join("crashed.jsonl"),
        &dir.join("crashed.json"),
        Some(&checkpoint_dir),
        500,
        Some(2),
    );
    assert!(
        !crashed.status.success(),
        "expected abort at second checkpoint"
    );
    let crashed_again = run_engine(
        &input,
        &dir.join("crashed2.jsonl"),
        &dir.join("crashed2.json"),
        Some(&checkpoint_dir),
        500,
        Some(1),
    );
    assert!(!crashed_again.status.success(), "expected abort on resume");
    let final_output = dir.join("final.jsonl");
    let final_metrics = dir.join("final.json");
    let done = run_engine(
        &input,
        &final_output,
        &final_metrics,
        Some(&checkpoint_dir),
        500,
        None,
    );
    assert!(done.status.success(), "{done:?}");
    assert_eq!(
        fs::read(&plain_output).unwrap(),
        fs::read(&final_output).unwrap(),
        "recovered output must match uninterrupted output"
    );
    let plain_text = fs::read_to_string(&plain_metrics).unwrap();
    let final_text = fs::read_to_string(&final_metrics).unwrap();
    assert_same_counters(&plain_text, &final_text);
    assert_eq!(json_number(&final_text, "checkpoints"), 8);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn recover_after_crash_at_every_checkpoint_boundary() {
    let dir = fresh_dir("crash-multi");
    let input = generate(&dir, 2000, 5, 4, 6000);
    let plain_output = dir.join("plain.jsonl");
    let plain_metrics = dir.join("plain.json");
    let plain = run_engine(&input, &plain_output, &plain_metrics, None, 0, None);
    assert!(plain.status.success(), "{plain:?}");
    let checkpoint_dir = dir.join("ckpt");
    for (round, limit) in [1u64, 1, 2].into_iter().enumerate() {
        let crashed = run_engine(
            &input,
            &dir.join(format!("crash-{round}.jsonl")),
            &dir.join(format!("crash-{round}.json")),
            Some(&checkpoint_dir),
            500,
            Some(limit),
        );
        assert!(!crashed.status.success(), "round {round} should abort");
    }
    let final_output = dir.join("final.jsonl");
    let final_metrics = dir.join("final.json");
    let done = run_engine(
        &input,
        &final_output,
        &final_metrics,
        Some(&checkpoint_dir),
        500,
        None,
    );
    assert!(done.status.success(), "{done:?}");
    assert_eq!(
        fs::read(&plain_output).unwrap(),
        fs::read(&final_output).unwrap()
    );
    let plain_text = fs::read_to_string(&plain_metrics).unwrap();
    let final_text = fs::read_to_string(&final_metrics).unwrap();
    assert_same_counters(&plain_text, &final_text);
    assert_eq!(json_number(&final_text, "checkpoints"), 4);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn crash_at_checkpoint_aborts_before_writing_output() {
    let dir = fresh_dir("crash-early");
    let input = generate(&dir, 1000, 3, 4, 0);
    let plain_output = dir.join("plain.jsonl");
    let plain_metrics = dir.join("plain.json");
    let plain = run_engine(&input, &plain_output, &plain_metrics, None, 0, None);
    assert!(plain.status.success(), "{plain:?}");
    let checkpoint_dir = dir.join("ckpt");
    let crash_output = dir.join("crash.jsonl");
    let crashed = run_engine(
        &input,
        &crash_output,
        &dir.join("crash.json"),
        Some(&checkpoint_dir),
        100,
        Some(1),
    );
    assert!(!crashed.status.success(), "expected non-zero abort exit");
    assert!(!crash_output.exists(), "aborted run must not write output");
    assert!(checkpoint_dir.join("journal.bin").exists());
    let final_output = dir.join("final.jsonl");
    let final_metrics = dir.join("final.json");
    let done = run_engine(
        &input,
        &final_output,
        &final_metrics,
        Some(&checkpoint_dir),
        100,
        None,
    );
    assert!(done.status.success(), "{done:?}");
    assert_eq!(
        fs::read(&plain_output).unwrap(),
        fs::read(&final_output).unwrap()
    );
    let plain_text = fs::read_to_string(&plain_metrics).unwrap();
    let final_text = fs::read_to_string(&final_metrics).unwrap();
    assert_same_counters(&plain_text, &final_text);
    assert_eq!(json_number(&final_text, "checkpoints"), 10);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn bounded_checkpoint_queue_drains_backpressure_jobs() {
    let dir = fresh_dir("queue");
    let input = generate(&dir, 64, 9, 2, 0);
    let plain_output = dir.join("plain.jsonl");
    let plain_metrics = dir.join("plain.json");
    let plain = run_engine(&input, &plain_output, &plain_metrics, None, 0, None);
    assert!(plain.status.success(), "{plain:?}");
    let checkpoint_dir = dir.join("ckpt");
    let output = dir.join("queued.jsonl");
    let metrics = dir.join("queued.json");
    let done = run_engine(&input, &output, &metrics, Some(&checkpoint_dir), 1, None);
    assert!(done.status.success(), "{done:?}");
    assert_eq!(fs::read(&plain_output).unwrap(), fs::read(&output).unwrap());
    let plain_text = fs::read_to_string(&plain_metrics).unwrap();
    let queued_text = fs::read_to_string(&metrics).unwrap();
    assert_same_counters(&plain_text, &queued_text);
    assert_eq!(json_number(&queued_text, "checkpoints"), 64);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn late_duplicate_and_window_close_semantics_are_exact() {
    let dir = fresh_dir("semantics");
    let input = dir.join("input.jsonl");
    let lines = [
        r#"{"s":"o","p":0,"q":0,"t":1000,"k":1,"a":10}"#,
        r#"{"s":"o","p":0,"q":1,"t":1500,"k":1,"a":5}"#,
        r#"{"s":"p","p":0,"q":2,"t":1600,"k":1,"a":7}"#,
        r#"{"s":"o","p":0,"q":2,"t":5000,"k":1,"a":99}"#,
        r#"{"s":"o","p":0,"q":3,"t":1400,"k":1,"a":100}"#,
        r#"{"s":"o","p":0,"q":4,"t":2500,"k":1,"a":1}"#,
        r#"{"s":"p","p":1,"q":0,"t":1000,"k":1,"a":3}"#,
        r#"{"s":"o","p":1,"q":1,"t":2600,"k":2,"a":4}"#,
    ];
    fs::write(&input, format!("{}\n", lines.join("\n"))).unwrap();
    let output = dir.join("out.jsonl");
    let metrics = dir.join("metrics.json");
    let result = rill()
        .arg("run")
        .arg("--input")
        .arg(&input)
        .arg("--output")
        .arg(&output)
        .arg("--metrics")
        .arg(&metrics)
        .args([
            "--partitions",
            "2",
            "--window-ms",
            "1000",
            "--lateness-ms",
            "100",
        ])
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
    assert_eq!(
        fs::read_to_string(&output).unwrap(),
        "{\"w\":2000,\"k\":1,\"p\":0,\"os\":0,\"oc\":2,\"pc\":1,\"oa\":15,\"pa\":7}\n"
    );
    let text = fs::read_to_string(&metrics).unwrap();
    assert_eq!(json_number(&text, "events_read"), 8);
    assert_eq!(json_number(&text, "duplicates"), 1);
    assert_eq!(json_number(&text, "late_dropped"), 1);
    assert_eq!(json_array(&text, "late_by_partition"), "[1,0]");
    assert_eq!(json_number(&text, "join_rows"), 1);
    assert_eq!(json_number(&text, "unmatched_orders"), 2);
    assert_eq!(json_number(&text, "unmatched_payments"), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn non_canonical_field_order_matches_canonical_and_runs_are_deterministic() {
    let dir = fresh_dir("noncanonical");
    let canonical = dir.join("canonical.jsonl");
    let spaced = dir.join("spaced.jsonl");
    fs::write(
        &canonical,
        concat!(
            "{\"s\":\"o\",\"p\":0,\"q\":0,\"t\":1000,\"k\":7,\"a\":10}\n",
            "{\"s\":\"p\",\"p\":0,\"q\":1,\"t\":1100,\"k\":7,\"a\":-4}\n",
            "\n",
            "{\"s\":\"o\",\"p\":0,\"q\":2,\"t\":4000,\"k\":8,\"a\":1}\n"
        ),
    )
    .unwrap();
    fs::write(
        &spaced,
        concat!(
            "{ \"a\": 10, \"t\": 1000, \"k\": 7, \"s\": \"o\", \"q\": 0, \"p\": 0 }\n",
            "{ \"s\": \"p\", \"p\": 0, \"q\": 1, \"t\": 1100, \"k\": 7, \"a\": -4 }\n",
            "{\"s\":\"o\",\"p\":0,\"q\":2,\"t\":4000,\"k\":8,\"a\":1}\n"
        ),
    )
    .unwrap();
    let mut outputs = Vec::new();
    for (index, input) in [&canonical, &spaced].into_iter().enumerate() {
        let output = dir.join(format!("out-{index}.jsonl"));
        let metrics = dir.join(format!("metrics-{index}.json"));
        let result = rill()
            .arg("run")
            .arg("--input")
            .arg(input)
            .arg("--output")
            .arg(&output)
            .arg("--metrics")
            .arg(&metrics)
            .args([
                "--partitions",
                "1",
                "--window-ms",
                "1000",
                "--lateness-ms",
                "0",
            ])
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
        outputs.push(fs::read_to_string(&output).unwrap());
    }
    assert_eq!(outputs[0], outputs[1]);
    assert_eq!(
        outputs[0],
        "{\"w\":2000,\"k\":7,\"p\":0,\"os\":0,\"oc\":1,\"pc\":1,\"oa\":10,\"pa\":-4}\n"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn invalid_input_and_bad_arguments_exit_nonzero() {
    let dir = fresh_dir("invalid");
    let bad_input = dir.join("bad.jsonl");
    fs::write(
        &bad_input,
        "{\"s\":\"o\",\"p\":0,\"q\":0,\"t\":1,\"k\":1,\"a\":1}\nnot json\n",
    )
    .unwrap();
    let output = dir.join("out.jsonl");
    let metrics = dir.join("metrics.json");
    let bad = rill()
        .arg("run")
        .arg("--input")
        .arg(&bad_input)
        .arg("--output")
        .arg(&output)
        .arg("--metrics")
        .arg(&metrics)
        .output()
        .unwrap();
    assert!(!bad.status.success());
    let good_input = dir.join("good.jsonl");
    fs::write(
        &good_input,
        "{\"s\":\"o\",\"p\":3,\"q\":0,\"t\":1,\"k\":1,\"a\":1}\n",
    )
    .unwrap();
    let out_of_range = rill()
        .arg("run")
        .arg("--input")
        .arg(&good_input)
        .arg("--output")
        .arg(&output)
        .arg("--metrics")
        .arg(&metrics)
        .args(["--partitions", "2"])
        .output()
        .unwrap();
    assert!(!out_of_range.status.success());
    let missing_dir = rill()
        .arg("run")
        .arg("--input")
        .arg(&good_input)
        .arg("--output")
        .arg(&output)
        .arg("--metrics")
        .arg(&metrics)
        .args(["--checkpoint-every", "10"])
        .output()
        .unwrap();
    assert!(!missing_dir.status.success());
    let missing_input = rill()
        .arg("run")
        .arg("--input")
        .arg(dir.join("does-not-exist.jsonl"))
        .arg("--output")
        .arg(&output)
        .arg("--metrics")
        .arg(&metrics)
        .output()
        .unwrap();
    assert!(!missing_input.status.success());
    let _ = fs::remove_dir_all(&dir);
}
