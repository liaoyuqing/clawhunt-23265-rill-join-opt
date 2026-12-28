#!/usr/bin/env python3
"""Interleaved benchmark harness for Rill.

Generates a fixed-seed 3M-event stream with the trusted baseline generator,
computes the expected result once with the independent oracle, then runs the
trusted baseline and the candidate engine in alternating order (2 warmups, 5
measured rounds). Exposes a hot-partition scenario for the rubric as well.
"""

import argparse
import hashlib
import json
import os
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
COUNTER_KEYS = [
    "events_read",
    "duplicates",
    "late_dropped",
    "late_by_partition",
    "join_rows",
    "unmatched_orders",
    "unmatched_payments",
]


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def parse_cpus(text):
    if not text:
        return None
    return sorted({int(x) for x in text.replace(",", " ").split() if x.strip()})


def pin(cpus):
    if not cpus:
        return None

    def _pin():
        os.sched_setaffinity(0, set(cpus))

    return _pin


def run_cmd(cmd, timeout=900, cpus=None):
    t0 = time.time()
    try:
        p = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
            preexec_fn=pin(cpus),
        )
        return (
            p.returncode,
            p.stdout.decode("utf-8", "replace"),
            p.stderr.decode("utf-8", "replace"),
            time.time() - t0,
        )
    except subprocess.TimeoutExpired:
        return -999, "", "timeout", time.time() - t0


def run_engine(binary, events_file, out_file, metrics_file, ckpt_dir, partitions, window_ms, lateness_ms, every, cpus):
    cmd = [
        binary,
        "run",
        "--input",
        str(events_file),
        "--output",
        str(out_file),
        "--metrics",
        str(metrics_file),
        "--partitions",
        str(partitions),
        "--window-ms",
        str(window_ms),
        "--lateness-ms",
        str(lateness_ms),
    ]
    if ckpt_dir is not None:
        cmd += ["--checkpoint-dir", str(ckpt_dir), "--checkpoint-every", str(every)]
    rc, so, se, wall = run_cmd(cmd, timeout=900, cpus=cpus)
    metrics = None
    if rc == 0 and Path(metrics_file).exists():
        try:
            metrics = json.loads(Path(metrics_file).read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            metrics = None
    out_sha = sha256_file(out_file) if rc == 0 and Path(out_file).exists() else None
    return rc, metrics, out_sha, wall, se[-400:]


def subset(metrics):
    keys = [
        "events_read",
        "duplicates",
        "late_dropped",
        "late_by_partition",
        "join_rows",
        "unmatched_orders",
        "unmatched_payments",
        "checkpoints",
        "elapsed_ms",
        "throughput_events_per_sec",
        "join_latency_p99_ms",
        "checkpoint_pause_p99_ms",
        "peak_rss_kb",
    ]
    return {k: metrics.get(k) for k in keys}


def median_metric(runs, key):
    vals = [r["metrics"][key] for r in runs if r.get("metrics") and key in r["metrics"]]
    return statistics.median(vals) if vals else None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--candidate", required=True)
    ap.add_argument("--baseline-bin", required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--cpus", default="")
    ap.add_argument("--events", type=int, default=3000000)
    ap.add_argument("--partitions", type=int, default=3)
    ap.add_argument("--window-ms", type=int, default=30000)
    ap.add_argument("--lateness-ms", type=int, default=5000)
    ap.add_argument("--checkpoint-every", type=int, default=100000)
    ap.add_argument("--rounds", type=int, default=5)
    ap.add_argument("--warmups", type=int, default=2)
    ap.add_argument("--hot-events", type=int, default=600000)
    ap.add_argument("--skip-oracle", action="store_true")
    args = ap.parse_args()
    cpus = parse_cpus(args.cpus)
    work = Path(args.work)
    work.mkdir(parents=True, exist_ok=True)
    cand = args.candidate
    base_bin = args.baseline_bin
    blocking = []
    setup = []

    events_file = work / "events.jsonl"
    print("[bench] generating dataset events=%d partitions=%d" % (args.events, args.partitions), flush=True)
    rc, so, se, dt = run_cmd(
        [
            base_bin,
            "gen",
            "--seed",
            "424242",
            "--events",
            str(args.events),
            "--partitions",
            str(args.partitions),
            "--windows",
            "100",
            "--out",
            str(events_file),
        ],
        timeout=300,
        cpus=cpus,
    )
    if rc != 0:
        print("dataset generation failed", se[-500:], flush=True)
        return 2
    print("[bench] dataset bytes=%d gen_seconds=%.2f" % (events_file.stat().st_size, dt), flush=True)

    expected_out = work / "expected.jsonl"
    expected_counters_file = work / "expected.json"
    oracle_res = None
    expected_counters = None
    expected_sha = None
    if not args.skip_oracle:
        print("[bench] running independent oracle on full dataset", flush=True)
        rc, so, se, dt = run_cmd(
            [
                sys.executable,
                str(HERE / "oracle.py"),
                "--input",
                str(events_file),
                "--output",
                str(expected_out),
                "--counters",
                str(expected_counters_file),
                "--partitions",
                str(args.partitions),
                "--window-ms",
                str(args.window_ms),
                "--lateness-ms",
                str(args.lateness_ms),
            ],
            timeout=900,
            cpus=cpus,
        )
        oracle_res = {"exit": rc, "seconds": round(dt, 2), "stdout": so[-200:], "stderr": se[-400:]}
        if rc != 0:
            blocking.append("oracle failed on benchmark dataset")
            print("[bench] oracle failed", se[-400:], flush=True)
        else:
            expected_counters = json.loads(expected_counters_file.read_text(encoding="utf-8"))
            expected_sha = sha256_file(expected_out)
            print("[bench] oracle done seconds=%.2f join_rows=%s" % (dt, expected_counters["join_rows"]), flush=True)
            expected_out.unlink()
            expected_counters_file.unlink()

    def check_run(run):
        if run["rc"] != 0 or run["metrics"] is None:
            return "exit=%s stderr=%s" % (run["rc"], run["stderr"])
        if expected_counters is not None:
            for k in COUNTER_KEYS:
                if run["metrics"].get(k) != expected_counters[k]:
                    return "metrics %s expected %r got %r" % (k, expected_counters[k], run["metrics"].get(k))
            if run["out_sha"] != expected_sha:
                return "output sha differs from oracle"
        return None

    def benchmark_round(tag, binary, i):
        d = work / ("run_%s_%d" % (tag, i))
        if d.exists():
            shutil.rmtree(d)
        d.mkdir(parents=True)
        out = d / "out.jsonl"
        met = d / "metrics.json"
        ck = d / "ckpt"
        rc, metrics, out_sha, wall, err = run_engine(
            binary,
            events_file,
            out,
            met,
            ck,
            args.partitions,
            args.window_ms,
            args.lateness_ms,
            args.checkpoint_every,
            cpus,
        )
        run = {
            "round": i,
            "rc": rc,
            "wall_s": round(wall, 3),
            "out_sha": out_sha,
            "metrics": subset(metrics) if metrics else None,
            "stderr": err,
        }
        detail = check_run(run)
        if detail:
            run["error"] = detail
        shutil.rmtree(d, ignore_errors=True)
        return run

    base_runs = []
    cand_runs = []
    print("[bench] warmups=%d rounds=%d" % (args.warmups, args.rounds), flush=True)
    for i in range(args.warmups):
        for tag, binary, bucket in (("base", base_bin, base_runs), ("cand", cand, cand_runs)):
            run = benchmark_round(tag + "_w", binary, i)
            if run.get("error"):
                print("[bench] warmup %s: %s" % (tag, run["error"]), flush=True)
                blocking.append("warmup %s: %s" % (tag, run["error"]))
    for i in range(args.rounds):
        order = [("base", base_bin, base_runs), ("cand", cand, cand_runs)]
        if i % 2 == 1:
            order.reverse()
        for tag, binary, bucket in order:
            run = benchmark_round(tag, binary, i)
            bucket.append(run)
            if run.get("error"):
                print("[bench] measured %s round %d: %s" % (tag, i, run["error"]), flush=True)
                blocking.append("measured %s round %d: %s" % (tag, i, run["error"]))
            else:
                m = run["metrics"]
                print(
                    "[bench] %s round %d wall=%.3fs throughput=%.1f lat_p99=%.3f pause_p99=%.3f rss_kb=%s"
                    % (
                        tag,
                        i,
                        run["wall_s"],
                        m["throughput_events_per_sec"],
                        m["join_latency_p99_ms"],
                        m["checkpoint_pause_p99_ms"],
                        m["peak_rss_kb"],
                    ),
                    flush=True,
                )

    b_med = {k: median_metric(base_runs, k) for k in ("throughput_events_per_sec", "join_latency_p99_ms", "checkpoint_pause_p99_ms", "peak_rss_kb", "elapsed_ms")}
    c_med = {k: median_metric(cand_runs, k) for k in ("throughput_events_per_sec", "join_latency_p99_ms", "checkpoint_pause_p99_ms", "peak_rss_kb", "elapsed_ms")}

    def ratio(c, b, higher_better=False):
        if c is None or b is None:
            return None
        if higher_better:
            return round(c / b, 4) if b > 0 else None
        if b == 0:
            return 0.0 if c == 0 else None
        return round(c / b, 4)

    ratios = {
        "throughput": ratio(c_med["throughput_events_per_sec"], b_med["throughput_events_per_sec"], higher_better=True),
        "join_latency_p99": ratio(c_med["join_latency_p99_ms"], b_med["join_latency_p99_ms"]),
        "checkpoint_pause_p99": ratio(c_med["checkpoint_pause_p99_ms"], b_med["checkpoint_pause_p99_ms"]),
        "peak_rss": ratio(c_med["peak_rss_kb"], b_med["peak_rss_kb"]),
    }

    # Hot partition scenario: 90 percent of events land in partition 0.
    hot_events = work / "hot_events.jsonl"
    print("[bench] hot-partition scenario events=%d" % args.hot_events, flush=True)
    rc, so, se, _ = run_cmd(
        [
            base_bin,
            "gen",
            "--seed",
            "424243",
            "--events",
            str(args.hot_events),
            "--partitions",
            str(args.partitions),
            "--windows",
            "20",
            "--hot-partition-bps",
            "9000",
            "--out",
            str(hot_events),
        ],
        timeout=300,
        cpus=cpus,
    )
    if rc != 0:
        blocking.append("hot dataset generation failed")
    hot_exp_out = work / "hot_expected.jsonl"
    hot_exp_counters_file = work / "hot_expected.json"
    hot_expected = None
    hot_expected_sha = None
    if not args.skip_oracle and rc == 0:
        rc2, so2, se2, _ = run_cmd(
            [
                sys.executable,
                str(HERE / "oracle.py"),
                "--input",
                str(hot_events),
                "--output",
                str(hot_exp_out),
                "--counters",
                str(hot_exp_counters_file),
                "--partitions",
                str(args.partitions),
                "--window-ms",
                str(args.window_ms),
                "--lateness-ms",
                str(args.lateness_ms),
            ],
            timeout=600,
            cpus=cpus,
        )
        if rc2 == 0:
            hot_expected = json.loads(hot_exp_counters_file.read_text(encoding="utf-8"))
            hot_expected_sha = sha256_file(hot_exp_out)
            hot_exp_out.unlink()
            hot_exp_counters_file.unlink()
        else:
            blocking.append("oracle failed on hot dataset")

    hot_runs = {"base": [], "cand": []}
    for i in range(3):
        for tag, binary in (("base", base_bin), ("cand", cand)):
            d = work / ("hot_%s_%d" % (tag, i))
            if d.exists():
                shutil.rmtree(d)
            d.mkdir(parents=True)
            out = d / "out.jsonl"
            met = d / "metrics.json"
            ck = d / "ckpt"
            rc, metrics, out_sha, wall, err = run_engine(
                binary,
                hot_events,
                out,
                met,
                ck,
                args.partitions,
                args.window_ms,
                args.lateness_ms,
                args.checkpoint_every,
                cpus,
            )
            detail = None
            if rc != 0 or metrics is None:
                detail = "exit=%s err=%s" % (rc, err)
            elif hot_expected is not None:
                for k in COUNTER_KEYS:
                    if metrics.get(k) != hot_expected[k]:
                        detail = "metrics %s mismatch" % k
                        break
                if detail is None and out_sha != hot_expected_sha:
                    detail = "hot output sha differs from oracle"
            if detail:
                blocking.append("hot run %s round %d: %s" % (tag, i, detail))
            hot_runs[tag].append(
                {
                    "round": i,
                    "rc": rc,
                    "wall_s": round(wall, 3),
                    "out_sha": out_sha,
                    "metrics": subset(metrics) if metrics else None,
                    "error": detail,
                }
            )
            shutil.rmtree(d, ignore_errors=True)
    hot_base_tp = median_metric(hot_runs["base"], "throughput_events_per_sec")
    hot_cand_tp = median_metric(hot_runs["cand"], "throughput_events_per_sec")
    hot_ratio = None
    if hot_base_tp and hot_cand_tp:
        hot_ratio = round(hot_cand_tp / hot_base_tp, 4)
    for p in (events_file, hot_events):
        if p.exists():
            p.unlink()

    out = {
        "config": {
            "events": args.events,
            "partitions": args.partitions,
            "window_ms": args.window_ms,
            "lateness_ms": args.lateness_ms,
            "checkpoint_every": args.checkpoint_every,
            "rounds": args.rounds,
            "warmups": args.warmups,
            "cpus": cpus,
        },
        "candidate_sha256": sha256_file(cand),
        "baseline_bin_sha256": sha256_file(base_bin),
        "oracle": oracle_res,
        "expected_output_sha256": expected_sha,
        "runs": {"baseline": base_runs, "candidate": cand_runs},
        "medians": {"baseline": b_med, "candidate": c_med},
        "ratios": ratios,
        "hot_partition": {
            "events": args.hot_events,
            "hot_partition_bps": 9000,
            "baseline_throughput": hot_base_tp,
            "candidate_throughput": hot_cand_tp,
            "throughput_ratio": hot_ratio,
            "runs": hot_runs,
        },
        "blocking": blocking,
    }
    Path(args.out).write_text(json.dumps(out, indent=1), encoding="utf-8")
    print("[bench] ratios=" + json.dumps(ratios), flush=True)
    print("[bench] hot_ratio=%s blocking=%d" % (hot_ratio, len(blocking)), flush=True)
    for b in blocking[:10]:
        print("BLOCK:", b, flush=True)
    return 0 if not blocking else 1


if __name__ == "__main__":
    sys.exit(main())
