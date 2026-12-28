#!/usr/bin/env python3
"""Correctness, edge-case, determinism and crash-recovery verification for Rill.

Expected results are computed by the independent Python oracle. The trusted
baseline binary is used only to generate test datasets.
"""

import argparse
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from oracle import format_row, run_stream  # noqa: E402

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


def run_cmd(cmd, timeout=120, env=None):
    t0 = time.time()
    try:
        p = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
            env=env,
        )
        return (
            p.returncode,
            p.stdout.decode("utf-8", "replace"),
            p.stderr.decode("utf-8", "replace"),
            time.time() - t0,
        )
    except subprocess.TimeoutExpired:
        return -999, "", "timeout", time.time() - t0


def gen(base_bin, out, seed, events, partitions, windows, hot_bps=0):
    cmd = [
        base_bin,
        "gen",
        "--seed",
        str(seed),
        "--events",
        str(events),
        "--partitions",
        str(partitions),
        "--windows",
        str(windows),
        "--out",
        str(out),
    ]
    if hot_bps:
        cmd += ["--hot-partition-bps", str(hot_bps)]
    rc, so, se, _ = run_cmd(cmd, timeout=180)
    if rc != 0:
        raise RuntimeError("trusted generator failed: %s %s" % (so[-500:], se[-500:]))


def oracle_expected(lines, partitions, window_ms, lateness_ms, write_to=None):
    counters, rows = run_stream(
        lines,
        partitions=partitions,
        window_ms=window_ms,
        lateness_ms=lateness_ms,
        keep_rows=write_to is not None,
    )
    expected_bytes = None
    if write_to is not None:
        with open(write_to, "w", encoding="utf-8") as f:
            for r in rows:
                f.write(format_row(r))
        with open(write_to, "rb") as f:
            expected_bytes = f.read()
    return counters, expected_bytes


def compare_metrics(actual, expected):
    got = {}
    for k in COUNTER_KEYS:
        if k not in actual:
            return False, "metrics missing key %s" % k
        got[k] = actual[k]
    for k in COUNTER_KEYS:
        if got[k] != expected[k]:
            return False, "%s expected %r got %r" % (k, expected[k], got[k])
    return True, ""


def run_candidate_case(cand, work, name, lines, partitions, window_ms, lateness_ms):
    d = work / name
    d.mkdir(parents=True, exist_ok=True)
    inp = d / "events.jsonl"
    with open(inp, "w", encoding="utf-8") as f:
        for ln in lines:
            f.write(ln + "\n")
    outp = d / "expected.jsonl"
    expected_counters, expected_bytes = oracle_expected(
        lines, partitions, window_ms, lateness_ms, write_to=outp
    )
    out = d / "out.jsonl"
    met = d / "metrics.json"
    for p in (out, met):
        if p.exists():
            p.unlink()
    rc, so, se, dt = run_cmd(
        [
            cand,
            "run",
            "--input",
            str(inp),
            "--output",
            str(out),
            "--metrics",
            str(met),
            "--partitions",
            str(partitions),
            "--window-ms",
            str(window_ms),
            "--lateness-ms",
            str(lateness_ms),
        ],
        timeout=120,
    )
    res = {
        "name": name,
        "exit": rc,
        "elapsed_s": round(dt, 3),
        "expected_sha256": hashlib.sha256(expected_bytes).hexdigest(),
        "actual_sha256": None,
        "output_match": False,
        "counters_match": False,
        "detail": "",
    }
    if rc != 0:
        res["detail"] = "candidate exit %s: %s" % (rc, (se or so)[-300:])
        return res
    if not out.exists():
        res["detail"] = "candidate produced no output file"
        return res
    actual_bytes = out.read_bytes()
    res["actual_sha256"] = hashlib.sha256(actual_bytes).hexdigest()
    res["output_match"] = actual_bytes == expected_bytes
    if not met.exists():
        res["detail"] = "candidate produced no metrics file"
        return res
    try:
        metrics = json.loads(met.read_text(encoding="utf-8"))
    except Exception as e:  # noqa: BLE001
        res["detail"] = "metrics not valid json: %s" % e
        return res
    okm, detail = compare_metrics(metrics, expected_counters)
    res["counters_match"] = okm
    if not okm:
        res["detail"] = detail
    if not res["output_match"]:
        res["detail"] = (res["detail"] + "; " if res["detail"] else "") + "output bytes differ"
    return res


def scaled_cases(cand, base_bin, work):
    cases = []
    total = 100
    for i in range(total):
        seed = i + 1
        events = 600 + (seed * 37) % 3400
        partitions = 1 + seed % 4
        windows = 1 + seed % 8
        hot_bps = 8000 if seed % 3 == 0 else 0
        window_ms = [30000, 15000, 10000][seed % 3]
        lateness_ms = [0, 1000, 5000, 9000][seed % 4]
        name = "case_%03d" % seed
        d = work / "gen"
        d.mkdir(parents=True, exist_ok=True)
        src = d / (name + ".jsonl")
        gen(base_bin, src, seed, events, partitions, windows, hot_bps)
        lines = src.read_text(encoding="utf-8").splitlines()
        if seed % 5 == 0 and len(lines) > 10:
            for frac in (4, 2, 3):
                pos = (len(lines) * frac) // 8
                lines.insert(pos, lines[pos])
        if seed % 7 == 0 and len(lines) > 3:
            lines = lines + lines[:2]
        res = run_candidate_case(
            cand, work, name, lines, partitions, window_ms, lateness_ms
        )
        res.update(
            {
                "seed": seed,
                "events": len(lines),
                "partitions": partitions,
                "windows": windows,
                "hot_partition_bps": hot_bps,
                "window_ms": window_ms,
                "lateness_ms": lateness_ms,
            }
        )
        cases.append(res)
    return cases


def edge_defs():
    def E(side, p, q, t, k, a):
        return '{"s":"%s","p":%d,"q":%d,"t":%d,"k":%d,"a":%d}' % (
            side,
            p,
            q,
            t,
            k,
            a,
        )

    return [
        ("edge_empty_input", [], 1, 30000, 5000),
        ("edge_single_order", [E("o", 0, 0, 30000, 5, 10)], 1, 30000, 5000),
        (
            "edge_watermark_boundary",
            [
                E("o", 0, 0, 100000, 1, 1),
                E("o", 0, 1, 94999, 2, 2),
                E("o", 0, 2, 95000, 3, 3),
                E("p", 0, 3, 95001, 3, 4),
            ],
            1,
            30000,
            5000,
        ),
        (
            "edge_window_boundaries",
            [
                E("o", 0, 0, 0, 11, 1),
                E("p", 0, 1, 0, 11, 2),
                E("o", 0, 2, 29999, 12, 3),
                E("p", 0, 3, 30000, 12, 4),
                E("o", 0, 4, 59999, 13, 5),
                E("p", 0, 5, 60000, 13, 6),
            ],
            1,
            30000,
            100000,
        ),
        (
            "edge_duplicate_seq",
            [
                E("o", 0, 0, 1000, 1, 5),
                E("p", 0, 1, 1001, 1, 6),
                E("o", 0, 0, 1000, 1, 5),
                E("p", 0, 1, 1001, 1, 6),
                E("o", 0, 0, 2000, 2, 7),
            ],
            1,
            30000,
            5000,
        ),
        (
            "edge_payment_before_order",
            [
                E("p", 0, 0, 30001, 7, 40),
                E("o", 0, 1, 30000, 7, 100),
            ],
            1,
            30000,
            5000,
        ),
        (
            "edge_hot_key_counts",
            sum(
                [
                    [E("o", 1, 2 * i, 1000 + i, 9, 1), E("p", 1, 2 * i + 1, 1001 + i, 9, 2)]
                    for i in range(25)
                ],
                [],
            ),
            2,
            30000,
            5000,
        ),
        (
            "edge_lateness_zero",
            [
                E("o", 0, 0, 50000, 1, 1),
                E("o", 0, 1, 49999, 2, 1),
                E("o", 0, 2, 50000, 3, 1),
                E("p", 0, 3, 50000, 3, 2),
            ],
            1,
            30000,
            0,
        ),
        (
            "edge_lateness_large_late_window_creation",
            [
                E("o", 0, 0, 100000, 1, 5),
                E("p", 0, 1, 5000, 2, 6),
                E("o", 0, 2, 5001, 2, 7),
                E("p", 0, 3, 100001, 1, 8),
            ],
            1,
            30000,
            100000,
        ),
        (
            "edge_negative_amounts",
            [
                E("o", 0, 0, 30000, 1, -100),
                E("p", 0, 1, 30001, 1, 250),
            ],
            1,
            30000,
            5000,
        ),
        (
            "edge_multi_partition_same_key",
            [
                E("o", 0, 0, 30000, 77, 1),
                E("p", 0, 1, 30001, 77, 2),
                E("o", 1, 0, 30000, 77, 3),
                E("p", 2, 0, 30002, 77, 4),
                E("o", 2, 1, 30003, 77, 5),
                E("p", 1, 1, 30004, 77, 6),
            ],
            3,
            30000,
            5000,
        ),
    ]


def edge_cases(cand, work):
    out = []
    for name, lines, partitions, window_ms, lateness_ms in edge_defs():
        res = run_candidate_case(
            cand, work, name, lines, partitions, window_ms, lateness_ms
        )
        out.append(res)
    return out


def gen_compat(cand, base_bin, work):
    d = work / "gen_compat"
    d.mkdir(parents=True, exist_ok=True)
    a = d / "trusted.jsonl"
    b = d / "candidate.jsonl"
    cmd_common = [
        "--seed",
        "4242",
        "--events",
        "3000",
        "--partitions",
        "3",
        "--windows",
        "4",
    ]
    rc, so, se, _ = run_cmd([base_bin, "gen", "--out", str(a)] + cmd_common, timeout=60)
    if rc != 0:
        return {"ok": False, "detail": "trusted gen failed"}
    rc, so, se, _ = run_cmd([cand, "gen", "--out", str(b)] + cmd_common, timeout=60)
    if rc != 0:
        return {"ok": False, "detail": "candidate gen failed: %s" % se[-200:]}
    same = a.read_bytes() == b.read_bytes()
    return {"ok": same, "detail": "" if same else "generated bytes differ", "sha256": sha256_file(a)}


RECOVERY_CONFIGS = [
    dict(name="recover_one_crash", seed=501, events=20000, partitions=3, windows=4, window_ms=30000, lateness_ms=5000, every=1000, crashes=[1]),
    dict(name="recover_two_crashes", seed=502, events=15000, partitions=2, windows=3, window_ms=15000, lateness_ms=0, every=700, crashes=[1, 1]),
    dict(name="recover_partitions_four", seed=503, events=12000, partitions=4, windows=2, window_ms=10000, lateness_ms=9000, every=333, crashes=[1]),
    dict(name="recover_three_crashes", seed=504, events=30000, partitions=3, windows=5, window_ms=30000, lateness_ms=5000, every=2000, crashes=[1, 1, 1]),
    dict(name="recover_second_checkpoint", seed=505, events=25000, partitions=3, windows=5, window_ms=30000, lateness_ms=5000, every=1000, crashes=[2]),
    dict(name="recover_checkpoint_no_crash", seed=506, events=18000, partitions=1, windows=3, window_ms=30000, lateness_ms=5000, every=500, crashes=[]),
]


def recovery_cases(cand, base_bin, work):
    results = []
    for cfg in RECOVERY_CONFIGS:
        name = cfg["name"]
        d = work / name
        d.mkdir(parents=True, exist_ok=True)
        inp = d / "events.jsonl"
        gen(base_bin, inp, cfg["seed"], cfg["events"], cfg["partitions"], cfg["windows"], 0)
        lines = inp.read_text(encoding="utf-8").splitlines()
        expected_counters, expected_bytes = oracle_expected(
            lines, cfg["partitions"], cfg["window_ms"], cfg["lateness_ms"], write_to=d / "expected.jsonl"
        )
        ck = d / "ckpt"
        out = d / "out.jsonl"
        met = d / "metrics.json"
        for p in (out, met):
            if p.exists():
                p.unlink()
        crash_codes = []
        hook_ok = True
        if ck.exists():
            import shutil

            shutil.rmtree(ck)
        for n in cfg["crashes"]:
            env = dict(os.environ)
            env["RILL_CRASH_AT_CHECKPOINT"] = str(n)
            rc, so, se, _ = run_cmd(
                [
                    cand,
                    "run",
                    "--input",
                    str(inp),
                    "--output",
                    str(out),
                    "--metrics",
                    str(met),
                    "--partitions",
                    str(cfg["partitions"]),
                    "--window-ms",
                    str(cfg["window_ms"]),
                    "--lateness-ms",
                    str(cfg["lateness_ms"]),
                    "--checkpoint-dir",
                    str(ck),
                    "--checkpoint-every",
                    str(cfg["every"]),
                ],
                timeout=120,
                env=env,
            )
            crash_codes.append(rc)
            if rc == 0:
                hook_ok = False
        rc, so, se, dt = run_cmd(
            [
                cand,
                "run",
                "--input",
                str(inp),
                "--output",
                str(out),
                "--metrics",
                str(met),
                "--partitions",
                str(cfg["partitions"]),
                "--window-ms",
                str(cfg["window_ms"]),
                "--lateness-ms",
                str(cfg["lateness_ms"]),
                "--checkpoint-dir",
                str(ck),
                "--checkpoint-every",
                str(cfg["every"]),
            ],
            timeout=120,
        )
        res = {
            "name": name,
            "crash_requested": cfg["crashes"],
            "crash_exit_codes": crash_codes,
            "crash_hook_ok": hook_ok,
            "final_exit": rc,
            "ok": False,
            "output_match": False,
            "counters_match": False,
            "detail": "",
        }
        if rc != 0:
            res["detail"] = "final run exit %s: %s" % (rc, se[-300:])
            results.append(res)
            continue
        actual_bytes = out.read_bytes() if out.exists() else b""
        res["output_match"] = actual_bytes == expected_bytes
        res["actual_sha256"] = hashlib.sha256(actual_bytes).hexdigest()
        res["expected_sha256"] = hashlib.sha256(expected_bytes).hexdigest()
        if met.exists():
            try:
                metrics = json.loads(met.read_text(encoding="utf-8"))
                okm, detail = compare_metrics(metrics, expected_counters)
                res["counters_match"] = okm
                if not okm:
                    res["detail"] = detail
                res["checkpoints"] = metrics.get("checkpoints")
            except Exception as e:  # noqa: BLE001
                res["detail"] = "metrics parse error: %s" % e
        ck_files = []
        if ck.exists():
            ck_files = sorted(p.name for p in ck.iterdir())
        res["checkpoint_files"] = ck_files
        res["ok"] = bool(hook_ok and res["output_match"] and res["counters_match"])
        if not hook_ok and not res["detail"]:
            res["detail"] = "RILL_CRASH_AT_CHECKPOINT did not abort the process"
        results.append(res)
    return results


def determinism(cand, base_bin, work):
    d = work / "determinism"
    d.mkdir(parents=True, exist_ok=True)
    inp = d / "events.jsonl"
    gen(base_bin, inp, 77, 8000, 3, 5, 0)
    hashes = []
    for i in range(2):
        out = d / ("out%d.jsonl" % i)
        met = d / ("metrics%d.json" % i)
        rc, so, se, _ = run_cmd(
            [cand, "run", "--input", str(inp), "--output", str(out), "--metrics", str(met), "--partitions", "3", "--checkpoint-dir", str(d / ("ck%d" % i)), "--checkpoint-every", "1000"],
            timeout=60,
        )
        if rc != 0:
            return {"ok": False, "detail": "run failed: %s" % se[-200:]}
        hashes.append(sha256_file(out))
    return {"ok": hashes[0] == hashes[1], "hashes": hashes}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--candidate", required=True)
    ap.add_argument("--baseline-bin", required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    work = Path(args.work)
    work.mkdir(parents=True, exist_ok=True)
    cand = args.candidate
    base_bin = args.baseline_bin
    cases = scaled_cases(cand, base_bin, work)
    edges = edge_cases(cand, work)
    gc = gen_compat(cand, base_bin, work)
    rec = recovery_cases(cand, base_bin, work)
    det = determinism(cand, base_bin, work)
    blocking = []
    for c in cases:
        if not (c["output_match"] and c["counters_match"] and c["exit"] == 0):
            if len(blocking) < 30:
                blocking.append("case %s: %s" % (c["name"], c["detail"] or "mismatch"))
    for c in edges:
        if not (c["output_match"] and c["counters_match"] and c["exit"] == 0):
            if len(blocking) < 40:
                blocking.append("edge %s: %s" % (c["name"], c["detail"] or "mismatch"))
    if not gc["ok"]:
        blocking.append("gen_compat: %s" % gc.get("detail", "failed"))
    for r in rec:
        if not r["ok"]:
            blocking.append("recovery %s: %s" % (r["name"], r["detail"] or "mismatch"))
    if not det["ok"]:
        blocking.append("determinism: repeated runs differ")
    out = {
        "candidate": cand,
        "candidate_sha256": sha256_file(cand),
        "baseline_bin_sha256": sha256_file(base_bin),
        "blocking": blocking,
        "cases": cases,
        "edge_cases": edges,
        "recovery": rec,
        "gen_compat": gc,
        "determinism": det,
        "summary": {
            "scaled_total": len(cases),
            "scaled_passed": sum(1 for c in cases if c["output_match"] and c["counters_match"] and c["exit"] == 0),
            "edge_total": len(edges),
            "edge_passed": sum(1 for c in edges if c["output_match"] and c["counters_match"] and c["exit"] == 0),
            "recovery_total": len(rec),
            "recovery_passed": sum(1 for r in rec if r["ok"]),
        },
    }
    Path(args.out).write_text(json.dumps(out, indent=1), encoding="utf-8")
    print(
        "cases %d/%d edge %d/%d recovery %d/%d gen_compat=%s determinism=%s blocking=%d"
        % (
            out["summary"]["scaled_passed"],
            out["summary"]["scaled_total"],
            out["summary"]["edge_passed"],
            out["summary"]["edge_total"],
            out["summary"]["recovery_passed"],
            out["summary"]["recovery_total"],
            gc["ok"],
            det["ok"],
            len(blocking),
        )
    )
    for b in blocking[:10]:
        print("BLOCK:", b)
    return 0 if not blocking else 1


if __name__ == "__main__":
    sys.exit(main())
