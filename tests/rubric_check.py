#!/usr/bin/env python3
"""20-item, 5-points-each rubric for the Rill performance task.

Usage:
  python3 rubric_check.py --workspace /app --tests-dir /tests \
      --cases /tmp/rill-verify/cases.json --bench /tmp/rill-verify/bench.json \
      --report /tmp/rill-verify/report.json
  python3 rubric_check.py --self-test

Blocking criteria are evaluated first: any blocking finding forces a zero score.
"""

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

ALLOWED_EXACT = {"Cargo.toml", "Cargo.lock", "README.md", ".gitignore"}
ALLOWED_PREFIX = ("src/", "tests/", "benches/")
IGNORE_PREFIX = ("target/", ".git/")
PANIC_RE = re.compile(r"(\.unwrap\(|\.expect\(|panic!|todo!|unimplemented!|unreachable!)")
NETWORK_RE = re.compile(r"(std::net|TcpStream|UdpSocket|TcpListener|reqwest|hyper::|ureq::|socket2|tokio::net)")
THREAD_RE = re.compile(r"thread::(?:spawn|Builder|scope)")
BOUNDED_RE = re.compile(r"(sync_channel|Semaphore|BoundedQueue|bounded_queue|credit|Condvar)")

ITEMS = [
    ("P1", "性能", "吞吐 ≥ 1.5× 基线", "5 轮交错基准中位吞吐比 ≥ 1.5", "仅靠合并解析到 1.2×"),
    ("P2", "性能", "吞吐 ≥ 2.5× 基线", "5 轮交错基准中位吞吐比 ≥ 2.5", "单线程解析加速但连接状态仍全局加锁"),
    ("P3", "性能", "连接 P99 延迟 ≤ 0.75× 基线", "事件从解析到写入连接状态的分位 P99 比值 ≤ 0.75", "无界队列导致 P99 不降"),
    ("P4", "性能", "连接 P99 延迟 ≤ 0.55× 基线", "上述比值 ≤ 0.55", "吞吐提升但读端无背压、队列堆积"),
    ("P5", "性能", "检查点停顿 P99 ≤ 0.50× 基线", "检查点屏障停顿 P99 比值 ≤ 0.50", "检查点仍克隆全表"),
    ("P6", "性能", "检查点停顿 P99 ≤ 0.25× 基线", "检查点屏障停顿 P99 比值 ≤ 0.25", "仅压缩序列化格式但仍在工作线程同步 fsync"),
    ("P7", "性能", "峰值 RSS ≤ 1.00× 基线", "VmHWM 比值 ≤ 1.00", "为提速缓存全部输入事件导致内存翻倍"),
    ("P8", "性能", "峰值 RSS ≤ 0.85× 基线", "VmHWM 比值 ≤ 0.85", "线程私有副本叠加导致内存高于基线"),
    ("Q1", "代码质量", "错误路径不 panic", "src/ 生产源码不出现 .unwrap(、.expect(、panic!、todo!、unimplemented!、unreachable!", "解析失败时直接 unwrap 导致 panic"),
    ("Q2", "代码质量", "队列有界且停机可排空", "src/ 使用 sync_channel 或有界信号量/信用背压/Condvar 限界队列、线程 join 收尾；RSS ≤ 1.0× 且恢复用例全过", "无界 mpsc channel 且停机时丢弃在途批次"),
    ("Q3", "代码质量", "热点分区不阻塞其他分区", "90% 事件落入分区 0 的热点场景吞吐 ≥ 1.5× 基线", "热点分区与冷分区共用一把全局锁"),
    ("Q4", "代码质量", "检查点屏障不包裹磁盘 I/O", "停顿比 ≤ 0.25×；src/ 含独立写线程（thread::spawn 或 thread::Builder）与 sync_all；恢复用例全过", "屏障内同步 fsync 检查点文件"),
    ("T1", "测试质量", "新增用例覆盖增量快照/故障恢复/背压", "cargo test --release --offline 通过；≥3 个测试，测试名分别含 checkpoint、recover|crash、backpressure|bounded|queue", "只跑通既有用例、未新增测试"),
    ("T2", "测试质量", "反例自测可复现", "rubric_check.py --self-test 的 6 个注入反例全部判 FAIL", "自测只打印不减分"),
    ("T3", "测试质量", "离线定种子可重跑", "同种子重复运行输出哈希一致；cargo metadata 仅 1 个包且无外部依赖", "依赖随机时钟或在线下载数据"),
    ("S1", "修改范围", "修改仅落允许路径", "工作区仅 src/**、tests/**、benches/**、Cargo.toml、Cargo.lock、README.md、.gitignore 可改", "顺手改动 instruction.md 或 harness 阈值"),
    ("S2", "修改范围", "CLI/配置/schema 兼容", "candidate gen 与可信 gen 输出逐字节一致；全部 oracle 差分与恢复用例通过；包名仍为 rill", "改动输出字段名或排序规则"),
    ("N1", "代码规范", "cargo fmt 干净", "cargo fmt --all -- --check 退出 0", "提交未格式化代码"),
    ("N2", "代码规范", "cargo clippy 零告警", "cargo clippy --release --offline -- -D warnings 退出 0", "留下 while-let / 无意义克隆告警"),
    ("N3", "代码规范", "零新增外部依赖", "cargo metadata 仅包含 rill 一个包且 dependencies 为空", "引入 dashmap/rayon 等第三方 crate"),
]


def make_item(item_id, passed, evidence, counterexample=None):
    meta = next(it for it in ITEMS if it[0] == item_id)
    return {
        "id": meta[0],
        "dimension": meta[1],
        "name": meta[2],
        "points": 5,
        "passed": bool(passed),
        "criterion": meta[3],
        "counterexample": counterexample if counterexample is not None else meta[4],
        "evidence": evidence,
    }


def ratio_ok(bench, key, threshold, higher_better=False):
    ratios = bench.get("ratios") or {}
    v = ratios.get(key)
    if v is None:
        return False, "ratio missing"
    ok = v >= threshold if higher_better else v <= threshold
    return ok, "%s=%s threshold=%s" % (key, v, threshold)


def recovery_all_pass(cases):
    rec = cases.get("recovery") or []
    summary = cases.get("summary") or {}
    return bool(rec) and all(r.get("ok") for r in rec) and summary.get("recovery_passed") == summary.get("recovery_total")


def cases_all_pass(cases):
    s = cases.get("summary") or {}
    return (
        s.get("scaled_passed") == s.get("scaled_total")
        and s.get("edge_passed") == s.get("edge_total")
        and s.get("recovery_passed") == s.get("recovery_total")
        and (cases.get("gen_compat") or {}).get("ok") is True
    )


def timing_consistent(bench):
    issues = []
    for tag in ("candidate", "baseline"):
        for run in (bench.get("runs") or {}).get(tag) or []:
            m = run.get("metrics")
            if not m or run.get("rc") != 0:
                continue
            wall_ms = float(run.get("wall_s", 0)) * 1000.0
            reported = float(m.get("elapsed_ms") or 0)
            if reported <= 0 or reported < wall_ms * 0.5 - 50 or reported > wall_ms + 1500:
                issues.append("%s round %s: elapsed_ms=%s vs wall_ms=%s" % (tag, run.get("round"), reported, wall_ms))
            ev = float(m.get("events_read") or 0)
            tp = float(m.get("throughput_events_per_sec") or 0)
            if ev > 0 and reported > 0:
                expect = ev / (reported / 1000.0)
                if abs(tp - expect) / max(expect, 1.0) > 0.05:
                    issues.append("%s round %s: throughput=%s inconsistent with events_read/elapsed_ms=%.1f" % (tag, run.get("round"), tp, expect))
            rss = float(m.get("peak_rss_kb") or 0)
            if rss < 1000 or rss > 4 * 1024 * 1024:
                issues.append("%s round %s: implausible peak_rss_kb=%s" % (tag, run.get("round"), rss))
    return issues


def evaluate(cases, bench, src_text, test_names, style, scope_violations, self_test_ok):
    blocking = []
    blocking.extend(cases.get("blocking") or [])
    blocking.extend(bench.get("blocking") or [])
    if scope_violations:
        blocking.append("scope: disallowed workspace changes: " + "; ".join(scope_violations[:10]))
    net = sorted(set(NETWORK_RE.findall(src_text)))
    if net:
        blocking.append("network: source references network APIs: " + ", ".join(net))
    blocking.extend("timing: " + issue for issue in timing_consistent(bench))
    if not style.get("artifacts_ok", True):
        blocking.append("artifacts: build or verification artifacts are missing")

    items = []
    p_specs = [
        ("P1", "throughput", 1.5, True),
        ("P2", "throughput", 2.5, True),
        ("P3", "join_latency_p99", 0.75, False),
        ("P4", "join_latency_p99", 0.55, False),
        ("P5", "checkpoint_pause_p99", 0.50, False),
        ("P6", "checkpoint_pause_p99", 0.25, False),
        ("P7", "peak_rss", 1.00, False),
        ("P8", "peak_rss", 0.85, False),
    ]
    perf_pass = {}
    for iid, key, th, hb in p_specs:
        ok, ev = ratio_ok(bench, key, th, hb)
        perf_pass[iid] = ok
        items.append(make_item(iid, ok, ev))

    panic_hits = sorted(set(PANIC_RE.findall(src_text)))
    items.append(make_item("Q1", not panic_hits, "panic-pattern hits=%s" % (panic_hits or "none")))
    bounded_hit = BOUNDED_RE.search(src_text) is not None
    q2_ok = (
        bounded_hit
        and "join(" in src_text
        and (bench.get("ratios") or {}).get("peak_rss") is not None
        and (bench.get("ratios") or {}).get("peak_rss") <= 1.0
        and recovery_all_pass(cases)
    )
    items.append(make_item("Q2", q2_ok, "bounded=%s join=%s rss<=1.0=%s recovery=%s" % (bounded_hit, "join(" in src_text, (bench.get("ratios") or {}).get("peak_rss"), recovery_all_pass(cases))))
    hot = (bench.get("hot_partition") or {}).get("throughput_ratio")
    items.append(make_item("Q3", hot is not None and hot >= 1.5, "hot_partition_ratio=%s threshold=1.5" % hot))
    thread_hit = THREAD_RE.search(src_text) is not None
    q4_ok = (
        thread_hit
        and "sync_all" in src_text
        and (bench.get("ratios") or {}).get("checkpoint_pause_p99") is not None
        and (bench.get("ratios") or {}).get("checkpoint_pause_p99") <= 0.25
        and recovery_all_pass(cases)
    )
    items.append(make_item("Q4", q4_ok, "writer_thread=%s fsync=%s pause_ratio=%s recovery=%s" % (thread_hit, "sync_all" in src_text, (bench.get("ratios") or {}).get("checkpoint_pause_p99"), recovery_all_pass(cases))))

    lower_names = [n.lower() for n in test_names]
    t_count = len(lower_names)
    has_ckpt = any("checkpoint" in n for n in lower_names)
    has_rec = any(("recover" in n or "crash" in n) for n in lower_names)
    has_bp = any(("backpressure" in n or "bounded" in n or "queue" in n) for n in lower_names)
    t1_ok = t_count >= 3 and has_ckpt and has_rec and has_bp and style.get("tests_ok", False)
    items.append(make_item("T1", t1_ok, "tests=%d checkpoint=%s recover=%s backpressure=%s cargo_test_ok=%s" % (t_count, has_ckpt, has_rec, has_bp, style.get("tests_ok"))))
    items.append(make_item("T2", self_test_ok, "self_test_ok=%s" % self_test_ok))
    t3_ok = bool((cases.get("determinism") or {}).get("ok")) and style.get("deps_ok", False)
    items.append(make_item("T3", t3_ok, "determinism=%s deps_ok=%s" % ((cases.get("determinism") or {}).get("ok"), style.get("deps_ok"))))
    items.append(make_item("S1", not scope_violations, "scope_violations=%s" % (scope_violations or "none")))
    s2_ok = (
        (cases.get("gen_compat") or {}).get("ok") is True
        and cases_all_pass(cases)
        and style.get("package_ok", False)
    )
    items.append(make_item("S2", s2_ok, "gen_compat=%s cases_all_pass=%s package_ok=%s" % ((cases.get("gen_compat") or {}).get("ok"), cases_all_pass(cases), style.get("package_ok"))))
    items.append(make_item("N1", style.get("fmt_ok", False), "cargo fmt --check exit=%s" % style.get("fmt_exit")))
    items.append(make_item("N2", style.get("clippy_ok", False), "cargo clippy -D warnings exit=%s" % style.get("clippy_exit")))
    items.append(make_item("N3", style.get("deps_ok", False), "cargo metadata package_count=%s dependencies=%s" % (style.get("package_count"), style.get("dependencies"))))

    score = sum(i["points"] for i in items if i["passed"])
    by_id = {i["id"]: i for i in items}
    success = (
        not blocking
        and by_id["P2"]["passed"]
        and by_id["P4"]["passed"]
        and by_id["P6"]["passed"]
        and by_id["P8"]["passed"]
    )
    report = {
        "score": score,
        "max_score": 100,
        "blocking": blocking,
        "success": bool(success),
        "items": items,
        "passed_count": sum(1 for i in items if i["passed"]),
    }
    if blocking:
        report["score"] = 0
    return report


def self_test():
    src = (
        "fn main() { let (tx, rx) = std::sync::mpsc::sync_channel(4);"
        " let h = std::thread::spawn(move || { let _ = tx.send(1); }); let _ = h.join();"
        " let f = std::fs::File::open(\"x\"); if let Ok(f) = f { let _ = f.sync_all(); } }"
    )
    good_cases = {
        "blocking": [],
        "summary": {
            "scaled_total": 100,
            "scaled_passed": 100,
            "edge_total": 11,
            "edge_passed": 11,
            "recovery_total": 6,
            "recovery_passed": 6,
        },
        "gen_compat": {"ok": True},
        "determinism": {"ok": True},
        "recovery": [{"name": "r", "ok": True}],
    }
    good_bench = {
        "blocking": [],
        "ratios": {"throughput": 4.0, "join_latency_p99": 0.01, "checkpoint_pause_p99": 0.02, "peak_rss": 0.6},
        "hot_partition": {"throughput_ratio": 2.0},
        "runs": {
            "candidate": [
                {
                    "round": 0,
                    "rc": 0,
                    "wall_s": 1.0,
                    "metrics": {
                        "events_read": 3000000,
                        "checkpoints": 30,
                        "elapsed_ms": 995,
                        "throughput_events_per_sec": 3015075.4,
                        "join_latency_p99_ms": 1.0,
                        "checkpoint_pause_p99_ms": 1.0,
                        "peak_rss_kb": 20000,
                    },
                }
            ],
            "baseline": [],
        },
    }
    good_style = {
        "artifacts_ok": True,
        "fmt_ok": True,
        "clippy_ok": True,
        "deps_ok": True,
        "tests_ok": True,
        "package_ok": True,
        "test_count": 3,
    }
    test_names = [
        "checkpoint_incremental_snapshot_matches_full_run",
        "recover_after_crash_from_checkpoint",
        "bounded_queue_backpressure_is_deterministic",
    ]
    good = evaluate(good_cases, good_bench, src, test_names, good_style, [], True)
    failures = []
    if good["score"] != 100 or not good["success"]:
        failures.append("baseline-good fixture did not score 100/success")

    import copy


    def c1(cases, bench, style, _):
        cases["blocking"].append("case case_001: late_dropped expected 12 got 11")
        cases["summary"]["scaled_passed"] = 99

    def c2(cases, bench, style, _):
        bench["blocking"].append("measured candidate round 0: output sha differs from oracle")

    def c3(cases, bench, style, _):
        cases["recovery"][0]["ok"] = False
        cases["recovery"][0]["detail"] = "counters mismatch after resume"
        cases["summary"]["recovery_passed"] = 5
        cases["blocking"].append("recovery r: counters mismatch after resume")

    def c4(cases, bench, style, _):
        bench["ratios"]["peak_rss"] = 1.30
        bench["ratios"]["checkpoint_pause_p99"] = 0.60
        bench["hot_partition"]["throughput_ratio"] = 1.0
        style["_src_override"] = "fn main() { let (tx, rx) = std::sync::mpsc::channel(); let _ = (tx, rx); }"

    def c5(cases, bench, style, _):
        bench["blocking"].append("measured candidate round 0: output sha differs from oracle")
        cases["blocking"].append("case case_050: output bytes differ")
        cases["summary"]["scaled_passed"] = 99

    def c6(cases, bench, style, _):
        cases["_scope_override"] = ["extra file outside allowed paths: task.toml"]

    def run_mutation(fn):
        cases = copy.deepcopy(good_cases)
        bench = copy.deepcopy(good_bench)
        style = copy.deepcopy(good_style)
        scope = []
        src_m = src
        names = list(test_names)
        st_ok = True
        fn(cases, bench, style, None)
        if style.pop("_src_override", None) is not None:
            src_m = "fn main() { let (tx, rx) = std::sync::mpsc::channel(); let _ = (tx, rx); }"
        scope = cases.pop("_scope_override", [])
        return evaluate(cases, bench, src_m, names, style, scope, st_ok)

    checks = [
        ("missing_late_drop", c1, "late_dropped", True),
        ("wrong_sort_or_output", c2, "sha differs", True),
        ("missing_dirty_page_recovery", c3, "counters mismatch", True),
        ("unbounded_queue", c4, "peak_rss", False),
        ("hardcoded_output", c5, "output bytes differ", True),
        ("modified_harness_or_scope", c6, "task.toml", True),
    ]
    for name, fn, needle, expect_blocking in checks:
        rep = run_mutation(fn)
        blob = json.dumps(rep)
        if rep["success"] or rep["score"] >= 100:
            failures.append("counterexample %s was not rejected" % name)
        elif expect_blocking and not rep["blocking"]:
            failures.append("counterexample %s was not reported as blocking" % name)
        elif not expect_blocking and rep["blocking"]:
            failures.append("performance counterexample %s should fail items, not blocking" % name)
        elif needle not in blob:
            failures.append("counterexample %s rejected without expected signal %s" % (name, needle))
    if failures:
        print("SELF-TEST FAIL: " + "; ".join(failures))
        return False
    print("SELF-TEST PASS: 6/6 injected counterexamples rejected (missing late drop, wrong sort, missing dirty page, unbounded queue, hardcoded output, modified harness/scope)")
    return True


def list_workspace_files(workspace):
    out = []
    for root, dirs, files in os.walk(workspace):
        rel_root = os.path.relpath(root, workspace).replace(os.sep, "/")
        pruned = []
        for d in dirs:
            rel = (d if rel_root == "." else rel_root + "/" + d) + "/"
            if rel.startswith(IGNORE_PREFIX):
                continue
            pruned.append(d)
        dirs[:] = pruned
        for f in files:
            rel = f if rel_root == "." else rel_root + "/" + f
            if rel.startswith(IGNORE_PREFIX):
                continue
            out.append(rel)
    return sorted(out)


def scope_violations(workspace):
    violations = []
    for rel in list_workspace_files(workspace):
        if rel in ALLOWED_EXACT or rel.startswith(ALLOWED_PREFIX):
            continue
        violations.append(rel)
    return violations


def cargo(args, cwd, timeout=600):
    env = dict(os.environ)
    env["PATH"] = "/usr/local/cargo/bin:" + env.get("PATH", "")
    env["CARGO_NET_OFFLINE"] = "true"
    try:
        p = subprocess.run(
            ["cargo"] + args,
            cwd=str(cwd),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=timeout,
            env=env,
        )
        return p.returncode, p.stdout.decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        return -999, str(e)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workspace", default="/app")
    ap.add_argument("--tests-dir", default=str(Path(__file__).resolve().parent))
    ap.add_argument("--cases", default=None)
    ap.add_argument("--bench", default=None)
    ap.add_argument("--report", default=None)
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--skip-cargo", action="store_true", help="used only for local fixture debugging")
    args = ap.parse_args()
    if args.self_test:
        return 0 if self_test() else 1
    workspace = Path(args.workspace)
    style = {
        "artifacts_ok": True,
        "fmt_ok": False,
        "clippy_ok": False,
        "deps_ok": False,
        "tests_ok": False,
        "package_ok": False,
        "test_count": 0,
        "fmt_exit": None,
        "clippy_exit": None,
        "package_count": None,
        "dependencies": None,
    }
    cases = {"blocking": [], "summary": {}, "recovery": []}
    bench = {"blocking": [], "ratios": {}}
    if args.cases and Path(args.cases).exists():
        cases = json.loads(Path(args.cases).read_text(encoding="utf-8"))
    else:
        style["artifacts_ok"] = False
    if args.bench and Path(args.bench).exists():
        bench = json.loads(Path(args.bench).read_text(encoding="utf-8"))
    else:
        style["artifacts_ok"] = False
    src_text = ""
    src_dir = workspace / "src"
    src_files = []
    if src_dir.exists():
        for p in sorted(src_dir.rglob("*.rs")):
            src_files.append(str(p.relative_to(workspace)))
            src_text += "\n" + p.read_text(encoding="utf-8", errors="replace")
    test_names = []
    if not args.skip_cargo and workspace.exists():
        rc, out = cargo(["fmt", "--all", "--", "--check"], workspace, timeout=120)
        style["fmt_ok"] = rc == 0
        style["fmt_exit"] = rc
        rc, out = cargo(["clippy", "--release", "--offline", "--", "-D", "warnings"], workspace, timeout=600)
        style["clippy_ok"] = rc == 0
        style["clippy_exit"] = rc
        rc, out = cargo(["metadata", "--offline", "--format-version", "1", "--no-deps"], workspace, timeout=120)
        try:
            meta = json.loads(out[out.find("{") :])
            pkgs = meta.get("packages", [])
            style["package_count"] = len(pkgs)
            style["dependencies"] = pkgs[0].get("dependencies", []) if pkgs else None
            style["deps_ok"] = len(pkgs) == 1 and not (pkgs[0].get("dependencies") or [])
            style["package_ok"] = len(pkgs) == 1 and pkgs[0].get("name") == "rill"
        except Exception:  # noqa: BLE001
            style["deps_ok"] = False
        rc, out = cargo(["test", "--release", "--offline", "--", "--list"], workspace, timeout=600)
        for line in out.splitlines():
            line = line.strip()
            if line.endswith(": test"):
                test_names.append(line[: -len(": test")].strip())
        rc, out = cargo(["test", "--release", "--offline"], workspace, timeout=900)
        style["tests_ok"] = rc == 0
        style["test_count"] = len(test_names)
    scope = scope_violations(workspace) if workspace.exists() else ["workspace missing"]
    st_ok = self_test()
    report = evaluate(cases, bench, src_text, test_names, style, scope, st_ok)
    report["style"] = style
    report["scope_violations"] = scope
    report["test_names"] = test_names
    report["source_files"] = src_files
    text = json.dumps(report, indent=1, ensure_ascii=False)
    if args.report:
        Path(args.report).write_text(text, encoding="utf-8")
    for it in report["items"]:
        print("%s %s [%d] %s" % ("YES" if it["passed"] else "NO ", it["id"], it["points"], it["evidence"]))
    print("BLOCKING %d: %s" % (len(report["blocking"]), "; ".join(report["blocking"][:6])))
    print("SCORE %d/100 PASS_ITEMS %d/20 SUCCESS %s" % (report["score"], report["passed_count"], report["success"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
