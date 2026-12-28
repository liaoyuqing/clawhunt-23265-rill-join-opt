# Final evidence summary (run of record)

- Command: container `rill-task-23265:latest`, `--cpus=4 --memory=4096m`, mounts tests (ro), solution (ro), proof dir; `bash /solution/solve.sh && bash /tests/test.sh`.
- Result: reward 1, rubric score 100/100, blocking findings 0, rubric items passed 20/20, success=true.
- Correctness: 100/100 scaled oracle cases, 11/11 edge cases, 6/6 crash-recovery configurations, generator compatibility byte-identical, repeated-run determinism identical.
- Performance ratios (candidate/baseline medians from 5 interleaved rounds): throughput "throughput=2.7664 threshold=1.5"; join latency P99 "join_latency_p99=0.0084 threshold=0.75"; checkpoint pause P99 "checkpoint_pause_p99=0.0035 threshold=0.5"; peak RSS "peak_rss=0.7429 threshold=1.0"; hot-partition throughput "hot_partition_ratio=5.1456 threshold=1.5".
- Style: fmt PASS, clippy -D warnings PASS, zero external dependencies PASS.
- Rubric self-test: 6/6 injected counterexamples rejected (see final-test.log).
- A final rubric script revision (accepting `thread::Builder` as a writer-thread spawn in Q4 and broader bounded-queue markers in Q2) was re-run against the same cases/bench artifacts: still 100/100, 20/20, blocking 0 (proof/final-report.json, proof/final-rubric.log).
- Raw artifacts: final-test.log, final-report.json, final-cases.json, final-bench.json, final-reward.txt, final-reward-summary.txt, final-solve.log, final-console.log.
- Host note: this run was executed on a shared 32-thread host while another agent was running a model attempt; the container was limited to 4 CPUs and the benchmark left CPU placement to the scheduler (no RILL_BENCH_CPUS). Run `proof/` root also records an earlier pinned run that reached 100/100; benchmark ratios move with host noise, so the verifier always compares relative medians.
