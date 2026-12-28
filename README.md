# Rill Stream-Join Performance Task (Harbor)

Order #23265 / platform item #14252: a Harbor-format Performance Optimization task
for a deterministic Rust dual-stream windowed join engine called Rill.

## Contents

| Path | Purpose |
| --- | --- |
| `task.toml` | Harbor task metadata: expert, 4 vCPU, 4096 MB, offline, verifier timeout 1800 s |
| `instruction.md` | Sole task statement shown to the agent |
| `environment/` | Dockerfile plus the baseline Rust crate copied to `/app` |
| `solution/solve.sh`, `solution/ref/` | Reference solution (optimised engine + three integration tests) |
| `tests/` | Verifier: independent Python oracle, 100 scaled differential cases, 11 edge cases, 6 crash-recovery configs, interleaved 3M-event benchmark, 20-item rubric with self-test |
| `attempts/deepseek/` | Independent DeepSeek V4.1 Flash attempt: prompt, transcript, patch, measured results and rubric score |
| `proof/` | Raw logs and machine-readable outputs for AC1-AC4 |
| `SOURCES.csv`, `RIGHTS.md`, `THIRD_PARTY_NOTICES.md`, `LICENSE` | Provenance and licensing |

## Requirements

- Docker with a Linux engine and enough RAM for a 4 GB container.
- The task image is built from `rust:1.85-bookworm`; `rustfmt` and `clippy` are
  installed at image build time so the agent runtime stays offline.
- Python 3.11 is already present in the image and is used by the verifier.
- No external crates are used by the task crate; `cargo` runs with `--offline`.

## Reproduce

Build the task environment image:

```
docker build -t rill-task-23265 environment
```

Run the reference solution and the full verifier (the `/solution` mount is only
for this reproduction; agents do not get it):

```
docker run --rm --user root --cpus=4 --memory=4096m \
    -v "$PWD/tests:/tests:ro" -v "$PWD/solution:/solution:ro" \
    rill-task-23265 bash -c 'bash /solution/solve.sh && bash /tests/test.sh'
```

The verifier prints the 20 rubric items and writes `reward.txt` (1 or 0) to
`/logs/verifier`. Locally set `REWARD_DIR` to a host-mounted directory to keep
`reward.txt`, `report.json`, `cases.json`, `bench.json` and `test.log`.

To check the unmodified baseline (expected to score partial rubric points and
reward 0 because the performance targets are not met), omit `/solution` and run
`bash /tests/test.sh` directly.

Benchmark CPU pinning: the verifier pins child processes to the CPUs it already
has affinity for. In a noisy shared host, set `RILL_BENCH_CPUS` to four idle CPU
numbers (comma separated) to make the interleaved medians less noisy.

## Verification design

- **Oracle**: `tests/oracle.py` is a standalone Python implementation of the
  specified join semantics; it shares no code with the Rust engines.
- **Differential cases**: 100 seeded streams with random event counts,
  partitions, windows, window/lateness settings, hot-partition skew and injected
  duplicate sequence numbers; output bytes and counters are compared exactly.
- **Edge cases**: empty input, single order, watermark boundaries, window
  boundaries, duplicate seq, payment before order, hot key counts, zero lateness,
  large lateness with late window creation, negative amounts, same key across
  partitions.
- **Recovery**: six configurations crash once, twice or three times through
  `RILL_CRASH_AT_CHECKPOINT` and resume; final output bytes and counters must
  match the oracle, and the crash hook must abort.
- **Benchmark**: 3,000,000 events, 3 partitions, 100 windows, checkpoint every
  100,000 events; 2 warmups then 5 measured rounds of trusted baseline vs
  candidate in alternating order; medians of throughput, join-latency P99,
  checkpoint-pause P99 and peak RSS (VmHWM) are compared. A 600,000-event
  hot-partition scenario (90% of events in partition 0) checks isolation.
- **Rubric**: 20 yes/no items x 5 points: 8 performance tiers, 4 code-quality
  items, 3 test-quality items, 2 modification-scope items, 3 code-style items.
  `rubric_check.py --self-test` injects six counterexamples and must reject all.
- **Blocking criteria**: any oracle mismatch, recovery mismatch, deterministic
  sorting violation, harness/spec/threshold/seed tampering, hard-coded output,
  skipped events, clock/VmHWM tampering, runtime network use, build failure or
  timeout forces the score to zero. Reward is 1 only with no blocking finding
  and all four full performance targets met.

## Acceptance mapping

1. **AC1 complete task** - `task.toml`, `instruction.md`, `environment/`,
   `solution/`, `tests/`, `proof/ac1-layout.txt`.
2. **AC2 executable rubric** - `tests/rubric_check.py` and `tests/test.sh`;
   self-test and rubric output in `proof/ac2-rubric.txt`.
3. **AC3 strong-model attempt** - `attempts/deepseek/` and `proof/ac3-attempt.txt`.
4. **AC4 sources and licensing** - `SOURCES.csv`, `RIGHTS.md`, `LICENSE`,
   `THIRD_PARTY_NOTICES.md`, `proof/ac4-rights.txt`.

## Reference-solution benchmark summary

See `proof/final-bench.json` and `proof/final-report.json` for the exact run of
record. The reference run recorded in `proof/` reached reward 1 with score 100
and no blocking findings; its measured ratios are summarised in
`proof/final-summary.md`. Because the benchmark compares medians of interleaved
runs on a shared host, absolute timings vary; the ratios are the reported
quantity.

## Notes on host variance

During construction the build host was shared with other workloads (load average
around 19 on 32 hardware threads). Interleaved runs on the same pinned CPUs keep
the comparison fair, but medians can move between runs. The reference solution
keeps wide margins on latency, checkpoint pause and RSS; throughput depends most
on host noise. The verifier therefore always compares candidate and baseline in
the same run rather than against absolute constants.
