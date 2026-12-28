# Optimise the Rill dual-stream join engine

You are working in `/app`, a Rust 1.85 crate named `rill` with no external
dependencies. Rill is a deterministic dual-stream windowed join engine. The
current implementation is correct but slow. Your job is to make it much faster,
more responsive and smaller while preserving its exact observable behaviour.

## Build and tools

- The environment is offline. `cargo` is on `PATH`; `rustfmt` and `clippy` are
  installed. There is no network access at agent runtime or verification time.
- The machine has 4 vCPUs and 4096 MB of RAM. Do not add crates: `Cargo.toml`
  must keep `[dependencies]` empty.
- Put integration tests under `tests/` (they are allowed to use `unwrap`);
  production code under `src/` must not contain `.unwrap(`, `.expect(`,
  `panic!`, `todo!`, `unimplemented!` or `unreachable!`.
- Only these paths may be changed or added: `src/**`, `tests/**`, `benches/**`,
  `Cargo.toml`, `Cargo.lock`, `README.md`, `.gitignore`. Everything else under
  `/app` is out of scope.

## Input format

`rill gen` writes canonical JSON Lines, one event per line, fixed field order,
no spaces:

```
{"s":"o","p":1,"q":0,"t":1700000010182,"k":51,"a":105517}
```

- `s`: side, `"o"` order or `"p"` payment.
- `p`: partition, `0 .. partitions-1`.
- `q`: per-partition sequence number. In normal input it increases strictly per
  partition in file order; seq 0 is valid in every partition.
- `t`: event time in milliseconds, `t >= 0`.
- `k`: join key (order id).
- `a`: signed amount.

`rill gen --seed S --events N --partitions P --out FILE [--windows W]
[--hot-partition-bps B]` must keep producing byte-identical output to the
baseline for the same flags. The verifier uses its own trusted copy of `gen`, so
changing `gen` cannot help you.

## Processing semantics (must be preserved exactly)

Process non-empty input lines in file order. For each partition keep
`wm[p]` (initially a very small number) and `last_seq[p]` (initially -1):

1. If `q <= last_seq[p]`, the event is a duplicate: increment `duplicates` and
   ignore it (do not touch `last_seq`, watermark or state).
2. Otherwise set `last_seq[p] = q`. If `t < wm[p]`, the event is late: increment
   `late_dropped` and `late_by_partition[p]` and ignore it.
3. Otherwise update `wm[p] = max(wm[p], t - lateness_ms)`. The window end is
   `w = (floor(t / window_ms) + 1) * window_ms`.
4. Group events by `(w, p, k)`. For an order: `oc += 1`, `oa += a`, and
   `os = min(order q in the group)`. For a payment: `pc += 1`, `pa += a`.
   Amount sums use 64-bit wrapping arithmetic.
5. Every window with `w <= wm[p]` is closed for partition `p`. At end of input
   all remaining open windows are closed. Closing a group emits one row if both
   `oc > 0` and `pc > 0`; if only orders arrived it increments
   `unmatched_orders`; if only payments arrived it increments
   `unmatched_payments`.

Output is one canonical JSON object per matched group, LF-terminated, sorted by
`(w, k, os, p)` ascending:

```
{"w":1700000040000,"k":9,"p":0,"os":1,"oc":1,"pc":1,"oa":356131,"pa":324979}
```

Fields: `w` window end, `k` key, `p` partition, `os` minimum order seq, `oc`
order count, `pc` payment count, `oa` sum of order amounts, `pa` sum of payment
amounts. The output bytes must be identical for any arrival order that yields
the same groups, and identical to an uninterrupted run after crash recovery.

## CLI contract

`rill run --input FILE --output FILE --metrics FILE [--partitions P]`
`[--window-ms MS] [--lateness-ms MS] [--checkpoint-dir DIR]
[--checkpoint-every N]`

- Defaults: `--partitions 3`, `--window-ms 30000`, `--lateness-ms 5000`,
  `--checkpoint-every 0` (off). `--checkpoint-every` requires `--checkpoint-dir`.
- `--checkpoint-every N` (N > 0): every N non-empty input lines, commit a
  durable checkpoint so a later run with the same `--checkpoint-dir` resumes
  from the last committed checkpoint and produces exactly the same output and
  cumulative counters as an uninterrupted run. Checkpoints must be crash-safe:
  a crash during checkpoint I/O may not corrupt the last committed checkpoint.
- Fault injection: if env var `RILL_CRASH_AT_CHECKPOINT=n` (n >= 1), the process
  must abort immediately (non-zero signal exit, no graceful flush) right after
  the n-th checkpoint it commits in this process becomes durable. The verifier
  kills and resumes the engine several times.
- Invalid input, missing files or out-of-range partitions exit non-zero.

`--metrics` writes one JSON object with at least these keys (verified values are
checked exactly against the oracle): `events_read` (non-empty lines read in total,
including duplicates and late events; cumulative across recovery), `duplicates`,
`late_dropped`, `late_by_partition` (array of length partitions), `join_rows`,
`unmatched_orders`, `unmatched_payments`, `checkpoints` (cumulative durable
checkpoints), `elapsed_ms`, `throughput_events_per_sec`,
`join_latency_p99_ms`, `checkpoint_pause_p99_ms`, `peak_rss_kb`.

- `elapsed_ms` and `throughput_events_per_sec = events_read / elapsed_seconds`
  cover the whole run of that process (including recovery and output writing).
- Latency samples: for every 16th non-empty input line (0-based index,
  `index % 16 == 0`), measure from the moment the engine begins handling the
  line (before parsing) until the event has been applied to state; samples are
  taken for accepted events only. `join_latency_p99_ms` is the nearest-rank P99
  (index `ceil(0.99 * n) - 1` on sorted samples, in ms).
- `checkpoint_pause_p99_ms`: P99 over per-checkpoint pauses, i.e. the time the
  processing path is blocked by checkpointing. For the baseline this includes
  cloning/serialising/fsyncing; a design that offloads durable I/O can report
  only the fence/swap pause. The benchmark compares this value with the baseline.
- `peak_rss_kb`: VmHWM from `/proc/self/status` at the end of the run (0 when
  unavailable). Do not compute or report it any other way.
- Extra keys are allowed; the JSON must parse with a standard parser.

## Performance targets

The verifier benchmarks 3,000,000 generated events (3 partitions, 100 time
windows, 30 s window, 5 s allowed lateness, checkpoint every 100,000 events) on
4 vCPUs / 4 GB. It runs 2 warmups and 5 measured rounds of the trusted baseline
and your build in alternating order, compares medians, and also runs a
hot-partition scenario (90% of events land in partition 0). Its targets:

| Metric | Full target | Entry target |
| --- | --- | --- |
| Throughput (events/s) vs baseline | >= 2.5x | >= 1.5x |
| Join latency P99 vs baseline | <= 0.55x | <= 0.75x |
| Checkpoint pause P99 vs baseline | <= 0.25x | <= 0.50x |
| Peak RSS vs baseline | <= 0.85x | <= 1.00x |

Hot-partition throughput must be >= 1.5x baseline for the quality rubric.

## Rubric and blocking criteria

Scoring uses `rubric_check.py` from the verifier: 20 yes/no items worth 5
points each (100 total) covering performance (the 8 threshold tiers above),
code quality, test quality, modification scope and code style. The rubric is
fully described in `/tests/rubric_check.py` (read it if you can access it).
Facts you need:

- You must add at least three tests that pass under `cargo test --release
  --offline`; their names must contain `checkpoint`, `recover` or `crash`, and
  `backpressure`, `bounded` or `queue` respectively.
- `cargo fmt --all -- --check` and `cargo clippy --release --offline -- -D
  warnings` must exit 0. `cargo metadata` must list exactly one package (`rill`)
  with no dependencies.
- Blocking criteria (any one forces a zero score): any oracle byte/counter
  mismatch; recovery or replay mismatch; non-deterministic output; changing
  tests, harness, specification, thresholds or seeds; hard-coded outputs or
  skipped events; tampering with the clock or VmHWM; network use at runtime;
  build failure or verification timeout.
- Reward is 1 only when there is no blocking finding and all four full
  performance targets are met.

## Running the verifier locally

Inside the container the verifier is mounted at `/tests`; the reference solution
is at `/solution` (not mounted for agents). From `/app` run:

```
cargo build --release --offline
cargo test --release --offline
bash /tests/test.sh
```

`bash /tests/test.sh` builds your crate and a trusted baseline, runs 100
scaled oracle-differential cases, 11 edge cases, generator compatibility,
determinism, six crash-recovery configurations, the 3M-event benchmark, the
hot-partition scenario and the rubric, then writes the reward to
`/logs/verifier/reward.txt`. Expect a full verification run to take a few
minutes; do not edit anything under `/tests`.
