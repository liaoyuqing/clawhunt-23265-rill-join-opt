# Rill

Rill is a deterministic dual-stream windowed join engine. This checkout is the
baseline you are asked to optimise; the complete behavioural specification is
in the task instruction.

## Build and smoke test

```
cargo build --release --offline
cargo test --release --offline
./target/release/rill gen --seed 7 --events 200000 --partitions 3 --out /tmp/events.jsonl
./target/release/rill run --input /tmp/events.jsonl --output /tmp/joined.jsonl \
    --metrics /tmp/metrics.json --partitions 3 --window-ms 30000 --lateness-ms 5000 \
    --checkpoint-dir /tmp/rill-ckpt --checkpoint-every 50000
```

The baseline has no dependencies outside the Rust standard library. Do not add
crates: verification runs with `--offline` and the rubric requires zero external
dependencies.

Fault injection hook used by recovery tests: when the environment variable
`RILL_CRASH_AT_CHECKPOINT` is set to a positive integer n, the process must abort
immediately after the n-th checkpoint committed by that process becomes durable.
