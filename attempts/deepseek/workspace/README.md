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

The crate has no dependencies outside the Rust standard library. Do not add
crates: verification runs with `--offline` and the rubric requires zero external
dependencies.

## Optimised implementation notes

The engine keeps the exact observable semantics of the original implementation
while removing the overhead that dominated its runtime:

* `src/event.rs` parses the canonical generator format with an allocation-free
  byte scanner and falls back to the original generic parser for any other
  line, so the accepted input language is unchanged.
* `src/state.rs` keeps active windows in a small sorted vector per partition
  and groups in an open-addressed table with a cheap multiplicative hash.
  Emitted rows are stored in shared, fixed-size chunks (`Arc<Vec<OutRow>>`).
* `src/engine.rs` processes input on a single thread (no mutex, channel or
  queue per event). Checkpoints freeze the row chunk list, clone only the
  small active window state and hand the snapshot to the writer thread.
* `src/checkpoint.rs` appends one self-describing, checksummed record per
  checkpoint to `journal.bin` and fsyncs it. A record contains the full active
  state plus the output rows emitted since the previous checkpoint, so durable
  I/O is incremental and costs one fsync on the common path. Recovery replays
  records until the first torn/corrupt one and truncates the journal there,
  which keeps the last committed checkpoint intact across crashes.
* `src/output.rs` formats the final sorted rows with a hand-written integer
  writer.

The `RILL_CRASH_AT_CHECKPOINT` hook is honoured by the writer thread right
after the checkpoint record becomes durable.

Fault injection hook used by recovery tests: when the environment variable
`RILL_CRASH_AT_CHECKPOINT` is set to a positive integer n, the process must abort
immediately after the n-th checkpoint committed by that process becomes durable.
