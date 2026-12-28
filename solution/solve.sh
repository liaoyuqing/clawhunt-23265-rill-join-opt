#!/bin/bash
# Reference solution: replace the baseline engine with the optimised one and
# add the three integration tests required by the rubric.
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
APP_DIR="${APP_DIR:-/app}"
export PATH="/usr/local/cargo/bin:$PATH"
export CARGO_NET_OFFLINE=true
mkdir -p "$APP_DIR/tests"
cp "$SCRIPT_DIR/ref/engine.rs" "$APP_DIR/src/engine.rs"
cp "$SCRIPT_DIR/ref/tests/engine_tests.rs" "$APP_DIR/tests/engine_tests.rs"
cd "$APP_DIR"
cargo fmt --all
cargo build --release --offline
cargo test --release --offline
echo "reference solution applied"
