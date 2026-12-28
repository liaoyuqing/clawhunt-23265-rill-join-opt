#!/bin/bash
# Rill task verifier. Writes 1/0 to $REWARD_DIR/reward.txt (Harbor: /logs/verifier).
# Local run: REWARD_DIR=/tmp/reward bash tests/test.sh
set -u
TESTS_DIR="$(cd "$(dirname "$0")" && pwd)"
APP_DIR="${APP_DIR:-/app}"
WORK="${RILL_VERIFY_WORK:-/tmp/rill-verify}"
REWARD_DIR="${REWARD_DIR:-/logs/verifier}"
mkdir -p "$WORK" "$REWARD_DIR"
export PATH="/usr/local/cargo/bin:$PATH"
export CARGO_NET_OFFLINE=true
exec > >(tee "$WORK/test.log") 2>&1

echo "[verify] start $(date -u +%FT%TZ)"
rm -f "$WORK/cases.json" "$WORK/bench.json" "$WORK/report.json"
BUILD_OK=0
if [ -f "$APP_DIR/Cargo.toml" ]; then
  echo "[verify] building candidate"
  if (cd "$APP_DIR" && cargo build --release --offline); then BUILD_OK=1; fi
fi
echo "[verify] build_candidate_ok=$BUILD_OK"

echo "[verify] building trusted baseline"
rm -rf "$WORK/baseline_env"
cp -r "$TESTS_DIR/baseline_env" "$WORK/baseline_env"
BASE_BUILD_OK=0
if (cd "$WORK/baseline_env" && CARGO_TARGET_DIR="$WORK/baseline_target" cargo build --release --offline); then BASE_BUILD_OK=1; fi
echo "[verify] build_baseline_ok=$BASE_BUILD_OK"
BASE_BIN="$WORK/baseline_target/release/rill"
CAND_BIN="$APP_DIR/target/release/rill"

if [ "$BUILD_OK" = "1" ] && [ "$BASE_BUILD_OK" = "1" ] && [ -x "$CAND_BIN" ]; then
  echo "[verify] correctness + recovery"
  python3 "$TESTS_DIR/run_cases.py" --candidate "$CAND_BIN" --baseline-bin "$BASE_BIN" --work "$WORK/cases" --out "$WORK/cases.json"
  echo "[verify] run_cases_exit=$?"
  echo "[verify] benchmark"
  BENCH_ARGS=(--candidate "$CAND_BIN" --baseline-bin "$BASE_BIN" --work "$WORK/bench" --out "$WORK/bench.json")
  if [ -n "${RILL_BENCH_CPUS:-}" ]; then BENCH_ARGS+=(--cpus "$RILL_BENCH_CPUS"); fi
  python3 "$TESTS_DIR/bench.py" "${BENCH_ARGS[@]}"
  echo "[verify] bench_exit=$?"
fi

echo "[verify] rubric"
python3 "$TESTS_DIR/rubric_check.py" --workspace "$APP_DIR" --tests-dir "$TESTS_DIR" --cases "$WORK/cases.json" --bench "$WORK/bench.json" --report "$WORK/report.json"
echo "[verify] rubric_exit=$?"

python3 - "$WORK/report.json" "$REWARD_DIR/reward.txt" <<'PY'
import json, sys
try:
    rep = json.load(open(sys.argv[1]))
    reward = 1 if rep.get("success") else 0
    summary = "score=%s blocking=%s success=%s" % (rep.get("score"), len(rep.get("blocking", [])), rep.get("success"))
except Exception as e:  # noqa: BLE001
    reward = 0
    summary = "no report: %s" % e
open(sys.argv[2], "w").write("%d\n" % reward)
open(sys.argv[2] + ".summary", "w").write(summary + "\n")
print("[verify] REWARD=%d %s" % (reward, summary))
PY
cp "$WORK/report.json" "$REWARD_DIR/report.json" 2>/dev/null || true
cp "$WORK/cases.json" "$REWARD_DIR/cases.json" 2>/dev/null || true
cp "$WORK/bench.json" "$REWARD_DIR/bench.json" 2>/dev/null || true
cp "$WORK/test.log" "$REWARD_DIR/test.log" 2>/dev/null || true

if grep -q '^1$' "$REWARD_DIR/reward.txt" 2>/dev/null; then
  echo "[verify] PASS"
else
  echo "[verify] FAIL"
fi
exit 0
