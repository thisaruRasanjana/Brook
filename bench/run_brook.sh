#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

mkdir -p bench/results
WORK_DIR="$(mktemp -d)"
BROKER_PID=""

cleanup() {
  if [[ -n "$BROKER_PID" ]] && kill -0 "$BROKER_PID" 2>/dev/null; then
    kill "$BROKER_PID" 2>/dev/null || true
    wait "$BROKER_PID" 2>/dev/null || true
  fi
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

echo "Building brook and brookbench..."
make build >/dev/null

BROOK_BIN="bin/brook"
BENCH_BIN="bin/brookbench"
BIN_SIZE="$(ls -lh "$BROOK_BIN" | awk '{print $5}')"

cat > "$WORK_DIR/brook.yaml" <<EOF
node.id: 1
data.dir: "$WORK_DIR/data"
listen.addr: "127.0.0.1:19092"
admin.addr: "127.0.0.1:19093"
log.level: "warn"
sync.mode: "os"
EOF

START_NS="$(python3 -c 'import time; print(time.time_ns())')"
"$BROOK_BIN" --config "$WORK_DIR/brook.yaml" --pprof >"$WORK_DIR/brook.log" 2>&1 &
BROKER_PID=$!

for _ in $(seq 1 100); do
  if curl -fsS "http://127.0.0.1:19093/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.02
done
READY_NS="$(python3 -c 'import time; print(time.time_ns())')"
STARTUP_MS="$(python3 -c "print(f'{($READY_NS - $START_NS)/1e6:.1f}')")"

IDLE_RSS_KB="$(ps -o rss= -p "$BROKER_PID" | tr -d ' ')"
IDLE_RSS_MB="$(python3 -c "print(f'{$IDLE_RSS_KB/1024:.2f}')")"

echo "Broker started in ${STARTUP_MS} ms | binary=${BIN_SIZE} | idle_rss=${IDLE_RSS_MB} MiB"

OUT_MD="bench/results/phase4-single-node.md"
{
  echo "# Phase 4 Single-Node Benchmark Results"
  echo ""
  echo "- **Host:** $(uname -sm) ($(sysctl -n machdep.cpu.brand_string 2>/dev/null || lscpu | awk -F: '/Model name/{print $2}' | xargs))"
  echo "- **Go:** $(go version)"
  echo "- **Binary size (\`bin/brook\`):** ${BIN_SIZE}"
  echo "- **Startup time (to \`/healthz\`):** ${STARTUP_MS} ms"
  echo "- **Idle RSS:** ${IDLE_RSS_MB} MiB"
  echo "- **Sync mode:** \`os\`"
  echo ""
  echo "| Workload | Partitions | Msg Size | Batch | Acks | Workers | Throughput (msgs/s) | Throughput (MB/s) | p50 (ms) | p99 (ms) | p99.9 (ms) |"
  echo "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
} > "$OUT_MD"

run_case() {
  local name="$1"
  local topic="$2"
  local parts="$3"
  local mode="$4"
  local msgs="$5"
  local msg_size="$6"
  local batch="$7"
  local acks="$8"
  local workers="$9"

  local json_out
  json_out="$("$BENCH_BIN" \
    --addr 127.0.0.1:19092 \
    --topic "$topic" \
    --partitions "$parts" \
    --mode "$mode" \
    --messages "$msgs" \
    --msg-size "$msg_size" \
    --batch-size "$batch" \
    --acks "$acks" \
    --workers "$workers" \
    --warmup 2000 \
    --json)"

  python3 - "$name" "$json_out" >> "$OUT_MD" <<'PY'
import json, sys
name = sys.argv[1]
d = json.loads(sys.argv[2])
print(f"| {name} | {d['partitions']} | {d['msg_size_bytes']} B | {d['batch_size']} | {d['acks']} | {d['workers']} | {d['msgs_per_sec']:,.0f} | {d['mb_per_sec']:.2f} | {d['p50_ms']:.3f} | {d['p99_ms']:.3f} | {d['p999_ms']:.3f} |")
PY
}

run_case "produce-100B-1p-acks1" "b-100b-1p" 1 produce 100000 100 100 1 1
run_case "produce-100B-1p-acks0" "b-100b-1p-a0" 1 produce 100000 100 100 0 1
run_case "produce-1KB-1p-acks1"  "b-1kb-1p"  1 produce 100000 1024 100 1 1
run_case "produce-1KB-4p-acks1"  "b-1kb-4p"  4 produce 100000 1024 100 1 4
run_case "consume-1KB-4p"        "b-1kb-4p"  4 consume 100000 1024 100 1 4

# Capture CPU profile while running a sustained mixed workload.
curl -fsS "http://127.0.0.1:19093/debug/pprof/profile?seconds=3" -o "$WORK_DIR/cpu.pprof" &
PPROF_PID=$!
run_case "mixed-1KB-4p-acks1"    "b-mix-4p"  4 mixed   150000 1024 100 1 4
wait "$PPROF_PID" || true

LOAD_RSS_KB="$(ps -o rss= -p "$BROKER_PID" | tr -d ' ')"
LOAD_RSS_MB="$(python3 -c "print(f'{$LOAD_RSS_KB/1024:.2f}')")"
curl -fsS "http://127.0.0.1:19093/debug/pprof/heap" -o "$WORK_DIR/heap.pprof" || true

{
  echo ""
  echo "- **Under-load RSS:** ${LOAD_RSS_MB} MiB"
  echo ""
  echo "## pprof Top CPU (during mixed workload)"
  echo '```'
  go tool pprof -top -nodecount=15 "$WORK_DIR/cpu.pprof" 2>/dev/null || echo "cpu profile unavailable"
  echo '```'
  echo ""
  echo "## pprof Top Heap Inuse"
  echo '```'
  go tool pprof -top -inuse_space -nodecount=12 "$WORK_DIR/heap.pprof" 2>/dev/null || echo "heap profile unavailable"
  echo '```'
} >> "$OUT_MD"

echo "Wrote benchmark report to $OUT_MD (under-load RSS: ${LOAD_RSS_MB} MiB)"
