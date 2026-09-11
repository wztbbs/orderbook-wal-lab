#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$ROOT"
export GOMAXPROCS=${GOMAXPROCS:-2}
export CGO_ENABLED=1
if [[ -x "$HOME/.local/opt/go-bench/bin/go" ]]; then export PATH="$HOME/.local/opt/go-bench/bin:$PATH"; fi
# Pin the C library selected for both compilation and execution.
ROCKSDB_PREFIX=${ROCKSDB_PREFIX:-"$HOME/.local/opt/rocksdb-10.10.1"}
if [[ -d "$ROCKSDB_PREFIX/lib" ]]; then
  export PKG_CONFIG_PATH="$ROCKSDB_PREFIX/lib/pkgconfig:${PKG_CONFIG_PATH:-}"
  export LD_LIBRARY_PATH="$ROCKSDB_PREFIX/lib:${LD_LIBRARY_PATH:-}"
fi
if command -v pkg-config >/dev/null && pkg-config --exists rocksdb; then
  export CGO_CFLAGS="${CGO_CFLAGS:-} $(pkg-config --cflags rocksdb)"
  export CGO_CXXFLAGS="${CGO_CXXFLAGS:-} $(pkg-config --cflags rocksdb)"
  export CGO_LDFLAGS="${CGO_LDFLAGS:-} $(pkg-config --libs rocksdb)"
fi
BENCH_DATA_DIR=${BENCH_DATA_DIR:-"$ROOT/bench-data"}
BENCH_REPORT_DIR=${BENCH_REPORT_DIR:-"$ROOT/bench-results/current"}
DURATION=${BENCH_DURATION:-60s}
WARMUP=${BENCH_WARMUP:-5s}
RUNS=${BENCH_RUNS:-5}
BOOK=${BENCH_BOOK_ORDERS:-10000}
monitor_pids=""
cleanup() { for pid in $monitor_pids; do kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; done; monitor_pids=""; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
run_case() {
  local name=$1
  shift
  mkdir -p "$BENCH_DATA_DIR" "$BENCH_REPORT_DIR"
  if [[ -e "$BENCH_REPORT_DIR/$name.json" ]]; then echo "Report exists: choose a new BENCH_REPORT_DIR" >&2; exit 1; fi
  if command -v vmstat >/dev/null; then vmstat 1 >"$BENCH_REPORT_DIR/$name.vmstat.txt" 2>&1 & monitor_pids="$monitor_pids $!"; fi
  if command -v iostat >/dev/null; then iostat -xz 1 >"$BENCH_REPORT_DIR/$name.iostat.txt" 2>&1 & monitor_pids="$monitor_pids $!"; fi
  "$ROOT/bin/bench" "$@" -data-dir "$BENCH_DATA_DIR" -out "$BENCH_REPORT_DIR/$name.json" 2>&1 | tee "$BENCH_REPORT_DIR/$name.txt"
  cleanup
}
case "${1:-help}" in
  build)
    mkdir -p bin
    go build -trimpath -o bin/bench ./cmd/bench
    echo "Built $ROOT/bin/bench; GOMAXPROCS=$GOMAXPROCS"
    ;;
  test)
    go test -p 1 ./matching/... ./persistence/... ./accounts/... ./internal/benchrun/... ./cmd/bench/...
    ;;
  env)
    mkdir -p "$BENCH_DATA_DIR" "$BENCH_REPORT_DIR"
    if compgen -G "$BENCH_REPORT_DIR/*.json" >/dev/null; then echo "Use a fresh BENCH_REPORT_DIR before collecting environment" >&2; exit 1; fi
    {
      date -u
      uname -a
      printf '\ninstance=%s\ndisk=%s\nGOMAXPROCS=%s\ndata-dir=%s\n' "${BENCH_INSTANCE:-unspecified}" "${BENCH_DISK:-unspecified}" "$GOMAXPROCS" "$BENCH_DATA_DIR"
      go version
      pkg-config --modversion rocksdb || true
      git rev-parse HEAD
      git status --short
      git diff --stat
      if [[ -f /etc/os-release ]]; then cat /etc/os-release; fi
      if command -v lscpu >/dev/null; then lscpu; fi
      if command -v free >/dev/null; then free -h; fi
      if command -v lsblk >/dev/null; then lsblk -o NAME,TYPE,SIZE,ROTA,MOUNTPOINTS; fi
      df -h "$BENCH_DATA_DIR"
      if command -v findmnt >/dev/null; then findmnt -T "$BENCH_DATA_DIR"; fi
      if [[ -x bin/bench ]]; then
        if command -v sha256sum >/dev/null; then sha256sum bin/bench; else shasum -a 256 bin/bench; fi
      fi
    } 2>&1 | tee "$BENCH_REPORT_DIR/environment.txt"
    ;;
  smoke)
    run_case smoke-match match -commands 128 -book-orders 100 -warmup 0s -runs 1 -wal=true
    run_case smoke-wal wal -duration 200ms -warmup 0s -runs 1 -workers 2 -batch 4
    run_case smoke-recovery recovery -book-orders 100 -tail 40 -runs 1
    ;;
  match)
    run_case match-no-wal match -duration "$DURATION" -warmup "$WARMUP" -runs "$RUNS" -book-orders "$BOOK" -wal=false
    run_case match-wal match -duration "$DURATION" -warmup "$WARMUP" -runs "$RUNS" -book-orders "$BOOK" -wal=true
    ;;
  latency)
    if [[ -z "${BENCH_RATE:-}" ]]; then
      BENCH_RATE=$(python3 - "$BENCH_REPORT_DIR/match-wal.json" <<'PYRATE'
import json,sys
with open(sys.argv[1]) as f: r=json.load(f)
assert r['options']['mode']=='match' and r['options']['wal']
assert all(x['verified'] for x in r['runs'])
rates=sorted(x['commands_per_second'] for x in r['runs'])
print(max(1,int(rates[(len(rates)-1)//2]*0.7)))
PYRATE
)
    fi
    echo "Latency target: $BENCH_RATE cmd/s (default: 70% of measured WAL throughput)"
    run_case "latency-$BENCH_RATE" match -duration "$DURATION" -warmup "$WARMUP" -runs "$RUNS" -book-orders "$BOOK" -wal=true -rate "$BENCH_RATE"
    ;;
  wal)
    run_case wal-1x1 wal -duration "$DURATION" -warmup "$WARMUP" -runs "$RUNS" -workers 1 -batch 1
    run_case wal-4x64 wal -duration "$DURATION" -warmup "$WARMUP" -runs "$RUNS" -workers 4 -batch 64
    run_case wal-4x256 wal -duration "$DURATION" -warmup "$WARMUP" -runs "$RUNS" -workers 4 -batch 256
    ;;
  recovery)
    run_case recovery-snapshot recovery -book-orders "$BOOK" -tail 0 -runs "$RUNS"
    run_case recovery-tail-100k recovery -book-orders "$BOOK" -tail 100000 -runs "$RUNS"
    ;;
  report)
    "$ROOT/bin/bench" report -dir "$BENCH_REPORT_DIR" | tee "$BENCH_REPORT_DIR/summary.md"
    echo "Copy summary.md plus environment.txt; retain JSON and monitoring files."
    ;;
  *)
    echo "Usage: bash scripts/bench.sh build|test|env|smoke|match|latency|wal|recovery|report"
    echo "Override BENCH_DATA_DIR, BENCH_REPORT_DIR, BENCH_INSTANCE, BENCH_DISK, BENCH_DURATION, BENCH_RUNS."
    exit 1
    ;;
esac
