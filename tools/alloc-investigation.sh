#!/usr/bin/env bash
# tools/alloc-investigation.sh
#
# Regenerates every number quoted in docs/adr/0003: per-phase allocation
# histograms on the ingest hot path (external mode, instrumented server),
# glibc malloc/free pair cost measured at THIS workload's own size
# distribution (tools/mallocbench.c), per-record decode/mapping timing
# (uninstrumented probe), and the writer's saturation point (throughput ramp)
# — all on Linux, release builds, seed 42, default configuration.
#
# Requirements: Linux with bash 4+, cargo (rust 1.100), cc, /proc, and a
# tmpfs writable at TMPFS_ROOT (default /dev/shm; give the container
# --shm-size generously). The repo's own benchmark toolchain image is the
# intended environment (adapt the host path to your checkout):
#
#   MSYS_NO_PATHCONV=1 docker run --rm --name otel-alloc-ab \
#     -v "C:/Users/nadol/repos/otel-sqlite:/src" -w /src \
#     -v otel-alloc-ab-target:/target -e CARGO_TARGET_DIR=/target \
#     -v otel-alloc-ab-cargo:/usr/local/cargo/registry \
#     --shm-size 3g --cpuset-cpus 0-3 \
#     -e GIT_REV=0c8ec0155e5265db8b2ef6a5b0c71f80bcbf2b34 \
#     rust:1.100-bookworm bash tools/alloc-investigation.sh
#
# Environment knobs (defaults in parentheses):
#   OUT_DIR      artifact directory (results/alloc-ab/<utc timestamp>)
#   GIT_REV      recorded revision (git rev-parse HEAD, else "unknown")
#   RATE         baseline offered records/s (1000)
#   DURATION     baseline measurement seconds (60)
#   WARMUP       baseline warm-up seconds (10)
#   TICK_SECS    allocator report cadence seconds (10)
#   SAT_DURATION seconds per saturation ramp step (6)
#   SHAPES       comma list label:body_size:attributes:resources
#                (default:120:4:4,stressed:1024:8:500)
#   TMPFS_ROOT   tmpfs parent for throwaway run dirs (/dev/shm)
#   SERVER_PIN   cpuset for the server process via taskset (0,1)
#   SKIP_BUILD   1 to reuse binaries already in $OUT_DIR/bin
#
# Artifacts (all under OUT_DIR): env.txt, build.log, summary.txt,
# metrics.tsv, server-<shape>.log, e2e-<shape>.{json,log},
# hist-<shape>/alloc-hist-*.{json,tsv}, delta-<shape>.{json,tsv},
# malloc-ceiling-<shape>.json, probe-<mode>-<shape>.log,
# timing-<mode>-<shape>.txt, counts-<mode>-<shape>.{json,tsv},
# saturation-<shape>.{json,log}.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT_DIR="${OUT_DIR:-$REPO_ROOT/results/alloc-ab/$(date -u +%Y%m%dT%H%M%SZ)}"
RATE="${RATE:-1000}"
DURATION="${DURATION:-60}"
WARMUP="${WARMUP:-10}"
TICK_SECS="${TICK_SECS:-10}"
SAT_DURATION="${SAT_DURATION:-6}"
SHAPES="${SHAPES:-default:120:4:4,stressed:1024:8:500}"
TMPFS_ROOT="${TMPFS_ROOT:-/dev/shm}"
SERVER_PIN="${SERVER_PIN:-0,1}"
ARM="${ARM:-baseline+instrumented}"
GIT_REV="${GIT_REV:-$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)}"
REL_BIN_DIR="${CARGO_TARGET_DIR:-$REPO_ROOT/target}/release"
# The single listener this harness drives; hex form for the /proc probe.
LISTEN_PORT_HEX=$(printf '%04X' 4317)

mkdir -p "$OUT_DIR/bin"
BIN="$OUT_DIR/bin"
SUMMARY="$OUT_DIR/summary.txt"
METRICS="$OUT_DIR/metrics.tsv"
: > "$SUMMARY"
: > "$METRICS"

log() { printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$SUMMARY"; }

stop_server() { # rundir
  local pid
  pid=$(cat "$1/server.pid" 2>/dev/null || true)
  [ -n "$pid" ] || return 0
  # TERM is never ignored by a shell background job, and the server's
  # shutdown_signal() catches it on Unix; INT stays as the manual fallback.
  kill -TERM "$pid" 2>/dev/null || true
  local i
  for i in $(seq 1 100); do
    kill -0 "$pid" 2>/dev/null || return 0
    sleep 0.2
  done
  kill -KILL "$pid" 2>/dev/null || true
}

cleanup() {
  local d
  for d in "$TMPFS_ROOT"/alloc-ab-*; do
    [ -d "$d" ] || continue
    stop_server "$d" 2>/dev/null || true
    rm -rf "$d" 2>/dev/null || true
  done
}
trap cleanup EXIT

record_env() {
  {
    echo "arm=$ARM"
    echo "git_revision=$GIT_REV"
    rustc --version
    cargo --version
    echo "kernel=$(uname -sr)"
    echo "nproc=$(nproc)"
    echo "cpus_allowed=$(awk '/Cpus_allowed_list/ {print $2}' /proc/self/status)"
    echo "server_pin=$SERVER_PIN"
    awk '/MemTotal/ {print "mem_total_kib=" $2}' /proc/meminfo
    if [ -e /.dockerenv ]; then echo "container=yes"; else echo "container=no"; fi
    head -n 1 /proc/version
    echo "tmpfs_root=$TMPFS_ROOT"
    echo "rate=$RATE duration=$DURATION warmup=$WARMUP tick_secs=$TICK_SECS sat_step_secs=$SAT_DURATION"
    echo "shapes=$SHAPES"
  } > "$OUT_DIR/env.txt"
}

# bash's /dev/tcp redirection is unreliable inside these containers (it
# fails to connect even against a kernel-confirmed listener), so readiness is
# read from the kernel's own socket table instead.
port_listening() { # hex-port
  awk -v p=":$1" 'NR > 1 && index($2, p) > 0 && $4 == "0A" { found = 1 } END { exit found ? 0 : 1 }' /proc/net/tcp
}

wait_for_port() { # hex-port timeout_secs
  local deadline=$((SECONDS + $2))
  while [ "$SECONDS" -lt "$deadline" ]; do
    if port_listening "$1"; then
      return 0
    fi
    sleep 0.2
  done
  return 1
}

server_pid_of() { cat "$1/server.pid" 2>/dev/null || true; }

server_cpu_jiffies() { awk '{print $14 + $15}' "/proc/$1/stat" 2>/dev/null || echo 0; }

wait_port_free() { # timeout_secs — fails loudly if the port stays open
  local deadline=$((SECONDS + $1))
  while [ "$SECONDS" -lt "$deadline" ]; do
    if ! port_listening "$LISTEN_PORT_HEX"; then
      return 0
    fi
    sleep 0.2
  done
  return 1
}

server_launcher() {
  if command -v taskset >/dev/null 2>&1; then
    printf '%s\n' taskset -c "$SERVER_PIN" env
  else
    printf '%s\n' env
  fi
}

start_instrumented_server() { # rundir log histdir
  # exec through the launcher so the recorded pid is the server process
  # itself, never an intermediate shell that would survive stop_server.
  local launcher
  launcher=$(server_launcher)
  (cd "$1" && exec $launcher \
     OTEL_ALLOC_REPORT_DIR="$3" OTEL_ALLOC_REPORT_SECS="$TICK_SECS" \
     RUST_LOG=warn "$BIN/sigdfl" "$BIN/otel-sqlite.instrumented" > "$2" 2>&1) &
  echo $! > "$1/server.pid"
  wait_for_port "$LISTEN_PORT_HEX" 60 || { log "ERROR: instrumented server did not open 4317"; return 1; }
}

start_plain_server() { # rundir log
  local launcher
  launcher=$(server_launcher)
  (cd "$1" && exec $launcher RUST_LOG=warn \
     "$BIN/sigdfl" "$BIN/otel-sqlite.plain" > "$2" 2>&1) &
  echo $! > "$1/server.pid"
  wait_for_port "$LISTEN_PORT_HEX" 60 || { log "ERROR: plain server did not open 4317"; return 1; }
}

build_mallocbench() {
  cc -O2 -o "$BIN/mallocbench" "$REPO_ROOT/tools/mallocbench.c"
  cc -O2 -o "$BIN/sigdfl" "$REPO_ROOT/tools/sigdfl.c"
  log "built mallocbench and sigdfl"
}

build_variants() {
  if [ "${SKIP_BUILD:-0}" = "1" ] && [ -x "$BIN/otel-sqlite.instrumented" ]; then
    log "SKIP_BUILD=1: reusing binaries in $BIN"
    return 0
  fi
  log "building default (uninstrumented) release binaries"
  cargo build --release --locked -p otel-sqlite -p otel-sqlite-e2e \
    2>&1 | tee "$OUT_DIR/build.log"
  cp "$REL_BIN_DIR/otel-sqlite" "$BIN/otel-sqlite.plain"
  cp "$REL_BIN_DIR/otel-sqlite-e2e" "$BIN/otel-sqlite-e2e.plain"
  cp "$REL_BIN_DIR/otel-sqlite-alloc-probe" "$BIN/probe.plain"
  log "building instrumented release binaries"
  cargo build --release --locked -p otel-sqlite \
    --features otel-sqlite-ingress/alloc-instrument,otel-sqlite-storage/alloc-instrument \
    2>&1 | tee -a "$OUT_DIR/build.log"
  cp "$REL_BIN_DIR/otel-sqlite" "$BIN/otel-sqlite.instrumented"
  cargo build --release --locked -p otel-sqlite-e2e --features alloc-instrument \
    2>&1 | tee -a "$OUT_DIR/build.log"
  cp "$REL_BIN_DIR/otel-sqlite-alloc-probe" "$BIN/probe.instrumented"
  log "binaries staged in $BIN"
}

run_counting() { # label body attrs res
  local label=$1 body=$2 attrs=$3 res=$4
  local rundir hist pid cpu0 cpu1 accepted records_in_window delta
  rundir=$(mktemp -d "$TMPFS_ROOT/alloc-ab-$label-XXXXXX")
  hist="$OUT_DIR/hist-$label"
  rm -rf "$hist"
  mkdir -p "$hist"
  log "shape $label: instrumented counting run (body=$body attrs=$attrs res=$res rate=$RATE)"
  start_instrumented_server "$rundir" "$OUT_DIR/server-$label.log" "$hist"
  pid=$(server_pid_of "$rundir")
  cpu0=$(server_cpu_jiffies "$pid")
  OTEL_SQLITE_BENCH_GIT_REV="$GIT_REV" "$BIN/otel-sqlite-e2e.plain" \
    --scenario baseline --rate "$RATE" --duration-secs "$DURATION" \
    --warmup-secs "$WARMUP" --seed 42 --body-size "$body" \
    --attributes "$attrs" --resources "$res" \
    --endpoint http://127.0.0.1:4317 --db-path "$rundir/otel-logs.db" \
    --output "$OUT_DIR/e2e-$label.json" > "$OUT_DIR/e2e-$label.log" 2>&1
  cpu1=$(server_cpu_jiffies "$pid")
  stop_server "$rundir"
  if ! wait_port_free 30; then
    log "ERROR: port 4317 still open after stopping the counting server ($label)"
    return 1
  fi
  rm -rf "$rundir"

  accepted=$(grep -o '"achieved_accepted_records_per_second": [0-9.]*' \
    "$OUT_DIR/e2e-$label.json" | head -n 1 | grep -o '[0-9.]*$' || true)
  records_in_window=$(awk -v r="${accepted:-$RATE}" -v t="$TICK_SECS" \
    'BEGIN { printf "%d", r * t }')
  delta=$(ls "$hist"/alloc-hist-*.tsv 2>/dev/null | sort | tail -n 2 | head -n 1 || true)
  if [ -z "$delta" ]; then
    log "ERROR: no allocator report ticks for shape $label"
    return 1
  fi
  # Second-newest tick: a full TICK_SECS window inside the steady measurement.
  cp "$delta" "$OUT_DIR/delta-$label.tsv"
  if [ -f "${delta%.tsv}.json" ]; then cp "${delta%.tsv}.json" "$OUT_DIR/delta-$label.json"; fi
  "$BIN/mallocbench" "$OUT_DIR/delta-$label.tsv" "$OUT_DIR/malloc-ceiling-$label.json" \
    "$records_in_window" | tee -a "$SUMMARY"
  printf 'server_cpu_ms\t%s\t%s\n' "$label" "$(( (cpu1 - cpu0) * 10 ))" >> "$METRICS"
  printf 'records_measured\t%s\t%s\n' "$label" "$((RATE * DURATION))" >> "$METRICS"
  printf 'records_in_window\t%s\t%s\n' "$label" "$records_in_window" >> "$METRICS"

  local mode
  for mode in decode map; do
    log "shape $label: probe $mode (plain timing, then instrumented counts)"
    "$BIN/probe.plain" --mode "$mode" --body-size "$body" --attributes "$attrs" \
      --resources "$res" --output "$OUT_DIR/timing-$mode-$label" \
      | tee "$OUT_DIR/probe-$mode-$label.log"
    "$BIN/probe.instrumented" --mode "$mode" --body-size "$body" \
      --attributes "$attrs" --resources "$res" --output "$OUT_DIR/counts-$mode-$label" \
      | tee -a "$OUT_DIR/probe-$mode-$label.log"
  done
}

run_saturation() { # label body attrs res
  local label=$1 body=$2 attrs=$3 res=$4
  local rundir sat
  rundir=$(mktemp -d "$TMPFS_ROOT/alloc-ab-sat-$label-XXXXXX")
  log "shape $label: saturation ramp (plain server, $SAT_DURATION-second steps)"
  start_plain_server "$rundir" "$OUT_DIR/server-sat-$label.log"
  OTEL_SQLITE_BENCH_GIT_REV="$GIT_REV" "$BIN/otel-sqlite-e2e.plain" \
    --scenario throughput --duration-secs "$SAT_DURATION" --warmup-secs "$WARMUP" \
    --seed 42 --body-size "$body" --attributes "$attrs" --resources "$res" \
    --endpoint http://127.0.0.1:4317 --db-path "$rundir/otel-logs.db" \
    --output "$OUT_DIR/saturation-$label.json" > "$OUT_DIR/saturation-$label.log" 2>&1
  stop_server "$rundir"
  if ! wait_port_free 30; then
    log "ERROR: port 4317 still open after stopping the saturation server ($label)"
    return 1
  fi
  rm -rf "$rundir"
  sat=$(grep '"achieved_accepted_records_per_second"' "$OUT_DIR/saturation-$label.json" \
    | grep -o '[0-9.]*$' | sort -g | tail -n 1 || true)
  printf 'sat_rec_s\t%s\t%s\n' "$label" "${sat:-0}" >> "$METRICS"
  log "shape $label: saturation accepted ~= ${sat:-0} records/s"
}

phase_val() { # json phase-key
  grep -o "\"$2\": [0-9.]*" "$1" 2>/dev/null | head -n 1 | grep -o '[0-9.]*$' || echo 0
}

summarize_label() { # label
  local label=$1
  local ceil_json="$OUT_DIR/malloc-ceiling-$label.json"
  [ -f "$ceil_json" ] || return 0
  local decode_ns map_ns dec map enq wrt oth total
  decode_ns=$(grep -o 'ns_per_record=[0-9.]*' "$OUT_DIR/probe-decode-$label.log" \
    | head -n 1 | cut -d= -f2 || true)
  map_ns=$(grep -o 'ns_per_record=[0-9.]*' "$OUT_DIR/probe-map-$label.log" \
    | head -n 1 | cut -d= -f2 || true)
  dec=$(phase_val "$ceil_json" decode)
  map=$(phase_val "$ceil_json" map)
  enq=$(phase_val "$ceil_json" enqueue)
  wrt=$(phase_val "$ceil_json" writer_txn)
  oth=$(phase_val "$ceil_json" other)
  total=$(phase_val "$ceil_json" total_ceiling_ns_per_record)
  local sat server_cpu recs ingest_alloc ingest_cpu pct_ingest writer_ns pct_writer pct_total
  sat=$(awk -F'\t' -v l="$label" '$1 == "sat_rec_s" && $2 == l {print $3}' "$METRICS")
  server_cpu=$(awk -F'\t' -v l="$label" '$1 == "server_cpu_ms" && $2 == l {print $3}' "$METRICS")
  recs=$(awk -F'\t' -v l="$label" '$1 == "records_measured" && $2 == l {print $3}' "$METRICS")
  ingest_alloc=$(awk -v d="$dec" -v m="$map" -v e="$enq" 'BEGIN { print d + m + e }')
  ingest_cpu=$(awk -v d="${decode_ns:-0}" -v m="${map_ns:-0}" 'BEGIN { print d + m }')
  pct_ingest=$(awk -v a="$ingest_alloc" -v b="$ingest_cpu" \
    'BEGIN { if (b > 0) printf "%.2f", 100 * a / b; else print "n/a" }')
  writer_ns=$(awk -v s="${sat:-0}" 'BEGIN { if (s > 0) printf "%.0f", 1e9 / s; else print 0 }')
  pct_writer=$(awk -v w="$wrt" -v t="$writer_ns" \
    'BEGIN { if (t > 0) printf "%.2f", 100 * w / t; else print "n/a" }')
  pct_total=$(awk -v tot="$total" -v c="${server_cpu:-0}" -v r="${recs:-0}" \
    'BEGIN { if (c > 0 && r > 0) printf "%.2f", 100 * tot / (c * 1e6 / r); else print "n/a" }')
  {
    echo "shape=$label"
    echo "  probe decode+map cpu ns/record: $ingest_cpu"
    echo "  ceiling ns/record decode/map/enqueue/writer_txn/other: $dec / $map / $enq / $wrt / $oth (total $total)"
    echo "  ceiling as % of decode+map cpu: $pct_ingest"
    echo "  writer ns/record at saturation (${sat:-0} rec/s): $writer_ns"
    echo "  ceiling as % of writer time: $pct_writer"
    echo "  ceiling as % of whole-server cpu: $pct_total"
  } | tee -a "$SUMMARY"
  printf 'ceiling_pct_ingest\t%s\t%s\n' "$label" "$pct_ingest" >> "$METRICS"
  printf 'ceiling_pct_writer\t%s\t%s\n' "$label" "$pct_writer" >> "$METRICS"
  printf 'ceiling_pct_server_cpu\t%s\t%s\n' "$label" "$pct_total" >> "$METRICS"
}

record_env
build_mallocbench
build_variants
log "artifacts: $OUT_DIR"

IFS=',' read -r -a SHAPE_LIST <<< "$SHAPES"
for entry in "${SHAPE_LIST[@]}"; do
  IFS=':' read -r label body attrs res <<< "$entry"
  run_counting "$label" "$body" "$attrs" "$res"
  run_saturation "$label" "$body" "$attrs" "$res"
  summarize_label "$label"
done

log "done: metrics.tsv + summary.txt under $OUT_DIR"
