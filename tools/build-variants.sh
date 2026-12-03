#!/usr/bin/env bash
# tools/build-variants.sh
#
# Codegen A/B campaign driver: builds every codegen arm from one commit,
# stages each binary with its identity (cargo overwrites target/release; the
# staged copies ARE the arm identity), runs the e2e court in external mode
# with interleaved reps, and writes results/codegen-ab/<date>/ artifacts that
# mirror results/alloc-ab: env.txt (+ git status), per-arm build logs and
# identity.txt, per-rep e2e/perf/server logs, saturation and batch legs, PGO
# profile artifacts, metrics.tsv, summary.tsv.
#
# ARMS:
#   A0    control: the committed [profile.release] (opt-level=3, lto=thin,
#         codegen-units=1, strip=symbols, debug=line-tables-only).
#   A1    lto=fat only       (CARGO_PROFILE_RELEASE_LTO=fat).
#   A2    target-cpu=x86-64-v3 (RUSTFLAGS).
#   A2n   target-cpu=native (RUSTFLAGS; measurement-only side experiment,
#         never shippable in the portable image).
#   A3    PGO on A3_BASE (default A1): -Cprofile-use of a profile trained
#         through the real gRPC path, plus -pgo-warn-missing-function and
#         -pgo-warn-mismatch.
#   A3gen profile-generate build (counter binary; NEVER a timing arm).
#   P1    force-frame-pointers + strip=none (measurement-only build for the
#         perf record self-time split; NEVER a timing arm).
#
# METRIC NOTE: this host's kernel exposes no hardware PMU (dmesg: 'no PMU
# driver, software events only'); instructions/cycles are unobtainable on
# this tier. The primary judged metric is therefore CPU time per accepted
# record (perf stat task-clock on the server pid, same pid taskset
# launched, over the warmup+measurement window), with wall clock (rec/s,
# ack p99) as confirmation. The instructions event is still attached and its
# '<not supported>' row is kept in every perf.csv as evidence.
#
# Court invocation (measurement MUST be pinned to 4 vCPUs; builds may run
# unpinned for speed in a BUILD_ONLY invocation). One-time court image
# (rust:1.100-bookworm + perf + the toolchain's llvm-tools):
#   MSYS_NO_PATHCONV=1 docker run -d --privileged --name otel-court-prep \
#     -v "C:/Users/nadol/repos/otel-sqlite:/src" -w /src \
#     rust:1.100-bookworm sleep infinity
#   MSYS_NO_PATHCONV=1 docker exec otel-court-prep bash -c \
#     'apt-get update -qq && apt-get install -y -qq linux-perf git && \
#      rustup component add llvm-tools-preview && \
#      perf --version && rustc -vV | grep LLVM'
#   MSYS_NO_PATHCONV=1 docker commit otel-court-prep otel-court:perf
#   MSYS_NO_PATHCONV=1 docker rm -f otel-court-prep
#
# Build-only (unpinned, fast) then measure (pinned) — same OUT_DIR:
#   MSYS_NO_PATHCONV=1 docker run --rm \
#     -v "C:/Users/nadol/repos/otel-sqlite:/src" -w /src \
#     -v otel-alloc-ab-target:/target-alloc \
#     -v otel-codegen-target:/targets \
#     -v otel-alloc-ab-cargo:/usr/local/cargo/registry \
#     -e OUT_DIR=results/codegen-ab/<date> -e BUILD_ONLY=1 \
#     -e ARMS="A0,A1,A2,A2n" -e A0_TARGET_DIR=/target-alloc \
#     otel-court:perf bash tools/build-variants.sh
#
#   MSYS_NO_PATHCONV=1 docker run --rm --privileged \
#     -v "C:/Users/nadol/repos/otel-sqlite:/src" -w /src \
#     -v otel-alloc-ab-target:/target-alloc \
#     -v otel-codegen-target:/targets \
#     -v otel-alloc-ab-cargo:/usr/local/cargo/registry \
#     --shm-size 5g --cpuset-cpus 0-3 \
#     -e OUT_DIR=results/codegen-ab/<date> -e SKIP_BUILD=1 \
#     -e ARMS="A0,A1,A2,A2n" -e REPS=5 -e SAT=1 \
#     -e A0_TARGET_DIR=/target-alloc \
#     otel-court:perf bash tools/build-variants.sh
#
# Environment knobs (defaults in parentheses):
#   OUT_DIR       artifact dir (results/codegen-ab/<utc timestamp>)
#   ARMS          comma list (A0,A1,A2,A2n); A3 needs PGOTRAIN=1 first
#   A3_BASE       PGO base arm, A1 or A2 (A1)
#   REPS          interleaved reps per timing arm (5)
#   RATE/DURATION/WARMUP  baseline shape (1000/60/10); perf window is
#                 WARMUP+DURATION+1
#   SAT           1 = saturation ramp (train shape) per timing arm (0)
#   BATCH         1 = batch-sizes scenario per timing arm (0)
#   SAT_DURATION  ramp step seconds (6)
#   BUILD_ONLY    1 = build+stage, no measurement
#   SKIP_BUILD    1 = reuse staged binaries (rebuild only what is missing)
#   FORCE_BUILD   1 = rebuild even if staged
#   PGOTRAIN      1 = build A3gen, train through the ramp, merge profdata
#   PROFILING     1 = P1 build + one perf record self-time split
#   A0_TARGET_DIR warm plain target dir (/targets/A0)
#   TMPFS_ROOT    throwaway run dirs (/dev/shm)
#   SERVER_PIN    server cpuset (0,1)
#   SEED          workload seed (42)

set -uo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT_DIR="${OUT_DIR:-$REPO_ROOT/results/codegen-ab/$(date -u +%Y%m%dT%H%M%SZ)}"
# start_server redirects after cd into the rundir: OUT_DIR must be absolute.
case "$OUT_DIR" in /*) ;; *) OUT_DIR="$REPO_ROOT/$OUT_DIR" ;; esac
ARMS="${ARMS:-A0,A1,A2,A2n}"
A3_BASE="${A3_BASE:-A1}"
REPS="${REPS:-5}"
RATE="${RATE:-1000}"
DURATION="${DURATION:-60}"
WARMUP="${WARMUP:-10}"
SAT="${SAT:-0}"
BATCH="${BATCH:-0}"
SAT_DURATION="${SAT_DURATION:-6}"
BUILD_ONLY="${BUILD_ONLY:-0}"
SKIP_BUILD="${SKIP_BUILD:-0}"
FORCE_BUILD="${FORCE_BUILD:-0}"
PGOTRAIN="${PGOTRAIN:-0}"
PROFILING="${PROFILING:-0}"
A0_TARGET_DIR="${A0_TARGET_DIR:-/targets/A0}"
TMPFS_ROOT="${TMPFS_ROOT:-/dev/shm}"
SERVER_PIN="${SERVER_PIN:-0,1}"
SEED="${SEED:-42}"
BODY_SIZE=120
ATTRS=4
RES=4
PERF_WINDOW=$(( WARMUP + DURATION + 1 ))
GIT_REV="${GIT_REV:-$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)}"
LISTEN_PORT_HEX=$(printf '%04X' 4317)
RUSTC_HOST="$(rustc -vV | awk '/^host:/ {print $2}')"
PROFDATA="$(rustc --print sysroot)/lib/rustlib/$RUSTC_HOST/bin/llvm-profdata"

mkdir -p "$OUT_DIR/bin" "$OUT_DIR/runs" "$OUT_DIR/build"
BIN="$OUT_DIR/bin"
METRICS="$OUT_DIR/metrics.tsv"
SUMMARY_TSV="$OUT_DIR/summary.tsv"
INVOCATIONS="$OUT_DIR/env-invocations.txt"
RUNLOG="$OUT_DIR/summary.txt"
touch "$METRICS" "$INVOCATIONS" "$RUNLOG"

log() { printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$RUNLOG"; }

record_env() {
  [ -s "$OUT_DIR/env.txt" ] && return 0
  {
    echo "campaign=codegen-flags"
    echo "git_revision=$GIT_REV"
    echo "git_status:"
    git -C "$REPO_ROOT" status --porcelain=v1 -b 2>/dev/null | sed 's/^/  /'
    rustc --version; cargo --version
    echo "llvm_rustc=$(rustc -vV | grep -m1 'LLVM version:')"
    echo "llvm_profdata=$($PROFDATA --version 2>&1 | grep -m1 'LLVM version' || echo MISSING)"
    echo "kernel=$(uname -sr)"
    echo "nproc=$(nproc)"
    echo "cpus_allowed=$(awk '/Cpus_allowed_list/ {print $2}' /proc/self/status)"
    echo "server_pin=$SERVER_PIN"
    awk '/MemTotal/ {print "mem_total_kib=" $2}' /proc/meminfo
    if [ -e /.dockerenv ]; then echo "container=yes"; else echo "container=no"; fi
    head -n 1 /proc/version
    echo "perf_event_paranoid=$(cat /proc/sys/kernel/perf_event_paranoid 2>/dev/null)"
    echo "pmu_note=$(dmesg 2>/dev/null | grep -m1 -i 'no PMU driver' || echo 'dmesg unavailable')"
    grep -m1 'model name' /proc/cpuinfo || true
    echo "tmpfs_root=$TMPFS_ROOT"
    echo "rate=$RATE duration=$DURATION warmup=$WARMUP perf_window=$PERF_WINDOW sat_step_secs=$SAT_DURATION"
    echo "shape=body:$BODY_SIZE attrs:$ATTRS res:$RES seed=$SEED"
    echo "metric_primary=cpu_taskclock_us_per_record (whole warmup+measurement+1s window / measurement accepted records; no hardware PMU on this kernel, instructions row kept as evidence)"
  } > "$OUT_DIR/env.txt"
}

record_invocation() {
  printf 'date=%s arms=%s reps=%s a3_base=%s knobs=BUILD_ONLY:%s SKIP_BUILD:%s SAT:%s BATCH:%s PGOTRAIN:%s PROFILING:%s nproc=%s cpus=%s\n' \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$ARMS" "$REPS" "$A3_BASE" \
    "$BUILD_ONLY" "$SKIP_BUILD" "$SAT" "$BATCH" "$PGOTRAIN" "$PROFILING" \
    "$(nproc)" "$(awk '/Cpus_allowed_list/ {print $2}' /proc/self/status)" >> "$INVOCATIONS"
}

# ---------------------------------------------------------------------------
# Server lifecycle (court shapes)
# ---------------------------------------------------------------------------
port_listening() { awk -v p=":$1" 'NR > 1 && index($2, p) > 0 && $4 == "0A" { found = 1 } END { exit found ? 0 : 1 }' /proc/net/tcp; }
wait_for_port() { local deadline=$((SECONDS + $2)); while [ "$SECONDS" -lt "$deadline" ]; do port_listening "$1" && return 0; sleep 0.2; done; return 1; }
wait_port_free() { local deadline=$((SECONDS + $1)); while [ "$SECONDS" -lt "$deadline" ]; do port_listening "$LISTEN_PORT_HEX" || return 0; sleep 0.2; done; return 1; }

start_server() { # arm rundir serverlog [profraw-dir]
  local arm=$1 rundir=$2 slog=$3 profdir="${4:-}"
  local launcher="taskset -c $SERVER_PIN env"
  if [ -n "$profdir" ]; then
    (cd "$rundir" && exec $launcher RUST_LOG=warn \
       LLVM_PROFILE_FILE="$profdir/server-%p.profraw" \
       "$BIN/sigdfl" "$BIN/$arm/server" > "$slog" 2>&1) &
  else
    (cd "$rundir" && exec $launcher RUST_LOG=warn \
       "$BIN/sigdfl" "$BIN/$arm/server" > "$slog" 2>&1) &
  fi
  echo $! > "$rundir/server.pid"
}

healthcheck() { # arm outfile -> 0 when SERVING
  "$BIN/$1/server" healthcheck > "$2" 2>&1 && grep -q 'SERVING' "$2"
}

stop_and_cleanup() { # rundir
  local pid state i
  pid=$(cat "$1/server.pid" 2>/dev/null || true)
  if [ -n "$pid" ]; then
    kill -TERM "$pid" 2>/dev/null || true
    for i in $(seq 1 100); do
      [ ! -e "/proc/$pid" ] && break
      state=$(awk '{print $3}' "/proc/$pid/stat" 2>/dev/null || echo gone)
      [ "$state" = "Z" ] && break
      sleep 0.2
    done
    kill -KILL "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
  wait_port_free 30 || log "WARN: port 4317 still open after stop ($1)"
  rm -rf "$1"
}

# ---------------------------------------------------------------------------
# Arm definitions
# ---------------------------------------------------------------------------
arm_base() { case $1 in A3|A3gen) echo "$A3_BASE" ;; *) echo "$1" ;; esac; }
arm_is_timing() { case $1 in A3gen|P1) return 1 ;; *) return 0 ;; esac; }
arm_targetdir() { case $1 in A0) echo "$A0_TARGET_DIR" ;; *) echo "/targets/$1" ;; esac; }

arm_profile_env() { # arm
  local base; base=$(arm_base "$1")
  case $1 in
    P1) echo "CARGO_PROFILE_RELEASE_STRIP=none" ;;
    *) case $base in A1) echo "CARGO_PROFILE_RELEASE_LTO=fat" ;; *) echo "" ;; esac ;;
  esac
}

arm_rustflags() { # arm
  local base flags=""
  base=$(arm_base "$1")
  case $base in
    A2) flags="-C target-cpu=x86-64-v3" ;;
    A2n) flags="-C target-cpu=native" ;;
  esac
  case $1 in
    A3gen) flags="$flags -Cprofile-generate=$OUT_DIR/pgo" ;;
    A3) flags="$flags -Cprofile-use=$OUT_DIR/pgo/merged.profdata -Cllvm-args=-pgo-warn-missing-function -Cllvm-args=-pgo-warn-mismatch" ;;
    P1) flags="-C force-frame-pointers=yes" ;;
  esac
  echo "$flags"
}

arm_verify_marker() { # arm
  case $1 in
    A1) echo 'LTO_FAT' ;;
    A2) echo 'target-cpu=x86-64-v3' ;;
    A2n) echo 'target-cpu=native' ;;
    A3gen) echo 'profile-generate' ;;
    A3) echo 'profile-use' ;;
    P1) echo 'force-frame-pointers' ;;
    *) echo '' ;;
  esac
}

marker_count() { # marker buildlog
  case $1 in
    LTO_FAT) grep -c -E -- '(^| )-C lto($|=fat)' "$2" 2>/dev/null || true ;;
    *) grep -c -F -- "$1" "$2" 2>/dev/null || true ;;
  esac
}

verify_arm() { # arm targetdir seconds flags profile_env
  local arm=$1 tdir=$2 secs=$3 flags=$4 profile_env=$5
  local src="$tdir/release/otel-sqlite" sha size marker count id
  sha=$(sha256sum "$src" | awk '{print $1}')
  size=$(stat -c '%s' "$src")
  id="$BIN/$arm/identity.txt"
  marker=$(arm_verify_marker "$arm")
  {
    echo "arm=$arm"
    echo "timing_arm=$(arm_is_timing "$arm" && echo yes || echo no)"
    echo "base=$(arm_base "$arm")"
    echo "profile_env=$profile_env"
    echo "rustflags=$flags"
    echo "build_seconds=$secs"
    echo "binary_sha256=$sha"
    echo "binary_bytes=$size"
    echo "rustc=$(rustc --version)"
    if [ -n "$marker" ]; then
      count=$(marker_count "$marker" "$OUT_DIR/build/$arm.log")
      echo "verify_marker=$marker count=$count"
      echo "final_bin_rustc:"
      grep -F -- '--crate-name otel_sqlite' "$OUT_DIR/build/$arm.log" | grep -F -- '--crate-type bin' | tail -1 | sed 's/^/  /' || echo '  (not found)'
    fi
  } > "$id"
  if [ -n "$marker" ] && [ "$(marker_count "$marker" "$OUT_DIR/build/$arm.log")" -eq 0 ]; then
    echo "verify_status=VOID: marker '$marker' absent from build log (silent no-op suspected)" >> "$id"
    log "ERROR: arm $arm VERIFICATION VOID: marker '$marker' not in build/$arm.log"
    printf 'verify_ok\t%s\t-\t0\n' "$arm" >> "$METRICS"
    return 1
  fi
  echo "verify_status=ok" >> "$id"
  printf 'build_seconds\t%s\t-\t%s\n' "$arm" "$secs" >> "$METRICS"
  printf 'binary_bytes\t%s\t-\t%s\n' "$arm" "$size" >> "$METRICS"
  printf 'binary_sha256\t%s\t-\t%s\n' "$arm" "$sha" >> "$METRICS"
  printf 'verify_ok\t%s\t-\t1\n' "$arm" >> "$METRICS"
  log "arm $arm: built ${secs}s sha=${sha:0:16} size=$size marker=${marker:-none}"
}

build_arm() { # arm
  local arm=$1
  local dst="$BIN/$arm"
  if [ -x "$dst/server" ] && [ "$FORCE_BUILD" != "1" ]; then
    log "arm $arm: staged binary present, skipping build (FORCE_BUILD=1 to rebuild)"
    return 0
  fi
  if [ "$arm" = "A3" ] && [ ! -f "$OUT_DIR/pgo/merged.profdata" ]; then
    log "ERROR: arm A3 needs $OUT_DIR/pgo/merged.profdata; run with PGOTRAIN=1 first"
    printf 'verify_ok\t%s\t-\t0\n' "$arm" >> "$METRICS"
    return 1
  fi
  local base flags profile_env tdir t0 rc secs
  base=$(arm_base "$arm")
  flags=$(arm_rustflags "$arm")
  profile_env=$(arm_profile_env "$arm")
  tdir=$(arm_targetdir "$arm")
  mkdir -p "$tdir" "$dst"
  log "arm $arm: building (base=$base profile_env='$profile_env' rustflags='$flags' target=$tdir)"
  t0=$(date +%s)
  if [ -n "$flags" ]; then
    # shellcheck disable=SC2086
    env $profile_env RUSTFLAGS="$flags" CARGO_TARGET_DIR="$tdir" \
      cargo build --release --locked -v -p otel-sqlite > "$OUT_DIR/build/$arm.log" 2>&1
  else
    # shellcheck disable=SC2086
    env $profile_env CARGO_TARGET_DIR="$tdir" \
      cargo build --release --locked -v -p otel-sqlite > "$OUT_DIR/build/$arm.log" 2>&1
  fi
  rc=$?
  secs=$(( $(date +%s) - t0 ))
  if [ $rc -ne 0 ] || [ ! -x "$tdir/release/otel-sqlite" ]; then
    log "ERROR: arm $arm build failed rc=$rc (see build/$arm.log tail below)"
    tail -5 "$OUT_DIR/build/$arm.log" | tee -a "$RUNLOG"
    printf 'verify_ok\t%s\t-\t0\n' "$arm" >> "$METRICS"
    return 1
  fi
  cp "$tdir/release/otel-sqlite" "$dst/server"
  verify_arm "$arm" "$tdir" "$secs" "$flags" "$profile_env"
}

build_loadgen() {
  local dst="$BIN/loadgen"
  if [ -x "$dst/otel-sqlite-e2e" ] && [ "$FORCE_BUILD" != "1" ]; then
    return 0
  fi
  local t0 tdir
  # Dedicated target dir: building -p otel-sqlite-e2e unifies features differently
  # than -p otel-sqlite, and sharing a target dir makes the two selections
  # invalidate each other (observed: 933bf1cb..728087b7 flip-flop).
  tdir="${LOADGEN_TARGET_DIR:-/targets/loadgen}"
  mkdir -p "$tdir" "$dst"
  log "building e2e loadgen (plain profile, shared by every arm)"
  t0=$(date +%s)
  CARGO_TARGET_DIR="$tdir" cargo build --release --locked -p otel-sqlite-e2e \
    > "$OUT_DIR/build/loadgen.log" 2>&1 || { log "ERROR: loadgen build failed"; return 1; }
  cp "$tdir/release/otel-sqlite-e2e" "$dst/otel-sqlite-e2e"
  {
    echo "arm=loadgen"
    echo "note=built once from the plain profile; identical load generator for every arm"
    echo "binary_sha256=$(sha256sum "$dst/otel-sqlite-e2e" | awk '{print $1}')"
    echo "binary_bytes=$(stat -c '%s' "$dst/otel-sqlite-e2e")"
    echo "build_seconds=$(( $(date +%s) - t0 ))"
  } > "$dst/identity.txt"
}

phase_val() { # json key
  grep -o "\"$2\": [0-9.]*" "$1" 2>/dev/null | head -n 1 | grep -o '[0-9.]*$' || echo 0
}

# ---------------------------------------------------------------------------
# Measurement: one interleaved rep
# ---------------------------------------------------------------------------
run_rep() { # arm rep
  local arm=$1 rep=$2
  local repdir="$OUT_DIR/runs/$arm/rep$rep" rundir spid ppid_perf e2e_rc
  mkdir -p "$repdir"
  rundir=$(mktemp -d "$TMPFS_ROOT/codegen-ab-$arm-$rep-XXXXXX")
  {
    echo "arm=$arm rep=$rep started=$(date -u +%FT%TZ)"
    echo "rate=$RATE duration=$DURATION warmup=$WARMUP perf_window=$PERF_WINDOW seed=$SEED"
  } > "$repdir/run.txt"
  start_server "$arm" "$rundir" "$repdir/server.log"
  spid=$(cat "$rundir/server.pid")
  if ! wait_for_port "$LISTEN_PORT_HEX" 60; then
    log "ERROR: arm $arm rep $rep: server did not open 4317 (rep void)"
    printf 'rep_ok\t%s\t%s\t0\n' "$arm" "$rep" >> "$METRICS"
    stop_and_cleanup "$rundir"; return 1
  fi
  if ! healthcheck "$arm" "$repdir/healthcheck.txt"; then
    log "ERROR: arm $arm rep $rep: healthcheck not SERVING (rep void; see runs/$arm/rep$rep/healthcheck.txt)"
    printf 'rep_ok\t%s\t%s\t0\n' "$arm" "$rep" >> "$METRICS"
    stop_and_cleanup "$rundir"; return 1
  fi
  # Attach the CPU-time counter to the SAME pid taskset launched, over the
  # warmup+measurement window (constant dilution, identical across arms).
  perf stat -x, -e task-clock,context-switches,instructions -p "$spid" \
    -o "$repdir/perf.csv" -- sleep "$PERF_WINDOW" > "$repdir/perf.log" 2>&1 &
  ppid_perf=$!
  OTEL_SQLITE_BENCH_GIT_REV="$GIT_REV" "$BIN/loadgen/otel-sqlite-e2e" \
    --scenario baseline --rate "$RATE" --duration-secs "$DURATION" \
    --warmup-secs "$WARMUP" --seed "$SEED" --body-size "$BODY_SIZE" \
    --attributes "$ATTRS" --resources "$RES" \
    --endpoint http://127.0.0.1:4317 --db-path "$rundir/otel-logs.db" \
    --output "$repdir/e2e.json" > "$repdir/e2e.log" 2>&1
  e2e_rc=$?
  wait "$ppid_perf" 2>/dev/null || true
  stop_and_cleanup "$rundir"
  if [ $e2e_rc -ne 0 ]; then
    log "ERROR: arm $arm rep $rep: e2e rc=$e2e_rc — correctness void, rep void"
    printf 'rep_ok\t%s\t%s\t0\n' "$arm" "$rep" >> "$METRICS"
    return 1
  fi
  if ! grep -q '"passed": true' "$repdir/e2e.json"; then
    log "ERROR: arm $arm rep $rep: correctness.passed missing/false — rep void"
    printf 'rep_ok\t%s\t%s\t0\n' "$arm" "$rep" >> "$METRICS"
    return 1
  fi
  parse_rep "$arm" "$rep" "$repdir"
}

parse_rep() { # arm rep repdir
  local arm=$1 rep=$2 repdir=$3
  local accepted recs p99 measured tc_val tc_unit cpu_ms csw instr cpu_us cpu_us_corr
  accepted=$(phase_val "$repdir/e2e.json" records_accepted)
  recs=$(phase_val "$repdir/e2e.json" achieved_accepted_records_per_second)
  p99=$(phase_val "$repdir/e2e.json" p99_ms)
  if [ ! -s "$repdir/perf.csv" ]; then
    log "ERROR: arm $arm rep $rep: empty perf.csv — instrument failure, rep void"
    printf 'rep_ok\t%s\t%s\t0\n' "$arm" "$rep" >> "$METRICS"
    return 1
  fi
  read -r tc_val tc_unit < <(awk -F, -v ev=task-clock 'index($3, ev) {print $1, $2; exit}' "$repdir/perf.csv")
  case "$tc_unit" in
    msec|ms) cpu_ms="$tc_val" ;;
    usec|us) cpu_ms=$(awk -v v="$tc_val" 'BEGIN{printf "%.3f", v/1000}') ;;
    s) cpu_ms=$(awk -v v="$tc_val" 'BEGIN{printf "%.3f", v*1000}') ;;
    *) cpu_ms="$tc_val" ;;
  esac
  csw=$(awk -F, -v ev=context-switches 'index($3, ev) {print $1; exit}' "$repdir/perf.csv")
  instr=$(awk -F, -v ev=instructions 'index($3, ev) {print $1; exit}' "$repdir/perf.csv")
  if [ -z "$cpu_ms" ] || [ "$cpu_ms" = "0" ] || [ "$accepted" = "0" ]; then
    log "ERROR: arm $arm rep $rep: unparseable perf/task-clock or zero accepted — rep void (cpu_ms='$cpu_ms' accepted='$accepted')"
    printf 'rep_ok\t%s\t%s\t0\n' "$arm" "$rep" >> "$METRICS"
    return 1
  fi
  cpu_us=$(awk -v m="$cpu_ms" -v r="$accepted" 'BEGIN{printf "%.4f", (m*1000)/r}')
  cpu_us_corr=$(awk -v m="$cpu_ms" -v r="$accepted" -v w="$WARMUP" -v d="$DURATION" 'BEGIN{printf "%.4f", (m*1000)/(r*(1+w/d))}')
  {
    printf 'cpu_taskclock_ms\t%s\t%s\t%s\n' "$arm" "$rep" "$cpu_ms"
    printf 'records_accepted\t%s\t%s\t%s\n' "$arm" "$rep" "$accepted"
    printf 'achieved_rec_s\t%s\t%s\t%s\n' "$arm" "$rep" "$recs"
    printf 'ack_p99_ms\t%s\t%s\t%s\n' "$arm" "$rep" "$p99"
    printf 'cpu_us_per_record\t%s\t%s\t%s\n' "$arm" "$rep" "$cpu_us"
    printf 'cpu_us_per_record_incl_warmup\t%s\t%s\t%s\n' "$arm" "$rep" "$cpu_us_corr"
    printf 'context_switches\t%s\t%s\t%s\n' "$arm" "$rep" "${csw:-NA}"
    printf 'instructions_counter\t%s\t%s\t%s\n' "$arm" "$rep" "${instr:-NA}"
  } >> "$METRICS"
  printf 'rep_ok\t%s\t%s\t1\n' "$arm" "$rep" >> "$METRICS"
  log "arm $arm rep $rep: cpu_us/rec=$cpu_us p99=${p99}ms rec_s=$recs"
}

# ---------------------------------------------------------------------------
# Saturation and batch legs
# ---------------------------------------------------------------------------
run_sat() { # arm
  local arm=$1
  local repdir="$OUT_DIR/runs/$arm/sat" rundir rc sat steps
  mkdir -p "$repdir"
  rundir=$(mktemp -d "$TMPFS_ROOT/codegen-ab-sat-$arm-XXXXXX")
  log "arm $arm: saturation ramp ($SAT_DURATION-second steps, train shape)"
  start_server "$arm" "$rundir" "$repdir/server.log"
  if ! wait_for_port "$LISTEN_PORT_HEX" 60; then
    log "ERROR: arm $arm sat: server did not open 4317"
    stop_and_cleanup "$rundir"; return 1
  fi
  healthcheck "$arm" "$repdir/healthcheck.txt" || log "WARN: arm $arm sat healthcheck not SERVING"
  OTEL_SQLITE_BENCH_GIT_REV="$GIT_REV" "$BIN/loadgen/otel-sqlite-e2e" \
    --scenario throughput --duration-secs "$SAT_DURATION" --warmup-secs "$WARMUP" \
    --seed "$SEED" --body-size "$BODY_SIZE" --attributes "$ATTRS" --resources "$RES" \
    --endpoint http://127.0.0.1:4317 --db-path "$rundir/otel-logs.db" \
    --output "$repdir/saturation.json" > "$repdir/e2e.log" 2>&1
  rc=$?
  stop_and_cleanup "$rundir"
  if [ $rc -ne 0 ]; then
    log "ERROR: arm $arm saturation e2e rc=$rc — leg void"
    printf 'sat_ok\t%s\t-\t0\n' "$arm" >> "$METRICS"
    return 1
  fi
  sat=$(grep -o '"achieved_accepted_records_per_second": [0-9.]*' "$repdir/saturation.json" \
    | grep -o '[0-9.]*$' | sort -g | tail -n 1 || true)
  steps=$(grep -c '"label": "throughput-' "$repdir/saturation.json" || true)
  printf 'sat_rec_s\t%s\t-\t%s\n' "$arm" "${sat:-0}" >> "$METRICS"
  printf 'sat_steps\t%s\t-\t%s\n' "$arm" "${steps:-0}" >> "$METRICS"
  printf 'sat_ok\t%s\t-\t1\n' "$arm" >> "$METRICS"
  log "arm $arm: saturation accepted ~ ${sat:-0} rec/s over ${steps:-0} steps"
}

run_batch() { # arm
  local arm=$1
  local repdir="$OUT_DIR/runs/$arm/batch" rundir rc
  mkdir -p "$repdir"
  rundir=$(mktemp -d "$TMPFS_ROOT/codegen-ab-batch-$arm-XXXXXX")
  log "arm $arm: batch-sizes scenario (records-per-request sweep)"
  start_server "$arm" "$rundir" "$repdir/server.log"
  if ! wait_for_port "$LISTEN_PORT_HEX" 60; then
    log "ERROR: arm $arm batch: server did not open 4317"
    stop_and_cleanup "$rundir"; return 1
  fi
  healthcheck "$arm" "$repdir/healthcheck.txt" || log "WARN: arm $arm batch healthcheck not SERVING"
  OTEL_SQLITE_BENCH_GIT_REV="$GIT_REV" "$BIN/loadgen/otel-sqlite-e2e" \
    --scenario batch --seed "$SEED" --body-size "$BODY_SIZE" \
    --attributes "$ATTRS" --resources "$RES" \
    --endpoint http://127.0.0.1:4317 --db-path "$rundir/otel-logs.db" \
    --output "$repdir/batch.json" > "$repdir/e2e.log" 2>&1
  rc=$?
  stop_and_cleanup "$rundir"
  if [ $rc -ne 0 ]; then
    log "ERROR: arm $arm batch e2e rc=$rc — leg void"
    printf 'batch_ok\t%s\t-\t0\n' "$arm" >> "$METRICS"
    return 1
  fi
  awk -v arm="$arm" '
    /"label": "batch-at-/ { lbl=""; if (match($0, /batch-at-[0-9]+/)) lbl=substr($0,RSTART,RLENGTH); seen_acc=0; seen_p99=0 }
    lbl != "" && !seen_acc && /"achieved_accepted_records_per_second":/ { if (match($0, /:[ ]*[0-9]+\.?[0-9]*/)) { v=substr($0,RSTART,RLENGTH); sub(/^:[ ]*/,"",v); printf "batch_rec_s\t%s\t%s\t%s\n", arm, lbl, v; seen_acc=1 } }
    lbl != "" && !seen_p99 && /"p99_ms":/ { if (match($0, /:[ ]*[0-9]+\.?[0-9]*/)) { v=substr($0,RSTART,RLENGTH); sub(/^:[ ]*/,"",v); printf "batch_p99_ms\t%s\t%s\t%s\n", arm, lbl, v; seen_p99=1 } }
  ' "$repdir/batch.json" >> "$METRICS"
  printf 'batch_ok\t%s\t-\t1\n' "$arm" >> "$METRICS"
  log "arm $arm: batch leg done (per-step rows in metrics.tsv)"
}

# ---------------------------------------------------------------------------
# PGO stage
# ---------------------------------------------------------------------------
pgo_train() {
  local pgo="$OUT_DIR/pgo" repdir="$OUT_DIR/runs/A3gen/train" rundir rc n
  rm -rf "$pgo"
  mkdir -p "$pgo" "$repdir"
  build_arm A3gen || return 1
  rundir=$(mktemp -d "$TMPFS_ROOT/codegen-ab-pgotrain-XXXXXX")
  log "PGO: training A3gen through the real gRPC path (throughput ramp, $SAT_DURATION-second steps)"
  start_server A3gen "$rundir" "$repdir/server.log" "$pgo"
  if ! wait_for_port "$LISTEN_PORT_HEX" 60; then
    log "ERROR: PGO training server did not open 4317"
    stop_and_cleanup "$rundir"; return 1
  fi
  healthcheck A3gen "$repdir/healthcheck.txt" || log "WARN: PGO training healthcheck not SERVING"
  OTEL_SQLITE_BENCH_GIT_REV="$GIT_REV" "$BIN/loadgen/otel-sqlite-e2e" \
    --scenario throughput --duration-secs "$SAT_DURATION" --warmup-secs "$WARMUP" \
    --seed "$SEED" --body-size "$BODY_SIZE" --attributes "$ATTRS" --resources "$RES" \
    --endpoint http://127.0.0.1:4317 --db-path "$rundir/otel-logs.db" \
    --output "$repdir/saturation.json" > "$repdir/e2e.log" 2>&1
  rc=$?
  stop_and_cleanup "$rundir"
  if [ $rc -ne 0 ]; then
    log "ERROR: PGO training ramp rc=$rc — training void"
    return 1
  fi
  local train_sat
  train_sat=$(grep -o '"achieved_accepted_records_per_second": [0-9.]*' "$repdir/saturation.json" \
    | grep -o '[0-9.]*$' | sort -g | tail -n 1 || true)
  printf 'pgo_train_rec_s\tA3gen\t-\t%s\n' "${train_sat:-0}" >> "$METRICS"
  n=$(ls "$pgo"/server-*.profraw 2>/dev/null | wc -l)
  if [ "$n" -lt 1 ]; then
    log "ERROR: no server-*.profraw after training — profile never flushed; PGO void"
    return 1
  fi
  "$PROFDATA" merge -output "$pgo/merged.profdata" "$pgo"/server-*.profraw > "$pgo/merge.log" 2>&1 \
    || { log "ERROR: llvm-profdata merge failed (see pgo/merge.log)"; return 1; }
  {
    sha256sum "$pgo/merged.profdata"
    stat -c 'profile_bytes=%s' "$pgo/merged.profdata"
  } > "$pgo/merged.profdata.sha256"
  "$PROFDATA" show --all-functions "$pgo/merged.profdata" > "$pgo/profile-functions.txt" 2>&1 || true
  { "$PROFDATA" --version 2>&1 | grep -m1 'LLVM version:'; rustc -vV | grep -m1 'LLVM version:'; } \
    > "$pgo/toolchain-versions.txt"
  log "PGO: merged profile $(stat -c %s "$pgo/merged.profdata") bytes, sha256 $(awk '{print $1}' "$pgo/merged.profdata.sha256" | cut -c1-16)…"
  grep -c 'otel_sqlite' "$pgo/profile-functions.txt" >/dev/null 2>&1 \
    && log "PGO: profile carries $(grep -c 'otel_sqlite' "$pgo/profile-functions.txt") otel_sqlite function entries" \
    || log "WARN: no otel_sqlite entries in profile-functions.txt"
}

# ---------------------------------------------------------------------------
# P1 profiling leg (measurement-only; NEVER a timing arm)
# ---------------------------------------------------------------------------
profiling_leg() {
  build_arm P1 || return 1
  local repdir="$OUT_DIR/runs/P1" rundir spid
  mkdir -p "$repdir"
  rundir=$(mktemp -d "$TMPFS_ROOT/codegen-ab-p1-XXXXXX")
  log "P1: perf record self-time split (cpu-clock sampling; P1 is not a timing arm)"
  start_server P1 "$rundir" "$repdir/server.log"
  if ! wait_for_port "$LISTEN_PORT_HEX" 60; then
    log "ERROR: P1 server did not open 4317"
    stop_and_cleanup "$rundir"; return 1
  fi
  healthcheck P1 "$repdir/healthcheck.txt" || log "WARN: P1 healthcheck not SERVING"
  spid=$(cat "$rundir/server.pid")
  # perf.data must live on tmpfs: perf record's mmap-based output fails
  # with 'failed to write perf data, error: Bad address' on the Windows bind
  # mount (perf stat's plain CSV writes are fine there). Reports are
  # generated from the tmpfs copy before the rundir is discarded.
  perf record -e cpu-clock -F 999 --call-graph fp -p "$spid" \
    -o "$rundir/perf.data" -- sleep "$PERF_WINDOW" > "$repdir/perf-record.log" 2>&1 &
  local rpid=$!
  OTEL_SQLITE_BENCH_GIT_REV="$GIT_REV" "$BIN/loadgen/otel-sqlite-e2e" \
    --scenario baseline --rate "$RATE" --duration-secs "$DURATION" \
    --warmup-secs "$WARMUP" --seed "$SEED" --body-size "$BODY_SIZE" \
    --attributes "$ATTRS" --resources "$RES" \
    --endpoint http://127.0.0.1:4317 --db-path "$rundir/otel-logs.db" \
    --output "$repdir/e2e.json" > "$repdir/e2e.log" 2>&1
  local rc=$?
  wait "$rpid" 2>/dev/null || true
  if [ $rc -ne 0 ] || [ ! -s "$rundir/perf.data" ]; then
    log "ERROR: P1 leg void (e2e rc=$rc, perf.data present: $([ -s "$rundir/perf.data" ] && echo yes || echo no))"
    stop_and_cleanup "$rundir"
    return 1
  fi
  perf report --stdio -i "$rundir/perf.data" --header > "$repdir/report-header.txt" 2>&1 || true
  perf report --stdio -i "$rundir/perf.data" --no-children --percent-limit 0 --sort=dso \
    > "$repdir/report-dso.txt" 2>&1 || true
  perf report --stdio -i "$rundir/perf.data" --no-children --percent-limit 0.05 --sort=symbol \
    > "$repdir/report-symbol.txt" 2>&1 || true
  perf report --stdio -i "$rundir/perf.data" --no-children --percent-limit 0 --sort=symbol \
    > "$repdir/report-symbol-all.txt" 2>&1 || true
  cp "$rundir/perf.data" "$repdir/perf.data"
  stop_and_cleanup "$rundir"
  if ! grep -q '^[ ]*[0-9][0-9]*\.[0-9]*%' "$repdir/report-symbol-all.txt" 2>/dev/null; then
    log "ERROR: P1 split empty (perf report produced no sample rows) - leg void"
    return 1
  fi
  awk '
    /^[ ]*[0-9]+\.[0-9]+%/ {
      oh=$1; sub(/%/,"",oh); line=$0
      if (line ~ /sqlite3|fts3|fts5|rtree/) cat="sqlite_c"
      else if (line ~ /\[kernel|kallsyms|\[k\]/) cat="kernel"
      else if (line ~ /libc\.so|ld\.so|libgcc|libm\.so/) cat="c_runtime"
      else if (line ~ /\[\.\]/) cat="rust_user"
      else cat="other"
      sum[cat]+=oh
    }
    END { for (c in sum) printf "p1_self_share_pct\t%s\t-\t%.3f\n", c, sum[c] }
  ' "$repdir/report-symbol-all.txt" | sort >> "$METRICS"
  log "P1: split rows (p1_self_share_pct) appended to metrics.tsv; raw reports under runs/P1/"
}

# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------
median_of() { # metric arm
  awk -F'\t' -v m="$1" -v a="$2" '$1==m && $2==a {print $4}' "$METRICS" | sort -g | \
    awk '{v[NR]=$1} END { if (NR==0) print ""; else if (NR%2) printf "%.4f", v[(NR+1)/2]; else printf "%.4f", (v[NR/2]+v[NR/2+1])/2 }'
}

summarize() {
  {
    printf 'arm\treps\tcpu_us_rec_med\tcpu_us_rec_min\tcpu_us_rec_max\tcpu_us_rec_spread_pct\trec_s_med\tp99_ms_med\tsat_rec_s\tbatch_min_rec_s\tbinary_bytes\tbuild_secs\tverified\n'
    local arm reps med mn mx spread recs p99 sat bbytes bsecs verok
    for arm in $*; do
      reps=$(awk -F'\t' -v a="$arm" '$1=="cpu_us_per_record" && $2==a' "$METRICS" | wc -l)
      med=$(median_of cpu_us_per_record "$arm")
      mn=$(awk -F'\t' -v a="$arm" '$1=="cpu_us_per_record" && $2==a {print $4}' "$METRICS" | sort -g | head -1)
      mx=$(awk -F'\t' -v a="$arm" '$1=="cpu_us_per_record" && $2==a {print $4}' "$METRICS" | sort -g | tail -1)
      spread=$(awk -v mn="$mn" -v mx="$mx" -v med="$med" 'BEGIN{ if (med>0) printf "%.3f", 100*(mx-mn)/med; else print "NA" }')
      recs=$(median_of achieved_rec_s "$arm")
      p99=$(median_of ack_p99_ms "$arm")
      sat=$(awk -F'\t' -v a="$arm" '$1=="sat_rec_s" && $2==a {print $4}' "$METRICS" | head -1)
      bbytes=$(awk -F'\t' -v a="$arm" '$1=="binary_bytes" && $2==a {print $4}' "$METRICS" | head -1)
      bsecs=$(awk -F'\t' -v a="$arm" '$1=="build_seconds" && $2==a {print $4}' "$METRICS" | head -1)
      verok=$(awk -F'\t' -v a="$arm" '$1=="verify_ok" && $2==a {print $4}' "$METRICS" | head -1)
      bmin=$(awk -F'\t' -v a="$arm" '$1=="batch_rec_s" && $2==a {print $4}' "$METRICS" | sort -g | head -1)
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
        "$arm" "$reps" "${med:-NA}" "${mn:-NA}" "${mx:-NA}" "${spread:-NA}" \
        "${recs:-NA}" "${p99:-NA}" "${sat:-NA}" "${bmin:-NA}" "${bbytes:-NA}" "${bsecs:-NA}" "${verok:-NA}"
    done
  } > "$SUMMARY_TSV"
  cat "$SUMMARY_TSV" | tee -a "$RUNLOG"
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
record_env
record_invocation
cc -O2 -o "$BIN/sigdfl" "$REPO_ROOT/tools/sigdfl.c"
build_loadgen || exit 1

IFS=',' read -r -a ARM_ARR <<< "$ARMS"

if [ "$PGOTRAIN" = "1" ]; then
  pgo_train || log "PGO training failed; A3 cannot proceed"
fi

TIMING_ARMS=()
for arm in "${ARM_ARR[@]}"; do
  build_arm "$arm" || log "arm $arm build/verify failed — excluded from measurement"
  if arm_is_timing "$arm" && [ -x "$BIN/$arm/server" ] && \
     grep -q 'verify_status=ok' "$BIN/$arm/identity.txt" 2>/dev/null; then
    TIMING_ARMS+=("$arm")
  fi
done

if [ "$BUILD_ONLY" = "1" ]; then
  log "BUILD_ONLY=1: staged arms: ${TIMING_ARMS[*]:-none}; exiting"
  exit 0
fi

if [ "$PROFILING" = "1" ]; then
  profiling_leg || log "P1 profiling leg void"
fi

if [ "${#TIMING_ARMS[@]}" -gt 0 ]; then
  log "interleaved reps (${TIMING_ARMS[*]}) x $REPS, round-robin per rep"
  for rep in $(seq 1 "$REPS"); do
    for arm in "${TIMING_ARMS[@]}"; do
      run_rep "$arm" "$rep"
    done
  done
fi

if [ "$SAT" = "1" ] && [ "${#TIMING_ARMS[@]}" -gt 0 ]; then
  for arm in "${TIMING_ARMS[@]}"; do run_sat "$arm"; done
fi
if [ "$BATCH" = "1" ] && [ "${#TIMING_ARMS[@]}" -gt 0 ]; then
  for arm in "${TIMING_ARMS[@]}"; do run_batch "$arm"; done
fi

summarize ${ARM_ARR[*]}
log "done: artifacts under $OUT_DIR"