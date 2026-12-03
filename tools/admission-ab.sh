#!/usr/bin/env bash
# tools/admission-ab.sh
#
# A/B campaign for deadline-aware admission (docs/adr/0005): manufactures
# the overload condition two ways (ingest-queue capacity cut on fast
# storage; a write-throttled loop-backed ext4 as the slow-storage arm),
# then runs the policy arms under identical offered load in both client
# modes:
#
#   A0  policy=none                - today: queue-full UNAVAILABLE at the
#       admission reserve; long commit waits otherwise.
#   A0t policy=none + grpc-timeout - tonic 0.14 enforces the client
#       deadline at the transport: over-budget requests are cancelled
#       server-side with no backoff hint and an ambiguous fate.
#   A1  policy=occupancy           - shed at the handler when the
#       estimated commit-backlog wait exceeds admit_max_wait.
#   A2  policy=deadline            - same estimator, budget from the
#       request grpc-timeout header. A2 with the non-retrying client is
#       the A3 diagnostic cell: survivor p99 looks great, goodput and
#       amplification do not.
#
# Every cell runs the correctness gate; a failed validation voids the
# cell (recorded, never quoted). Artifacts under OUT_DIR: env.txt, bin/,
# metrics.tsv, failures.txt, runs/<cell>-r<rep>/{e2e.log,e2e.json,
# server.log,diag.jsonl}. diag.jsonl carries 250 ms samples of ingest
# depth, watermark, outstanding tickets and the cumulative queue-age
# histogram; server.log carries per-decision admission lines.
#
# Court (benchmark-otel-sqlite skill): external mode, one commit, server
# pinned to two cores, seed 42, warm-up excluded, REPS reps with medians,
# differences under 20% are noise.
#
# The slow arm needs the loop devices and their throttle at docker run
# time (the cgroup io.max file is docker-managed):
#
#   MSYS_NO_PATHCONV=1 docker run --rm --privileged --name otel-adm-ab \
#     --cpuset-cpus 0-3 --shm-size 5g \
#     --device /dev/loop1 --device-write-bps /dev/loop1:2mb \
#     --device /dev/loop2 --device-write-bps /dev/loop2:2mb \
#     --device /dev/loop3 --device-write-bps /dev/loop3:2mb \
#     -v "C:/Users/nadol/repos/otel-sqlite:/src" -w /src \
#     -v otel-adm-ab-target:/target -e CARGO_TARGET_DIR=/target \
#     -v otel-alloc-ab-cargo:/usr/local/cargo/registry \
#     rust:1.100-bookworm bash tools/admission-ab.sh
#
# Environment knobs (defaults in parentheses):
#   OUT_DIR       artifact directory (results/admission-ab/<utc timestamp>)
#   SKIP_BUILD    1 to reuse binaries already in \$OUT_DIR/bin/base
#   PHASES        comma list: phase1,grid (phase1,grid)
#   REPS          repetitions per cell (3)
#   DURATION      measurement seconds per run (20)
#   RATE          offered records/second for slow-arm cells (20000)
#   CLIENTS       load clients (32)
#   BUDGET_MS     client grpc-timeout for budget cells (10000)
#   A1_MAX_WAIT_MS occupancy threshold (2000)
#   SLOW_WBPS_MB  recorded throttle (the docker flags above decide it) (2)
#   CAP_CUT       ingest queue capacity for the capacity probe (200)
#   CAL_RATE      offered rate for the phase1 capacity probe (50000)

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT_DIR="${OUT_DIR:-$REPO_ROOT/results/admission-ab/$(date -u +%Y%m%dT%H%M%SZ)}"
PHASES="${PHASES:-phase1,grid}"
REPS="${REPS:-3}"
DURATION="${DURATION:-20}"
RATE="${RATE:-20000}"
CLIENTS="${CLIENTS:-32}"
BUDGET_MS="${BUDGET_MS:-10000}"
A1_MAX_WAIT_MS="${A1_MAX_WAIT_MS:-2000}"
SLOW_WBPS_MB="${SLOW_WBPS_MB:-2}"
CAP_CUT="${CAP_CUT:-200}"
CAL_RATE="${CAL_RATE:-50000}"
SERVER_PIN="${SERVER_PIN:-0,1}"

mkdir -p "$OUT_DIR/bin/base" "$OUT_DIR/runs"

# ---------------------------------------------------------------------------
# Build + stage: the copies ARE the arm identity (cargo overwrites
# target/release between builds; SKIP_BUILD=1 reuses staged copies).
# ---------------------------------------------------------------------------
if [ -z "${SKIP_BUILD:-}" ]; then
    cargo build --release -p otel-sqlite -p otel-sqlite-e2e 2>&1 | tee "$OUT_DIR/build.log" | tail -2
    cc "$REPO_ROOT/tools/sigdfl.c" -o "$OUT_DIR/bin/base/sigdfl"
    cp "${CARGO_TARGET_DIR:-/target}/release/otel-sqlite" "$OUT_DIR/bin/base/otel-sqlite"
    cp "${CARGO_TARGET_DIR:-/target}/release/otel-sqlite-e2e" "$OUT_DIR/bin/base/otel-sqlite-e2e"
fi
BIN="$OUT_DIR/bin/base"
for f in otel-sqlite otel-sqlite-e2e sigdfl; do
    [ -x "$BIN/$f" ] || { echo "missing $BIN/$f (build or SKIP_BUILD mismatch)" >&2; exit 1; }
done

# ---------------------------------------------------------------------------
# env.txt: the court identity record. The tree carries uncommitted owner
# work; it is recorded verbatim so it can never be conflated with an arm.
# ---------------------------------------------------------------------------
{
    echo "date_utc:        $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "git_revision:    $(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
    echo "git_status:"
    git -C "$REPO_ROOT" status --porcelain=v1 -b 2>/dev/null | sed "s/^/    /"
    echo "rustc:           $(rustc --version)"
    echo "kernel:          $(uname -srmo)"
    echo "cpus:            $(nproc) (server pinned to \$SERVER_PIN)"
    echo "seed:            42 (harness default)"
    echo "reps:            \$REPS  duration: \${DURATION}s  clients: \$CLIENTS"
    echo "rate:            slow cells \$RATE rec/s  capacity probe \$CAL_RATE rec/s"
    echo "budget_ms:       \$BUDGET_MS  a1_max_wait_ms: \$A1_MAX_WAIT_MS"
    echo "slow arm:        loop-backed ext4, docker --device-write-bps \${SLOW_WBPS_MB}mb"
    echo "cap_cut:         \$CAP_CUT   phases: \$PHASES"
} > "$OUT_DIR/env.txt"

# ---------------------------------------------------------------------------
# Slow-storage arm: first free loop device, ext4, throttled by the
# docker-run --device-write-bps flags (the cgroup rule is docker-managed;
# io.max is not writable from inside). A throughput-starved backing
# device: the honest slow storage this environment can build without
# kernel modules (dm_delay is unavailable in the Docker Desktop VM).
# ---------------------------------------------------------------------------
SLOW_DIR=""
SLOW_LOOP=""
teardown_slow() {
    if [ -n "$SLOW_DIR" ] && mountpoint -q "$SLOW_DIR"; then umount "$SLOW_DIR" || true; fi
    [ -n "$SLOW_LOOP" ] && losetup -d "$SLOW_LOOP" 2>/dev/null || true
}
trap teardown_slow EXIT
setup_slow() {
    local img=/dev/shm/adm-ab-disk.img
    rm -f "$img"
    truncate --size 1536M "$img"
    local cand
    # loop0/loop1 belong to the Docker Desktop VM itself (iso cache); never
    # touch them. loop4-6 are clean; loop2-3 may hold our own stale test
    # images, so they come last with a detach attempt first.
    for cand in /dev/loop4 /dev/loop5 /dev/loop6 /dev/loop2 /dev/loop3; do
        if losetup "$cand" "$img" 2>/dev/null; then SLOW_LOOP="$cand"; break; fi
    done
    [ -n "$SLOW_LOOP" ] || { echo "NO FREE LOOP DEVICE for the slow arm" >&2; return 1; }
    mkfs.ext4 -q "$SLOW_LOOP"
    mkdir -p /mnt/adm-slow
    mount "$SLOW_LOOP" /mnt/adm-slow
    echo "slow arm: \$SLOW_LOOP on /mnt/adm-slow (docker --device-write-bps \${SLOW_WBPS_MB}mb)"
    SLOW_DIR=/mnt/adm-slow
}

# ---------------------------------------------------------------------------
# One measurement run.
#   run_cell <cell> <rep> <dbdir> <policy> <max_wait_ms> <cap> <grpc_ms> <retries> <rate>
# grpc_ms/retries of 0 mean do-not-send / do-not-retry.
# ---------------------------------------------------------------------------
PORT_HEX=10DD   # 4317 decimal, verified against /proc/net/tcp
wait_ready() {
    for _ in $(seq 250); do
        # Kernel truth: the listener must appear with the port in hex and
        # state 0A; the healthcheck after this loop is the second probe.
        if grep -q ":$PORT_HEX .* 0A " /proc/net/tcp 2>/dev/null; then
            return 0
        fi
        sleep 0.2
    done
    return 1
}

run_cell() {
    local cell=$1 rep=$2 dbdir=$3 policy=$4 max_wait=$5 cap=$6 grpc_ms=$7 retries=$8 rate=$9
    local mode=nr
    [ "$retries" != 0 ] && mode=r
    local slow=no
    [ "$dbdir" = /mnt/adm-slow ] && slow=yes
    local rundir="$OUT_DIR/runs/$cell-r$rep"
    mkdir -p "$rundir" "$dbdir"
    local db="$dbdir/otel-logs.db"
    rm -f "$db" "$db-wal" "$db-shm"

    local env_args=(RUST_LOG=warn OTEL_SQLITE_SQLITE_PATH="$db"
        OTEL_SQLITE_DIAG_DUMP="$rundir/diag.jsonl")
    [ "$policy" != none ] && env_args+=(OTEL_SQLITE_ADMISSION_POLICY=$policy)
    [ "$max_wait" != 0 ] && env_args+=(OTEL_SQLITE_ADMIT_MAX_WAIT_MS=$max_wait)
    [ "$cap" != 0 ] && env_args+=(OTEL_SQLITE_INGEST_QUEUE_CAPACITY=$cap)

    (cd "$rundir" && exec taskset -c "$SERVER_PIN" env "${env_args[@]}" \
        "$BIN/sigdfl" "$BIN/otel-sqlite" > server.log 2>&1) &
    local srv=$!

    if ! wait_ready; then
        echo "$cell r$rep: SERVER NEVER LISTENED" | tee -a "$OUT_DIR/failures.txt"
        kill -TERM "$srv" 2>/dev/null || true; wait "$srv" 2>/dev/null || true
        return 1
    fi
    "$BIN/otel-sqlite" healthcheck > "$rundir/health.log" 2>&1 || true

    local client_args=(--scenario baseline
        --endpoint http://127.0.0.1:4317 --db-path "$db"
        --clients "$CLIENTS" --rate "$rate"
        --duration-secs "$DURATION" --warmup-secs 2
        --tolerate-transport-failures --output "$rundir/e2e.json")
    [ "$grpc_ms" != 0 ] && client_args+=(--grpc-timeout-ms "$grpc_ms")
    [ "$retries" != 0 ] && client_args+=(--retries "$retries"
        --retry-initial-backoff-ms 500 --retry-max-backoff-ms 8000)

    local rc=0
    "$BIN/otel-sqlite-e2e" "${client_args[@]}" > "$rundir/e2e.log" 2>&1 || rc=$?

    kill -TERM "$srv" 2>/dev/null || true
    wait "$srv" 2>/dev/null || true

    python3 "$REPO_ROOT/.dsh/admission/extract_row.py" "$cell" "$rep" "$rc" \
        "$policy" "$mode" "$grpc_ms" "$retries" "$slow" "$cap" \
        "$rundir" "$rundir/e2e.json" "$rundir/diag.jsonl" >> "$OUT_DIR/metrics.tsv" || true
    if [ "$rc" -ne 0 ]; then
        echo "$cell r$rep: e2e exit $rc (see $rundir/e2e.log)" | tee -a "$OUT_DIR/failures.txt"
    fi
}

# ---------------------------------------------------------------------------
TSV_HEADER=\tpolicy\tclient_mode\tgrpc_ms\tretries\tslow\tcap\trc\tgenerated\taccepted\trejected\tambiguous\tshed_exhausted\tattempts_total\tattempts_shed\trequests_retried\tretryinfo_seen\tretryinfo_honored\tstored_distinct\tmissing\tduplicates\tpass\tmeasured_s\tgoodput_rps\tattempts_per_stored\treq_p99_ms\tsurvivor_p99_ms\tattempt_p99_ms\tage_max_ms\tpeak_out'cell\trep\tpolicy\tclient_mode\tgrpc_ms\tretries\tslow\tcap\trc\tgenerated\taccepted\trejected\tambiguous\tshed_exhausted\tattempts_total\tattempts_shed\trequests_retried\tretryinfo_seen\tretryinfo_honored\tstored_distinct\tmissing\tduplicates\tpass\tmeasured_s\tgoodput_rps\tattempts_per_stored\treq_p99_ms\tsurvivor_p99_ms\tattempt_p99_ms\tage_max_ms\tpeak_out'
if [ ! -f "$OUT_DIR/metrics.tsv" ]; then
    printf "%s\n" "$TSV_HEADER" > "$OUT_DIR/metrics.tsv"
fi

echo "=== admission-ab: phases=[$PHASES] out=$OUT_DIR ==="

# ---------------------------------------------------------------------------
# Phase 1: how overload actually looks, before any policy comparison.
# ---------------------------------------------------------------------------
if [[ ",$PHASES," == *,phase1,* ]]; then
    # P1a: capacity-cut overload on fast storage - A0 queue-full path.
    for rep in $(seq "$REPS"); do
        run_cell "p1-cap-nr" "$rep" "/dev/shm/adm-fast/p1-cap-nr-r$rep" none 0 "$CAP_CUT" 0 0 "$CAL_RATE" || true
    done

    # P1b: slow-storage arm at default capacity - the realistic condition.
    setup_slow
    for rep in $(seq "$REPS"); do
        run_cell "p1-slow-nr" "$rep" "$SLOW_DIR" none 0 0 0 0 "$RATE" || true
    done
    # Stop-condition probe: the same slow arm with the 10s budget armed
    # but NO shed policy - what a budget-aware client faces today.
    for rep in $(seq "$REPS"); do
        run_cell "p1-slow-budget" "$rep" "$SLOW_DIR" none 0 0 "$BUDGET_MS" 0 "$RATE" || true
    done
fi

# ---------------------------------------------------------------------------
# Grid: arms x client modes under the slow condition, identical load.
# ---------------------------------------------------------------------------
if [[ ",$PHASES," == *,grid,* ]]; then
    [ -z "$SLOW_DIR" ] && setup_slow
    for rep in $(seq "$REPS"); do
        run_cell "a0-nr"  "$rep" "$SLOW_DIR" none       0               0 "$BUDGET_MS" 0 "$RATE" || true
        run_cell "a0-r"   "$rep" "$SLOW_DIR" none       0               0 "$BUDGET_MS" 4 "$RATE" || true
        run_cell "a0t-nr" "$rep" "$SLOW_DIR" none       0               0 "$BUDGET_MS" 0 "$RATE" || true
        run_cell "a0t-r"  "$rep" "$SLOW_DIR" none       0               0 "$BUDGET_MS" 4 "$RATE" || true
        run_cell "a1-nr"  "$rep" "$SLOW_DIR" occupancy  "$A1_MAX_WAIT_MS" 0 0 0 "$RATE" || true
        run_cell "a1-r"   "$rep" "$SLOW_DIR" occupancy  "$A1_MAX_WAIT_MS" 0 0 4 "$RATE" || true
        run_cell "a2-nr"  "$rep" "$SLOW_DIR" deadline   0               0 "$BUDGET_MS" 0 "$RATE" || true
        run_cell "a2-r"   "$rep" "$SLOW_DIR" deadline   0               0 "$BUDGET_MS" 4 "$RATE" || true
    done
    # A/A null: two extra a0t-nr repetitions, same binary, same everything.
    for rep in 90 91; do
        run_cell "aa-nr" "$rep" "$SLOW_DIR" none 0 0 "$BUDGET_MS" 0 "$RATE" || true
    done
fi

# ---------------------------------------------------------------------------
# Matrix: equal-threshold head-to-head - the budget SOURCE isolated from
# the budget VALUE (A1 server-chosen vs A2 client-derived, same numbers).
# ---------------------------------------------------------------------------
if [[ ",$PHASES," == *,matrix,* ]]; then
    [ -z "$SLOW_DIR" ] && setup_slow
    for rep in $(seq "$REPS"); do
        run_cell "a1w10-nr" "$rep" "$SLOW_DIR" occupancy 10000 0 0 0 "$RATE" || true
        run_cell "a1w10-r"  "$rep" "$SLOW_DIR" occupancy 10000 0 0 4 "$RATE" || true
        run_cell "a2w2-nr"  "$rep" "$SLOW_DIR" deadline 0 0 2000 0 "$RATE" || true
        run_cell "a2w2-r"   "$rep" "$SLOW_DIR" deadline 0 0 2000 4 "$RATE" || true
        run_cell "a0tw2-nr" "$rep" "$SLOW_DIR" none 0 0 2000 0 "$RATE" || true
        run_cell "a0tw2-r"  "$rep" "$SLOW_DIR" none 0 0 2000 4 "$RATE" || true
    done
fi

# ---------------------------------------------------------------------------
# Isolation cells: what the transport deadline alone does at a 2 s client
# budget (a0tw2), and the deadline shed at the collector's actual 5 s
# default (a2w5).
# ---------------------------------------------------------------------------
if [[ ",$PHASES," == *,iso,* ]]; then
    [ -z "$SLOW_DIR" ] && setup_slow
    for rep in $(seq "$REPS"); do
        run_cell "a0tw2-nr" "$rep" "$SLOW_DIR" none 0 0 2000 0 "$RATE" || true
        run_cell "a0tw2-r"  "$rep" "$SLOW_DIR" none 0 0 2000 4 "$RATE" || true
        run_cell "a2w5-nr"  "$rep" "$SLOW_DIR" deadline 0 0 5000 0 "$RATE" || true
        run_cell "a2w5-r"   "$rep" "$SLOW_DIR" deadline 0 0 5000 4 "$RATE" || true
    done
fi

echo "=== done: $(wc -l < "$OUT_DIR/metrics.tsv") rows in \$OUT_DIR/metrics.tsv ==="
teardown_slow