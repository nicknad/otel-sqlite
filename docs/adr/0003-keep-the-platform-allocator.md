# Keep the platform allocator on the ingest hot path

**Status**: accepted — measurement-backed rejection of an allocator change.
**Date**: 2026-11-21.
**Reproduce**: `bash tools/alloc-investigation.sh` inside
`rust:1.100-bookworm` (full container recipe in the script header). Every
number quoted here is from `results/alloc-ab/20261121T071720Z/`, produced by
that script at git `0c8ec015`, rustc 1.100.0, seed 42.

## The question

The ingest hot path is tonic/prost decode on tokio workers, a
`spawn_blocking` mapping step, enqueue into the bounded ingest queue, an
insert batcher, and one SQLite writer whose transaction is the throughput
bottleneck. Does the product's glibc allocation behaviour on that path
justify replacing the allocator (mimalloc/jemalloc) or removing top
allocation sites?

## Decision

**No allocator change.** The ceiling for replacing glibc malloc on this
workload is **0.00–0.07% of end-to-end throughput** and **0.30–0.40% of
whole-server CPU** — far under the pre-registered shipping rule. The
*ingest-side* tax is real and large (see numbers) but lives entirely on the
parallel, overlapped stage, so eliminating all of it cannot move the
bottleneck. The feature-gated measurement kit added for this decision stays
in the tree, off by default, so the question can be re-opened cheaply.

## The measurement kit (all non-default)

* `crates/test-support/src/alloc_instrument.rs` — a counting `GlobalAlloc`
  wrapper (exact relaxed-atomic counts, 17 size buckets, phases
  decode/map/enqueue/writer_txn/other) with one narrowly scoped
  `#[allow(unsafe_code)]` + SAFETY comment, matching the justified block in
  `crates/otel-sqlite-ingress/build.rs`. Enabled per crate through the
  non-default `alloc-instrument` cargo feature; never compiled otherwise.
* Phase hooks at the mapping and enqueue `spawn_blocking` closures
  (`ingress/src/logs.rs`) and around the writer's insert arm
  (`storage/src/writer.rs`). The counting `#[global_allocator]` is declared
  in the ingress lib behind the feature so any wired binary can opt in.
* `tests/otel-sqlite-e2e/src/bin/alloc_probe.rs` — decode/mapping timing
  (uninstrumented build) and per-phase allocation counts (instrumented build)
  on the generator's own encoded requests.
* `tools/mallocbench.c` — glibc malloc/free pair cost measured **from this
  workload's own size distribution** (never a cited number): **7.7–8.3 ns per
  pair** for the ≤~900 B classes that dominate decode, **20–23 ns** for
  ≥1.4 KB classes. Single-threaded by design; see caveats.
* `tools/alloc-investigation.sh` + `tools/sigdfl.c` — the driver: builds both
  variants, runs the e2e generator in external mode at both shapes, drives the
  probes, the pair-cost microbench and the saturation ramp, and writes
  `results/alloc-ab/<date>/` (env facts, histograms, ceilings, metrics).
* `Cargo.lock` delta: two dependency edges (`prost` for the probe;
  optional `otel-sqlite-test-support` for ingress and storage). No existing
  version resolution changed; no default feature changed.

## Court and protocol

External mode only, Linux (Docker Desktop WSL2 — the methodology's
"indicative" tier, see caveats), bookworm glibc, kernel
6.18.58.1-microsoft-standard-WSL2, container pinned to 4 vCPUs, the *server
alone* further pinned to cores 0–1, DB on tmpfs (/dev/shm), fixed rustc
1.100.0. Both shapes: baseline 1 000 rec/s, 100 records/request, 60 s
measurement after 10 s warm-up, seed 42. e2e correctness validation passed
both shapes (60 000/60 000 accepted, no rejects). Saturation via the e2e
throughput ramp against the uninstrumented server. The Phase 3 A/B protocol
(interleaved arms, A/A null pair, medians) stays pre-registered below; it was
not executed because the gate arithmetic already forecloses every arm.

## Numbers

| | default shape<br>(120 B body, 4 attrs, 4 res) | stressed shape<br>(1024 B, 8 attrs, 500 res) |
|---|---:|---:|
| decode + map CPU (uninstrumented probe) | 1 723 ns/rec | 3 420 ns/rec |
| decode allocs (probe counts) | 40.6 + 2.2 realloc/rec | 70.0 + 4.1 realloc/rec |
| map allocs (probe counts) | 0.3 + 2.1 realloc/rec | 8.0 + 4.0 realloc/rec |
| server histogram: other/tokio incl. decode | 20.2 pairs, 3 501 B | 44.9 pairs, 10 778 B |
| server histogram: map / enqueue / writer_txn | 8.3 / 0.02 / 0.09 pairs | 20.1 / 0.07 / 7.1 pairs |
| allocation-tax ceiling (all phases) | 234.6 ns/rec | 576.1 ns/rec |
| — of which writer_txn | 0.7 ns/rec | 40.3 ns/rec |
| saturation accepted | 36 896 rec/s | 16 400 rec/s |
| writer time/record at saturation | 27.1 µs | 61.0 µs |
| **ceiling, % of writer time** | **0.00 %** | **0.07 %** |
| **ceiling, % of whole-server CPU** (79.5/143 µs per rec) | **0.30 %** | **0.40 %** |
| fixed-rate ack p50/p99 (commit mode) | 17.5 / 27.7 ms | 21.3 / 41.9 ms |

Ingest-side view: map+enqueue tax is **3.89 % / 4.82 %** of decode+map CPU;
counting every non-writer phase it is **13.6 % / 15.7 %**. The histogram
names the site: prost-owned per-field Strings and Vecs in decode (trace/span
id vectors, per-attribute key/value pairs, body strings), plus a handful of
large Vec growths in mapping.

## The gate arithmetic

Shipping rule (pre-registered): *external-native throughput improves ≥5 % at
saturation AND p99 improves ≥5 % at fixed rate AND RSS not worse than 5 %.*

* **Saturation is writer-bound** (single writer, per docs/performance.md §6;
  confirmed by the ramp). The writer's *Rust-side* allocation tax is
  0.7–40.3 ns per record = **0.003–0.066 %** of its time. The writer's real
  allocation happens inside bundled SQLite's C heap, which
  `#[global_allocator]` cannot touch.
* A perfect allocator therefore lifts saturation throughput by at most
  **0.07 %** — ~70× below the 5 % threshold.
* Fixed-rate p99 is 27.7/41.9 ms; the entire allocation tax is
  0.23/0.58 µs per record ≈ **≤0.002 %** of p99 — ~2 500× below threshold.
* Whole-server CPU ceiling 0.30/0.40 % — below the 3 % gate.

Stopping condition met: the end-to-end ceiling is below 3 %, so the answer is
no allocator, and no Phase 2 arm was run — **the arithmetic forecloses every
arm**, including the zero-dependency one: removing all decode/map allocations
cannot raise writer-bound throughput, and µs-scale ingest savings are
invisible in ms-scale acks. Phase 3 was not reached; its protocol is recorded
here for whenever a candidate with a ≥5 %-sized effect exists.

## What was rejected

* **mimalloc as `#[global_allocator]`** (Phase 2b), **jemalloc** (2c) and
  **LD_PRELOAD** (2d): all bounded by the same ≤0.07 % end-to-end ceiling.
  No supply-chain or image-content decision was needed — the numbers never
  reached the threshold where those trade-offs would matter.
* **Allocation-site removal** (2a): correctly the cheapest *code* lever if
  ingest CPU per record ever matters on its own — but it fails the same
  shipping rule and was not prototyped.

## Caveats

* Docker Desktop (WSL2) is not the bare-metal court; treat the numbers as
  the methodology's "indicative" tier. The gate margins (70×/2 500×) dwarf
  the documented host noise band (<20 %).
* mallocbench is single-threaded: no cross-arena contention is modelled,
  which *understates* glibc cost — a bias in favour of keeping glibc, so a
  low ceiling is robust.
* Probe counts include 50 warm-up iterations (≤10 % overcount); the
  server-side histogram is a 10 s steady-state window, and its "other"
  phase bundles decode with tonic/metrics/ticket work, which is why the
  ingest-side shares are reported as a bracket.
