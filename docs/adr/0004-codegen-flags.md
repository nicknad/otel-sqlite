# Ship no codegen flags: the effect is bounded below the court's measurement floor

**Status**: accepted — measurement-backed rejection, stopped by two pre-registered gates.
**Date**: 2026-11-21.
**Reproduce**: `bash tools/build-variants.sh` inside the court (container recipe in the
script header; builds may run unpinned, measurement invocations MUST be pinned to 4
vCPUs). Every number below is from `results/codegen-ab/20261121T101500Z/`, produced
by that script at git `0c8ec015` plus the uncommitted owner work recorded verbatim in
`env.txt`, rustc 1.100.0, seed 42, DB on tmpfs, server alone pinned to cores 0-1.

## The question

Does any single cheap codegen lever — `lto = "fat"`, `target-cpu = "x86-64-v3"`,
`target-cpu = "native"`, or PGO trained through the real gRPC path — produce a
defensible, portable performance win that justifies touching the publish lane? The
decision rule was pre-registered before any arm was timed:

> Ship a flag only if: instructions/record improves >= 3% AND throughput or ack p99
> at fixed rate improves >= 3% on the publishable tier, with the A/A spread below the
> claimed effect, AND build cost stays inside the stated budget. Under 2%: reject and
> record the number. Native: never in the portable image, whatever the win.

`codegen-units = 1` is already set, so fat LTO's usual companion lever is already
pulled; the prior for `lto = "fat"` was 0-3%, not 10%.

## Decision

**No flag ships.** All four candidate levers are rejected. The committed
`[profile.release]` (opt-level 3, thin LTO, codegen-units 1, strip symbols,
line-tables-only) stands unchanged. Two independent stops fired, in the order the
protocol prescribed:

1. **The instrument gate (Phase 0).** The A/A null pair — the *same* staged binary,
   four reps, fresh rundirs — spread **21.5% max-min on CPU-time per accepted record**
   (104.66 / 116.12 / 129.65 / 116.41 µs; median 116.26) and 14.4% on ack p99
   (31.07-35.84 ms). That is exactly the court's documented "<20% is noise" band
   (`docs/performance.md`), i.e. wall-clock-grade resolution, not counter-grade. The
   3-8% codegen effect the campaign hoped to resolve is 3-7x smaller than the null's
   own spread. Per the pre-registered rule ("STOP if the A/A spread on the judged
   metric is not well under the effect you hope to find"), interleaved arm timing
   (Phase 2) never ran. A campaign that cannot rank arms must not produce a ranking.

2. **The ceiling gate (Phase 1).** A `perf record` self-time split over the identical
   window (5K cpu-clock samples, 0 lost) attributes on-CPU time as: **Rust 30.5%,
   bundled SQLite C 28.1%, glibc C 24.6%, kernel 16.8%** (DSO-level: the server binary
   58.62%, `libc.so.6` 24.43%, `[kernel.kallsyms]` 16.77%, vdso+libm 0.18%). Codegen
   flags can touch only the Rust 30.5% — `RUSTFLAGS`, `CARGO_PROFILE_RELEASE_*`, PGO
   and fat LTO never reach the SQLite amalgamation compiled by `cc`, nor glibc, nor
   the kernel. ceiling = 30.5% x (5-15%) = **1.5-4.6% of CPU per record**: at or below
   the 3% shipping gate across the realistic range even with a perfect instrument.

Both stops agree: the realistic ceiling (1.5-3.0%) is inside the gate, and the actual
instrument on this tier cannot resolve even the optimistic bound (4.6%) against a
21.5% null spread. The write-off is the successful outcome the protocol pre-declared.

## Why the judged metric had to be substituted

The pre-registered metric was instructions retired per accepted record. This host's
kernel has no PMU driver for the CPU (dmesg, quoted in `env.txt`):

> Performance Events: unsupported CPU family 6 model 154 no PMU driver, software
> events only.

`perf stat -e instructions` returns `<not supported>`; the row is kept in every
`runs/*/perf.csv` as evidence. The counter-grade instrument does not exist on this
tier, so the campaign substituted the closest scheduling-independent metric: CPU time
per accepted record, from `perf stat -x, -e task-clock -p <server pid>` attached to
the same pid `taskset` launched, over the warmup+measurement window (+1 s tail).
The 10 s warmup sits inside the numerator; that dilution is constant and identical
across arms, so relative comparisons stay valid. `task-clock` cross-validates: the
profiling window recorded ~5.4 CPU-seconds over 71 s of wall, matching the Phase 0
totals, and context-switch counts are stable per rep (8.9-9.4k). The substitution
carries a cost the ADR must own: task-clock inherits frequency/turbo and host-load
variance that instructions would not — which is precisely what the 21.5% A/A
spread measures.

## The null that stopped the campaign (Phase 0 numbers)

| A0 rep | task-clock ms | CPU µs/record | incl-warmup µs/record | ack p99 ms | rec/s |
|---|---:|---:|---:|---:|---:|
| 1 | 6279.57 | 104.66 | 89.71 | 33.06 | 999.96 |
| 2 | 6967.21 | 116.12 | 99.53 | 33.09 | 999.98 |
| 3 | 7778.71 | 129.65 | 111.12 | 35.84 | 999.97 |
| 4 | 6984.39 | 116.41 | 99.78 | 31.07 | 999.97 |

All four reps: 60 000/60 000 accepted, correctness passed (`rep_ok=1` per
`metrics.tsv`). Fixed-rate rec/s is rate-bound and carries no signal. For context,
ADR-0003's whole-server CPU was 79.5 µs/record — from a *single-shot* jiffy window of
a different binary (see "A0 identity" below); today's control reads 89.7-111.1
corrected. Two sessions, same shape, ~25% apart: that cross-session gap is itself
corroboration of the band this tier operates in.

## The ceiling arithmetic (Phase 1 numbers)

Self-time shares (cpu-clock, `--no-children`, `runs/P1/report-*`):

| Category | Share | Codegen flags can touch it? |
|---|---:|---|
| Rust (tonic/prost/tokio/workspace, in-binary) | 30.48% | yes — the entire touchable surface |
| Bundled SQLite C (sqlite3_*, in-binary via `cc`) | 28.14% | no |
| glibc C (`libc.so.6` 24.43 + libm/vdso 0.18) | 24.61% | no |
| Kernel (syscalls, futex/epoll) | 16.77% | no |

(The raw awk split in `metrics.tsv` prints `rust_user` 55.96% — symbol-level rows do
not carry DSO names, so glibc rows land there; the DSO-level rows above are the
corrected decomposition: 58.62% binary - 28.14% SQLite = 30.48% Rust.)

The writer thread — the single-writer bottleneck that fixes saturation throughput —
spends its time inside `sqlite3VdbeExec`/`sqlite3_step` reached through a thin
`rusqlite::Connection::execute_batch` <- `persist_group` <- `writer::run_inner`
Rust layer (the top callchain in `runs/P1/report-dso.txt`). So the two wall-clock
legs of the shipping rule are bounded even lower than the headline ceiling:

* **Saturation throughput**: writer-bound at 27.1 µs/record (ADR-0003); the Rust
  slice around the C engine is a fraction of that, so a perfect flag moves the
  bottleneck by roughly 1-4% — under the 3% gate and an order of magnitude under
  the 20% noise band a wall-clock gate must clear.
* **Ack p99 at fixed rate** (17-36 ms): batch-window + commit-wait dominated;
  µs-scale CPU deltas per record move it by well under 1%. ADR-0003 already proved
  the same shape for allocator savings.

## The arms: built, identity-verified, deliberately not timed

Per the Phase 0 stop, no arm-vs-arm ranking was measured; producing one at a
21.5% null spread would have been noise dressed as a table. The arms were built,
staged, and their flags PROVEN applied (silent no-op is the default failure mode
this campaign was designed to catch):

| Arm | Change | Binary sha256 (16) | Bytes | Build s | Flag applied (evidence) | Verdict |
|---|---|---|---:|---:|---|---|
| A0 | control: committed profile | 933bf1cb53de4c5e | 8 745 160 | 63 (warm) | `-C lto=thin` x1 (rustc -v line) | baseline; A/A spread 21.5% -> stop |
| A1 | `CARGO_PROFILE_RELEASE_LTO=fat` | 0f4c67af05cdba0 | 8 294 600 | 86 warm / 205 cold-4cpu | `-C lto=fat` x1 + embed-bitcode x90 | rejected: ceiling 1.5-4.6%, unmeasurable here |
| A2 | `-C target-cpu=x86-64-v3` | 64c66607168b76de | 8 774 728 | 154 (cold-16cpu) | `target-cpu=x86-64-v3` x246 | rejected: same ceiling; no v3 upside demonstrable |
| A2n | `-C target-cpu=native` | 5319049d8d6e1b14 | 8 752 456 | 162 (cold-16cpu) | `target-cpu=native` x246 | rejected: never in the portable image; on this i7-1260P native~=v3 (no AVX-512) |
| A3 | PGO on best of A1/A2 | — not built — | — | — | — | rejected: Phase 0 stop fired first; PGO ceiling is the same Rust-only 30.5% (see below) |
| P1 | measurement-only: frame pointers + unstripped | 49e62fe4c8b7c80 | 48 604 440 | 211 | `force-frame-pointers` x246; no `-C strip` (symtab kept) | used only for the Phase 1 split; never a timing arm |

Build seconds are as observed (footnoted per row); a fully cold A0 was never paid
this session because the alloc-0003 target cache carried it.

### Why PGO specifically was not worth building after the gates

* `-Cprofile-generate` instruments Rust compilation units only. The bundled SQLite
  is compiled by the `cc` crate — no RUSTFLAGS value reaches `sqlite3_*` — so the
  writer's C-dominant time (the throughput bottleneck) is untouchable by PGO. The
  PGO ceiling is the same 30.5% x 5-15% as every other lever, with the highest lane
  cost of any arm.
* Its train/test split (train on the `throughput` ramp, validate on `baseline` and
  `batch`, per Phase 2b) was never exercised, so no overfit claim is made either
  way; the script ships the protocol (`PGOTRAIN=1`, then `ARMS=A0,A3` with
  `SAT=1 BATCH=1`) for whoever reopens this on a court that can resolve it.
* The court image already proves the toolchain precondition: rustc's LLVM 23.1.5 ==
  llvm-tools-preview 23.1.5-rust-1.100.0-stable.

## A0 identity, and what the alloc-0003 "plain" binary actually was

Three hashes matter:

* `728087b7` — the binary staged as `otel-sqlite.plain` by the alloc-0003 session.
* `933bf1cb` — this campaign's A0 control.
* `4763d30f` — a fresh `-p otel-sqlite -p otel-sqlite-e2e` JOINT build of today's
  tree (size 9 284 168: the alloc binary's exact size class).

The alloc-0003 session (and its warm-cache rebuild) built `-p otel-sqlite -p
otel-sqlite-e2e` in ONE invocation; feature unification across that joint selection
compiles shared dependencies differently than the production shape. The publish
lane's Dockerfile builds `-p otel-sqlite` ALONE. Rebuilding both selections today
reproduces both shapes: alone -> `933bf1cb` (8 745 160 bytes, reproducible even
after a 70 s fingerprint-flush rebuild on the current tree), joint -> `4763d30f`
(9 284 168). The ~539 KB gap is selection-driven and stable across tree states;
the remaining hash distance to `728087b7` is the owner's source edits since that
session. This campaign's control is the production-shaped (alone) build — the
honest control for a publish-lane decision, and the reason its absolute CPU/record
is not byte-comparable with ADR-0003's 79.5 µs.

## Ground truth, corrected

Premises this investigation checked and found different from the brief:

1. **"No .cargo/config.toml"** — the file exists (18 lines): `[registry]`
   `global-min-publish-age = "3 days"` only. Immaterial to codegen (no RUSTFLAGS,
   no target settings), but it is there.
2. **instructions/record via perf stat** — impossible on this host: the kernel has
   no PMU driver (dmesg line above). The campaign's primary instrument was
   substituted, and the substitution weakened decisiveness — reported, not hidden.
3. **The publish-path description** — verified accurate as written (per-arch native
   buildx on amd64 + arm64 runners, no QEMU, merged manifest, trivy gate, cosign,
   SBOM/provenance attestations, zero-flag acceptance on both arches).
4. **"rusqlite is bundled; no RUSTFLAGS value reaches sqlite3_*"** — confirmed by
   the DSO split: 28.1% of on-CPU time is C that none of the candidate levers can
   touch. This bound, plus glibc's 24.6%, is most of why the ceiling is small.
5. **"expect 0-3% for fat LTO, not 10%"** — consistent with both the measured
   ceiling and the priors; nothing here suggests more.
6. **arm64 pricing** — the repository is public (github.com/nicknad/otel-sqlite),
   and per GitHub's billing docs standard hosted runners in public repositories
   cost nothing, arm64 included. An arm64 PGO lane costs CI minutes, not dollars.

## Operational traps that cost real runs (recorded for the next person)

* `perf record` writes its data file via mmap and fails with `failed to write perf
  data, error: Bad address` on the Windows bind mount. Record to tmpfs, then copy.
  (`perf stat`'s plain CSV writes are fine on the mount.)
* A relative `OUT_DIR` breaks every redirect that happens after `cd` into the
  rundir — the server log lands in a nonexistent path and every rep voids as
  "server did not open 4317".
* The driver's first `marker_count` shipped with its arguments swapped: it grepped
  the marker as a filename and printed empty counts, so verification passed
  vacuously — exactly the silent no-op class Phase 3 exists to catch. Fixed, and
  the staged arms were re-verified from the preserved build logs
  (`verify-recheck.txt`: lto=fat x1; v3/native/frame-pointers x246 each).
* `cargo config get` is nightly-only; profile overrides must be proven via
  `cargo build -v` rustc lines and binary hashes instead. Both
  `CARGO_PROFILE_RELEASE_LTO=fat` and `--config 'profile.release.lto="fat"'` are
  accepted by stable cargo 1.100 and the env form is what this campaign used.
* Never let a container-side cargo default its target directory into the shared
  mount: this checkout's root `target/` is a 39 GB native build cache.
* The tree moved during the session (the owner's uncommitted work grew between
  snapshots; `env.txt` and `env-invocations.txt` record both). All measured
  evidence comes from staged binaries pinned by hash; no cross-arm source-identity
  claim is needed because no cross-arm comparison was run.

## If this is reopened

The question is decidable only on a court with a real PMU. Requirements: bare-metal
native Linux, idle, `perf_event_paranoid <= 2`, a PMU driver for the CPU, and
`instructions`/`cycles` confirmed non-`<not supported>` BEFORE the A/A pair. Then:

1. Build every arm in ONE invocation so all binaries see the same source view
   (`tools/build-variants.sh` does this and stages identities with hashes).
2. Gate on the A/A spread of instructions/record — it must be well under the hoped
   3-8% or the same stop applies.
3. Run the interleaved reps, then the Phase 2b train/test split for any PGO arm
   (train `--scenario throughput`, validate `baseline` + `batch`), and the Phase 3
   profile-application checks the script already emits (llvm-profdata version match,
   merged-profile hash/size, `-Cprofile-use` on the rustc line, pgo warnings,
   binary hash delta).
4. Ship only what clears the pre-registered rule verbatim. On today's evidence the
   expected outcome on such a host is a 1.5-4.6% instructions/record effect at
   best, with the wall-clock legs at/below the gate — i.e. the honest prior is
   that the answer stays "no"; the difference is that it would then be a *proved*
   no instead of an instrument-gated one.

## Lane costs, priced not built (Phase 4)

Nothing cleared the gate, so no lane was prototyped into an image; the costs are
recorded so the decision can be revisited without re-deriving them.

* **Portable `lto=fat` lane (A1).** The minimal shippable diff is a three-line
  Dockerfile `ARG` (default empty, current behaviour unchanged) exporting
  `CARGO_PROFILE_RELEASE_LTO=fat` around the existing `cargo build --release
  --locked -p otel-sqlite`, plus the build-arg in `publish.yml`'s two per-arch build
  steps. CI delta: the fat-LTO link step (~+60-100% on the bin-crate link, seconds
  to low minutes per arch); no new tooling; portability untouched (fat LTO is
  target-independent); binary ~10.6% smaller. Everything else in the contract
  (trivy, SBOM, cosign, both arches, zero-flag start) is unaffected by a link-time
  profile setting.
* **Portable PGO lane (A3).** Two-stage per-arch build inside the runner: train
  through the saturation ramp, `llvm-profdata merge` from the pinned
  `llvm-tools-preview` (version-match already proven in the court image: 23.1.5),
  rebuild with `-Cprofile-use` and both `-pgo-warn-*` flags. Cost: +8-12 CI
  minutes per arch (public repo: arm64 runners are free, so dollars stay zero),
  plus a real maintenance surface — silent profile no-ops are PGO's default
  failure mode, so the Phase 3 checks must ride along in CI. arm64 needs its own
  native training run on the `ubuntu-24.04-arm` runner the publish matrix already
  uses.
* **Self-hosted native lane (A2n).** A separate Dockerfile path that never feeds
  the GHCR image. On this host native ~= v3 (12th-gen Intel hybrid, no AVX-512: the
  two arms differ by 0.3% in size), so a self-hosted lane would ship v3-class
  codegen with a "built on this machine" fragility contract — rejected by rule
  regardless of any win.

## Caveats

* Docker Desktop (WSL2) is the methodology's indicative tier; publishable claims
  need bare-metal native Linux. Every number here is that tier's evidence and no
  stronger — the rejection rests on gates (A/A spread, ceiling arithmetic) whose
  margins are far larger than the tier's documented noise, not on tier-specific
  absolute values.
* The A/A is n=4 with one outlier (rep 3: 129.65 µs, coincident with the worst
  p99 35.84 ms — plausibly host-side activity; the owner's tooling shares this
  machine). The inlier cluster alone (104.66-116.41, ~±5.4%) still fails the
  "well under the effect" gate.
* The split binary P1 carries frame pointers and symbols; share-level attribution
  is robust to that, its absolute time is not comparable, and it was never used as
  a timing arm.
* One profiling window (5K samples, 0 lost) backs the ceiling shares; shares at
  that volume are stable to a few points, which the 3x margin to the gate absorbs.
* `results/codegen-ab/20261121T101500Z/metrics.tsv` also contains the raw
  `rust_user` 55.96% row before DSO correction — use the corrected table above.