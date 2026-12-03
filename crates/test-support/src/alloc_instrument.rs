//! Allocation-counting `GlobalAlloc` for instrumented benchmark builds.
//!
//! Never linked into production binaries: it exists so performance
//! investigations can attribute allocator traffic on the ingest hot path
//! (decode, mapping, enqueue, writer transaction) to size classes without a
//! profiler or a vendor allocator. The wrapper reaches a binary only through
//! the non-default `alloc-instrument` cargo feature declared by the ingress
//! and storage crates; without that feature this module is dead code.
//!
//! Accuracy: counts and bytes are exact (relaxed atomics, no sampling). A
//! free is attributed to the *freeing* thread's current phase, which is where
//! the allocator cost is actually paid. A `realloc` is counted once, at its
//! new size; the ceiling arithmetic in tools/mallocbench.c models its cost as
//! one malloc/free pair.
//!
//! Overhead: two relaxed `fetch_add`s per allocation on the hot path, so
//! count runs slightly overstate allocator cost. Timing numbers must come
//! from uninstrumented builds of the same commit.
//!
//! Reporting: a background thread (opt-in via `OTEL_ALLOC_REPORT_DIR`,
//! cadence via `OTEL_ALLOC_REPORT_SECS`) periodically writes cumulative
//! counters plus the delta since the previous report as JSON, and the delta
//! alone as a flat TSV sized for tools/mallocbench.c.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Allocation phase for the calling thread. Order is part of the report
/// format; append new phases instead of reordering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Phase {
    /// Everything not explicitly named: tokio workers (tonic transport,
    /// metrics, tickets), batcher, maintenance, startup, the reporter.
    Other = 0,
    /// tonic/prost request decode; set by the decode probe binary.
    Decode = 1,
    /// The request-validation + proto-to-model mapping closure on the
    /// blocking pool.
    Map = 2,
    /// Chunk admission into the bounded ingest queue on the blocking pool.
    Enqueue = 3,
    /// Writer-side work inside the insert transaction: group collection,
    /// row prep, bind/step/commit.
    WriterTxn = 4,
}

pub const PHASE_COUNT: usize = 5;

/// Phase names in report order; index equals `Phase as u8`.
pub const PHASE_NAMES: [&str; PHASE_COUNT] = ["other", "decode", "map", "enqueue", "writer_txn"];

/// Size classes: powers of two from 8 bytes to 256 KiB, plus one unbounded
/// class. `BUCKET_MAX` is the inclusive upper bound of each class.
pub const BUCKETS: usize = 17;

#[rustfmt::skip]
pub const BUCKET_MAX: [usize; BUCKETS] = [
    8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16_384, 32_768,
    65_536, 131_072, 262_144, usize::MAX,
];

// Counter columns; the TSV column order matches this list.
const ALLOC_COUNT: usize = 0;
const ALLOC_BYTES: usize = 1;
const REALLOC_COUNT: usize = 2;
const REALLOC_BYTES: usize = 3;
const FREE_COUNT: usize = 4;
const FREE_BYTES: usize = 5;
const COLUMNS: usize = 6;

// Clippy's `declare_interior_mutable_const` guards against constants that
// smuggle shared mutable state; these exist only to seed `COUNTERS` below
// and are never used as values, so the hazard does not apply.
#[allow(clippy::declare_interior_mutable_const)]
const ZERO: AtomicU64 = AtomicU64::new(0);
#[allow(clippy::declare_interior_mutable_const)]
const ZERO_BUCKET: [AtomicU64; COLUMNS] = [ZERO; COLUMNS];
#[allow(clippy::declare_interior_mutable_const)]
const ZERO_PHASE: [[AtomicU64; COLUMNS]; BUCKETS] = [ZERO_BUCKET; BUCKETS];
static COUNTERS: [[[AtomicU64; COLUMNS]; BUCKETS]; PHASE_COUNT] = [ZERO_PHASE; PHASE_COUNT];

thread_local! {
    /// Const-initialized so reading it inside the allocator hook never
    /// allocates (which would recurse).
    static PHASE: Cell<u8> = const { Cell::new(Phase::Other as u8) };
}

#[inline]
fn bucket_of(size: usize) -> usize {
    let mut bucket = 0;
    while bucket + 1 < BUCKETS && size > BUCKET_MAX[bucket] {
        bucket += 1;
    }
    bucket
}

#[inline]
fn record_current(size: usize, count: usize, bytes: usize) {
    let phase = PHASE.try_with(Cell::get).unwrap_or(Phase::Other as u8);
    let bucket = bucket_of(size);
    let cells = &COUNTERS[phase as usize][bucket];
    cells[count].fetch_add(1, Ordering::Relaxed);
    cells[bytes].fetch_add(size as u64, Ordering::Relaxed);
}

/// Sets the calling thread's allocation phase. Prefer `PhaseGuard`, which
/// restores the previous phase on drop.
pub fn set_phase(phase: Phase) {
    let _ = PHASE.try_with(|cell| cell.set(phase as u8));
}

/// Restores the previous phase on drop. Never held across an `.await`: every
/// instrumented region is a synchronous closure on a blocking or dedicated
/// thread.
#[must_use]
pub struct PhaseGuard {
    previous: u8,
}

impl PhaseGuard {
    /// Marks the calling thread's allocations as `phase` until the guard
    /// drops.
    pub fn enter(phase: Phase) -> Self {
        let previous = PHASE
            .try_with(|cell| cell.replace(phase as u8))
            .unwrap_or(Phase::Other as u8);
        Self { previous }
    }
}

impl Drop for PhaseGuard {
    fn drop(&mut self) {
        let _ = PHASE.try_with(|cell| cell.set(self.previous));
    }
}

/// Counting wrapper around the system allocator.
///
/// One implementation, one narrowly scoped `#[allow(unsafe_code)]`, matching
/// the justified block in `crates/otel-sqlite-ingress/build.rs`.
pub struct CountingAllocator;

// SAFETY: every method forwards the caller's `Layout`/pointer to
// `std::alloc::System` unchanged and passes its verdict through. The wrapper
// keeps no per-allocation state of its own, so System's side of the
// `GlobalAlloc` contract (alignment, non-zero size, ownership of returned
// pointers) is preserved exactly. Counting runs only on the success path,
// after the underlying call, and never allocates itself.
#[allow(unsafe_code)]
// nosemgrep: rust.unsafe-block
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: `layout` comes from the global-allocator caller and is
        // forwarded unmodified, which is exactly `System.alloc`'s contract.
        // nosemgrep: rust.unsafe-block
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            record_current(layout.size(), ALLOC_COUNT, ALLOC_BYTES);
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forwarded unmodified, as above.
        // nosemgrep: rust.unsafe-block
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            record_current(layout.size(), ALLOC_COUNT, ALLOC_BYTES);
        }
        pointer
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: `pointer`/`layout` originate from a prior successful
        // System allocation and are forwarded with the caller's `new_size`.
        // nosemgrep: rust.unsafe-block
        let result = unsafe { System.realloc(pointer, layout, new_size) };
        if !result.is_null() {
            record_current(new_size, REALLOC_COUNT, REALLOC_BYTES);
        }
        result
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        record_current(layout.size(), FREE_COUNT, FREE_BYTES);
        // SAFETY: `pointer` was produced by System with `layout`.
        // nosemgrep: rust.unsafe-block
        unsafe { System.dealloc(pointer, layout) }
    }
}

/// Point-in-time copy of every counter.
#[derive(Clone, Copy)]
pub struct Snapshot {
    pub taken_unix_ms: u64,
    pub counters: [[[u64; COLUMNS]; BUCKETS]; PHASE_COUNT],
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

/// Reads every counter into a plain copy.
pub fn snapshot() -> Snapshot {
    let mut counters = [[[0u64; COLUMNS]; BUCKETS]; PHASE_COUNT];
    for phase in 0..PHASE_COUNT {
        for bucket in 0..BUCKETS {
            for column in 0..COLUMNS {
                counters[phase][bucket][column] =
                    COUNTERS[phase][bucket][column].load(Ordering::Relaxed);
            }
        }
    }
    Snapshot {
        taken_unix_ms: unix_ms(),
        counters,
    }
}

fn subtract(
    previous: Option<&Snapshot>,
    current: &Snapshot,
) -> [[[u64; COLUMNS]; BUCKETS]; PHASE_COUNT] {
    let mut delta = current.counters;
    if let Some(previous) = previous {
        for phase in 0..PHASE_COUNT {
            for bucket in 0..BUCKETS {
                for column in 0..COLUMNS {
                    delta[phase][bucket][column] = current.counters[phase][bucket][column]
                        .saturating_sub(previous.counters[phase][bucket][column]);
                }
            }
        }
    }
    delta
}

/// Per-phase totals from a snapshot: (alloc_count, alloc_bytes, realloc_count,
/// free_count) summed over size classes.
pub fn phase_totals(snapshot: &Snapshot) -> [[u64; 4]; PHASE_COUNT] {
    let mut totals = [[0u64; 4]; PHASE_COUNT];
    for phase in 0..PHASE_COUNT {
        for cells in &snapshot.counters[phase] {
            totals[phase][0] += cells[ALLOC_COUNT];
            totals[phase][1] += cells[ALLOC_BYTES];
            totals[phase][2] += cells[REALLOC_COUNT];
            totals[phase][3] += cells[FREE_COUNT];
        }
    }
    totals
}

fn append_histogram(
    out: &mut String,
    label: &str,
    counters: &[[[u64; COLUMNS]; BUCKETS]; PHASE_COUNT],
) {
    let _ = write!(out, "\"{label}\":{{\"phases\":[");
    for (phase, name) in PHASE_NAMES.iter().enumerate() {
        if phase > 0 {
            out.push(',');
        }
        let _ = write!(out, "{{\"name\":\"{name}\",\"buckets\":[");
        for bucket in 0..BUCKETS {
            if bucket > 0 {
                out.push(',');
            }
            let cells = &counters[phase][bucket];
            if BUCKET_MAX[bucket] == usize::MAX {
                out.push_str("{\"max_bytes\":null");
            } else {
                let _ = write!(out, "{{\"max_bytes\":{}", BUCKET_MAX[bucket]);
            }
            let _ = write!(
                out,
                ",\"alloc_count\":{},\"alloc_bytes\":{},\"realloc_count\":{},\"realloc_bytes\":{},\"free_count\":{},\"free_bytes\":{}}}",
                cells[ALLOC_COUNT],
                cells[ALLOC_BYTES],
                cells[REALLOC_COUNT],
                cells[REALLOC_BYTES],
                cells[FREE_COUNT],
                cells[FREE_BYTES]
            );
        }
        out.push_str("]}");
    }
    out.push_str("]}");
}

/// Writes cumulative counters plus the delta since the previous call to
/// `<base>.json`, and the delta alone to `<base>.tsv` in the flat format
/// tools/mallocbench.c consumes.
pub fn write_report(base: &Path) -> std::io::Result<()> {
    let current = snapshot();
    let delta = {
        let mut previous = PREVIOUS_REPORT
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let delta = subtract(previous.as_ref(), &current);
        *previous = Some(current);
        delta
    };

    let mut json = String::with_capacity(96 * 1024);
    let _ = write!(json, "{{\"taken_unix_ms\":{},", current.taken_unix_ms);
    append_histogram(&mut json, "cumulative", &current.counters);
    json.push(',');
    append_histogram(&mut json, "delta_since_prev", &delta);
    json.push('}');
    fs::write(base.with_extension("json"), json)?;

    let mut tsv = String::with_capacity(16 * 1024);
    tsv.push_str("# phase\tbucket_max\talloc_count\talloc_bytes\trealloc_count\trealloc_bytes\tfree_count\tfree_bytes\n");
    tsv.push_str("# delta since the previous report; bucket_max=0 marks the unbounded class; representative size = (alloc_bytes+realloc_bytes)/(alloc_count+realloc_count)\n");
    for (phase, name) in PHASE_NAMES.iter().enumerate() {
        for bucket in 0..BUCKETS {
            let cells = delta[phase][bucket];
            let bucket_max = if BUCKET_MAX[bucket] == usize::MAX {
                0
            } else {
                BUCKET_MAX[bucket]
            };
            let _ = writeln!(
                tsv,
                "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                name,
                bucket_max,
                cells[ALLOC_COUNT],
                cells[ALLOC_BYTES],
                cells[REALLOC_COUNT],
                cells[REALLOC_BYTES],
                cells[FREE_COUNT],
                cells[FREE_BYTES]
            );
        }
    }
    fs::write(base.with_extension("tsv"), tsv)?;
    Ok(())
}

static PREVIOUS_REPORT: Mutex<Option<Snapshot>> = Mutex::new(None);

/// Starts the periodic reporter when `OTEL_ALLOC_REPORT_DIR` is set; a no-op
/// otherwise, so an instrumented binary without the variable differs from a
/// normal one only by the counting itself. Cadence:
/// `OTEL_ALLOC_REPORT_SECS` (default 5, minimum 1). Each tick writes
/// `alloc-hist-<seq>` (json+tsv) into the directory.
pub fn start_periodic_reporter() {
    let Some(dir) = std::env::var_os("OTEL_ALLOC_REPORT_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    let interval = std::env::var("OTEL_ALLOC_REPORT_SECS")
        .ok()
        .and_then(|raw| raw.parse::<u64>().ok())
        .filter(|secs| *secs > 0)
        .map_or(Duration::from_secs(5), Duration::from_secs);
    fs::create_dir_all(&dir).ok();
    thread::Builder::new()
        .name("alloc-instrument-reporter".to_owned())
        .spawn(move || {
            let mut seq = 0u64;
            loop {
                thread::sleep(interval);
                seq = seq.saturating_add(1);
                let base = dir.join(format!("alloc-hist-{seq:04}"));
                if let Err(error) = write_report(&base) {
                    // Best effort: a failed report must never take the
                    // measured server down with it; the error lands as a
                    // sidecar file in the report directory instead of stderr.
                    let _ = fs::write(dir.join("report-write-error.txt"), format!("{error}\n"));
                }
            }
        })
        .ok();
}

/// One extra synchronous report at graceful shutdown (same env opt-in; best
/// effort).
pub fn flush_report() {
    if let Some(dir) = std::env::var_os("OTEL_ALLOC_REPORT_DIR") {
        let base = PathBuf::from(dir).join("alloc-hist-final");
        let _ = write_report(&base);
    }
}

/// Zeroes every counter. Single-threaded probe use only: concurrent
/// allocations during a reset are lost, which is acceptable for a binary that
/// owns the whole process.
pub fn reset_for_probe() {
    for phase in &COUNTERS {
        for bucket in phase {
            for cell in bucket {
                cell.store(0, Ordering::Relaxed);
            }
        }
    }
    let mut previous = PREVIOUS_REPORT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *previous = None;
}
