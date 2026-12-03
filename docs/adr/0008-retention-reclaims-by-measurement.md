# Retention reclaims space by measurement, never by timer

**Status**: accepted.
**Date**: 2026-11-21.
**Supersedes**: the comments that explained the eviction loop inline in
`crates/otel-sqlite-storage/src/maintenance.rs` and `sqlite.rs`.

## Context

`max_db_bytes` is a hard promise to the operator: the database must converge
below the quota. SQLite makes that harder than deleting rows. `DELETE` lands in
the WAL and does not shrink the main file; freed pages go to the freelist and
are reused, not returned to the filesystem; and a full `VACUUM` rewrites the
entire file under an exclusive lock, which on a multi-gigabyte database stalls
ingestion for seconds.

## Decision

**Prefer incremental vacuum, and set it before the first header write.**
`auto_vacuum = INCREMENTAL` frees freelist pages without rewriting the file, so
ingestion stalls for milliseconds. The pragma must be set before the journal
mode switch writes the header, otherwise SQLite persists `auto_vacuum = 0` and
only a converting `VACUUM` can change it later.

**Fold the WAL before measuring, and fold again after deleting.** A size probe
taken while the WAL still holds committed pages under-reports what the main
file will look like, and a `DELETE` that is only in the WAL never decreases the
measured size. Without both folds, the eviction loop deletes batch after batch
while the number it is watching never moves, wiping far more history than the
quota requires. If the checkpoint fails because a reader pins the WAL, reclaimed
bytes are unobservable: stop rather than evict blindly.

**Legacy databases get one converting `VACUUM`, once.** A database created
before `auto_vacuum` existed needs a full rewrite before deletions can shrink
the file; without it the loop would never converge. After that conversion the
incremental path applies.

**Terminate on "nothing left to evict".** When deletion no longer frees space,
the remaining bytes are schema and freelist that cannot be reclaimed; looping
would delete history for no benefit.

**Sweep orphaned dimensions once per pass**, not once per evicted batch. The
sweep is cheaper aggregated, and several rounds in one pass produce the same
orphans.

**Checkpointing follows the measurement, not the clock.** See ADR 0001: a
scheduled checkpoint is skipped only when nothing has committed since the last
attempt *and* that attempt folded cleanly. The interval is a ceiling, not a
promise.

## Considered options

- **Full `VACUUM` per eviction round.** Rejected: an exclusive rewrite of the
  whole file per round is unbounded ingestion loss, and the loop only needs the
  freelist returned.
- **Probe file size without folding the WAL.** Rejected: the number never
  decreases, so the loop over-evicts (measured; this was a real defect).
- **Evict until the quota is met regardless of progress.** Rejected: past the
  reclaimable floor that is an unbounded delete loop.
- **Sweep orphan dimensions per batch.** Rejected: N small sweeps for the same
  result as one.
- **Set `auto_vacuum` after the first write.** Rejected: SQLite ignores it once
  the header exists; the database silently keeps `auto_vacuum = 0`.
