use std::path::Path;

use otel_sqlite_core::storage::{CheckpointMode, PruneWindows};
use rusqlite::Connection;

use crate::error::StorageError;

/// What one `PRAGMA wal_checkpoint` attempt achieved.
///
/// SQLite reports `(busy, log, done)` as a result row: `log` is the number of
/// frames in the WAL when the attempt ran, `done` how many of them reached the
/// main database file, and `busy` whether the attempt was blocked — a reader
/// still holds a snapshot, so the WAL could not be reset even when every frame
/// was folded. The pragma reports a blocked attempt in that row instead of
/// failing, which is why `Ok(())` alone never proves the WAL is folded.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CheckpointReport {
    pub busy: i64,
    pub log: i64,
    pub done: i64,
}

impl CheckpointReport {
    /// True when the attempt completed: nothing blocked it and no frame was
    /// left behind in the WAL.
    pub(crate) const fn is_complete(self) -> bool {
        self.busy == 0 && self.done == self.log
    }
}

/// Runs one WAL checkpoint and returns what it achieved.
///
/// `execute_batch` steps a statement once and discards result rows (the trap
/// [`incremental_vacuum`] documents), so the row has to be read with
/// `query_row` here: it is the only evidence of whether the WAL was folded.
pub(crate) fn checkpoint(
    conn: &Connection,
    mode: CheckpointMode,
) -> Result<CheckpointReport, StorageError> {
    let report = conn.query_row(
        &format!("PRAGMA wal_checkpoint({});", mode.as_str()),
        [],
        |row| {
            Ok(CheckpointReport {
                busy: row.get(0)?,
                log: row.get(1)?,
                done: row.get(2)?,
            })
        },
    )?;
    Ok(report)
}

/// Rows deleted per prune transaction. Bounds WAL growth and lock hold time
/// for large retention backlogs; a crash between batches resumes cleanly.
const PRUNE_BATCH_ROWS: usize = 5_000;

/// Refreshes planner statistics for the periodic maintenance tick.
///
/// `PRAGMA optimize` re-runs `ANALYZE` only on tables whose content changed
/// enough for the planner to care, and does nothing otherwise. That matters
/// because this runs on the single writer: a bare `ANALYZE` scans every index
/// (`log_event` plus the contentless FTS shadow tables) and stalls ingestion
/// for as long as the scan takes, on a schedule, forever.
pub(crate) fn optimize(conn: &Connection) -> Result<(), StorageError> {
    conn.execute_batch("PRAGMA optimize;")?;
    Ok(())
}

/// Full `ANALYZE`: every index, unconditionally.
///
/// Deliberately not the periodic tick. Whole-index statistics only go stale in
/// bulk — a prune that removed a large retention backlog, or a completed FTS
/// rebuild — so this is called for those one-shot cases and nowhere else.
pub(crate) fn analyze(conn: &Connection) -> Result<(), StorageError> {
    conn.execute_batch("ANALYZE;")?;
    Ok(())
}

pub(crate) fn vacuum(conn: &Connection) -> Result<(), StorageError> {
    if auto_vacuum_mode(conn)? == INCREMENTAL_AUTO_VACUUM {
        incremental_vacuum(conn)
    } else {
        convert_to_incremental_vacuum(conn)
    }
}

/// `PRAGMA auto_vacuum` value for `INCREMENTAL`.
const INCREMENTAL_AUTO_VACUUM: i64 = 2;

fn auto_vacuum_mode(conn: &Connection) -> Result<i64, StorageError> {
    Ok(conn.query_row("PRAGMA auto_vacuum", [], |row| row.get(0))?)
}

/// One-time conversion for databases created before incremental auto-vacuum
/// was enabled at creation. Until this runs, `incremental_vacuum` reclaims
/// nothing, so quota eviction would delete rows without ever shrinking the
/// file.
fn convert_to_incremental_vacuum(conn: &Connection) -> Result<(), StorageError> {
    tracing::info!("converting database to incremental auto-vacuum (one-time full VACUUM)");
    conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL; VACUUM;")?;
    Ok(())
}

/// Reclaims the whole freelist.
///
/// `PRAGMA incremental_vacuum` emits one zero-column row per page it
/// reclaims, and `Connection::execute_batch` steps a statement exactly once,
/// so the naive form frees a single page per call. Stepping until
/// `SQLITE_DONE` reclaims everything the freelist holds.
fn incremental_vacuum(conn: &Connection) -> Result<(), StorageError> {
    let mut statement = conn.prepare("PRAGMA incremental_vacuum;")?;
    let mut rows = statement.query([])?;
    while rows.next()?.is_some() {}
    Ok(())
}

/// What one prune pass deleted, per table.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PruneReport {
    pub log_events: usize,
    pub spans: usize,
    /// Dimension rows orphaned by the prune and garbage-collected with it.
    pub resources: usize,
}

impl PruneReport {
    pub(crate) const fn total(&self) -> usize {
        self.log_events + self.spans
    }

    pub(crate) const fn dimensions_removed(&self) -> usize {
        self.resources
    }
}

/// Deletes expired log events and spans according to their per-signal
/// retention windows, then garbage-collects the resource rows the deletions
/// orphaned.
///
/// Deletes run in bounded batches (one transaction per batch) so a large
/// retention backlog never holds a single giant transaction open: each batch
/// commits separately and a crash mid-prune resumes cleanly on the next
/// interval. Orphan-dimension cleanup runs once at the end when anything was
/// pruned. A signal whose window is `None` is left untouched.
///
/// The `logs_fts_ad` trigger removes matching search-index rows together with
/// each deleted event, so a prune can never leave stale search hits behind.
///
/// `now_unix_nano` is injected so callers control the cutoff clock.
pub(crate) fn prune(
    conn: &mut Connection,
    windows: PruneWindows,
    now_unix_nano: i64,
) -> Result<PruneReport, StorageError> {
    let mut report = PruneReport::default();
    let batch = PRUNE_BATCH_ROWS as i64;

    if let Some(window) = windows.logs {
        let cutoff = retention_cutoff(now_unix_nano, window);
        loop {
            let tx = conn.transaction()?;
            let deleted = tx.execute(
                "DELETE FROM log_event WHERE id IN (
                    SELECT id FROM log_event WHERE timestamp_ns < ?1 LIMIT ?2
                 )",
                rusqlite::params![cutoff, batch],
            )?;
            tx.commit()?;
            report.log_events += deleted;
            if deleted < PRUNE_BATCH_ROWS {
                break;
            }
        }
    }

    if let Some(window) = windows.spans {
        let cutoff = retention_cutoff(now_unix_nano, window);
        loop {
            let tx = conn.transaction()?;
            let deleted = tx.execute(
                "DELETE FROM span WHERE id IN (
                    SELECT id FROM span WHERE start_time_unix_nano < ?1 LIMIT ?2
                 )",
                rusqlite::params![cutoff, batch],
            )?;
            tx.commit()?;
            report.spans += deleted;
            if deleted < PRUNE_BATCH_ROWS {
                break;
            }
        }
    }

    if report.total() > 0 {
        let tx = conn.transaction()?;
        collect_orphan_dimensions(&tx, &mut report)?;
        tx.commit()?;
    }

    Ok(report)
}

/// `now − window`, saturated instead of panicking on extreme windows.
fn retention_cutoff(now_unix_nano: i64, window: std::time::Duration) -> i64 {
    now_unix_nano.saturating_sub(i64::try_from(window.as_nanos()).unwrap_or(i64::MAX))
}

/// Removes rows that lost their last child to a prune. All probes hit
/// existing indexes (`resource_id` leading columns), keeping the scans cheap
/// even on large dimension tables.
fn collect_orphan_dimensions(
    tx: &rusqlite::Transaction<'_>,
    report: &mut PruneReport,
) -> Result<(), StorageError> {
    report.resources = tx.execute(
        "DELETE FROM resource WHERE NOT EXISTS (
            SELECT 1 FROM log_event WHERE resource_id = resource.id
         ) AND NOT EXISTS (
            SELECT 1 FROM span WHERE resource_id = resource.id
         )",
        [],
    )?;
    Ok(())
}

/// What one size-quota enforcement pass evicted.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QuotaReport {
    pub log_events: usize,
    pub spans: usize,
    /// File size before enforcement (bytes).
    pub bytes_before: u64,
    /// File size after enforcement (bytes).
    pub bytes_after: u64,
}

impl QuotaReport {
    pub(crate) const fn total(&self) -> usize {
        self.log_events + self.spans
    }
}

/// Maximum eviction rounds per enforcement call. Each round deletes one
/// bounded batch of log events plus orphan dimensions; the cap bounds how long
/// one insert batch can stall behind quota enforcement.
const MAX_QUOTA_ROUNDS: usize = 8;

/// Enforces `quota_bytes` on the database file at `db_path`: while the file
/// exceeds the quota, evicts the oldest rows first (size-based retention —
///
/// newest telemetry survives) in bounded batches, then reclaims freelist
/// pages. Stops early once under quota or when nothing remains to evict.
///
/// Crash-safe: every batch commits separately, so a crash mid-enforcement
/// resumes cleanly on the next insert.
pub(crate) fn enforce_size_quota(
    conn: &mut Connection,
    db_path: &Path,
    quota_bytes: u64,
) -> Result<QuotaReport, StorageError> {
    let mut report = QuotaReport {
        bytes_before: database_bytes(db_path),
        ..Default::default()
    };
    if !try_checkpoint_truncate(conn) {
        report.bytes_after = database_bytes(db_path);
        return Ok(report);
    }
    if auto_vacuum_mode(conn)? != INCREMENTAL_AUTO_VACUUM {
        convert_to_incremental_vacuum(conn)?;
    }
    for _ in 0..MAX_QUOTA_ROUNDS {
        if file_size(db_path) <= quota_bytes {
            break;
        }
        let (log_events, spans) = prune_oldest_batch(conn)?;
        report.log_events += log_events;
        report.spans += spans;
        if log_events + spans == 0 {
            break;
        }
        if !try_checkpoint_truncate(conn) {
            break;
        }
        incremental_vacuum(conn)?;
        if !try_checkpoint_truncate(conn) {
            break;
        }
    }
    if report.total() > 0 {
        let tx = conn.transaction()?;
        let mut sweep = PruneReport::default();
        collect_orphan_dimensions(&tx, &mut sweep)?;
        tx.commit()?;
    }
    report.bytes_after = database_bytes(db_path);
    Ok(report)
}

/// Best-effort `wal_checkpoint(TRUNCATE)`; `true` only when the attempt
/// completed and every frame is in the main file.
///
/// A blocked attempt (a reader holding a snapshot) reports success in its
/// result row, so `Ok` alone would let the eviction loop delete another batch
/// behind a WAL that never shrank.
fn try_checkpoint_truncate(conn: &Connection) -> bool {
    match checkpoint(conn, CheckpointMode::Truncate) {
        Ok(report) if report.is_complete() => true,
        Ok(report) => {
            ::metrics::counter!("storage_quota_enforcement_deferred_total").increment(1);
            tracing::warn!(
                busy = report.busy,
                log_frames = report.log,
                folded_frames = report.done,
                "size quota: checkpoint blocked; stopping eviction early"
            );
            false
        }
        Err(error) => {
            tracing::warn!(
                %error,
                "size quota: wal checkpoint failed; stopping eviction early"
            );
            false
        }
    }
}

/// Best-effort file size; missing/unreadable counts as zero so enforcement
/// degrades to a no-op instead of failing the insert it guards.
pub(crate) fn file_size(path: &Path) -> u64 {
    std::fs::metadata(path).map_or(0, |metadata| metadata.len())
}

/// On-disk bytes used by the database: main file plus WAL. The quota is a
/// disk budget, so the WAL must count; it is bounded by
/// `journal_size_limit` but can still hold megabytes between checkpoints.
pub(crate) fn database_bytes(db_path: &Path) -> u64 {
    file_size(db_path).saturating_add(file_size(&crate::permissions::sidecar_path(
        db_path, "-wal",
    )))
}

/// Maximum ids bound into one `DELETE ... IN (...)` statement. Keeps the
/// placeholder count well below SQLite's variable limit.
const DELETE_ID_CHUNK: usize = 500;

/// Deletes one bounded batch of the oldest rows across both signals, ordered
/// by each row's time column (`timestamp_ns` for logs,
/// `start_time_unix_nano` for spans). Returns `(log_events, spans)` deleted by
/// this batch.
fn prune_oldest_batch(conn: &mut Connection) -> Result<(usize, usize), StorageError> {
    let batch = PRUNE_BATCH_ROWS as i64;
    let tx = conn.transaction()?;
    let mut log_ids = Vec::new();
    let mut span_ids = Vec::new();
    {
        let mut statement = tx.prepare(
            "SELECT id, is_span FROM (
                SELECT id, timestamp_ns AS ts, 0 AS is_span FROM log_event
                UNION ALL
                SELECT id, start_time_unix_nano AS ts, 1 AS is_span FROM span
             ) ORDER BY ts ASC, is_span ASC, id ASC LIMIT ?1",
        )?;
        let mut rows = statement.query([batch])?;
        while let Some(row) = rows.next()? {
            let id: i64 = row.get(0)?;
            let is_span: i64 = row.get(1)?;
            if is_span == 0 {
                log_ids.push(id);
            } else {
                span_ids.push(id);
            }
        }
    }
    let log_events = delete_ids(&tx, "log_event", &log_ids)?;
    let spans = delete_ids(&tx, "span", &span_ids)?;
    tx.commit()?;
    Ok((log_events, spans))
}

fn delete_ids(
    tx: &rusqlite::Transaction<'_>,
    table: &str,
    ids: &[i64],
) -> Result<usize, StorageError> {
    let mut deleted = 0;
    for chunk in ids.chunks(DELETE_ID_CHUNK) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        let sql = format!("DELETE FROM {table} WHERE id IN ({placeholders})");
        deleted += tx.execute(&sql, rusqlite::params_from_iter(chunk.iter().copied()))?;
    }
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use otel_sqlite_core::storage::SyncMode;
    use std::time::Duration;

    /// Seeds 6000 log events for quota tests.
    fn seed_logs(conn: &mut Connection, resource_id: &str, count: i64) {
        conn.execute(
            "INSERT INTO resource (id, service_name) VALUES (?1, 'svc')",
            [resource_id],
        )
        .expect("insert resource");
        {
            let tx = conn.transaction().expect("transaction");
            for i in 0..count {
                tx.execute(
                    "INSERT INTO log_event (
                        resource_id, timestamp_ns, observed_timestamp_ns, severity_number, body
                     ) VALUES (?1, ?2, ?2, 9, ?3)",
                    rusqlite::params![resource_id, i, format!("body-{i}")],
                )
                .expect("insert log");
            }
            tx.commit().expect("commit");
        }
    }

    fn remaining_logs(conn: &Connection) -> i64 {
        conn.query_row("SELECT COUNT(*) FROM log_event", [], |row| row.get(0))
            .expect("count")
    }

    fn remaining_spans(conn: &Connection) -> i64 {
        conn.query_row("SELECT COUNT(*) FROM span", [], |row| row.get(0))
            .expect("count")
    }

    fn seed_span(conn: &mut Connection, resource_id: &str, name: &str, start_time_unix_nano: i64) {
        conn.execute(
            "INSERT OR IGNORE INTO resource (id, service_name) VALUES (?1, 'svc')",
            [resource_id],
        )
        .expect("insert resource");
        conn.execute(
            "INSERT INTO span (resource_id, name, start_time_unix_nano, end_time_unix_nano)
             VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![
                resource_id,
                name,
                start_time_unix_nano,
                start_time_unix_nano + 1_000
            ],
        )
        .expect("insert span");
    }

    const SECOND_NS: i64 = 1_000_000_000;

    #[test]
    fn prune_uses_distinct_per_signal_windows() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let path = dir.path().join("prune.db");
        let mut conn = crate::sqlite::open(&path, SyncMode::default()).expect("open");
        crate::migration::migrate(&mut conn).expect("migrate");
        let now = 1_000_000 * SECOND_NS;

        conn.execute(
            "INSERT INTO resource (id, service_name) VALUES ('r', 'svc')",
            [],
        )
        .expect("seed resource");
        conn.execute(
            "INSERT INTO log_event (
                resource_id, timestamp_ns, observed_timestamp_ns, severity_number, body
             ) VALUES (?1, ?2, ?2, 9, 'old-log')",
            rusqlite::params!["r", now - 200 * SECOND_NS],
        )
        .expect("insert old log");
        conn.execute(
            "INSERT INTO log_event (
                resource_id, timestamp_ns, observed_timestamp_ns, severity_number, body
             ) VALUES (?1, ?2, ?2, 9, 'fresh-log')",
            rusqlite::params!["r", now - 50 * SECOND_NS],
        )
        .expect("insert fresh log");
        seed_span(&mut conn, "r", "old-span", now - 20 * SECOND_NS);
        seed_span(&mut conn, "r", "fresh-span", now - 5 * SECOND_NS);

        let report = prune(
            &mut conn,
            PruneWindows::new(
                Some(Duration::from_secs(100)),
                Some(Duration::from_secs(10)),
            ),
            now,
        )
        .expect("prune");
        assert_eq!(report.log_events, 1);
        assert_eq!(report.spans, 1);
        assert_eq!(remaining_logs(&conn), 1);
        assert_eq!(remaining_spans(&conn), 1);
        let surviving_log: String = conn
            .query_row("SELECT body FROM log_event", [], |row| row.get(0))
            .expect("surviving log");
        assert_eq!(surviving_log, "fresh-log");
        let surviving_span: String = conn
            .query_row("SELECT name FROM span", [], |row| row.get(0))
            .expect("surviving span");
        assert_eq!(surviving_span, "fresh-span");
    }

    #[test]
    fn prune_disabled_signal_is_left_untouched() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let path = dir.path().join("prune-off.db");
        let mut conn = crate::sqlite::open(&path, SyncMode::default()).expect("open");
        crate::migration::migrate(&mut conn).expect("migrate");
        let now = 1_000_000 * SECOND_NS;

        seed_logs(&mut conn, "r", 1);
        seed_span(&mut conn, "r", "ancient-span", 1);

        let report = prune(
            &mut conn,
            PruneWindows::new(None, Some(Duration::from_secs(1))),
            now,
        )
        .expect("prune");
        assert_eq!(report.log_events, 0);
        assert_eq!(report.spans, 1);
        assert_eq!(remaining_logs(&conn), 1, "disabled logs window keeps logs");
        assert_eq!(remaining_spans(&conn), 0);
    }

    #[test]
    fn shared_resource_survives_until_both_signal_references_are_pruned() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let path = dir.path().join("shared-resource.db");
        let mut conn = crate::sqlite::open(&path, SyncMode::default()).expect("open");
        crate::migration::migrate(&mut conn).expect("migrate");
        let now = 1_000_000 * SECOND_NS;

        conn.execute(
            "INSERT INTO resource (id, service_name) VALUES ('shared', 'shared-svc'),
                    ('logs-only', 'logs-svc')",
            [],
        )
        .expect("seed resources");
        for resource in ["shared", "logs-only"] {
            conn.execute(
                "INSERT INTO log_event (
                    resource_id, timestamp_ns, observed_timestamp_ns, severity_number, body
                 ) VALUES (?1, 1, 1, 9, 'old')",
                [resource],
            )
            .expect("insert old log");
        }
        seed_span(&mut conn, "shared", "fresh-span", now - SECOND_NS);

        let first = prune(
            &mut conn,
            PruneWindows::new(Some(Duration::from_secs(1)), None),
            now,
        )
        .expect("prune logs");
        assert_eq!(first.log_events, 2);
        assert_eq!(first.resources, 1, "only the log-only resource is orphaned");
        let resources: Vec<String> = conn
            .prepare("SELECT id FROM resource ORDER BY id")
            .expect("prepare")
            .query_map([], |row| row.get(0))
            .expect("query")
            .collect::<Result<_, _>>()
            .expect("collect");
        assert_eq!(resources, vec!["shared"]);

        let second = prune(
            &mut conn,
            PruneWindows::new(None, Some(Duration::from_secs(1))),
            now + 10 * SECOND_NS,
        )
        .expect("prune spans");
        assert_eq!(second.spans, 1);
        assert_eq!(second.resources, 1, "the span's resource is now orphaned");
        let remaining_resources: i64 = conn
            .query_row("SELECT COUNT(*) FROM resource", [], |row| row.get(0))
            .expect("count resources");
        assert_eq!(remaining_resources, 0);
    }

    /// Quota eviction must pick the oldest rows across *both* signal tables by
    /// their time columns, leave the newest telemetry behind, and stop once the
    /// file fits.
    #[test]
    fn quota_eviction_interleaves_logs_and_spans_by_time() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let path = dir.path().join("quota-mixed.db");
        let mut conn = crate::sqlite::open(&path, SyncMode::default()).expect("open");
        crate::migration::migrate(&mut conn).expect("migrate");
        conn.execute(
            "INSERT INTO resource (id, service_name) VALUES ('r', 'svc')",
            [],
        )
        .expect("seed resource");
        {
            let tx = conn.transaction().expect("transaction");
            for i in 0..3_000i64 {
                tx.execute(
                    "INSERT INTO log_event (
                        resource_id, timestamp_ns, observed_timestamp_ns, severity_number, body
                     ) VALUES ('r', ?1, ?1, 9, ?2)",
                    rusqlite::params![i * 2, format!("log-{i}")],
                )
                .expect("insert log");
                tx.execute(
                    "INSERT INTO span (
                        resource_id, name, start_time_unix_nano, end_time_unix_nano
                     ) VALUES ('r', ?1, ?2, ?2)",
                    rusqlite::params![format!("span-{i}"), i * 2 + 1],
                )
                .expect("insert span");
            }
            tx.commit().expect("commit");
        }
        checkpoint(&conn, CheckpointMode::Truncate).expect("checkpoint");
        let size = file_size(&path);
        let quota = size.saturating_sub(16 * 1024);

        let report = enforce_size_quota(&mut conn, &path, quota).expect("enforce quota");

        assert!(
            report.total() > 0,
            "over-budget database must evict rows across both signals"
        );
        assert!(
            remaining_logs(&conn) > 0 && remaining_spans(&conn) > 0,
            "eviction must keep the newest rows of both signals and stop at budget"
        );
        let oldest_log: i64 = conn
            .query_row("SELECT MIN(timestamp_ns) FROM log_event", [], |row| {
                row.get(0)
            })
            .expect("min log time");
        let oldest_span: i64 = conn
            .query_row("SELECT MIN(start_time_unix_nano) FROM span", [], |row| {
                row.get(0)
            })
            .expect("min span time");
        assert!(
            oldest_log >= 5_000,
            "oldest log survived eviction: {oldest_log}"
        );
        assert!(
            oldest_span >= 5_000,
            "oldest span survived eviction: {oldest_span}"
        );
        assert!(
            report.bytes_after < report.bytes_before,
            "quota enforcement must reclaim file space"
        );
    }

    /// Regression guard for the quota loop: `DELETE` alone never shrinks the
    /// file, so eviction must reclaim pages between rounds and stop as soon
    /// as the file fits the budget instead of wiping every row.
    #[test]
    fn quota_eviction_reclaims_pages_and_stops_at_the_budget() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let path = dir.path().join("quota.db");
        let mut conn = crate::sqlite::open(&path, SyncMode::default()).expect("open");
        crate::migration::migrate(&mut conn).expect("migrate");
        seed_logs(&mut conn, "r", 6_000);
        checkpoint(&conn, CheckpointMode::Truncate).expect("checkpoint");
        let size = file_size(&path);
        let quota = size.saturating_sub(16 * 1024);

        let report = enforce_size_quota(&mut conn, &path, quota).expect("enforce quota");

        assert!(
            report.log_events > 0,
            "over-budget database must evict rows"
        );
        assert!(
            remaining_logs(&conn) > 0,
            "eviction must stop once the file fits the quota, not wipe the table"
        );
        assert!(
            report.bytes_after < report.bytes_before,
            "quota enforcement must actually reclaim file space"
        );
    }

    /// Databases created before incremental auto-vacuum was enabled need a
    /// one-time converting VACUUM: without it `incremental_vacuum` is a no-op
    /// and the eviction loop would delete rows while never fitting.
    #[test]
    fn quota_eviction_converts_legacy_databases_before_deleting() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let path = dir.path().join("legacy.db");
        let mut conn = Connection::open(&path).expect("open legacy db");
        crate::migration::migrate(&mut conn).expect("migrate");
        seed_logs(&mut conn, "r", 6_000);
        let size = file_size(&path);
        assert_eq!(
            auto_vacuum_mode(&conn).expect("read auto_vacuum"),
            0,
            "legacy default has no auto-vacuum"
        );
        let quota = size / 2;

        let report = enforce_size_quota(&mut conn, &path, quota).expect("enforce quota");

        assert_eq!(
            auto_vacuum_mode(&conn).expect("read auto_vacuum"),
            INCREMENTAL_AUTO_VACUUM,
            "quota enforcement must convert the database once"
        );
        assert!(
            report.log_events > 0,
            "over-budget database must evict rows"
        );
        assert!(
            remaining_logs(&conn) > 0,
            "eviction must stop once the file fits the quota, not wipe the table"
        );
    }

    /// A checkpoint blocked by a reader reports `busy` in its result row
    /// instead of failing, and leaves the WAL in place.
    ///
    /// The size-quota loop reads this report to decide whether the WAL is
    /// folded; treating `Ok` as "folded" would evict rows behind sidecar
    /// bytes that never shrank.
    #[test]
    fn blocked_checkpoint_reports_busy_and_does_not_claim_the_wal_is_folded() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let path = dir.path().join("blocked.db");
        let mut conn = crate::sqlite::open(&path, SyncMode::default()).expect("open");
        crate::migration::migrate(&mut conn).expect("migrate");
        // Keep frames in the WAL: the default autocheckpoint would fold them at
        // commit and leave nothing for the blocked checkpoint to be blocked by.
        conn.pragma_update(None, "wal_autocheckpoint", 0)
            .expect("disable autocheckpoint");
        seed_logs(&mut conn, "r", 200);
        conn.busy_timeout(std::time::Duration::from_millis(50))
            .expect("short busy timeout");

        let wal = crate::permissions::sidecar_path(&path, "-wal");

        let reader = Connection::open(&path).expect("reader");
        reader
            .execute_batch("BEGIN; SELECT COUNT(*) FROM log_event;")
            .expect("hold a read snapshot");

        let blocked = checkpoint(&conn, CheckpointMode::Truncate)
            .expect("a blocked checkpoint reports busy instead of failing");
        assert_eq!(blocked.busy, 1, "the blocked attempt must be visible");
        assert!(
            !blocked.is_complete(),
            "a blocked checkpoint must not claim the WAL is folded"
        );
        assert!(
            file_size(&wal) > 0,
            "the WAL stays on disk while a reader holds it"
        );

        reader.execute_batch("ROLLBACK;").expect("release snapshot");
        let folded =
            checkpoint(&conn, CheckpointMode::Truncate).expect("checkpoint after the reader left");
        assert!(
            folded.is_complete(),
            "with the reader gone the checkpoint completes: {folded:?}"
        );
        assert_eq!(
            file_size(&wal),
            0,
            "a completed TRUNCATE checkpoint empties the WAL"
        );
    }

    /// Quota enforcement stops when the WAL cannot be folded: a reader pinning
    /// it means any deletion would be invisible to the file size, and the loop
    /// would evict far more history than the budget requires.
    #[test]
    fn quota_eviction_stops_when_the_checkpoint_is_blocked() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let path = dir.path().join("blocked_quota.db");
        let mut conn = crate::sqlite::open(&path, SyncMode::default()).expect("open");
        crate::migration::migrate(&mut conn).expect("migrate");
        // Leave the seeded rows in the WAL so the first fold attempt is the
        // one a reader blocks.
        conn.pragma_update(None, "wal_autocheckpoint", 0)
            .expect("disable autocheckpoint");
        seed_logs(&mut conn, "r", 6_000);
        conn.busy_timeout(std::time::Duration::from_millis(50))
            .expect("short busy timeout");
        let quota = file_size(&path);

        let reader = Connection::open(&path).expect("reader");
        reader
            .execute_batch("BEGIN; SELECT COUNT(*) FROM log_event;")
            .expect("hold a read snapshot");

        let report = enforce_size_quota(&mut conn, &path, quota).expect("enforce quota");

        assert_eq!(
            report.log_events, 0,
            "a blocked fold must stop eviction before deleting anything"
        );
        assert_eq!(
            remaining_logs(&conn),
            6_000,
            "no history may be evicted behind an unfolded WAL"
        );

        reader.execute_batch("ROLLBACK;").expect("release snapshot");
    }

    /// The periodic tick must not scan every index. `PRAGMA optimize` leaves
    /// statistics behind on the first run and then becomes a no-op, so it can
    /// run on the single writer without a stop-the-world `ANALYZE`.
    #[test]
    fn optimize_refreshes_statistics_without_a_full_scan() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let path = dir.path().join("optimize.db");
        let mut conn = crate::sqlite::open(&path, SyncMode::default()).expect("open");
        crate::migration::migrate(&mut conn).expect("migrate");
        seed_logs(&mut conn, "r", 500);

        optimize(&conn).expect("optimize");

        let statistics: i64 = conn
            .query_row("SELECT COUNT(*) FROM sqlite_stat1", [], |row| row.get(0))
            .expect("read sqlite_stat1");
        assert!(
            statistics > 0,
            "the first optimize must leave planner statistics behind"
        );

        // Statistics are current now: a second pass over unchanged content is
        // allowed to do nothing, and must not fail either way.
        optimize(&conn).expect("optimize again");
        let again: i64 = conn
            .query_row("SELECT COUNT(*) FROM sqlite_stat1", [], |row| row.get(0))
            .expect("read sqlite_stat1");
        assert_eq!(
            again, statistics,
            "a no-op optimize must not add statistics rows"
        );
    }
}
