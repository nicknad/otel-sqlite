// Integration tests may assert with unwrap(); production code must not.
#![allow(clippy::unwrap_used)]

//! Upgrade tests: every supported schema version must
//! migrate forward to the current schema through the production `Storage::open`
//! path — with data preserved, the search index backfilled, integrity and
//! foreign keys clean, and the read-side views exposing the current columns.
//!
//! Historical databases are built with the same migration machinery the
//! production writer uses (`migrate_up_to`), then seeded with era-appropriate
//! data, then reopened by `Storage::open` exactly as a real upgrade would.

use std::time::Duration;

use crossbeam_channel::unbounded;
use otel_sqlite_storage::{
    Storage, StorageConfig, StorageError, latest_schema_version, migrate_up_to,
};
use rusqlite::Connection;

/// A database built and stamped at an old schema version, seeded with data
/// valid for that era, ready for `Storage::open` to upgrade.
fn historic_db(path: &std::path::Path, version: &str) {
    let mut conn = Connection::open(path).expect("open db");
    migrate_up_to(&mut conn, version).expect("build historic schema");
    seed(&conn);
    drop(conn);
}

/// Inserts representative logs and (pre-005) metrics using only columns that
/// exist in every historic schema version (000-era; 003 columns are added
/// later). The metric rows exercise migration 005's drop of populated tables.
fn seed(conn: &Connection) {
    conn.execute_batch(
        "INSERT INTO log_resource (id, service_name, host_name, schema_url, attributes_json)
             VALUES ('res-1', 'checkout', 'host-a', NULL, '{}');
         INSERT INTO log_event
             (resource_id, timestamp_ns, observed_timestamp_ns, severity_number,
              severity_text, body, event_name, scope_name, scope_version, attributes_json)
             VALUES ('res-1', 1000, 1500, 17, 'ERROR', 'payment failed', 'order.failed',
                     'scope-a', '1.0.0', '{\"attempt\":2}');
         INSERT INTO log_event
             (resource_id, timestamp_ns, observed_timestamp_ns, severity_number,
              severity_text, body, scope_name, attributes_json)
             VALUES ('res-1', 2000, 2000, 9, 'INFO', 'all good', 'scope-a', '{}');
         INSERT INTO scope (id, resource_id, name, version, schema_url)
             VALUES ('scope-1', 'res-1', 'scope-m', '0.9.9', NULL);
         INSERT INTO metric (id, scope_id, name, description, unit, type, is_monotonic,
                             aggregation_temporality)
             VALUES ('metric-1', 'scope-1', 'requests.total', 'count', '1', 3, 1, 1);
         INSERT INTO metric_series (id, metric_id, attributes_json)
             VALUES ('series-1', 'metric-1', '{}');
         INSERT INTO metric_data_point (series_id, timestamp_ns, start_timestamp_ns,
                                        double_value, int_value)
             VALUES ('series-1', 300, 100, NULL, 42);",
    )
    .expect("seed historic data");
}

/// Reopens the database through the production writer so the full migration
/// path to the current schema runs, then joins cleanly.
fn upgrade_via_storage_open(path: &std::path::Path) {
    let (sender, receiver) = unbounded();
    let mut storage = Storage::open(
        receiver,
        StorageConfig {
            sqlite_path: path.to_path_buf(),
            insert_batcher: otel_sqlite_core::storage::InsertBatcherConfig::new(
                1_000,
                Duration::from_millis(20),
            ),
            ..StorageConfig::default()
        },
    )
    .expect("storage opens over the historic database");
    // The upgrade marks the reduced index rebuilding; keep the writer alive
    // until the bounded background rebuild completes so the assertions below
    // see a fully searchable database.
    assert!(
        otel_sqlite_test_support::wait_until(Duration::from_secs(5), || {
            otel_sqlite_test_support::search_index_ready(path)
        }),
        "background search-index rebuild did not finish"
    );
    drop(sender);
    storage.join().expect("storage joins cleanly");
}

fn scalar(conn: &Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |row| row.get(0)).unwrap()
}

/// Asserts the post-upgrade database: current schema stamp, preserved log
/// data, the metric objects dropped by 005, backfilled search index, clean
/// integrity/foreign keys, and the 003 columns visible on the read-side view.
fn assert_upgraded(path: &std::path::Path) {
    let conn = Connection::open(path).expect("open upgraded db");

    let version: String = conn
        .query_row(
            "SELECT version FROM schema_migrations ORDER BY version DESC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        version,
        latest_schema_version(),
        "upgrade must land on the current schema"
    );

    let applied: Vec<String> = conn
        .prepare("SELECT version FROM schema_migrations ORDER BY version")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(
        applied.windows(2).all(|pair| pair[0] < pair[1]),
        "migration stamps must be applied in order: {applied:?}"
    );

    assert_eq!(scalar(&conn, "SELECT COUNT(*) FROM log_event"), 2);
    assert_eq!(scalar(&conn, "SELECT COUNT(*) FROM resource"), 1);
    assert_eq!(scalar(&conn, "SELECT COUNT(*) FROM span"), 0);
    let body: String = conn
        .query_row("SELECT body FROM log_event WHERE id = 1", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(body, "payment failed");

    // Every metric schema object is gone, with no leftover rows.
    let metric_objects: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE name IN (
                 'scope', 'metric', 'metric_series', 'metric_data_point',
                 'metrics', 'metric_buckets'
             )",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(metric_objects, 0, "005 must drop the metric schema objects");

    // The search index is backfilled and searchable without a rebuild.
    assert_eq!(scalar(&conn, "SELECT COUNT(*) FROM logs_fts"), 2);
    let matches: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM logs_fts WHERE logs_fts MATCH 'payment'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(matches, 1);

    let integrity: String = conn
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
    let fk_violations: i64 = conn
        .prepare("PRAGMA foreign_key_check")
        .unwrap()
        .query_map([], |_| Ok(()))
        .unwrap()
        .count() as i64;
    assert_eq!(fk_violations, 0);

    // 003 columns exist and the read-side view exposes them with defaults.
    let scope_attributes: String = conn
        .query_row(
            "SELECT scope_attributes_json FROM logs WHERE body = 'payment failed'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(scope_attributes, "{}");
}

/// A database stamped at version 000 upgrades to the current schema with its
/// (untouched, pre-trigger) search index fully backfilled.
#[test]
fn database_stamped_000_upgrades_through_current_schema() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("otel-logs.db");
    historic_db(&db, "000");

    // The 000 schema has no incremental FTS triggers yet.
    let conn = Connection::open(&db).unwrap();
    assert_eq!(scalar(&conn, "SELECT COUNT(*) FROM logs_fts"), 0);
    drop(conn);

    upgrade_via_storage_open(&db);
    assert_upgraded(&db);
}

/// A database stamped at version 001 (incremental FTS already installed)
/// upgrades to the current schema.
#[test]
fn database_stamped_001_upgrades_through_current_schema() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("otel-logs.db");
    historic_db(&db, "001");

    // 001 installed the insert triggers, so seeding already indexed the rows.
    let conn = Connection::open(&db).unwrap();
    assert_eq!(scalar(&conn, "SELECT COUNT(*) FROM logs_fts"), 2);
    drop(conn);

    upgrade_via_storage_open(&db);
    assert_upgraded(&db);
}

#[test]
fn database_stamped_002_upgrades_through_current_schema() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("otel-logs.db");
    historic_db(&db, "002");
    upgrade_via_storage_open(&db);
    assert_upgraded(&db);
}

/// A database stamped at version 004 — the last schema carrying metric
/// tables — upgrades by dropping every metric object and keeping the logs.
#[test]
fn database_stamped_004_drops_metrics_and_keeps_logs() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("otel-logs.db");
    historic_db(&db, "004");

    // The 004 snapshot really does carry the metric objects and rows.
    let conn = Connection::open(&db).unwrap();
    assert_eq!(scalar(&conn, "SELECT COUNT(*) FROM metric_data_point"), 1);
    drop(conn);

    upgrade_via_storage_open(&db);
    assert_upgraded(&db);
}

/// A brand-new database is created at the current schema and never contains
/// metric objects.
#[test]
fn fresh_database_has_no_metric_objects() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("otel-logs.db");

    let (sender, receiver) = unbounded();
    let mut storage = Storage::open(
        receiver,
        StorageConfig {
            sqlite_path: db.clone(),
            ..StorageConfig::default()
        },
    )
    .expect("fresh storage opens");
    drop(sender);
    storage.join().expect("storage joins cleanly");

    let conn = Connection::open(&db).unwrap();
    let metric_objects: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE name IN (
                 'scope', 'metric', 'metric_series', 'metric_data_point',
                 'metrics', 'metric_buckets', 'idx_metric_dp_timestamp'
             )",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(metric_objects, 0, "a fresh schema has no metric signal");
    assert_eq!(scalar(&conn, "SELECT COUNT(*) FROM log_event"), 0);
    assert_eq!(scalar(&conn, "SELECT COUNT(*) FROM span"), 0);
    let span_indexes: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE type = 'index' AND name IN (
                 'idx_span_start_time', 'idx_span_resource_start', 'idx_span_trace_start'
             )",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(span_indexes, 3, "baseline must create the trace indexes");

    // The baseline must fold in what 001 and 003 used to add, not just omit
    // metrics: incremental FTS triggers and the log scope columns.
    let fts_triggers: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE type = 'trigger' AND name IN ('logs_fts_ai', 'logs_fts_ad')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(fts_triggers, 2, "baseline must install both FTS triggers");

    let scope_column = |name: &str| -> bool {
        conn.prepare("PRAGMA table_info(log_event)")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(1))
            .unwrap()
            .any(|column| column.unwrap() == name)
    };
    assert!(scope_column("scope_attributes_json"));
    assert!(scope_column("scope_schema_url"));

    let view_columns: Vec<String> = conn
        .prepare("PRAGMA table_info(logs)")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(1))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(
        view_columns
            .iter()
            .any(|column| column == "scope_attributes_json")
    );
    assert!(
        view_columns
            .iter()
            .any(|column| column == "scope_schema_url")
    );

    // The fresh database records that the baseline satisfies the historical
    // ladder, so later binaries see a complete, current stamp.
    let applied: Vec<String> = conn
        .prepare("SELECT version FROM schema_migrations ORDER BY version")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        applied,
        vec!["000", "001", "002", "003", "004", "005", "006", "007"]
    );
    let descriptions: Vec<String> = conn
        .prepare("SELECT DISTINCT description FROM schema_migrations")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        descriptions,
        vec!["Satisfied by squashed logs-and-traces baseline"]
    );
}

/// Reopening a current-schema database is a no-op: the stamp stays current and the
/// data is untouched — upgrades are idempotent for already-current databases.
#[test]
fn current_schema_reopen_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("otel-logs.db");
    historic_db(&db, "003");
    upgrade_via_storage_open(&db);
    upgrade_via_storage_open(&db);
    assert_upgraded(&db);
}

/// A database stamped by a newer binary must be rejected at startup instead of
/// silently downgraded: this binary cannot know what the newer schema means.
#[test]
fn newer_recorded_schema_version_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("otel-logs.db");
    historic_db(&db, "003");

    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "INSERT INTO schema_migrations (version, description) VALUES ('999', 'from the future')",
        [],
    )
    .unwrap();
    drop(conn);

    let (sender, receiver) = unbounded();
    let result = Storage::open(
        receiver,
        StorageConfig {
            sqlite_path: db,
            ..StorageConfig::default()
        },
    );
    let error = result.expect_err("a newer schema stamp must be rejected");
    match error {
        StorageError::StartupFailed { message } => {
            assert!(
                message.contains("999"),
                "message must name the offending version: {message}"
            );
            assert!(
                message.contains(latest_schema_version()),
                "message must name the newest supported version: {message}"
            );
        }
        other => panic!("expected StartupFailed, got {other:?}"),
    }
    drop(sender);
}

/// A capped migration run refuses to go beyond its target version: building a
/// version-000 database must not apply 001-005 even though the SQL is present.
#[test]
fn migrate_up_to_stops_at_the_target_version() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("otel-logs.db");
    historic_db(&db, "000");

    let conn = Connection::open(&db).unwrap();
    let applied: Vec<String> = conn
        .prepare("SELECT version FROM schema_migrations ORDER BY version")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        applied,
        vec!["000"],
        "only the target version may be stamped"
    );
    drop(conn);
}
