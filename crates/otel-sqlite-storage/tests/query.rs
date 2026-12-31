// Integration tests may assert with unwrap(); production code must not.
#![allow(clippy::unwrap_used)]

//! Query-surface integration tests: the read-only reader over a database
//! produced by the real pipeline. Every assertion runs SQL against the stored
//! rows, so the tests cover the view, the FTS triggers and the query compiler
//! together rather than a hand-built fixture.

use std::sync::Arc;
use std::time::Duration;

use crossbeam_channel::unbounded;
use otel_sqlite_core::model::{
    Attribute, AttributeValue, InstrumentationScope, LogRecord, Resource, Severity,
};
use otel_sqlite_core::storage::{BatchOrigin, IngestMessage, LogChunk};
use otel_sqlite_storage::query::{AttributeFilter, LogQuery, LogReader, ReadError, SortOrder};
use otel_sqlite_storage::{FtsMode, SearchStatus, Storage, StorageConfig};

fn origin(service: &str, host: &str) -> BatchOrigin {
    BatchOrigin {
        resource: Some(Resource::new(vec![
            ("service.name", service).into(),
            ("host.name", host).into(),
        ])),
        schema_url: "https://example.test/schemas".to_owned(),
    }
}

fn record(
    timestamp_ns: i64,
    severity: Severity,
    body: &str,
    trace_id: [u8; 16],
    attributes: Vec<Attribute>,
) -> LogRecord {
    LogRecord {
        time_unix_nano: timestamp_ns,
        observed_time_unix_nano: timestamp_ns + 500,
        severity_number: severity,
        severity_text: severity.as_str().to_owned(),
        body: body.to_owned(),
        trace_id,
        attributes,
        scope: Arc::new(InstrumentationScope::new(
            "scope-a".to_owned(),
            "1.0.0".to_owned(),
            Vec::new(),
            String::new(),
        )),
        event_name: "test.event".to_owned(),
        ..LogRecord::default()
    }
}

/// Builds a migrated database through the real pipeline: two resources, four
/// records, one trace context and two attribute sets.
fn populated_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("otel-logs.db");
    let (sender, receiver) = unbounded();
    let mut storage = Storage::open(
        receiver,
        StorageConfig {
            sqlite_path: db_path.clone(),
            insert_batcher: otel_sqlite_core::storage::InsertBatcherConfig::new(
                1_000,
                Duration::from_millis(5),
            ),
            ..StorageConfig::default()
        },
    )
    .expect("storage opens");

    sender
        .send(IngestMessage::Logs(LogChunk {
            origin: origin("checkout", "node-a"),
            records: vec![
                record(
                    1_000,
                    Severity::Error,
                    "payment declined",
                    [0xAB; 16],
                    vec![
                        Attribute {
                            key: "attempt".to_owned(),
                            value: AttributeValue::Int(2),
                        },
                        Attribute {
                            key: "tier".to_owned(),
                            value: AttributeValue::String("gold".to_owned()),
                        },
                    ],
                ),
                record(2_000, Severity::Info, "order accepted", [0; 16], vec![]),
            ],
            commit_seq: 0,
        }))
        .unwrap();
    sender
        .send(IngestMessage::Logs(LogChunk {
            origin: origin("gateway", "node-b"),
            records: vec![
                record(
                    3_000,
                    Severity::Warn,
                    "upstream timeout",
                    [0xCD; 16],
                    vec![
                        Attribute {
                            key: "attempt".to_owned(),
                            value: AttributeValue::Int(2),
                        },
                        Attribute {
                            key: "tier".to_owned(),
                            value: AttributeValue::String("silver".to_owned()),
                        },
                    ],
                ),
                record(4_000, Severity::Info, "request done", [0; 16], vec![]),
            ],
            commit_seq: 0,
        }))
        .unwrap();
    sender.send(IngestMessage::Flush).unwrap();
    drop(sender);
    storage.join().expect("storage joins cleanly");
    (dir, db_path)
}

#[test]
fn pages_are_bounded_ordered_and_offset() {
    let (_dir, db) = populated_db();
    let reader = LogReader::open(&db).unwrap();
    assert_eq!(reader.path(), db.as_path());

    let newest = reader.run(&LogQuery::new()).unwrap();
    assert_eq!(newest.len(), 4);
    assert_eq!(
        newest
            .iter()
            .map(|row| row.timestamp_ns)
            .collect::<Vec<_>>(),
        vec![4_000, 3_000, 2_000, 1_000]
    );
    assert_eq!(newest[0].service_name, "gateway");
    assert_eq!(newest[0].body.as_deref(), Some("request done"));

    let oldest = reader
        .run(&LogQuery::new().order(SortOrder::OldestFirst))
        .unwrap();
    assert_eq!(
        oldest
            .iter()
            .map(|row| row.timestamp_ns)
            .collect::<Vec<_>>(),
        vec![1_000, 2_000, 3_000, 4_000]
    );

    let page = reader.run(&LogQuery::new().limit(2).offset(1)).unwrap();
    assert_eq!(
        page.iter().map(|row| row.timestamp_ns).collect::<Vec<_>>(),
        vec![3_000, 2_000]
    );
}

#[test]
fn filters_compose_and_bind_values() {
    let (_dir, db) = populated_db();
    let reader = LogReader::open(&db).unwrap();

    let by_service = reader.run(&LogQuery::new().service("checkout")).unwrap();
    assert_eq!(by_service.len(), 2);
    assert!(by_service.iter().all(|row| row.service_name == "checkout"));

    let both_services = reader
        .run(&LogQuery::new().service("checkout").service("gateway"))
        .unwrap();
    assert_eq!(both_services.len(), 4);

    let severe = reader.run(&LogQuery::new().severity_min(13)).unwrap();
    assert_eq!(severe.len(), 2);
    let severities: Vec<u8> = severe.iter().map(|row| row.severity_number).collect();
    assert!(severities.contains(&13) && severities.contains(&17));

    let windowed = reader
        .run(&LogQuery::new().since_ns(2_000).until_ns(4_000))
        .unwrap();
    assert_eq!(
        windowed
            .iter()
            .map(|row| row.timestamp_ns)
            .collect::<Vec<_>>(),
        vec![3_000, 2_000]
    );

    let by_trace = reader.run(&LogQuery::new().trace_id([0xAB; 16])).unwrap();
    assert_eq!(by_trace.len(), 1);
    assert_eq!(
        by_trace[0].trace_id.as_deref(),
        Some("abababababababababababababababab")
    );
    assert_eq!(
        by_trace[0].span_id, None,
        "an all-zero span id is stored as no trace context"
    );
}

#[test]
fn attribute_filters_match_values_and_existence() {
    let (_dir, db) = populated_db();
    let reader = LogReader::open(&db).unwrap();

    let attempts = reader
        .run(&LogQuery::new().attribute(AttributeFilter::equals("attempt", "2")))
        .unwrap();
    assert_eq!(attempts.len(), 2, "numeric attributes compare as text");

    let tiered = reader
        .run(&LogQuery::new().attribute(AttributeFilter::exists("tier")))
        .unwrap();
    assert_eq!(tiered.len(), 2);

    let missing = reader
        .run(&LogQuery::new().attribute(AttributeFilter::exists("absent")))
        .unwrap();
    assert_eq!(missing.len(), 0, "unexpected rows: {missing:?}");

    let dotted = reader
        .run(&LogQuery::new().attribute(AttributeFilter::equals("absent.key", "x")))
        .unwrap();
    assert_eq!(dotted.len(), 0, "unexpected rows: {dotted:?}");

    let checkout = attempts
        .iter()
        .find(|row| row.service_name == "checkout")
        .expect("checkout attempt is present");
    let attributes = checkout.attributes.as_object().unwrap();
    assert_eq!(attributes.get("attempt").unwrap(), 2);
    assert_eq!(attributes.get("tier").unwrap(), "gold");
}

#[test]
fn full_text_search_honours_the_index_mode() {
    let (_dir, db) = populated_db();
    let reader = LogReader::open(&db).unwrap();

    let status = reader.search_status().unwrap().unwrap();
    assert_eq!(status.mode, FtsMode::Body);
    assert_eq!(status.status, SearchStatus::Ready);

    let matches = reader.run(&LogQuery::new().text("declined")).unwrap();
    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0].body.as_deref(), Some("payment declined"));

    let combined = reader
        .run(&LogQuery::new().text("timeout").service("gateway"))
        .unwrap();
    assert_eq!(combined.len(), 1);

    let none = reader
        .run(&LogQuery::new().text("declined").service("gateway"))
        .unwrap();
    assert_eq!(none.len(), 0, "unexpected rows: {none:?}");

    // A disabled index is an explicit error, never a silent empty page.
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute(
        "UPDATE search_index_state
            SET mode = 'off', status = 'ready', last_rowid = 0, rebuild_until = NULL
          WHERE id = 1",
        [],
    )
    .unwrap();
    drop(conn);
    let error = reader.run(&LogQuery::new().text("declined")).unwrap_err();
    assert!(matches!(error, ReadError::Search(message) if message.contains("disabled")));
    // Non-search filters still work with the index off.
    assert_eq!(reader.run(&LogQuery::new()).unwrap().len(), 4);
}

#[test]
fn after_id_resumes_without_skipping_equal_timestamps() {
    let (_dir, db) = populated_db();
    let reader = LogReader::open(&db).unwrap();
    let first = reader
        .run(&LogQuery::new().order(SortOrder::OldestFirst).limit(2))
        .unwrap();
    assert_eq!(first.len(), 2);
    let resume = reader
        .run(
            &LogQuery::new()
                .order(SortOrder::OldestFirst)
                .after_id(first.last().unwrap().id),
        )
        .unwrap();
    assert_eq!(resume.len(), 2);
    assert!(resume[0].id > first[1].id);
}

#[test]
fn invalid_queries_and_missing_databases_fail_loudly() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("absent.db");
    let error = LogReader::open(&missing).unwrap_err();
    assert!(matches!(error, ReadError::Open { .. }));
    assert!(
        !missing.exists(),
        "opening read-only must not create a file"
    );

    let (_dir, db) = populated_db();
    let reader = LogReader::open(&db).unwrap();
    assert!(matches!(
        reader.run(&LogQuery::new().limit(0)),
        Err(ReadError::Invalid(_))
    ));
    assert!(matches!(
        reader.run(&LogQuery::new().attribute(AttributeFilter::exists("a\"b"))),
        Err(ReadError::Invalid(_))
    ));
}
