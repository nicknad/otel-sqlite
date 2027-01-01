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
    Attribute, AttributeValue, InstrumentationScope, LogRecord, Resource, Severity, SpanEvent,
    SpanKind, SpanLink, SpanRecord, SpanStatus, StatusCode,
};
use otel_sqlite_core::storage::{BatchOrigin, IngestMessage, LogChunk, SpanChunk};
use otel_sqlite_storage::query::{
    AttributeFilter, LogQuery, LogReader, ReadError, SortOrder, SpanQuery, SpanReader,
};
use otel_sqlite_storage::{FtsMode, SearchStatus, Storage, StorageConfig};

fn origin(service: &str, host: &str) -> BatchOrigin {
    let resource = Resource {
        schema_url: "https://example.test/schemas".to_owned(),
        ..Resource::new(vec![
            ("service.name", service).into(),
            ("host.name", host).into(),
        ])
    };
    BatchOrigin {
        resource: Some(Arc::new(resource)),
        schema_url: Arc::from("https://example.test/schemas"),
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

#[allow(clippy::too_many_arguments)]
fn span_record(
    trace_id: [u8; 16],
    span_id: [u8; 8],
    parent_span_id: [u8; 8],
    name: &str,
    kind: SpanKind,
    start_time_unix_nano: i64,
    end_time_unix_nano: i64,
    status: SpanStatus,
    attributes: Vec<Attribute>,
) -> SpanRecord {
    SpanRecord {
        trace_id,
        span_id,
        parent_span_id,
        name: name.to_owned(),
        kind,
        start_time_unix_nano,
        end_time_unix_nano,
        status,
        attributes,
        scope: Arc::new(InstrumentationScope::new(
            "scope-a".to_owned(),
            "1.0.0".to_owned(),
            Vec::new(),
            String::new(),
        )),
        ..SpanRecord::default()
    }
}

/// Builds a migrated database through the real pipeline: two resources, four
/// log records and four spans, including trace context, events and links.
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
    let mut root = span_record(
        [0xAB; 16],
        [1; 8],
        [0; 8],
        "GET /orders",
        SpanKind::Server,
        1_000,
        5_000,
        SpanStatus {
            message: "boom".to_owned(),
            code: StatusCode::Error,
        },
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
    );
    root.scope = Arc::new(InstrumentationScope::new(
        "scope-a".to_owned(),
        "1.0.0".to_owned(),
        vec![Attribute {
            key: "scope.attr".to_owned(),
            value: AttributeValue::String("v".to_owned()),
        }],
        "https://scope.test".to_owned(),
    ));
    root.events = vec![SpanEvent {
        time_unix_nano: 1_100,
        name: "cache.miss".to_owned(),
        attributes: vec![Attribute {
            key: "layer".to_owned(),
            value: AttributeValue::Int(2),
        }],
        dropped_attributes_count: 0,
    }];
    root.links = vec![SpanLink {
        trace_id: [0x08; 16],
        span_id: [0x06; 8],
        trace_state: "other=1".to_owned(),
        attributes: vec![Attribute {
            key: "rel".to_owned(),
            value: AttributeValue::String("follows".to_owned()),
        }],
        dropped_attributes_count: 0,
        flags: 0,
    }];
    let child = span_record(
        [0xAB; 16],
        [2; 8],
        [1; 8],
        "db.query",
        SpanKind::Client,
        1_500,
        3_000,
        SpanStatus {
            message: String::new(),
            code: StatusCode::Ok,
        },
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
    );
    let gateway_span = span_record(
        [0xCD; 16],
        [3; 8],
        [0; 8],
        "GET /pay",
        SpanKind::Server,
        3_000,
        4_000,
        SpanStatus::default(),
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
    );
    let background = span_record(
        [0; 16],
        [0; 8],
        [0; 8],
        "background",
        SpanKind::Internal,
        4_000,
        4_500,
        SpanStatus::default(),
        vec![],
    );
    sender
        .send(IngestMessage::Traces(SpanChunk {
            origin: origin("checkout", "node-a"),
            records: vec![root, child],
            commit_seq: 0,
        }))
        .unwrap();
    sender
        .send(IngestMessage::Traces(SpanChunk {
            origin: origin("gateway", "node-b"),
            records: vec![gateway_span, background],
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
fn log_span_id_filter_narrows_within_and_across_traces() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("otel-logs.db");
    let (sender, receiver) = unbounded();
    let mut storage = Storage::open(
        receiver,
        StorageConfig {
            sqlite_path: db.clone(),
            insert_batcher: otel_sqlite_core::storage::InsertBatcherConfig::new(
                1_000,
                Duration::from_millis(5),
            ),
            ..StorageConfig::default()
        },
    )
    .unwrap();
    let mut first_span = record(1_000, Severity::Info, "a-first-span", [0xAB; 16], vec![]);
    first_span.span_id = [1; 8];
    let mut second_span = record(2_000, Severity::Info, "b-second-span", [0xAB; 16], vec![]);
    second_span.span_id = [2; 8];
    let mut other_trace = record(3_000, Severity::Info, "c-other-trace", [0xCD; 16], vec![]);
    other_trace.span_id = [1; 8];
    let unattached = record(4_000, Severity::Info, "d-unattached", [0xAB; 16], vec![]);
    sender
        .send(IngestMessage::Logs(LogChunk {
            origin: origin("checkout", "node-a"),
            records: vec![first_span, second_span, other_trace, unattached],
            commit_seq: 0,
        }))
        .unwrap();
    sender.send(IngestMessage::Flush).unwrap();
    drop(sender);
    storage.join().unwrap();

    let reader = LogReader::open(&db).unwrap();
    let bodies = |rows: &[otel_sqlite_storage::query::LogRow]| {
        rows.iter()
            .filter_map(|row| row.body.clone())
            .collect::<Vec<_>>()
    };
    let span_only = reader
        .run(
            &LogQuery::new()
                .order(SortOrder::OldestFirst)
                .span_id([1; 8]),
        )
        .unwrap();
    assert_eq!(bodies(&span_only), vec!["a-first-span", "c-other-trace"]);
    assert_eq!(span_only[0].span_id.as_deref(), Some("0101010101010101"));

    let pinpointed = reader
        .run(&LogQuery::new().trace_id([0xAB; 16]).span_id([1; 8]))
        .unwrap();
    assert_eq!(bodies(&pinpointed), vec!["a-first-span"]);

    let absent = reader.run(&LogQuery::new().span_id([9; 8])).unwrap();
    assert_eq!(absent, [] as [otel_sqlite_storage::query::LogRow; 0]);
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

#[test]
fn spans_pages_are_bounded_ordered_and_offset() {
    let (_dir, db) = populated_db();
    let reader = SpanReader::open(&db).unwrap();
    assert_eq!(reader.path(), db.as_path());

    let newest = reader.run(&SpanQuery::new()).unwrap();
    assert_eq!(newest.len(), 4);
    assert_eq!(
        newest
            .iter()
            .map(|row| row.start_time_unix_nano)
            .collect::<Vec<_>>(),
        vec![4_000, 3_000, 1_500, 1_000]
    );
    assert_eq!(newest[0].name.as_deref(), Some("background"));

    let oldest = reader
        .run(&SpanQuery::new().order(SortOrder::OldestFirst))
        .unwrap();
    assert_eq!(
        oldest
            .iter()
            .map(|row| row.start_time_unix_nano)
            .collect::<Vec<_>>(),
        vec![1_000, 1_500, 3_000, 4_000]
    );

    let page = reader.run(&SpanQuery::new().limit(2).offset(1)).unwrap();
    assert_eq!(
        page.iter()
            .map(|row| row.start_time_unix_nano)
            .collect::<Vec<_>>(),
        vec![3_000, 1_500]
    );
}

#[test]
fn span_filters_compose_and_expose_stored_fields() {
    let (_dir, db) = populated_db();
    let reader = SpanReader::open(&db).unwrap();

    let checkout = reader.run(&SpanQuery::new().service("checkout")).unwrap();
    assert_eq!(checkout.len(), 2);
    assert!(checkout.iter().all(|row| row.service_name == "checkout"));

    let both = reader
        .run(&SpanQuery::new().service("checkout").service("gateway"))
        .unwrap();
    assert_eq!(both.len(), 4);

    let windowed = reader
        .run(&SpanQuery::new().since_ns(2_000).until_ns(4_000))
        .unwrap();
    assert_eq!(windowed.len(), 1);
    assert_eq!(windowed[0].name.as_deref(), Some("GET /pay"));

    let trace = reader
        .run(
            &SpanQuery::new()
                .trace_id([0xAB; 16])
                .order(SortOrder::OldestFirst),
        )
        .unwrap();
    assert_eq!(trace.len(), 2);
    assert_eq!(
        trace
            .iter()
            .map(|row| row.name.as_deref().unwrap())
            .collect::<Vec<_>>(),
        vec!["GET /orders", "db.query"]
    );

    let one = reader.run(&SpanQuery::new().span_id([2; 8])).unwrap();
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].name.as_deref(), Some("db.query"));
    assert_eq!(
        one[0].trace_id.as_deref(),
        Some("abababababababababababababababab")
    );
    assert_eq!(one[0].span_id.as_deref(), Some("0202020202020202"));
    assert_eq!(one[0].parent_span_id.as_deref(), Some("0101010101010101"));

    let named = reader.run(&SpanQuery::new().name("GET /orders")).unwrap();
    assert_eq!(named.len(), 1);
    let root = &named[0];
    assert_eq!(root.kind, 2);
    assert_eq!(root.status_code, 2);
    assert_eq!(root.status_message.as_deref(), Some("boom"));
    assert_eq!(root.start_time_unix_nano, 1_000);
    assert_eq!(root.end_time_unix_nano, 5_000);
    assert_eq!(root.host_name.as_deref(), Some("node-a"));
    assert_eq!(
        root.resource_schema_url.as_deref(),
        Some("https://example.test/schemas")
    );
    assert_eq!(root.scope_name.as_deref(), Some("scope-a"));
    assert_eq!(root.scope_version.as_deref(), Some("1.0.0"));
    assert_eq!(root.scope_schema_url.as_deref(), Some("https://scope.test"));
    assert_eq!(root.scope_attributes["scope.attr"], "v");
    assert_eq!(root.attributes["attempt"], 2);
    assert_eq!(root.attributes["tier"], "gold");
    assert_eq!(root.events[0]["name"], "cache.miss");
    assert_eq!(root.events[0]["attributes"]["layer"], 2);
    assert_eq!(
        root.links[0]["trace_id"],
        "08080808080808080808080808080808"
    );
    assert_eq!(root.links[0]["attributes"]["rel"], "follows");
    assert_eq!(
        root.parent_span_id, None,
        "an all-zero parent is stored as NULL"
    );

    let errors = reader.run(&SpanQuery::new().status_code(2)).unwrap();
    assert_eq!(errors.len(), 1);
    let oks = reader.run(&SpanQuery::new().status_code(1)).unwrap();
    assert_eq!(oks.len(), 1);
    let unset = reader.run(&SpanQuery::new().status_code(0)).unwrap();
    assert_eq!(unset.len(), 2);
    assert_eq!(unset[0].trace_id, None);
    assert_eq!(unset[0].span_id, None);

    let attempt = reader
        .run(&SpanQuery::new().attribute(AttributeFilter::equals("attempt", "2")))
        .unwrap();
    assert_eq!(attempt.len(), 3);
    let tiered = reader
        .run(&SpanQuery::new().attribute(AttributeFilter::exists("tier")))
        .unwrap();
    assert_eq!(tiered.len(), 3);

    let combined = reader
        .run(
            &SpanQuery::new()
                .service("gateway")
                .status_code(0)
                .attribute(AttributeFilter::equals("tier", "gold")),
        )
        .unwrap();
    assert_eq!(combined.len(), 1);
    assert_eq!(combined[0].name.as_deref(), Some("GET /pay"));
}

#[test]
fn span_after_cursor_resumes_in_start_time_order_when_ids_run_backwards() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("otel-logs.db");
    let (sender, receiver) = unbounded();
    let mut storage = Storage::open(
        receiver,
        StorageConfig {
            sqlite_path: db.clone(),
            insert_batcher: otel_sqlite_core::storage::InsertBatcherConfig::new(
                1_000,
                Duration::from_millis(5),
            ),
            ..StorageConfig::default()
        },
    )
    .unwrap();
    let spans = vec![
        span_record(
            [0xAB; 16],
            [1; 8],
            [0; 8],
            "latest",
            SpanKind::Internal,
            3_000,
            3_100,
            SpanStatus::default(),
            vec![],
        ),
        span_record(
            [0xAB; 16],
            [2; 8],
            [0; 8],
            "earliest",
            SpanKind::Internal,
            1_000,
            1_100,
            SpanStatus::default(),
            vec![],
        ),
        span_record(
            [0xAB; 16],
            [3; 8],
            [0; 8],
            "middle",
            SpanKind::Internal,
            2_000,
            2_100,
            SpanStatus::default(),
            vec![],
        ),
    ];
    sender
        .send(IngestMessage::Traces(SpanChunk {
            origin: origin("checkout", "node-a"),
            records: spans,
            commit_seq: 0,
        }))
        .unwrap();
    sender.send(IngestMessage::Flush).unwrap();
    drop(sender);
    storage.join().unwrap();

    let reader = SpanReader::open(&db).unwrap();
    let mut names = Vec::new();
    let mut cursor = None;
    loop {
        let mut query = SpanQuery::new()
            .trace_id([0xAB; 16])
            .order(SortOrder::OldestFirst)
            .limit(1);
        if let Some((start, id)) = cursor {
            query = query.after_cursor(start, id);
        }
        let page = reader.run(&query).unwrap();
        let Some(last) = page.last() else { break };
        cursor = Some((last.start_time_unix_nano, last.id));
        names.extend(page.iter().map(|row| row.name.clone().unwrap()));
    }
    assert_eq!(names, vec!["earliest", "middle", "latest"]);
}

#[test]
fn invalid_span_queries_and_missing_databases_fail_loudly() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("absent.db");
    let error = SpanReader::open(&missing).unwrap_err();
    assert!(matches!(error, ReadError::Open { .. }));
    assert!(
        !missing.exists(),
        "opening read-only must not create a file"
    );

    let (_dir, db) = populated_db();
    let reader = SpanReader::open(&db).unwrap();
    assert!(matches!(
        reader.run(&SpanQuery::new().limit(0)),
        Err(ReadError::Invalid(_))
    ));
    assert!(matches!(
        reader.run(&SpanQuery::new().limit(10_001)),
        Err(ReadError::Invalid(_))
    ));
    assert!(matches!(
        reader.run(&SpanQuery::new().status_code(3)),
        Err(ReadError::Invalid(_))
    ));
    assert!(matches!(
        reader.run(&SpanQuery::new().name("")),
        Err(ReadError::Invalid(_))
    ));
    assert!(matches!(
        reader.run(&SpanQuery::new().attribute(AttributeFilter::exists("a\"b"))),
        Err(ReadError::Invalid(_))
    ));
}

#[test]
fn span_reader_reads_a_live_database_without_writing() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("live.db");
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
    .unwrap();

    let live = span_record(
        [0x11; 16],
        [0x22; 8],
        [0; 8],
        "live-span",
        SpanKind::Server,
        10,
        20,
        SpanStatus::default(),
        vec![],
    );
    sender
        .send(IngestMessage::Traces(SpanChunk {
            origin: origin("checkout", "node-a"),
            records: vec![live],
            commit_seq: 0,
        }))
        .unwrap();
    sender.send(IngestMessage::Flush).unwrap();
    assert!(
        otel_sqlite_test_support::wait_until(Duration::from_secs(5), || {
            storage.stats().records_written == 1
        }),
        "span must reach SQLite before the reader opens"
    );

    let reader = SpanReader::open(&db_path).unwrap();
    let rows = reader.run(&SpanQuery::new().name("live-span")).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].service_name, "checkout");

    drop(sender);
    storage.join().unwrap();
}
