// Integration tests may assert with unwrap(); production code must not.
#![allow(clippy::unwrap_used)]

//! End-to-end tests for the `spans` and `trace` subcommands: the real binary
//! against a database produced by the real pipeline. They pin the operator
//! contract — output shapes, filters, ordering, exit codes and read-only
//! behavior — while `query` remains logs-only.

use std::process::{Command, Output};
use std::sync::Arc;
use std::time::Duration;

use crossbeam_channel::unbounded;
use otel_sqlite_core::model::{
    Attribute, AttributeValue, InstrumentationScope, LogRecord, Resource, Severity, SpanEvent,
    SpanKind, SpanRecord, SpanStatus, StatusCode,
};
use otel_sqlite_core::storage::{BatchOrigin, IngestMessage, LogChunk, SpanChunk};
use otel_sqlite_storage::{Storage, StorageConfig};

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_otel-sqlite")
}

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

#[allow(clippy::too_many_arguments)]
fn span(
    trace_id: [u8; 16],
    span_id: [u8; 8],
    parent_span_id: [u8; 8],
    name: &str,
    kind: SpanKind,
    start: i64,
    end: i64,
    status: SpanStatus,
    attributes: Vec<Attribute>,
) -> SpanRecord {
    SpanRecord {
        trace_id,
        span_id,
        parent_span_id,
        name: name.to_owned(),
        kind,
        start_time_unix_nano: start,
        end_time_unix_nano: end,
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

fn populated_db() -> (tempfile::TempDir, std::path::PathBuf) {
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
    sender
        .send(IngestMessage::Logs(LogChunk {
            origin: origin("checkout", "node-a"),
            records: vec![LogRecord {
                time_unix_nano: 2_000,
                observed_time_unix_nano: 2_000,
                severity_number: Severity::Info,
                body: "order accepted".to_owned(),
                ..LogRecord::default()
            }],
            commit_seq: 0,
        }))
        .unwrap();
    let mut root = span(
        [0x11; 16],
        [0x01; 8],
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
                key: "http.status".to_owned(),
                value: AttributeValue::Int(500),
            },
            Attribute {
                key: "tier".to_owned(),
                value: AttributeValue::String("gold".to_owned()),
            },
        ],
    );
    root.events = vec![SpanEvent {
        time_unix_nano: 1_100,
        name: "cache.miss".to_owned(),
        attributes: vec![Attribute {
            key: "layer".to_owned(),
            value: AttributeValue::Int(2),
        }],
        dropped_attributes_count: 0,
    }];
    let child = span(
        [0x11; 16],
        [0x02; 8],
        [0x01; 8],
        "db.query",
        SpanKind::Client,
        1_500,
        3_000,
        SpanStatus {
            message: String::new(),
            code: StatusCode::Ok,
        },
        vec![Attribute {
            key: "http.status".to_owned(),
            value: AttributeValue::Int(200),
        }],
    );
    let gateway = span(
        [0x22; 16],
        [0x03; 8],
        [0; 8],
        "GET /pay",
        SpanKind::Server,
        3_000,
        4_000,
        SpanStatus::default(),
        vec![Attribute {
            key: "http.status".to_owned(),
            value: AttributeValue::Int(500),
        }],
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
            records: vec![gateway],
            commit_seq: 0,
        }))
        .unwrap();
    sender.send(IngestMessage::Flush).unwrap();
    drop(sender);
    storage.join().unwrap();
    (dir, db)
}

fn run(args: &[&str]) -> Output {
    Command::new(bin())
        .args(args)
        .output()
        .expect("the built binary runs")
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn spans_ndjson_and_json_expose_filtered_rows_and_events() {
    let (_dir, db) = populated_db();
    let output = run(&[
        "spans",
        "--db",
        db.to_str().unwrap(),
        "--format",
        "ndjson",
        "--limit",
        "2",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 2, "one line per span");
    let first: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(first["start_time_unix_nano"], 3_000);
    assert_eq!(first["end_time_unix_nano"], 4_000);
    assert_eq!(first["name"], "GET /pay");
    assert_eq!(first["service_name"], "gateway");
    assert_eq!(first["trace_id"], "22222222222222222222222222222222");
    assert_eq!(first["span_id"], "0303030303030303");
    assert_eq!(first["parent_span_id"], serde_json::Value::Null);
    assert_eq!(first["status_code"], 0);
    assert_eq!(first["kind"], 2);
    assert_eq!(first["attributes"]["http.status"], 500);
    assert_eq!(first["start_time"], "1970-01-01T00:00:00.000003Z");
    assert_eq!(first["end_time"], "1970-01-01T00:00:00.000004Z");

    let output = run(&[
        "spans",
        "--db",
        db.to_str().unwrap(),
        "--service",
        "checkout",
        "--status",
        "error",
        "--attr",
        "tier=gold",
        "--format",
        "json",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let rows: serde_json::Value = serde_json::from_str(&stdout(&output)).unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["name"], "GET /orders");
    assert_eq!(rows[0]["span_id"], "0101010101010101");
    assert_eq!(rows[0]["status_message"], "boom");
    assert_eq!(rows[0]["events"][0]["name"], "cache.miss");
    assert_eq!(rows[0]["events"][0]["attributes"]["layer"], 2);
    assert_eq!(rows[0]["links"], serde_json::Value::Array(vec![]));
    assert_eq!(rows[0]["scope_name"], "scope-a");
    assert_eq!(rows[0]["scope_version"], "1.0.0");
    assert_eq!(rows[0]["host_name"], "node-a");
    assert_eq!(
        rows[0]["resource_schema_url"],
        "https://example.test/schemas"
    );
}

#[test]
fn spans_table_and_filters_cover_time_name_ids_status_and_attr() {
    let (_dir, db) = populated_db();
    let output = run(&[
        "spans",
        "--db",
        db.to_str().unwrap(),
        "--since",
        "1970-01-01T00:00:00.000001Z",
        "--until",
        "1970-01-01T00:00:00.000003Z",
        "--order",
        "asc",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.starts_with("TIME (UTC)"), "unexpected table: {text}");
    assert_eq!(text.lines().count(), 3, "header plus two spans");
    assert!(text.contains("GET /orders"));
    assert!(text.contains("db.query"));
    assert!(!text.contains("GET /pay"));

    let output = run(&[
        "spans",
        "--db",
        db.to_str().unwrap(),
        "--span-id",
        "0202020202020202",
        "--name",
        "db.query",
        "--status",
        "1",
        "--format",
        "json",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let rows: serde_json::Value = serde_json::from_str(&stdout(&output)).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 1);
    assert_eq!(rows[0]["parent_span_id"], "0101010101010101");

    let output = run(&[
        "spans",
        "--db",
        db.to_str().unwrap(),
        "--trace-id",
        "11111111111111111111111111111111",
        "--offset",
        "1",
        "--limit",
        "1",
        "--order",
        "asc",
        "--format",
        "json",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let rows: serde_json::Value = serde_json::from_str(&stdout(&output)).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 1);
    assert_eq!(rows[0]["name"], "db.query");

    let output = run(&[
        "spans",
        "--db",
        db.to_str().unwrap(),
        "--attr",
        "tier",
        "--format",
        "json",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let rows: serde_json::Value = serde_json::from_str(&stdout(&output)).unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 1);
    assert_eq!(rows[0]["name"], "GET /orders");
}

#[test]
fn trace_lists_one_trace_chronologically_in_table_and_json() {
    let (_dir, db) = populated_db();
    let trace_id = "11111111111111111111111111111111";
    let output = run(&["trace", trace_id, "--db", db.to_str().unwrap()]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.starts_with("TIME (UTC)"), "unexpected table: {text}");
    assert_eq!(text.lines().count(), 3, "header plus two spans");
    let root_at = text.find("GET /orders").unwrap();
    let child_at = text.find("db.query").unwrap();
    assert!(root_at < child_at, "trace must be chronological: {text}");
    assert!(text.contains("0101010101010101"));
    assert!(text.contains("0202020202020202"));
    assert!(text.contains("error"));
    assert!(text.contains("ok"));
    assert!(text.contains("4.00us"));

    let output = run(&[
        "trace",
        trace_id,
        "--db",
        db.to_str().unwrap(),
        "--format",
        "json",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let rows: serde_json::Value = serde_json::from_str(&stdout(&output)).unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["name"], "GET /orders");
    assert_eq!(rows[1]["name"], "db.query");
    assert_eq!(rows[1]["parent_span_id"], "0101010101010101");
    assert_eq!(rows[1]["end_time"], "1970-01-01T00:00:00.000003Z");

    let output = run(&[
        "trace",
        "99999999999999999999999999999999",
        "--db",
        db.to_str().unwrap(),
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    assert!(stdout(&output).contains("no matching spans"));

    let output = run(&[
        "trace",
        "99999999999999999999999999999999",
        "--db",
        db.to_str().unwrap(),
        "--format",
        "json",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    assert_eq!(stdout(&output).trim(), "[]");
}

#[test]
fn trace_spanning_multiple_pages_emits_every_span_once() {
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
    let records = (0..10_001)
        .map(|i| {
            let start = ((10_001 - i) * 1_000) as i64;
            let mut span_id = [0u8; 8];
            span_id[6..].copy_from_slice(&(i as u16).to_be_bytes());
            span(
                [0x11; 16],
                span_id,
                [0; 8],
                &format!("span-{i}"),
                SpanKind::Internal,
                start,
                start + 1,
                SpanStatus::default(),
                vec![],
            )
        })
        .collect();
    sender
        .send(IngestMessage::Traces(SpanChunk {
            origin: origin("checkout", "node-a"),
            records,
            commit_seq: 0,
        }))
        .unwrap();
    sender.send(IngestMessage::Flush).unwrap();
    drop(sender);
    storage.join().unwrap();

    let output = run(&[
        "trace",
        "11111111111111111111111111111111",
        "--db",
        db.to_str().unwrap(),
        "--format",
        "ndjson",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    let names: Vec<String> = text
        .lines()
        .map(|line| {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            row["name"].as_str().unwrap().to_owned()
        })
        .collect();
    assert_eq!(names.len(), 10_001);
    assert_eq!(names[0], "span-10000");
    assert_eq!(names[10_000], "span-0");
    let unique: std::collections::BTreeSet<&String> = names.iter().collect();
    assert_eq!(unique.len(), 10_001, "every span emitted exactly once");
}

#[test]
fn query_remains_logs_only_while_spans_are_separate() {
    let (_dir, db) = populated_db();
    let output = run(&["query", "--db", db.to_str().unwrap(), "--format", "json"]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let rows: serde_json::Value = serde_json::from_str(&stdout(&output)).unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["body"], "order accepted");
}

#[test]
fn help_usage_and_error_exit_codes() {
    let top = run(&["--help"]);
    assert!(top.status.success());
    let text = stdout(&top);
    assert!(text.contains("spans"));
    assert!(text.contains("trace"));

    let spans_help = run(&["spans", "--help"]);
    assert!(spans_help.status.success());
    let text = stdout(&spans_help);
    assert!(text.contains("otel-sqlite spans"));
    assert!(text.contains("--trace-id"));
    assert!(text.contains("--span-id"));

    let trace_help = run(&["trace", "--help"]);
    assert!(trace_help.status.success());
    let text = stdout(&trace_help);
    assert!(text.contains("otel-sqlite trace"));
    assert!(text.contains("<trace-id>"));

    let unsupported = run(&["spans", "--match", "timeout"]);
    assert_eq!(
        unsupported.status.code(),
        Some(2),
        "stderr: {}",
        stderr(&unsupported)
    );
    assert!(stderr(&unsupported).contains("not supported for spans"));

    let unknown = run(&["spans", "--nope"]);
    assert_eq!(unknown.status.code(), Some(2));
    assert!(stderr(&unknown).contains("unknown spans flag"));

    let malformed = run(&["trace", "abcd"]);
    assert_eq!(
        malformed.status.code(),
        Some(2),
        "stderr: {}",
        stderr(&malformed)
    );

    let missing_id = run(&["trace"]);
    assert_eq!(missing_id.status.code(), Some(2));

    let extra = run(&[
        "trace",
        "11111111111111111111111111111111",
        "22222222222222222222222222222222",
    ]);
    assert_eq!(extra.status.code(), Some(2));

    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("absent.db");
    let output = run(&["spans", "--db", missing.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("cannot read"));
    let output = run(&[
        "trace",
        "11111111111111111111111111111111",
        "--db",
        missing.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("cannot read"));
    assert!(
        !missing.exists(),
        "read commands must not create a database"
    );
}
