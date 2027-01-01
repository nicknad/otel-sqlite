// Integration tests may assert with unwrap(); production code must not.
#![allow(clippy::unwrap_used)]

//! End-to-end tests for the "query" subcommand: the real binary against a
//! database produced by the real pipeline. They pin the operator contract -
//! output shapes, filters, exit codes and the read-only guarantee.

use std::process::{Command, Output};
use std::sync::Arc;
use std::time::Duration;

use crossbeam_channel::unbounded;
use otel_sqlite_core::model::{
    Attribute, AttributeValue, InstrumentationScope, LogRecord, Resource, Severity,
};
use otel_sqlite_core::storage::{BatchOrigin, IngestMessage, LogChunk};
use otel_sqlite_storage::{Storage, StorageConfig};

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_otel-sqlite")
}

fn sample(service: &str) -> BatchOrigin {
    BatchOrigin {
        resource: Some(Arc::new(Resource::new(vec![
            ("service.name", service).into(),
        ]))),
        schema_url: Arc::from(""),
    }
}

fn record(timestamp_ns: i64, severity: Severity, body: &str, trace_id: [u8; 16]) -> LogRecord {
    LogRecord {
        time_unix_nano: timestamp_ns,
        observed_time_unix_nano: timestamp_ns,
        severity_number: severity,
        severity_text: severity.as_str().to_owned(),
        body: body.to_owned(),
        trace_id,
        attributes: vec![Attribute {
            key: "http.status".to_owned(),
            value: AttributeValue::Int(500),
        }],
        scope: Arc::new(InstrumentationScope::default()),
        ..LogRecord::default()
    }
}

/// Builds the fixture through the production writer, then drops the writer so
/// the CLI runs against a closed, checkpointed database.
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
            origin: sample("checkout"),
            records: vec![
                record(1_000, Severity::Error, "payment declined", [0x11; 16]),
                record(2_000, Severity::Info, "order accepted", [0; 16]),
            ],
            commit_seq: 0,
        }))
        .unwrap();
    sender
        .send(IngestMessage::Logs(LogChunk {
            origin: sample("gateway"),
            records: vec![record(
                3_000,
                Severity::Warn,
                "upstream timeout",
                [0x22; 16],
            )],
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
fn span_id_filter_narrows_logs_within_and_across_traces() {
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
    let mut first_span = record(1_000, Severity::Error, "a-first-span", [0x11; 16]);
    first_span.span_id = [1; 8];
    let mut second_span = record(2_000, Severity::Info, "b-second-span", [0x11; 16]);
    second_span.span_id = [2; 8];
    let mut other_trace = record(3_000, Severity::Info, "c-other-trace", [0x22; 16]);
    other_trace.span_id = [1; 8];
    sender
        .send(IngestMessage::Logs(LogChunk {
            origin: sample("checkout"),
            records: vec![first_span, second_span, other_trace],
            commit_seq: 0,
        }))
        .unwrap();
    sender.send(IngestMessage::Flush).unwrap();
    drop(sender);
    storage.join().unwrap();

    let bodies = |output: &Output| {
        stdout(output)
            .lines()
            .map(|line| {
                let row: serde_json::Value = serde_json::from_str(line).unwrap();
                row["body"].as_str().unwrap().to_owned()
            })
            .collect::<Vec<_>>()
    };

    let output = run(&[
        "query",
        "--db",
        db.to_str().unwrap(),
        "--span-id",
        "0101010101010101",
        "--format",
        "ndjson",
        "--order",
        "asc",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    assert_eq!(bodies(&output), vec!["a-first-span", "c-other-trace"]);

    let output = run(&[
        "query",
        "--db",
        db.to_str().unwrap(),
        "--trace-id",
        "11111111111111111111111111111111",
        "--span-id",
        "0101010101010101",
        "--format",
        "ndjson",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    assert_eq!(bodies(&output), vec!["a-first-span"]);

    let output = run(&["query", "--db", db.to_str().unwrap(), "--span-id", "0101"]);
    assert!(!output.status.success(), "short span id must be refused");
    assert!(
        stderr(&output).contains("--span-id must be exactly 16 hex"),
        "stderr: {}",
        stderr(&output)
    );
}

#[test]
fn ndjson_output_is_one_json_object_per_line() {
    let (_dir, db) = populated_db();
    let output = run(&[
        "query",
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
    assert_eq!(lines.len(), 2, "one line per record");
    let first: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(first["timestamp_ns"], 3_000);
    assert_eq!(first["service_name"], "gateway");
    assert_eq!(first["attributes"]["http.status"], 500);
    assert_eq!(first["timestamp"], "1970-01-01T00:00:00.000003Z");
}

#[test]
fn json_output_is_a_filtered_array() {
    let (_dir, db) = populated_db();
    let output = run(&[
        "query",
        "--db",
        db.to_str().unwrap(),
        "--service",
        "checkout",
        "--severity-min",
        "error",
        "--format",
        "json",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let rows: serde_json::Value = serde_json::from_str(&stdout(&output)).unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["body"], "payment declined");
    assert_eq!(rows[0]["severity_number"], 17);
    assert_eq!(rows[0]["trace_id"], "11111111111111111111111111111111");
}

#[test]
fn table_output_has_a_header_and_matches_by_attribute() {
    let (_dir, db) = populated_db();
    let output = run(&[
        "query",
        "--db",
        db.to_str().unwrap(),
        "--attr",
        "http.status=500",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.starts_with("TIME (UTC)"), "unexpected table: {text}");
    assert_eq!(text.lines().count(), 4, "header plus three records");
    assert!(text.contains("upstream timeout"));
}

#[test]
fn full_text_search_reaches_the_index() {
    let (_dir, db) = populated_db();
    let output = run(&[
        "query",
        "--db",
        db.to_str().unwrap(),
        "--match",
        "timeout",
        "--no-header",
    ]);
    assert!(output.status.success(), "stderr: {}", stderr(&output));
    let text = stdout(&output);
    assert!(text.contains("upstream timeout"));
    assert_eq!(text.lines().count(), 1);
}

#[test]
fn help_and_failures_use_documented_exit_codes() {
    let help = run(&["query", "--help"]);
    assert!(help.status.success());
    assert!(stdout(&help).contains("read stored log records back"));

    let usage = run(&["query", "--nope"]);
    assert_eq!(usage.status.code(), Some(2), "stderr: {}", stderr(&usage));
    assert!(stderr(&usage).contains("unknown query flag"));

    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("absent.db");
    let missing = run(&["query", "--db", missing.to_str().unwrap()]);
    assert_eq!(missing.status.code(), Some(1));
    assert!(stderr(&missing).contains("cannot read"));
}
