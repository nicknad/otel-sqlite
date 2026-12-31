//! Integration smoke test: drives one short real E2E scenario against the
//! embedded production pipeline and validates SQLite correctness.
//!
//! Uses an ephemeral loopback port and a temporary data directory; the whole
//! run stays in-process, exercising the identical code path as
//! `otel-sqlite-e2e --scenario baseline`.

// Integration tests may assert with unwrap(); production code must not.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use otel_sqlite_core::storage::PruneWindows;
use otel_sqlite_e2e::db;
use otel_sqlite_e2e::metrics::TelemetryHandle;
use otel_sqlite_e2e::params::{Overrides, RunContext};
use otel_sqlite_e2e::scenarios;
use otel_sqlite_e2e::server::{EmbeddedServer, RuntimePolicy};
use otel_sqlite_ingress::mapping::pb::collector::logs::v1::ExportLogsServiceRequest;
use otel_sqlite_ingress::mapping::pb::collector::logs::v1::logs_service_client::LogsServiceClient;
use otel_sqlite_ingress::mapping::pb::collector::trace::v1::ExportTraceServiceRequest;
use otel_sqlite_ingress::mapping::pb::collector::trace::v1::trace_service_client::TraceServiceClient;
use otel_sqlite_ingress::mapping::pb::common::v1::any_value::Value as AnyValueKind;
use otel_sqlite_ingress::mapping::pb::common::v1::{
    AnyValue, InstrumentationScope as ProtoScope, KeyValue,
};
use otel_sqlite_ingress::mapping::pb::logs::v1::{
    LogRecord as ProtoLogRecord, ResourceLogs, ScopeLogs,
};
use otel_sqlite_ingress::mapping::pb::resource::v1::Resource as ProtoResource;
use otel_sqlite_ingress::mapping::pb::trace::v1::span::{
    Event as ProtoSpanEvent, Link as ProtoSpanLink, SpanKind as ProtoSpanKind,
};
use otel_sqlite_ingress::mapping::pb::trace::v1::status::StatusCode as ProtoStatusCode;
use otel_sqlite_ingress::mapping::pb::trace::v1::{
    ResourceSpans, ScopeSpans, Span as ProtoSpan, Status as ProtoStatus,
};
use otel_sqlite_runtime::{MaintenanceConfig, PurgeSchedule};
use otel_sqlite_storage::query::{SortOrder, SpanQuery, SpanReader};
use otel_sqlite_test_support::wait_until;
use tonic::Request;

fn free_loopback_port() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local address");
    drop(listener);
    format!("127.0.0.1:{}", addr.port())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn baseline_scenario_persists_every_record() {
    let telemetry = TelemetryHandle::install();

    let data_dir = tempfile::tempdir().expect("temp data dir");
    let listen = free_loopback_port();
    let server = Arc::new(
        EmbeddedServer::start(&listen, data_dir.path())
            .await
            .expect("embedded pipeline starts"),
    );

    let context = RunContext {
        endpoint: server.endpoint().to_owned(),
        db_path: server.db_path().to_path_buf(),
        seed: 7,
        body_size: 64,
        attributes_per_record: 1,
        resource_count: 2,
        warmup_secs: 1,
        request_timeout: Duration::from_secs(10),
        drain_timeout: Duration::from_secs(30),
        grpc_timeout: None,
        retry: otel_sqlite_e2e::client::RetryPolicy::NoRetry,
        tolerate_transport_failures: false,
        telemetry,
        server: Some(server.clone()),
    };

    let overrides = Overrides {
        duration_secs: Some(3),
        clients: Some(2),
        records_per_request: Some(100),
        offered_records_per_second: Some(2_000),
    };
    let steps = scenarios::baseline(&overrides);

    let report = scenarios::run_scenario(&context, "baseline-smoke", steps, false)
        .await
        .expect("scenario completes");

    assert_eq!(report.steps.len(), 1);
    let step = &report.steps[0];

    // Correctness: every generated record persisted exactly once.
    assert!(
        step.correctness.passed,
        "{:?}",
        step.correctness.failure_reasons
    );
    assert_eq!(step.correctness.missing_sequences, 0);
    assert_eq!(step.correctness.duplicate_sequences, 0);
    assert_eq!(step.record_id_mismatches, 0);
    assert_eq!(
        step.correctness.generated, step.correctness.rows_found,
        "generated == persisted for a below-capacity workload"
    );

    // No rejections expected at this modest offered rate.
    assert_eq!(step.results.records_rejected, 0);
    assert_eq!(step.queue.queue_full_events, 0);

    // Graceful shutdown drains the batcher/writer before the temp dir drops.
    drop(context);
    drop(report);
    let server = Arc::try_unwrap(server)
        .map_err(|_| "server still referenced")
        .expect("unique server reference after context drop");
    server.shutdown().await.expect("graceful shutdown");
}

/// One OTLP export whose records carry explicit timestamps.
fn export_request(records: &[(&str, i64)]) -> ExportLogsServiceRequest {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: records
                    .iter()
                    .map(|(body, time)| ProtoLogRecord {
                        time_unix_nano: u64::try_from(*time).expect("positive timestamp"),
                        observed_time_unix_nano: u64::try_from(*time).expect("positive timestamp"),
                        severity_text: "INFO".to_owned(),
                        body: Some(AnyValue {
                            value: Some(AnyValueKind::StringValue((*body).to_owned())),
                        }),
                        ..ProtoLogRecord::default()
                    })
                    .collect(),
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        }],
    }
}

fn unix_nano_now() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after the epoch")
            .as_nanos(),
    )
    .expect("timestamp fits i64")
}

/// The real maintenance worker's purge cadence through the real assembly.
///
/// The embedded harness used to assemble the pipeline by hand and ran neither
/// the maintenance worker nor the watchdog, so no e2e scenario could observe
/// a scheduled purge or a watchdog verdict. It now boots the real assembly
/// (`otel_sqlite::Pipeline`) with one `RuntimePolicy` knob: retention
/// pruning is scheduled every 250 ms with a one-hour window, so records
/// timestamped a week ago expire immediately while the current record
/// survives every prune. Watchdog evidence (no halt on a healthy pipeline)
/// rides along on the same run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintenance_purge_cadence_runs_through_the_real_assembly() {
    let data_dir = tempfile::tempdir().expect("temp data dir");
    let listen = free_loopback_port();

    let policy = RuntimePolicy {
        maintenance: MaintenanceConfig {
            purge: Some(PurgeSchedule {
                retention: PruneWindows::new(
                    Some(Duration::from_secs(3_600)),
                    Some(Duration::from_secs(3_600)),
                ),
                interval: Duration::from_millis(250),
            }),
            ..MaintenanceConfig::default()
        },
        ..RuntimePolicy::default()
    };
    let server = EmbeddedServer::start_with(&listen, data_dir.path(), policy)
        .await
        .expect("embedded pipeline starts");

    let now = unix_nano_now();
    let week_ago = now - 7 * 24 * 3_600_000_000_000;
    let mut client = LogsServiceClient::connect(server.endpoint().to_owned())
        .await
        .expect("client connects");
    client
        .export(Request::new(export_request(&[
            ("expired-a", week_ago),
            ("expired-b", week_ago - 1),
            ("current", now),
        ])))
        .await
        .expect("export accepted");

    // Durability mode is the production default (commit): the OK response
    // already proves all three records are durable in SQLite.
    assert_eq!(
        db::count_all_log_events(server.db_path()).expect("row count"),
        3,
        "all three records must be persisted before any prune"
    );

    // The scheduled prunes delete only the expired rows.
    let db_path = server.db_path().to_path_buf();
    let purged = tokio::task::spawn_blocking(move || {
        wait_until(Duration::from_secs(15), || {
            db::count_all_log_events(&db_path).is_ok_and(|count| count == 1)
        })
    })
    .await
    .expect("purge poll task panicked");
    assert!(
        purged,
        "the real maintenance worker must purge the expired records through the shared command queue"
    );

    // Maintenance evidence on the stats surface: at least one scheduled run
    // executed through the single writer.
    let stats = server.stats().expect("pipeline alive");
    assert!(
        stats.maintenance_runs >= 1,
        "scheduled maintenance must have executed through the writer"
    );
    // Watchdog evidence: the real observer never halted this healthy pipeline.
    assert!(
        !server.watchdog_halted().expect("pipeline alive"),
        "the real watchdog must not halt a healthy pipeline"
    );

    let final_db_path = server.db_path().to_path_buf();
    server.shutdown().await.expect("graceful shutdown");
    // The current record survives the drain.
    assert_eq!(
        db::count_all_log_events(&final_db_path).expect("row count"),
        1
    );
}

fn string_attribute(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_owned(),
        value: Some(AnyValue {
            value: Some(AnyValueKind::StringValue(value.to_owned())),
        }),
        ..KeyValue::default()
    }
}

fn int_attribute(key: &str, value: i64) -> KeyValue {
    KeyValue {
        key: key.to_owned(),
        value: Some(AnyValue {
            value: Some(AnyValueKind::IntValue(value)),
        }),
        ..KeyValue::default()
    }
}

fn shared_resource() -> ProtoResource {
    ProtoResource {
        attributes: vec![
            string_attribute("service.name", "checkout"),
            string_attribute("host.name", "node-a"),
        ],
        ..ProtoResource::default()
    }
}

fn shared_log_request(time_unix_nano: u64) -> ExportLogsServiceRequest {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(shared_resource()),
            scope_logs: vec![ScopeLogs {
                log_records: vec![ProtoLogRecord {
                    time_unix_nano,
                    observed_time_unix_nano: time_unix_nano,
                    severity_text: "INFO".to_owned(),
                    body: Some(AnyValue {
                        value: Some(AnyValueKind::StringValue("order accepted".to_owned())),
                    }),
                    ..ProtoLogRecord::default()
                }],
                ..ScopeLogs::default()
            }],
            schema_url: "https://example.test/schemas".to_owned(),
        }],
    }
}

fn trace_export_request(trace_id: [u8; 16], start_unix_nano: u64) -> ExportTraceServiceRequest {
    let root = ProtoSpan {
        trace_id: trace_id.to_vec(),
        span_id: vec![0x01; 8],
        trace_state: "vendor=abc".to_owned(),
        flags: 1,
        name: "GET /orders".to_owned(),
        kind: ProtoSpanKind::Server as i32,
        start_time_unix_nano: start_unix_nano,
        end_time_unix_nano: start_unix_nano + 4_000,
        attributes: vec![int_attribute("http.status", 500)],
        events: vec![ProtoSpanEvent {
            time_unix_nano: start_unix_nano + 100,
            name: "cache.miss".to_owned(),
            attributes: vec![int_attribute("layer", 2)],
            dropped_attributes_count: 0,
        }],
        links: vec![ProtoSpanLink {
            trace_id: vec![0x08; 16],
            span_id: vec![0x06; 8],
            trace_state: "other=1".to_owned(),
            attributes: vec![string_attribute("rel", "follows")],
            dropped_attributes_count: 0,
            flags: 0,
        }],
        status: Some(ProtoStatus {
            message: "boom".to_owned(),
            code: ProtoStatusCode::Error as i32,
        }),
        ..ProtoSpan::default()
    };
    let child = ProtoSpan {
        trace_id: trace_id.to_vec(),
        span_id: vec![0x02; 8],
        parent_span_id: vec![0x01; 8],
        name: "db.query".to_owned(),
        kind: ProtoSpanKind::Client as i32,
        start_time_unix_nano: start_unix_nano + 500,
        end_time_unix_nano: start_unix_nano + 2_000,
        status: Some(ProtoStatus {
            message: String::new(),
            code: ProtoStatusCode::Ok as i32,
        }),
        ..ProtoSpan::default()
    };
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(shared_resource()),
            scope_spans: vec![ScopeSpans {
                scope: Some(ProtoScope {
                    name: "e2e-scope".to_owned(),
                    version: "1.0.0".to_owned(),
                    ..ProtoScope::default()
                }),
                spans: vec![root, child],
                schema_url: "https://example.test/scope".to_owned(),
            }],
            schema_url: "https://example.test/schemas".to_owned(),
        }],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trace_export_is_durable_across_restart_and_queries_with_shared_resource() {
    let data_dir = tempfile::tempdir().expect("temp data dir");
    let listen = free_loopback_port();
    let server = EmbeddedServer::start(&listen, data_dir.path())
        .await
        .expect("embedded pipeline starts");
    let db_path = server.db_path().to_path_buf();

    let mut logs_client = LogsServiceClient::connect(server.endpoint().to_owned())
        .await
        .expect("logs client connects");
    let mut traces_client = TraceServiceClient::connect(server.endpoint().to_owned())
        .await
        .expect("traces client connects");

    let logs_response = logs_client
        .export(Request::new(shared_log_request(1_000)))
        .await
        .expect("log export accepted");
    assert_eq!(
        logs_response
            .into_inner()
            .partial_success
            .map_or(0, |partial| partial.rejected_log_records),
        0
    );
    let trace_response = traces_client
        .export(Request::new(trace_export_request([0xAB; 16], 1_000)))
        .await
        .expect("trace export accepted");
    assert_eq!(
        trace_response
            .into_inner()
            .partial_success
            .map_or(0, |partial| partial.rejected_spans),
        0
    );

    assert_eq!(db::count_all_log_events(&db_path).unwrap(), 1);
    assert_eq!(db::count_all_spans(&db_path).unwrap(), 2);
    let conn = db::open_readonly(&db_path).unwrap();
    let resources: i64 = conn
        .query_row("SELECT COUNT(*) FROM resource", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        resources, 1,
        "logs and spans with the same resource share one row"
    );
    let shared: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM resource r
             WHERE EXISTS (SELECT 1 FROM log_event WHERE resource_id = r.id)
               AND EXISTS (SELECT 1 FROM span WHERE resource_id = r.id)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        shared, 1,
        "the shared resource is referenced by both signals"
    );
    let rows: Vec<(String, String, Option<String>, i64)> = conn
        .prepare(
            "SELECT name, hex(trace_id),
                    CASE WHEN parent_span_id IS NULL THEN NULL ELSE hex(parent_span_id) END,
                    status_code
             FROM span ORDER BY start_time_unix_nano",
        )
        .unwrap()
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (
                "GET /orders".to_owned(),
                "ABABABABABABABABABABABABABABABAB".to_owned(),
                None,
                2
            ),
            (
                "db.query".to_owned(),
                "ABABABABABABABABABABABABABABABAB".to_owned(),
                Some("0101010101010101".to_owned()),
                1
            ),
        ]
    );
    drop(conn);

    let reader = SpanReader::open(&db_path).unwrap();
    let spans = reader
        .run(
            &SpanQuery::new()
                .trace_id([0xAB; 16])
                .order(SortOrder::OldestFirst),
        )
        .unwrap();
    assert_eq!(spans.len(), 2);
    assert_eq!(spans[0].service_name, "checkout");
    assert_eq!(spans[0].events[0]["name"], "cache.miss");
    assert_eq!(spans[0].links[0]["attributes"]["rel"], "follows");
    assert_eq!(
        spans[0].resource_schema_url.as_deref(),
        Some("https://example.test/schemas")
    );
    assert_eq!(spans[1].parent_span_id.as_deref(), Some("0101010101010101"));

    server.shutdown().await.expect("graceful shutdown");
    let restarted = EmbeddedServer::start(&free_loopback_port(), data_dir.path())
        .await
        .expect("embedded pipeline restarts on the same database");
    assert_eq!(db::count_all_log_events(restarted.db_path()).unwrap(), 1);
    assert_eq!(db::count_all_spans(restarted.db_path()).unwrap(), 2);
    let reader = SpanReader::open(restarted.db_path()).unwrap();
    assert_eq!(
        reader
            .run(&SpanQuery::new().trace_id([0xAB; 16]))
            .unwrap()
            .len(),
        2
    );

    let mut traces_client = TraceServiceClient::connect(restarted.endpoint().to_owned())
        .await
        .expect("traces client reconnects after restart");
    traces_client
        .export(Request::new(trace_export_request([0xCD; 16], 10_000)))
        .await
        .expect("post-restart trace export accepted");
    assert_eq!(db::count_all_spans(restarted.db_path()).unwrap(), 4);
    let conn = db::open_readonly(restarted.db_path()).unwrap();
    let resources: i64 = conn
        .query_row("SELECT COUNT(*) FROM resource", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        resources, 1,
        "post-restart spans reuse the shared resource row"
    );
    drop(conn);
    restarted
        .shutdown()
        .await
        .expect("second graceful shutdown");
}
