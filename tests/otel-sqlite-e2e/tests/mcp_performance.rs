#![allow(clippy::unwrap_used, clippy::print_stdout)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use otel_sqlite_e2e::db;
use otel_sqlite_e2e::server::{EmbeddedServer, RuntimePolicy};
use otel_sqlite_ingress::mapping::pb::collector::logs::v1::ExportLogsServiceRequest;
use otel_sqlite_ingress::mapping::pb::collector::logs::v1::logs_service_client::LogsServiceClient;
use otel_sqlite_ingress::mapping::pb::collector::trace::v1::ExportTraceServiceRequest;
use otel_sqlite_ingress::mapping::pb::collector::trace::v1::trace_service_client::TraceServiceClient;
use otel_sqlite_ingress::mapping::pb::common::v1::any_value::Value as AnyValueKind;
use otel_sqlite_ingress::mapping::pb::common::v1::{AnyValue, InstrumentationScope, KeyValue};
use otel_sqlite_ingress::mapping::pb::logs::v1::{
    LogRecord as ProtoLogRecord, ResourceLogs, ScopeLogs,
};
use otel_sqlite_ingress::mapping::pb::resource::v1::Resource as ProtoResource;
use otel_sqlite_ingress::mapping::pb::trace::v1::{ResourceSpans, ScopeSpans, Span};
use otel_sqlite_mcp::McpConfig;
use serde_json::{Value, json};
use tonic::Request;

const REQUESTS: usize = 30;
const LOGS_PER_REQUEST: usize = 100;
const SPAN_REQUESTS: usize = 15;

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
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

fn log_request(seq: usize) -> ExportLogsServiceRequest {
    let resource = ProtoResource {
        attributes: vec![string_attribute("service.name", "perf-service")],
        ..ProtoResource::default()
    };
    let records = (0..LOGS_PER_REQUEST)
        .map(|index| {
            let n = seq * LOGS_PER_REQUEST + index;
            ProtoLogRecord {
                time_unix_nano: 1_700_000_000_000_000_000 + n as u64,
                observed_time_unix_nano: 1_700_000_000_000_000_000 + n as u64,
                severity_number: 9,
                severity_text: "INFO".to_owned(),
                body: Some(AnyValue {
                    value: Some(AnyValueKind::StringValue(format!(
                        "perf record {n} payment"
                    ))),
                }),
                attributes: vec![string_attribute("perf.seq", &n.to_string())],
                ..ProtoLogRecord::default()
            }
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(resource),
            scope_logs: vec![ScopeLogs {
                scope: Some(InstrumentationScope {
                    name: "perf-scope".to_owned(),
                    version: "1.0.0".to_owned(),
                    ..InstrumentationScope::default()
                }),
                log_records: records,
                ..ScopeLogs::default()
            }],
            schema_url: String::new(),
        }],
    }
}

fn trace_request(seq: usize) -> ExportTraceServiceRequest {
    let resource = ProtoResource {
        attributes: vec![string_attribute("service.name", "perf-service")],
        ..ProtoResource::default()
    };
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(resource),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "perf-scope".to_owned(),
                    version: "1.0.0".to_owned(),
                    ..InstrumentationScope::default()
                }),
                spans: vec![Span {
                    trace_id: vec![(seq as u8).wrapping_add(1); 16],
                    span_id: vec![0x02; 8],
                    name: "perf span".to_owned(),
                    start_time_unix_nano: 1_700_000_000_000_000_000 + seq as u64,
                    end_time_unix_nano: 1_700_000_000_000_000_000 + seq as u64 + 100,
                    ..Span::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

struct RunResult {
    elapsed: Duration,
    query_latencies: Vec<Duration>,
    query_count: usize,
}

async fn run_ingestion(with_mcp: bool) -> RunResult {
    let data_dir = tempfile::tempdir().unwrap();
    let grpc_port = free_port();
    let mcp_port = free_port();
    let listen = format!("127.0.0.1:{grpc_port}");
    let policy = RuntimePolicy {
        mcp: if with_mcp {
            McpConfig {
                enabled: true,
                listen_address: format!("127.0.0.1:{mcp_port}"),
                default_limit: 20,
                max_limit: 100,
                ..McpConfig::default()
            }
        } else {
            McpConfig::default()
        },
        ..RuntimePolicy::default()
    };
    let server = EmbeddedServer::start_with(&listen, data_dir.path(), policy)
        .await
        .unwrap();
    let db_path = server.db_path().to_path_buf();
    let mut logs_client = LogsServiceClient::connect(server.endpoint().to_owned())
        .await
        .unwrap();
    let mut traces_client = TraceServiceClient::connect(server.endpoint().to_owned())
        .await
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let query_task = if with_mcp {
        let client = reqwest::Client::new();
        let url = format!("http://127.0.0.1:{mcp_port}/mcp");
        let stop = Arc::clone(&stop);
        Some(tokio::spawn(async move {
            let mut latencies = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                let started = Instant::now();
                let response = client
                    .post(&url)
                    .header("Content-Type", "application/json")
                    .header("Accept", "application/json, text/event-stream")
                    .header("MCP-Protocol-Version", "2025-06-18")
                    .json(&json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "query_logs",
                            "arguments": {"service_name": "perf-service", "limit": 20}
                        }
                    }))
                    .send()
                    .await
                    .unwrap();
                assert!(response.status().is_success());
                let body: Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
                assert_eq!(body["result"]["isError"], false, "{body}");
                latencies.push(started.elapsed());
            }
            latencies
        }))
    } else {
        None
    };

    let started = Instant::now();
    for request in 0..REQUESTS {
        logs_client
            .export(Request::new(log_request(request)))
            .await
            .unwrap();
    }
    for request in 0..SPAN_REQUESTS {
        traces_client
            .export(Request::new(trace_request(request)))
            .await
            .unwrap();
    }
    let elapsed = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    let query_latencies = match query_task {
        Some(task) => task.await.unwrap(),
        None => Vec::new(),
    };
    let query_count = query_latencies.len();

    assert_eq!(
        db::count_all_log_events(&db_path).unwrap(),
        (REQUESTS * LOGS_PER_REQUEST) as u64
    );
    assert_eq!(db::count_all_spans(&db_path).unwrap(), SPAN_REQUESTS as u64);
    server.shutdown().await.unwrap();
    RunResult {
        elapsed,
        query_latencies,
        query_count,
    }
}

fn percentile(latencies: &[Duration], fraction: f64) -> f64 {
    if latencies.is_empty() {
        return 0.0;
    }
    let mut sorted = latencies.to_vec();
    sorted.sort();
    let index = ((sorted.len() - 1) as f64 * fraction).round() as usize;
    sorted[index].as_secs_f64() * 1000.0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "performance measurement; run explicitly with --ignored --nocapture"]
async fn mcp_query_load_does_not_stall_ingestion() {
    let baseline = run_ingestion(false).await;
    let with_mcp = run_ingestion(true).await;
    let records = (REQUESTS * LOGS_PER_REQUEST) as f64;
    let baseline_rps = records / baseline.elapsed.as_secs_f64();
    let mcp_rps = records / with_mcp.elapsed.as_secs_f64();
    println!(
        "PERF_BASELINE elapsed_ms={:.1} ingest_records_per_s={:.1} records={} spans={}",
        baseline.elapsed.as_secs_f64() * 1000.0,
        baseline_rps,
        REQUESTS * LOGS_PER_REQUEST,
        SPAN_REQUESTS
    );
    println!(
        "PERF_MCP elapsed_ms={:.1} ingest_records_per_s={:.1} relative_throughput={:.3} mcp_queries={} mcp_latency_ms_p50={:.2} p95={:.2} p99={:.2} max={:.2}",
        with_mcp.elapsed.as_secs_f64() * 1000.0,
        mcp_rps,
        mcp_rps / baseline_rps,
        with_mcp.query_count,
        percentile(&with_mcp.query_latencies, 0.50),
        percentile(&with_mcp.query_latencies, 0.95),
        percentile(&with_mcp.query_latencies, 0.99),
        with_mcp
            .query_latencies
            .iter()
            .map(Duration::as_secs_f64)
            .fold(0.0, f64::max)
            * 1000.0
    );
}
