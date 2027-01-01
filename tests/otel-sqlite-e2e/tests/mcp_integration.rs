#![allow(clippy::unwrap_used)]

use std::time::Duration;

use otel_sqlite_e2e::db;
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
use otel_sqlite_ingress::mapping::pb::trace::v1::{ResourceSpans, ScopeSpans, Span as ProtoSpan};
use otel_sqlite_mcp::McpConfig;
use serde_json::{Value, json};
use tonic::Request;

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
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

fn bytes_attribute(key: &str, value: Vec<u8>) -> KeyValue {
    KeyValue {
        key: key.to_owned(),
        value: Some(AnyValue {
            value: Some(AnyValueKind::BytesValue(value)),
        }),
        ..KeyValue::default()
    }
}

fn resource() -> ProtoResource {
    ProtoResource {
        attributes: vec![
            string_attribute("service.name", "checkout"),
            string_attribute("host.name", "node-a"),
        ],
        ..ProtoResource::default()
    }
}

fn log_request() -> ExportLogsServiceRequest {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(resource()),
            scope_logs: vec![ScopeLogs {
                scope: Some(ProtoScope {
                    name: "e2e-scope".to_owned(),
                    version: "1.0.0".to_owned(),
                    attributes: vec![string_attribute("scope.attr", "v")],
                    ..ProtoScope::default()
                }),
                log_records: vec![ProtoLogRecord {
                    time_unix_nano: 10_000,
                    observed_time_unix_nano: 10_001,
                    severity_number: 17,
                    severity_text: "ERROR".to_owned(),
                    trace_id: vec![0xAB; 16],
                    span_id: vec![0xCD; 8],
                    body: Some(AnyValue {
                        value: Some(AnyValueKind::StringValue("payment declined".to_owned())),
                    }),
                    attributes: vec![
                        string_attribute("http.method", "POST"),
                        bytes_attribute("binary", vec![0xde, 0xad, 0xbe, 0xef]),
                    ],
                    event_name: "payment.failed".to_owned(),
                    ..ProtoLogRecord::default()
                }],
                ..ScopeLogs::default()
            }],
            schema_url: "https://example.test/schemas".to_owned(),
        }],
    }
}

fn trace_request() -> ExportTraceServiceRequest {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(resource()),
            scope_spans: vec![ScopeSpans {
                scope: Some(ProtoScope {
                    name: "e2e-scope".to_owned(),
                    version: "1.0.0".to_owned(),
                    ..ProtoScope::default()
                }),
                spans: vec![ProtoSpan {
                    trace_id: vec![0xAB; 16],
                    span_id: vec![0x01; 8],
                    name: "GET /orders".to_owned(),
                    start_time_unix_nano: 10_000,
                    end_time_unix_nano: 14_000,
                    attributes: vec![int_attribute("http.status", 500)],
                    ..ProtoSpan::default()
                }],
                schema_url: "https://example.test/scope".to_owned(),
            }],
            schema_url: "https://example.test/schemas".to_owned(),
        }],
    }
}

async fn post(client: &reqwest::Client, url: &str, body: Value) -> Value {
    let response = client
        .post(url)
        .header("Content-Type", "application/json")
        .header("Accept", "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2025-06-18")
        .json(&body)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "HTTP {status}: {text}");
    serde_json::from_str(&text).unwrap_or_else(|_| panic!("not JSON: {text}"))
}

async fn call_tool(client: &reqwest::Client, url: &str, name: &str, args: Value) -> Value {
    let body = post(
        client,
        url,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": name, "arguments": args}
        }),
    )
    .await;
    body["result"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mcp_queries_real_ingested_logs_while_traces_remain_operational() {
    let data_dir = tempfile::tempdir().unwrap();
    let grpc_port = free_port();
    let mcp_port = free_port();
    let listen = format!("127.0.0.1:{grpc_port}");
    let policy = RuntimePolicy {
        mcp: McpConfig {
            enabled: true,
            listen_address: format!("127.0.0.1:{mcp_port}"),
            default_limit: 10,
            max_limit: 100,
            ..McpConfig::default()
        },
        ..RuntimePolicy::default()
    };
    let server = EmbeddedServer::start_with(&listen, data_dir.path(), policy)
        .await
        .unwrap();
    assert_eq!(
        server.mcp_endpoint(),
        Some(format!("http://127.0.0.1:{mcp_port}/mcp").as_str())
    );
    let db_path = server.db_path().to_path_buf();

    let mut logs_client = LogsServiceClient::connect(server.endpoint().to_owned())
        .await
        .unwrap();
    let mut traces_client = TraceServiceClient::connect(server.endpoint().to_owned())
        .await
        .unwrap();
    logs_client
        .export(Request::new(log_request()))
        .await
        .unwrap();
    traces_client
        .export(Request::new(trace_request()))
        .await
        .unwrap();

    // Existing trace path still works and stores spans.
    assert_eq!(db::count_all_log_events(&db_path).unwrap(), 1);
    assert_eq!(db::count_all_spans(&db_path).unwrap(), 1);
    let span_reader = otel_sqlite_storage::SpanReader::open(&db_path).unwrap();
    let spans = span_reader
        .run(&otel_sqlite_storage::SpanQuery::new())
        .unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name.as_deref(), Some("GET /orders"));

    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{mcp_port}/mcp");

    let init = post(
        &client,
        &url,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "e2e", "version": "1"}
            }
        }),
    )
    .await;
    assert_eq!(init["result"]["protocolVersion"], "2025-06-18");

    let tools = post(
        &client,
        &url,
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
    )
    .await;
    let names: Vec<String> = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        names,
        vec![
            "list_services",
            "get_sink_status",
            "query_logs",
            "get_log",
            "list_trace_services",
            "query_spans",
            "get_span",
            "get_trace",
            "query_sql"
        ]
    );
    assert!(names.iter().all(|name| !name.contains("metric")));

    let services = call_tool(&client, &url, "list_services", json!({})).await;
    assert_eq!(services["isError"], false);
    let service = &services["structuredContent"]["services"][0];
    assert_eq!(service["service_name"], "checkout");
    assert_eq!(service["log_count"], 1);
    assert_eq!(service["scopes"][0]["name"], "e2e-scope");

    let status = call_tool(&client, &url, "get_sink_status", json!({})).await;
    assert_eq!(status["structuredContent"]["log_count"], 1);
    assert_eq!(status["structuredContent"]["schema_version"], "007");
    assert_eq!(status["structuredContent"]["search"]["mode"], "body");
    assert_eq!(status["structuredContent"]["ingestion_serving"], true);

    let query = call_tool(
        &client,
        &url,
        "query_logs",
        json!({
            "service_name": "checkout",
            "severity_text": "ERROR",
            "severity_number": 17,
            "trace_id": "abababababababababababababababab",
            "span_id": "cdcdcdcdcdcdcdcd",
            "text_query": "payment"
        }),
    )
    .await;
    assert_eq!(query["isError"], false, "{query}");
    let logs = query["structuredContent"]["logs"].as_array().unwrap();
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0]["body"], "payment declined");
    assert_eq!(logs[0]["attributes"]["binary"], "deadbeef");
    assert_eq!(logs[0]["resource"]["service_name"], "checkout");
    assert_eq!(logs[0]["scope"]["attributes"]["scope.attr"], "v");

    let empty = call_tool(
        &client,
        &url,
        "query_logs",
        json!({"service_name": "does-not-exist"}),
    )
    .await;
    assert_eq!(empty["isError"], false);
    assert_eq!(
        empty["structuredContent"]["logs"].as_array().unwrap().len(),
        0
    );

    let invalid = call_tool(
        &client,
        &url,
        "query_logs",
        json!({"start_time": "not-a-time"}),
    )
    .await;
    assert_eq!(invalid["isError"], true);
    assert_eq!(
        invalid["structuredContent"]["error"]["code"],
        "INVALID_ARGUMENT"
    );

    let id = logs[0]["id"].as_i64().unwrap();
    let record = call_tool(&client, &url, "get_log", json!({"id": id})).await;
    assert_eq!(record["isError"], false);
    assert_eq!(
        record["structuredContent"]["log"]["event_name"],
        "payment.failed"
    );
    assert_eq!(
        record["structuredContent"]["log"]["trace_id"],
        "abababababababababababababababab"
    );

    // Trace queries through MCP see the real gRPC-ingested span.
    let trace_services = call_tool(&client, &url, "list_trace_services", json!({})).await;
    assert_eq!(trace_services["isError"], false, "{trace_services}");
    assert_eq!(
        trace_services["structuredContent"]["services"][0]["span_count"],
        1
    );
    let span_query = call_tool(
        &client,
        &url,
        "query_spans",
        json!({
            "service_name": "checkout",
            "trace_id": "abababababababababababababababab",
            "name": "GET /orders",
            "status_code": 0
        }),
    )
    .await;
    assert_eq!(span_query["isError"], false, "{span_query}");
    let spans = span_query["structuredContent"]["spans"].as_array().unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0]["attributes"]["http.status"], 500);
    let span_id = spans[0]["id"].as_i64().unwrap();
    let span = call_tool(&client, &url, "get_span", json!({"id": span_id})).await;
    assert_eq!(span["isError"], false);
    assert_eq!(span["structuredContent"]["span"]["name"], "GET /orders");
    let trace = call_tool(
        &client,
        &url,
        "get_trace",
        json!({"trace_id": "abababababababababababababababab"}),
    )
    .await;
    assert_eq!(trace["isError"], false);
    assert_eq!(
        trace["structuredContent"]["spans"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let sql = call_tool(
        &client,
        &url,
        "query_sql",
        json!({"sql": "SELECT COUNT(*) AS logs FROM log_event"}),
    )
    .await;
    assert_eq!(sql["isError"], false, "{sql}");
    assert_eq!(sql["structuredContent"]["columns"][0], "logs");
    assert_eq!(sql["structuredContent"]["rows"][0][0], 1);
    let rejected = call_tool(
        &client,
        &url,
        "query_sql",
        json!({"sql": "DELETE FROM span"}),
    )
    .await;
    assert_eq!(rejected["isError"], true);

    // Span ingestion is unaffected by MCP queries; MCP exposes spans only
    // through the bounded read-only tools.
    traces_client
        .export(Request::new(trace_request()))
        .await
        .unwrap();
    assert_eq!(db::count_all_spans(&db_path).unwrap(), 2);
    let status_after = call_tool(&client, &url, "get_sink_status", json!({})).await;
    assert_eq!(status_after["structuredContent"]["log_count"], 1);
    assert_eq!(status_after["structuredContent"]["span_count"], 2);

    // Concurrent MCP queries while ingesting both logs and spans.
    let client_for_tasks = client.clone();
    let url_for_tasks = url.clone();
    let mut query_tasks = Vec::new();
    for _ in 0..4 {
        let client = client_for_tasks.clone();
        let url = url_for_tasks.clone();
        query_tasks.push(tokio::spawn(async move {
            for _ in 0..5 {
                let result = call_tool(&client, &url, "query_logs", json!({"limit": 10})).await;
                assert_eq!(result["isError"], false);
            }
        }));
    }
    for _ in 0..10 {
        logs_client
            .export(Request::new(log_request()))
            .await
            .unwrap();
        traces_client
            .export(Request::new(trace_request()))
            .await
            .unwrap();
    }
    for task in query_tasks {
        task.await.unwrap();
    }
    assert_eq!(db::count_all_log_events(&db_path).unwrap(), 11);
    assert_eq!(db::count_all_spans(&db_path).unwrap(), 12);

    server.shutdown().await.unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
}
