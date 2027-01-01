#![allow(clippy::unwrap_used)]

use std::time::Duration;

use otel_sqlite_mcp::{McpConfig, build_runtime};
use rusqlite::Connection;
use serde_json::{Value, json};

fn setup_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.db");
    let mut conn = Connection::open(&path).unwrap();
    otel_sqlite_storage::migrate_up_to(&mut conn, "007").unwrap();
    conn.execute_batch(
        "
        INSERT INTO resource (id, service_name, host_name, schema_url, attributes_json)
        VALUES ('r1', 'checkout', 'node-1', 'https://schema/resource', '{\"env\":\"prod\"}');
        INSERT INTO log_event (
            resource_id, timestamp_ns, observed_timestamp_ns, severity_number, severity_text,
            trace_id, span_id, body, event_name, flags, dropped_attributes_count,
            scope_name, scope_version, scope_attributes_json, scope_schema_url, attributes_json
        ) VALUES
            ('r1', 100, 101, 17, 'ERROR', X'0123456789abcdef0123456789abcdef',
             X'0123456789abcdef', 'payment failed', 'order.failed', 1, 0,
             'lib-a', '1.0.0', '{\"scope\":\"attr\"}', 'https://schema/scope',
             '{\"bytes\":\"deadbeef\",\"nested\":{\"n\":1}}'),
            ('r1', 200, 201, 9, 'INFO', NULL, NULL, 'payment ok', NULL, 0, 0,
             'lib-a', '1.0.0', '{\"scope\":\"attr\"}', 'https://schema/scope', '{}');
        ",
    )
    .unwrap();
    (dir, path)
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

async fn post(
    client: &reqwest::Client,
    url: &str,
    body: Value,
    token: Option<&str>,
) -> reqwest::Response {
    let mut request = client
        .post(url)
        .header("Content-Type", "application/json")
        .header("Accept", "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2025-06-18")
        .json(&body);
    if let Some(token) = token {
        request = request.header("Authorization", format!("Bearer {token}"));
    }
    request.send().await.unwrap()
}

async fn json_response(response: reqwest::Response) -> Value {
    let status = response.status();
    let text = response.text().await.unwrap();
    assert!(status.is_success(), "HTTP {status}: {text}");
    serde_json::from_str(&text).unwrap_or_else(|_| panic!("not JSON: {text}"))
}

async fn call_tool(client: &reqwest::Client, url: &str, name: &str, args: Value) -> Value {
    let response = post(
        client,
        url,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": name, "arguments": args }
        }),
        None,
    )
    .await;
    let body = json_response(response).await;
    body["result"].clone()
}

#[tokio::test]
async fn mcp_http_lists_and_queries_logs() {
    let (_dir, db_path) = setup_db();
    let port = free_port();
    let config = McpConfig {
        enabled: true,
        listen_address: format!("127.0.0.1:{port}"),
        ..McpConfig::default()
    };
    let runtime = build_runtime(config, &db_path, None).unwrap().unwrap();
    let handle = runtime.start().unwrap();
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{port}/mcp");

    let health = client
        .get(format!("http://127.0.0.1:{port}/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), 200);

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
                "clientInfo": {"name": "test", "version": "1"}
            }
        }),
        None,
    )
    .await;
    let init_body = json_response(init).await;
    assert_eq!(init_body["result"]["protocolVersion"], "2025-06-18");

    let list = post(
        &client,
        &url,
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
        None,
    )
    .await;
    let list_body = json_response(list).await;
    let names: Vec<&str> = list_body["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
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

    let services = call_tool(&client, &url, "list_services", json!({})).await;
    assert_eq!(services["isError"], false);
    let services_json = &services["structuredContent"];
    assert_eq!(services_json["services"][0]["service_name"], "checkout");
    assert_eq!(services_json["services"][0]["log_count"], 2);

    let status = call_tool(&client, &url, "get_sink_status", json!({})).await;
    assert_eq!(status["structuredContent"]["log_count"], 2);
    assert_eq!(status["structuredContent"]["search"]["mode"], "body");

    let query = call_tool(
        &client,
        &url,
        "query_logs",
        json!({"service_name": "checkout", "limit": 1}),
    )
    .await;
    assert_eq!(query["isError"], false);
    let page = &query["structuredContent"];
    assert_eq!(page["logs"].as_array().unwrap().len(), 1);
    assert_eq!(page["has_more"], true);
    assert_eq!(page["logs"][0]["body"], "payment ok");
    let cursor = page["next_cursor"].as_str().unwrap().to_owned();

    let query2 = call_tool(
        &client,
        &url,
        "query_logs",
        json!({"service_name": "checkout", "limit": 1, "cursor": cursor}),
    )
    .await;
    let page2 = &query2["structuredContent"];
    assert_eq!(page2["logs"][0]["body"], "payment failed");

    let get = call_tool(&client, &url, "get_log", json!({"id": 1})).await;
    assert_eq!(get["isError"], false);
    assert_eq!(get["structuredContent"]["log"]["body"], "payment failed");
    assert_eq!(
        get["structuredContent"]["log"]["trace_id"],
        "0123456789abcdef0123456789abcdef"
    );
    assert_eq!(
        get["structuredContent"]["log"]["attributes"]["bytes"],
        "deadbeef"
    );

    let missing = call_tool(&client, &url, "get_log", json!({"id": 99})).await;
    assert_eq!(missing["isError"], true);
    assert_eq!(missing["structuredContent"]["error"]["code"], "NOT_FOUND");

    let bad = call_tool(&client, &url, "query_logs", json!({"trace_id": "zz"})).await;
    assert_eq!(bad["isError"], true);
    assert_eq!(
        bad["structuredContent"]["error"]["code"],
        "INVALID_ARGUMENT"
    );

    handle.stop(Duration::from_secs(2)).await.unwrap();
}

fn setup_full_search_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("full.db");
    let mut conn = Connection::open(&path).unwrap();
    otel_sqlite_storage::migrate_up_to(&mut conn, "007").unwrap();
    conn.execute_batch(
        "
        DROP TRIGGER logs_fts_ai;
        DROP TRIGGER logs_fts_ad;
        DROP TABLE logs_fts;
        CREATE VIRTUAL TABLE logs_fts USING fts5(
            body, service_name, host_name, severity_text, event_name, scope_name,
            tokenize = 'unicode61 remove_diacritics 2',
            content = '',
            contentless_delete = 1
        );
        CREATE TRIGGER logs_fts_ai AFTER INSERT ON log_event BEGIN
            INSERT INTO logs_fts (rowid, body, service_name, host_name, severity_text, event_name, scope_name)
            SELECT new.id, COALESCE(new.body, ''), COALESCE(lr.service_name, ''),
                   COALESCE(lr.host_name, ''), COALESCE(new.severity_text, ''),
                   COALESCE(new.event_name, ''), COALESCE(new.scope_name, '')
              FROM resource AS lr WHERE lr.id = new.resource_id;
        END;
        CREATE TRIGGER logs_fts_ad AFTER DELETE ON log_event BEGIN
            DELETE FROM logs_fts WHERE rowid = old.id;
        END;
        UPDATE search_index_state SET mode = 'full', status = 'ready', last_rowid = 0, rebuild_until = NULL WHERE id = 1;
        INSERT INTO resource (id, service_name, host_name, schema_url, attributes_json)
        VALUES ('r1', 'checkout', 'node-1', NULL, '{}');
        INSERT INTO log_event (
            resource_id, timestamp_ns, observed_timestamp_ns, severity_number, severity_text,
            body, scope_name, attributes_json
        ) VALUES ('r1', 100, 101, 17, 'ERROR', 'payment declined', 'lib-a', '{}');
        ",
    )
    .unwrap();
    (dir, path)
}

#[tokio::test]
async fn mcp_http_respects_search_modes_and_rejects_bad_arguments() {
    let (dir, path) = setup_full_search_db();
    let port = free_port();
    let config = McpConfig {
        enabled: true,
        listen_address: format!("127.0.0.1:{port}"),
        ..McpConfig::default()
    };
    let runtime = build_runtime(config, &path, None).unwrap().unwrap();
    let handle = runtime.start().unwrap();
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{port}/mcp");

    // full mode indexes resource service_name as well as body.
    let full = call_tool(
        &client,
        &url,
        "query_logs",
        json!({"text_query": "checkout"}),
    )
    .await;
    assert_eq!(full["isError"], false, "{full}");
    assert_eq!(
        full["structuredContent"]["logs"][0]["body"],
        "payment declined"
    );
    let status = call_tool(&client, &url, "get_sink_status", json!({})).await;
    assert_eq!(status["structuredContent"]["search"]["mode"], "full");

    // Turning the installed mode off makes text search an explicit
    // unsupported operation, never a table scan.
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute(
            "UPDATE search_index_state SET mode = 'off', status = 'ready', last_rowid = 0, rebuild_until = NULL WHERE id = 1",
            [],
        )
        .unwrap();
    }
    let off = call_tool(
        &client,
        &url,
        "query_logs",
        json!({"text_query": "checkout"}),
    )
    .await;
    assert_eq!(off["isError"], true);
    assert_eq!(
        off["structuredContent"]["error"]["code"],
        "UNSUPPORTED_OPERATION"
    );

    for args in [
        json!({"limit": 0}),
        json!({"limit": 10001}),
        json!({"severity_number": 25}),
        json!({"trace_id": "zz"}),
        json!({"span_id": "1234"}),
        json!({"start_time": "bad"}),
        json!({"start_time": "2024-01-02T00:00:00Z", "end_time": "2024-01-01T00:00:00Z"}),
        json!({"text_query": "   "}),
        json!({"cursor": "not-a-cursor"}),
        json!({"unknown": true}),
    ] {
        let result = call_tool(&client, &url, "query_logs", args.clone()).await;
        assert_eq!(result["isError"], true, "args {args}: {result}");
        assert_eq!(
            result["structuredContent"]["error"]["code"], "INVALID_ARGUMENT",
            "args {args}: {result}"
        );
    }
    let unknown_tool = call_tool(&client, &url, "query_sql", json!({})).await;
    assert_eq!(unknown_tool["isError"], true);
    assert_eq!(
        unknown_tool["structuredContent"]["error"]["code"],
        "INVALID_ARGUMENT"
    );
    let unknown_field = call_tool(&client, &url, "list_services", json!({"x": 1})).await;
    assert_eq!(unknown_field["isError"], true);

    let select = call_tool(
        &client,
        &url,
        "query_sql",
        json!({"sql": "SELECT id, body, attributes_json AS attrs FROM log_event ORDER BY id"}),
    )
    .await;
    assert_eq!(select["isError"], false, "{select}");
    assert_eq!(select["structuredContent"]["columns"][0], "id");
    assert_eq!(
        select["structuredContent"]["rows"][0][1],
        "payment declined"
    );
    assert_eq!(select["structuredContent"]["rows"][0][2], "{}");
    for sql in [
        "DELETE FROM log_event",
        "INSERT INTO resource (id, service_name) VALUES ('x','x')",
        "CREATE TABLE injected (id INTEGER)",
        "DROP TABLE span",
        "PRAGMA table_info(log_event)",
        "ATTACH DATABASE 'x.db' AS other",
        "DETACH DATABASE main",
        "BEGIN IMMEDIATE",
        "SELECT 1; DELETE FROM log_event",
        "SELECT randomblob(100000000)",
        "SELECT * FROM pragma_table_info('log_event')",
    ] {
        let rejected = call_tool(&client, &url, "query_sql", json!({"sql": sql})).await;
        assert_eq!(rejected["isError"], true, "sql `{sql}`: {rejected}");
        assert_eq!(
            rejected["structuredContent"]["error"]["code"], "INVALID_ARGUMENT",
            "sql `{sql}`: {rejected}"
        );
    }

    handle.stop(Duration::from_secs(2)).await.unwrap();
    drop(dir);
}

#[tokio::test]
async fn mcp_shutdown_is_bounded_with_active_requests() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("busy.db");
    let mut conn = Connection::open(&path).unwrap();
    otel_sqlite_storage::migrate_up_to(&mut conn, "007").unwrap();
    conn.execute_batch(
        "INSERT INTO resource (id, service_name, attributes_json) VALUES ('r', 'svc', '{}');",
    )
    .unwrap();
    {
        let tx = conn.transaction().unwrap();
        for i in 0..3000_i64 {
            tx.execute(
                "INSERT INTO log_event (resource_id, timestamp_ns, observed_timestamp_ns, severity_number, body, attributes_json)
                 VALUES ('r', ?1, ?1, 9, ?2, '{}')",
                rusqlite::params![i, format!("record-{i}-{}", "x".repeat(200))],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }
    drop(conn);
    let port = free_port();
    let config = McpConfig {
        enabled: true,
        listen_address: format!("127.0.0.1:{port}"),
        max_response_bytes: 8 * 1024 * 1024,
        ..McpConfig::default()
    };
    let runtime = build_runtime(config, &path, None).unwrap().unwrap();
    let handle = runtime.start().unwrap();
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{port}/mcp");
    let request = tokio::spawn({
        let client = client.clone();
        let url = url.clone();
        async move {
            let _ = client
                .post(url)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", "2025-06-18")
                .json(&json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "query_logs", "arguments": {"limit": 1000}}
                }))
                .send()
                .await;
        }
    });
    tokio::time::sleep(Duration::from_millis(2)).await;
    let started = std::time::Instant::now();
    handle.stop(Duration::from_secs(2)).await.unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "shutdown must respect the configured budget"
    );
    let _ = request.await;
}

#[tokio::test]
async fn mcp_tls_listener_serves_https_and_rejects_invalid_material() {
    let (dir, db_path) = setup_db();
    let key = rcgen::KeyPair::generate().unwrap();
    let params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    let cert = params.self_signed(&key).unwrap();
    let cert_path = dir.path().join("server.pem");
    let key_path = dir.path().join("server.key");
    std::fs::write(&cert_path, cert.pem()).unwrap();
    std::fs::write(&key_path, key.serialize_pem()).unwrap();
    let tls = otel_sqlite_ingress::TlsConfig {
        cert: cert_path,
        key: key_path,
        client_ca: None,
    };
    otel_sqlite_mcp::validate_tls_material(&tls).expect("valid TLS material parses");
    let bad_dir = tempfile::tempdir().unwrap();
    let bad_cert = bad_dir.path().join("bad.pem");
    let bad_key = bad_dir.path().join("bad.key");
    std::fs::write(&bad_cert, "not a certificate").unwrap();
    std::fs::write(&bad_key, "not a key").unwrap();
    assert!(
        otel_sqlite_mcp::validate_tls_material(&otel_sqlite_ingress::TlsConfig {
            cert: bad_cert,
            key: bad_key,
            client_ca: None,
        })
        .is_err()
    );

    let port = free_port();
    let config = McpConfig {
        enabled: true,
        listen_address: format!("127.0.0.1:{port}"),
        tls: Some(tls),
        ..McpConfig::default()
    };
    let runtime = build_runtime(config, &db_path, None).unwrap().unwrap();
    let handle = runtime.start().unwrap();
    let client = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .build()
        .unwrap();
    let health = client
        .get(format!("https://127.0.0.1:{port}/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), 200);
    handle.stop(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn mcp_http_enforces_bearer_auth_but_not_healthz() {
    let (dir, db_path) = setup_db();
    let token_path = dir.path().join("tokens.txt");
    std::fs::write(&token_path, "secret-token\n").unwrap();
    let port = free_port();
    let config = McpConfig {
        enabled: true,
        listen_address: format!("127.0.0.1:{port}"),
        auth: Some(otel_sqlite_ingress::AuthConfig {
            token_file: token_path,
        }),
        ..McpConfig::default()
    };
    let runtime = build_runtime(config, &db_path, None).unwrap().unwrap();
    let handle = runtime.start().unwrap();
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{port}/mcp");

    let health = client
        .get(format!("http://127.0.0.1:{port}/healthz"))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), 200);

    let unauthorized = post(
        &client,
        &url,
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}),
        None,
    )
    .await;
    assert_eq!(unauthorized.status(), 401);

    let wrong = post(
        &client,
        &url,
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}),
        Some("wrong-token"),
    )
    .await;
    assert_eq!(wrong.status(), 401);

    let authorized = post(
        &client,
        &url,
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}),
        Some("secret-token"),
    )
    .await;
    assert_eq!(authorized.status(), 200);
    handle.stop(Duration::from_secs(2)).await.unwrap();
}
