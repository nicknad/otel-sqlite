use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use otel_sqlite_ingress::TlsConfig;
use otel_sqlite_ingress::auth::TokenFileVault;
use otel_sqlite_storage::read::{ReadOnlyConfig, ReadOnlyStore};
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, ListToolsResult, PaginatedRequestParams,
    ServerCapabilities, ServerConfig, Tool, ToolAnnotations,
};
use rmcp::service::RequestContext;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData, RoleServer};
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

use crate::config::McpConfig;
use crate::tools::{
    McpState, ServingProbe, ToolError, empty_arguments, get_log, get_sink_status, get_span,
    get_trace, list_services, list_trace_services, query_logs, query_spans, query_sql, tool_error,
};

const MAX_REQUEST_BODY_BYTES: usize = 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum McpError {
    #[error("invalid MCP configuration: {0}")]
    Config(#[from] crate::config::McpConfigError),
    #[error("failed to load MCP bearer token file: {0}")]
    Auth(String),
    #[error("failed to open MCP read-only storage: {0}")]
    Storage(String),
    #[error("failed to bind MCP listener: {0}")]
    Bind(String),
    #[error("invalid MCP TLS material: {0}")]
    Tls(String),
    #[error("MCP server stopped unexpectedly: {0}")]
    Serve(String),
}

pub struct McpRuntime {
    state: Arc<McpState>,
    config: McpConfig,
    auth: Option<Arc<TokenFileVault>>,
}

#[derive(Clone)]
struct McpServer {
    state: Arc<McpState>,
}

impl McpServer {
    fn new(state: Arc<McpState>) -> Self {
        Self { state }
    }
}

impl ServerHandler for McpServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_instructions(
            "Read-only inspection of OpenTelemetry logs and traces stored by otel-sqlite. \
             Exposes list_services, get_sink_status, query_logs, get_log, \
             list_trace_services, query_spans, get_span, get_trace and query_sql. \
             Results are bounded; paginated queries use opaque keyset cursors; \
             query_sql only permits read-only SELECT statements.",
        )
    }

    fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> impl std::future::Future<Output = Result<ListToolsResult, ErrorData>> + Send + '_ {
        std::future::ready(Ok(ListToolsResult::with_all_items(tool_definitions(
            &self.state.config,
        ))))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let arguments = request.arguments.as_ref();
        let tool_name: &'static str = match request.name.as_ref() {
            "list_services" => "list_services",
            "get_sink_status" => "get_sink_status",
            "query_logs" => "query_logs",
            "get_log" => "get_log",
            "list_trace_services" => "list_trace_services",
            "query_spans" => "query_spans",
            "get_span" => "get_span",
            "get_trace" => "get_trace",
            "query_sql" => "query_sql",
            _ => "unknown",
        };
        let result = match request.name.as_ref() {
            "list_services" => match empty_arguments(arguments) {
                Ok(()) => list_services(&self.state).await,
                Err(error) => Err(error),
            },
            "get_sink_status" => match empty_arguments(arguments) {
                Ok(()) => get_sink_status(&self.state).await,
                Err(error) => Err(error),
            },
            "query_logs" => query_logs(&self.state, arguments).await,
            "get_log" => get_log(&self.state, arguments).await,
            "list_trace_services" => match empty_arguments(arguments) {
                Ok(()) => list_trace_services(&self.state).await,
                Err(error) => Err(error),
            },
            "query_spans" => query_spans(&self.state, arguments).await,
            "get_span" => get_span(&self.state, arguments).await,
            "get_trace" => get_trace(&self.state, arguments).await,
            "query_sql" => query_sql(&self.state, arguments).await,
            _ => Err(ToolError::new("INVALID_ARGUMENT", "unknown tool")),
        };
        Ok(match result {
            Ok(result) => result.into(),
            Err(error) => {
                tracing::warn!(
                    tool = tool_name,
                    code = error.code,
                    field = error.field.as_deref().unwrap_or(""),
                    "MCP tool call failed"
                );
                metrics::counter!(
                    "mcp_tool_errors_total",
                    "code" => error.code,
                    "tool" => tool_name
                )
                .increment(1);
                tool_error(error).into()
            }
        })
    }
}

fn schema(value: Value) -> Arc<Map<String, Value>> {
    Arc::new(value.as_object().cloned().unwrap_or_default())
}

fn read_only_annotations() -> ToolAnnotations {
    ToolAnnotations::new()
        .read_only(true)
        .destructive(false)
        .idempotent(true)
        .open_world(false)
}

fn tool_definitions(config: &McpConfig) -> Vec<Tool> {
    let empty_schema = json!({
        "type": "object",
        "properties": {},
        "additionalProperties": false
    });
    let query_schema = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "service_name": {
                "type": "string",
                "minLength": 1,
                "description": "Exact resource service_name (empty service names are not addressable)."
            },
            "severity_text": {
                "type": "string",
                "minLength": 1,
                "description": "Exact stored severity text."
            },
            "severity_number": {
                "type": "integer",
                "minimum": 0,
                "maximum": 24,
                "description": "Exact OpenTelemetry severity number."
            },
            "trace_id": {
                "type": "string",
                "pattern": "^[0-9a-fA-F]{32}$",
                "description": "32 hexadecimal characters (16 bytes)."
            },
            "span_id": {
                "type": "string",
                "pattern": "^[0-9a-fA-F]{16}$",
                "description": "16 hexadecimal characters (8 bytes)."
            },
            "start_time": {
                "type": "string",
                "description": "Inclusive lower timestamp bound as an RFC 3339 date-time."
            },
            "end_time": {
                "type": "string",
                "description": "Exclusive upper timestamp bound as an RFC 3339 date-time."
            },
            "text_query": {
                "type": "string",
                "minLength": 1,
                "maxLength": config.max_text_query_bytes,
                "description": "FTS5 MATCH query evaluated against the installed log search index; rejected when search mode is off."
            },
            "limit": {
                "type": "integer",
                "minimum": 1,
                "maximum": config.max_limit,
                "default": config.default_limit,
                "description": "Maximum number of records to return."
            },
            "cursor": {
                "type": "string",
                "minLength": 1,
                "maxLength": 512,
                "description": "Opaque continuation cursor from a previous query_logs response."
            }
        }
    });
    let get_log_schema = json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["id"],
        "properties": {
            "id": {
                "type": "integer",
                "minimum": 1,
                "description": "Stable log_event.id identifier."
            }
        }
    });
    let query_spans_schema = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "service_name": {
                "type": "string",
                "minLength": 1,
                "description": "Exact resource service_name."
            },
            "name": {
                "type": "string",
                "minLength": 1,
                "description": "Exact span name."
            },
            "trace_id": {
                "type": "string",
                "pattern": "^[0-9a-fA-F]{32}$",
                "description": "32 hexadecimal characters (16 bytes)."
            },
            "span_id": {
                "type": "string",
                "pattern": "^[0-9a-fA-F]{16}$",
                "description": "16 hexadecimal characters (8 bytes)."
            },
            "status_code": {
                "type": "integer",
                "minimum": 0,
                "maximum": 2,
                "description": "OTLP status code: 0 unset, 1 ok, 2 error."
            },
            "start_time": {
                "type": "string",
                "description": "Inclusive lower bound on span start time as an RFC 3339 date-time."
            },
            "end_time": {
                "type": "string",
                "description": "Exclusive upper bound on span start time as an RFC 3339 date-time."
            },
            "order": {
                "type": "string",
                "enum": ["newest", "oldest", "asc", "desc"],
                "description": "Order by span start time and id; newest is the default."
            },
            "limit": {
                "type": "integer",
                "minimum": 1,
                "maximum": config.max_limit,
                "default": config.default_limit,
                "description": "Maximum number of spans to return."
            },
            "cursor": {
                "type": "string",
                "minLength": 1,
                "maxLength": 512,
                "description": "Opaque continuation cursor from a previous query_spans response."
            }
        }
    });
    let get_span_schema = json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["id"],
        "properties": {
            "id": {
                "type": "integer",
                "minimum": 1,
                "description": "Stable span.id identifier."
            }
        }
    });
    let get_trace_schema = json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["trace_id"],
        "properties": {
            "trace_id": {
                "type": "string",
                "pattern": "^[0-9a-fA-F]{32}$",
                "description": "32 hexadecimal characters (16 bytes)."
            },
            "limit": {
                "type": "integer",
                "minimum": 1,
                "maximum": config.max_limit,
                "default": config.default_limit,
                "description": "Maximum number of spans to return."
            },
            "cursor": {
                "type": "string",
                "minLength": 1,
                "maxLength": 512,
                "description": "Opaque continuation cursor from a previous get_trace response."
            }
        }
    });
    let query_sql_schema = json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["sql"],
        "properties": {
            "sql": {
                "type": "string",
                "minLength": 1,
                "maxLength": config.max_sql_bytes,
                "description": "One read-only SQL statement (SELECT/WITH/EXPLAIN). Writes, DDL, PRAGMA, ATTACH/DETACH and transactions are denied by a SQLite authorizer."
            },
            "limit": {
                "type": "integer",
                "minimum": 1,
                "maximum": config.max_limit,
                "default": config.default_limit,
                "description": "Maximum number of result rows."
            }
        }
    });
    let annotations = read_only_annotations();
    vec![
        Tool::new(
            "list_services",
            "List distinct log resources and their service names, resource attributes, \
             log counts, timestamp ranges and instrumentation scopes.",
            schema(empty_schema),
        )
        .annotate(annotations.clone()),
        Tool::new(
            "get_sink_status",
            "Return read-only storage and search-index status for logs and traces.",
            schema(json!({
                "type": "object",
                "properties": {},
                "additionalProperties": false
            })),
        )
        .annotate(annotations.clone()),
        Tool::new(
            "query_logs",
            "Query stored log records with structured filters and deterministic keyset pagination.",
            schema(query_schema),
        )
        .annotate(annotations.clone()),
        Tool::new(
            "get_log",
            "Return one complete log record by its stable log_event.id.",
            schema(get_log_schema),
        )
        .annotate(annotations.clone()),
        Tool::new(
            "list_trace_services",
            "List distinct span resources and their service names, resource attributes, \
             span counts, timestamp ranges and instrumentation scopes.",
            schema(json!({
                "type": "object",
                "properties": {},
                "additionalProperties": false
            })),
        )
        .annotate(annotations.clone()),
        Tool::new(
            "query_spans",
            "Query stored spans with structured filters and deterministic keyset pagination.",
            schema(query_spans_schema),
        )
        .annotate(annotations.clone()),
        Tool::new(
            "get_span",
            "Return one complete span by its stable span.id.",
            schema(get_span_schema),
        )
        .annotate(annotations.clone()),
        Tool::new(
            "get_trace",
            "Return all spans of one trace in chronological order, with pagination.",
            schema(get_trace_schema),
        )
        .annotate(annotations.clone()),
        Tool::new(
            "query_sql",
            "Execute one read-only SQL SELECT statement with bounded rows/bytes. \
             Non-read statements are rejected by SQLite authorization.",
            schema(query_sql_schema),
        )
        .annotate(annotations),
    ]
}

struct HttpState {
    config: McpConfig,
    auth: Option<Arc<TokenFileVault>>,
    concurrency: Arc<Semaphore>,
}

fn http_error(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        Json(json!({ "error": { "code": code, "message": message } })),
    )
        .into_response()
}

async fn auth_and_limit_middleware(
    State(state): State<Arc<HttpState>>,
    request: Request,
    next: Next,
) -> Response {
    let started = std::time::Instant::now();
    let response = handle_mcp_request(state, request, next).await;
    let status = response.status().as_u16().to_string();
    metrics::counter!("mcp_requests_total", "status" => status.clone()).increment(1);
    metrics::histogram!("mcp_request_duration_seconds", "status" => status)
        .record(started.elapsed().as_secs_f64());
    response
}

async fn handle_mcp_request(state: Arc<HttpState>, request: Request, next: Next) -> Response {
    if let Some(vault) = &state.auth {
        let authorized = request
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| vault.verify_authorization_header(value));
        if !authorized {
            tracing::warn!("MCP request rejected: authentication failed");
            metrics::counter!("mcp_auth_failures_total").increment(1);
            return (
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, "Bearer")],
                Json(json!({
                    "error": {
                        "code": "UNAUTHENTICATED",
                        "message": "authentication required"
                    }
                })),
            )
                .into_response();
        }
    }

    let permit = match tokio::time::timeout(
        state.config.request_timeout,
        state.concurrency.clone().acquire_owned(),
    )
    .await
    {
        Ok(Ok(permit)) => permit,
        Ok(Err(_)) => {
            tracing::warn!("MCP request rejected: server is shutting down");
            metrics::counter!("mcp_request_rejections_total", "reason" => "shutdown").increment(1);
            return http_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "RESOURCE_LIMIT_EXCEEDED",
                "server is shutting down",
            );
        }
        Err(_) => {
            tracing::warn!("MCP request rejected: concurrency limit reached");
            metrics::counter!("mcp_request_rejections_total", "reason" => "concurrency")
                .increment(1);
            return http_error(
                StatusCode::TOO_MANY_REQUESTS,
                "RESOURCE_LIMIT_EXCEEDED",
                "too many concurrent requests",
            );
        }
    };

    let response = if let Ok(response) =
        tokio::time::timeout(state.config.request_timeout, next.run(request)).await
    {
        response
    } else {
        tracing::warn!("MCP request timed out");
        metrics::counter!("mcp_request_rejections_total", "reason" => "timeout").increment(1);
        http_error(
            StatusCode::GATEWAY_TIMEOUT,
            "QUERY_TIMEOUT",
            "request timed out",
        )
    };
    drop(permit);
    response
}

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok" }))
}

fn build_router(
    state: Arc<McpState>,
    auth: Option<Arc<TokenFileVault>>,
    cancellation: CancellationToken,
    config: &McpConfig,
) -> Router {
    let mut streamable = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(cancellation);
    streamable.max_request_body_bytes = MAX_REQUEST_BODY_BYTES;
    if let Ok(addr) = config.socket_addr() {
        if addr.ip().is_unspecified() {
            // A wildcard listener can be addressed by any hostname; explicit
            // non-loopback exposure already passed the TLS/opt-in gate.
            streamable = streamable.disable_allowed_hosts();
        } else if !addr.ip().is_loopback() {
            let host = addr.ip().to_string();
            let authority = addr.to_string();
            streamable = streamable.with_allowed_hosts([
                "localhost".to_owned(),
                "127.0.0.1".to_owned(),
                "::1".to_owned(),
                host,
                authority,
            ]);
        }
    }

    let handler = McpServer::new(state.clone());
    let service = StreamableHttpService::new(
        move || Ok(handler.clone()),
        Arc::new(LocalSessionManager::default()),
        streamable,
    );
    let http_state = Arc::new(HttpState {
        config: config.clone(),
        auth,
        concurrency: Arc::new(Semaphore::new(config.max_connections)),
    });
    let mcp = Router::new()
        .route_service("/mcp", service)
        .layer(middleware::from_fn_with_state(
            http_state,
            auth_and_limit_middleware,
        ));
    Router::new().route("/healthz", get(health)).merge(mcp)
}

pub fn build_runtime(
    config: McpConfig,
    db_path: &std::path::Path,
    serving: Option<ServingProbe>,
) -> Result<Option<McpRuntime>, McpError> {
    if !config.enabled {
        return Ok(None);
    }
    config.validate()?;
    let auth = match &config.auth {
        Some(auth) => Some(
            TokenFileVault::open_with_reloader(&auth.token_file)
                .map_err(|error| McpError::Auth(error.to_string()))?,
        ),
        None => None,
    };
    let read_config = ReadOnlyConfig {
        max_connections: config.max_connections,
        busy_timeout: Duration::from_millis(250).min(config.statement_timeout),
        statement_timeout: config.statement_timeout,
        acquire_timeout: Duration::from_millis(500).min(config.request_timeout),
    };
    let store = ReadOnlyStore::open(db_path, read_config)
        .map_err(|error| McpError::Storage(error.to_string()))?;
    let state = Arc::new(McpState {
        store,
        config: config.clone(),
        serving,
    });
    Ok(Some(McpRuntime {
        state,
        config,
        auth,
    }))
}

fn load_rustls_config(tls: &TlsConfig) -> Result<Arc<rustls::ServerConfig>, McpError> {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};

    let cert_bytes = Zeroizing::new(
        std::fs::read(&tls.cert)
            .map_err(|error| McpError::Tls(format!("cannot read certificate: {error}")))?,
    );
    let key_bytes = Zeroizing::new(
        std::fs::read(&tls.key)
            .map_err(|error| McpError::Tls(format!("cannot read private key: {error}")))?,
    );
    let certs = CertificateDer::pem_slice_iter(cert_bytes.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| McpError::Tls(format!("invalid certificate PEM: {error}")))?;
    if certs.is_empty() {
        return Err(McpError::Tls(
            "certificate file contains no certificates".to_owned(),
        ));
    }
    let key = PrivateKeyDer::from_pem_slice(key_bytes.as_slice())
        .map_err(|error| McpError::Tls(format!("invalid private key PEM: {error}")))?;

    let builder = rustls::ServerConfig::builder();
    let mut config = if let Some(ca_path) = &tls.client_ca {
        let ca_bytes = Zeroizing::new(
            std::fs::read(ca_path)
                .map_err(|error| McpError::Tls(format!("cannot read client CA: {error}")))?,
        );
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(ca_bytes.as_slice()) {
            let cert =
                cert.map_err(|error| McpError::Tls(format!("invalid client CA PEM: {error}")))?;
            roots
                .add(cert)
                .map_err(|error| McpError::Tls(format!("invalid client CA: {error}")))?;
        }
        let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
            .build()
            .map_err(|error| McpError::Tls(format!("cannot build client verifier: {error}")))?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .map_err(|error| McpError::Tls(format!("invalid certificate/key pair: {error}")))?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|error| McpError::Tls(format!("invalid certificate/key pair: {error}")))?
    };
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

pub fn validate_tls_material(tls: &TlsConfig) -> Result<(), McpError> {
    load_rustls_config(tls).map(|_| ())
}

pub struct McpHandle {
    shutdown: CancellationToken,
    join: tokio::task::JoinHandle<Result<(), McpError>>,
}

impl Drop for McpHandle {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

impl McpHandle {
    pub fn cancellation_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    /// Signals shutdown without waiting. Used only as the synchronous drain
    /// fallback; normal callers use [`McpHandle::stop`].
    pub fn cancel(&self) {
        self.shutdown.cancel();
    }

    pub fn is_finished(&self) -> bool {
        self.join.is_finished()
    }

    /// Stops accepting traffic, waits up to the bounded grace window for
    /// active requests, then aborts the serving task if it did not stop.
    pub async fn stop(mut self, budget: Duration) -> Result<(), McpError> {
        self.shutdown.cancel();
        match tokio::time::timeout(budget, &mut self.join).await {
            Ok(Ok(result)) => result,
            Ok(Err(error)) => Err(McpError::Serve(error.to_string())),
            Err(_) => {
                self.join.abort();
                let _ = (&mut self.join).await;
                Err(McpError::Serve(
                    "server did not stop within shutdown budget".to_owned(),
                ))
            }
        }
    }
}

impl McpRuntime {
    pub fn state(&self) -> &McpState {
        &self.state
    }

    pub fn config(&self) -> &McpConfig {
        &self.config
    }

    pub fn start(self) -> Result<McpHandle, McpError> {
        let addr = self.config.socket_addr()?;
        let cancellation = CancellationToken::new();
        let router = build_router(
            Arc::clone(&self.state),
            self.auth.clone(),
            cancellation.clone(),
            &self.config,
        );
        let std_listener =
            std::net::TcpListener::bind(addr).map_err(|error| McpError::Bind(error.to_string()))?;
        let grace = self.config.request_timeout.min(Duration::from_secs(5));
        let shutdown = cancellation.clone();

        let join = if let Some(tls) = &self.config.tls {
            let rustls_config =
                axum_server::tls_rustls::RustlsConfig::from_config(load_rustls_config(tls)?);
            let server = axum_server::from_tcp_rustls(std_listener, rustls_config)
                .map_err(|error| McpError::Bind(error.to_string()))?;
            tokio::spawn(async move {
                let handle: axum_server::Handle<std::net::SocketAddr> = axum_server::Handle::new();
                let serve = server
                    .handle(handle.clone())
                    .serve(router.into_make_service());
                tokio::pin!(serve);
                tokio::select! {
                    result = &mut serve => {
                        result.map_err(|error| McpError::Serve(error.to_string()))
                    }
                    () = shutdown.cancelled() => {
                        handle.graceful_shutdown(Some(grace));
                        match tokio::time::timeout(grace, &mut serve).await {
                            Ok(result) => result.map_err(|error| McpError::Serve(error.to_string())),
                            Err(_) => Ok(()),
                        }
                    }
                }
            })
        } else {
            let server = axum_server::from_tcp(std_listener)
                .map_err(|error| McpError::Bind(error.to_string()))?;
            tokio::spawn(async move {
                let handle: axum_server::Handle<std::net::SocketAddr> = axum_server::Handle::new();
                let serve = server
                    .handle(handle.clone())
                    .serve(router.into_make_service());
                tokio::pin!(serve);
                tokio::select! {
                    result = &mut serve => {
                        result.map_err(|error| McpError::Serve(error.to_string()))
                    }
                    () = shutdown.cancelled() => {
                        handle.graceful_shutdown(Some(grace));
                        match tokio::time::timeout(grace, &mut serve).await {
                            Ok(result) => result.map_err(|error| McpError::Serve(error.to_string())),
                            Err(_) => Ok(()),
                        }
                    }
                }
            })
        };
        Ok(McpHandle {
            shutdown: cancellation,
            join,
        })
    }
}
