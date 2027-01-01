use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use chrono::{DateTime, SecondsFormat, Utc};
use otel_sqlite_storage::read::{
    LogCursor, LogQueryPage, LogReadQuery, LogRecordView, ReadCancellation, ReadError,
    ReadOnlyStore, ServiceList, SinkStatus, SpanCursor, SpanQueryPage, SpanReadOrder,
    SpanReadQuery, SpanRecordView, SqlCell, SqlQueryResult, TraceServiceList,
};
use rmcp::model::CallToolResult;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::config::McpConfig;

const CURSOR_VERSION: u8 = 1;
const MAX_CURSOR_BYTES: usize = 512;

pub type ServingProbe = Arc<dyn Fn() -> bool + Send + Sync>;

#[derive(Clone)]
pub struct McpState {
    pub store: ReadOnlyStore,
    pub config: McpConfig,
    pub serving: Option<ServingProbe>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolError {
    pub code: &'static str,
    pub message: String,
    pub field: Option<String>,
}

impl ToolError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            field: None,
        }
    }

    pub fn field(mut self, field: &str) -> Self {
        self.field = Some(field.to_owned());
        self
    }

    pub fn invalid(field: &str, message: impl Into<String>) -> Self {
        Self::new("INVALID_ARGUMENT", message).field(field)
    }

    pub fn internal() -> Self {
        Self::new("INTERNAL_ERROR", "an internal error occurred")
    }

    pub fn from_read(error: ReadError) -> Self {
        match error {
            ReadError::Invalid(message) => Self::new("INVALID_ARGUMENT", message),
            ReadError::Unsupported(message) => Self::new("UNSUPPORTED_OPERATION", message),
            ReadError::NotFound => Self::new("NOT_FOUND", "record not found"),
            ReadError::Timeout => Self::new("QUERY_TIMEOUT", "query timed out"),
            ReadError::ResourceLimit(message) => Self::new("RESOURCE_LIMIT_EXCEEDED", message),
            ReadError::DatabaseUnavailable => {
                Self::new("DATABASE_UNAVAILABLE", "database is unavailable")
            }
        }
    }

    pub fn to_result(&self) -> CallToolResult {
        let mut error = serde_json::Map::new();
        error.insert("code".to_owned(), Value::String(self.code.to_owned()));
        error.insert("message".to_owned(), Value::String(self.message.clone()));
        if let Some(field) = &self.field {
            error.insert("field".to_owned(), Value::String(field.clone()));
        }
        CallToolResult::structured_error(json!({ "error": error }))
    }
}

pub fn tool_success(value: Value) -> CallToolResult {
    CallToolResult::structured(value)
}

pub fn tool_error(error: ToolError) -> CallToolResult {
    error.to_result()
}

struct CancelOnDrop(ReadCancellation);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

async fn run_read<T, F>(state: &McpState, operation: F) -> Result<T, ToolError>
where
    T: Send + 'static,
    F: FnOnce(ReadOnlyStore, ReadCancellation, Instant) -> Result<T, ReadError> + Send + 'static,
{
    let request_budget = state.config.request_timeout;
    let statement_budget = state.config.statement_timeout.min(request_budget);
    let deadline = Instant::now()
        .checked_add(statement_budget)
        .unwrap_or_else(Instant::now);
    let cancel = ReadCancellation::new();
    let _cancel_guard = CancelOnDrop(cancel.clone());
    let task_cancel = cancel.clone();
    let store = state.store.clone();
    let mut task = tokio::task::spawn_blocking(move || operation(store, task_cancel, deadline));

    match tokio::time::timeout(request_budget, &mut task).await {
        Ok(Ok(result)) => result.map_err(ToolError::from_read),
        Ok(Err(join_error)) => {
            tracing::error!(error = %join_error, "mcp read task failed");
            Err(ToolError::internal())
        }
        Err(_) => {
            cancel.cancel();
            let _ = tokio::time::timeout(Duration::from_millis(500), &mut task).await;
            Err(ToolError::new("QUERY_TIMEOUT", "query timed out"))
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct QueryLogsArgs {
    service_name: Option<String>,
    severity_text: Option<String>,
    severity_number: Option<i64>,
    trace_id: Option<String>,
    span_id: Option<String>,
    start_time: Option<String>,
    end_time: Option<String>,
    text_query: Option<String>,
    limit: Option<i64>,
    cursor: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GetLogArgs {
    id: Option<i64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct QuerySpansArgs {
    service_name: Option<String>,
    name: Option<String>,
    trace_id: Option<String>,
    span_id: Option<String>,
    status_code: Option<i64>,
    start_time: Option<String>,
    end_time: Option<String>,
    limit: Option<i64>,
    order: Option<String>,
    cursor: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GetSpanArgs {
    id: Option<i64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GetTraceArgs {
    trace_id: Option<String>,
    limit: Option<i64>,
    cursor: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct QuerySqlArgs {
    sql: Option<String>,
    limit: Option<i64>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorPayload {
    v: u8,
    timestamp_ns: i64,
    id: i64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SpanCursorPayload {
    v: u8,
    start_time_ns: i64,
    id: i64,
    order: String,
}

pub fn empty_arguments(args: Option<&serde_json::Map<String, Value>>) -> Result<(), ToolError> {
    if let Some(args) = args
        && !args.is_empty()
    {
        return Err(ToolError::invalid(
            "arguments",
            "this tool takes no arguments",
        ));
    }
    Ok(())
}

fn parse_args<T: for<'de> Deserialize<'de>>(
    args: Option<&serde_json::Map<String, Value>>,
) -> Result<T, ToolError> {
    let value = match args {
        Some(args) => Value::Object(args.clone()),
        None => Value::Object(serde_json::Map::new()),
    };
    serde_json::from_value(value).map_err(|error| {
        ToolError::invalid("arguments", format!("invalid tool arguments: {error}"))
    })
}

pub async fn list_services(state: &McpState) -> Result<CallToolResult, ToolError> {
    let limit = state.config.max_limit;
    let max_bytes = state.config.max_response_bytes;
    let list: ServiceList = run_read(state, move |store, cancel, deadline| {
        store.list_services(limit, max_bytes, &cancel, deadline)
    })
    .await?;
    let services: Vec<Value> = list
        .services
        .into_iter()
        .map(|service| {
            let scopes: Vec<Value> = service
                .scopes
                .into_iter()
                .map(|scope| {
                    json!({
                        "name": scope.name,
                        "version": scope.version,
                        "schema_url": scope.schema_url,
                        "attributes": parse_json_value(&scope.attributes_json),
                    })
                })
                .collect();
            json!({
                "service_name": service.service_name,
                "resource_id": service.resource_id,
                "host_name": service.host_name,
                "resource_schema_url": service.schema_url,
                "resource_attributes": parse_json_value(&service.attributes_json),
                "earliest_timestamp_ns": service.earliest_timestamp_ns,
                "latest_timestamp_ns": service.latest_timestamp_ns,
                "log_count": service.log_count,
                "scopes": scopes,
            })
        })
        .collect();
    Ok(tool_success(json!({
        "services": services,
        "truncated": list.truncated,
    })))
}

pub async fn get_sink_status(state: &McpState) -> Result<CallToolResult, ToolError> {
    let status: SinkStatus = run_read(state, move |store, cancel, deadline| {
        store.sink_status(&cancel, deadline)
    })
    .await?;
    let schema_version = status.schema.applied.iter().max().cloned();
    let schema_current = status.schema.pending.is_empty() && !status.schema.newer_than_binary;
    let search = status.search.map_or_else(
        || {
            json!({
                "mode": null,
                "status": null,
                "indexed_through": null,
                "fts_available": false,
            })
        },
        |search| {
            json!({
                "mode": search.mode.as_str(),
                "status": search.status.as_str(),
                "indexed_through": search.indexed_through,
                "fts_available": search.mode.enabled() && status.fts_table_present,
            })
        },
    );
    let ingestion_serving = state.serving.as_ref().map(|probe| probe());
    Ok(tool_success(json!({
        "database_read_available": true,
        "log_count": status.log_count,
        "log_count_capped": status.log_count_capped,
        "earliest_timestamp_ns": status.earliest_timestamp_ns,
        "latest_timestamp_ns": status.latest_timestamp_ns,
        "span_count": status.span_count,
        "span_count_capped": status.span_count_capped,
        "earliest_span_start_time_ns": status.earliest_span_start_time_ns,
        "latest_span_start_time_ns": status.latest_span_start_time_ns,
        "schema_version": schema_version,
        "latest_known_schema_version": status.latest_known_schema_version,
        "schema_current": schema_current,
        "search": search,
        "ingestion_serving": ingestion_serving,
    })))
}

pub async fn query_logs(
    state: &McpState,
    args: Option<&serde_json::Map<String, Value>>,
) -> Result<CallToolResult, ToolError> {
    let args: QueryLogsArgs = parse_args(args)?;
    if args.service_name.as_deref().is_some_and(str::is_empty) {
        return Err(ToolError::invalid(
            "service_name",
            "service_name must not be empty",
        ));
    }
    if args.severity_text.as_deref().is_some_and(str::is_empty) {
        return Err(ToolError::invalid(
            "severity_text",
            "severity_text must not be empty",
        ));
    }
    let severity_number = match args.severity_number {
        Some(value) if !(0..=24).contains(&value) => {
            return Err(ToolError::invalid(
                "severity_number",
                "severity_number must be in 0..=24",
            ));
        }
        Some(value) => Some(value as u8),
        None => None,
    };
    let trace_id = match args.trace_id.as_deref() {
        Some(value) => Some(parse_hex_id::<16>(value, "trace_id")?),
        None => None,
    };
    let span_id = match args.span_id.as_deref() {
        Some(value) => Some(parse_hex_id::<8>(value, "span_id")?),
        None => None,
    };
    let start_ns = match args.start_time.as_deref() {
        Some(value) => Some(parse_timestamp_ns(value, "start_time")?),
        None => None,
    };
    let end_ns = match args.end_time.as_deref() {
        Some(value) => Some(parse_timestamp_ns(value, "end_time")?),
        None => None,
    };
    if let (Some(start), Some(end)) = (start_ns, end_ns)
        && start >= end
    {
        return Err(ToolError::invalid(
            "start_time",
            "start_time must be earlier than end_time",
        ));
    }
    if let Some(text) = &args.text_query {
        if text.trim().is_empty() {
            return Err(ToolError::invalid(
                "text_query",
                "text_query must not be empty",
            ));
        }
        if text.len() > state.config.max_text_query_bytes {
            return Err(ToolError::new(
                "RESOURCE_LIMIT_EXCEEDED",
                format!(
                    "text_query exceeds {} bytes",
                    state.config.max_text_query_bytes
                ),
            )
            .field("text_query"));
        }
    }
    let limit = match args.limit {
        Some(value) if value < 1 => {
            return Err(ToolError::invalid("limit", "limit must be at least 1"));
        }
        Some(value) if value as usize > state.config.max_limit => {
            return Err(ToolError::invalid(
                "limit",
                format!("limit must be at most {}", state.config.max_limit),
            ));
        }
        Some(value) => value as usize,
        None => state.config.default_limit,
    };
    let cursor = match args.cursor.as_deref() {
        Some(value) => Some(parse_cursor(value)?),
        None => None,
    };

    let query = LogReadQuery {
        service_name: args.service_name,
        severity_text: args.severity_text,
        severity_number,
        trace_id,
        span_id,
        start_ns,
        end_ns,
        text_query: args.text_query,
        limit,
        cursor,
        max_bytes: state.config.max_response_bytes,
    };
    let page: LogQueryPage = run_read(state, move |store, cancel, deadline| {
        store.query_logs(&query, &cancel, deadline)
    })
    .await?;
    let returned = page.logs.len();
    let has_more = page.has_more;
    let next_cursor = page.next_cursor.map(encode_cursor).transpose()?;
    let truncated = has_more || page.truncated_by_size;
    let logs: Vec<Value> = page.logs.into_iter().map(log_record_json).collect();
    let search = page.search.map(|search| {
        json!({
            "mode": search.mode.as_str(),
            "status": search.status.as_str(),
        })
    });
    Ok(tool_success(json!({
        "logs": logs,
        "returned": returned,
        "limit": limit,
        "has_more": has_more,
        "next_cursor": next_cursor,
        "truncated": truncated,
        "search": search,
    })))
}

pub async fn get_log(
    state: &McpState,
    args: Option<&serde_json::Map<String, Value>>,
) -> Result<CallToolResult, ToolError> {
    let args: GetLogArgs = parse_args(args)?;
    let id = args
        .id
        .ok_or_else(|| ToolError::invalid("id", "id is required"))?;
    if id < 1 {
        return Err(ToolError::invalid("id", "id must be a positive integer"));
    }
    let max_bytes = state.config.max_response_bytes;
    let record: Option<LogRecordView> = run_read(state, move |store, cancel, deadline| {
        store.get_log(id, max_bytes, &cancel, deadline)
    })
    .await?;
    match record {
        Some(record) => Ok(tool_success(json!({ "log": log_record_json(record) }))),
        None => Err(ToolError::new("NOT_FOUND", "log record not found")),
    }
}

pub async fn list_trace_services(state: &McpState) -> Result<CallToolResult, ToolError> {
    let limit = state.config.max_limit;
    let max_bytes = state.config.max_response_bytes;
    let list: TraceServiceList = run_read(state, move |store, cancel, deadline| {
        store.list_trace_services(limit, max_bytes, &cancel, deadline)
    })
    .await?;
    let services: Vec<Value> = list
        .services
        .into_iter()
        .map(|service| {
            let scopes: Vec<Value> = service
                .scopes
                .into_iter()
                .map(|scope| {
                    json!({
                        "name": scope.name,
                        "version": scope.version,
                        "schema_url": scope.schema_url,
                        "attributes": parse_json_value(&scope.attributes_json),
                    })
                })
                .collect();
            json!({
                "service_name": service.service_name,
                "resource_id": service.resource_id,
                "host_name": service.host_name,
                "resource_schema_url": service.schema_url,
                "resource_attributes": parse_json_value(&service.attributes_json),
                "earliest_start_time_ns": service.earliest_start_time_ns,
                "latest_end_time_ns": service.latest_end_time_ns,
                "span_count": service.span_count,
                "scopes": scopes,
            })
        })
        .collect();
    Ok(tool_success(json!({
        "services": services,
        "truncated": list.truncated,
    })))
}

pub async fn query_spans(
    state: &McpState,
    args: Option<&serde_json::Map<String, Value>>,
) -> Result<CallToolResult, ToolError> {
    let args: QuerySpansArgs = parse_args(args)?;
    if args.service_name.as_deref().is_some_and(str::is_empty) {
        return Err(ToolError::invalid(
            "service_name",
            "service_name must not be empty",
        ));
    }
    if args.name.as_deref().is_some_and(str::is_empty) {
        return Err(ToolError::invalid("name", "name must not be empty"));
    }
    let status_code = match args.status_code {
        Some(value) if !(0..=2).contains(&value) => {
            return Err(ToolError::invalid(
                "status_code",
                "status_code must be 0 (unset), 1 (ok) or 2 (error)",
            ));
        }
        Some(value) => Some(value as u8),
        None => None,
    };
    let trace_id = match args.trace_id.as_deref() {
        Some(value) => Some(parse_hex_id::<16>(value, "trace_id")?),
        None => None,
    };
    let span_id = match args.span_id.as_deref() {
        Some(value) => Some(parse_hex_id::<8>(value, "span_id")?),
        None => None,
    };
    let start_ns = match args.start_time.as_deref() {
        Some(value) => Some(parse_timestamp_ns(value, "start_time")?),
        None => None,
    };
    let end_ns = match args.end_time.as_deref() {
        Some(value) => Some(parse_timestamp_ns(value, "end_time")?),
        None => None,
    };
    if let (Some(start), Some(end)) = (start_ns, end_ns)
        && start >= end
    {
        return Err(ToolError::invalid(
            "start_time",
            "start_time must be earlier than end_time",
        ));
    }
    let explicit_order = match args.order.as_deref() {
        Some(value) => Some(parse_span_order(value)?),
        None => None,
    };
    let cursor = match args.cursor.as_deref() {
        Some(value) => Some(parse_span_cursor(value)?),
        None => None,
    };
    let order = match (explicit_order, cursor) {
        (Some(explicit), Some((_, cursor_order))) if explicit != cursor_order => {
            return Err(ToolError::invalid(
                "cursor",
                "cursor order does not match the requested order",
            ));
        }
        (Some(explicit), _) => explicit,
        (None, Some((_, cursor_order))) => cursor_order,
        (None, None) => SpanReadOrder::NewestFirst,
    };
    let cursor = cursor.map(|(cursor, _)| cursor);
    let limit = parse_limit(state, args.limit)?;

    let query = SpanReadQuery {
        service_name: args.service_name,
        name: args.name,
        trace_id,
        span_id,
        status_code,
        start_ns,
        end_ns,
        limit,
        cursor,
        order,
        max_bytes: state.config.max_response_bytes,
    };
    let page: SpanQueryPage = run_read(state, move |store, cancel, deadline| {
        store.query_spans(&query, &cancel, deadline)
    })
    .await?;
    let returned = page.spans.len();
    let has_more = page.has_more;
    let next_cursor = page
        .next_cursor
        .map(|cursor| encode_span_cursor(cursor, order))
        .transpose()?;
    let truncated = has_more || page.truncated_by_size;
    let spans: Vec<Value> = page.spans.into_iter().map(span_record_json).collect();
    Ok(tool_success(json!({
        "spans": spans,
        "returned": returned,
        "limit": limit,
        "has_more": has_more,
        "next_cursor": next_cursor,
        "truncated": truncated,
    })))
}

pub async fn get_span(
    state: &McpState,
    args: Option<&serde_json::Map<String, Value>>,
) -> Result<CallToolResult, ToolError> {
    let args: GetSpanArgs = parse_args(args)?;
    let id = args
        .id
        .ok_or_else(|| ToolError::invalid("id", "id is required"))?;
    if id < 1 {
        return Err(ToolError::invalid("id", "id must be a positive integer"));
    }
    let max_bytes = state.config.max_response_bytes;
    let record: Option<SpanRecordView> = run_read(state, move |store, cancel, deadline| {
        store.get_span(id, max_bytes, &cancel, deadline)
    })
    .await?;
    match record {
        Some(record) => Ok(tool_success(json!({ "span": span_record_json(record) }))),
        None => Err(ToolError::new("NOT_FOUND", "span record not found")),
    }
}

pub async fn get_trace(
    state: &McpState,
    args: Option<&serde_json::Map<String, Value>>,
) -> Result<CallToolResult, ToolError> {
    let args: GetTraceArgs = parse_args(args)?;
    let trace_id = parse_hex_id::<16>(
        args.trace_id
            .as_deref()
            .ok_or_else(|| ToolError::invalid("trace_id", "trace_id is required"))?,
        "trace_id",
    )?;
    let cursor = match args.cursor.as_deref() {
        Some(value) => {
            let (cursor, order) = parse_span_cursor(value)?;
            if order != SpanReadOrder::OldestFirst {
                return Err(ToolError::invalid(
                    "cursor",
                    "get_trace requires a trace cursor in oldest-first order",
                ));
            }
            Some(cursor)
        }
        None => None,
    };
    let limit = parse_limit(state, args.limit)?;
    let query = SpanReadQuery {
        service_name: None,
        name: None,
        trace_id: Some(trace_id),
        span_id: None,
        status_code: None,
        start_ns: None,
        end_ns: None,
        limit,
        cursor,
        order: SpanReadOrder::OldestFirst,
        max_bytes: state.config.max_response_bytes,
    };
    let page: SpanQueryPage = run_read(state, move |store, cancel, deadline| {
        store.query_spans(&query, &cancel, deadline)
    })
    .await?;
    let returned = page.spans.len();
    let has_more = page.has_more;
    let next_cursor = page
        .next_cursor
        .map(|cursor| encode_span_cursor(cursor, SpanReadOrder::OldestFirst))
        .transpose()?;
    let spans: Vec<Value> = page.spans.into_iter().map(span_record_json).collect();
    Ok(tool_success(json!({
        "trace_id": hex::encode(trace_id),
        "spans": spans,
        "returned": returned,
        "limit": limit,
        "has_more": has_more,
        "next_cursor": next_cursor,
        "truncated": has_more || page.truncated_by_size,
    })))
}

pub async fn query_sql(
    state: &McpState,
    args: Option<&serde_json::Map<String, Value>>,
) -> Result<CallToolResult, ToolError> {
    let args: QuerySqlArgs = parse_args(args)?;
    let sql = args
        .sql
        .ok_or_else(|| ToolError::invalid("sql", "sql is required"))?;
    if sql.trim().is_empty() {
        return Err(ToolError::invalid("sql", "sql must not be empty"));
    }
    if sql.len() > state.config.max_sql_bytes {
        return Err(ToolError::new(
            "RESOURCE_LIMIT_EXCEEDED",
            format!("sql exceeds {} bytes", state.config.max_sql_bytes),
        )
        .field("sql"));
    }
    let limit = parse_limit(state, args.limit)?;
    let max_bytes = state.config.max_response_bytes;
    let max_sql_bytes = state.config.max_sql_bytes;
    let result: SqlQueryResult = run_read(state, move |store, cancel, deadline| {
        store.query_sql(&sql, limit, max_bytes, max_sql_bytes, &cancel, deadline)
    })
    .await?;
    let row_count = result.rows.len();
    let rows: Vec<Value> = result
        .rows
        .into_iter()
        .map(|row| Value::Array(row.into_iter().map(sql_cell_json).collect()))
        .collect();
    Ok(tool_success(json!({
        "columns": result.columns,
        "rows": rows,
        "row_count": row_count,
        "limit": limit,
        "truncated": result.truncated,
    })))
}

fn parse_limit(state: &McpState, raw: Option<i64>) -> Result<usize, ToolError> {
    match raw {
        Some(value) if value < 1 => Err(ToolError::invalid("limit", "limit must be at least 1")),
        Some(value) if value as usize > state.config.max_limit => Err(ToolError::invalid(
            "limit",
            format!("limit must be at most {}", state.config.max_limit),
        )),
        Some(value) => Ok(value as usize),
        None => Ok(state.config.default_limit),
    }
}

fn parse_span_order(raw: &str) -> Result<SpanReadOrder, ToolError> {
    match raw {
        "newest" | "desc" => Ok(SpanReadOrder::NewestFirst),
        "oldest" | "asc" => Ok(SpanReadOrder::OldestFirst),
        _ => Err(ToolError::invalid(
            "order",
            "order must be `newest`, `oldest`, `asc` or `desc`",
        )),
    }
}

fn parse_span_cursor(raw: &str) -> Result<(SpanCursor, SpanReadOrder), ToolError> {
    if raw.is_empty() || raw.len() > MAX_CURSOR_BYTES {
        return Err(ToolError::invalid(
            "cursor",
            format!("cursor must be 1..={MAX_CURSOR_BYTES} bytes"),
        ));
    }
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(raw)
        .map_err(|_| ToolError::invalid("cursor", "cursor is malformed"))?;
    let payload: SpanCursorPayload = serde_json::from_slice(&bytes)
        .map_err(|_| ToolError::invalid("cursor", "cursor is malformed"))?;
    if payload.v != CURSOR_VERSION || payload.id < 1 {
        return Err(ToolError::invalid(
            "cursor",
            "cursor version or position is invalid",
        ));
    }
    let order = match payload.order.as_str() {
        "newest" => SpanReadOrder::NewestFirst,
        "oldest" => SpanReadOrder::OldestFirst,
        _ => return Err(ToolError::invalid("cursor", "cursor order is invalid")),
    };
    Ok((
        SpanCursor {
            start_time_unix_nano: payload.start_time_ns,
            id: payload.id,
        },
        order,
    ))
}

fn encode_span_cursor(cursor: SpanCursor, order: SpanReadOrder) -> Result<String, ToolError> {
    let payload = SpanCursorPayload {
        v: CURSOR_VERSION,
        start_time_ns: cursor.start_time_unix_nano,
        id: cursor.id,
        order: match order {
            SpanReadOrder::NewestFirst => "newest".to_owned(),
            SpanReadOrder::OldestFirst => "oldest".to_owned(),
        },
    };
    let bytes = serde_json::to_vec(&payload).map_err(|_| ToolError::internal())?;
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    if encoded.len() > MAX_CURSOR_BYTES {
        return Err(ToolError::internal());
    }
    Ok(encoded)
}

fn sql_cell_json(cell: SqlCell) -> Value {
    match cell {
        SqlCell::Null => Value::Null,
        SqlCell::Integer(value) => json!(value),
        SqlCell::Real(value) => {
            if value.is_finite() {
                json!(value)
            } else {
                Value::Null
            }
        }
        SqlCell::Text(value) => Value::String(value),
        SqlCell::Blob(bytes) => Value::String(hex::encode(bytes)),
    }
}

fn span_record_json(record: SpanRecordView) -> Value {
    json!({
        "id": record.id,
        "trace_id": record.trace_id.map(hex::encode),
        "span_id": record.span_id.map(hex::encode),
        "parent_span_id": record.parent_span_id.map(hex::encode),
        "trace_state": record.trace_state,
        "flags": record.flags,
        "name": record.name,
        "kind": record.kind,
        "start_time_unix_nano": record.start_time_unix_nano,
        "start_time": format_timestamp(record.start_time_unix_nano),
        "end_time_unix_nano": record.end_time_unix_nano,
        "end_time": format_timestamp(record.end_time_unix_nano),
        "duration_ns": record.end_time_unix_nano.saturating_sub(record.start_time_unix_nano),
        "status_code": record.status_code,
        "status_message": record.status_message,
        "attributes": parse_json_value(&record.attributes_json),
        "dropped_attributes_count": record.dropped_attributes_count,
        "events": parse_json_value(&record.events_json),
        "dropped_events_count": record.dropped_events_count,
        "links": parse_json_value(&record.links_json),
        "dropped_links_count": record.dropped_links_count,
        "resource": {
            "service_name": record.resource.service_name,
            "host_name": record.resource.host_name,
            "schema_url": record.resource.schema_url,
            "attributes": parse_json_value(&record.resource.attributes_json),
        },
        "scope": {
            "name": record.scope.name,
            "version": record.scope.version,
            "schema_url": record.scope.schema_url,
            "attributes": parse_json_value(&record.scope.attributes_json),
        },
    })
}

fn parse_json_value(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_owned()))
}

fn parse_hex_id<const N: usize>(raw: &str, field: &str) -> Result<[u8; N], ToolError> {
    if raw.len() != N * 2 {
        return Err(ToolError::invalid(
            field,
            format!(
                "{field} must contain exactly {} hexadecimal characters",
                N * 2
            ),
        ));
    }
    let bytes = hex::decode(raw)
        .map_err(|_| ToolError::invalid(field, format!("{field} must be hexadecimal")))?;
    <[u8; N]>::try_from(bytes)
        .map_err(|_| ToolError::invalid(field, format!("{field} has an invalid length")))
}

fn parse_timestamp_ns(raw: &str, field: &str) -> Result<i64, ToolError> {
    let parsed = DateTime::parse_from_rfc3339(raw.trim())
        .map_err(|_| ToolError::invalid(field, "timestamp must be an RFC 3339 date-time"))?;
    let seconds = parsed.timestamp();
    let nanos = parsed.timestamp_subsec_nanos();
    seconds
        .checked_mul(1_000_000_000)
        .and_then(|value| value.checked_add(i64::from(nanos)))
        .ok_or_else(|| ToolError::invalid(field, "timestamp is out of range"))
}

fn format_timestamp(ns: i64) -> String {
    let seconds = ns.div_euclid(1_000_000_000);
    let nanos = u32::try_from(ns.rem_euclid(1_000_000_000)).unwrap_or(0);
    DateTime::<Utc>::from_timestamp(seconds, nanos).map_or_else(
        || ns.to_string(),
        |timestamp| timestamp.to_rfc3339_opts(SecondsFormat::AutoSi, true),
    )
}

fn parse_cursor(raw: &str) -> Result<LogCursor, ToolError> {
    if raw.is_empty() || raw.len() > MAX_CURSOR_BYTES {
        return Err(ToolError::invalid(
            "cursor",
            format!("cursor must be 1..={MAX_CURSOR_BYTES} bytes"),
        ));
    }
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(raw)
        .map_err(|_| ToolError::invalid("cursor", "cursor is malformed"))?;
    let payload: CursorPayload = serde_json::from_slice(&bytes)
        .map_err(|_| ToolError::invalid("cursor", "cursor is malformed"))?;
    if payload.v != CURSOR_VERSION || payload.id < 1 {
        return Err(ToolError::invalid(
            "cursor",
            "cursor version or position is invalid",
        ));
    }
    Ok(LogCursor {
        timestamp_ns: payload.timestamp_ns,
        id: payload.id,
    })
}

fn encode_cursor(cursor: LogCursor) -> Result<String, ToolError> {
    let payload = CursorPayload {
        v: CURSOR_VERSION,
        timestamp_ns: cursor.timestamp_ns,
        id: cursor.id,
    };
    let bytes = serde_json::to_vec(&payload).map_err(|_| ToolError::internal())?;
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    if encoded.len() > MAX_CURSOR_BYTES {
        return Err(ToolError::internal());
    }
    Ok(encoded)
}

fn log_record_json(record: LogRecordView) -> Value {
    json!({
        "id": record.id,
        "timestamp_ns": record.timestamp_ns,
        "timestamp": format_timestamp(record.timestamp_ns),
        "observed_timestamp_ns": record.observed_timestamp_ns,
        "observed_timestamp": format_timestamp(record.observed_timestamp_ns),
        "severity_number": record.severity_number,
        "severity_text": record.severity_text,
        "body": record.body,
        "event_name": record.event_name,
        "flags": record.flags,
        "dropped_attributes_count": record.dropped_attributes_count,
        "trace_id": record.trace_id.map(hex::encode),
        "span_id": record.span_id.map(hex::encode),
        "attributes": parse_json_value(&record.attributes_json),
        "resource": {
            "service_name": record.resource.service_name,
            "host_name": record.resource.host_name,
            "schema_url": record.resource.schema_url,
            "attributes": parse_json_value(&record.resource.attributes_json),
        },
        "scope": {
            "name": record.scope.name,
            "version": record.scope.version,
            "schema_url": record.scope.schema_url,
            "attributes": parse_json_value(&record.scope.attributes_json),
        },
    })
}
