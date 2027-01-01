//! Read-only query surface over the stored log records.
//!
//! The "logs" view is the stable read interface: it joins every log_event to
//! its log_resource and exposes the stored columns without exposing the table
//! layout. A [LogQuery] compiles to one parameterized SELECT - every value is
//! bound, never interpolated - and [LogReader::open] opens the database with
//! SQLITE_OPEN_READ_ONLY, so the single-writer invariant is untouched and a
//! query may run against a live server.
//!
//! Free-text filtering uses the derived FTS5 index. The index is optional, so
//! when the installed mode is "off" a search is refused with an explanation
//! instead of silently matching nothing; an index that is still rebuilding is
//! reported alongside the rows so a caller can qualify its results.

use std::path::{Path, PathBuf};

use rusqlite::types::Value;
use rusqlite::{Connection, params_from_iter};
use serde::Serialize;

use crate::backup::open_readonly;
use crate::search::{SearchIndexStatus, inspect_search_index};

/// Rows returned when a query does not set a limit.
pub const DEFAULT_LIMIT: usize = 100;

/// Upper bound on rows per query. The CLI is an operator tool, not a bulk
/// export: a page larger than this is a sign the caller meant to stream with
/// --offset or narrow the filter.
pub const MAX_LIMIT: usize = 10_000;

/// Chronological direction of a page.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SortOrder {
    /// Newest record first (the query default).
    #[default]
    NewestFirst,
    /// Oldest record first; used by follow loops so pages never skip rows.
    OldestFirst,
}

/// One conjunctive attribute predicate: the key must exist, and when a value
/// is given the stored attribute must compare equal to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttributeFilter {
    pub key: String,
    pub value: Option<String>,
}

impl AttributeFilter {
    /// Match records that carry the attribute at all.
    pub fn exists(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            value: None,
        }
    }

    /// Match records whose attribute renders as the given text.
    pub fn equals(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            value: Some(value.into()),
        }
    }
}

/// A read-only selection over stored log records.
///
/// Every setter is additive where repetition is meaningful (service,
/// attribute) and replacing where it is not. Validation belongs to
/// [LogReader::run], so a builder chain never fails midway.
#[derive(Debug, Clone, Default)]
pub struct LogQuery {
    services: Vec<String>,
    severity_min: Option<u8>,
    since_ns: Option<i64>,
    until_ns: Option<i64>,
    trace_id: Option<[u8; 16]>,
    span_id: Option<[u8; 8]>,
    attributes: Vec<AttributeFilter>,
    text: Option<String>,
    limit: Option<usize>,
    offset: usize,
    order: SortOrder,
    after_id: Option<i64>,
}

impl LogQuery {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Restrict to one service name; call repeatedly to widen the set.
    #[must_use]
    pub fn service(mut self, name: impl Into<String>) -> Self {
        self.services.push(name.into());
        self
    }

    /// Keep records whose OTLP severity number is at least this value.
    #[must_use]
    pub fn severity_min(mut self, number: u8) -> Self {
        self.severity_min = Some(number);
        self
    }

    /// Inclusive lower bound on the record timestamp, in Unix nanoseconds.
    #[must_use]
    pub fn since_ns(mut self, timestamp_ns: i64) -> Self {
        self.since_ns = Some(timestamp_ns);
        self
    }

    /// Exclusive upper bound on the record timestamp, in Unix nanoseconds.
    #[must_use]
    pub fn until_ns(mut self, timestamp_ns: i64) -> Self {
        self.until_ns = Some(timestamp_ns);
        self
    }

    /// Restrict to the records linked to one 16-byte trace id.
    #[must_use]
    pub fn trace_id(mut self, trace_id: [u8; 16]) -> Self {
        self.trace_id = Some(trace_id);
        self
    }

    /// Restrict to the records linked to one 8-byte span id. A span id is
    /// unique only within its trace, so combine it with [`Self::trace_id`]
    /// to pinpoint one span; on its own it scans without an index.
    #[must_use]
    pub fn span_id(mut self, span_id: [u8; 8]) -> Self {
        self.span_id = Some(span_id);
        self
    }

    /// Add an attribute predicate; call repeatedly to narrow the set.
    #[must_use]
    pub fn attribute(mut self, filter: AttributeFilter) -> Self {
        self.attributes.push(filter);
        self
    }

    /// Free-text filter evaluated by the FTS5 index (its MATCH syntax).
    #[must_use]
    pub fn text(mut self, query: impl Into<String>) -> Self {
        self.text = Some(query.into());
        self
    }

    /// Page size. Defaults to [DEFAULT_LIMIT]; zero is rejected.
    #[must_use]
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Rows to skip before the page starts.
    #[must_use]
    pub fn offset(mut self, offset: usize) -> Self {
        self.offset = offset;
        self
    }

    #[must_use]
    pub fn order(mut self, order: SortOrder) -> Self {
        self.order = order;
        self
    }

    /// Only records whose log_event.id is greater than this one. Follow loops
    /// use it to resume without skipping rows that share a timestamp.
    #[must_use]
    pub fn after_id(mut self, id: i64) -> Self {
        self.after_id = Some(id);
        self
    }
}

/// One stored log record, flattened from the logs view.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct LogRow {
    /// log_event.id, the stable insertion order.
    pub id: i64,
    /// Producer timestamp, Unix nanoseconds (the ordering key).
    pub timestamp_ns: i64,
    /// Collection timestamp, Unix nanoseconds.
    pub observed_timestamp_ns: i64,
    /// OTLP severity number (0..=24).
    pub severity_number: u8,
    /// Severity as the producer spelled it, when it did.
    pub severity_text: Option<String>,
    /// 32 lowercase hex characters, when the record carries trace context.
    pub trace_id: Option<String>,
    /// 16 lowercase hex characters, when the record carries trace context.
    pub span_id: Option<String>,
    /// Body as stored: scalar text, or canonical JSON for structured bodies.
    pub body: Option<String>,
    pub event_name: Option<String>,
    pub service_name: String,
    pub host_name: Option<String>,
    pub scope_name: Option<String>,
    pub scope_version: Option<String>,
    /// The record attributes, parsed back into a JSON object.
    pub attributes: serde_json::Value,
    pub resource_schema_url: Option<String>,
}

impl LogRow {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        let trace_id: Option<Vec<u8>> = row.get(5)?;
        let span_id: Option<Vec<u8>> = row.get(6)?;
        let attributes_json: String = row.get(13)?;
        Ok(Self {
            id: row.get(0)?,
            timestamp_ns: row.get(1)?,
            observed_timestamp_ns: row.get(2)?,
            severity_number: row.get::<_, i64>(3)?.clamp(0, 255) as u8,
            severity_text: row.get(4)?,
            trace_id: trace_id.map(hex::encode),
            span_id: span_id.map(hex::encode),
            body: row.get(7)?,
            event_name: row.get(8)?,
            service_name: row.get(9)?,
            host_name: row.get(10)?,
            scope_name: row.get(11)?,
            scope_version: row.get(12)?,
            attributes: parse_json_field(attributes_json),
            resource_schema_url: row.get(14)?,
        })
    }
}

/// A read-only selection over stored spans.
///
/// Every setter is additive where repetition is meaningful (service,
/// attribute) and replacing where it is not. Validation belongs to
/// [SpanReader::run], so a builder chain never fails midway.
#[derive(Debug, Clone, Default)]
pub struct SpanQuery {
    services: Vec<String>,
    since_ns: Option<i64>,
    until_ns: Option<i64>,
    trace_id: Option<[u8; 16]>,
    span_id: Option<[u8; 8]>,
    name: Option<String>,
    status_code: Option<u8>,
    attributes: Vec<AttributeFilter>,
    limit: Option<usize>,
    offset: usize,
    order: SortOrder,
    after_cursor: Option<(i64, i64)>,
}

impl SpanQuery {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Restrict to one service name; call repeatedly to widen the set.
    #[must_use]
    pub fn service(mut self, name: impl Into<String>) -> Self {
        self.services.push(name.into());
        self
    }

    /// Inclusive lower bound on the span start timestamp, in Unix nanoseconds.
    #[must_use]
    pub fn since_ns(mut self, timestamp_ns: i64) -> Self {
        self.since_ns = Some(timestamp_ns);
        self
    }

    /// Exclusive upper bound on the span start timestamp, in Unix nanoseconds.
    #[must_use]
    pub fn until_ns(mut self, timestamp_ns: i64) -> Self {
        self.until_ns = Some(timestamp_ns);
        self
    }

    /// Restrict to spans belonging to one 16-byte trace id.
    #[must_use]
    pub fn trace_id(mut self, trace_id: [u8; 16]) -> Self {
        self.trace_id = Some(trace_id);
        self
    }

    /// Restrict to one 8-byte span id.
    #[must_use]
    pub fn span_id(mut self, span_id: [u8; 8]) -> Self {
        self.span_id = Some(span_id);
        self
    }

    /// Restrict to spans with exactly this name.
    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Keep spans whose OTLP status code equals this value (0 unset, 1 ok,
    /// 2 error).
    #[must_use]
    pub fn status_code(mut self, code: u8) -> Self {
        self.status_code = Some(code);
        self
    }

    /// Add an attribute predicate; call repeatedly to narrow the set.
    #[must_use]
    pub fn attribute(mut self, filter: AttributeFilter) -> Self {
        self.attributes.push(filter);
        self
    }

    /// Page size. Defaults to [DEFAULT_LIMIT]; zero is rejected.
    #[must_use]
    pub fn limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Rows to skip before the page starts.
    #[must_use]
    pub fn offset(mut self, offset: usize) -> Self {
        self.offset = offset;
        self
    }

    #[must_use]
    pub fn order(mut self, order: SortOrder) -> Self {
        self.order = order;
        self
    }

    /// Resume strictly after the `(start_time_unix_nano, id)` position of a
    /// previous page's last row, in this query's [`SortOrder`].
    #[must_use]
    pub fn after_cursor(mut self, start_time_unix_nano: i64, id: i64) -> Self {
        self.after_cursor = Some((start_time_unix_nano, id));
        self
    }
}

/// One stored span, flattened from the spans view.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SpanRow {
    pub id: i64,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    pub parent_span_id: Option<String>,
    pub trace_state: Option<String>,
    pub name: Option<String>,
    pub kind: u8,
    pub start_time_unix_nano: i64,
    pub end_time_unix_nano: i64,
    pub status_code: u8,
    pub status_message: Option<String>,
    pub service_name: String,
    pub host_name: Option<String>,
    pub scope_name: Option<String>,
    pub scope_version: Option<String>,
    pub scope_attributes: serde_json::Value,
    pub scope_schema_url: Option<String>,
    pub attributes: serde_json::Value,
    pub events: serde_json::Value,
    pub links: serde_json::Value,
    pub resource_schema_url: Option<String>,
}

impl SpanRow {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        let trace_id: Option<Vec<u8>> = row.get(1)?;
        let span_id: Option<Vec<u8>> = row.get(2)?;
        let parent_span_id: Option<Vec<u8>> = row.get(3)?;
        let scope_attributes_json: String = row.get(15)?;
        let attributes_json: String = row.get(17)?;
        let events_json: String = row.get(18)?;
        let links_json: String = row.get(19)?;
        Ok(Self {
            id: row.get(0)?,
            trace_id: trace_id.map(hex::encode),
            span_id: span_id.map(hex::encode),
            parent_span_id: parent_span_id.map(hex::encode),
            trace_state: row.get(4)?,
            name: row.get(5)?,
            kind: row.get::<_, i64>(6)?.clamp(0, 255) as u8,
            start_time_unix_nano: row.get(7)?,
            end_time_unix_nano: row.get(8)?,
            status_code: row.get::<_, i64>(9)?.clamp(0, 255) as u8,
            status_message: row.get(10)?,
            service_name: row.get(11)?,
            host_name: row.get(12)?,
            scope_name: row.get(13)?,
            scope_version: row.get(14)?,
            scope_attributes: parse_json_field(scope_attributes_json),
            scope_schema_url: row.get(16)?,
            attributes: parse_json_field(attributes_json),
            events: parse_json_field(events_json),
            links: parse_json_field(links_json),
            resource_schema_url: row.get(20)?,
        })
    }
}

fn compile_span(query: &SpanQuery) -> Result<Compiled, ReadError> {
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT);
    if limit == 0 {
        return Err(ReadError::Invalid("limit must be at least 1".to_owned()));
    }
    if limit > MAX_LIMIT {
        return Err(ReadError::Invalid(format!(
            "limit must be at most {MAX_LIMIT}; page with offset instead"
        )));
    }
    if let Some(code) = query.status_code
        && code > 2
    {
        return Err(ReadError::Invalid(format!(
            "status code must be 0 (unset), 1 (ok) or 2 (error); got {code}"
        )));
    }
    if query.name.as_deref().is_some_and(str::is_empty) {
        return Err(ReadError::Invalid("span name must not be empty".to_owned()));
    }

    let mut sql = String::from(
        "SELECT
            s.id, s.trace_id, s.span_id, s.parent_span_id, s.trace_state,
            s.name, s.kind, s.start_time_unix_nano, s.end_time_unix_nano,
            s.status_code, s.status_message,
            s.service_name, s.host_name,
            s.scope_name, s.scope_version, s.scope_attributes_json, s.scope_schema_url,
            s.attributes_json, s.events_json, s.links_json,
            s.resource_schema_url
        FROM spans AS s",
    );
    let mut where_parts: Vec<String> = Vec::new();
    let mut values: Vec<Value> = Vec::new();

    if let Some(since) = query.since_ns {
        where_parts.push("s.start_time_unix_nano >= ?".to_owned());
        values.push(Value::Integer(since));
    }
    if let Some(until) = query.until_ns {
        where_parts.push("s.start_time_unix_nano < ?".to_owned());
        values.push(Value::Integer(until));
    }
    if !query.services.is_empty() {
        let placeholders = vec!["?"; query.services.len()].join(", ");
        where_parts.push(format!("s.service_name IN ({placeholders})"));
        for service in &query.services {
            values.push(Value::Text(service.clone()));
        }
    }
    if let Some(trace_id) = &query.trace_id {
        where_parts.push("s.trace_id = ?".to_owned());
        values.push(Value::Blob(trace_id.to_vec()));
    }
    if let Some(span_id) = &query.span_id {
        where_parts.push("s.span_id = ?".to_owned());
        values.push(Value::Blob(span_id.to_vec()));
    }
    if let Some(name) = &query.name {
        where_parts.push("s.name = ?".to_owned());
        values.push(Value::Text(name.clone()));
    }
    if let Some(code) = query.status_code {
        where_parts.push("s.status_code = ?".to_owned());
        values.push(Value::Integer(i64::from(code)));
    }
    push_attribute_filters("s", &query.attributes, &mut where_parts, &mut values)?;
    if let Some((start_time, id)) = query.after_cursor {
        where_parts.push(
            match query.order {
                SortOrder::NewestFirst => {
                    "(s.start_time_unix_nano < ? OR (s.start_time_unix_nano = ? AND s.id < ?))"
                }
                SortOrder::OldestFirst => {
                    "(s.start_time_unix_nano > ? OR (s.start_time_unix_nano = ? AND s.id > ?))"
                }
            }
            .to_owned(),
        );
        values.push(Value::Integer(start_time));
        values.push(Value::Integer(start_time));
        values.push(Value::Integer(id));
    }

    if !where_parts.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_parts.join(" AND "));
    }
    sql.push_str(match query.order {
        SortOrder::NewestFirst => " ORDER BY s.start_time_unix_nano DESC, s.id DESC",
        SortOrder::OldestFirst => " ORDER BY s.start_time_unix_nano ASC, s.id ASC",
    });
    sql.push_str(" LIMIT ? OFFSET ?");

    let Ok(limit) = i64::try_from(limit) else {
        return Err(ReadError::Invalid("limit is too large".to_owned()));
    };
    let Ok(offset) = i64::try_from(query.offset) else {
        return Err(ReadError::Invalid("offset is too large".to_owned()));
    };
    values.push(Value::Integer(limit));
    values.push(Value::Integer(offset));

    Ok(Compiled { sql, values })
}

/// A read-only handle on spans stored in one collected database.
#[derive(Debug)]
pub struct SpanReader {
    path: PathBuf,
    conn: Connection,
}

impl SpanReader {
    /// Opens the database read-only. Opening never creates or migrates a
    /// file: a missing path is an error, not an empty store.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ReadError> {
        let path = path.as_ref();
        let conn = open_readonly(path).map_err(|error| ReadError::Open {
            path: path.to_path_buf(),
            reason: error.to_string(),
        })?;
        Ok(Self {
            path: path.to_path_buf(),
            conn,
        })
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Runs one page of spans and returns its rows.
    pub fn run(&self, query: &SpanQuery) -> Result<Vec<SpanRow>, ReadError> {
        let compiled = compile_span(query)?;
        let mut statement = self.conn.prepare_cached(&compiled.sql)?;
        let rows =
            statement.query_map(params_from_iter(compiled.values.iter()), SpanRow::from_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }
}

/// Everything that can make a read fail, with the operator-facing context the
/// CLI prints verbatim.
#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    #[error("cannot open {path} read-only: {reason}")]
    Open { path: PathBuf, reason: String },
    #[error("query failed: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("search is unavailable: {0}")]
    Search(String),
    #[error("invalid query: {0}")]
    Invalid(String),
}

struct Compiled {
    sql: String,
    values: Vec<Value>,
}

fn push_attribute_filters(
    alias: &str,
    filters: &[AttributeFilter],
    where_parts: &mut Vec<String>,
    values: &mut Vec<Value>,
) -> Result<(), ReadError> {
    for filter in filters {
        if filter.key.is_empty() {
            return Err(ReadError::Invalid(
                "attribute key must not be empty".to_owned(),
            ));
        }
        if filter.key.contains(['"', '\\']) || filter.key.chars().any(char::is_control) {
            return Err(ReadError::Invalid(format!(
                "attribute key {} cannot be addressed as a JSON path",
                filter.key
            )));
        }
        values.push(Value::Text(format!("$.\"{}\"", filter.key)));
        if let Some(value) = &filter.value {
            where_parts.push(format!(
                "CAST(json_extract({alias}.attributes_json, ?) AS TEXT) = ?"
            ));
            values.push(Value::Text(value.clone()));
        } else {
            where_parts.push(format!(
                "json_extract({alias}.attributes_json, ?) IS NOT NULL"
            ));
        }
    }
    Ok(())
}

fn parse_json_field(text: String) -> serde_json::Value {
    serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text))
}

/// Compiles the query into one parameterized statement.
///
/// The only text ever interpolated is the fixed column list, placeholder runs,
/// the fixed ORDER BY fragment and LIMIT/OFFSET; user values (including
/// attribute names, which become JSON paths) are bound or validated, never
/// spliced.
fn compile(query: &LogQuery) -> Result<Compiled, ReadError> {
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT);
    if limit == 0 {
        return Err(ReadError::Invalid("limit must be at least 1".to_owned()));
    }
    if limit > MAX_LIMIT {
        return Err(ReadError::Invalid(format!(
            "limit must be at most {MAX_LIMIT}; page with offset instead"
        )));
    }

    let mut sql = String::from(
        "SELECT
            le.id, le.timestamp_ns, le.observed_timestamp_ns,
            le.severity_number, le.severity_text,
            le.trace_id, le.span_id, le.body, le.event_name,
            le.service_name, le.host_name,
            le.scope_name, le.scope_version,
            le.attributes_json, le.resource_schema_url
        FROM logs AS le",
    );
    let mut where_parts: Vec<String> = Vec::new();
    let mut values: Vec<Value> = Vec::new();

    if let Some(since) = query.since_ns {
        where_parts.push("le.timestamp_ns >= ?".to_owned());
        values.push(Value::Integer(since));
    }
    if let Some(until) = query.until_ns {
        where_parts.push("le.timestamp_ns < ?".to_owned());
        values.push(Value::Integer(until));
    }
    if let Some(minimum) = query.severity_min {
        where_parts.push("le.severity_number >= ?".to_owned());
        values.push(Value::Integer(i64::from(minimum)));
    }
    if !query.services.is_empty() {
        let placeholders = vec!["?"; query.services.len()].join(", ");
        where_parts.push(format!("le.service_name IN ({placeholders})"));
        for service in &query.services {
            values.push(Value::Text(service.clone()));
        }
    }
    if let Some(trace_id) = &query.trace_id {
        where_parts.push("le.trace_id = ?".to_owned());
        values.push(Value::Blob(trace_id.to_vec()));
    }
    if let Some(span_id) = &query.span_id {
        where_parts.push("le.span_id = ?".to_owned());
        values.push(Value::Blob(span_id.to_vec()));
    }
    push_attribute_filters("le", &query.attributes, &mut where_parts, &mut values)?;
    if let Some(text) = &query.text {
        if text.trim().is_empty() {
            return Err(ReadError::Invalid(
                "search text must not be empty".to_owned(),
            ));
        }
        where_parts.push("le.id IN (SELECT rowid FROM logs_fts WHERE logs_fts MATCH ?)".to_owned());
        values.push(Value::Text(text.clone()));
    }
    if let Some(id) = query.after_id {
        where_parts.push("le.id > ?".to_owned());
        values.push(Value::Integer(id));
    }

    if !where_parts.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&where_parts.join(" AND "));
    }
    sql.push_str(match query.order {
        SortOrder::NewestFirst => " ORDER BY le.timestamp_ns DESC, le.id DESC",
        SortOrder::OldestFirst => " ORDER BY le.timestamp_ns ASC, le.id ASC",
    });
    sql.push_str(" LIMIT ? OFFSET ?");

    let Ok(limit) = i64::try_from(limit) else {
        return Err(ReadError::Invalid("limit is too large".to_owned()));
    };
    let Ok(offset) = i64::try_from(query.offset) else {
        return Err(ReadError::Invalid("offset is too large".to_owned()));
    };
    values.push(Value::Integer(limit));
    values.push(Value::Integer(offset));

    Ok(Compiled { sql, values })
}

/// A read-only handle on one collected database.
#[derive(Debug)]
pub struct LogReader {
    path: PathBuf,
    conn: Connection,
}

impl LogReader {
    /// Opens the database read-only. Opening never creates or migrates a
    /// file: a missing path is an error, not an empty store.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ReadError> {
        let path = path.as_ref();
        let conn = open_readonly(path).map_err(|error| ReadError::Open {
            path: path.to_path_buf(),
            reason: error.to_string(),
        })?;
        Ok(Self {
            path: path.to_path_buf(),
            conn,
        })
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Installed search-index state, or None for a database that predates the
    /// index state table.
    pub fn search_status(&self) -> Result<Option<SearchIndexStatus>, ReadError> {
        inspect_search_index(&self.conn)
            .map_err(|error| ReadError::Search(format!("cannot inspect the index: {error}")))
    }

    /// Runs one page and returns its rows. Search mode is checked first, so a
    /// disabled index is an explicit error rather than an empty result.
    pub fn run(&self, query: &LogQuery) -> Result<Vec<LogRow>, ReadError> {
        let compiled = compile(query)?;
        if query.text.is_some() {
            let status = self.search_status()?.ok_or_else(|| {
                ReadError::Search(
                    "the database has no search index state; query without --match".to_owned(),
                )
            })?;
            if !status.mode.enabled() {
                return Err(ReadError::Search(
                    "full-text search is disabled (search mode \"off\"); query without --match"
                        .to_owned(),
                ));
            }
        }
        let mut statement = self.conn.prepare_cached(&compiled.sql)?;
        let rows =
            statement.query_map(params_from_iter(compiled.values.iter()), LogRow::from_row)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compiled(query: &LogQuery) -> (String, Vec<Value>) {
        let compiled = compile(query).expect("query compiles");
        (compiled.sql, compiled.values)
    }

    #[test]
    fn default_query_is_a_bounded_newest_first_page() {
        let (sql, values) = compiled(&LogQuery::new());
        assert!(sql.contains("ORDER BY le.timestamp_ns DESC"));
        assert_eq!(
            values,
            vec![Value::Integer(DEFAULT_LIMIT as i64), Value::Integer(0)]
        );
    }

    #[test]
    fn every_filter_is_bound_not_interpolated() {
        let query = LogQuery::new()
            .service("checkout'; DROP TABLE log_event; --")
            .severity_min(17)
            .since_ns(10)
            .until_ns(20)
            .trace_id([0xAB; 16])
            .attribute(AttributeFilter::equals("http.method", "GET"))
            .attribute(AttributeFilter::exists("retry"))
            .text("timeout")
            .after_id(7)
            .limit(5)
            .offset(2);
        let (sql, values) = compiled(&query);
        assert!(
            !sql.contains("DROP"),
            "service value leaked into SQL: {sql}"
        );
        assert_eq!(values.len(), 12, "one bound value per placeholder");
        assert!(sql.contains("le.service_name IN (?)"));
        assert!(sql.contains("logs_fts MATCH ?"));
    }

    #[test]
    fn limits_and_attribute_paths_are_validated() {
        assert!(matches!(
            compile(&LogQuery::new().limit(0)),
            Err(ReadError::Invalid(_))
        ));
        assert!(matches!(
            compile(&LogQuery::new().limit(MAX_LIMIT + 1)),
            Err(ReadError::Invalid(_))
        ));
        assert!(matches!(
            compile(&LogQuery::new().text("   ")),
            Err(ReadError::Invalid(_))
        ));
        assert!(matches!(
            compile(&LogQuery::new().attribute(AttributeFilter::exists("a\"b"))),
            Err(ReadError::Invalid(_))
        ));
    }
}
