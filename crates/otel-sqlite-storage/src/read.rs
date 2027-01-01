//! Bounded, read-only SQLite access for external readers (the HTTP MCP server).
//!
//! The production pipeline owns the only write connection. This module opens
//! separate `SQLITE_OPEN_READ_ONLY` connections, enforces `PRAGMA query_only =
//! ON`, bounds the connection count and acquisition wait, bounds execution
//! with a progress handler + interrupt handle, and never opens transactions
//! that outlive one operation. It returns typed values; SQLite connections
//! never leave this module.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use rusqlite::ffi::ErrorCode;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::limits::Limit;
use rusqlite::types::{Value, ValueRef};
use rusqlite::{
    Connection, InterruptHandle, OpenFlags, OptionalExtension, params, params_from_iter,
};
use serde::Serialize;

use crate::backup::BackupError;
use crate::migration::{SchemaStatus, inspect_schema, latest_schema_version};
use crate::search::{FtsMode, SearchIndexStatus, inspect_search_index};

/// Default and maximum connection pool sizes for read-only access.
pub const DEFAULT_READ_CONNECTIONS: usize = 4;
pub const MAX_READ_CONNECTIONS: usize = 16;
/// Default upper bound on a single read operation's statement timeout.
pub const DEFAULT_STATEMENT_TIMEOUT: Duration = Duration::from_secs(2);
/// Default bounded wait for a pooled connection.
pub const DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_millis(500);
/// Bounded busy timeout for read connections. WAL readers should not wait on
/// the writer; a short value prevents a read connection from stalling behind a
/// checkpoint attempt.
pub const DEFAULT_READ_BUSY_TIMEOUT: Duration = Duration::from_millis(250);

/// Configuration for the dedicated read-only connection pool.
#[derive(Debug, Clone)]
pub struct ReadOnlyConfig {
    pub max_connections: usize,
    pub busy_timeout: Duration,
    pub statement_timeout: Duration,
    pub acquire_timeout: Duration,
}

impl Default for ReadOnlyConfig {
    fn default() -> Self {
        Self {
            max_connections: DEFAULT_READ_CONNECTIONS,
            busy_timeout: DEFAULT_READ_BUSY_TIMEOUT,
            statement_timeout: DEFAULT_STATEMENT_TIMEOUT,
            acquire_timeout: DEFAULT_ACQUIRE_TIMEOUT,
        }
    }
}

impl ReadOnlyConfig {
    pub fn validate(&self) -> Result<(), ReadError> {
        if self.max_connections == 0 || self.max_connections > MAX_READ_CONNECTIONS {
            return Err(ReadError::Invalid(format!(
                "max_connections must be in 1..={MAX_READ_CONNECTIONS}"
            )));
        }
        if self.busy_timeout.is_zero() {
            return Err(ReadError::Invalid(
                "busy_timeout must be greater than zero".to_owned(),
            ));
        }
        if self.statement_timeout.is_zero() {
            return Err(ReadError::Invalid(
                "statement_timeout must be greater than zero".to_owned(),
            ));
        }
        if self.acquire_timeout.is_zero() {
            return Err(ReadError::Invalid(
                "acquire_timeout must be greater than zero".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Structured read failure vocabulary. It deliberately carries no raw SQL,
/// paths or SQLite diagnostics; callers map these categories to their own
/// client-facing errors.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ReadError {
    #[error("invalid read request: {0}")]
    Invalid(String),
    #[error("unsupported read operation: {0}")]
    Unsupported(String),
    #[error("record not found")]
    NotFound,
    #[error("query timed out")]
    Timeout,
    #[error("resource limit exceeded: {0}")]
    ResourceLimit(String),
    #[error("database unavailable")]
    DatabaseUnavailable,
}

impl From<BackupError> for ReadError {
    fn from(_: BackupError) -> Self {
        tracing::warn!("MCP read-only backup-derived storage error");
        Self::DatabaseUnavailable
    }
}

impl From<rusqlite::Error> for ReadError {
    fn from(error: rusqlite::Error) -> Self {
        db_unavailable(error)
    }
}

fn db_unavailable(error: rusqlite::Error) -> ReadError {
    log_sqlite_error(&error);
    ReadError::DatabaseUnavailable
}

fn log_sqlite_error(error: &rusqlite::Error) {
    match error {
        rusqlite::Error::SqliteFailure(failure, message) => {
            let detail: String = message.as_deref().unwrap_or("").chars().take(200).collect();
            tracing::warn!(
                code = ?failure.code,
                detail = %detail,
                "MCP read-only SQLite operation failed"
            );
        }
        other => {
            let kind = match other {
                rusqlite::Error::SqlInputError { .. } => "sql_input",
                rusqlite::Error::Empty => "empty",
                rusqlite::Error::InvalidParameterCount(..) => "parameter_count",
                rusqlite::Error::InvalidPath(_) => "invalid_path",
                rusqlite::Error::MultipleStatement => "multiple_statement",
                rusqlite::Error::InvalidQuery => "invalid_query",
                _ => "other",
            };
            tracing::warn!(kind, "MCP read-only SQLite operation failed");
        }
    }
}

fn db_unavailable_storage(error: crate::StorageError) -> ReadError {
    match error {
        crate::StorageError::Sqlite(error) => log_sqlite_error(&error),
        crate::StorageError::StartupFailed { message } => {
            let detail: String = message.chars().take(200).collect();
            tracing::warn!(detail = %detail, "MCP read-only storage startup failed");
        }
        crate::StorageError::Io(_) => {
            tracing::warn!("MCP read-only storage io failure");
        }
        crate::StorageError::WriterPanicked => {
            tracing::warn!("MCP read-only storage writer panicked");
        }
        crate::StorageError::BatcherPanicked => {
            tracing::warn!("MCP read-only storage batcher panicked");
        }
        crate::StorageError::FaultInjected { component } => {
            tracing::warn!(component, "MCP read-only storage fault injected");
        }
        crate::StorageError::StartupTimeout { timeout_secs } => {
            tracing::warn!(timeout_secs, "MCP read-only storage startup timeout");
        }
        crate::StorageError::ShutdownTimeout { timeout_secs } => {
            tracing::warn!(timeout_secs, "MCP read-only storage shutdown timeout");
        }
    }
    ReadError::DatabaseUnavailable
}

/// Cooperative cancellation for one in-flight read. Cancelling sets the flag
/// checked by the SQLite progress handler and interrupts the currently bound
/// connection.
#[derive(Clone, Default)]
pub struct ReadCancellation {
    inner: Arc<CancellationInner>,
}

#[derive(Default)]
struct CancellationInner {
    cancelled: AtomicBool,
    interrupt: Mutex<Option<Arc<InterruptHandle>>>,
}

impl ReadCancellation {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the cancelled flag and interrupts the currently bound connection.
    ///
    /// The interrupt lock is held across the interrupt so a concurrent clear
    /// or reuse of the pooled connection cannot race with it.
    pub fn cancel(&self) {
        self.inner.cancelled.store(true, Ordering::SeqCst);
        let guard = self
            .inner
            .interrupt
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(handle) = guard.as_ref() {
            handle.interrupt();
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancelled.load(Ordering::SeqCst)
    }

    fn bind(&self, handle: Arc<InterruptHandle>) {
        let already_cancelled = self.is_cancelled();
        *self
            .inner
            .interrupt
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(handle);
        if already_cancelled {
            self.cancel();
        }
    }

    fn clear(&self) {
        *self
            .inner
            .interrupt
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
    }
}

struct PooledConnection {
    conn: Connection,
    interrupt: Arc<InterruptHandle>,
}

struct PoolState {
    available: Vec<PooledConnection>,
}

struct Inner {
    config: ReadOnlyConfig,
    state: Mutex<PoolState>,
    ready: Condvar,
}

/// A cloneable handle to the bounded read-only connection pool.
#[derive(Clone)]
pub struct ReadOnlyStore {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for ReadOnlyStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ReadOnlyStore")
            .field("max_connections", &self.inner.config.max_connections)
            .finish_non_exhaustive()
    }
}

struct ConnectionPermit<'a> {
    store: &'a ReadOnlyStore,
    pooled: Option<PooledConnection>,
}

impl Drop for ConnectionPermit<'_> {
    fn drop(&mut self) {
        if let Some(pooled) = self.pooled.take() {
            let mut state = self
                .store
                .inner
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.available.push(pooled);
            self.store.inner.ready.notify_one();
        }
    }
}

impl ReadOnlyStore {
    /// Opens `max_connections` read-only connections to `path` eagerly. The
    /// database must already exist; opening never creates or migrates a file.
    pub fn open(path: impl AsRef<Path>, config: ReadOnlyConfig) -> Result<Self, ReadError> {
        if let Err(error) = config.validate() {
            tracing::warn!(error = %error, "MCP read-only configuration invalid");
            return Err(error);
        }
        let path: PathBuf = path.as_ref().to_path_buf();
        if !path.is_file() {
            tracing::warn!("MCP read-only database file is missing");
            return Err(ReadError::DatabaseUnavailable);
        }
        let mut available = Vec::with_capacity(config.max_connections);
        for _ in 0..config.max_connections {
            let conn = open_connection(&path, &config)?;
            let interrupt = Arc::new(conn.get_interrupt_handle());
            available.push(PooledConnection { conn, interrupt });
        }
        Ok(Self {
            inner: Arc::new(Inner {
                config,
                state: Mutex::new(PoolState { available }),
                ready: Condvar::new(),
            }),
        })
    }

    pub fn config(&self) -> &ReadOnlyConfig {
        &self.inner.config
    }

    fn acquire(
        &self,
        cancel: &ReadCancellation,
        deadline: Instant,
    ) -> Result<ConnectionPermit<'_>, ReadError> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        loop {
            if cancel.is_cancelled() {
                return Err(ReadError::Timeout);
            }
            if let Some(pooled) = state.available.pop() {
                return Ok(ConnectionPermit {
                    store: self,
                    pooled: Some(pooled),
                });
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(ReadError::ResourceLimit(
                    "read connection acquisition timed out".to_owned(),
                ));
            }
            let wait = deadline.saturating_duration_since(now);
            let (guard, _) = self
                .inner
                .ready
                .wait_timeout(state, wait)
                .unwrap_or_else(PoisonError::into_inner);
            state = guard;
        }
    }

    /// Runs one operation on a checked-out connection with the progress
    /// handler deadline and cancellation installed. The connection is always
    /// returned to the pool (after clearing the handler and interrupt bind).
    ///
    /// Clearing the handler cannot fail in normal operation; a failure retires
    /// the connection rather than leaving a stale deadline.
    fn with_connection<T>(
        &self,
        cancel: &ReadCancellation,
        deadline: Instant,
        operation: impl FnOnce(&mut Connection) -> Result<T, ReadError>,
    ) -> Result<T, ReadError> {
        let acquire_deadline = deadline.min(
            Instant::now()
                .checked_add(self.inner.config.acquire_timeout)
                .unwrap_or(deadline),
        );
        let mut permit = self.acquire(cancel, acquire_deadline)?;
        let pooled = permit
            .pooled
            .as_mut()
            .expect("connection permit always owns a connection");
        let interrupt = Arc::clone(&pooled.interrupt);
        cancel.bind(interrupt);

        let handler_cancel = cancel.clone();
        let handler_deadline = deadline;
        let handler_installed = match pooled.conn.progress_handler(
            1_000,
            Some(move || handler_cancel.is_cancelled() || Instant::now() >= handler_deadline),
        ) {
            Ok(()) => true,
            Err(error) => {
                log_sqlite_error(&error);
                false
            }
        };

        let result = if handler_installed {
            match operation(&mut pooled.conn) {
                Ok(value) => Ok(value),
                Err(ReadError::DatabaseUnavailable)
                    if cancel.is_cancelled() || Instant::now() >= deadline =>
                {
                    Err(ReadError::Timeout)
                }
                Err(error) => Err(error),
            }
        } else {
            Err(ReadError::DatabaseUnavailable)
        };

        if handler_installed
            && let Err(error) = pooled.conn.progress_handler(1_000, None::<fn() -> bool>)
        {
            log_sqlite_error(&error);
            let _ = permit.pooled.take();
            cancel.clear();
            return Err(ReadError::DatabaseUnavailable);
        }
        cancel.clear();
        result
    }

    /// Read-only overview of storage and search-index state.
    ///
    /// Counts are capped so status polling stays bounded on large retained
    /// databases; MIN/MAX run as separate single-aggregate queries so SQLite
    /// can use the timestamp indexes for seeks.
    pub fn sink_status(
        &self,
        cancel: &ReadCancellation,
        deadline: Instant,
    ) -> Result<SinkStatus, ReadError> {
        self.with_connection(cancel, deadline, |conn| {
            let schema = inspect_schema(conn).map_err(db_unavailable_storage)?;
            if !schema.is_otel_schema {
                tracing::warn!("MCP read-only database is not an otel-sqlite schema");
                return Err(ReadError::DatabaseUnavailable);
            }
            let search = inspect_search_index(conn).map_err(db_unavailable_storage)?;
            let fts_table_present = table_exists(conn, "logs_fts")?;
            let (log_count, log_count_capped) = bounded_count(conn, "log_event", STATUS_COUNT_CAP)?;
            let (span_count, span_count_capped) = bounded_count(conn, "span", STATUS_COUNT_CAP)?;
            let earliest: Option<i64> = conn
                .query_row("SELECT MIN(timestamp_ns) FROM log_event", [], |row| {
                    row.get(0)
                })
                .map_err(db_unavailable)?;
            let latest: Option<i64> = conn
                .query_row("SELECT MAX(timestamp_ns) FROM log_event", [], |row| {
                    row.get(0)
                })
                .map_err(db_unavailable)?;
            let earliest_span: Option<i64> = conn
                .query_row("SELECT MIN(start_time_unix_nano) FROM span", [], |row| {
                    row.get(0)
                })
                .map_err(db_unavailable)?;
            let latest_span: Option<i64> = conn
                .query_row("SELECT MAX(start_time_unix_nano) FROM span", [], |row| {
                    row.get(0)
                })
                .map_err(db_unavailable)?;
            Ok(SinkStatus {
                schema,
                latest_known_schema_version: latest_schema_version(),
                log_count,
                earliest_timestamp_ns: earliest,
                latest_timestamp_ns: latest,
                log_count_capped,
                span_count,
                earliest_span_start_time_ns: earliest_span,
                latest_span_start_time_ns: latest_span,
                span_count_capped,
                search,
                fts_table_present,
            })
        })
    }

    /// Lists distinct resource rows represented by logs, with aggregated
    /// counts/timestamps and distinct instrumentation scopes per resource.
    ///
    /// Scope metadata is collected per resource, bounded per resource and
    /// against the same response byte budget.
    pub fn list_services(
        &self,
        limit: usize,
        max_bytes: usize,
        cancel: &ReadCancellation,
        deadline: Instant,
    ) -> Result<ServiceList, ReadError> {
        if limit == 0 {
            return Err(ReadError::Invalid("limit must be at least 1".to_owned()));
        }
        let fetch_limit = limit
            .checked_add(1)
            .ok_or_else(|| ReadError::Invalid("limit is too large".to_owned()))?;
        let fetch_limit = i64::try_from(fetch_limit)
            .map_err(|_| ReadError::Invalid("limit is too large".to_owned()))?;
        self.with_connection(cancel, deadline, |conn| {
            let mut statement = conn
                .prepare_cached(
                    "SELECT r.id, r.service_name, r.host_name, r.schema_url,
                            r.attributes_json,
                            MIN(le.timestamp_ns), MAX(le.timestamp_ns), COUNT(*),
                            COALESCE(length(r.attributes_json), 0)
                       FROM resource AS r
                       JOIN log_event AS le ON le.resource_id = r.id
                      GROUP BY r.id
                      ORDER BY r.service_name ASC, r.id ASC
                      LIMIT ?1",
                )
                .map_err(db_unavailable)?;
            let mut rows = statement
                .query(params![fetch_limit])
                .map_err(db_unavailable)?;
            let mut services = Vec::new();
            let mut truncated = false;
            let mut used_bytes = 0usize;
            let mut saw_extra = false;
            loop {
                let row = match rows.next() {
                    Ok(Some(row)) => row,
                    Ok(None) => break,
                    Err(error) => return Err(map_error(error, cancel, deadline)),
                };
                if services.len() >= limit {
                    saw_extra = true;
                    break;
                }
                let attr_len: i64 = row.get(8).map_err(db_unavailable)?;
                let approx = usize::try_from(attr_len.max(0)).unwrap_or(usize::MAX);
                if used_bytes.saturating_add(approx).saturating_add(256) > max_bytes {
                    if services.is_empty() {
                        return Err(ReadError::ResourceLimit(
                            "service metadata exceeds response size limit".to_owned(),
                        ));
                    }
                    truncated = true;
                    break;
                }
                let attributes_json: String = row.get(4).map_err(db_unavailable)?;
                let resource = ServiceEntry {
                    resource_id: row.get(0).map_err(db_unavailable)?,
                    service_name: row.get(1).map_err(db_unavailable)?,
                    host_name: row.get(2).map_err(db_unavailable)?,
                    schema_url: row.get(3).map_err(db_unavailable)?,
                    attributes_json,
                    earliest_timestamp_ns: row.get(5).map_err(db_unavailable)?,
                    latest_timestamp_ns: row.get(6).map_err(db_unavailable)?,
                    log_count: row.get(7).map_err(db_unavailable)?,
                    scopes: Vec::new(),
                };
                used_bytes = used_bytes
                    .saturating_add(approx)
                    .saturating_add(resource.service_name.len())
                    .saturating_add(resource.resource_id.len())
                    .saturating_add(256);
                services.push(resource);
            }
            if saw_extra {
                truncated = true;
            }

            for service in &mut services {
                let mut scope_statement = conn
                    .prepare_cached(
                        "SELECT DISTINCT scope_name, scope_version,
                                scope_schema_url, scope_attributes_json,
                                COALESCE(length(scope_attributes_json), 0)
                           FROM log_event
                          WHERE resource_id = ?1
                          ORDER BY scope_name ASC, scope_version ASC,
                                   scope_schema_url ASC, scope_attributes_json ASC
                          LIMIT ?2",
                    )
                    .map_err(db_unavailable)?;
                let mut scope_rows = scope_statement
                    .query(params![service.resource_id, 101_i64])
                    .map_err(db_unavailable)?;
                loop {
                    let row = match scope_rows.next() {
                        Ok(Some(row)) => row,
                        Ok(None) => break,
                        Err(error) => return Err(map_error(error, cancel, deadline)),
                    };
                    let attr_len: i64 = row.get(4).map_err(db_unavailable)?;
                    let attr_len = usize::try_from(attr_len.max(0)).unwrap_or(usize::MAX);
                    if service.scopes.len() >= 100
                        || used_bytes.saturating_add(attr_len).saturating_add(128) > max_bytes
                    {
                        truncated = true;
                        break;
                    }
                    let scope = ScopeEntry {
                        name: row.get(0).map_err(db_unavailable)?,
                        version: row.get(1).map_err(db_unavailable)?,
                        schema_url: row.get(2).map_err(db_unavailable)?,
                        attributes_json: row.get(3).map_err(db_unavailable)?,
                    };
                    let approx = scope
                        .attributes_json
                        .len()
                        .saturating_add(scope.name.as_deref().map_or(0, str::len))
                        .saturating_add(scope.version.as_deref().map_or(0, str::len))
                        .saturating_add(scope.schema_url.as_deref().map_or(0, str::len))
                        .saturating_add(128);
                    used_bytes = used_bytes.saturating_add(approx);
                    service.scopes.push(scope);
                }
            }
            Ok(ServiceList {
                services,
                truncated,
            })
        })
    }

    /// Runs one deterministic, keyset-paginated log query.
    pub fn query_logs(
        &self,
        query: &LogReadQuery,
        cancel: &ReadCancellation,
        deadline: Instant,
    ) -> Result<LogQueryPage, ReadError> {
        if query.limit == 0 {
            return Err(ReadError::Invalid("limit must be at least 1".to_owned()));
        }
        if query.max_bytes == 0 {
            return Err(ReadError::Invalid(
                "response size limit must be at least 1".to_owned(),
            ));
        }
        validate_nonempty("service_name", query.service_name.as_deref())?;
        validate_nonempty("severity_text", query.severity_text.as_deref())?;
        if let Some(severity) = query.severity_number
            && severity > 24
        {
            return Err(ReadError::Invalid(
                "severity_number must be in 0..=24".to_owned(),
            ));
        }
        if let (Some(start), Some(end)) = (query.start_ns, query.end_ns)
            && start >= end
        {
            return Err(ReadError::Invalid(
                "start_time must be earlier than end_time".to_owned(),
            ));
        }
        if query
            .text_query
            .as_deref()
            .is_some_and(|text| text.trim().is_empty())
        {
            return Err(ReadError::Invalid(
                "text_query must not be empty".to_owned(),
            ));
        }
        let fetch_limit = query
            .limit
            .checked_add(1)
            .ok_or_else(|| ReadError::Invalid("limit is too large".to_owned()))?;
        let fetch_limit = i64::try_from(fetch_limit)
            .map_err(|_| ReadError::Invalid("limit is too large".to_owned()))?;

        self.with_connection(cancel, deadline, |conn| {
            let search = inspect_search_index(conn).map_err(db_unavailable_storage)?;
            if query.text_query.is_some() {
                ensure_text_search_available(conn)?;
            }
            let mut sql = String::from(
                "SELECT le.id, le.timestamp_ns, le.observed_timestamp_ns,
                        le.severity_number, le.severity_text,
                        le.trace_id, le.span_id, le.body, le.event_name,
                        le.flags, le.dropped_attributes_count,
                        le.attributes_json,
                        le.scope_name, le.scope_version,
                        le.scope_schema_url, le.scope_attributes_json,
                        r.id, r.service_name, r.host_name, r.schema_url,
                        r.attributes_json,
                        COALESCE(length(le.body), 0)
                            + COALESCE(length(le.attributes_json), 0)
                            + COALESCE(length(le.scope_attributes_json), 0)
                            + COALESCE(length(r.attributes_json), 0)
                            + COALESCE(length(le.severity_text), 0)
                            + COALESCE(length(le.event_name), 0)
                            + COALESCE(length(le.scope_name), 0)
                            + COALESCE(length(le.scope_version), 0)
                            + COALESCE(length(le.scope_schema_url), 0)
                            + COALESCE(length(r.service_name), 0)
                            + COALESCE(length(r.host_name), 0)
                            + COALESCE(length(r.schema_url), 0)
                            + 512
                   FROM log_event AS le
                   JOIN resource AS r ON r.id = le.resource_id",
            );
            let mut where_parts: Vec<String> = Vec::new();
            let mut values: Vec<Value> = Vec::new();
            if let Some(service) = &query.service_name {
                where_parts.push("r.service_name = ?".to_owned());
                values.push(Value::Text(service.clone()));
            }
            if let Some(severity_text) = &query.severity_text {
                where_parts.push("le.severity_text = ?".to_owned());
                values.push(Value::Text(severity_text.clone()));
            }
            if let Some(severity_number) = query.severity_number {
                where_parts.push("le.severity_number = ?".to_owned());
                values.push(Value::Integer(i64::from(severity_number)));
            }
            if let Some(trace_id) = query.trace_id {
                where_parts.push("le.trace_id = ?".to_owned());
                values.push(Value::Blob(trace_id.to_vec()));
            }
            if let Some(span_id) = query.span_id {
                where_parts.push("le.span_id = ?".to_owned());
                values.push(Value::Blob(span_id.to_vec()));
            }
            if let Some(start) = query.start_ns {
                where_parts.push("le.timestamp_ns >= ?".to_owned());
                values.push(Value::Integer(start));
            }
            if let Some(end) = query.end_ns {
                where_parts.push("le.timestamp_ns < ?".to_owned());
                values.push(Value::Integer(end));
            }
            if let Some(text) = &query.text_query {
                where_parts.push(
                    "le.id IN (SELECT rowid FROM logs_fts WHERE logs_fts MATCH ?)".to_owned(),
                );
                values.push(Value::Text(text.clone()));
            }
            if let Some(cursor) = query.cursor {
                where_parts.push(
                    "(le.timestamp_ns < ? OR (le.timestamp_ns = ? AND le.id < ?))".to_owned(),
                );
                values.push(Value::Integer(cursor.timestamp_ns));
                values.push(Value::Integer(cursor.timestamp_ns));
                values.push(Value::Integer(cursor.id));
            }
            if !where_parts.is_empty() {
                sql.push_str(" WHERE ");
                sql.push_str(&where_parts.join(" AND "));
            }
            sql.push_str(" ORDER BY le.timestamp_ns DESC, le.id DESC LIMIT ?");
            values.push(Value::Integer(fetch_limit));

            let mut statement = conn.prepare_cached(&sql).map_err(db_unavailable)?;
            let mut rows = statement
                .query(params_from_iter(values.iter()))
                .map_err(|error| {
                    map_query_error(error, query.text_query.is_some(), cancel, deadline)
                })?;
            let mut logs = Vec::new();
            let mut used_bytes = 0usize;
            let mut has_more = false;
            let mut truncated_by_size = false;
            let mut next_cursor = None;
            loop {
                let row = match rows.next() {
                    Ok(Some(row)) => row,
                    Ok(None) => break,
                    Err(error) => {
                        return Err(map_query_error(
                            error,
                            query.text_query.is_some(),
                            cancel,
                            deadline,
                        ));
                    }
                };
                if logs.len() >= query.limit {
                    has_more = true;
                    break;
                }
                let row_bytes = row.get::<_, i64>(21).map_err(db_unavailable)?;
                let row_bytes = usize::try_from(row_bytes.max(0)).unwrap_or(usize::MAX);
                if used_bytes.saturating_add(row_bytes) > query.max_bytes {
                    if logs.is_empty() {
                        return Err(ReadError::ResourceLimit(
                            "log record exceeds response size limit".to_owned(),
                        ));
                    }
                    has_more = true;
                    truncated_by_size = true;
                    break;
                }
                let record = read_log_record(row).map_err(db_unavailable)?;
                next_cursor = Some(LogCursor {
                    timestamp_ns: record.timestamp_ns,
                    id: record.id,
                });
                used_bytes = used_bytes.saturating_add(row_bytes);
                logs.push(record);
            }
            Ok(LogQueryPage {
                logs,
                has_more,
                next_cursor: if has_more { next_cursor } else { None },
                truncated_by_size,
                search,
            })
        })
    }

    /// Retrieves one full log record by `log_event.id`.
    ///
    /// The record length is checked before the query that materializes the
    /// large text columns, so oversized rows are never fetched into memory.
    pub fn get_log(
        &self,
        id: i64,
        max_bytes: usize,
        cancel: &ReadCancellation,
        deadline: Instant,
    ) -> Result<Option<LogRecordView>, ReadError> {
        if id < 1 {
            return Err(ReadError::Invalid(
                "id must be a positive integer".to_owned(),
            ));
        }
        if max_bytes == 0 {
            return Err(ReadError::Invalid(
                "response size limit must be at least 1".to_owned(),
            ));
        }
        self.with_connection(cancel, deadline, |conn| {
            let mut statement = conn
                .prepare_cached(
                    "SELECT le.id, le.timestamp_ns, le.observed_timestamp_ns,
                            le.severity_number, le.severity_text,
                            le.trace_id, le.span_id, le.body, le.event_name,
                            le.flags, le.dropped_attributes_count,
                            le.attributes_json,
                            le.scope_name, le.scope_version,
                            le.scope_schema_url, le.scope_attributes_json,
                            r.id, r.service_name, r.host_name, r.schema_url,
                            r.attributes_json,
                            COALESCE(length(le.body), 0)
                                + COALESCE(length(le.attributes_json), 0)
                                + COALESCE(length(le.scope_attributes_json), 0)
                                + COALESCE(length(r.attributes_json), 0)
                                + COALESCE(length(le.severity_text), 0)
                                + COALESCE(length(le.event_name), 0)
                                + COALESCE(length(le.scope_name), 0)
                                + COALESCE(length(le.scope_version), 0)
                                + COALESCE(length(le.scope_schema_url), 0)
                                + COALESCE(length(r.service_name), 0)
                                + COALESCE(length(r.host_name), 0)
                                + COALESCE(length(r.schema_url), 0)
                                + 512
                       FROM log_event AS le
                       JOIN resource AS r ON r.id = le.resource_id
                      WHERE le.id = ?1",
                )
                .map_err(db_unavailable)?;
            let row = statement
                .query_row(params![id], |row| Ok(row.get::<_, i64>(21)))
                .optional()
                .map_err(|error| map_error(error, cancel, deadline))?;
            let Some(row_bytes) = row else {
                return Ok(None);
            };
            let row_bytes =
                usize::try_from(row_bytes.map_err(db_unavailable)?.max(0)).unwrap_or(usize::MAX);
            if row_bytes > max_bytes {
                return Err(ReadError::ResourceLimit(
                    "log record exceeds response size limit".to_owned(),
                ));
            }
            let record = statement
                .query_row(params![id], read_log_record)
                .optional()
                .map_err(|error| map_error(error, cancel, deadline))?
                .ok_or(ReadError::NotFound)?;
            Ok(Some(record))
        })
    }

    /// Lists distinct span resources with aggregated span counts/timestamps
    /// and distinct instrumentation scopes per resource.
    pub fn list_trace_services(
        &self,
        limit: usize,
        max_bytes: usize,
        cancel: &ReadCancellation,
        deadline: Instant,
    ) -> Result<TraceServiceList, ReadError> {
        if limit == 0 {
            return Err(ReadError::Invalid("limit must be at least 1".to_owned()));
        }
        let fetch_limit = limit
            .checked_add(1)
            .ok_or_else(|| ReadError::Invalid("limit is too large".to_owned()))?;
        let fetch_limit = i64::try_from(fetch_limit)
            .map_err(|_| ReadError::Invalid("limit is too large".to_owned()))?;
        self.with_connection(cancel, deadline, |conn| {
            let mut statement = conn
                .prepare_cached(
                    "SELECT r.id, r.service_name, r.host_name, r.schema_url,
                            r.attributes_json,
                            MIN(s.start_time_unix_nano), MAX(s.end_time_unix_nano), COUNT(*),
                            COALESCE(length(r.attributes_json), 0)
                       FROM resource AS r
                       JOIN span AS s ON s.resource_id = r.id
                      GROUP BY r.id
                      ORDER BY r.service_name ASC, r.id ASC
                      LIMIT ?1",
                )
                .map_err(db_unavailable)?;
            let mut rows = statement
                .query(params![fetch_limit])
                .map_err(db_unavailable)?;
            let mut services = Vec::new();
            let mut truncated = false;
            let mut used_bytes = 0usize;
            let mut saw_extra = false;
            loop {
                let row = match rows.next() {
                    Ok(Some(row)) => row,
                    Ok(None) => break,
                    Err(error) => return Err(map_error(error, cancel, deadline)),
                };
                if services.len() >= limit {
                    saw_extra = true;
                    break;
                }
                let attr_len: i64 = row.get(8).map_err(db_unavailable)?;
                let approx = usize::try_from(attr_len.max(0)).unwrap_or(usize::MAX);
                if used_bytes.saturating_add(approx).saturating_add(256) > max_bytes {
                    if services.is_empty() {
                        return Err(ReadError::ResourceLimit(
                            "service metadata exceeds response size limit".to_owned(),
                        ));
                    }
                    truncated = true;
                    break;
                }
                let attributes_json: String = row.get(4).map_err(db_unavailable)?;
                let service = TraceServiceEntry {
                    resource_id: row.get(0).map_err(db_unavailable)?,
                    service_name: row.get(1).map_err(db_unavailable)?,
                    host_name: row.get(2).map_err(db_unavailable)?,
                    schema_url: row.get(3).map_err(db_unavailable)?,
                    attributes_json,
                    earliest_start_time_ns: row.get(5).map_err(db_unavailable)?,
                    latest_end_time_ns: row.get(6).map_err(db_unavailable)?,
                    span_count: row.get(7).map_err(db_unavailable)?,
                    scopes: Vec::new(),
                };
                used_bytes = used_bytes
                    .saturating_add(approx)
                    .saturating_add(service.service_name.len())
                    .saturating_add(service.resource_id.len())
                    .saturating_add(256);
                services.push(service);
            }
            if saw_extra {
                truncated = true;
            }
            for service in &mut services {
                let mut scope_statement = conn
                    .prepare_cached(
                        "SELECT DISTINCT scope_name, scope_version,
                                scope_schema_url, scope_attributes_json,
                                COALESCE(length(scope_attributes_json), 0)
                           FROM span
                          WHERE resource_id = ?1
                          ORDER BY scope_name ASC, scope_version ASC,
                                   scope_schema_url ASC, scope_attributes_json ASC
                          LIMIT ?2",
                    )
                    .map_err(db_unavailable)?;
                let mut scope_rows = scope_statement
                    .query(params![service.resource_id, 101_i64])
                    .map_err(db_unavailable)?;
                loop {
                    let row = match scope_rows.next() {
                        Ok(Some(row)) => row,
                        Ok(None) => break,
                        Err(error) => return Err(map_error(error, cancel, deadline)),
                    };
                    let attr_len: i64 = row.get(4).map_err(db_unavailable)?;
                    let attr_len = usize::try_from(attr_len.max(0)).unwrap_or(usize::MAX);
                    if service.scopes.len() >= 100
                        || used_bytes.saturating_add(attr_len).saturating_add(128) > max_bytes
                    {
                        truncated = true;
                        break;
                    }
                    let scope = ScopeEntry {
                        name: row.get(0).map_err(db_unavailable)?,
                        version: row.get(1).map_err(db_unavailable)?,
                        schema_url: row.get(2).map_err(db_unavailable)?,
                        attributes_json: row.get(3).map_err(db_unavailable)?,
                    };
                    used_bytes = used_bytes.saturating_add(attr_len).saturating_add(128);
                    service.scopes.push(scope);
                }
            }
            Ok(TraceServiceList {
                services,
                truncated,
            })
        })
    }

    /// Runs one deterministic keyset-paginated span query.
    pub fn query_spans(
        &self,
        query: &SpanReadQuery,
        cancel: &ReadCancellation,
        deadline: Instant,
    ) -> Result<SpanQueryPage, ReadError> {
        if query.limit == 0 {
            return Err(ReadError::Invalid("limit must be at least 1".to_owned()));
        }
        if query.max_bytes == 0 {
            return Err(ReadError::Invalid(
                "response size limit must be at least 1".to_owned(),
            ));
        }
        validate_nonempty("service_name", query.service_name.as_deref())?;
        validate_nonempty("name", query.name.as_deref())?;
        if let Some(code) = query.status_code
            && code > 2
        {
            return Err(ReadError::Invalid(
                "status_code must be 0 (unset), 1 (ok) or 2 (error)".to_owned(),
            ));
        }
        if let (Some(start), Some(end)) = (query.start_ns, query.end_ns)
            && start >= end
        {
            return Err(ReadError::Invalid(
                "start_time must be earlier than end_time".to_owned(),
            ));
        }
        let fetch_limit = query
            .limit
            .checked_add(1)
            .ok_or_else(|| ReadError::Invalid("limit is too large".to_owned()))?;
        let fetch_limit = i64::try_from(fetch_limit)
            .map_err(|_| ReadError::Invalid("limit is too large".to_owned()))?;

        self.with_connection(cancel, deadline, |conn| {
            let mut sql = format!(
                "SELECT {SPAN_SELECT_COLUMNS}, {SPAN_ROW_BYTES}
                   FROM span AS s
                   JOIN resource AS r ON r.id = s.resource_id"
            );
            let mut where_parts: Vec<String> = Vec::new();
            let mut values: Vec<Value> = Vec::new();
            if let Some(service) = &query.service_name {
                where_parts.push("r.service_name = ?".to_owned());
                values.push(Value::Text(service.clone()));
            }
            if let Some(name) = &query.name {
                where_parts.push("s.name = ?".to_owned());
                values.push(Value::Text(name.clone()));
            }
            if let Some(trace_id) = query.trace_id {
                where_parts.push("s.trace_id = ?".to_owned());
                values.push(Value::Blob(trace_id.to_vec()));
            }
            if let Some(span_id) = query.span_id {
                where_parts.push("s.span_id = ?".to_owned());
                values.push(Value::Blob(span_id.to_vec()));
            }
            if let Some(status_code) = query.status_code {
                where_parts.push("s.status_code = ?".to_owned());
                values.push(Value::Integer(i64::from(status_code)));
            }
            if let Some(start) = query.start_ns {
                where_parts.push("s.start_time_unix_nano >= ?".to_owned());
                values.push(Value::Integer(start));
            }
            if let Some(end) = query.end_ns {
                where_parts.push("s.start_time_unix_nano < ?".to_owned());
                values.push(Value::Integer(end));
            }
            if let Some(cursor) = query.cursor {
                where_parts.push(
                    match query.order {
                        SpanReadOrder::NewestFirst => {
                            "(s.start_time_unix_nano < ? OR (s.start_time_unix_nano = ? AND s.id < ?))"
                        }
                        SpanReadOrder::OldestFirst => {
                            "(s.start_time_unix_nano > ? OR (s.start_time_unix_nano = ? AND s.id > ?))"
                        }
                    }
                    .to_owned(),
                );
                values.push(Value::Integer(cursor.start_time_unix_nano));
                values.push(Value::Integer(cursor.start_time_unix_nano));
                values.push(Value::Integer(cursor.id));
            }
            if !where_parts.is_empty() {
                sql.push_str(" WHERE ");
                sql.push_str(&where_parts.join(" AND "));
            }
            sql.push_str(match query.order {
                SpanReadOrder::NewestFirst => {
                    " ORDER BY s.start_time_unix_nano DESC, s.id DESC LIMIT ?"
                }
                SpanReadOrder::OldestFirst => {
                    " ORDER BY s.start_time_unix_nano ASC, s.id ASC LIMIT ?"
                }
            });
            values.push(Value::Integer(fetch_limit));

            let mut statement = conn
                .prepare_cached(&sql)
                .map_err(db_unavailable)?;
            let mut rows = statement
                .query(params_from_iter(values.iter()))
                .map_err(|error| map_error(error, cancel, deadline))?;
            let mut spans = Vec::new();
            let mut used_bytes = 0usize;
            let mut has_more = false;
            let mut truncated_by_size = false;
            let mut next_cursor = None;
            loop {
                let row = match rows.next() {
                    Ok(Some(row)) => row,
                    Ok(None) => break,
                    Err(error) => return Err(map_error(error, cancel, deadline)),
                };
                if spans.len() >= query.limit {
                    has_more = true;
                    break;
                }
                let row_bytes = row
                    .get::<_, i64>(27)
                    .map_err(db_unavailable)?;
                let row_bytes = usize::try_from(row_bytes.max(0)).unwrap_or(usize::MAX);
                if used_bytes.saturating_add(row_bytes) > query.max_bytes {
                    if spans.is_empty() {
                        return Err(ReadError::ResourceLimit(
                            "span record exceeds response size limit".to_owned(),
                        ));
                    }
                    has_more = true;
                    truncated_by_size = true;
                    break;
                }
                let span = read_span_record(row).map_err(db_unavailable)?;
                next_cursor = Some(SpanCursor {
                    start_time_unix_nano: span.start_time_unix_nano,
                    id: span.id,
                });
                used_bytes = used_bytes.saturating_add(row_bytes);
                spans.push(span);
            }
            Ok(SpanQueryPage {
                spans,
                has_more,
                next_cursor: if has_more { next_cursor } else { None },
                truncated_by_size,
            })
        })
    }

    /// Retrieves one full span record by `span.id`.
    pub fn get_span(
        &self,
        id: i64,
        max_bytes: usize,
        cancel: &ReadCancellation,
        deadline: Instant,
    ) -> Result<Option<SpanRecordView>, ReadError> {
        if id < 1 {
            return Err(ReadError::Invalid(
                "id must be a positive integer".to_owned(),
            ));
        }
        if max_bytes == 0 {
            return Err(ReadError::Invalid(
                "response size limit must be at least 1".to_owned(),
            ));
        }
        self.with_connection(cancel, deadline, |conn| {
            let mut statement = conn
                .prepare_cached(&format!(
                    "SELECT {SPAN_SELECT_COLUMNS}, {SPAN_ROW_BYTES}
                       FROM span AS s
                       JOIN resource AS r ON r.id = s.resource_id
                      WHERE s.id = ?1"
                ))
                .map_err(db_unavailable)?;
            let row_bytes = statement
                .query_row(params![id], |row| Ok(row.get::<_, i64>(27)))
                .optional()
                .map_err(|error| map_error(error, cancel, deadline))?;
            let Some(row_bytes) = row_bytes else {
                return Ok(None);
            };
            let row_bytes =
                usize::try_from(row_bytes.map_err(db_unavailable)?.max(0)).unwrap_or(usize::MAX);
            if row_bytes > max_bytes {
                return Err(ReadError::ResourceLimit(
                    "span record exceeds response size limit".to_owned(),
                ));
            }
            let span = statement
                .query_row(params![id], read_span_record)
                .optional()
                .map_err(|error| map_error(error, cancel, deadline))?
                .ok_or(ReadError::NotFound)?;
            Ok(Some(span))
        })
    }

    /// Executes one read-only SQL query under an authorizer that denies every
    /// non-read operation (including DDL, DML, PRAGMA, ATTACH, transactions
    /// and extension loading), with rows and response bytes bounded.
    ///
    /// Each SQLite value is bounded by a share of the whole response budget.
    /// SQLite limits apply per value, so this keeps the sum of all columns of
    /// one row proportional to `max_bytes` before Rust copies anything; the
    /// result loop also checks the remaining budget before cloning each cell.
    pub fn query_sql(
        &self,
        sql: &str,
        limit: usize,
        max_bytes: usize,
        max_sql_bytes: usize,
        cancel: &ReadCancellation,
        deadline: Instant,
    ) -> Result<SqlQueryResult, ReadError> {
        let trimmed = sql.trim();
        if trimmed.is_empty() {
            return Err(ReadError::Invalid("sql must not be empty".to_owned()));
        }
        if trimmed.len() > max_sql_bytes {
            return Err(ReadError::ResourceLimit(format!(
                "sql exceeds {max_sql_bytes} bytes"
            )));
        }
        if sql.contains('\0') {
            return Err(ReadError::Invalid("sql contains a NUL byte".to_owned()));
        }
        if limit == 0 {
            return Err(ReadError::Invalid("limit must be at least 1".to_owned()));
        }
        if max_bytes == 0 {
            return Err(ReadError::Invalid(
                "response size limit must be at least 1".to_owned(),
            ));
        }
        self.with_connection(cancel, deadline, |conn| {
            let denied = Arc::new(AtomicBool::new(false));
            let denied_cb = Arc::clone(&denied);
            conn.authorizer(Some(move |context: AuthContext<'_>| match context.action {
                AuthAction::Select | AuthAction::Recursive => Authorization::Allow,
                AuthAction::Read { table_name, .. } => {
                    if table_name.to_ascii_lowercase().starts_with("pragma_") {
                        denied_cb.store(true, Ordering::SeqCst);
                        Authorization::Deny
                    } else {
                        Authorization::Allow
                    }
                }
                AuthAction::Function { function_name } => {
                    let lower = function_name.to_ascii_lowercase();
                    if matches!(lower.as_str(), "randomblob" | "zeroblob" | "load_extension")
                        || lower.starts_with("pragma_")
                    {
                        denied_cb.store(true, Ordering::SeqCst);
                        Authorization::Deny
                    } else {
                        Authorization::Allow
                    }
                }
                _ => {
                    denied_cb.store(true, Ordering::SeqCst);
                    Authorization::Deny
                }
            }))
            .map_err(db_unavailable)?;
            let result =
                execute_query_sql(conn, trimmed, limit, max_bytes, &denied, cancel, deadline);
            if let Err(error) = conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>) {
                log_sqlite_error(&error);
                return Err(ReadError::DatabaseUnavailable);
            }
            result
        })
    }
}

const SPAN_SELECT_COLUMNS: &str = "s.id, s.trace_id, s.span_id, s.parent_span_id,
    s.trace_state, s.flags, s.name, s.kind,
    s.start_time_unix_nano, s.end_time_unix_nano,
    s.status_code, s.status_message, s.attributes_json,
    s.dropped_attributes_count, s.events_json, s.dropped_events_count,
    s.links_json, s.dropped_links_count,
    s.scope_name, s.scope_version, s.scope_schema_url, s.scope_attributes_json,
    r.id, r.service_name, r.host_name, r.schema_url, r.attributes_json";

const SPAN_ROW_BYTES: &str = "COALESCE(length(s.trace_state), 0)
    + COALESCE(length(s.name), 0)
    + COALESCE(length(s.status_message), 0)
    + COALESCE(length(s.attributes_json), 0)
    + COALESCE(length(s.events_json), 0)
    + COALESCE(length(s.links_json), 0)
    + COALESCE(length(s.scope_name), 0)
    + COALESCE(length(s.scope_version), 0)
    + COALESCE(length(s.scope_schema_url), 0)
    + COALESCE(length(s.scope_attributes_json), 0)
    + COALESCE(length(r.service_name), 0)
    + COALESCE(length(r.host_name), 0)
    + COALESCE(length(r.schema_url), 0)
    + COALESCE(length(r.attributes_json), 0)
    + 512";

fn execute_query_sql(
    conn: &Connection,
    sql: &str,
    limit: usize,
    max_bytes: usize,
    denied: &AtomicBool,
    cancel: &ReadCancellation,
    deadline: Instant,
) -> Result<SqlQueryResult, ReadError> {
    let mut statement = match conn.prepare(sql) {
        Ok(statement) => statement,
        Err(rusqlite::Error::MultipleStatement) => {
            return Err(ReadError::Invalid(
                "multiple SQL statements are not allowed".to_owned(),
            ));
        }
        Err(error) => return Err(map_sql_error(error, denied, cancel, deadline)),
    };
    let columns: Vec<String> = statement.column_names().map(str::to_owned).collect();
    let columns_bytes: usize = columns.iter().map(|name| name.len() + 4).sum();
    if columns_bytes > max_bytes {
        return Err(ReadError::ResourceLimit(
            "result columns exceed response size limit".to_owned(),
        ));
    }
    let per_cell_limit = max_bytes / columns.len().max(1);
    let per_cell_limit = i32::try_from(per_cell_limit.max(128)).unwrap_or(i32::MAX);
    let previous_length = match conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, per_cell_limit) {
        Ok(previous) => previous,
        Err(error) => {
            log_sqlite_error(&error);
            return Err(ReadError::DatabaseUnavailable);
        }
    };
    let result = run_prepared_query_sql(
        &mut statement,
        columns,
        columns_bytes,
        limit,
        max_bytes,
        denied,
        cancel,
        deadline,
    );
    if let Err(error) = conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, previous_length) {
        log_sqlite_error(&error);
        return Err(ReadError::DatabaseUnavailable);
    }
    result
}

#[allow(clippy::too_many_arguments)]
fn run_prepared_query_sql(
    statement: &mut rusqlite::Statement<'_>,
    columns: Vec<String>,
    columns_bytes: usize,
    limit: usize,
    max_bytes: usize,
    denied: &AtomicBool,
    cancel: &ReadCancellation,
    deadline: Instant,
) -> Result<SqlQueryResult, ReadError> {
    let mut rows = statement
        .query([])
        .map_err(|error| map_sql_error(error, denied, cancel, deadline))?;
    let mut out_rows = Vec::new();
    let mut used_bytes = columns_bytes.saturating_add(64);
    let mut truncated = false;
    loop {
        let row = match rows.next() {
            Ok(Some(row)) => row,
            Ok(None) => break,
            Err(error) => return Err(map_sql_error(error, denied, cancel, deadline)),
        };
        if out_rows.len() >= limit {
            truncated = true;
            break;
        }
        let mut cells = Vec::with_capacity(columns.len());
        let mut row_bytes = 0usize;
        let mut row_exceeded = false;
        for index in 0..columns.len() {
            let value = row
                .get_ref(index)
                .map_err(|error| map_sql_error(error, denied, cancel, deadline))?;
            let cell_bytes = value_ref_bytes(&value).saturating_add(2);
            if used_bytes
                .saturating_add(row_bytes)
                .saturating_add(cell_bytes)
                > max_bytes
            {
                row_exceeded = true;
                break;
            }
            let cell = match value {
                ValueRef::Null => SqlCell::Null,
                ValueRef::Integer(value) => SqlCell::Integer(value),
                ValueRef::Real(value) => {
                    if value.is_finite() {
                        SqlCell::Real(value)
                    } else {
                        SqlCell::Null
                    }
                }
                ValueRef::Text(bytes) => SqlCell::Text(String::from_utf8_lossy(bytes).into_owned()),
                ValueRef::Blob(bytes) => SqlCell::Blob(bytes.to_vec()),
            };
            row_bytes = row_bytes.saturating_add(cell_bytes);
            cells.push(cell);
        }
        if row_exceeded {
            if out_rows.is_empty() {
                return Err(ReadError::ResourceLimit(
                    "query row exceeds response size limit".to_owned(),
                ));
            }
            truncated = true;
            break;
        }
        used_bytes = used_bytes.saturating_add(row_bytes);
        out_rows.push(cells);
    }
    Ok(SqlQueryResult {
        columns,
        rows: out_rows,
        truncated,
    })
}

fn value_ref_bytes(value: &ValueRef<'_>) -> usize {
    match value {
        ValueRef::Null => 4,
        ValueRef::Integer(_) => 20,
        ValueRef::Real(_) => 24,
        ValueRef::Text(bytes) => bytes.len(),
        ValueRef::Blob(bytes) => bytes.len().saturating_mul(2),
    }
}

fn map_sql_error(
    error: rusqlite::Error,
    denied: &AtomicBool,
    cancel: &ReadCancellation,
    deadline: Instant,
) -> ReadError {
    if cancel.is_cancelled() || Instant::now() >= deadline || is_interrupted(&error) {
        return ReadError::Timeout;
    }
    if denied.load(Ordering::SeqCst) {
        return ReadError::Invalid("only read-only SELECT queries are allowed".to_owned());
    }
    if matches!(
        error,
        rusqlite::Error::SqliteFailure(ref failure, _)
            if failure.code == ErrorCode::AuthorizationForStatementDenied
    ) || matches!(error, rusqlite::Error::MultipleStatement)
    {
        return ReadError::Invalid("only read-only SELECT queries are allowed".to_owned());
    }
    if matches!(
        error,
        rusqlite::Error::SqliteFailure(ref failure, _)
            if failure.code == ErrorCode::TooBig
    ) {
        return ReadError::ResourceLimit("query result exceeds response size limit".to_owned());
    }
    if matches!(
        error,
        rusqlite::Error::SqliteFailure(ref failure, _)
            if failure.code == ErrorCode::Unknown
    ) {
        return ReadError::Invalid("invalid SQL statement".to_owned());
    }
    if matches!(error, rusqlite::Error::Empty)
        || matches!(error, rusqlite::Error::InvalidParameterCount(..))
        || matches!(error, rusqlite::Error::SqlInputError { .. })
    {
        return ReadError::Invalid("invalid SQL statement".to_owned());
    }
    db_unavailable(error)
}

fn read_span_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<SpanRecordView> {
    let kind: i64 = row.get(7)?;
    let status_code: i64 = row.get(10)?;
    Ok(SpanRecordView {
        id: row.get(0)?,
        trace_id: row.get(1)?,
        span_id: row.get(2)?,
        parent_span_id: row.get(3)?,
        trace_state: row.get(4)?,
        flags: row.get(5)?,
        name: row.get(6)?,
        kind: u8::try_from(kind.clamp(0, 255)).unwrap_or(0),
        start_time_unix_nano: row.get(8)?,
        end_time_unix_nano: row.get(9)?,
        status_code: u8::try_from(status_code.clamp(0, 255)).unwrap_or(0),
        status_message: row.get(11)?,
        attributes_json: row.get(12)?,
        dropped_attributes_count: row.get(13)?,
        events_json: row.get(14)?,
        dropped_events_count: row.get(15)?,
        links_json: row.get(16)?,
        dropped_links_count: row.get(17)?,
        scope: ScopeView {
            name: row.get(18)?,
            version: row.get(19)?,
            schema_url: row.get(20)?,
            attributes_json: row.get(21)?,
        },
        resource: ResourceView {
            id: row.get(22)?,
            service_name: row.get(23)?,
            host_name: row.get(24)?,
            schema_url: row.get(25)?,
            attributes_json: row.get(26)?,
        },
    })
}

/// A single log record plus its joined resource and scope metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LogRecordView {
    pub id: i64,
    pub timestamp_ns: i64,
    pub observed_timestamp_ns: i64,
    pub severity_number: u8,
    pub severity_text: Option<String>,
    #[serde(skip)]
    pub trace_id: Option<Vec<u8>>,
    #[serde(skip)]
    pub span_id: Option<Vec<u8>>,
    pub body: Option<String>,
    pub event_name: Option<String>,
    pub flags: i64,
    pub dropped_attributes_count: i64,
    pub attributes_json: String,
    pub scope: ScopeView,
    pub resource: ResourceView,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ScopeView {
    pub name: Option<String>,
    pub version: Option<String>,
    pub schema_url: Option<String>,
    pub attributes_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ResourceView {
    pub id: String,
    pub service_name: String,
    pub host_name: Option<String>,
    pub schema_url: Option<String>,
    pub attributes_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ScopeEntry {
    pub name: Option<String>,
    pub version: Option<String>,
    pub schema_url: Option<String>,
    pub attributes_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ServiceEntry {
    pub resource_id: String,
    pub service_name: String,
    pub host_name: Option<String>,
    pub schema_url: Option<String>,
    pub attributes_json: String,
    pub earliest_timestamp_ns: i64,
    pub latest_timestamp_ns: i64,
    pub log_count: i64,
    pub scopes: Vec<ScopeEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ServiceList {
    pub services: Vec<ServiceEntry>,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SinkStatus {
    pub schema: SchemaStatus,
    pub latest_known_schema_version: &'static str,
    pub log_count: i64,
    pub log_count_capped: bool,
    pub earliest_timestamp_ns: Option<i64>,
    pub latest_timestamp_ns: Option<i64>,
    pub span_count: i64,
    pub span_count_capped: bool,
    pub earliest_span_start_time_ns: Option<i64>,
    pub latest_span_start_time_ns: Option<i64>,
    pub search: Option<SearchIndexStatus>,
    pub fts_table_present: bool,
}

/// Upper bound on rows examined for sink status counts.
const STATUS_COUNT_CAP: i64 = 100_000;

fn bounded_count(
    conn: &Connection,
    table: &'static str,
    cap: i64,
) -> Result<(i64, bool), ReadError> {
    let sql = format!("SELECT COUNT(*) FROM (SELECT 1 FROM {table} LIMIT ?1)");
    let count: i64 = conn
        .query_row(&sql, params![cap.saturating_add(1)], |row| row.get(0))
        .map_err(db_unavailable)?;
    if count > cap {
        Ok((cap, true))
    } else {
        Ok((count, false))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TraceServiceEntry {
    pub resource_id: String,
    pub service_name: String,
    pub host_name: Option<String>,
    pub schema_url: Option<String>,
    pub attributes_json: String,
    pub earliest_start_time_ns: i64,
    pub latest_end_time_ns: i64,
    pub span_count: i64,
    pub scopes: Vec<ScopeEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TraceServiceList {
    pub services: Vec<TraceServiceEntry>,
    pub truncated: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum SpanReadOrder {
    NewestFirst,
    OldestFirst,
}

/// Structured keyset cursor position for span queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct SpanCursor {
    pub start_time_unix_nano: i64,
    pub id: i64,
}

#[derive(Debug, Clone)]
pub struct SpanReadQuery {
    pub service_name: Option<String>,
    pub name: Option<String>,
    pub trace_id: Option<[u8; 16]>,
    pub span_id: Option<[u8; 8]>,
    pub status_code: Option<u8>,
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
    pub limit: usize,
    pub cursor: Option<SpanCursor>,
    pub order: SpanReadOrder,
    pub max_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SpanRecordView {
    pub id: i64,
    #[serde(skip)]
    pub trace_id: Option<Vec<u8>>,
    #[serde(skip)]
    pub span_id: Option<Vec<u8>>,
    #[serde(skip)]
    pub parent_span_id: Option<Vec<u8>>,
    pub trace_state: Option<String>,
    pub flags: i64,
    pub name: Option<String>,
    pub kind: u8,
    pub start_time_unix_nano: i64,
    pub end_time_unix_nano: i64,
    pub status_code: u8,
    pub status_message: Option<String>,
    pub attributes_json: String,
    pub dropped_attributes_count: i64,
    pub events_json: String,
    pub dropped_events_count: i64,
    pub links_json: String,
    pub dropped_links_count: i64,
    pub scope: ScopeView,
    pub resource: ResourceView,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SpanQueryPage {
    pub spans: Vec<SpanRecordView>,
    pub has_more: bool,
    pub next_cursor: Option<SpanCursor>,
    pub truncated_by_size: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub enum SqlCell {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SqlQueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<SqlCell>>,
    pub truncated: bool,
}

/// Structured keyset cursor position for `query_logs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct LogCursor {
    pub timestamp_ns: i64,
    pub id: i64,
}

#[derive(Debug, Clone)]
pub struct LogReadQuery {
    pub service_name: Option<String>,
    pub severity_text: Option<String>,
    pub severity_number: Option<u8>,
    pub trace_id: Option<[u8; 16]>,
    pub span_id: Option<[u8; 8]>,
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
    pub text_query: Option<String>,
    pub limit: usize,
    pub cursor: Option<LogCursor>,
    pub max_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LogQueryPage {
    pub logs: Vec<LogRecordView>,
    pub has_more: bool,
    pub next_cursor: Option<LogCursor>,
    pub truncated_by_size: bool,
    pub search: Option<SearchIndexStatus>,
}

fn open_connection(path: &Path, config: &ReadOnlyConfig) -> Result<Connection, ReadError> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(db_unavailable)?;
    conn.busy_timeout(config.busy_timeout)
        .map_err(db_unavailable)?;
    conn.pragma_update(None, "query_only", "ON")
        .map_err(db_unavailable)?;
    Ok(conn)
}

fn table_exists(conn: &Connection, name: &str) -> Result<bool, ReadError> {
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            [name],
            |row| row.get(0),
        )
        .map_err(db_unavailable)?;
    Ok(count > 0)
}

fn ensure_text_search_available(conn: &Connection) -> Result<(), ReadError> {
    let Some(status) = inspect_search_index(conn).map_err(db_unavailable_storage)? else {
        return Err(ReadError::Unsupported(
            "the database has no search index state".to_owned(),
        ));
    };
    if matches!(status.mode, FtsMode::Off) {
        return Err(ReadError::Unsupported(
            "full-text search is disabled (search mode \"off\")".to_owned(),
        ));
    }
    if !table_exists(conn, "logs_fts")? {
        return Err(ReadError::Unsupported(
            "the full-text search index is unavailable".to_owned(),
        ));
    }
    Ok(())
}

fn validate_nonempty(key: &str, value: Option<&str>) -> Result<(), ReadError> {
    if value.is_some_and(str::is_empty) {
        return Err(ReadError::Invalid(format!("{key} must not be empty")));
    }
    Ok(())
}

fn read_log_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<LogRecordView> {
    let severity: i64 = row.get(3)?;
    let severity = u8::try_from(severity.clamp(0, 255)).unwrap_or(0);
    Ok(LogRecordView {
        id: row.get(0)?,
        timestamp_ns: row.get(1)?,
        observed_timestamp_ns: row.get(2)?,
        severity_number: severity,
        severity_text: row.get(4)?,
        trace_id: row.get(5)?,
        span_id: row.get(6)?,
        body: row.get(7)?,
        event_name: row.get(8)?,
        flags: row.get(9)?,
        dropped_attributes_count: row.get(10)?,
        attributes_json: row.get(11)?,
        scope: ScopeView {
            name: row.get(12)?,
            version: row.get(13)?,
            schema_url: row.get(14)?,
            attributes_json: row.get(15)?,
        },
        resource: ResourceView {
            id: row.get(16)?,
            service_name: row.get(17)?,
            host_name: row.get(18)?,
            schema_url: row.get(19)?,
            attributes_json: row.get(20)?,
        },
    })
}

fn map_error(error: rusqlite::Error, cancel: &ReadCancellation, deadline: Instant) -> ReadError {
    if cancel.is_cancelled() || Instant::now() >= deadline || is_interrupted(&error) {
        ReadError::Timeout
    } else {
        db_unavailable(error)
    }
}

fn map_query_error(
    error: rusqlite::Error,
    has_text_query: bool,
    cancel: &ReadCancellation,
    deadline: Instant,
) -> ReadError {
    if cancel.is_cancelled() || Instant::now() >= deadline || is_interrupted(&error) {
        return ReadError::Timeout;
    }
    if has_text_query
        && matches!(error, rusqlite::Error::SqliteFailure(ref failure, _) if failure.code == ErrorCode::Unknown)
    {
        return ReadError::Invalid("text_query is not a valid FTS5 query".to_owned());
    }
    db_unavailable(error)
}

fn is_interrupted(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(failure, _)
            if failure.code == ErrorCode::OperationInterrupted
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;
    use std::time::Duration;

    use otel_sqlite_core::storage::SyncMode;

    fn populated_db(dir: &tempfile::TempDir) -> PathBuf {
        let path = dir.path().join("read.db");
        let mut conn = crate::sqlite::open(&path, SyncMode::default()).unwrap();
        crate::migration::migrate(&mut conn).unwrap();
        conn.execute_batch(
            "
            INSERT INTO resource (id, service_name, host_name, schema_url, attributes_json)
            VALUES ('r1', 'checkout', 'node-1', 'https://schema/resource', '{\"env\":\"prod\"}'),
                   ('r2', '', NULL, NULL, '{}');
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
                 'lib-b', '2.0.0', '{}', NULL, '{}'),
                ('r2', 150, 151, 13, 'WARN', NULL, NULL, 'anonymous warning', NULL, 0, 0,
                 NULL, NULL, '{}', NULL, '{}');
            ",
        )
        .unwrap();
        path
    }

    fn store(path: &Path) -> ReadOnlyStore {
        ReadOnlyStore::open(
            path,
            ReadOnlyConfig {
                max_connections: 2,
                busy_timeout: Duration::from_millis(50),
                statement_timeout: Duration::from_secs(1),
                acquire_timeout: Duration::from_millis(100),
            },
        )
        .unwrap()
    }

    #[test]
    fn read_connection_is_query_only_and_rejects_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = populated_db(&dir);
        let conn = open_connection(&path, &ReadOnlyConfig::default()).unwrap();
        let query_only: i64 = conn
            .query_row("PRAGMA query_only", [], |row| row.get(0))
            .unwrap();
        assert_eq!(query_only, 1);
        assert!(conn.execute("DELETE FROM log_event", []).is_err());
        assert!(
            conn.execute(
                "INSERT INTO resource (id, service_name) VALUES ('x', 'x')",
                []
            )
            .is_err()
        );
        assert!(
            conn.execute_batch("CREATE TABLE should_fail (id INTEGER)")
                .is_err()
        );
    }

    #[test]
    fn read_store_queries_filters_pagination_and_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let path = populated_db(&dir);
        let store = store(&path);
        let cancel = ReadCancellation::new();
        let deadline = Instant::now() + Duration::from_secs(1);

        let status = store.sink_status(&cancel, deadline).unwrap();
        assert_eq!(status.log_count, 3);
        assert_eq!(status.earliest_timestamp_ns, Some(100));
        assert_eq!(status.latest_timestamp_ns, Some(200));
        assert_eq!(status.schema.applied.last().unwrap(), "007");
        assert!(status.fts_table_present);

        let services = store.list_services(10, 100_000, &cancel, deadline).unwrap();
        assert_eq!(services.services.len(), 2);
        let checkout = services
            .services
            .iter()
            .find(|entry| entry.service_name == "checkout")
            .unwrap();
        assert_eq!(checkout.log_count, 2);
        assert_eq!(checkout.scopes.len(), 2);
        let anonymous = services
            .services
            .iter()
            .find(|entry| entry.service_name.is_empty())
            .unwrap();
        assert_eq!(anonymous.log_count, 1);

        let first = store
            .query_logs(
                &LogReadQuery {
                    service_name: Some("checkout".to_owned()),
                    severity_text: None,
                    severity_number: None,
                    trace_id: None,
                    span_id: None,
                    start_ns: None,
                    end_ns: None,
                    text_query: None,
                    limit: 1,
                    cursor: None,
                    max_bytes: 100_000,
                },
                &cancel,
                deadline,
            )
            .unwrap();
        assert_eq!(first.logs.len(), 1);
        assert!(first.has_more);
        assert_eq!(first.logs[0].body.as_deref(), Some("payment ok"));
        let cursor = first.next_cursor.unwrap();
        assert_eq!(cursor.timestamp_ns, 200);

        let trace_id: [u8; 16] = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ];
        let span_id: [u8; 8] = [0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef];
        let second = store
            .query_logs(
                &LogReadQuery {
                    service_name: Some("checkout".to_owned()),
                    severity_text: None,
                    severity_number: Some(17),
                    trace_id: Some(trace_id),
                    span_id: Some(span_id),
                    start_ns: Some(100),
                    end_ns: Some(101),
                    text_query: None,
                    limit: 10,
                    cursor: Some(cursor),
                    max_bytes: 100_000,
                },
                &cancel,
                deadline,
            )
            .unwrap();
        assert_eq!(second.logs.len(), 1);
        assert!(!second.has_more);
        assert_eq!(second.logs[0].event_name.as_deref(), Some("order.failed"));
        assert_eq!(
            second.logs[0].attributes_json,
            r#"{"bytes":"deadbeef","nested":{"n":1}}"#
        );
        assert_eq!(second.logs[0].resource.attributes_json, r#"{"env":"prod"}"#);
        assert_eq!(second.logs[0].scope.attributes_json, r#"{"scope":"attr"}"#);
        assert_eq!(second.logs[0].trace_id, Some(trace_id.to_vec()));

        let by_id = store
            .get_log(1, 100_000, &cancel, deadline)
            .unwrap()
            .unwrap();
        assert_eq!(by_id.body.as_deref(), Some("payment failed"));
        assert!(matches!(
            store.get_log(999, 100_000, &cancel, deadline),
            Ok(None)
        ));

        let text = store
            .query_logs(
                &LogReadQuery {
                    service_name: None,
                    severity_text: None,
                    severity_number: None,
                    trace_id: None,
                    span_id: None,
                    start_ns: None,
                    end_ns: None,
                    text_query: Some("payment".to_owned()),
                    limit: 10,
                    cursor: None,
                    max_bytes: 100_000,
                },
                &cancel,
                deadline,
            )
            .unwrap();
        assert_eq!(text.logs.len(), 2);
        assert!(text.search.is_some());

        assert!(
            matches!(
                store.query_logs(
                    &LogReadQuery {
                        service_name: None,
                        severity_text: None,
                        severity_number: Some(25),
                        trace_id: None,
                        span_id: None,
                        start_ns: None,
                        end_ns: None,
                        text_query: None,
                        limit: 10,
                        cursor: None,
                        max_bytes: 100_000,
                    },
                    &cancel,
                    deadline,
                ),
                Err(ReadError::Invalid(_))
            ),
            "malformed identifiers and limits must be rejected before touching SQL"
        );
    }

    #[test]
    fn search_off_is_unsupported_not_a_scan() {
        let dir = tempfile::tempdir().unwrap();
        let path = populated_db(&dir);
        let writable = crate::sqlite::open(&path, SyncMode::default()).unwrap();
        writable
            .execute(
                "UPDATE search_index_state SET mode = 'off', status = 'ready', last_rowid = 0, rebuild_until = NULL WHERE id = 1",
                [],
            )
            .unwrap();
        drop(writable);
        let store = store(&path);
        let cancel = ReadCancellation::new();
        let deadline = Instant::now() + Duration::from_secs(1);
        let error = store
            .query_logs(
                &LogReadQuery {
                    service_name: None,
                    severity_text: None,
                    severity_number: None,
                    trace_id: None,
                    span_id: None,
                    start_ns: None,
                    end_ns: None,
                    text_query: Some("payment".to_owned()),
                    limit: 10,
                    cursor: None,
                    max_bytes: 100_000,
                },
                &cancel,
                deadline,
            )
            .unwrap_err();
        assert!(matches!(error, ReadError::Unsupported(_)));
    }

    #[test]
    fn statement_timeout_and_cancellation_interrupt_queries() {
        let dir = tempfile::tempdir().unwrap();
        let path = populated_db(&dir);
        let store = store(&path);
        let cancel = ReadCancellation::new();
        let error = store
            .with_connection(&cancel, Instant::now() + Duration::from_millis(20), |conn| {
                conn.query_row(
                    "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 100000000) SELECT SUM(x) FROM n",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .map_err(db_unavailable)
            })
            .unwrap_err();
        assert!(matches!(error, ReadError::Timeout), "unexpected: {error:?}");

        let cancel2 = ReadCancellation::new();
        cancel2.cancel();
        let error = store
            .sink_status(&cancel2, Instant::now() + Duration::from_secs(1))
            .unwrap_err();
        assert!(matches!(error, ReadError::Timeout));
    }

    #[test]
    fn connection_pool_is_bounded_and_acquisition_times_out() {
        let dir = tempfile::tempdir().unwrap();
        let path = populated_db(&dir);
        let store = ReadOnlyStore::open(
            &path,
            ReadOnlyConfig {
                max_connections: 1,
                busy_timeout: Duration::from_millis(50),
                statement_timeout: Duration::from_secs(1),
                acquire_timeout: Duration::from_millis(50),
            },
        )
        .unwrap();
        let held = Arc::new(AtomicBool::new(false));
        let held_thread = Arc::clone(&held);
        let store_thread = store.clone();
        let handle = thread::spawn(move || {
            let cancel = ReadCancellation::new();
            store_thread
                .with_connection(&cancel, Instant::now() + Duration::from_secs(1), |_conn| {
                    held_thread.store(true, Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(180));
                    Ok(())
                })
                .unwrap();
        });
        while !held.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(2));
        }
        let cancel = ReadCancellation::new();
        let error = store
            .sink_status(&cancel, Instant::now() + Duration::from_millis(40))
            .unwrap_err();
        assert!(matches!(error, ReadError::ResourceLimit(_)));
        handle.join().unwrap();
        assert!(
            store
                .sink_status(&cancel, Instant::now() + Duration::from_secs(1))
                .is_ok(),
            "the connection must be returned and usable after the holder finishes"
        );
    }

    fn populated_spans_db() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = populated_db(&dir);
        let conn = crate::sqlite::open(&path, SyncMode::default()).unwrap();
        conn.execute_batch(
            "
            INSERT INTO span (
                resource_id, trace_id, span_id, parent_span_id, trace_state, flags,
                name, kind, start_time_unix_nano, end_time_unix_nano,
                status_code, status_message, attributes_json, dropped_attributes_count,
                events_json, dropped_events_count, links_json, dropped_links_count,
                scope_name, scope_version, scope_attributes_json, scope_schema_url
            ) VALUES
                ('r1', X'0123456789abcdef0123456789abcdef', X'0123456789abcdef', NULL,
                 'vendor=1', 1, 'GET /orders', 2, 1000, 2000, 2, 'boom',
                 '{\"http.status\":500}', 0, '[{\"name\":\"evt\"}]', 0, '[]', 0,
                 'lib-a', '1.0.0', '{\"s\":1}', 'https://schema/scope'),
                ('r1', X'0123456789abcdef0123456789abcdef', X'fedcba9876543210', X'0123456789abcdef',
                 NULL, 0, 'db.query', 3, 1500, 1800, 1, NULL,
                 '{}', 0, '[]', 0, '[]', 0,
                 'lib-a', '1.0.0', '{\"s\":1}', 'https://schema/scope'),
                ('r2', NULL, NULL, NULL, NULL, 0, 'anonymous', 0, 100, 200, 0, NULL,
                 '{}', 0, '[]', 0, '[]', 0, NULL, NULL, '{}', NULL);
            ",
        )
        .unwrap();
        drop(conn);
        (dir, path)
    }

    #[test]
    fn read_store_queries_spans_traces_and_status() {
        let (_dir, path) = populated_spans_db();
        let store = store(&path);
        let cancel = ReadCancellation::new();
        let deadline = Instant::now() + Duration::from_secs(1);

        let status = store.sink_status(&cancel, deadline).unwrap();
        assert_eq!(status.log_count, 3);
        assert_eq!(status.span_count, 3);
        assert!(!status.log_count_capped);
        assert!(!status.span_count_capped);
        assert_eq!(status.earliest_span_start_time_ns, Some(100));
        assert_eq!(status.latest_span_start_time_ns, Some(1500));
        let conn = Connection::open(&path).unwrap();
        assert_eq!(bounded_count(&conn, "log_event", 2).unwrap(), (2, true));

        let services = store
            .list_trace_services(10, 100_000, &cancel, deadline)
            .unwrap();
        assert_eq!(services.services.len(), 2);
        let checkout = services
            .services
            .iter()
            .find(|entry| entry.service_name == "checkout")
            .unwrap();
        assert_eq!(checkout.span_count, 2);
        assert_eq!(checkout.earliest_start_time_ns, 1000);
        assert_eq!(checkout.latest_end_time_ns, 2000);
        assert_eq!(checkout.scopes.len(), 1);

        let trace_id = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ];
        let newest = store
            .query_spans(
                &SpanReadQuery {
                    service_name: Some("checkout".to_owned()),
                    name: None,
                    trace_id: Some(trace_id),
                    span_id: None,
                    status_code: None,
                    start_ns: None,
                    end_ns: None,
                    limit: 1,
                    cursor: None,
                    order: SpanReadOrder::NewestFirst,
                    max_bytes: 100_000,
                },
                &cancel,
                deadline,
            )
            .unwrap();
        assert_eq!(newest.spans.len(), 1);
        assert_eq!(newest.spans[0].name.as_deref(), Some("db.query"));
        assert!(newest.has_more);
        let cursor = newest.next_cursor.unwrap();

        let oldest = store
            .query_spans(
                &SpanReadQuery {
                    service_name: Some("checkout".to_owned()),
                    name: None,
                    trace_id: Some(trace_id),
                    span_id: None,
                    status_code: Some(2),
                    start_ns: Some(500),
                    end_ns: Some(2001),
                    limit: 10,
                    cursor: None,
                    order: SpanReadOrder::OldestFirst,
                    max_bytes: 100_000,
                },
                &cancel,
                deadline,
            )
            .unwrap();
        assert_eq!(oldest.spans.len(), 1);
        assert_eq!(oldest.spans[0].end_time_unix_nano, 2000);
        assert_eq!(oldest.spans[0].status_message.as_deref(), Some("boom"));
        assert_eq!(oldest.spans[0].events_json, r#"[{"name":"evt"}]"#);

        let next = store
            .query_spans(
                &SpanReadQuery {
                    service_name: Some("checkout".to_owned()),
                    name: None,
                    trace_id: Some(trace_id),
                    span_id: None,
                    status_code: None,
                    start_ns: None,
                    end_ns: None,
                    limit: 10,
                    cursor: Some(cursor),
                    order: SpanReadOrder::NewestFirst,
                    max_bytes: 100_000,
                },
                &cancel,
                deadline,
            )
            .unwrap();
        assert_eq!(next.spans.len(), 1);
        assert_eq!(next.spans[0].name.as_deref(), Some("GET /orders"));

        let span = store
            .get_span(1, 100_000, &cancel, deadline)
            .unwrap()
            .unwrap();
        assert_eq!(span.name.as_deref(), Some("GET /orders"));
        assert_eq!(span.parent_span_id, None);
        assert_eq!(span.kind, 2);
        assert!(
            store
                .get_span(999, 100_000, &cancel, deadline)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn read_only_query_sql_allows_selects_and_denies_writes() {
        let (_dir, path) = populated_spans_db();
        let store = store(&path);
        let cancel = ReadCancellation::new();
        let deadline = Instant::now() + Duration::from_secs(1);

        let result = store
            .query_sql(
                "SELECT id, body, X'deadbeef' AS b FROM log_event ORDER BY id",
                10,
                100_000,
                4096,
                &cancel,
                deadline,
            )
            .unwrap();
        assert_eq!(result.columns, vec!["id", "body", "b"]);
        assert_eq!(result.rows.len(), 3);
        assert_eq!(
            result.rows[0][1],
            SqlCell::Text("payment failed".to_owned())
        );
        assert_eq!(
            result.rows[0][2],
            SqlCell::Blob(vec![0xde, 0xad, 0xbe, 0xef])
        );

        let limited = store
            .query_sql(
                "SELECT id FROM log_event ORDER BY id",
                2,
                100_000,
                4096,
                &cancel,
                deadline,
            )
            .unwrap();
        assert_eq!(limited.rows.len(), 2);
        assert!(limited.truncated);

        let wide = store
            .query_sql(
                "SELECT printf('%1000000c', 97)",
                1,
                100_000,
                4096,
                &cancel,
                deadline,
            )
            .unwrap_err();
        assert!(
            matches!(wide, ReadError::ResourceLimit(_)),
            "a single cell over the per-value budget must be rejected by SQLite's bounded length limit instead of being materialized: {wide:?}"
        );

        for sql in [
            "DELETE FROM log_event",
            "UPDATE log_event SET body='x'",
            "INSERT INTO resource (id, service_name) VALUES ('x','x')",
            "CREATE TABLE injected (id INTEGER)",
            "DROP TABLE span",
            "PRAGMA table_info(log_event)",
            "ATTACH DATABASE 'other.db' AS other",
            "DETACH DATABASE main",
            "BEGIN IMMEDIATE",
            "SELECT 1; DELETE FROM log_event",
            "SELECT randomblob(100000000)",
            "SELECT * FROM pragma_table_info('log_event')",
            "SELECT FROM",
            "SELECT * FROM does_not_exist",
            "-- only a comment",
            "SELECT ?",
        ] {
            let error = store
                .query_sql(sql, 10, 100_000, 4096, &cancel, deadline)
                .unwrap_err();
            assert!(
                matches!(error, ReadError::Invalid(_) | ReadError::ResourceLimit(_)),
                "sql `{sql}` unexpectedly returned {error:?}"
            );
        }
        assert!(
            matches!(
                store.query_sql(
                    "DELETE FROM log_event",
                    10,
                    100_000,
                    4096,
                    &cancel,
                    deadline,
                ),
                Err(ReadError::Invalid(_))
            ),
            "writes must still fail after query_sql borrowed the connection"
        );
    }

    #[test]
    fn response_byte_limit_bounds_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = populated_db(&dir);
        let store = store(&path);
        let cancel = ReadCancellation::new();
        let deadline = Instant::now() + Duration::from_secs(1);
        let page = store
            .query_logs(
                &LogReadQuery {
                    service_name: None,
                    severity_text: None,
                    severity_number: None,
                    trace_id: None,
                    span_id: None,
                    start_ns: None,
                    end_ns: None,
                    text_query: None,
                    limit: 10,
                    cursor: None,
                    max_bytes: 800,
                },
                &cancel,
                deadline,
            )
            .unwrap();
        assert_ne!(page.logs.len(), 0);
        assert!(page.logs.len() < 3);
        assert!(page.truncated_by_size || page.has_more);
    }
}
