use std::sync::Arc;

use super::attribute::Attribute;
use super::scope::{InstrumentationScope, empty_scope};
use super::severity::Severity;

#[derive(Debug, Clone, PartialEq)]
pub struct LogRecord {
    pub time_unix_nano: i64,
    pub observed_time_unix_nano: i64,
    pub severity_number: Severity,
    pub severity_text: String,
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub body: String,
    /// Canonical JSON rendering of a structured body (`ArrayValue` /
    /// `KvlistValue`). Scalar bodies stay in `body`; when present this is what
    /// gets persisted in the `body` column.
    pub body_json: Option<String>,
    pub attributes: Vec<Attribute>,
    pub dropped_attributes_count: u32,
    pub flags: u32,
    pub event_name: String,
    /// Shared scope metadata; records from one OTLP scope group point at
    /// the same allocation, so neither the strings nor the attribute set are
    /// cloned per record.
    pub scope: Arc<InstrumentationScope>,
}

impl Default for LogRecord {
    fn default() -> Self {
        Self {
            time_unix_nano: 0,
            observed_time_unix_nano: 0,
            severity_number: Severity::default(),
            severity_text: String::new(),
            trace_id: [0; 16],
            span_id: [0; 8],
            body: String::new(),
            body_json: None,
            attributes: Vec::new(),
            dropped_attributes_count: 0,
            flags: 0,
            event_name: String::new(),
            scope: empty_scope(),
        }
    }
}

impl LogRecord {
    pub fn has_trace(&self) -> bool {
        self.trace_id != [0; 16]
    }

    pub fn has_span(&self) -> bool {
        self.span_id != [0; 8]
    }

    pub fn has_trace_context(&self) -> bool {
        self.has_trace() && self.has_span()
    }
}
