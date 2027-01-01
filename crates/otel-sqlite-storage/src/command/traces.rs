//! Span persistence: one insert per span, one transaction per batch.

use std::collections::BTreeMap;

use otel_sqlite_core::model::{SpanRecord, write_attributes_json_into};
use otel_sqlite_core::storage::SpanWriteBatch;
use rusqlite::{Connection, Statement, params};

use super::{InsertScratch, SalvageOutcome, non_empty, resolve_batch_resource};
use crate::error::StorageError;

const SQL_INSERT_SPAN: &str = "
INSERT INTO span (
    resource_id,
    trace_id,
    span_id,
    parent_span_id,
    trace_state,
    flags,
    name,
    kind,
    start_time_unix_nano,
    end_time_unix_nano,
    status_code,
    status_message,
    attributes_json,
    dropped_attributes_count,
    events_json,
    dropped_events_count,
    links_json,
    dropped_links_count,
    scope_name,
    scope_version,
    scope_attributes_json,
    scope_schema_url
) VALUES (
    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11,
    ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22
)";

/// Persists one storage-sized span write batch. Called from the writer inside
/// an open transaction that may also carry other batches.
pub(crate) fn insert_spans(
    conn: &Connection,
    batch: &SpanWriteBatch,
    scratch: &mut InsertScratch,
) -> Result<u64, StorageError> {
    if batch.records.is_empty() {
        return Ok(0);
    }
    resolve_batch_resource(conn, &batch.origin, scratch)?;

    let mut statement = conn.prepare_cached(SQL_INSERT_SPAN)?;
    let mut written = 0u64;
    for record in batch.records.records() {
        execute_span(&mut statement, scratch, record)?;
        written += 1;
    }
    Ok(written)
}

/// Salvage variant of [`insert_spans`]: rows that fail with poison-class
/// errors are skipped (and counted) while healthy rows are still inserted.
pub(crate) fn insert_spans_tolerant(
    conn: &Connection,
    batch: &SpanWriteBatch,
    scratch: &mut InsertScratch,
) -> Result<SalvageOutcome, StorageError> {
    if batch.records.is_empty() {
        return Ok(SalvageOutcome::default());
    }
    resolve_batch_resource(conn, &batch.origin, scratch)?;

    let mut statement = conn.prepare_cached(SQL_INSERT_SPAN)?;
    let mut written = 0u64;
    let mut dropped = 0u64;
    let mut by_ticket: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    let tickets = batch
        .segments()
        .iter()
        .flat_map(|segment| std::iter::repeat_n(segment.commit_seq, segment.records));
    for (record, ticket) in batch.records.records().iter().zip(tickets) {
        match execute_span(&mut statement, scratch, record) {
            Ok(_) => {
                written += 1;
                if ticket != 0 {
                    by_ticket.entry(ticket).or_default().0 += 1;
                }
            }
            Err(error)
                if crate::error::classify_sqlite(&error) == crate::error::FailureClass::Poison =>
            {
                dropped += 1;
                if ticket != 0 {
                    by_ticket.entry(ticket).or_default().1 += 1;
                }
                tracing::warn!(
                    name_preview = %super::sanitized_preview(&record.name),
                    start_time_unix_nano = record.start_time_unix_nano,
                    %error,
                    "poisonous span quarantined (dropped); healthy rows keep committing"
                );
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(SalvageOutcome {
        kept: written,
        dropped,
        by_ticket,
    })
}

fn execute_span(
    statement: &mut Statement<'_>,
    scratch: &mut InsertScratch,
    record: &SpanRecord,
) -> rusqlite::Result<usize> {
    write_attributes_json_into(&record.attributes, &mut scratch.order, &mut scratch.json);
    let events_json = serde_json::to_string(&record.events)
        .expect("canonical span events JSON serialization cannot fail");
    let links_json = serde_json::to_string(&record.links)
        .expect("canonical span links JSON serialization cannot fail");

    statement.execute(params![
        scratch.resource_id.as_str(),
        record.has_trace().then_some(record.trace_id.as_slice()),
        record.has_span().then_some(record.span_id.as_slice()),
        record
            .has_parent_span()
            .then_some(record.parent_span_id.as_slice()),
        non_empty(record.trace_state.as_str()),
        record.flags,
        non_empty(record.name.as_str()),
        i64::from(record.kind as u8),
        record.start_time_unix_nano,
        record.end_time_unix_nano,
        i64::from(record.status.code as u8),
        non_empty(record.status.message.as_str()),
        &*scratch.json,
        record.dropped_attributes_count,
        events_json,
        record.dropped_events_count,
        links_json,
        record.dropped_links_count,
        non_empty(record.scope.name()),
        non_empty(record.scope.version()),
        record.scope.attributes_json(),
        non_empty(record.scope.schema_url()),
    ])
}
