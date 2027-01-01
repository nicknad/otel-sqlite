//! End-to-end pipeline tests over the public `Storage` API:
//!
//! ```text
//! multiple mapped OTLP chunks
//!         |
//!         v
//! InsertBatcher (storage-owned, max_batch_records / max_batch_age)
//!         |
//!         v
//! bounded WriteCommand queue
//!         |
//!         v
//! single SQLite writer thread
//!         |
//!         v
//! SQLite
//! ```
//!
//! Verified here against a real database: completeness (nothing lost),
//! uniqueness (nothing duplicated), storage-batch splitting at the configured
//! capacity, timer-driven flushes of partial batches, ordering guarantees,
//! deterministic shutdown draining, backpressure without silent drops, and
//! the commit linger window (transaction sharing inside a fixed window,
//! drain never waiting the window out).

// Integration tests may assert with unwrap(); production code must not.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use crossbeam_channel::TrySendError;
use otel_sqlite_core::model::{
    LogRecord, Resource, Severity, SpanEvent, SpanKind, SpanLink, SpanRecord, SpanStatus,
    StatusCode,
};
use otel_sqlite_core::storage::{
    BatchOrigin, IngestMessage, InsertBatcherConfig, LogChunk, SpanChunk, SyncMode, TicketProgress,
    TicketState,
};
use otel_sqlite_storage::{Storage, StorageConfig};
use otel_sqlite_test_support::{open_readonly, wait_until};
use rusqlite::Connection;

fn config(
    db_path: std::path::PathBuf,
    max_batch_records: usize,
    max_batch_age_ms: u64,
) -> StorageConfig {
    StorageConfig {
        sqlite_path: db_path,
        insert_batcher: InsertBatcherConfig::new(
            max_batch_records,
            Duration::from_millis(max_batch_age_ms),
        ),
        command_queue_capacity: 16,
        max_db_bytes: None,
        synchronous: SyncMode::Normal,
        startup_timeout: otel_sqlite_storage::DEFAULT_STARTUP_TIMEOUT,
        shutdown_timeout: otel_sqlite_storage::DEFAULT_SHUTDOWN_TIMEOUT,
        // These tests assert exact per-command transaction counts; grouping
        // has its own coverage below.
        group_commit_max_records: 0,
        ..StorageConfig::default()
    }
}

/// Chunk of log records whose sequence numbers are encoded in both the body
/// and the timestamp so completeness, uniqueness and ordering are observable
/// in SQLite.
fn logs_chunk(first_seq: i64, count: usize) -> IngestMessage {
    let records = (0..count)
        .map(|offset| {
            let seq = first_seq + offset as i64;
            LogRecord {
                time_unix_nano: seq,
                observed_time_unix_nano: seq,
                severity_number: Severity::Info,
                body: format!("record-{seq}"),
                ..LogRecord::default()
            }
        })
        .collect();
    IngestMessage::Logs(LogChunk {
        origin: BatchOrigin {
            resource: None,
            schema_url: Arc::from("https://example.test/schemas"),
        },
        records,
        commit_seq: 0,
    })
}

/// Unwraps the payload message built by [`logs_chunk`], so durability tickets
/// can be stamped onto the chunk the way ingress does before enqueueing.
fn into_log_chunk(message: IngestMessage) -> LogChunk {
    let IngestMessage::Logs(chunk) = message else {
        unreachable!("logs_chunk builds a payload message")
    };
    chunk
}

/// Chunk whose origin carries a concrete `service.name` resource attribute.
fn logs_chunk_with_service(service: &str, first_seq: i64, count: usize) -> IngestMessage {
    let mut message = logs_chunk(first_seq, count);
    if let IngestMessage::Logs(chunk) = &mut message {
        chunk.origin.resource = Some(Arc::new(Resource::new(vec![
            ("service.name", service.to_owned()).into(),
        ])));
    }
    message
}

fn row_count(conn: &Connection) -> i64 {
    conn.query_row("SELECT COUNT(*) FROM log_event", [], |row| row.get(0))
        .expect("row count")
}

// ---------------------------------------------------------------------------
// Integration: batching correctness through SQLite
// ---------------------------------------------------------------------------

#[test]
fn pipeline_splits_combines_and_persists_every_record_exactly_once() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("pipeline.db");

    // Capacity 100 forces splits and combinations across the chunk sizes.
    let (sender, receiver) = crossbeam_channel::bounded(8);
    let mut storage = Storage::open(receiver, config(db_path.clone(), 100, 600_000)).unwrap();

    let chunk_sizes = [70usize, 150, 250, 90];
    let total: usize = chunk_sizes.iter().sum(); // 560 records

    let mut next_seq = 0i64;
    for size in chunk_sizes {
        sender.send(logs_chunk(next_seq, size)).unwrap();
        next_seq += size as i64;
    }

    // Barrier: everything above must be persisted before we observe.
    sender.send(IngestMessage::Flush).unwrap();
    assert!(
        wait_until(Duration::from_secs(5), || {
            storage.stats().records_written == total as u64
        }),
        "records must reach SQLite, got {}",
        storage.stats().records_written
    );

    // 70 buffers; 150 completes a full batch (100) and buffers 20; 250
    // completes two more; the first 30 of the 90 complete another, leaving
    // 60 buffered. Five full batches (500) plus the Flush barrier handing
    // over the 60-record partial: six write batches in total.
    let stats = storage.stats();
    assert_eq!(stats.records_written, total as u64);
    assert_eq!(stats.write_batches_emitted, 6);
    // Every emitted write batch becomes exactly one intended transaction.
    assert_eq!(stats.transactions_committed, 6);
    assert_eq!(stats.dropped_records, 0);

    // Graceful shutdown with an empty buffer changes nothing.
    drop(sender);
    storage.join().unwrap();

    let stats = storage.stats();
    assert_eq!(stats.records_written, total as u64);
    assert_eq!(stats.write_batches_emitted, 6);
    assert_eq!(stats.transactions_committed, 6);

    let conn = open_readonly(&db_path);
    assert_eq!(row_count(&conn), total as i64);

    // No duplicates: bodies carry unique sequence numbers.
    let distinct_bodies: i64 = conn
        .query_row("SELECT COUNT(DISTINCT body) FROM log_event", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(distinct_bodies, total as i64, "no duplicated records");

    // Ordering: insertion (rowid) order matches sequence order exactly.
    let mut statement = conn
        .prepare("SELECT timestamp_ns FROM log_event ORDER BY id")
        .unwrap();
    let sequences: Vec<i64> = statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(sequences, (0..total as i64).collect::<Vec<_>>());
}

#[test]
fn low_volume_partial_batch_is_flushed_by_max_batch_age() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("timer.db");

    let (sender, receiver) = crossbeam_channel::unbounded();
    let mut storage = Storage::open(receiver, config(db_path.clone(), 10_000, 40)).unwrap();

    // Far below capacity: only the age deadline can release these records.
    sender.send(logs_chunk(0, 7)).unwrap();

    let flushed = wait_until(Duration::from_secs(2), || {
        let stats = storage.stats();
        stats.timer_flushes >= 1 && stats.records_written == 7
    });
    assert!(
        flushed,
        "partial batch must flush after max_batch_age without further input"
    );

    // The records are durable while the producer is still connected.
    {
        let conn = open_readonly(&db_path);
        assert_eq!(row_count(&conn), 7);
    }

    drop(sender);
    storage.join().unwrap();

    let stats = storage.stats();
    assert_eq!(stats.records_written, 7);
    assert_eq!(stats.transactions_committed, 1);
}

#[test]
fn writer_awaits_when_queue_is_empty_and_commits_one_transaction_per_write_batch() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("writer.db");

    let (sender, receiver) = crossbeam_channel::unbounded();
    let mut storage = Storage::open(receiver, config(db_path.clone(), 1_000, 60_000)).unwrap();

    // Idle pipeline: the writer must block on recv (no work, no commits).
    std::thread::sleep(Duration::from_millis(120));
    let stats = storage.stats();
    assert_eq!(stats.transactions_committed, 0);
    assert_eq!(stats.queue_depth, 0);

    // One chunk below capacity stays buffered until the Flush barrier hands
    // it over: exactly one write batch -> exactly one transaction.
    sender.send(logs_chunk(0, 3)).unwrap();
    sender.send(IngestMessage::Flush).unwrap();
    assert!(
        wait_until(Duration::from_secs(2), || storage.stats().records_written
            == 3),
        "flushed records must be committed"
    );

    let stats = storage.stats();
    assert_eq!(stats.chunks_ingested, 1);
    assert_eq!(stats.write_batches_emitted, 1);
    assert_eq!(stats.batches_received, 1);
    assert_eq!(stats.transactions_committed, 1);

    drop(sender);
    storage.join().unwrap();
}

#[test]
fn shutdown_drains_buffered_and_queued_records() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("shutdown.db");

    let (sender, receiver) = crossbeam_channel::bounded(8);
    let mut storage = Storage::open(receiver, config(db_path.clone(), 1_000, 600_000)).unwrap();

    // 400 buffers; 700 completes a full batch of 1000 and leaves 100 more;
    // those 100 stay queued/buffered across shutdown (age far in the future).
    sender.send(logs_chunk(0, 400)).unwrap();
    sender.send(logs_chunk(400, 700)).unwrap();
    // No Flush, no timer expiry: only graceful shutdown can drain the rest.

    // Wait until the first full batch is committed, proving the queue carried
    // completed commands while another partial existed.
    assert!(wait_until(Duration::from_secs(2), || {
        storage.stats().records_written == 1_000
    }));

    drop(sender);
    storage.join().unwrap();

    let stats = storage.stats();
    assert_eq!(stats.records_written, 1_100);
    assert_eq!(stats.dropped_records, 0);
    assert_eq!(stats.errors, 0);

    let conn = open_readonly(&db_path);
    assert_eq!(row_count(&conn), 1_100);
    let distinct: i64 = conn
        .query_row("SELECT COUNT(DISTINCT body) FROM log_event", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(distinct, 1_100);
}

#[test]
fn backpressure_through_bounded_queues_never_drops_accepted_records() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("backpressure.db");

    // Deliberately tiny queues: a slow SQLite writer cannot be compensated by
    // dropping work because both boundaries apply backpressure instead.
    let (sender, receiver) = crossbeam_channel::bounded(4);
    let storage_config = StorageConfig {
        command_queue_capacity: 2,
        ..config(db_path.clone(), 50, 60_000)
    };
    let mut storage = Storage::open(receiver, storage_config).unwrap();

    let chunk_size = 25usize;
    let mut accepted_chunks = 0usize;
    for _ in 0..80 {
        match sender.try_send(logs_chunk(
            (accepted_chunks * chunk_size) as i64,
            chunk_size,
        )) {
            Ok(()) => accepted_chunks += 1,
            Err(TrySendError::Full(_)) => {
                // OTLP-level backpressure: this chunk is rejected wholesale
                // (surfaced to the client as UNAVAILABLE in production) and
                // never half-applied. Stop offering and let the pipeline drain.
                break;
            }
            Err(TrySendError::Disconnected(_)) => panic!("storage closed early"),
        }
    }

    sender.send(IngestMessage::Flush).unwrap();
    let accepted = accepted_chunks * chunk_size;
    assert!(
        wait_until(Duration::from_secs(10), || storage.stats().records_written
            == accepted as u64),
        "every accepted record must persist: expected {accepted}, got {}",
        storage.stats().records_written
    );

    drop(sender);
    storage.join().unwrap();

    let stats = storage.stats();
    assert_eq!(stats.records_written, accepted as u64);
    assert_eq!(stats.dropped_records, 0);
    assert_eq!(stats.errors, 0);

    let conn = open_readonly(&db_path);
    assert_eq!(row_count(&conn), accepted as i64);
}

#[test]
fn mixed_origins_are_all_persisted_without_mixing_resources() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("mixed.db");

    let (sender, receiver) = crossbeam_channel::bounded(8);
    let mut storage = Storage::open(receiver, config(db_path.clone(), 32, 60_000)).unwrap();

    // Alternating origins must never merge into one resource attribution.
    for round in 0..6i64 {
        let service = if round % 2 == 0 { "svc-a" } else { "svc-b" };
        sender
            .send(logs_chunk_with_service(service, round * 10, 10))
            .unwrap();
    }
    sender.send(IngestMessage::Flush).unwrap();

    assert!(wait_until(Duration::from_secs(5), || {
        storage.stats().records_written == 60
    }));

    drop(sender);
    storage.join().unwrap();

    let conn = open_readonly(&db_path);
    assert_eq!(row_count(&conn), 60);

    // Every record's resource fingerprint must resolve to its own origin's
    // service name: even sequence decades belong to svc-a, odd ones to svc-b.
    let mismatches: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM logs \
             WHERE ((CAST(timestamp_ns AS INTEGER) / 10) % 2 = 0 AND service_name <> 'svc-a') \
                OR ((CAST(timestamp_ns AS INTEGER) / 10) % 2 = 1 AND service_name <> 'svc-b')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        mismatches, 0,
        "records must stay attributed to their origin"
    );

    // Two distinct resources exist and nothing else.
    let services: i64 = conn
        .query_row(
            "SELECT COUNT(DISTINCT service_name) FROM resource",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(services, 2);
}

/// Durable-ack contract: tickets stamped onto accepted chunks are only
/// released by the writer's actual transactions, and the watermark covers
/// every accepted ticket once the pipeline drains.
#[test]
fn commit_watermark_tracks_accepted_tickets_through_the_real_pipeline() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("watermark.db");

    let (sender, receiver) = crossbeam_channel::bounded(8);
    let mut storage = Storage::open(receiver, config(db_path.clone(), 32, 60_000)).unwrap();
    let ledger = storage.commit_ledger();

    // Nothing accepted yet: the watermark sits at zero and stays there.
    assert_eq!(ledger.watermark().committed_through, 0);
    assert!(!ledger.watermark().closed);

    // Stamp chunks with real ledger tickets the way ingress does.
    let mut last_ticket = 0u64;
    for round in 0..4i64 {
        let mut chunk = into_log_chunk(logs_chunk(round * 10, 10));
        chunk.commit_seq = ledger.issue();
        last_ticket = chunk.commit_seq;
        sender.send(IngestMessage::Logs(chunk)).unwrap();

        // The writer may or may not have caught up, but the watermark can
        // never claim a ticket that was not issued-and-sent yet.
        assert!(ledger.watermark().committed_through <= last_ticket);
    }

    sender.send(IngestMessage::Flush).unwrap();
    assert!(
        wait_until(Duration::from_secs(5), || {
            storage.stats().records_written == 40
                && ledger.watermark().committed_through == last_ticket
        }),
        "all records must be persisted and settled before the watermark check"
    );

    // Every accepted ticket is now committed at once: the contiguous
    // watermark cannot pass a hole, so `== last_ticket` already proves every
    // individual ticket below it resolved.
    assert_eq!(ledger.watermark().committed_through, last_ticket);

    drop(sender);
    storage.join().unwrap();

    // After the writer exits, the ledger is closed: late waiters fail fast
    // instead of hanging.
    assert!(ledger.watermark().closed);

    let conn = open_readonly(&db_path);
    assert_eq!(row_count(&conn), 40);
}

/// A rejected enqueue voids its ticket so it never stalls later commits:
/// exactly the hole-handling the contiguous watermark needs.
#[test]
fn voided_ticket_does_not_stall_subsequent_commits() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("voided.db");

    let (sender, receiver) = crossbeam_channel::bounded(1);
    let mut storage = Storage::open(receiver, config(db_path.clone(), 32, 60_000)).unwrap();
    let ledger = storage.commit_ledger();

    let mut chunk_a = into_log_chunk(logs_chunk(0, 5));
    chunk_a.commit_seq = ledger.issue(); // ticket 1, will be sent

    // Ticket 2 is issued for a chunk that is never sent (simulating a rejected
    // enqueue or a batch dropped before commit) and must be voided instead of
    // completed, or it would stall the watermark forever.
    let rejected_ticket = ledger.issue();
    ledger.void(rejected_ticket);

    let mut chunk_b = into_log_chunk(logs_chunk(10, 5));
    chunk_b.commit_seq = ledger.issue(); // ticket 3

    sender.send(IngestMessage::Logs(chunk_a)).unwrap();
    sender.send(IngestMessage::Logs(chunk_b)).unwrap();
    sender.send(IngestMessage::Flush).unwrap();

    assert!(wait_until(Duration::from_secs(5), || {
        ledger.watermark().committed_through >= 3
    }));

    drop(sender);
    storage.join().unwrap();

    let conn = open_readonly(&db_path);
    assert_eq!(row_count(&conn), 10);
}

/// Two origins aging out 15 ms apart land inside a 300 ms linger window, so
/// both commands share one transaction; a third origin arriving after the
/// window closed commits in its own.
#[test]
fn linger_window_shares_one_transaction_for_stragglers() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("linger.db");

    let (sender, receiver) = crossbeam_channel::bounded(8);
    let storage_config = StorageConfig {
        group_commit_max_records: 100,
        group_commit_linger: Duration::from_millis(300),
        ..config(db_path.clone(), 100, 30)
    };
    let mut storage = Storage::open(receiver, storage_config).unwrap();

    // Distinct origins emit distinct write commands at their own age
    // deadlines: svc-a at ~30 ms, svc-b at ~45 ms — both inside the window.
    sender
        .send(logs_chunk_with_service("svc-a", 0, 10))
        .unwrap();
    std::thread::sleep(Duration::from_millis(15));
    sender
        .send(logs_chunk_with_service("svc-b", 10, 10))
        .unwrap();

    assert!(
        wait_until(Duration::from_secs(10), || {
            storage.stats().records_written == 20
        }),
        "both stragglers must persist"
    );
    assert_eq!(
        storage.stats().transactions_committed,
        1,
        "commands arriving within the window share one transaction"
    );

    // Long after the window closed: the third command commits alone.
    std::thread::sleep(Duration::from_millis(400));
    sender
        .send(logs_chunk_with_service("svc-c", 20, 10))
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(10), || {
            storage.stats().records_written == 30 && storage.stats().transactions_committed == 2
        }),
        "a command after the window must commit in its own transaction"
    );

    sender.send(IngestMessage::Flush).unwrap();
    drop(sender);
    storage.join().unwrap();

    let conn = open_readonly(&db_path);
    assert_eq!(row_count(&conn), 30);
}

/// A wide-open linger window must not delay the shutdown drain: the queue
/// disconnect closes a mid-linger group the moment every producer is gone.
#[test]
fn shutdown_drain_does_not_wait_out_the_linger_window() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("linger-drain.db");

    let (sender, receiver) = crossbeam_channel::bounded(8);
    let storage_config = StorageConfig {
        group_commit_linger: Duration::from_millis(900),
        ..config(db_path.clone(), 100, 30)
    };
    let mut storage = Storage::open(receiver, storage_config).unwrap();

    sender
        .send(logs_chunk_with_service("svc-a", 0, 10))
        .unwrap();
    // The batcher ages the chunk out at ~30 ms; give the writer time to
    // open the linger window before the drain starts.
    std::thread::sleep(Duration::from_millis(120));

    let started = Instant::now();
    drop(sender);
    storage.join().unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(600),
        "the drain must not wait out the window, took {:?}",
        started.elapsed()
    );

    let conn = open_readonly(&db_path);
    assert_eq!(row_count(&conn), 10);
}

/// Regression: the health sample's queue depth is evidence for the watchdog's
/// "WORK BUT NO PROGRESS" rule. A producer-side snapshot that was never reset
/// used to keep reporting the last observed backlog after the queue drained,
/// so an idle pipeline looked permanently busy and was halted.
#[test]
fn drained_pipeline_reports_no_pending_work() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("drained.db");

    // One record per command and a small queue make the producer backlog
    // observable at the moment the last batch is submitted.
    let (sender, receiver) = crossbeam_channel::bounded(64);
    let mut storage = Storage::open(receiver, config(db_path, 1, 600_000)).unwrap();

    for chunk in 0..200 {
        sender.send(logs_chunk(chunk * 10, 10)).unwrap();
    }
    assert!(
        wait_until(Duration::from_secs(30), || {
            storage.stats().records_written == 2_000
        }),
        "every record must be persisted before the drain check"
    );

    // The writer publishes its depth after the last command; once it blocks
    // on an empty queue the sample must report zero pending work.
    assert!(
        wait_until(Duration::from_secs(5), || {
            storage.health().sample().pending_work() == 0
        }),
        "drained pipeline still reports pending work: {:?}",
        storage.health().sample()
    );

    drop(sender);
    storage.join().unwrap();
}

fn traces_chunk(first_seq: i64, count: usize) -> IngestMessage {
    let records = (0..count)
        .map(|offset| {
            let seq = first_seq + offset as i64;
            let mut span_id = [0u8; 8];
            span_id[4..].copy_from_slice(&(seq as u32).to_be_bytes());
            let mut parent_span_id = [0u8; 8];
            if seq > 0 {
                parent_span_id[4..].copy_from_slice(&((seq - 1) as u32).to_be_bytes());
            }
            SpanRecord {
                trace_id: [7; 16],
                span_id,
                parent_span_id,
                trace_state: "vendor=abc".to_owned(),
                flags: 1,
                name: format!("span-{seq}"),
                kind: SpanKind::Internal,
                start_time_unix_nano: seq * 10,
                end_time_unix_nano: seq * 10 + 5,
                attributes: vec![("seq", seq).into()],
                dropped_attributes_count: 0,
                events: if seq == 0 {
                    vec![SpanEvent {
                        time_unix_nano: 3,
                        name: "cache.miss".to_owned(),
                        attributes: vec![("layer", 2_i64).into()],
                        dropped_attributes_count: 0,
                    }]
                } else {
                    Vec::new()
                },
                dropped_events_count: 0,
                links: if seq == 0 {
                    vec![SpanLink {
                        trace_id: [8; 16],
                        span_id: [6; 8],
                        trace_state: "other=1".to_owned(),
                        attributes: vec![("rel", "follows").into()],
                        dropped_attributes_count: 0,
                        flags: 0,
                    }]
                } else {
                    Vec::new()
                },
                dropped_links_count: 0,
                status: SpanStatus {
                    message: "ok".to_owned(),
                    code: StatusCode::Ok,
                },
                scope: Arc::default(),
            }
        })
        .collect();
    IngestMessage::Traces(SpanChunk {
        origin: BatchOrigin {
            resource: None,
            schema_url: Arc::from("https://example.test/schemas"),
        },
        records,
        commit_seq: 0,
    })
}

fn traces_chunk_with_service(service: &str, first_seq: i64, count: usize) -> IngestMessage {
    let mut message = traces_chunk(first_seq, count);
    if let IngestMessage::Traces(chunk) = &mut message {
        chunk.origin.resource = Some(Arc::new(Resource::new(vec![
            ("service.name", service.to_owned()).into(),
        ])));
    }
    message
}

#[test]
fn span_pipeline_persists_spans_and_shares_resource_with_logs() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("spans.db");

    let (sender, receiver) = crossbeam_channel::bounded(8);
    let mut storage = Storage::open(receiver, config(db_path.clone(), 100, 600_000)).unwrap();
    let ledger = storage.commit_ledger();

    let mut logs = logs_chunk_with_service("checkout", 0, 2);
    if let IngestMessage::Logs(chunk) = &mut logs {
        chunk.commit_seq = 1;
    }
    let mut traces = traces_chunk_with_service("checkout", 0, 3);
    if let IngestMessage::Traces(chunk) = &mut traces {
        chunk.commit_seq = 2;
    }
    sender.send(logs).unwrap();
    sender.send(traces).unwrap();
    sender.send(IngestMessage::Flush).unwrap();

    assert!(
        wait_until(Duration::from_secs(10), || {
            ledger.watermark().committed_through == 2 && storage.stats().records_written == 5
        }),
        "logs and spans must persist and settle their tickets: {:?}",
        ledger.watermark()
    );

    drop(sender);
    storage.join().unwrap();

    let conn = open_readonly(&db_path);
    assert_eq!(row_count(&conn), 2);
    let spans: i64 = conn
        .query_row("SELECT COUNT(*) FROM span", [], |row| row.get(0))
        .unwrap();
    assert_eq!(spans, 3);
    let resources: i64 = conn
        .query_row("SELECT COUNT(*) FROM resource", [], |row| row.get(0))
        .unwrap();
    assert_eq!(resources, 1, "logs and spans share one resource row");

    let (name, kind, status_code, start, events_json, links_json, trace_id): (
        String,
        i64,
        i64,
        i64,
        String,
        String,
        Vec<u8>,
    ) = conn
        .query_row(
            "SELECT name, kind, status_code, start_time_unix_nano, events_json, links_json, trace_id
             FROM span ORDER BY id LIMIT 1",
            [],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(name, "span-0");
    assert_eq!(kind, i64::from(SpanKind::Internal as u8));
    assert_eq!(status_code, i64::from(StatusCode::Ok as u8));
    assert_eq!(start, 0);
    assert_eq!(trace_id, vec![7; 16]);
    assert_eq!(
        events_json,
        r#"[{"attributes":{"layer":2},"dropped_attributes_count":0,"name":"cache.miss","time_unix_nano":3}]"#
    );
    assert_eq!(
        links_json,
        r#"[{"attributes":{"rel":"follows"},"dropped_attributes_count":0,"flags":0,"span_id":"0606060606060606","trace_id":"08080808080808080808080808080808","trace_state":"other=1"}]"#
    );
    let scope_service: String = conn
        .query_row(
            "SELECT service_name FROM spans WHERE name = 'span-0'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(scope_service, "checkout");
}

#[test]
fn span_quarantine_fails_ticket_and_keeps_healthy_spans() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("span-quarantine.db");

    let (sender, receiver) = crossbeam_channel::bounded(8);
    let mut storage = Storage::open(receiver, config(db_path.clone(), 100, 600_000)).unwrap();
    let ledger = storage.commit_ledger();

    let trigger = Connection::open(&db_path).unwrap();
    trigger
        .execute_batch(
            "CREATE TRIGGER poison_span BEFORE INSERT ON span
             WHEN NEW.name = 'poison'
             BEGIN SELECT RAISE(ABORT, 'poison span'); END;",
        )
        .unwrap();

    let mut message = traces_chunk(0, 3);
    if let IngestMessage::Traces(chunk) = &mut message {
        chunk.commit_seq = 1;
        chunk.records[1].name = "poison".to_owned();
    }
    sender.send(message).unwrap();
    sender.send(IngestMessage::Flush).unwrap();

    assert!(
        wait_until(Duration::from_secs(10), || {
            ledger.state(1)
                == TicketState::Failed {
                    progress: TicketProgress {
                        committed: 2,
                        dropped: 1,
                    },
                }
                && ledger.watermark().committed_through == 1
        }),
        "span ticket must fail only its quarantined span: {:?}",
        ledger.state(1)
    );
    assert_eq!(ledger.watermark().committed_through, 1);
    assert_eq!(storage.stats().records_written, 2);
    assert_eq!(storage.stats().quarantined_records, 1);

    drop(sender);
    storage.join().unwrap();
    let conn = open_readonly(&db_path);
    let names: Vec<String> = conn
        .prepare("SELECT name FROM span ORDER BY id")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(names, vec!["span-0", "span-2"]);
}

/// A chunk split across storage batches must not settle its ticket on the
/// first full batch. The durable ack waits for the buffered remainder.
#[test]
fn split_chunk_ticket_waits_for_the_last_record() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("split-ticket.db");

    let (sender, receiver) = crossbeam_channel::bounded(8);
    let mut storage = Storage::open(receiver, config(db_path.clone(), 2, 600_000)).unwrap();
    let ledger = storage.commit_ledger();

    // Ticket 1 covers a whole two-record chunk; ticket 2 covers three records,
    // so its first two fill a batch and its last record stays buffered.
    let mut first = into_log_chunk(logs_chunk(0, 2));
    first.commit_seq = 1;
    sender.send(IngestMessage::Logs(first)).unwrap();
    let mut split = into_log_chunk(logs_chunk(2, 3));
    split.commit_seq = 2;
    sender.send(IngestMessage::Logs(split)).unwrap();

    assert!(
        wait_until(Duration::from_secs(10), || {
            ledger.watermark().committed_through == 1
                && ledger.state(2)
                    == TicketState::Unsettled {
                        progress: TicketProgress {
                            committed: 2,
                            dropped: 0,
                        },
                    }
        }),
        "ticket 2 settled before its buffered third record: {:?}",
        ledger.state(2)
    );
    assert_eq!(storage.stats().records_written, 4);

    // The age deadline / barrier releases the remainder; only then may the
    // ticket complete and the watermark reach 2.
    sender.send(IngestMessage::Flush).unwrap();
    assert!(
        wait_until(Duration::from_secs(10), || {
            ledger.watermark().committed_through == 2 && ledger.state(2) == TicketState::Completed
        }),
        "ticket 2 never completed after the remainder flushed: {:?}",
        ledger.state(2)
    );

    drop(sender);
    storage.join().unwrap();
    let conn = open_readonly(&db_path);
    assert_eq!(row_count(&conn), 5);
}

/// Poison salvage must fail the ticket, not release a durable ack for the
/// dropped row. Progress from the healthy part of a split chunk is preserved.
#[test]
fn quarantined_record_fails_the_ticket_after_the_remainder_flushes() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("quarantine-ticket.db");

    let (sender, receiver) = crossbeam_channel::bounded(8);
    let mut storage = Storage::open(receiver, config(db_path.clone(), 2, 600_000)).unwrap();
    let ledger = storage.commit_ledger();

    let trigger = Connection::open(&db_path).unwrap();
    trigger
        .execute_batch(
            "CREATE TRIGGER poison_log BEFORE INSERT ON log_event
             WHEN NEW.body = 'poison'
             BEGIN SELECT RAISE(ABORT, 'poison row'); END;",
        )
        .unwrap();

    // Three records: the first full batch is [healthy, poison], the remainder
    // is [healthy]. Salvage drops the poison row in the first batch; the
    // ticket may only fail once the remainder has also been written.
    let mut message = logs_chunk(0, 3);
    if let IngestMessage::Logs(chunk) = &mut message {
        chunk.commit_seq = 1;
        chunk.records[1].body = "poison".to_owned();
    }
    sender.send(message).unwrap();

    assert!(
        wait_until(Duration::from_secs(10), || {
            ledger.state(1)
                == TicketState::Unsettled {
                    progress: TicketProgress {
                        committed: 1,
                        dropped: 1,
                    },
                }
        }),
        "first split batch was not salvaged: {:?}",
        ledger.state(1)
    );

    sender.send(IngestMessage::Flush).unwrap();
    assert!(
        wait_until(Duration::from_secs(10), || {
            ledger.state(1)
                == TicketState::Failed {
                    progress: TicketProgress {
                        committed: 2,
                        dropped: 1,
                    },
                }
        }),
        "ticket did not fail after the remainder committed: {:?}",
        ledger.state(1)
    );
    assert_eq!(ledger.watermark().committed_through, 1);
    assert_eq!(storage.stats().quarantined_records, 1);

    drop(sender);
    storage.join().unwrap();
    let conn = open_readonly(&db_path);
    assert_eq!(row_count(&conn), 2);
}
