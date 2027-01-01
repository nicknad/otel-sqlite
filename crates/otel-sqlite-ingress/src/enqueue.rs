//! Hand-off of mapped ingest chunks to the storage pipeline.
//!
//! [`enqueue`] is the only way OTLP handlers touch the queue. It accepts only
//! log chunks, so it cannot emit the control messages that share the queue.
//! Requests are admitted **all-or-nothing**: [`IngestSender::reserve`] either
//! reserves room for every chunk of the request up front or rejects the whole
//! request without touching the queue or the commit ledger. A request that
//! maps to more chunks than the queue can ever hold (even when empty) is a
//! permanent mapping error instead: retrying can never succeed, so handlers
//! answer `INVALID_ARGUMENT` and tell the client to split the request.
//!
//! Queue admission is all-or-nothing, which is what makes a queue-full retry
//! safe: a handler that answers `UNAVAILABLE` has had *none* of the request's
//! records accepted. There is no idempotency key on event rows, so a retry
//! must not resend accepted data.
//!
//! A storage disconnect mid-batch cannot recall chunks already sent. Their
//! tickets stay issued; only the unsent ticket is voided. The handler then
//! reports the accepted prefix with OTLP `partial_success` instead of a
//! retryable `UNAVAILABLE`, so the client does not duplicate the chunks that
//! may already be durable. The outcome carries the total record count and
//! every accepted `(ticket, records)` pair for that decision.
//!
//! Accepted chunks are stamped with a durability ticket from `ledger` before
//! the send, and the highest ticket is returned as
//! [`EnqueueOutcome::last_ticket`] so durable acks can wait for the commit.

use std::time::Instant;

use otel_sqlite_core::storage::{CommitLedger, IngestMessage, LogChunk, SpanChunk};

use crate::error::IngressError;
use crate::mapping::Signal;
use crate::{IngestSender, SendFailure};

#[derive(Debug, Clone, Default)]
pub(crate) struct EnqueueOutcome {
    pub accepted: u64,
    pub rejected: u64,
    pub disconnected: bool,
    /// Total records in the request, including chunks never accepted.
    pub total_records: u64,
    /// Accepted tickets with the number of records each covers, in send
    /// order. Lets the handler report exactly how much of a partially
    /// accepted request committed.
    pub tickets: Vec<(u64, u64)>,
}

impl EnqueueOutcome {
    /// Highest durability ticket among *accepted* chunks; `None` when nothing
    /// was accepted.
    pub fn last_ticket(&self) -> Option<u64> {
        self.tickets.last().map(|(ticket, _)| *ticket)
    }
}

/// Rejects a request that maps to more chunks than the queue can ever hold.
///
/// An empty queue still has `capacity` slots, so this can never become
/// admittable: the caller must return a permanent error instead of retrying.
pub(crate) fn ensure_chunks_fit(chunks: usize, capacity: usize) -> Result<(), IngressError> {
    if chunks > capacity {
        return Err(IngressError::Mapping(format!(
            "request maps to {chunks} chunks, which exceeds the ingest queue capacity of {capacity}; split the request"
        )));
    }
    Ok(())
}

trait Chunk: Sized {
    fn record_count(&self) -> usize;
    fn set_commit_seq(&mut self, ticket: u64);
    fn into_message(self) -> IngestMessage;
}

impl Chunk for LogChunk {
    fn record_count(&self) -> usize {
        self.records.len()
    }

    fn set_commit_seq(&mut self, ticket: u64) {
        self.commit_seq = ticket;
    }

    fn into_message(self) -> IngestMessage {
        IngestMessage::Logs(self)
    }
}

impl Chunk for SpanChunk {
    fn record_count(&self) -> usize {
        self.records.len()
    }

    fn set_commit_seq(&mut self, ticket: u64) {
        self.commit_seq = ticket;
    }

    fn into_message(self) -> IngestMessage {
        IngestMessage::Traces(self)
    }
}

fn enqueue_chunks<C: Chunk>(
    queue: &IngestSender,
    ledger: &CommitLedger,
    work: Vec<C>,
    signal: Signal,
) -> Result<EnqueueOutcome, IngressError> {
    if work.is_empty() {
        return Ok(EnqueueOutcome::default());
    }

    ensure_chunks_fit(work.len(), queue.capacity())?;

    let total_records: u64 = work.iter().map(|chunk| chunk.record_count() as u64).sum();
    let mut outcome = EnqueueOutcome {
        total_records,
        ..EnqueueOutcome::default()
    };

    let Ok(guard) = queue.reserve(work.len()) else {
        outcome.rejected = total_records;
        ::metrics::counter!(
            "ingress_queue_full_total",
            "signal" => signal.as_str()
        )
        .increment(1);
        return Ok(outcome);
    };

    // Record metrics only after the gate is dropped: the admission hold must
    // cover just the check-then-send sequence, never the metric recorder
    // calls, which would otherwise extend the hold for every concurrent
    // export. The queue-depth gauge keeps its per-chunk peak semantics by
    // sampling `queue.len()` in the loop and publishing once below.
    let mut samples: Vec<(u64, f64)> = Vec::with_capacity(work.len());
    let mut peak_depth = 0usize;
    for mut chunk in work {
        let records = chunk.record_count() as u64;
        let started = Instant::now();
        let ticket = ledger.issue();
        chunk.set_commit_seq(ticket);
        // The admission gate is held, so no other producer can consume a
        // reserved slot; the consumer can only drain. This send therefore
        // succeeds unless the storage side disconnected.
        if let Err(error) = guard.try_send(chunk.into_message()) {
            // `Full` is impossible here: `reserve` checked room for every
            // chunk and no other producer can interleave. Keep the assertion
            // so a broken admission invariant fails loudly in debug builds.
            debug_assert!(
                !matches!(error, SendFailure::Full),
                "admission reserved a slot for every chunk, yet try_send reported Full"
            );
            // The storage side is gone mid-request: this ticket was issued
            // but never sent, so void it, and count every record of this and
            // every later chunk as rejected so `accepted + rejected` always
            // equals the request total.
            ledger.void(ticket);
            outcome.rejected = total_records.saturating_sub(outcome.accepted);
            outcome.disconnected = true;
            samples.push((records, started.elapsed().as_secs_f64()));
            peak_depth = peak_depth.max(queue.len());
            break;
        }
        outcome.accepted += records;
        outcome.tickets.push((ticket, records));
        samples.push((records, started.elapsed().as_secs_f64()));
        peak_depth = peak_depth.max(queue.len());
    }

    drop(guard);

    for (records, elapsed) in samples {
        ::metrics::histogram!(
            "ingress_batch_size",
            "signal" => signal.as_str()
        )
        .record(records as f64);
        ::metrics::histogram!(
            "ingress_enqueue_duration",
            "signal" => signal.as_str()
        )
        .record(elapsed);
    }
    ::metrics::gauge!("ingress_queue_depth", "signal" => signal.as_str()).set(peak_depth as f64);

    Ok(outcome)
}

/// Hands mapped log chunks to the storage insert batcher through the bounded
/// input channel.
///
/// All-or-nothing: if every chunk cannot be admitted, the whole request is
/// rejected (`accepted = 0`, `rejected = total`, no ticket) without issuing
/// any durability tickets. On success the chunks are enqueued in order
/// under one admission reservation, so no other producer can interleave.
///
/// Returns [`IngressError::Mapping`] when the request maps to more chunks than
/// the queue's total capacity: no retry could ever fit, so the caller must
/// answer with a permanent error instead of `UNAVAILABLE`.
pub(crate) fn enqueue(
    queue: &IngestSender,
    ledger: &CommitLedger,
    work: Vec<LogChunk>,
) -> Result<EnqueueOutcome, IngressError> {
    enqueue_chunks(queue, ledger, work, Signal::Logs)
}

/// Hands mapped spans to the shared ingest queue under the same all-or-nothing
/// admission and durability-ticket contract as [`enqueue`].
pub(crate) fn enqueue_traces(
    queue: &IngestSender,
    ledger: &CommitLedger,
    work: Vec<SpanChunk>,
) -> Result<EnqueueOutcome, IngressError> {
    enqueue_chunks(queue, ledger, work, Signal::Traces)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel;
    use otel_sqlite_core::model::LogRecord;
    use otel_sqlite_core::storage::{BatchOrigin, IngestMessage, LogChunk};
    use std::sync::Arc;

    fn log_chunk(records: usize) -> LogChunk {
        LogChunk {
            origin: BatchOrigin::default(),
            records: (0..records).map(|_| LogRecord::default()).collect(),
            commit_seq: 0,
        }
    }

    #[test]
    fn empty_request_skips_admission_without_touching_the_queue() {
        let ledger = Arc::new(CommitLedger::new());
        let (queue, receiver) = channel(1);

        let outcome = enqueue(&queue, &ledger, Vec::new()).expect("nothing to admit");

        assert_eq!(outcome.accepted, 0);
        assert_eq!(outcome.rejected, 0);
        assert_eq!(outcome.total_records, 0);
        assert_eq!(outcome.tickets.len(), 0);
        assert!(receiver.is_empty());
        assert_eq!(ledger.watermark().committed_through, 0);
    }

    #[test]
    fn whole_request_is_rejected_when_it_cannot_all_fit() {
        let ledger = Arc::new(CommitLedger::new());
        let (queue, receiver) = channel(2);

        // A two-slot queue already holding a control message; the request's
        // two chunks can never both fit right now, so the entire request is
        // refused (transiently — this is the retryable case).
        queue.send(IngestMessage::Flush).expect("control send");
        let outcome = enqueue(&queue, &ledger, vec![log_chunk(2), log_chunk(3)])
            .expect("transient queue pressure is not a permanent error");

        assert_eq!(outcome.accepted, 0);
        assert_eq!(outcome.rejected, 5);
        assert_eq!(outcome.total_records, 5);
        assert_eq!(outcome.last_ticket(), None);
        assert_eq!(outcome.tickets.len(), 0);
        assert!(!outcome.disconnected);
        assert_eq!(
            receiver.len(),
            1,
            "a rejected request must not leave chunks behind"
        );
        assert_eq!(
            ledger.watermark().committed_through,
            0,
            "no tickets were issued, so the watermark cannot move"
        );
    }

    #[test]
    fn request_larger_than_the_queue_capacity_is_a_permanent_mapping_error() {
        let ledger = Arc::new(CommitLedger::new());
        let (queue, receiver) = channel(1);

        // Two chunks can never fit in a one-slot queue, no matter how long
        // the client retries: that must be a permanent, non-retryable error.
        let error = enqueue(&queue, &ledger, vec![log_chunk(2), log_chunk(3)])
            .expect_err("a request exceeding the total capacity can never fit");
        let message = error.to_string();
        assert!(message.contains("2 chunks"), "{message}");
        assert!(message.contains("capacity of 1"), "{message}");
        assert!(message.contains("split the request"), "{message}");

        assert_eq!(ledger.watermark().committed_through, 0);
        assert!(receiver.is_empty(), "nothing may be enqueued");
    }

    #[test]
    fn whole_request_is_admitted_contiguously_when_it_fits() {
        let ledger = Arc::new(CommitLedger::new());
        let (queue, receiver) = channel(4);

        let outcome =
            enqueue(&queue, &ledger, vec![log_chunk(2), log_chunk(3)]).expect("request fits");

        assert_eq!(outcome.accepted, 5);
        assert_eq!(outcome.rejected, 0);
        assert_eq!(outcome.total_records, 5);
        assert_eq!(outcome.tickets, vec![(1, 2), (2, 3)]);
        assert_eq!(outcome.last_ticket(), Some(2));

        let first = receiver.recv().expect("first chunk in flight");
        let second = receiver.recv().expect("second chunk in flight");
        let IngestMessage::Logs(first) = first else {
            panic!("enqueue must only emit log chunks");
        };
        let IngestMessage::Logs(second) = second else {
            panic!("enqueue must only emit log chunks");
        };
        assert_eq!(first.commit_seq, 1);
        assert_eq!(second.commit_seq, 2);
    }

    #[test]
    fn typed_enqueue_never_emits_control_messages() {
        let ledger = Arc::new(CommitLedger::new());
        let (queue, receiver) = channel(4);

        enqueue(&queue, &ledger, vec![log_chunk(1), log_chunk(1)]).expect("request fits");

        let messages: Vec<IngestMessage> = receiver.try_iter().collect();
        assert_eq!(messages.len(), 2);
        for message in messages {
            assert!(
                matches!(message, IngestMessage::Logs(_)),
                "the typed enqueue path cannot produce Flush or other control messages"
            );
        }
    }

    #[test]
    fn disconnected_queue_rejects_the_whole_request() {
        let ledger = Arc::new(CommitLedger::new());
        let (queue, receiver) = channel(4);

        // Storage gone: every send is rejected as disconnected, no ticket is
        // ever left outstanding, and the ledger is not closed by ingress.
        drop(receiver);
        let outcome = enqueue(&queue, &ledger, vec![log_chunk(1), log_chunk(1)])
            .expect("disconnect is not a mapping error");

        assert!(outcome.disconnected);
        assert_eq!(outcome.rejected, 2);
        assert_eq!(outcome.total_records, 2);
        assert_eq!(outcome.accepted, 0);
        assert_eq!(outcome.last_ticket(), None);
        assert_eq!(outcome.tickets.len(), 0);
        assert!(
            !ledger.watermark().closed,
            "a rejected enqueue must not look like pipeline shutdown"
        );
    }
}
