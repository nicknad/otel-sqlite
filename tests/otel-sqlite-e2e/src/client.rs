//! OTLP/gRPC benchmark client.
//!
//! Latency measured here is **request latency**: the gRPC round-trip from the
//! client's perspective, including server-side decode/validate/map/enqueue.
//! With the benchmark's `durability.mode = "commit"`, an OK response means the
//! records are committed to SQLite (under `"enqueue"` it would only mean
//! accepted into the bounded ingress queue).
//!
//! Outcome classification for correctness validation:
//!
//! * `AllAccepted`                       - server acknowledged every record.
//! * `PartiallyRejected`                 - server reported partial rejections
//!   through OTLP `partial_success`; handled defensively because the server's
//!   all-or-nothing admission never emits it.
//! * `Rejected`                          - the server answered definitively
//!   with a status that carries no error source: `InvalidArgument`
//!   (malformed request data) or server-generated `Unavailable` (ingress
//!   queue full/closed). Nothing was enqueued, so validation requires those
//!   sequences to be absent.
//! * `Ambiguous`                         - timeout, or a transport-generated
//!   status (`Status::source()` present: connection refused/reset, HTTP/2
//!   stream reset). The request may have been received and enqueued before
//!   the failure, so validation tolerates those records either present or
//!   absent. Server `Internal`/`ResourceExhausted` are treated the same way.
//! * `ShedExhausted`                  - every attempt of a logical request
//!   ended in a retryable server `UNAVAILABLE` (admission shed). Nothing
//!   was enqueued on any attempt, so validation requires those sequences
//!   absent; the count sits within `records_rejected` and is separated by
//!   `records_shed_exhausted`.
//!
//! Retry accounting: a logical request allocates its sequences once and
//! re-sends the same payload on retry, so `records_generated` counts
//! unique records while `attempts_total` counts wire attempts. The
//! identity stays `generated = accepted + rejected + ambiguous`
//! (rejected includes shed-exhausted finals), so validation needs no
//! relaxation for retries.

use std::error::Error as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use hdrhistogram::Histogram;
use otel_sqlite_ingress::mapping::pb::collector::logs::v1::ExportLogsServiceRequest;
use otel_sqlite_ingress::mapping::pb::collector::logs::v1::logs_service_client::LogsServiceClient;
use tonic::transport::Channel;

use crate::generator::WorkloadSpec;

/// Globally unique, contiguous sequence allocation across all workers.
#[derive(Debug)]
pub struct SequenceAllocator {
    next: AtomicU64,
}

impl SequenceAllocator {
    pub fn new(start: u64) -> Self {
        Self {
            next: AtomicU64::new(start),
        }
    }

    /// Reserve a contiguous chunk; returns `(first_seq, count)`.
    pub fn allocate(&self, count: usize) -> (u64, usize) {
        let first = self.next.fetch_add(count as u64, Ordering::Relaxed);
        (first + 1, count)
    }
}

/// Classification of one export request. `records` always covers the full
/// contiguous chunk `[start_seq, start_seq + records)` handed to this request;
/// every record falls into exactly one bucket below.
#[derive(Debug, Clone, Copy)]
pub enum OutcomeKind {
    /// Server acknowledged every record without rejections.
    AllAccepted,
    /// Server reported rejections through OTLP `partial_success` (defensive:
    /// the all-or-nothing server never emits it).
    PartiallyRejected { accepted: u64, rejected: u64 },
    /// Definitively not enqueued: server `InvalidArgument` or server-generated
    /// `Unavailable` (admission-gate backpressure, queue closed).
    Rejected,
    /// Unknown fate: timed out, or a transport-generated failure before the
    /// server could answer definitively.
    Ambiguous,
    /// Every attempt of this logical request ended in a retryable server
    /// `UNAVAILABLE` (admission shed). Nothing was enqueued on any
    /// attempt, so validation requires these sequences absent exactly
    /// like `Rejected`.
    ShedExhausted,
}

#[derive(Debug, Clone, Copy)]
pub struct RequestResult {
    pub start_seq: u64,
    pub records: usize,
    pub kind: OutcomeKind,
}

/// Per-logical-request retry behaviour, mirroring the OTLP export
/// contract: `UNAVAILABLE` is retryable, `INVALID_ARGUMENT` is
/// permanent, and a transport failure or local timeout is terminal
/// `Ambiguous`.
#[derive(Debug, Clone, Copy, Default)]
pub enum RetryPolicy {
    /// Control: exactly one attempt per logical request (today's
    /// behaviour).
    #[default]
    NoRetry,
    /// Retry a retryable `UNAVAILABLE` with exponential backoff and
    /// full jitter, up to `max_attempts` total attempts.
    Otlp {
        /// Total attempts per logical request (at least 1).
        max_attempts: u32,
        initial_backoff: Duration,
        max_backoff: Duration,
    },
}

impl RetryPolicy {
    /// Total attempts a logical request may make.
    pub const fn max_attempts(&self) -> u32 {
        match self {
            Self::NoRetry => 1,
            Self::Otlp { max_attempts, .. } => {
                if *max_attempts < 1 {
                    1
                } else {
                    *max_attempts
                }
            }
        }
    }

    /// Backoff before the next attempt: a server `RetryInfo` hint wins
    /// when present (clamped to `max_backoff`); otherwise exponential
    /// growth with full jitter. `attempt` is the 1-based number of the
    /// attempt that just failed.
    fn backoff(
        &self,
        attempt: u32,
        hint: Option<Duration>,
        rng: &mut StdRng,
        counters: &ClientCounters,
    ) -> Duration {
        let Self::Otlp {
            initial_backoff,
            max_backoff,
            ..
        } = *self
        else {
            return Duration::ZERO;
        };
        if let Some(delay) = hint {
            counters.retryinfo_honored.fetch_add(1, Ordering::Relaxed);
            return delay.clamp(Duration::from_millis(1), max_backoff);
        }
        let exp = initial_backoff.saturating_mul(1u32 << (attempt - 1).min(16));
        let cap = exp.min(max_backoff).max(Duration::from_millis(1));
        let millis = rng.random_range(1..=cap.as_millis() as u64);
        Duration::from_millis(millis)
    }
}

#[derive(Debug, Default)]
pub struct ClientCounters {
    pub requests: AtomicU64,
    pub records_generated: AtomicU64,
    pub records_accepted: AtomicU64,
    pub records_rejected: AtomicU64,
    pub records_ambiguous: AtomicU64,
    pub requests_failed: AtomicU64,
    pub requests_timed_out: AtomicU64,
    /// Total wire attempts across all logical requests.
    pub attempts_total: AtomicU64,
    /// Attempts that received a retryable server `UNAVAILABLE`.
    pub attempts_shed: AtomicU64,
    /// Logical requests that performed at least one retry.
    pub requests_retried: AtomicU64,
    /// Records whose whole attempt chain ended shed (subset of
    /// `records_rejected`).
    pub records_shed_exhausted: AtomicU64,
    /// Attempts whose status details carried a parseable `RetryInfo`.
    pub retryinfo_seen: AtomicU64,
    /// Retries whose backoff was taken from a `RetryInfo` hint.
    pub retryinfo_honored: AtomicU64,
}

impl ClientCounters {
    pub fn snapshot(&self) -> ClientCountersSnapshot {
        ClientCountersSnapshot {
            requests: self.requests.load(Ordering::Relaxed),
            records_generated: self.records_generated.load(Ordering::Relaxed),
            records_accepted: self.records_accepted.load(Ordering::Relaxed),
            records_rejected: self.records_rejected.load(Ordering::Relaxed),
            records_ambiguous: self.records_ambiguous.load(Ordering::Relaxed),
            requests_failed: self.requests_failed.load(Ordering::Relaxed),
            requests_timed_out: self.requests_timed_out.load(Ordering::Relaxed),
            attempts_total: self.attempts_total.load(Ordering::Relaxed),
            attempts_shed: self.attempts_shed.load(Ordering::Relaxed),
            requests_retried: self.requests_retried.load(Ordering::Relaxed),
            records_shed_exhausted: self.records_shed_exhausted.load(Ordering::Relaxed),
            retryinfo_seen: self.retryinfo_seen.load(Ordering::Relaxed),
            retryinfo_honored: self.retryinfo_honored.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub struct ClientCountersSnapshot {
    pub requests: u64,
    pub records_generated: u64,
    pub records_accepted: u64,
    pub records_rejected: u64,
    pub records_ambiguous: u64,
    pub requests_failed: u64,
    pub requests_timed_out: u64,
    pub attempts_total: u64,
    pub attempts_shed: u64,
    pub requests_retried: u64,
    pub records_shed_exhausted: u64,
    pub retryinfo_seen: u64,
    pub retryinfo_honored: u64,
}

/// Shared client-side request-latency histogram, microseconds.
#[derive(Debug)]
pub struct LatencyHistogram {
    inner: tokio::sync::Mutex<Histogram<u64>>,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHistogram {
    pub fn new() -> Self {
        Self {
            inner: tokio::sync::Mutex::new(Self::blank()),
        }
    }

    fn blank() -> Histogram<u64> {
        Histogram::<u64>::new_with_max(3_600_000_000, 3).expect("valid histogram configuration")
    }

    pub async fn record_us(&self, micros: u64) {
        self.inner.lock().await.saturating_record(micros);
    }

    pub async fn snapshot(&self) -> Histogram<u64> {
        self.inner.lock().await.clone()
    }
}

#[derive(Debug)]
pub struct LoadClient {
    stub: LogsServiceClient<Channel>,
    spec: Arc<WorkloadSpec>,
    allocator: Arc<SequenceAllocator>,
    records_per_request: usize,
    request_timeout: Duration,
    latencies: Arc<LatencyHistogram>,
    counters: Arc<ClientCounters>,
    /// When set, sent as the `grpc-timeout` metadata header via tonic's
    /// `Request::set_timeout`; `None` sends no header (today's behaviour).
    grpc_timeout: Option<Duration>,
    /// Retry behaviour for retryable server verdicts.
    retry: RetryPolicy,
    /// Per-logical-request latency (all attempts plus backoff), reported
    /// separately from the per-attempt histogram.
    request_latencies: Arc<LatencyHistogram>,
    /// Latency of the accepting attempt of requests that eventually
    /// succeeded: the survivor-only view that must never be the headline.
    survivor_latencies: Arc<LatencyHistogram>,
    /// Deterministic per-client jitter source for retry backoff.
    jitter_rng: StdRng,
}

impl LoadClient {
    #[allow(clippy::too_many_arguments)]
    pub async fn connect(
        endpoint: &str,
        spec: Arc<WorkloadSpec>,
        allocator: Arc<SequenceAllocator>,
        records_per_request: usize,
        request_timeout: Duration,
        grpc_timeout: Option<Duration>,
        retry: RetryPolicy,
        jitter_seed: u64,
        latencies: Arc<LatencyHistogram>,
        request_latencies: Arc<LatencyHistogram>,
        survivor_latencies: Arc<LatencyHistogram>,
        counters: Arc<ClientCounters>,
    ) -> anyhow::Result<Self> {
        let stub = LogsServiceClient::connect(endpoint.to_owned())
            .await?
            .max_decoding_message_size(16 * 1024 * 1024);
        Ok(Self {
            stub,
            spec,
            allocator,
            records_per_request,
            request_timeout,
            grpc_timeout,
            retry,
            jitter_rng: StdRng::seed_from_u64(jitter_seed),
            latencies,
            request_latencies,
            survivor_latencies,
            counters,
        })
    }

    /// Generate, send and classify exactly one logical request.
    ///
    /// Sequences are allocated once; every retry re-sends the same rendered
    /// payload, so `records_generated` counts unique records while
    /// `attempts_total` counts wire attempts. The final classification is
    /// the attempt chain's verdict under the configured [`RetryPolicy`].
    pub async fn send_one(&mut self) -> RequestResult {
        let (start_seq, count) = self.allocator.allocate(self.records_per_request);
        let request: ExportLogsServiceRequest = self.spec.render_request(start_seq, count);

        self.counters.requests.fetch_add(1, Ordering::Relaxed);
        self.counters
            .records_generated
            .fetch_add(count as u64, Ordering::Relaxed);

        let started = Instant::now();
        let mut attempts = 0u32;
        let kind = loop {
            attempts += 1;
            self.counters.attempts_total.fetch_add(1, Ordering::Relaxed);

            let attempt_started = Instant::now();
            let mut grpc_request = tonic::Request::new(request.clone());
            if let Some(budget) = self.grpc_timeout {
                // Encoded by tonic as the `grpc-timeout` metadata header;
                // the server decides whether to honour it.
                grpc_request.set_timeout(budget);
            }
            let verdict =
                match tokio::time::timeout(self.request_timeout, self.stub.export(grpc_request))
                    .await
                {
                    Err(_elapsed) => AttemptVerdict::TimedOut,
                    Ok(Err(status)) => classify_status(&status, &self.counters),
                    Ok(Ok(response)) => {
                        let body = response.into_inner();
                        match body.partial_success {
                            Some(partial) if partial.rejected_log_records > 0 => {
                                let rejected = partial.rejected_log_records.max(0) as u64;
                                let accepted = (count as i64 - partial.rejected_log_records)
                                    .clamp(0, count as i64)
                                    as u64;
                                AttemptVerdict::Accepted { accepted, rejected }
                            }
                            _ => AttemptVerdict::Accepted {
                                accepted: count as u64,
                                rejected: 0,
                            },
                        }
                    }
                };

            self.latencies
                .record_us(u64::try_from(attempt_started.elapsed().as_micros()).unwrap_or(u64::MAX))
                .await;

            match verdict {
                AttemptVerdict::Accepted { accepted, rejected } => {
                    if accepted > 0 {
                        self.counters
                            .records_accepted
                            .fetch_add(accepted, Ordering::Relaxed);
                    }
                    if rejected > 0 {
                        self.counters
                            .records_rejected
                            .fetch_add(rejected, Ordering::Relaxed);
                    }
                    if accepted == count as u64 {
                        let survivor_us = u64::try_from(attempt_started.elapsed().as_micros())
                            .unwrap_or(u64::MAX);
                        self.survivor_latencies.record_us(survivor_us).await;
                        break OutcomeKind::AllAccepted;
                    }
                    if accepted == 0 && rejected >= count as u64 {
                        break OutcomeKind::Rejected;
                    }
                    break OutcomeKind::PartiallyRejected { accepted, rejected };
                }
                AttemptVerdict::Permanent => {
                    self.counters
                        .requests_failed
                        .fetch_add(1, Ordering::Relaxed);
                    self.counters
                        .records_rejected
                        .fetch_add(count as u64, Ordering::Relaxed);
                    break OutcomeKind::Rejected;
                }
                AttemptVerdict::Shed { hint } => {
                    self.counters.attempts_shed.fetch_add(1, Ordering::Relaxed);
                    if attempts >= self.retry.max_attempts() {
                        // Definitively not enqueued on any attempt, so
                        // validation requires these sequences absent.
                        self.counters
                            .requests_failed
                            .fetch_add(1, Ordering::Relaxed);
                        self.counters
                            .records_rejected
                            .fetch_add(count as u64, Ordering::Relaxed);
                        self.counters
                            .records_shed_exhausted
                            .fetch_add(count as u64, Ordering::Relaxed);
                        break OutcomeKind::ShedExhausted;
                    }
                    let backoff =
                        self.retry
                            .backoff(attempts, hint, &mut self.jitter_rng, &self.counters);
                    tokio::time::sleep(backoff).await;
                }
                AttemptVerdict::TimedOut => {
                    // The local deadline consumed the whole retry budget and
                    // the request may be enqueued, so the chain ends
                    // ambiguous; per the OTLP contract it is not retried.
                    self.counters
                        .requests_timed_out
                        .fetch_add(1, Ordering::Relaxed);
                    self.counters
                        .records_ambiguous
                        .fetch_add(count as u64, Ordering::Relaxed);
                    break OutcomeKind::Ambiguous;
                }
                AttemptVerdict::Ambiguous => {
                    self.counters
                        .requests_failed
                        .fetch_add(1, Ordering::Relaxed);
                    self.counters
                        .records_ambiguous
                        .fetch_add(count as u64, Ordering::Relaxed);
                    break OutcomeKind::Ambiguous;
                }
            }
        };

        if attempts > 1 {
            self.counters
                .requests_retried
                .fetch_add(1, Ordering::Relaxed);
        }

        let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        self.request_latencies.record_us(elapsed_us).await;

        RequestResult {
            start_seq,
            records: count,
            kind,
        }
    }
}

/// One wire attempt's verdict, before retry policy is applied.
enum AttemptVerdict {
    /// The server acknowledged the attempt; carries per-record accept and
    /// reject counts from an OTLP `partial_success` (defensive: today's
    /// all-or-nothing admission never emits one).
    Accepted { accepted: u64, rejected: u64 },
    /// Definitive, non-retryable rejection: server `InvalidArgument` with no
    /// transport source attached.
    Permanent,
    /// Retryable server shed: `UNAVAILABLE` with no transport source, plus
    /// the `google.rpc.RetryInfo` backoff hint when the status carried one.
    Shed { hint: Option<Duration> },
    /// The attempt's local deadline expired before any answer.
    TimedOut,
    /// Transport-generated failure: the request may have been enqueued
    /// before the failure, so its fate is unknown.
    Ambiguous,
}

/// Maps one failed gRPC status to an attempt verdict.
fn classify_status(status: &tonic::Status, counters: &ClientCounters) -> AttemptVerdict {
    if status.source().is_some() {
        // A status with a source was synthesized by the transport (connect
        // failure, HTTP/2 stream reset); the request may still have reached
        // the server, so it is not a definitive rejection.
        return AttemptVerdict::Ambiguous;
    }
    match status.code() {
        tonic::Code::InvalidArgument => AttemptVerdict::Permanent,
        tonic::Code::Unavailable => {
            let hint = retry_info_delay(status);
            if hint.is_some() {
                counters.retryinfo_seen.fetch_add(1, Ordering::Relaxed);
            }
            AttemptVerdict::Shed { hint }
        }
        // Every other server verdict leaves this record's fate unknown.
        _ => AttemptVerdict::Ambiguous,
    }
}

/// Decodes a `google.rpc.RetryInfo` backoff hint from a status's
/// `grpc-status-details-bin` payload, which tonic passes through
/// opaquely: per the gRPC spec the bytes are a serialized
/// `google.rpc.Status` whose `details` carry the `Any`-wrapped hint.
fn retry_info_delay(status: &tonic::Status) -> Option<Duration> {
    let raw = status.details();
    if raw.is_empty() {
        return None;
    }
    let rpc: RpcStatus = prost::Message::decode(raw).ok()?;
    for any in &rpc.details {
        if !any.type_url.ends_with("google.rpc.RetryInfo") {
            continue;
        }
        let info: RetryInfo = prost::Message::decode(any.value.as_slice()).ok()?;
        let delay = info.retry_delay?;
        if delay.seconds < 0 {
            return None;
        }
        return Some(
            Duration::from_secs(delay.seconds as u64)
                + Duration::from_nanos(delay.nanos.max(0) as u64),
        );
    }
    None
}

/// Hand-rolled `google.protobuf.Duration` and `google.rpc.RetryInfo`: the
/// only well-known types this crate needs, so no codegen step or extra
/// dependency is required. Field numbers follow the published protos.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoDuration {
    #[prost(int64, tag = "1")]
    pub seconds: i64,
    #[prost(int32, tag = "2")]
    pub nanos: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct RetryInfo {
    #[prost(message, optional, tag = "2")]
    pub retry_delay: Option<ProtoDuration>,
}

/// Hand-rolled `google.protobuf.Any`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoAny {
    #[prost(string, tag = "1")]
    pub type_url: String,
    #[prost(bytes = "vec", tag = "2")]
    pub value: Vec<u8>,
}

/// Hand-rolled `google.rpc.Status`, the wire shape of
/// `grpc-status-details-bin`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct RpcStatus {
    #[prost(int32, tag = "1")]
    pub code: i32,
    #[prost(string, tag = "2")]
    pub message: String,
    #[prost(message, repeated, tag = "3")]
    pub details: Vec<ProtoAny>,
}
