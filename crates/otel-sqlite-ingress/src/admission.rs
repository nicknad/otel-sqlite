//! Admission-shed prototypes behind the `OTEL_SQLITE_ADMISSION_POLICY`
//! setting: reject an export request whole at the handler entry, before
//! paying decode/mapping cost, when the queue wait implied by the measured
//! drain rate cannot fit the request's budget.
//!
//! Two budget sources, one estimator:
//! * [`AdmissionPolicy::Occupancy`] (A1) - a server-chosen threshold
//!   (`admit_max_wait`), no client input required;
//! * [`AdmissionPolicy::Deadline`] (A2) - the client's `grpc-timeout`
//!   header. A request that sends no budget behaves exactly like
//!   [`AdmissionPolicy::None`].
//!
//! The wait estimate is `queue_depth / measured_drain_rate`, with the drain
//! rate sampled from the commit watermark every [`ESTIMATOR_WINDOW_MS`].
//! Missing data fails open: no measurement, no shed. The estimator's error
//! against true queue ages is this feature's real cost; the ADR 0005
//! campaign measures it rather than assuming it away.

#![allow(clippy::print_stderr)]

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tonic::Status;

/// Which budget decides an admission shed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AdmissionPolicy {
    /// Today's behaviour: accept until the queue-full reserve fails.
    #[default]
    None,
    /// A1: shed when the estimated queue wait exceeds the server-chosen
    /// `admit_max_wait`.
    Occupancy,
    /// A2: shed when the estimated queue wait exceeds the client's
    /// `grpc-timeout` budget.
    Deadline,
}

impl AdmissionPolicy {
    /// Stable name for metrics labels, dumps and diagnostics.
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Occupancy => "occupancy",
            Self::Deadline => "deadline",
        }
    }

    /// Parses the config/env form: `none`, `occupancy`, `deadline`
    /// (case-insensitive).
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "none" => Some(Self::None),
            "occupancy" => Some(Self::Occupancy),
            "deadline" => Some(Self::Deadline),
            _ => None,
        }
    }
}

/// Drain-rate sample window, milliseconds.
pub const ESTIMATOR_WINDOW_MS: u64 = 250;

/// Queue-wait estimator fed by the commit ledger's contiguous watermark.
///
/// `note_arrival` runs on the admission path; the rate sample refreshes at
/// most once per window, so steady-state cost is two atomic reads. The rate
/// is an EWMA (alpha 1/2): fast to fall - a stalled writer raises the
/// estimate within about one window - and symmetric to rise.
#[derive(Debug)]
pub struct WaitEstimator {
    last_sample_ms: AtomicU64,
    last_watermark: AtomicU64,
    /// Chunks per second in milli-units (x1000) so integers suffice.
    drain_per_sec_milli: AtomicU64,
}

impl Default for WaitEstimator {
    fn default() -> Self {
        Self {
            last_sample_ms: AtomicU64::new(0),
            last_watermark: AtomicU64::new(0),
            drain_per_sec_milli: AtomicU64::new(0),
        }
    }
}

impl WaitEstimator {
    /// Refreshes the drain-rate sample. `committed_through` is the ledger's
    /// contiguous watermark; benign races merely delay a sample by one window.
    pub fn note_arrival(&self, now_ms: u64, committed_through: u64) {
        let last_ms = self.last_sample_ms.load(Ordering::Relaxed);
        if last_ms != 0 && now_ms.saturating_sub(last_ms) < ESTIMATOR_WINDOW_MS {
            return;
        }
        if self
            .last_sample_ms
            .compare_exchange(last_ms, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return; // another request sampled this window first
        }
        let last_watermark = self
            .last_watermark
            .swap(committed_through, Ordering::Relaxed);
        if last_ms == 0 {
            return; // first sample: baseline only
        }
        let dt_ms = now_ms.saturating_sub(last_ms).max(1);
        let drained = committed_through.saturating_sub(last_watermark);
        let rate = (drained * 1_000_000).saturating_div(dt_ms);
        let previous = self.drain_per_sec_milli.load(Ordering::Relaxed);
        let blended = if previous == 0 {
            rate
        } else {
            previous / 2 + rate / 2
        };
        self.drain_per_sec_milli
            .store(blended.max(1), Ordering::Relaxed);
    }

    /// Estimated time for `depth` queued chunks to drain; `None` while the
    /// drain rate is unmeasured (fail open: never shed on missing data).
    pub fn estimated_wait(&self, outstanding: u64) -> Option<Duration> {
        if outstanding == 0 {
            return Some(Duration::ZERO);
        }
        let rate = self.drain_per_sec_milli.load(Ordering::Relaxed);
        if rate == 0 {
            return None;
        }
        // outstanding / (rate_milli / 1000) seconds, in milliseconds.
        let millis = outstanding.saturating_mul(1_000_000).saturating_div(rate);
        Some(Duration::from_millis(millis))
    }
}

/// Parses a gRPC `grpc-timeout` header value: digits plus a unit
/// (`H`, `M`, `S`, `m`, `u`, `n`), at most 9 characters total per the
/// wire spec. Absent-looking, malformed or hour-plus values yield `None`:
/// garbage behaves like no header, and no budget behaves like today.
pub fn parse_grpc_timeout(value: &str) -> Option<Duration> {
    let value = value.trim();
    if value.len() < 2 || value.len() > 9 {
        return None;
    }
    let (digits, unit) = value.split_at(value.len() - 1);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let amount: u64 = digits.parse().ok()?;
    let duration = match unit {
        "H" => Duration::from_secs(amount.checked_mul(3_600)?),
        "M" => Duration::from_secs(amount.checked_mul(60)?),
        "S" => Duration::from_secs(amount),
        "m" => Duration::from_millis(amount),
        "u" => Duration::from_micros(amount),
        "n" => Duration::from_nanos(amount),
        _ => return None,
    };
    (duration <= Duration::from_secs(3_600)).then_some(duration)
}

/// Hand-rolled `google.protobuf.Duration`: the only well-known type this
/// crate needs, so no codegen step or extra dependency is required. Field
/// numbers follow the published proto.
#[derive(Clone, PartialEq, prost::Message)]
struct ProtoDuration {
    #[prost(int64, tag = "1")]
    seconds: i64,
    #[prost(int32, tag = "2")]
    nanos: i32,
}

/// Hand-rolled `google.rpc.RetryInfo` (field 2: `retry_delay`).
#[derive(Clone, PartialEq, prost::Message)]
struct RetryInfo {
    #[prost(message, optional, tag = "2")]
    retry_delay: Option<ProtoDuration>,
}

/// Hand-rolled `google.protobuf.Any`.
#[derive(Clone, PartialEq, prost::Message)]
struct ProtoAny {
    #[prost(string, tag = "1")]
    type_url: String,
    #[prost(bytes = "vec", tag = "2")]
    value: Vec<u8>,
}

/// Hand-rolled `google.rpc.Status`, the wire shape of
/// `grpc-status-details-bin`.
#[derive(Clone, PartialEq, prost::Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
    #[prost(message, repeated, tag = "3")]
    details: Vec<ProtoAny>,
}

/// Builds the shed verdict: `UNAVAILABLE` plus a `google.rpc.RetryInfo`
/// backoff hint in `grpc-status-details-bin`, per the gRPC error-details
/// convention. The hint is the estimated wait itself (clamped), so a
/// compliant exporter paces its retry to when the queue can actually take
/// it.
pub fn shed_status(outstanding: u64, est: Duration, budget: Duration) -> Status {
    let backoff = est.clamp(Duration::from_millis(1), Duration::from_secs(10));
    let message = format!(
        "admission: estimated commit-backlog wait {est:?} exceeds the request budget {budget:?} (outstanding tickets {outstanding})"
    );
    let retry = RetryInfo {
        retry_delay: Some(ProtoDuration {
            seconds: backoff.as_secs() as i64,
            nanos: backoff.subsec_nanos() as i32,
        }),
    };
    let rpc = RpcStatus {
        code: tonic::Code::Unavailable as i32,
        message: message.clone(),
        details: vec![ProtoAny {
            type_url: "type.googleapis.com/google.rpc.RetryInfo".to_owned(),
            value: prost::Message::encode_to_vec(&retry),
        }],
    };
    let details = tonic::codegen::Bytes::from(prost::Message::encode_to_vec(&rpc));
    Status::with_details(tonic::Code::Unavailable, message, details)
}

/// Bounded stderr diagnostics for estimator-error analysis: every shed
/// decision plus a 1/1000 sample of admitted decisions, only while
/// `OTEL_SQLITE_DIAG_DUMP` is set. Caps keep an overload run from turning
/// the log into a load generator of its own.
pub fn diag_decision(
    policy: AdmissionPolicy,
    outstanding: u64,
    est: Duration,
    budget: Duration,
    admitted: bool,
) {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    static SHED_LINES: AtomicU64 = AtomicU64::new(0);
    static ADMIT_LINES: AtomicU64 = AtomicU64::new(0);
    if !*ENABLED.get_or_init(|| std::env::var_os("OTEL_SQLITE_DIAG_DUMP").is_some()) {
        return;
    }
    let line = if admitted {
        let seen = ADMIT_LINES.fetch_add(1, Ordering::Relaxed);
        if seen >= 50_000 || !seen.is_multiple_of(1_000) {
            return;
        }
        "admit"
    } else {
        let seen = SHED_LINES.fetch_add(1, Ordering::Relaxed);
        if seen >= 200_000 {
            return;
        }
        "shed"
    };
    eprintln!(
        "{{\"diag\":\"{line}\",\"t_ms\":{},\"policy\":\"{}\",\"outstanding\":{outstanding},\"est_us\":{},\"budget_us\":{}}}",
        otel_sqlite_core::time::monotonic_millis(),
        policy.as_str(),
        est.as_micros() as u64,
        budget.as_micros() as u64,
    );
}
