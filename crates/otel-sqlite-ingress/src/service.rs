//! Shared ingress core for every OTLP signal service.
//!
//! One [`IngressCore`] owns the process-wide stream limit, mapping budget,
//! admission estimator, bounded ingest queue and commit ledger, so logs and
//! traces share the configured limits instead of multiplying them per service.

use std::sync::Arc;
use std::time::Duration;

use otel_sqlite_core::storage::{CommitLedger, DurabilityMode, TicketState};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::Status;

use crate::IngestSender;
use crate::admission::{self, AdmissionPolicy, WaitEstimator};
use crate::config::{IngressConfig, MAPPING_TIMEOUT};
use crate::enqueue::EnqueueOutcome;
use crate::mapping::Signal;
use crate::mapping::budget::{MappingBudget, MappingError};

/// Process-wide ingress resources shared by the logs and traces services.
#[derive(Debug, Clone)]
pub(crate) struct IngressCore {
    pub(crate) queue: IngestSender,
    pub(crate) config: Arc<IngressConfig>,
    pub(crate) commit: Arc<CommitLedger>,
    stream_limit: Arc<Semaphore>,
    pub(crate) mapping_budget: MappingBudget,
    estimator: Arc<WaitEstimator>,
}

impl IngressCore {
    pub(crate) fn new(
        queue: IngestSender,
        config: Arc<IngressConfig>,
        commit: Arc<CommitLedger>,
    ) -> Self {
        let stream_limit = Arc::new(Semaphore::new(
            usize::try_from(config.max_concurrent_streams)
                .unwrap_or(usize::MAX)
                .max(1),
        ));
        let mapping_budget = MappingBudget::new(config.mapping_concurrency, MAPPING_TIMEOUT);
        Self {
            queue,
            config,
            commit,
            stream_limit,
            mapping_budget,
            estimator: Arc::new(WaitEstimator::default()),
        }
    }

    /// Acquires one process-wide export slot for the request; the permit is
    /// owned so it can follow detached enqueue work.
    pub(crate) async fn acquire_stream(
        &self,
        signal: Signal,
    ) -> Result<OwnedSemaphorePermit, Status> {
        Arc::clone(&self.stream_limit)
            .acquire_owned()
            .await
            .map_err(|_| Status::internal(format!("{} stream limiter is closed", signal.noun())))
    }

    /// Runs one proto-to-model mapping job under the shared mapping budget.
    pub(crate) async fn run_mapping<T, F>(&self, signal: Signal, job: F) -> Result<T, Status>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.mapping_budget
            .run(job)
            .await
            .map_err(|error| match error {
                MappingError::Timeout => {
                    ::metrics::counter!(
                        "otlp_mapping_timeout_total",
                        "signal" => signal.as_str()
                    )
                    .increment(1);
                    Status::unavailable(format!("{} mapping timed out", signal.noun()))
                }
                MappingError::Closed => {
                    Status::internal(format!("{} mapping budget is closed", signal.noun()))
                }
                MappingError::Join(error) => {
                    Status::internal(format!("{} mapping task failed: {error}", signal.noun()))
                }
            })
    }

    /// Rejects a request whole when the active admission policy's estimate
    /// exceeds its budget. Fails open without a measurement.
    pub(crate) fn admission_check(
        &self,
        grpc_timeout: Option<Duration>,
        signal: Signal,
    ) -> Option<Status> {
        let policy = self.config.admission_policy;
        if policy == AdmissionPolicy::None {
            return None;
        }
        let budget = match policy {
            AdmissionPolicy::Occupancy => Some(self.config.admit_max_wait),
            AdmissionPolicy::Deadline => grpc_timeout,
            AdmissionPolicy::None => None,
        }?;
        self.estimator.note_arrival(
            otel_sqlite_core::time::monotonic_millis(),
            self.commit.watermark().committed_through,
        );
        let outstanding = self.commit.outstanding_tickets();
        let est = self.estimator.estimated_wait(outstanding)?;
        ::metrics::histogram!(
            "otlp_admission_estimated_wait",
            "signal" => signal.as_str()
        )
        .record(est.as_secs_f64());
        if est <= budget {
            admission::diag_decision(policy, outstanding, est, budget, true);
            return None;
        }
        ::metrics::counter!(
            "otlp_admission_shed_total",
            "signal" => signal.as_str(),
            "policy" => policy.as_str()
        )
        .increment(1);
        admission::diag_decision(policy, outstanding, est, budget, false);
        Some(admission::shed_status(outstanding, est, budget))
    }

    #[cfg(test)]
    pub(crate) fn available_stream_permits(&self) -> usize {
        self.stream_limit.available_permits()
    }

    /// Turns an enqueue outcome into a signal-neutral acknowledgement result
    /// for the configured durability mode.
    pub(crate) async fn finish_ack(
        &self,
        outcome: EnqueueOutcome,
        signal: Signal,
    ) -> Result<AckOutcome, Status> {
        if outcome.accepted == 0 {
            return finish_nothing_accepted(&outcome);
        }
        match self.config.durability_mode {
            DurabilityMode::Commit => self.finish_commit(outcome, signal).await,
            DurabilityMode::Enqueue => Ok(finish_enqueue(outcome, signal)),
        }
    }

    async fn finish_commit(
        &self,
        outcome: EnqueueOutcome,
        signal: Signal,
    ) -> Result<AckOutcome, Status> {
        let Some(ticket) = outcome.last_ticket() else {
            return finish_nothing_accepted(&outcome);
        };
        let watermark = self.commit.wait_watermark(ticket).await;

        let mut committed = 0u64;
        let mut any_failed = false;
        for (ticket, records) in &outcome.tickets {
            if committed == outcome.accepted {
                break;
            }
            match self.commit.state(*ticket) {
                TicketState::Completed => committed += records,
                TicketState::Failed { progress } => {
                    committed += progress.committed;
                    any_failed = true;
                }
                TicketState::Unsettled { progress } => {
                    committed += progress.committed;
                }
            }
        }

        let rejected = outcome.total_records.saturating_sub(committed);
        if rejected == 0 {
            return Ok(AckOutcome::Complete);
        }
        if any_failed || committed > 0 {
            tracing::warn!(
                signal = signal.as_str(),
                accepted = committed,
                rejected,
                "export partially accepted"
            );
            ::metrics::counter!(
                "otlp_records_rejected_total",
                "signal" => signal.as_str(),
                "reason" => if any_failed { "quarantined" } else { "not_committed" }
            )
            .increment(rejected);
            return Ok(AckOutcome::Partial {
                rejected,
                message: "storage accepted part of the request; retry only the rejected records",
            });
        }
        let message = if watermark.closed {
            "storage pipeline shut down before commit"
        } else {
            "storage pipeline did not commit the request"
        };
        Err(Status::unavailable(message))
    }
}

/// Signal-neutral outcome of a successful export acknowledgement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AckOutcome {
    Complete,
    Partial {
        rejected: u64,
        message: &'static str,
    },
}

fn finish_nothing_accepted(outcome: &EnqueueOutcome) -> Result<AckOutcome, Status> {
    if outcome.disconnected {
        return Err(Status::unavailable("ingress queue is closed"));
    }
    if outcome.rejected > 0 {
        warn_backpressure(outcome);
        return Err(Status::unavailable("ingress queue is full"));
    }
    Ok(AckOutcome::Complete)
}

fn finish_enqueue(outcome: EnqueueOutcome, signal: Signal) -> AckOutcome {
    if outcome.rejected > 0 {
        warn_backpressure(&outcome);
        ::metrics::counter!(
            "otlp_records_rejected_total",
            "signal" => signal.as_str(),
            "reason" => "queue"
        )
        .increment(outcome.rejected);
        return AckOutcome::Partial {
            rejected: outcome.rejected,
            message: "ingress accepted part of the request; retry only the rejected records",
        };
    }
    AckOutcome::Complete
}

fn warn_backpressure(outcome: &EnqueueOutcome) {
    tracing::warn!(
        accepted = outcome.accepted,
        rejected = outcome.rejected,
        "ingress queue backpressure"
    );
}

/// Whether diagnostic per-request metadata capture lines are enabled.
pub(crate) fn metadata_capture_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("OTEL_SQLITE_DUMP_METADATA").is_ok())
}

/// Captures the request metadata diagnostics line when enabled.
#[allow(clippy::print_stderr)]
pub(crate) fn capture_metadata(metadata: &tonic::metadata::MetadataMap) {
    if !metadata_capture_enabled() {
        return;
    }
    let grpc_timeout = metadata
        .get("grpc-timeout")
        .map(|value| value.to_str().unwrap_or("<binary>").to_owned());
    let keys: Vec<&str> = metadata
        .iter()
        .map(|entry| match entry {
            tonic::metadata::KeyAndValueRef::Ascii(key, _) => key.as_str(),
            tonic::metadata::KeyAndValueRef::Binary(key, _) => key.as_str(),
        })
        .collect();
    eprintln!("{{\"capture\":\"metadata\",\"grpc_timeout\":{grpc_timeout:?},\"keys\":{keys:?}}}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel;
    use crate::logs::LogsIngress;
    use crate::mapping::pb::collector::logs::v1::ExportLogsServiceRequest;
    use crate::mapping::pb::collector::trace::v1::ExportTraceServiceRequest;
    use crate::mapping::pb::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use crate::mapping::pb::trace::v1::{ResourceSpans, ScopeSpans, Span};
    use crate::traces::TracesIngress;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn logs_and_traces_share_one_process_wide_stream_limit() {
        let (queue, _receiver) = channel(4);
        let config = Arc::new(IngressConfig {
            max_concurrent_streams: 1,
            durability_mode: DurabilityMode::Enqueue,
            ..IngressConfig::default()
        });
        let ledger = Arc::new(CommitLedger::new());
        let core = IngressCore::new(queue, config, ledger);
        let logs = LogsIngress::with_core(core.clone());
        let traces = TracesIngress::with_core(core.clone());

        let reservation = core.queue.reserve(1).expect("one slot is free");
        let logs_task = tokio::spawn(async move {
            logs.handle(ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs {
                    scope_logs: vec![ScopeLogs {
                        log_records: vec![LogRecord::default()],
                        ..ScopeLogs::default()
                    }],
                    ..ResourceLogs::default()
                }],
            })
            .await
        });
        for _ in 0..100 {
            if core.available_stream_permits() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            core.available_stream_permits(),
            0,
            "the logs export holds the only shared stream permit"
        );

        let traces_task = tokio::spawn(async move {
            traces
                .handle(ExportTraceServiceRequest {
                    resource_spans: vec![ResourceSpans {
                        scope_spans: vec![ScopeSpans {
                            spans: vec![Span::default()],
                            ..ScopeSpans::default()
                        }],
                        ..ResourceSpans::default()
                    }],
                })
                .await
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !traces_task.is_finished(),
            "a trace export must wait while the only permit is held by a log export"
        );

        drop(reservation);
        logs_task
            .await
            .expect("logs task did not panic")
            .expect("logs export succeeds");
        traces_task
            .await
            .expect("traces task did not panic")
            .expect("traces export succeeds");
        assert_eq!(core.available_stream_permits(), 1);
    }
}
